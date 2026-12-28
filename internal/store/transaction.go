package store

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/globalconst"
	"lunadb/internal/obs"
	"lunadb/internal/storage"
)

type TransactionState int

const (
	StateActive TransactionState = iota
	StateCommitting
	StateCommitted
	StateAborted
)

type TransactionOpType int

const (
	OpTypeSet TransactionOpType = iota
	OpTypeDelete
	OpTypeMutate
)

// WriteOperation represents a buffered mutation queued inside an active transaction.
type WriteOperation struct {
	Collection string
	Key        string
	Value      []byte
	OpType     TransactionOpType
}

// TxOptions configures extended transaction behavior (Protocol v2 CmdBeginEx).
type TxOptions struct {
	ReadOnly        bool          `bson:"read_only,omitempty" json:"read_only,omitempty"`
	TimeoutMs       int64         `bson:"timeout_ms,omitempty" json:"timeout_ms,omitempty"`
	MaxWriteSetSize int           `bson:"-" json:"-"`
}

// Transaction holds a true MVCC Snapshot Isolation context pinned to a Pebble Snapshot + startSeq watermark.
type Transaction struct {
	ID              string
	State           TransactionState
	ReadOnly        bool
	StartSeq        uint64
	Snap            storage.Snapshot
	WriteSet        []WriteOperation
	WriteSetBytes   int
	MaxWriteSetSize int
	StartTime       time.Time
	Deadline        time.Time
	mu              sync.RWMutex
}

func (tx *Transaction) closeSnapshotLocked() {
	if tx.Snap != nil {
		_ = tx.Snap.Close()
		tx.Snap = nil
	}
}

// TransactionManager coordinates MVCC Snapshot Isolation transactions, conflict detection, and GC.
type TransactionManager struct {
	transactions map[string]*Transaction
	mu           sync.RWMutex
	cm           *CollectionManager
	gcQuitChan   chan struct{}
	gcStopOnce   sync.Once
	wg           sync.WaitGroup
}

// NewTransactionManager initializes the v2 MVCC Snapshot Isolation transaction manager.
func NewTransactionManager(cm *CollectionManager) *TransactionManager {
	tm := &TransactionManager{
		transactions: make(map[string]*Transaction),
		cm:           cm,
		gcQuitChan:   make(chan struct{}),
	}
	registerTransactionManager(tm)
	return tm
}

// StartGC starts the background cleaner for abandoned/expired transactions and MVCC commitLog pruning.
func (tm *TransactionManager) StartGC(timeout, interval time.Duration) {
	if timeout <= 0 {
		timeout = 5 * time.Minute
	}
	if interval <= 0 {
		interval = 30 * time.Second
	}
	tm.wg.Add(1)
	go tm.runGC(timeout, interval)
}

func (tm *TransactionManager) StopGC() {
	tm.gcStopOnce.Do(func() {
		close(tm.gcQuitChan)
	})
	tm.wg.Wait()
}

func (tm *TransactionManager) runGC(defaultTimeout, interval time.Duration) {
	defer tm.wg.Done()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			now := time.Now()
			var toAbort []string
			var minStartSeq uint64 = ^uint64(0)
			hasActive := false
			var oldestTxID string
			var oldestStart time.Time

			tm.mu.RLock()
			for txID, tx := range tm.transactions {
				tx.mu.RLock()
				if tx.State == StateActive || tx.State == StateCommitting {
					if tx.State == StateActive {
						expired := (!tx.Deadline.IsZero() && now.After(tx.Deadline)) || now.Sub(tx.StartTime) > defaultTimeout
						if expired {
							toAbort = append(toAbort, txID)
							tx.mu.RUnlock()
							continue
						}
						if oldestTxID == "" || tx.StartTime.Before(oldestStart) {
							oldestTxID = txID
							oldestStart = tx.StartTime
						}
					}
					hasActive = true
					if tx.StartSeq < minStartSeq {
						minStartSeq = tx.StartSeq
					}
				}
				tx.mu.RUnlock()
			}
			tm.mu.RUnlock()

			for _, txID := range toAbort {
				slog.Warn("Rolling back expired/abandoned transaction", "txID", txID)
				_ = tm.Rollback(txID)
			}

			if eng := GetEngine(); eng != nil {
				eng.PruneCommitLog(minStartSeq, hasActive)
				if eng.CommitLogSize() > maxCommitLogEntries && oldestTxID != "" {
					slog.Warn("Aborting oldest transaction to enforce commitLog RAM cap", "txID", oldestTxID)
					_ = tm.Rollback(oldestTxID)
				}
			}
		case <-tm.gcQuitChan:
			return
		}
	}
}

// AbortAllActive rolls back all active transactions and closes every open Pebble Snapshot cleanly.
func (tm *TransactionManager) AbortAllActive() {
	_ = tm.abortAllActiveWithEngine(GetEngine())
}

// AbortAllActiveCount rolls back all active transactions and returns the number of aborted transactions.
func (tm *TransactionManager) AbortAllActiveCount() int {
	return tm.abortAllActiveWithEngine(GetEngine())
}

func (tm *TransactionManager) abortAllActiveWithEngine(eng *Engine) int {
	tm.mu.Lock()
	txList := make([]*Transaction, 0, len(tm.transactions))
	for txID, tx := range tm.transactions {
		txList = append(txList, tx)
		delete(tm.transactions, txID)
	}
	tm.mu.Unlock()

	aborted := 0
	for _, tx := range txList {
		tx.mu.Lock()
		if tx.State == StateActive || tx.State == StateCommitting {
			tx.State = StateAborted
			tx.closeSnapshotLocked()
			aborted++
			if eng != nil {
				eng.activeTxCount.Add(-1)
			}
		}
		tx.mu.Unlock()
	}
	if eng != nil {
		eng.PruneCommitLog(0, false)
	}
	return aborted
}

// ActiveCount returns the number of currently active MVCC transactions.
func (tm *TransactionManager) ActiveCount() int {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return len(tm.transactions)
}

// WithTxSnapshot executes fn under tx.mu.RLock() with the active transaction's pinned MVCC snapshot
// and StartSeq, preventing GC/rollback from closing tx.Snap mid-read.
func (tm *TransactionManager) WithTxSnapshot(txID string, fn func(snap storage.Snapshot, startSeq uint64) error) error {
	tm.mu.RLock()
	tx, ok := tm.transactions[txID]
	tm.mu.RUnlock()
	if !ok {
		return fmt.Errorf("transaction %s not found", txID)
	}
	tx.mu.RLock()
	defer tx.mu.RUnlock()
	if tx.State != StateActive || tx.Snap == nil {
		return fmt.Errorf("transaction %s is not active", txID)
	}
	return fn(tx.Snap, tx.StartSeq)
}

// Begin starts a standard read-write Snapshot Isolation transaction.
func (tm *TransactionManager) Begin() (string, error) {
	return tm.BeginEx(TxOptions{})
}

// BeginEx starts an MVCC Snapshot Isolation transaction with optional ReadOnly and TimeoutMs settings.
func (tm *TransactionManager) BeginEx(opts TxOptions) (string, error) {
	eng := GetEngine()
	if eng == nil {
		return "", ErrEngineClosed
	}
	if !opts.ReadOnly && eng.IsReplica() {
		return "", ErrReadOnlyReplica
	}
	if !opts.ReadOnly {
		if err := eng.CheckWritable(); err != nil {
			return "", err
		}
	}

	maxBytes := opts.MaxWriteSetSize
	if maxBytes <= 0 || maxBytes > DefaultMaxTxWriteSetBytes {
		maxBytes = DefaultMaxTxWriteSetBytes
	}
	now := time.Now()
	var deadline time.Time
	if opts.TimeoutMs > 0 {
		deadline = now.Add(time.Duration(opts.TimeoutMs) * time.Millisecond)
	}

	txID := uuid.New().String()

	// Hold tm.mu across activeTxCount++, CaptureSnapshotAndStartSeq, and map registration so runGC
	// can never observe younger transactions without this transaction's StartSeq (closing P1-03).
	tm.mu.Lock()
	eng.activeTxCount.Add(1)
	snap, startSeq, err := eng.CaptureSnapshotAndStartSeq(context.Background())
	if err != nil {
		eng.activeTxCount.Add(-1)
		tm.mu.Unlock()
		return "", err
	}
	tx := &Transaction{
		ID:              txID,
		State:           StateActive,
		ReadOnly:        opts.ReadOnly,
		StartSeq:        startSeq,
		Snap:            snap,
		WriteSet:        make([]WriteOperation, 0, 8),
		MaxWriteSetSize: maxBytes,
		StartTime:       now,
		Deadline:        deadline,
	}
	tm.transactions[txID] = tx
	tm.mu.Unlock()
	return txID, nil
}

// RecordWrite buffers a write operation inside the transaction, enforcing read_only and maxTxWriteSetBytes.
func (tm *TransactionManager) RecordWrite(txID string, op WriteOperation) error {
	if op.Collection == "" {
		return ErrInvalidCollection
	}
	if op.Key == "" || len(op.Key) > MaxKeySize {
		return ErrInvalidKey
	}
	if op.OpType != OpTypeDelete {
		if len(op.Value) == 0 {
			return errors.New("transaction write value cannot be empty")
		}
		var checkDoc bson.M
		if err := bson.Unmarshal(op.Value, &checkDoc); err != nil || checkDoc == nil {
			return fmt.Errorf("invalid BSON document in transaction write: %w", err)
		}
	}

	tm.mu.RLock()
	tx, exists := tm.transactions[txID]
	tm.mu.RUnlock()
	if !exists {
		return fmt.Errorf("transaction %s not found", txID)
	}

	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.State != StateActive {
		return fmt.Errorf("transaction %s is not active", txID)
	}
	if tx.ReadOnly {
		return ErrReadOnlyTx
	}
	if !tx.Deadline.IsZero() && time.Now().After(tx.Deadline) {
		return ErrTimeout
	}

	opSize := len(op.Collection) + len(op.Key) + len(op.Value) + 64
	if tx.WriteSetBytes+opSize > tx.MaxWriteSetSize {
		return fmt.Errorf("%w: transaction write buffer exceeds %d bytes", ErrResourceExhausted, tx.MaxWriteSetSize)
	}

	valCopy := make([]byte, len(op.Value))
	copy(valCopy, op.Value)
	op.Value = valCopy
	tx.WriteSet = append(tx.WriteSet, op)
	tx.WriteSetBytes += opSize
	return nil
}

// WriteSetCollections returns the deduplicated collection names targeted by txID's buffered WriteSet.
func (tm *TransactionManager) WriteSetCollections(txID string) []string {
	tm.mu.RLock()
	tx, exists := tm.transactions[txID]
	tm.mu.RUnlock()
	if !exists {
		return nil
	}
	tx.mu.RLock()
	defer tx.mu.RUnlock()
	if len(tx.WriteSet) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(tx.WriteSet))
	cols := make([]string, 0, len(tx.WriteSet))
	for _, op := range tx.WriteSet {
		if op.Collection == "" {
			continue
		}
		if _, ok := seen[op.Collection]; !ok {
			seen[op.Collection] = struct{}{}
			cols = append(cols, op.Collection)
		}
	}
	return cols
}

// GetEffectiveValue reads from the transaction's uncommitted WriteSet (RYW) first, then from its
// immutable Pebble Snapshot (true repeatable-read MVCC Snapshot Isolation!).
func (tm *TransactionManager) GetEffectiveValue(txID, collection, key string) ([]byte, bool, error) {
	tm.mu.RLock()
	tx, exists := tm.transactions[txID]
	tm.mu.RUnlock()
	if !exists {
		return nil, false, fmt.Errorf("transaction %s not found", txID)
	}

	ps, ok := tm.cm.GetPebbleStore(collection)

	tx.mu.RLock()
	if tx.State != StateActive {
		tx.mu.RUnlock()
		return nil, false, fmt.Errorf("transaction %s is not active", txID)
	}
	if !tx.Deadline.IsZero() && time.Now().After(tx.Deadline) {
		tx.mu.RUnlock()
		return nil, false, ErrTimeout
	}

	var matchingOps []WriteOperation
	for _, op := range tx.WriteSet {
		if op.Collection == collection && op.Key == key {
			matchingOps = append(matchingOps, op)
		}
	}
	if tx.Snap == nil {
		tx.mu.RUnlock()
		return nil, false, fmt.Errorf("transaction %s snapshot is closed", txID)
	}
	if len(matchingOps) == 0 {
		if !ok || ps == nil {
			tx.mu.RUnlock()
			return nil, false, nil
		}
		val, found, err := ps.GetWithSnapshot(tx.Snap, key)
		tx.mu.RUnlock()
		return val, found, err
	}

	var currentVal []byte
	var currentExists bool
	// Load base snapshot state if the first buffered op on this key depends on pre-existing state (OpTypeMutate).
	if matchingOps[0].OpType == OpTypeMutate && ok && ps != nil {
		baseVal, baseFound, baseErr := ps.GetWithSnapshot(tx.Snap, key)
		if baseErr != nil {
			tx.mu.RUnlock()
			return nil, false, baseErr
		}
		currentVal = baseVal
		currentExists = baseFound
	}
	tx.mu.RUnlock()

	now := time.Now().UTC()
	for _, op := range matchingOps {
		switch op.OpType {
		case OpTypeSet:
			currentVal = make([]byte, len(op.Value))
			copy(currentVal, op.Value)
			currentExists = true
		case OpTypeMutate:
			if !currentExists {
				return nil, false, fmt.Errorf("%w: key '%s' does not exist in '%s'", ErrKeyNotFound, key, collection)
			}
			plan, cErr := CompileUpdateSpec(op.Value)
			if cErr != nil {
				return nil, false, cErr
			}
			nextVal, _, aErr := plan.Apply(currentVal, key, now, false)
			if aErr != nil {
				return nil, false, aErr
			}
			currentVal = nextVal
			currentExists = true
		case OpTypeDelete:
			currentVal = nil
			currentExists = false
		}
	}
	if currentExists && ps != nil && ps.IsPayloadExpiredTTL(currentVal, now) {
		return nil, false, nil
	}
	return currentVal, currentExists, nil
}

type colKey struct {
	col string
	key string
}

type txKeyOpsGroup struct {
	target colKey
	store  *PebbleStore
	docKey []byte
	ops    []WriteOperation
}

// Commit validates write-write conflicts (MVCC SI), schema, and UNIQUE constraints, and applies all
// multi-collection mutations in ONE atomic durable Pebble batch (1 single fsync, 0 2PC overhead!).
func (tm *TransactionManager) Commit(txID string) error {
	_, err := tm.CommitWithLSN(txID)
	return err
}

// CommitWithLSN commits txID identically to Commit and also returns the durable LSN assigned to the commit batch.
func (tm *TransactionManager) CommitWithLSN(txID string) (uint64, error) {
	eng := GetEngine()
	if eng == nil {
		_ = tm.Rollback(txID)
		return 0, ErrEngineClosed
	}

	tm.mu.Lock()
	tx, exists := tm.transactions[txID]
	if !exists {
		tm.mu.Unlock()
		return 0, fmt.Errorf("transaction %s not found", txID)
	}

	tx.mu.Lock()
	if tx.State != StateActive {
		tx.mu.Unlock()
		tm.mu.Unlock()
		return 0, errors.New("cannot commit, transaction state is not active")
	}
	if !tx.Deadline.IsZero() && time.Now().After(tx.Deadline) {
		delete(tm.transactions, txID)
		tx.State = StateAborted
		tx.closeSnapshotLocked()
		tx.mu.Unlock()
		tm.mu.Unlock()
		eng.activeTxCount.Add(-1)
		return 0, ErrTimeout
	}
	writeSet := make([]WriteOperation, len(tx.WriteSet))
	copy(writeSet, tx.WriteSet)
	startSeq := tx.StartSeq
	readOnly := tx.ReadOnly
	// Keep tx registered in tm.transactions under StateCommitting so runGC keeps its StartSeq
	// pinned in commitLog and excludes it from timeout aborts until commit completes.
	tx.State = StateCommitting
	tx.mu.Unlock()
	tm.mu.Unlock()

	commitSucceeded := false
	defer func() {
		tm.mu.Lock()
		delete(tm.transactions, txID)
		tx.mu.Lock()
		wasLive := tx.State == StateActive || tx.State == StateCommitting
		if commitSucceeded {
			tx.State = StateCommitted
		} else {
			tx.State = StateAborted
		}
		tx.closeSnapshotLocked()
		tx.mu.Unlock()
		tm.mu.Unlock()
		if wasLive {
			eng.activeTxCount.Add(-1)
		}
	}()

	// Empty or read-only transaction commits cleanly in memory (0 disk I/O).
	if readOnly || len(writeSet) == 0 {
		commitSucceeded = true
		return eng.LastLSN(), nil
	}
	hasGrowthWrites := false
	for _, op := range writeSet {
		if op.OpType != OpTypeDelete {
			hasGrowthWrites = true
			break
		}
	}
	if hasGrowthWrites {
		if err := eng.CheckQuotaForGrowth(); err != nil {
			return 0, err
		}
	} else {
		if err := eng.CheckWritable(); err != nil {
			return 0, err
		}
	}

	// Ensure target collections exist and group operations chronologically per (collection, key).
	groupLookup := make(map[colKey]*txKeyOpsGroup, len(writeSet))
	groups := make([]*txKeyOpsGroup, 0, len(writeSet))
	storesByCol := make(map[string]*PebbleStore)

	for _, op := range writeSet {
		if op.Collection == "" {
			return 0, ErrInvalidCollection
		}
		if op.Key == "" || len(op.Key) > MaxKeySize {
			return 0, ErrInvalidKey
		}
		ps, ok := storesByCol[op.Collection]
		if !ok {
			ps, ok = tm.cm.GetPebbleStore(op.Collection)
			if !ok {
				if _, cErr := tm.cm.CreateCollection(op.Collection); cErr != nil {
					return 0, cErr
				}
				ps, ok = tm.cm.GetPebbleStore(op.Collection)
				if !ok {
					return 0, fmt.Errorf("%w: collection '%s' missing", ErrInvalidCollection, op.Collection)
				}
			}
			storesByCol[op.Collection] = ps
		}
		ck := colKey{col: op.Collection, key: op.Key}
		grp, seen := groupLookup[ck]
		if !seen {
			grp = &txKeyOpsGroup{
				target: ck,
				store:  ps,
				docKey: storage.EncodeDocKey(ps.colID, op.Key),
			}
			groupLookup[ck] = grp
			groups = append(groups, grp)
		}
		grp.ops = append(grp.ops, op)
	}

	ctx := context.Background()
	var extraLockKeys [][]byte

	// Retry loop handles lock-upgrade when partial OpTypeUpdate merges with live fields to produce
	// composite UNIQUE index keys whose lock stripes were not predictable from op.Value alone (P1-04).
	for attempt := 0; attempt < 5; attempt++ {
		colSpecs := make(map[string][]IndexSpec, len(storesByCol))
		colSchemas := make(map[string]*CollectionSchema, len(storesByCol))
		for col, ps := range storesByCol {
			colSpecs[col] = ps.snapshotIndexes(true)
			colSchemas[col] = ps.currentSchema()
		}

		// Collect all document keys + candidate UNIQUE keys for deadlock-free sorted striped lock acquisition.
		lockKeys := make([][]byte, 0, len(groups)*2+len(extraLockKeys))
		lockKeys = append(lockKeys, extraLockKeys...)
		for _, grp := range groups {
			lockKeys = append(lockKeys, grp.docKey)
			specs := colSpecs[grp.target.col]
			for _, op := range grp.ops {
				if op.OpType != OpTypeDelete && len(op.Value) > 0 {
					lockKeys = append(lockKeys, collectCandidateUniqueKeys(grp.store.colID, grp.target.key, op.Value, specs)...)
				}
			}
		}

		lockedStripes := make(map[uint32]struct{}, len(lockKeys))
		for _, lk := range lockKeys {
			lockedStripes[hashKeyStripe(lk)] = struct{}{}
		}

		unlockKeys := eng.LockKeys(lockKeys)

		for _, ps := range storesByCol {
			if ps.dropped.Load() {
				unlockKeys()
				return 0, fmt.Errorf("%w: collection '%s' was dropped", ErrKeyNotFound, ps.colName)
			}
		}

		// Refresh index specs and schemas AFTER acquiring LockKeys so concurrent online CreateIndexEx
		// LockAllStripes() barriers partition pre-snapshot vs post-barrier transactions without gaps.
		for col, ps := range storesByCol {
			colSpecs[col] = ps.snapshotIndexes(true)
			colSchemas[col] = ps.currentSchema()
		}

		// Lock vecMu in deterministic ascending colID order for any target store with vector indexes.
		var vecStores []*PebbleStore
		for _, ps := range storesByCol {
			if ps.hasVectorIndex() {
				vecStores = append(vecStores, ps)
			}
		}
		if len(vecStores) > 1 {
			sort.Slice(vecStores, func(i, j int) bool { return vecStores[i].colID < vecStores[j].colID })
		}
		for _, ps := range vecStores {
			ps.vecMu.Lock()
		}
		unlock := func() {
			for i := len(vecStores) - 1; i >= 0; i-- {
				vecStores[i].vecMu.Unlock()
			}
			unlockKeys()
		}

		engStorage, err := eng.Storage()
		if err != nil {
			unlock()
			return 0, err
		}

		// 1. Strict MVCC Write-Write Conflict Detection (double-check: commitLog AND live RecordEnvelope.CommitSeq!)
		for _, grp := range groups {
			dkStr := string(grp.docKey)
			if lastSeq := eng.LastCommitSeqFor(dkStr); lastSeq > startSeq {
				unlock()
				return 0, fmt.Errorf("%w: key '%s' in '%s' modified concurrently", ErrMVCCConflict, grp.target.key, grp.target.col)
			}
			if liveEnv, found, gErr := engStorage.Get(ctx, grp.docKey); gErr != nil {
				unlock()
				return 0, gErr
			} else if found {
				liveSeq, seqErr := storage.DecodeRecordCommitSeq(liveEnv)
				if seqErr != nil {
					unlock()
					return 0, seqErr
				}
				if liveSeq > startSeq {
					unlock()
					return 0, fmt.Errorf("%w: key '%s' in '%s' modified concurrently (seq %d > %d)", ErrMVCCConflict, grp.target.key, grp.target.col, liveSeq, startSeq)
				}
			}
		}

		// 2. Fold RYW WriteSet against live state, validate Schema + UNIQUE, build single atomic TrackedBatch!
		tb, err := eng.NewTrackedBatch(true)
		if err != nil {
			unlock()
			return 0, err
		}

		now := time.Now().UTC()
		nowNano := now.UnixNano()
		commitSeq := eng.BeginInFlightCommit()

		writtenDocKeys := make([]string, 0, len(groups))
		docCountDeltas := make(map[*PebbleStore]int64)
		var missingUniqueKeys [][]byte
		var vecOv *vecBatchOverlay
		var foldErr error

		for _, grp := range groups {
			existingEnv, originallyExisted, gErr := tb.Get(grp.docKey)
			if gErr != nil {
				foldErr = gErr
				break
			}
			var oldPayload []byte
			var oldCreatedNano int64
			if originallyExisted {
				var decErr error
				oldPayload, oldCreatedNano, _, decErr = storage.DecodeRecordEnvelope(existingEnv)
				if decErr != nil {
					foldErr = fmt.Errorf("corrupted record '%s' in '%s': %w", grp.target.key, grp.target.col, decErr)
					break
				}
			}

			isExpired := originallyExisted && grp.store.IsPayloadExpiredTTL(oldPayload, now)
			logicalOriginallyExisted := originallyExisted && !isExpired
			currExists := logicalOriginallyExisted
			var currVal []byte
			if logicalOriginallyExisted {
				currVal = oldPayload
			}
			var currDoc bson.M
			docDirty := false

			for _, op := range grp.ops {
				switch op.OpType {
				case OpTypeSet:
					if currExists {
						foldErr = fmt.Errorf("commit failed: %w: key '%s' already exists in '%s'", ErrKeyExists, op.Key, op.Collection)
						break
					}
					var data bson.M
					if err := bson.Unmarshal(op.Value, &data); err != nil || data == nil {
						foldErr = fmt.Errorf("commit failed: invalid BSON for key '%s': %w", op.Key, err)
						break
					}
					data[globalconst.ID] = op.Key
					if _, exists := data[globalconst.CREATED_AT]; !exists {
						data[globalconst.CREATED_AT] = now
					}
					data[globalconst.UPDATED_AT] = now
					currDoc = data
					currVal = nil
					docDirty = true
					currExists = true

				case OpTypeMutate:
					if !currExists {
						foldErr = fmt.Errorf("commit failed: %w: key '%s' does not exist in '%s'", ErrKeyNotFound, op.Key, op.Collection)
						break
					}
					if currDoc != nil && docDirty {
						encoded, mErr := bson.Marshal(currDoc)
						if mErr != nil {
							foldErr = fmt.Errorf("commit failed: marshal error for key '%s': %w", op.Key, mErr)
							break
						}
						currVal = encoded
						currDoc = nil
						docDirty = false
					}
					uPlan, cErr := CompileUpdateSpec(op.Value)
					if cErr != nil {
						foldErr = cErr
						break
					}
					nextVal, _, aErr := uPlan.Apply(currVal, op.Key, now, false)
					if aErr != nil {
						foldErr = aErr
						break
					}
					currVal = nextVal
					currDoc = nil
					docDirty = false
					currExists = true

				case OpTypeDelete:
					if !currExists {
						foldErr = fmt.Errorf("commit failed: %w: key '%s' does not exist in '%s'", ErrKeyNotFound, op.Key, op.Collection)
						break
					}
					currDoc = nil
					currVal = nil
					docDirty = false
					currExists = false
				}
				if foldErr != nil {
					break
				}
			}
			if foldErr != nil {
				break
			}

			if currExists && docDirty {
				encoded, mErr := bson.Marshal(currDoc)
				if mErr != nil {
					foldErr = fmt.Errorf("commit failed: marshal error for key '%s': %w", grp.target.key, mErr)
					break
				}
				currVal = encoded
			}

			if currExists {
				if err := ValidateDocumentSchema(grp.target.col, currVal, colSchemas[grp.target.col]); err != nil {
					foldErr = err
					break
				}
			}

			specs := colSpecs[grp.target.col]
			switch {
			case !logicalOriginallyExisted && !currExists:
				continue // Set then Delete on a new or logically expired key -> net no-op
			case !logicalOriginallyExisted && currExists:
				plan, pErr := grp.store.computePlanForDoc(ctx, engStorage, grp.target.key, oldPayload, originallyExisted, currVal, true, specs)
				if pErr != nil {
					foldErr = pErr
					break
				}
				for _, uc := range plan.UniqueChecks {
					if _, ok := lockedStripes[hashKeyStripe(uc.Key)]; !ok {
						missingUniqueKeys = append(missingUniqueKeys, uc.Key)
					}
				}
				for _, dk := range plan.UniqueDeletes {
					if _, ok := lockedStripes[hashKeyStripe(dk)]; !ok {
						missingUniqueKeys = append(missingUniqueKeys, dk)
					}
				}
				if len(missingUniqueKeys) > 0 {
					continue
				}
				if err := verifyAndApplyIndexPlan(tb, grp.target.key, plan); err != nil {
					foldErr = err
					break
				}
				if err := grp.store.applyVectorPlanLocked(ctx, engStorage, tb, &vecOv, grp.target.key, oldPayload, originallyExisted, currVal, true, plan.VectorSpecs); err != nil {
					foldErr = err
					break
				}
				env := storage.EncodeRecordEnvelope(currVal, nowNano, commitSeq)
				if err := tb.Set(grp.docKey, env); err != nil {
					foldErr = err
					break
				}
				if tb.IsTracking() {
					tb.RecordCDCMeta(grp.docKey, false, nil)
				}
				writtenDocKeys = append(writtenDocKeys, string(grp.docKey))
				if !originallyExisted {
					docCountDeltas[grp.store]++
				}

			case logicalOriginallyExisted && currExists:
				plan, pErr := grp.store.computePlanForDoc(ctx, engStorage, grp.target.key, oldPayload, true, currVal, true, specs)
				if pErr != nil {
					foldErr = pErr
					break
				}
				for _, uc := range plan.UniqueChecks {
					if _, ok := lockedStripes[hashKeyStripe(uc.Key)]; !ok {
						missingUniqueKeys = append(missingUniqueKeys, uc.Key)
					}
				}
				for _, dk := range plan.UniqueDeletes {
					if _, ok := lockedStripes[hashKeyStripe(dk)]; !ok {
						missingUniqueKeys = append(missingUniqueKeys, dk)
					}
				}
				if len(missingUniqueKeys) > 0 {
					continue
				}
				if err := verifyAndApplyIndexPlan(tb, grp.target.key, plan); err != nil {
					foldErr = err
					break
				}
				if err := grp.store.applyVectorPlanLocked(ctx, engStorage, tb, &vecOv, grp.target.key, oldPayload, true, currVal, true, plan.VectorSpecs); err != nil {
					foldErr = err
					break
				}
				cNano := oldCreatedNano
				if cNano == 0 {
					cNano = nowNano
				}
				env := storage.EncodeRecordEnvelope(currVal, cNano, commitSeq)
				if err := tb.Set(grp.docKey, env); err != nil {
					foldErr = err
					break
				}
				if tb.IsTracking() {
					tb.RecordCDCMeta(grp.docKey, true, ComputeBSONUpdateDiff(oldPayload, currVal))
				}
				writtenDocKeys = append(writtenDocKeys, string(grp.docKey))

			case logicalOriginallyExisted && !currExists:
				plan, pErr := grp.store.computePlanForDoc(ctx, engStorage, grp.target.key, oldPayload, true, nil, false, specs)
				if pErr != nil {
					foldErr = pErr
					break
				}
				for _, dk := range plan.UniqueDeletes {
					if _, ok := lockedStripes[hashKeyStripe(dk)]; !ok {
						missingUniqueKeys = append(missingUniqueKeys, dk)
					}
				}
				if len(missingUniqueKeys) > 0 {
					continue
				}
				if err := verifyAndApplyIndexPlan(tb, grp.target.key, plan); err != nil {
					foldErr = err
					break
				}
				if err := grp.store.applyVectorPlanLocked(ctx, engStorage, tb, &vecOv, grp.target.key, oldPayload, true, nil, false, plan.VectorSpecs); err != nil {
					foldErr = err
					break
				}
				if err := tb.Delete(grp.docKey); err != nil {
					foldErr = err
					break
				}
				writtenDocKeys = append(writtenDocKeys, string(grp.docKey))
				docCountDeltas[grp.store]--
			}
		}

		if foldErr != nil {
			_ = tb.Close()
			eng.EndInFlightCommit(commitSeq)
			unlock()
			return 0, foldErr
		}

		if len(missingUniqueKeys) > 0 {
			_ = tb.Close()
			eng.EndInFlightCommit(commitSeq)
			unlock()
			extraLockKeys = append(extraLockKeys, missingUniqueKeys...)
			continue
		}

		if tb.Count() == 0 {
			_ = tb.Close()
			eng.EndInFlightCommit(commitSeq)
			unlock()
			commitSucceeded = true
			return eng.LastLSN(), nil
		}

		// 3. Single atomic durable Pebble commit (1 fsync across all collections and indexes!)
		commitErr := tb.Commit(ctx)
		assignedLSN := tb.AssignedLSN()
		committedLocally := commitErr == nil || tb.CommittedLocally()
		_ = tb.Close()
		if committedLocally {
			commitSucceeded = true
			eng.RecordCommitLog(writtenDocKeys, commitSeq)
			obs.Global.WriteOps.Add(1)
			obs.Global.DocsWritten.Add(uint64(len(writtenDocKeys)))
			for ps, delta := range docCountDeltas {
				if delta != 0 {
					ps.approxDocCount.Add(delta)
				}
				ps.mutCounter.Add(1)
			}
			if !hasGrowthWrites {
				eng.RefreshDiskBytes()
			}
		}
		eng.EndInFlightCommit(commitSeq)
		unlock()
		return assignedLSN, commitErr
	}
	return 0, errors.New("exceeded lock-upgrade retry attempts during transaction commit")
}

// Rollback discards buffered writes and immediately releases the Pebble Snapshot.
func (tm *TransactionManager) Rollback(txID string) error {
	tm.mu.Lock()
	tx, exists := tm.transactions[txID]
	if !exists {
		tm.mu.Unlock()
		return nil
	}
	tx.mu.Lock()
	if tx.State == StateCommitting {
		tx.mu.Unlock()
		tm.mu.Unlock()
		return errors.New("cannot rollback transaction while commit is in progress")
	}
	delete(tm.transactions, txID)
	wasActive := tx.State == StateActive
	tx.State = StateAborted
	tx.closeSnapshotLocked()
	tx.mu.Unlock()
	tm.mu.Unlock()

	if wasActive {
		if eng := GetEngine(); eng != nil {
			eng.activeTxCount.Add(-1)
		}
	}
	return nil
}
