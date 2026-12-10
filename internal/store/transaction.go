package store

import (
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.etcd.io/bbolt"
	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/globalconst"
)

// errSimulated2PCCrash permite a los tests de recuperación simular un corte eléctrico abrupto (kill -9)
// sin ejecutar limpieza en memoria, dejando el estado persistido en el WAL/shards para probar recover2PCUnlocked.
var errSimulated2PCCrash = errors.New("simulated 2PC power failure")

// test2PCFaultHook es un hook interno de pruebas para inyectar fallos deterministas en fases del 2PC.
var (
	test2PCFaultMu   sync.RWMutex
	test2PCFaultHook func(stage string, shardID int) error
)

func set2PCFaultHook(fn func(stage string, shardID int) error) {
	test2PCFaultMu.Lock()
	test2PCFaultHook = fn
	test2PCFaultMu.Unlock()
}

func run2PCFaultHook(stage string, shardID int) error {
	test2PCFaultMu.RLock()
	fn := test2PCFaultHook
	test2PCFaultMu.RUnlock()
	if fn != nil {
		return fn(stage, shardID)
	}
	return nil
}

type TransactionState int

const (
	StateActive TransactionState = iota
	StateCommitted
	StateAborted
)

type TransactionOpType int

const (
	OpTypeSet TransactionOpType = iota
	OpTypeUpdate
	OpTypeDelete
)

type WriteOperation struct {
	Collection string
	Key        string
	Value      []byte
	OpType     TransactionOpType
}

type Transaction struct {
	ID        string
	State     TransactionState
	WriteSet  []WriteOperation
	startTime time.Time
	mu        sync.RWMutex
}

type TransactionManager struct {
	transactions map[string]*Transaction
	mu           sync.RWMutex
	cm           *CollectionManager
	gcQuitChan   chan struct{}
	gcStopOnce   sync.Once
	wg           sync.WaitGroup
}

// NewTransactionManager inicializa el gestor de transacciones coordinado con el motor 2PC.
func NewTransactionManager(cm *CollectionManager) *TransactionManager {
	tm := &TransactionManager{
		transactions: make(map[string]*Transaction),
		cm:           cm,
		gcQuitChan:   make(chan struct{}),
	}
	registerTransactionManager(tm)
	return tm
}

// StartGC inicia el recolector de basura para transacciones abandonadas o huérfanas.
func (tm *TransactionManager) StartGC(timeout, interval time.Duration) {
	tm.wg.Add(1)
	go tm.runGC(timeout, interval)
}

// StopGC detiene de forma idempotente el recolector de transacciones.
func (tm *TransactionManager) StopGC() {
	tm.gcStopOnce.Do(func() {
		close(tm.gcQuitChan)
	})
	tm.wg.Wait()
}

func (tm *TransactionManager) runGC(timeout, interval time.Duration) {
	defer tm.wg.Done()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			var txIDsToRollback []string
			tm.mu.RLock()
			for txID, tx := range tm.transactions {
				tx.mu.RLock()
				if tx.State == StateActive && time.Since(tx.startTime) > timeout {
					txIDsToRollback = append(txIDsToRollback, txID)
				}
				tx.mu.RUnlock()
			}
			tm.mu.RUnlock()
			for _, txID := range txIDsToRollback {
				slog.Warn("Rolling back abandoned transaction", "txID", txID)
				_ = tm.Rollback(txID)
			}
		case <-tm.gcQuitChan:
			return
		}
	}
}

// AbortAllActive cancela todas las transacciones en memoria (utilizado durante una restauración global).
func (tm *TransactionManager) AbortAllActive() {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	for txID, tx := range tm.transactions {
		tx.mu.Lock()
		tx.State = StateAborted
		tx.mu.Unlock()
		delete(tm.transactions, txID)
	}
}

// Begin inicia una nueva transacción activa.
func (tm *TransactionManager) Begin() (string, error) {
	tm.mu.Lock()
	defer tm.mu.Unlock()

	txID := uuid.New().String()
	tm.transactions[txID] = &Transaction{
		ID:        txID,
		State:     StateActive,
		WriteSet:  make([]WriteOperation, 0),
		startTime: time.Now(),
	}
	return txID, nil
}

// RecordWrite encola una operación de escritura validada en la transacción actual.
func (tm *TransactionManager) RecordWrite(txID string, op WriteOperation) error {
	if op.Collection == "" {
		return ErrInvalidCollection
	}
	if op.Key == "" || len(op.Key) > MaxBboltKeySize {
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

	valCopy := make([]byte, len(op.Value))
	copy(valCopy, op.Value)
	op.Value = valCopy

	tx.WriteSet = append(tx.WriteSet, op)
	return nil
}

// GetEffectiveValue devuelve el valor visible dentro de la transacción aplicando Read-Your-Own-Writes
// sobre el WriteSet pendiente antes de consultar el disco.
func (tm *TransactionManager) GetEffectiveValue(txID, collection, key string) ([]byte, bool, error) {
	tm.mu.RLock()
	tx, exists := tm.transactions[txID]
	tm.mu.RUnlock()
	if !exists {
		return nil, false, fmt.Errorf("transaction %s not found", txID)
	}

	tx.mu.RLock()
	if tx.State != StateActive {
		tx.mu.RUnlock()
		return nil, false, fmt.Errorf("transaction %s is not active", txID)
	}

	var touched bool
	var currentVal []byte
	var currentExists bool

	for _, op := range tx.WriteSet {
		if op.Collection == collection && op.Key == key {
			touched = true
			switch op.OpType {
			case OpTypeSet, OpTypeUpdate:
				currentVal = make([]byte, len(op.Value))
				copy(currentVal, op.Value)
				currentExists = true
			case OpTypeDelete:
				currentVal = nil
				currentExists = false
			}
		}
	}
	tx.mu.RUnlock()

	if touched {
		return currentVal, currentExists, nil
	}

	if !tm.cm.CollectionExists(collection) {
		return nil, false, nil
	}
	colStore := tm.cm.GetCollection(collection)
	val, found := colStore.Get(key)
	return val, found, nil
}

type colKey struct {
	col string
	key string
}

var errTxNoOp = errors.New("transaction produced no physical mutations")

type txKeyOpsGroup struct {
	target colKey
	ops    []WriteOperation
}

// buildShardMutationsTx valida el estado vivo en dbTx, pliega el WriteSet con read-your-own-writes
// y genera el conjunto determinista de mutaciones de datos e índices para una partición.
func buildShardMutationsTx(
	dbTx *bbolt.Tx,
	shardGroups []*txKeyOpsGroup,
	colIndexSnapshots map[string]map[string]string,
	now time.Time,
) ([]ShardMutation, error) {
	shardMutations := make([]ShardMutation, 0, len(shardGroups)*2)

	for _, grp := range shardGroups {
		colBytes := []byte(grp.target.col)
		keyBytes := []byte(grp.target.key)

		var oldRec ItemRecord
		var originallyExisted bool
		if b := dbTx.Bucket(colBytes); b != nil {
			if existingBytes := b.Get(keyBytes); existingBytes != nil {
				if err := UnmarshalRecord(existingBytes, &oldRec); err != nil {
					return nil, fmt.Errorf("corrupted record '%s' in '%s': %w", grp.target.key, grp.target.col, err)
				}
				originallyExisted = true
			}
		}

		currExists := originallyExisted
		var currVal []byte
		if originallyExisted {
			currVal = oldRec.Value
		}
		var currDoc bson.M
		docDirty := false

		// Simular secuencia cronológica de operaciones sobre esta clave (Read-Your-Own-Writes)
		// manteniendo currDoc en memoria para evitar marshals/unmarshals intermedios redundantes.
		for _, op := range grp.ops {
			switch op.OpType {
			case OpTypeSet:
				if currExists {
					return nil, fmt.Errorf("commit failed: key '%s' already exists in '%s'", op.Key, op.Collection)
				}
				var data bson.M
				if err := bson.Unmarshal(op.Value, &data); err != nil || data == nil {
					return nil, fmt.Errorf("commit failed: invalid BSON for key '%s': %w", op.Key, err)
				}
				data[globalconst.ID] = op.Key
				data[globalconst.CREATED_AT] = now
				data[globalconst.UPDATED_AT] = now
				currDoc = data
				currVal = nil
				docDirty = true
				currExists = true

			case OpTypeUpdate:
				if !currExists {
					return nil, fmt.Errorf("commit failed: key '%s' does not exist in '%s'", op.Key, op.Collection)
				}
				var patchDoc bson.M
				if err := bson.Unmarshal(op.Value, &patchDoc); err != nil || patchDoc == nil {
					return nil, fmt.Errorf("commit failed: invalid BSON for key '%s': %w", op.Key, err)
				}
				if currDoc == nil {
					if len(currVal) > 0 {
						if err := bson.Unmarshal(currVal, &currDoc); err != nil || currDoc == nil {
							return nil, fmt.Errorf("commit failed: corrupted current document '%s': %w", op.Key, err)
						}
					} else {
						currDoc = make(bson.M)
					}
				}
				preservedCreated, hasPreservedCreated := currDoc[globalconst.CREATED_AT]
				for k, v := range patchDoc {
					if k != globalconst.ID && k != globalconst.CREATED_AT {
						currDoc[k] = v
					}
				}
				currDoc[globalconst.ID] = op.Key
				if hasPreservedCreated && preservedCreated != nil {
					currDoc[globalconst.CREATED_AT] = preservedCreated
				} else if originallyExisted && !oldRec.CreatedAt.IsZero() {
					currDoc[globalconst.CREATED_AT] = oldRec.CreatedAt
				} else {
					currDoc[globalconst.CREATED_AT] = now
				}
				currDoc[globalconst.UPDATED_AT] = now
				docDirty = true
				currExists = true

			case OpTypeDelete:
				if !currExists {
					return nil, fmt.Errorf("commit failed: key '%s' does not exist in '%s'", op.Key, op.Collection)
				}
				currDoc = nil
				currVal = nil
				docDirty = false
				currExists = false
			}
		}

		if currExists && docDirty {
			encoded, err := bson.Marshal(currDoc)
			if err != nil {
				return nil, fmt.Errorf("commit failed: marshal error for key '%s': %w", grp.target.key, err)
			}
			currVal = encoded
		}

		idxBuckets := colIndexSnapshots[grp.target.col]

		switch {
		case !originallyExisted && !currExists:
			// Ejemplo: SET seguido de DELETE sobre una clave nueva -> efecto neto nulo.
			continue

		case !originallyExisted && currExists:
			recBytes, err := MarshalRecord(ItemRecord{
				Value:     currVal,
				CreatedAt: now,
				Version:   1,
			})
			if err != nil {
				return nil, err
			}
			_, idxPuts, err := computeIndexMutations(grp.target.key, nil, false, currVal, true, idxBuckets)
			if err != nil {
				return nil, err
			}
			shardMutations = append(shardMutations, ShardMutation{
				Bucket: colBytes,
				Key:    keyBytes,
				Value:  recBytes,
			})
			shardMutations = append(shardMutations, idxPuts...)

		case originallyExisted && currExists:
			preservedRecCreated := oldRec.CreatedAt
			if preservedRecCreated.IsZero() {
				preservedRecCreated = now
			}
			recBytes, err := MarshalRecord(ItemRecord{
				Value:     currVal,
				CreatedAt: preservedRecCreated,
				Version:   oldRec.Version + 1,
			})
			if err != nil {
				return nil, err
			}
			idxDels, idxPuts, err := computeIndexMutations(grp.target.key, oldRec.Value, true, currVal, true, idxBuckets)
			if err != nil {
				return nil, err
			}
			shardMutations = append(shardMutations, ShardMutation{
				Bucket: colBytes,
				Key:    keyBytes,
				Value:  recBytes,
			})
			shardMutations = append(shardMutations, idxDels...)
			shardMutations = append(shardMutations, idxPuts...)

		case originallyExisted && !currExists:
			idxDels, _, err := computeIndexMutations(grp.target.key, oldRec.Value, true, nil, false, idxBuckets)
			if err != nil {
				return nil, err
			}
			shardMutations = append(shardMutations, ShardMutation{
				Bucket:   colBytes,
				Key:      keyBytes,
				IsDelete: true,
			})
			shardMutations = append(shardMutations, idxDels...)
		}
	}

	return shardMutations, nil
}

// applyShardMutationsTx aplica directamente un lote de mutaciones dentro de una bbolt.Tx abierta.
func applyShardMutationsTx(dbTx *bbolt.Tx, mutations []ShardMutation) error {
	for _, m := range mutations {
		if m.IsDelete {
			if b := dbTx.Bucket(m.Bucket); b != nil {
				if err := b.Delete(m.Key); err != nil {
					return fmt.Errorf("failed to delete key in bucket '%s': %w", m.Bucket, err)
				}
			}
		} else {
			b, err := dbTx.CreateBucketIfNotExists(m.Bucket)
			if err != nil {
				return fmt.Errorf("failed to ensure bucket '%s': %w", m.Bucket, err)
			}
			if err := b.Put(m.Key, m.Value); err != nil {
				return fmt.Errorf("failed to put key in bucket '%s': %w", m.Bucket, err)
			}
		}
	}
	return nil
}

// Commit aplica la transacción de forma atómica y duradera:
//
//	0. Pre-crea colecciones nuevas (si aún no existen) fuera de engineMu.RLock() sin alterar tx.State.
//	1. Adquiere engineMu.RLock() ANTES de verificar tx.State == StateActive, pasar a StateCommitted,
//	   validar colecciones y capturar colIndexSnapshots (elimina TOCTOU con DDL/UnifiedRestore).
//	   Si 0 shards tienen mutaciones (TX vacía / solo lectura), confirma en memoria sin I/O.
//	2. Adquiere ShardLocks en orden estrictamente ascendente (0..N-1).
//	2b. Fast-Path 1PC (1 único shard): ejecuta validación RYW + escritura de documentos e índices en una
//	   única transacción bbolt.Update atómica y duradera sobre ese shard (1 fsync, sin WAL coordinador).
//	3. Fase 1 (PREPARE, 2+ shards): Valida cada clave (soportando read-your-own-writes), calcula el plan físico exacto
//	   (documento + diff de índices + Version++ + CreatedAt preservado) y persiste en _2pc_prepared y GlobalWALDB (LSN).
//	4. Punto de Commit Atómico: Transición PREPARED -> COMMITTED con fsync en GlobalWALDB bajo clave LSN monotónica.
//	5. Fase 2 (APPLY): Aplica los planes con reintentos breves manteniendo ShardLocks; ante fallo persistente o error al
//	   marcar DONE, activa write fence para impedir divergencia de escrituras posteriores frente al WAL.
func (tm *TransactionManager) Commit(txID string) error {
	// 0. Inspeccionar sin mutar estado qué colecciones podrían no existir aún para crearlas antes de engineMu.RLock()
	//    (evita auto-deadlock RLock->Lock en GetCollection para colecciones nuevas).
	tm.mu.RLock()
	txPreview, exists := tm.transactions[txID]
	if !exists {
		tm.mu.RUnlock()
		return fmt.Errorf("transaction %s not found", txID)
	}
	txPreview.mu.RLock()
	if txPreview.State != StateActive {
		txPreview.mu.RUnlock()
		tm.mu.RUnlock()
		return errors.New("cannot commit, transaction state is not active")
	}
	previewCols := make(map[string]struct{})
	for _, op := range txPreview.WriteSet {
		if op.Collection == "" {
			txPreview.mu.RUnlock()
			tm.mu.RUnlock()
			_ = tm.Rollback(txID)
			return ErrInvalidCollection
		}
		if op.Key == "" || len(op.Key) > MaxBboltKeySize {
			txPreview.mu.RUnlock()
			tm.mu.RUnlock()
			_ = tm.Rollback(txID)
			return ErrInvalidKey
		}
		previewCols[op.Collection] = struct{}{}
	}
	txPreview.mu.RUnlock()
	tm.mu.RUnlock()

	for colName := range previewCols {
		tm.cm.mu.RLock()
		_, cached := tm.cm.collections[colName]
		tm.cm.mu.RUnlock()
		if !cached {
			_ = tm.cm.GetCollection(colName)
		}
	}

	if hookErr := run2PCFaultHook("before_commit_rlock", -1); hookErr != nil {
		return hookErr
	}

	// 1. Adquirir engineMu.RLock() ANTES de verificar/transicionar tx.State y capturar colIndexSnapshots (jerarquía:
	//    engineMu -> tm.mu / cm.mu -> tx.mu / im.mu -> ShardLocks -> walMu -> bbolt.Tx).
	engineMu.RLock()
	defer engineMu.RUnlock()

	if !engineOpen {
		_ = tm.Rollback(txID)
		return ErrEngineClosed
	}
	if writeFenced.Load() {
		_ = tm.Rollback(txID)
		return ErrWriteFenced
	}

	tm.mu.RLock()
	tx, exists := tm.transactions[txID]
	if !exists {
		tm.mu.RUnlock()
		return fmt.Errorf("transaction %s not found", txID)
	}
	tx.mu.Lock()
	if tx.State != StateActive {
		tx.mu.Unlock()
		tm.mu.RUnlock()
		return errors.New("cannot commit, transaction state is not active")
	}
	writeSetToProcess := make([]WriteOperation, len(tx.WriteSet))
	copy(writeSetToProcess, tx.WriteSet)
	tx.State = StateCommitted
	tx.mu.Unlock()
	tm.mu.RUnlock()

	if len(writeSetToProcess) == 0 {
		tm.mu.Lock()
		delete(tm.transactions, txID)
		tm.mu.Unlock()
		return nil
	}

	uniqueCols := make(map[string]struct{})
	for _, op := range writeSetToProcess {
		if op.Collection == "" {
			_ = tm.Rollback(txID)
			return ErrInvalidCollection
		}
		if op.Key == "" || len(op.Key) > MaxBboltKeySize {
			_ = tm.Rollback(txID)
			return ErrInvalidKey
		}
		uniqueCols[op.Collection] = struct{}{}
	}

	// Validar que todas las colecciones siguen existiendo y capturar snapshots frescos de índices bajo engineMu.RLock().
	colIndexSnapshots := make(map[string]map[string]string, len(uniqueCols))
	tm.cm.mu.RLock()
	for colName := range uniqueCols {
		colStore, found := tm.cm.collections[colName]
		if !found || colStore == nil {
			tm.cm.mu.RUnlock()
			_ = tm.Rollback(txID)
			return fmt.Errorf("%w: collection '%s' no longer exists", ErrInvalidCollection, colName)
		}
		if ds, ok := colStore.(*DiskStore); ok {
			colIndexSnapshots[colName] = ds.indexes.Snapshot()
		}
	}
	tm.cm.mu.RUnlock()

	// Agrupar operaciones cronológicamente por (colección, llave) y partición.
	groupsByShard := make(map[int][]*txKeyOpsGroup)
	groupLookup := make(map[colKey]*txKeyOpsGroup)
	var touchedShards []int

	for _, op := range writeSetToProcess {
		shardID := GetShardID(op.Key, TotalShards)
		ck := colKey{col: op.Collection, key: op.Key}
		grp, seen := groupLookup[ck]
		if !seen {
			if _, shardSeen := groupsByShard[shardID]; !shardSeen {
				touchedShards = append(touchedShards, shardID)
			}
			grp = &txKeyOpsGroup{target: ck}
			groupLookup[ck] = grp
			groupsByShard[shardID] = append(groupsByShard[shardID], grp)
		}
		grp.ops = append(grp.ops, op)
	}

	sort.Ints(touchedShards)

	// 2. Adquirir ShardLocks en orden determinista ascendente (0..N-1) para impedir deadlocks e interferencias.
	for _, sID := range touchedShards {
		ShardLocks[sID].Lock()
	}
	defer func() {
		for i := len(touchedShards) - 1; i >= 0; i-- {
			ShardLocks[touchedShards[i]].Unlock()
		}
	}()

	now := time.Now().UTC()

	// 2b. FAST-PATH 1PC (1 único shard):
	// La atomicidad y durabilidad ACID ya están garantizadas por el B+Tree Copy-on-Write y fsync
	// del propio archivo bbolt del shard, omitiendo los fsyncs redundantes del WAL coordinador 2PC.
	if len(touchedShards) == 1 {
		sID := touchedShards[0]
		shardGroups := groupsByShard[sID]

		err := GlobalDBs[sID].Update(func(dbTx *bbolt.Tx) error {
			shardMutations, err := buildShardMutationsTx(dbTx, shardGroups, colIndexSnapshots, now)
			if err != nil {
				return err
			}
			if len(shardMutations) == 0 {
				return errTxNoOp
			}
			return applyShardMutationsTx(dbTx, shardMutations)
		})
		if err != nil && !errors.Is(err, errTxNoOp) {
			_ = tm.Rollback(txID)
			return err
		}

		tm.mu.Lock()
		delete(tm.transactions, txID)
		tm.mu.Unlock()

		slog.Debug("Transaction committed atomically via 1PC single-shard fast-path", "txID", txID, "shard", sID)
		return nil
	}

	preparedPlans := make([]ShardPreparedPlan, 0, len(touchedShards))
	var preparedShardIDs []int
	var lsn uint64
	var lsnKey []byte

	abortPrepared := func() {
		for _, sID := range preparedShardIDs {
			_ = GlobalDBs[sID].Update(func(dbTx *bbolt.Tx) error {
				if prepB := dbTx.Bucket([]byte(Prepared2PCBucketName)); prepB != nil {
					return prepB.Delete([]byte(txID))
				}
				return nil
			})
		}
		if len(lsnKey) > 0 {
			walMu.Lock()
			if GlobalWALDB != nil {
				_ = GlobalWALDB.Update(func(wTx *bbolt.Tx) error {
					if wb := wTx.Bucket([]byte(TxWalBucketName)); wb != nil {
						return wb.Delete(lsnKey)
					}
					return nil
				})
			}
			walMu.Unlock()
		}
	}

	// 3. FASE 1 (PREPARE, 2+ shards): Validar estado, plegar WriteSet con read-your-own-writes y persistir plan en _2pc_prepared.
	for _, sID := range touchedShards {
		if hookErr := run2PCFaultHook("before_shard_prepare", sID); hookErr != nil {
			if !errors.Is(hookErr, errSimulated2PCCrash) {
				abortPrepared()
				_ = tm.Rollback(txID)
			}
			return hookErr
		}

		shardGroups := groupsByShard[sID]

		prepErr := GlobalDBs[sID].Update(func(dbTx *bbolt.Tx) error {
			shardMutations, err := buildShardMutationsTx(dbTx, shardGroups, colIndexSnapshots, now)
			if err != nil {
				return err
			}

			plan := ShardPreparedPlan{
				ShardID:   sID,
				Mutations: shardMutations,
			}
			planBytes, err := bson.Marshal(plan)
			if err != nil {
				return fmt.Errorf("failed to marshal 2PC prepare plan for shard %d: %w", sID, err)
			}
			prepB, err := dbTx.CreateBucketIfNotExists([]byte(Prepared2PCBucketName))
			if err != nil {
				return fmt.Errorf("failed to ensure _2pc_prepared bucket on shard %d: %w", sID, err)
			}
			if err := prepB.Put([]byte(txID), planBytes); err != nil {
				return fmt.Errorf("failed to persist 2PC prepare record on shard %d: %w", sID, err)
			}

			preparedPlans = append(preparedPlans, plan)
			return nil
		})

		if prepErr != nil {
			abortPrepared()
			_ = tm.Rollback(txID)
			return prepErr
		}
		preparedShardIDs = append(preparedShardIDs, sID)
	}

	// Persistir estado PREPARED en el WAL coordinador bajo un LSN monotónico big-endian de 8 bytes.
	walRec := WalRecord{
		TxID:      txID,
		State:     WalStatePrepared,
		CreatedAt: now,
		Plans:     preparedPlans,
	}

	writeWalState := func(state WalState) error {
		walMu.Lock()
		defer walMu.Unlock()

		if lsn == 0 {
			walNextLSN++
			lsn = walNextLSN
			lsnKey = encodeLSNKey(lsn)
		}
		walRec.LSN = lsn
		walRec.State = state
		rawWal, err := bson.Marshal(walRec)
		if err != nil {
			return fmt.Errorf("failed to marshal WAL record: %w", err)
		}
		return GlobalWALDB.Update(func(wTx *bbolt.Tx) error {
			metaB, err := wTx.CreateBucketIfNotExists([]byte(TxWalMetaBucketName))
			if err != nil {
				return err
			}
			if err := metaB.Put([]byte(txWalLastLSNKey), lsnKey); err != nil {
				return err
			}
			wb, err := wTx.CreateBucketIfNotExists([]byte(TxWalBucketName))
			if err != nil {
				return err
			}
			return wb.Put(lsnKey, rawWal)
		})
	}

	if err := writeWalState(WalStatePrepared); err != nil {
		abortPrepared()
		_ = tm.Rollback(txID)
		return fmt.Errorf("2PC WAL prepare failed: %w", err)
	}

	if hookErr := run2PCFaultHook("after_wal_prepared", -1); hookErr != nil {
		if !errors.Is(hookErr, errSimulated2PCCrash) {
			abortPrepared()
			_ = tm.Rollback(txID)
		}
		return hookErr
	}

	// 4. PUNTO DE COMMIT ATÓMICO: Transición PREPARED -> COMMITTED con fsync en GlobalWALDB.
	if err := writeWalState(WalStateCommitted); err != nil {
		abortPrepared()
		_ = tm.Rollback(txID)
		return fmt.Errorf("2PC WAL commit failed: %w", err)
	}

	if hookErr := run2PCFaultHook("after_wal_committed", -1); hookErr != nil {
		return hookErr
	}

	// 5. FASE 2 (APPLY): Aplicar planes preparados manteniendo ShardLocks con reintentos breves ante fallos transitorios.
	const maxPhase2Retries = 3
	retryBackoffs := [...]time.Duration{10 * time.Millisecond, 25 * time.Millisecond}

	var applyErr error
	for _, plan := range preparedPlans {
		p := plan
		var shardErr error
		for attempt := 0; attempt < maxPhase2Retries; attempt++ {
			if hookErr := run2PCFaultHook("before_shard_apply", p.ShardID); hookErr != nil {
				shardErr = hookErr
				if errors.Is(hookErr, errSimulated2PCCrash) {
					break
				}
			} else {
				shardErr = GlobalDBs[p.ShardID].Update(func(dbTx *bbolt.Tx) error {
					return applyShardPreparedPlanTx(dbTx, txID, p)
				})
			}
			if shardErr == nil {
				break
			}
			if attempt < len(retryBackoffs) {
				slog.Warn("2PC Phase-2 shard apply failed; retrying while holding ShardLocks",
					"txID", txID, "lsn", lsn, "shard", p.ShardID, "attempt", attempt+1, "error", shardErr)
				time.Sleep(retryBackoffs[attempt])
			}
		}
		if shardErr != nil {
			if errors.Is(shardErr, errSimulated2PCCrash) {
				return shardErr
			}
			applyErr = fmt.Errorf("2PC apply failed persistently on shard %d (lsn=%d): %w", p.ShardID, lsn, shardErr)
			break
		}
		if hookErr := run2PCFaultHook("after_shard_apply", p.ShardID); hookErr != nil {
			if errors.Is(hookErr, errSimulated2PCCrash) {
				return hookErr
			}
			applyErr = fmt.Errorf("2PC post-apply fault on shard %d (lsn=%d): %w", p.ShardID, lsn, hookErr)
			break
		}
	}

	if applyErr != nil {
		// Nota crítica 2PC: La transacción ya está COMMITTED en GlobalWALDB.
		// NO se hace Rollback; activamos write fence para impedir que nuevas escrituras diverjan del WAL antes de reiniciar.
		setWriteFenced(true)
		slog.Error("CRITICAL: 2PC Phase-2 failed persistently after WAL commit; activating write fence",
			"txID", txID, "lsn", lsn, "error", applyErr)
		return fmt.Errorf("%w: %v", ErrWriteFenced, applyErr)
	}

	// Transición COMMITTED -> DONE: eliminar registro activo del WAL verificando estrictamente el error.
	var walDoneErr error
	for attempt := 0; attempt < maxPhase2Retries; attempt++ {
		if hookErr := run2PCFaultHook("wal_mark_done", -1); hookErr != nil {
			walDoneErr = hookErr
			if errors.Is(hookErr, errSimulated2PCCrash) {
				return hookErr
			}
		} else {
			walMu.Lock()
			walDoneErr = GlobalWALDB.Update(func(wTx *bbolt.Tx) error {
				if wb := wTx.Bucket([]byte(TxWalBucketName)); wb != nil {
					return wb.Delete(lsnKey)
				}
				return nil
			})
			walMu.Unlock()
		}
		if walDoneErr == nil {
			break
		}
		if attempt < len(retryBackoffs) {
			time.Sleep(retryBackoffs[attempt])
		}
	}
	if walDoneErr != nil {
		setWriteFenced(true)
		slog.Error("CRITICAL: Failed to finalize 2PC WAL entry DONE; activating write fence",
			"txID", txID, "lsn", lsn, "error", walDoneErr)
		return fmt.Errorf("%w: failed to mark WAL DONE for tx '%s' (lsn=%d): %v", ErrWriteFenced, txID, lsn, walDoneErr)
	}

	tm.mu.Lock()
	delete(tm.transactions, txID)
	tm.mu.Unlock()

	slog.Info("Transaction committed atomically via 2PC WAL", "txID", txID, "lsn", lsn, "shards_touched", len(preparedPlans))
	return nil
}

// Rollback cancela y limpia la transacción no confirmada de la memoria.
func (tm *TransactionManager) Rollback(txID string) error {
	tm.mu.Lock()
	defer tm.mu.Unlock()

	if tx, exists := tm.transactions[txID]; exists {
		tx.mu.Lock()
		tx.State = StateAborted
		tx.mu.Unlock()
		delete(tm.transactions, txID)
	}
	return nil
}
