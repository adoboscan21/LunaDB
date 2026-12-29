package store

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsontype"

	"lunadb/internal/globalconst"
	"lunadb/internal/obs"
	"lunadb/internal/storage"
)

var docKeyBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 128)
		return &b
	},
}

type ttlRule struct {
	path []string
	ttl  time.Duration
}

// PebbleStore implements DataStore for a single collection on top of the unified Pebble StorageEngine.
type PebbleStore struct {
	engine  *Engine
	colID   uint32
	colName string

	// vecMu serializes HNSW graph edge mutations on this collection (acquired AFTER LockKeys, BEFORE metaMu).
	vecMu sync.Mutex

	metaMu       sync.RWMutex
	nextIdxID    uint32
	nextRollupID uint32
	createdAt    time.Time
	indexes      []IndexSpec
	rollups      []RollupSpec
	schema       *CollectionSchema
	statsByIdx   map[uint32]*IndexStats

	// Lock-free cached TTL rules (nil when collection has no READY TTL indexes -> zero overhead on point reads).
	ttlRules atomic.Pointer[[]ttlRule]

	approxDocCount atomic.Int64
	mutCounter     atomic.Uint64
	dropped        atomic.Bool
}

func (s *PebbleStore) refreshTTLRulesLocked() {
	var rules []ttlRule
	for _, idx := range s.indexes {
		if idx.TTLSeconds > 0 && idx.EffectiveType() == IndexTypeBTree && len(idx.Fields) == 1 && (idx.State == "" || idx.State == IndexStateReady) {
			rules = append(rules, ttlRule{
				path: strings.Split(idx.Fields[0].Field, "."),
				ttl:  time.Duration(idx.TTLSeconds) * time.Second,
			})
		}
	}
	if len(rules) == 0 {
		s.ttlRules.Store(nil)
		return
	}
	s.ttlRules.Store(&rules)
}

func isPayloadExpiredTTL(payload []byte, rules []ttlRule, now time.Time) bool {
	if len(rules) == 0 || len(payload) < 5 {
		return false
	}
	raw := bson.Raw(payload)
	for i := range rules {
		rv, err := raw.LookupErr(rules[i].path...)
		if err != nil || rv.Type != bsontype.DateTime {
			continue
		}
		docTime := time.UnixMilli(rv.DateTime()).UTC()
		if !docTime.Add(rules[i].ttl).After(now) {
			return true
		}
	}
	return false
}

// TTLFields returns the dot-delimited field names covered by READY TTL indexes on this collection.
func (s *PebbleStore) TTLFields() []string {
	rulesPtr := s.ttlRules.Load()
	if rulesPtr == nil || len(*rulesPtr) == 0 {
		return nil
	}
	rules := *rulesPtr
	fields := make([]string, len(rules))
	for i := range rules {
		fields[i] = strings.Join(rules[i].path, ".")
	}
	return fields
}

// IsPayloadExpiredTTL reports whether raw expires under any active TTL rule at now.
func (s *PebbleStore) IsPayloadExpiredTTL(raw []byte, now time.Time) bool {
	rulesPtr := s.ttlRules.Load()
	if rulesPtr == nil {
		return false
	}
	return isPayloadExpiredTTL(raw, *rulesPtr, now)
}

func newPebbleStoreFromMeta(engine *Engine, meta CollectionMeta) *PebbleStore {
	ps := &PebbleStore{
		engine:       engine,
		colID:        meta.ID,
		colName:      meta.Name,
		nextIdxID:    meta.NextIdxID,
		nextRollupID: meta.NextRollupID,
		createdAt:    meta.CreatedAt,
		indexes:      append([]IndexSpec(nil), meta.Indexes...),
		rollups:      append([]RollupSpec(nil), meta.Rollups...),
		schema:       meta.Schema,
		statsByIdx:   make(map[uint32]*IndexStats),
	}
	if ps.nextRollupID < 1 {
		var maxRID uint32
		for _, r := range ps.rollups {
			if r.ID > maxRID {
				maxRID = r.ID
			}
		}
		ps.nextRollupID = maxRID + 1
	}
	if ps.nextIdxID < 2 {
		var maxID uint32 = 1
		for _, idx := range ps.indexes {
			if idx.ID > maxID {
				maxID = idx.ID
			}
		}
		ps.nextIdxID = maxID + 1
	}
	ps.refreshTTLRulesLocked()
	return ps
}

func (s *PebbleStore) CollectionID() uint32   { return s.colID }
func (s *PebbleStore) CollectionName() string { return s.colName }

func (s *PebbleStore) snapshotIndexes(includeBuilding bool) []IndexSpec {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	out := make([]IndexSpec, 0, len(s.indexes))
	for _, idx := range s.indexes {
		if includeBuilding || idx.State == "" || idx.State == IndexStateReady {
			out = append(out, idx)
		}
	}
	return out
}

func (s *PebbleStore) hasUniqueIndex() bool {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	for _, idx := range s.indexes {
		if idx.Unique {
			return true
		}
	}
	return false
}

func (s *PebbleStore) hasBuildingUniqueIndex() bool {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	for _, idx := range s.indexes {
		if idx.Unique && idx.State == IndexStateBuilding {
			return true
		}
	}
	return false
}

func (s *PebbleStore) currentSchema() *CollectionSchema {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	return s.schema
}

func (s *PebbleStore) computePlanForDoc(
	ctx context.Context,
	engStorage storage.StorageEngine,
	docID string,
	oldRaw []byte, hadOld bool,
	newRaw []byte, hasNew bool,
	specs []IndexSpec,
) (indexMutationPlan, error) {
	plan, err := computeIndexPlanWithBuildCheck(
		s.colID, docID, oldRaw, hadOld, newRaw, hasNew, specs,
		func(bKey []byte) (bool, error) {
			_, found, gErr := engStorage.Get(ctx, bKey)
			return found, gErr
		},
	)
	if err != nil {
		return plan, err
	}
	if err := s.appendRollupPlanForDoc(ctx, engStorage, docID, oldRaw, hadOld, newRaw, hasNew, &plan); err != nil {
		return plan, err
	}
	return plan, nil
}

func (s *PebbleStore) applyVectorPlanLocked(
	ctx context.Context,
	engStorage storage.StorageEngine,
	tb *TrackedBatch,
	ovPtr **vecBatchOverlay,
	docID string,
	oldRaw []byte, hadOld bool,
	newRaw []byte, hasNew bool,
	vecSpecs []IndexSpec,
) error {
	if len(vecSpecs) == 0 {
		return nil
	}
	if *ovPtr == nil {
		*ovPtr = newVecBatchOverlay(engStorage, tb)
	}
	for _, vs := range vecSpecs {
		if err := applyVectorDocMutation(ctx, *ovPtr, s.colID, docID, oldRaw, hadOld, newRaw, hasNew, vs); err != nil {
			return err
		}
	}
	return nil
}

func (s *PebbleStore) persistCatalogMetaLocked(tb *TrackedBatch, indexes []IndexSpec, schema *CollectionSchema) error {
	meta := CollectionMeta{
		ID:           s.colID,
		Name:         s.colName,
		CreatedAt:    s.createdAt,
		NextIdxID:    s.nextIdxID,
		NextRollupID: s.nextRollupID,
		Indexes:      indexes,
		Rollups:      s.rollups,
		Schema:       schema,
	}
	raw, err := bson.Marshal(meta)
	if err != nil {
		return err
	}
	return tb.Set(storage.EncodeMetaKey(storage.MetaCatalog, []byte(s.colName)), storage.EncodeCheckedBytes(raw))
}

func (s *PebbleStore) persistCatalogLocked(ctx context.Context, tb *TrackedBatch) error {
	_ = ctx
	return s.persistCatalogMetaLocked(tb, s.indexes, s.schema)
}

func (s *PebbleStore) applyLoadedStats(idxID uint32, st *IndexStats) {
	if st == nil {
		return
	}
	s.metaMu.Lock()
	// Retain only if idxID belongs to a registered index on this collection.
	for _, idx := range s.indexes {
		if idx.ID == idxID {
			s.statsByIdx[idxID] = st
			if int64(st.DocCount) > s.approxDocCount.Load() {
				s.approxDocCount.Store(int64(st.DocCount))
			}
			break
		}
	}
	s.metaMu.Unlock()
}

// =========================================================================
// POINT READS & SINGLE-DOC CRUD (MVCC + SCHEMA + UNIQUE + DURABLE PEBBLE)
// =========================================================================

func (s *PebbleStore) Get(key string) ([]byte, bool) {
	if key == "" || len(key) > MaxKeySize {
		return nil, false
	}
	bp := docKeyBufPool.Get().(*[]byte)
	docKey := storage.EncodeDocKeyInto(*bp, s.colID, key)
	defer func() {
		*bp = docKey
		docKeyBufPool.Put(bp)
	}()

	dc := s.engine.docCache
	var genBefore uint64
	if dc != nil {
		if cached, ok := dc.Lookup(docKey); ok {
			if rules := s.ttlRules.Load(); rules != nil && isPayloadExpiredTTL(cached, *rules, time.Now().UTC()) {
				dc.InvalidateKey(docKey)
				obs.Global.ReadOps.Add(1)
				return nil, false
			}
			out := make([]byte, len(cached))
			copy(out, cached)
			obs.Global.ReadOps.Add(1)
			obs.Global.DocsRead.Add(1)
			return out, true
		}
		genBefore = dc.ShardGen(docKey)
	}

	engStorage, err := s.engine.Storage()
	if err != nil {
		return nil, false
	}
	raw, found, gErr := engStorage.Get(context.Background(), docKey)
	obs.Global.ReadOps.Add(1)
	if gErr != nil || !found {
		return nil, false
	}
	payload, _, _, decErr := storage.DecodeRecordEnvelope(raw)
	if decErr != nil {
		slog.Error("Corrupted record detected on Get", "collection", s.colName, "key", key, "error", decErr)
		return nil, false
	}
	if rules := s.ttlRules.Load(); rules != nil && isPayloadExpiredTTL(payload, *rules, time.Now().UTC()) {
		return nil, false
	}
	if dc != nil {
		dc.PutIfGen(docKey, s.colID, payload, genBefore)
	}
	obs.Global.DocsRead.Add(1)
	return payload, true
}

// GetView verifies CRC32C in-place and invokes fn directly on the hot cache or Pebble value subslice without copying the payload.
// MVCC snapshot reads (snap != nil) strictly bypass docHotCache.
// Lazy TTL expiration is enforced automatically before invoking fn.
// The slice passed to fn is valid strictly for the duration of fn and MUST NOT be mutated or retained.
func (s *PebbleStore) GetView(ctx context.Context, snap storage.Snapshot, key string, fn func(payload []byte) error) (bool, error) {
	if key == "" || len(key) > MaxKeySize {
		return false, nil
	}
	bp := docKeyBufPool.Get().(*[]byte)
	docKey := storage.EncodeDocKeyInto(*bp, s.colID, key)

	rules := s.ttlRules.Load()
	var dc *docHotCache
	var genBefore uint64
	if snap == nil {
		dc = s.engine.docCache
		if dc != nil {
			if cached, ok := dc.Lookup(docKey); ok {
				if rules != nil && isPayloadExpiredTTL(cached, *rules, time.Now().UTC()) {
					dc.InvalidateKey(docKey)
					*bp = docKey
					docKeyBufPool.Put(bp)
					obs.Global.ReadOps.Add(1)
					return false, nil
				}
				*bp = docKey
				docKeyBufPool.Put(bp)
				obs.Global.ReadOps.Add(1)
				obs.Global.DocsRead.Add(1)
				if fn != nil {
					if err := fn(cached); err != nil {
						return true, err
					}
				}
				return true, nil
			}
			genBefore = dc.ShardGen(docKey)
		}
	}

	defer func() {
		*bp = docKey
		docKeyBufPool.Put(bp)
	}()

	var delivered bool
	var viewFnErr error
	viewCb := func(raw []byte) error {
		payloadView, _, _, decErr := storage.DecodeRecordEnvelopeView(raw)
		if decErr != nil {
			return decErr
		}
		if rules != nil && isPayloadExpiredTTL(payloadView, *rules, time.Now().UTC()) {
			return nil
		}
		if dc != nil && snap == nil {
			dc.PutIfGen(docKey, s.colID, payloadView, genBefore)
		}
		delivered = true
		if fn != nil {
			viewFnErr = fn(payloadView)
			return viewFnErr
		}
		return nil
	}

	var found bool
	var err error
	if snap != nil {
		found, err = snap.View(ctx, docKey, viewCb)
	} else {
		var engStorage storage.StorageEngine
		engStorage, err = s.engine.Storage()
		if err != nil {
			return false, err
		}
		found, err = engStorage.View(ctx, docKey, viewCb)
	}
	obs.Global.ReadOps.Add(1)
	if err != nil {
		if delivered && viewFnErr != nil && errors.Is(err, viewFnErr) {
			obs.Global.DocsRead.Add(1)
			return true, err
		}
		return false, err
	}
	if !found || !delivered {
		return false, nil
	}
	obs.Global.DocsRead.Add(1)
	return true, nil
}

func (s *PebbleStore) GetWithSnapshot(snap storage.Snapshot, key string) ([]byte, bool, error) {
	if key == "" || len(key) > MaxKeySize {
		return nil, false, nil
	}
	docKey := storage.EncodeDocKey(s.colID, key)
	raw, found, err := snap.Get(context.Background(), docKey)
	obs.Global.ReadOps.Add(1)
	if err != nil || !found {
		return nil, false, err
	}
	payload, _, _, decErr := storage.DecodeRecordEnvelope(raw)
	if decErr != nil {
		return nil, false, decErr
	}
	if rules := s.ttlRules.Load(); rules != nil && isPayloadExpiredTTL(payload, *rules, time.Now().UTC()) {
		return nil, false, nil
	}
	obs.Global.DocsRead.Add(1)
	return payload, true, nil
}

func (s *PebbleStore) GetMany(keys []string) map[string][]byte {
	result := make(map[string][]byte, len(keys))
	if len(keys) == 0 {
		return result
	}
	engStorage, err := s.engine.Storage()
	if err != nil {
		return result
	}
	ctx := context.Background()
	bp := docKeyBufPool.Get().(*[]byte)
	defer func() { docKeyBufPool.Put(bp) }()

	rules := s.ttlRules.Load()
	var now time.Time
	if rules != nil {
		now = time.Now().UTC()
	}
	dc := s.engine.docCache

	for _, k := range keys {
		if k == "" || len(k) > MaxKeySize {
			continue
		}
		if _, dup := result[k]; dup {
			continue
		}
		docKey := storage.EncodeDocKeyInto(*bp, s.colID, k)
		*bp = docKey
		var genBefore uint64
		if dc != nil {
			if cached, ok := dc.Lookup(docKey); ok {
				if rules != nil && isPayloadExpiredTTL(cached, *rules, now) {
					dc.InvalidateKey(docKey)
					continue
				}
				cp := make([]byte, len(cached))
				copy(cp, cached)
				result[k] = cp
				continue
			}
			genBefore = dc.ShardGen(docKey)
		}
		raw, found, gErr := engStorage.Get(ctx, docKey)
		if gErr != nil || !found {
			continue
		}
		payload, _, _, decErr := storage.DecodeRecordEnvelope(raw)
		if decErr != nil {
			slog.Error("Corrupted record detected on GetMany", "collection", s.colName, "key", k, "error", decErr)
			continue
		}
		if rules != nil && isPayloadExpiredTTL(payload, *rules, now) {
			continue
		}
		if dc != nil {
			dc.PutIfGen(docKey, s.colID, payload, genBefore)
		}
		result[k] = payload
	}
	obs.Global.ReadOps.Add(1)
	if len(result) > 0 {
		obs.Global.DocsRead.Add(uint64(len(result)))
	}
	return result
}

// GetManyOrdered reads unique valid keys in ascending lexicographical order over a single consistent snapshot,
// invoking fn with a zero-copy payload view (valid strictly during fn) and enforcing lazy TTL expiration.
func (s *PebbleStore) GetManyOrdered(ctx context.Context, snap storage.Snapshot, keys []string, fn func(key string, payloadView []byte) error) error {
	if len(keys) == 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	sortedKeys := make([]string, 0, len(keys))
	for _, k := range keys {
		if k == "" || len(k) > MaxKeySize {
			continue
		}
		sortedKeys = append(sortedKeys, k)
	}
	if len(sortedKeys) == 0 {
		return nil
	}
	sort.Strings(sortedKeys)
	// Deduplicate in-place after sorting.
	uniq := sortedKeys[:1]
	for _, k := range sortedKeys[1:] {
		if k != uniq[len(uniq)-1] {
			uniq = append(uniq, k)
		}
	}

	rules := s.ttlRules.Load()
	var now time.Time
	if rules != nil {
		now = time.Now().UTC()
	}

	bp := docKeyBufPool.Get().(*[]byte)
	defer func() { docKeyBufPool.Put(bp) }()

	// Strictly bypass docHotCache when reading inside an MVCC snapshot (snap != nil).
	var dc *docHotCache
	if snap == nil {
		dc = s.engine.docCache
	}
	if dc != nil && dc.InFlightWrites() == 0 {
		globalGen := dc.GlobalWriteGen()
		cachedPayloads := make([][]byte, len(uniq))
		allHit := true
		for i, k := range uniq {
			if i&255 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			docKey := storage.EncodeDocKeyInto(*bp, s.colID, k)
			*bp = docKey
			cached, ok := dc.Lookup(docKey)
			if !ok {
				allHit = false
				break
			}
			if rules != nil && isPayloadExpiredTTL(cached, *rules, now) {
				dc.InvalidateKey(docKey)
				allHit = false
				break
			}
			cachedPayloads[i] = cached
		}
		if allHit && dc.GlobalWriteGen() == globalGen && dc.InFlightWrites() == 0 {
			var readCount uint64
			for i, k := range uniq {
				if i&255 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				readCount++
				if fn != nil {
					if err := fn(k, cachedPayloads[i]); err != nil {
						obs.Global.ReadOps.Add(1)
						obs.Global.DocsRead.Add(readCount)
						return err
					}
				}
			}
			obs.Global.ReadOps.Add(1)
			if readCount > 0 {
				obs.Global.DocsRead.Add(readCount)
			}
			return nil
		}
	}

	var shardGens [numDocCacheShards]uint64
	if dc != nil {
		dc.SnapshotShardGens(&shardGens)
	}

	activeSnap := snap
	if activeSnap == nil {
		engStorage, err := s.engine.Storage()
		if err != nil {
			return err
		}
		ownSnap, err := engStorage.NewSnapshot(ctx)
		if err != nil {
			return err
		}
		defer ownSnap.Close()
		activeSnap = ownSnap
	}

	var readCount uint64
	for i, k := range uniq {
		if i&255 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		docKey := storage.EncodeDocKeyInto(*bp, s.colID, k)
		*bp = docKey
		var cbErr error
		found, err := activeSnap.View(ctx, docKey, func(raw []byte) error {
			payloadView, _, _, decErr := storage.DecodeRecordEnvelopeView(raw)
			if decErr != nil {
				slog.Error("Corrupted record detected on GetManyOrdered", "collection", s.colName, "key", k, "error", decErr)
				return decErr
			}
			if rules != nil && isPayloadExpiredTTL(payloadView, *rules, now) {
				return nil
			}
			if dc != nil {
				dc.PutIfGen(docKey, s.colID, payloadView, shardGens[docCacheShardIndex(docKey)])
			}
			readCount++
			if fn != nil {
				cbErr = fn(k, payloadView)
				return cbErr
			}
			return nil
		})
		if err != nil {
			return err
		}
		_ = found
		if cbErr != nil {
			return cbErr
		}
	}
	obs.Global.ReadOps.Add(1)
	if readCount > 0 {
		obs.Global.DocsRead.Add(readCount)
	}
	return nil
}

type docOpKind byte

const (
	opUpsert docOpKind = iota + 1
	opInsert
	opUpdate
	opPatch
	opDelete
)

func (s *PebbleStore) execSingleOp(kind docOpKind, key string, value []byte, patchFn func([]byte) ([]byte, error)) ([]byte, error) {
	if key == "" || len(key) > MaxKeySize {
		return nil, ErrInvalidKey
	}
	if kind == opDelete {
		if err := s.engine.CheckWritable(); err != nil {
			return nil, err
		}
	} else {
		if err := s.engine.CheckQuotaForGrowth(); err != nil {
			return nil, err
		}
	}

	ctx := context.Background()
	docKey := storage.EncodeDocKey(s.colID, key)

	// Retry loop handles the rare case where Patch mutates a UNIQUE field and needs a wider lock set
	// acquired in strictly ascending stripe order (deadlock-free).
	extraLockKeys := [][]byte(nil)
	for attempt := 0; attempt < 5; attempt++ {
		preSpecs := s.snapshotIndexes(true)

		lockKeys := make([][]byte, 0, 1+len(extraLockKeys)+4)
		lockKeys = append(lockKeys, docKey)
		lockKeys = append(lockKeys, extraLockKeys...)
		if kind != opDelete && kind != opPatch && len(value) > 0 && s.hasUniqueIndex() {
			lockKeys = append(lockKeys, collectCandidateUniqueKeys(s.colID, key, value, preSpecs)...)
		}

		unlock := s.engine.LockKeys(lockKeys)
		if s.dropped.Load() {
			unlock()
			return nil, fmt.Errorf("%w: collection '%s' was dropped", ErrKeyNotFound, s.colName)
		}
		// Snapshot active+BUILDING indexes and schema AFTER acquiring LockKeys so LockAllStripes() in CreateIndexEx
		// forms an airtight barrier with zero missed dual-writes!
		allSpecs := s.snapshotIndexes(true)
		schema := s.currentSchema()

		engStorage, err := s.engine.Storage()
		if err != nil {
			unlock()
			return nil, err
		}

		existingEnv, exists, gErr := engStorage.Get(ctx, docKey)
		if gErr != nil {
			unlock()
			return nil, gErr
		}

		var oldPayload []byte
		var oldCreatedNano int64
		if exists {
			var decErr error
			oldPayload, oldCreatedNano, _, decErr = storage.DecodeRecordEnvelope(existingEnv)
			if decErr != nil {
				unlock()
				return nil, decErr
			}
		}

		now := time.Now().UTC()
		isExpired := exists && s.IsPayloadExpiredTTL(oldPayload, now)
		logicalExists := exists && !isExpired

		switch kind {
		case opInsert:
			if logicalExists {
				unlock()
				return nil, fmt.Errorf("%w: key '%s' in collection '%s'", ErrKeyExists, key, s.colName)
			}
		case opUpdate, opPatch:
			if !logicalExists {
				unlock()
				return nil, fmt.Errorf("%w: key '%s' in collection '%s'", ErrKeyNotFound, key, s.colName)
			}
		case opDelete:
			if !exists {
				unlock()
				return nil, fmt.Errorf("%w: key '%s' in collection '%s'", ErrKeyNotFound, key, s.colName)
			}
		}

		if kind == opDelete {
			plan, pErr := s.computePlanForDoc(ctx, engStorage, key, oldPayload, true, nil, false, allSpecs)
			if pErr != nil {
				unlock()
				return nil, pErr
			}
			if len(plan.UniqueDeletes) > 0 {
				lockedStripes := make(map[uint32]struct{}, len(lockKeys))
				for _, lk := range lockKeys {
					lockedStripes[hashKeyStripe(lk)] = struct{}{}
				}
				var needed [][]byte
				for _, dk := range plan.UniqueDeletes {
					if _, ok := lockedStripes[hashKeyStripe(dk)]; !ok {
						needed = append(needed, dk)
					}
				}
				if len(needed) > 0 {
					unlock()
					extraLockKeys = append(extraLockKeys, needed...)
					continue
				}
			}
			if len(plan.VectorSpecs) > 0 {
				s.vecMu.Lock()
			}
			tb, bErr := s.engine.NewTrackedBatch(len(plan.UniqueDeletes) > 0)
			if bErr != nil {
				if len(plan.VectorSpecs) > 0 {
					s.vecMu.Unlock()
				}
				unlock()
				return nil, bErr
			}
			if err := tb.Delete(docKey); err != nil {
				_ = tb.Close()
				if len(plan.VectorSpecs) > 0 {
					s.vecMu.Unlock()
				}
				unlock()
				return nil, err
			}
			if err := verifyAndApplyIndexPlan(tb, key, plan); err != nil {
				_ = tb.Close()
				if len(plan.VectorSpecs) > 0 {
					s.vecMu.Unlock()
				}
				unlock()
				return nil, err
			}
			var vecOv *vecBatchOverlay
			if err := s.applyVectorPlanLocked(ctx, engStorage, tb, &vecOv, key, oldPayload, true, nil, false, plan.VectorSpecs); err != nil {
				_ = tb.Close()
				if len(plan.VectorSpecs) > 0 {
					s.vecMu.Unlock()
				}
				unlock()
				return nil, err
			}
			seq := s.engine.BeginInFlightCommit()
			commitErr := tb.Commit(ctx)
			committed := commitErr == nil || tb.CommittedLocally()
			_ = tb.Close()
			if len(plan.VectorSpecs) > 0 {
				s.vecMu.Unlock()
			}
			if committed {
				s.engine.RecordCommitLog([]string{string(docKey)}, seq)
				s.approxDocCount.Add(-1)
				s.mutCounter.Add(1)
				obs.Global.WriteOps.Add(1)
				obs.Global.DocsWritten.Add(1)
				s.engine.RefreshDiskBytes()
			}
			s.engine.EndInFlightCommit(seq)
			unlock()
			return nil, commitErr
		}

		targetVal := value
		if kind == opPatch {
			if patchFn == nil {
				unlock()
				return nil, errors.New("missing patch function")
			}
			var pErr error
			targetVal, pErr = patchFn(oldPayload)
			if pErr != nil {
				unlock()
				return nil, pErr
			}
		}

		if err := ValidateDocumentSchema(s.colName, targetVal, schema); err != nil {
			unlock()
			return nil, err
		}

		plan, pErr := s.computePlanForDoc(ctx, engStorage, key, oldPayload, exists, targetVal, true, allSpecs)
		if pErr != nil {
			unlock()
			return nil, pErr
		}

		// If the operation produced UNIQUE keys whose stripes weren't in lockKeys, acquire the full sorted lock set cleanly.
		if len(plan.UniqueChecks) > 0 || len(plan.UniqueDeletes) > 0 {
			missing := false
			lockedStripes := make(map[uint32]struct{}, len(lockKeys))
			for _, lk := range lockKeys {
				lockedStripes[hashKeyStripe(lk)] = struct{}{}
			}
			var needed [][]byte
			for _, uc := range plan.UniqueChecks {
				if _, ok := lockedStripes[hashKeyStripe(uc.Key)]; !ok {
					missing = true
					needed = append(needed, uc.Key)
				}
			}
			for _, dk := range plan.UniqueDeletes {
				if _, ok := lockedStripes[hashKeyStripe(dk)]; !ok {
					missing = true
					needed = append(needed, dk)
				}
			}
			if missing {
				unlock()
				extraLockKeys = append(extraLockKeys, needed...)
				continue
			}
		}

		createdNano := now.UnixNano()
		if logicalExists && oldCreatedNano != 0 {
			createdNano = oldCreatedNano
		}

		if len(plan.VectorSpecs) > 0 {
			s.vecMu.Lock()
		}
		tb, bErr := s.engine.NewTrackedBatch(len(plan.UniqueChecks) > 0 || len(plan.UniqueDeletes) > 0)
		if bErr != nil {
			if len(plan.VectorSpecs) > 0 {
				s.vecMu.Unlock()
			}
			unlock()
			return nil, bErr
		}

		seq := s.engine.BeginInFlightCommit()
		env := storage.EncodeRecordEnvelope(targetVal, createdNano, seq)

		if err := verifyAndApplyIndexPlan(tb, key, plan); err != nil {
			_ = tb.Close()
			s.engine.EndInFlightCommit(seq)
			if len(plan.VectorSpecs) > 0 {
				s.vecMu.Unlock()
			}
			unlock()
			return nil, err
		}
		var vecOv *vecBatchOverlay
		if err := s.applyVectorPlanLocked(ctx, engStorage, tb, &vecOv, key, oldPayload, exists, targetVal, true, plan.VectorSpecs); err != nil {
			_ = tb.Close()
			s.engine.EndInFlightCommit(seq)
			if len(plan.VectorSpecs) > 0 {
				s.vecMu.Unlock()
			}
			unlock()
			return nil, err
		}
		if err := tb.Set(docKey, env); err != nil {
			_ = tb.Close()
			s.engine.EndInFlightCommit(seq)
			if len(plan.VectorSpecs) > 0 {
				s.vecMu.Unlock()
			}
			unlock()
			return nil, err
		}
		if tb.IsTracking() {
			var diff *UpdateDiff
			if logicalExists {
				diff = ComputeBSONUpdateDiff(oldPayload, targetVal)
			}
			tb.RecordCDCMeta(docKey, logicalExists, diff)
		}

		commitErr := tb.Commit(ctx)
		committed := commitErr == nil || tb.CommittedLocally()
		_ = tb.Close()
		if len(plan.VectorSpecs) > 0 {
			s.vecMu.Unlock()
		}
		if committed {
			s.engine.RecordCommitLog([]string{string(docKey)}, seq)
			if !exists {
				s.approxDocCount.Add(1)
			}
			s.mutCounter.Add(1)
			obs.Global.WriteOps.Add(1)
			obs.Global.DocsWritten.Add(1)
		}
		s.engine.EndInFlightCommit(seq)
		unlock()
		if commitErr != nil {
			return nil, commitErr
		}
		return targetVal, nil
	}
	return nil, errors.New("exceeded lock-upgrade retry attempts on patch")
}

func (s *PebbleStore) Set(key string, value []byte) error {
	_, err := s.execSingleOp(opUpsert, key, value, nil)
	return err
}

func (s *PebbleStore) Insert(key string, value []byte) error {
	_, err := s.execSingleOp(opInsert, key, value, nil)
	return err
}

func (s *PebbleStore) Patch(key string, patchFn func(existing []byte) ([]byte, error)) ([]byte, error) {
	return s.execSingleOp(opPatch, key, nil, patchFn)
}

func (s *PebbleStore) Delete(key string) error {
	_, err := s.execSingleOp(opDelete, key, nil, nil)
	return err
}

// Mutate executes an atomic single-RTT conditional update or upsert under striped LockKeys with automatic
// UNIQUE lock-upgrade, strict schema validation, differential index updates, and exact CommitLSN tracking.
func (s *PebbleStore) Mutate(key string, opts MutateOptions) (MutateResult, error) {
	if opts.Update == nil {
		return MutateResult{}, fmt.Errorf("%w: missing update plan", ErrInvalidUpdateOp)
	}
	if len(key) > MaxKeySize {
		return MutateResult{}, ErrInvalidKey
	}
	if key == "" && !opts.Upsert {
		return MutateResult{}, ErrInvalidKey
	}
	retMode := strings.ToLower(strings.TrimSpace(opts.ReturnDocument))
	if retMode == "" {
		retMode = "after"
	} else if retMode != "after" && retMode != "before" && retMode != "none" {
		return MutateResult{}, fmt.Errorf("%w: invalid return_document '%s' (must be 'after', 'before', or 'none')", ErrInvalidUpdateOp, opts.ReturnDocument)
	}

	if err := s.engine.CheckQuotaForGrowth(); err != nil {
		return MutateResult{}, err
	}

	candidateKey := key
	if candidateKey == "" {
		candidateKey = uuid.New().String()
	}

	ctx := context.Background()
	docKey := storage.EncodeDocKey(s.colID, candidateKey)
	var extraLockKeys [][]byte

	for attempt := 0; attempt < 5; attempt++ {
		lockKeys := make([][]byte, 0, 1+len(extraLockKeys)+4)
		lockKeys = append(lockKeys, docKey)
		lockKeys = append(lockKeys, extraLockKeys...)

		unlock := s.engine.LockKeys(lockKeys)
		if s.dropped.Load() {
			unlock()
			return MutateResult{}, fmt.Errorf("%w: collection '%s' was dropped", ErrKeyNotFound, s.colName)
		}
		allSpecs := s.snapshotIndexes(true)
		schema := s.currentSchema()

		engStorage, err := s.engine.Storage()
		if err != nil {
			unlock()
			return MutateResult{}, err
		}

		existingEnv, exists, gErr := engStorage.Get(ctx, docKey)
		if gErr != nil {
			unlock()
			return MutateResult{}, gErr
		}

		var oldPayload []byte
		var oldCreatedNano int64
		if exists {
			var decErr error
			oldPayload, oldCreatedNano, _, decErr = storage.DecodeRecordEnvelope(existingEnv)
			if decErr != nil {
				unlock()
				return MutateResult{}, decErr
			}
		}

		now := time.Now().UTC()
		isExpired := exists && s.IsPayloadExpiredTTL(oldPayload, now)
		logicalExists := exists && !isExpired

		if len(opts.Condition) > 0 {
			var condTarget bson.Raw
			if logicalExists {
				condTarget = bson.Raw(oldPayload)
			} else {
				emptyDoc, _ := bson.Marshal(bson.D{})
				condTarget = bson.Raw(emptyDoc)
			}
			condOK, cErr := MatchesCondition(condTarget, opts.Condition)
			if cErr != nil {
				unlock()
				return MutateResult{}, cErr
			}
			if !condOK {
				unlock()
				return MutateResult{
					Matched: false,
					Exists:  logicalExists,
					Key:     candidateKey,
				}, nil
			}
		}

		if !logicalExists && !opts.Upsert {
			unlock()
			return MutateResult{
				Matched: false,
				Exists:  false,
				Key:     candidateKey,
			}, nil
		}

		var basePayload []byte
		if logicalExists {
			basePayload = oldPayload
		}
		targetVal, diff, applyErr := opts.Update.Apply(basePayload, candidateKey, now, !logicalExists)
		if applyErr != nil {
			unlock()
			return MutateResult{}, applyErr
		}

		modified := !logicalExists || !bytes.Equal(oldPayload, targetVal)
		if !modified {
			curLSN := s.engine.LastLSN()
			unlock()
			var retDoc []byte
			if retMode == "after" || retMode == "before" {
				retDoc = oldPayload
			}
			return MutateResult{
				Matched:   true,
				Modified:  false,
				Upserted:  false,
				Exists:    true,
				Key:       candidateKey,
				CommitLSN: curLSN,
				Document:  retDoc,
				Diff:      diff,
			}, nil
		}

		if err := ValidateDocumentSchema(s.colName, targetVal, schema); err != nil {
			unlock()
			return MutateResult{}, err
		}

		plan, pErr := s.computePlanForDoc(ctx, engStorage, candidateKey, oldPayload, exists, targetVal, true, allSpecs)
		if pErr != nil {
			unlock()
			return MutateResult{}, pErr
		}

		if len(plan.UniqueChecks) > 0 || len(plan.UniqueDeletes) > 0 {
			missing := false
			lockedStripes := make(map[uint32]struct{}, len(lockKeys))
			for _, lk := range lockKeys {
				lockedStripes[hashKeyStripe(lk)] = struct{}{}
			}
			var needed [][]byte
			for _, uc := range plan.UniqueChecks {
				if _, ok := lockedStripes[hashKeyStripe(uc.Key)]; !ok {
					missing = true
					needed = append(needed, uc.Key)
				}
			}
			for _, dk := range plan.UniqueDeletes {
				if _, ok := lockedStripes[hashKeyStripe(dk)]; !ok {
					missing = true
					needed = append(needed, dk)
				}
			}
			if missing {
				unlock()
				extraLockKeys = append(extraLockKeys, needed...)
				continue
			}
		}

		createdNano := now.UnixNano()
		if logicalExists && oldCreatedNano != 0 {
			createdNano = oldCreatedNano
		}

		if len(plan.VectorSpecs) > 0 {
			s.vecMu.Lock()
		}
		tb, bErr := s.engine.NewTrackedBatch(len(plan.UniqueChecks) > 0 || len(plan.UniqueDeletes) > 0)
		if bErr != nil {
			if len(plan.VectorSpecs) > 0 {
				s.vecMu.Unlock()
			}
			unlock()
			return MutateResult{}, bErr
		}

		seq := s.engine.BeginInFlightCommit()
		env := storage.EncodeRecordEnvelope(targetVal, createdNano, seq)

		if err := verifyAndApplyIndexPlan(tb, candidateKey, plan); err != nil {
			_ = tb.Close()
			s.engine.EndInFlightCommit(seq)
			if len(plan.VectorSpecs) > 0 {
				s.vecMu.Unlock()
			}
			unlock()
			return MutateResult{}, err
		}
		var vecOv *vecBatchOverlay
		if err := s.applyVectorPlanLocked(ctx, engStorage, tb, &vecOv, candidateKey, oldPayload, exists, targetVal, true, plan.VectorSpecs); err != nil {
			_ = tb.Close()
			s.engine.EndInFlightCommit(seq)
			if len(plan.VectorSpecs) > 0 {
				s.vecMu.Unlock()
			}
			unlock()
			return MutateResult{}, err
		}
		if err := tb.Set(docKey, env); err != nil {
			_ = tb.Close()
			s.engine.EndInFlightCommit(seq)
			if len(plan.VectorSpecs) > 0 {
				s.vecMu.Unlock()
			}
			unlock()
			return MutateResult{}, err
		}
		if tb.IsTracking() {
			tb.RecordCDCMeta(docKey, logicalExists, diff)
		}

		commitErr := tb.Commit(ctx)
		committed := commitErr == nil || tb.CommittedLocally()
		assignedLSN := tb.AssignedLSN()
		_ = tb.Close()
		if len(plan.VectorSpecs) > 0 {
			s.vecMu.Unlock()
		}
		if committed {
			s.engine.RecordCommitLog([]string{string(docKey)}, seq)
			if !exists {
				s.approxDocCount.Add(1)
			}
			s.mutCounter.Add(1)
			obs.Global.WriteOps.Add(1)
			obs.Global.DocsWritten.Add(1)
		}
		s.engine.EndInFlightCommit(seq)
		unlock()
		if commitErr != nil {
			return MutateResult{}, commitErr
		}

		var retDoc []byte
		switch retMode {
		case "after":
			retDoc = targetVal
		case "before":
			if logicalExists {
				retDoc = oldPayload
			}
		case "none":
			retDoc = nil
		}

		return MutateResult{
			Matched:   logicalExists,
			Modified:  true,
			Upserted:  !logicalExists,
			Exists:    logicalExists,
			Key:       candidateKey,
			CommitLSN: assignedLSN,
			Document:  retDoc,
			Diff:      diff,
		}, nil
	}
	return MutateResult{}, errors.New("exceeded lock-upgrade retry attempts on mutate")
}

// =========================================================================
// BULK OPERATIONS (SINGLE ATOMIC PEBBLE BATCH = 1 FSYNC!)
// =========================================================================

func (s *PebbleStore) SetMany(items map[string][]byte) (int, int, error) {
	if len(items) == 0 {
		return 0, 0, nil
	}
	if err := s.engine.CheckQuotaForGrowth(); err != nil {
		return 0, 0, err
	}

	sortedKeys := make([]string, 0, len(items))
	for k := range items {
		if k == "" || len(k) > MaxKeySize {
			return 0, 0, ErrInvalidKey
		}
		sortedKeys = append(sortedKeys, k)
	}
	sort.Strings(sortedKeys)

	docKeys := make([][]byte, len(sortedKeys))
	for i, k := range sortedKeys {
		docKeys[i] = storage.EncodeDocKey(s.colID, k)
	}

	var extraLockKeys [][]byte
	for attempt := 0; attempt < 5; attempt++ {
		preSpecs := s.snapshotIndexes(true)
		preHasUnique := s.hasUniqueIndex()

		lockKeys := make([][]byte, 0, len(sortedKeys)*2+len(extraLockKeys))
		lockKeys = append(lockKeys, extraLockKeys...)
		for i, k := range sortedKeys {
			lockKeys = append(lockKeys, docKeys[i])
			if preHasUnique {
				lockKeys = append(lockKeys, collectCandidateUniqueKeys(s.colID, k, items[k], preSpecs)...)
			}
		}

		lockedStripes := make(map[uint32]struct{}, len(lockKeys))
		for _, lk := range lockKeys {
			lockedStripes[hashKeyStripe(lk)] = struct{}{}
		}

		unlock := s.engine.LockKeys(lockKeys)
		if s.dropped.Load() {
			unlock()
			return 0, 0, fmt.Errorf("%w: collection '%s' was dropped", ErrKeyNotFound, s.colName)
		}
		allSpecs := s.snapshotIndexes(true)
		schema := s.currentSchema()
		hasUnique := s.hasUniqueIndex()

		if schema != nil {
			for _, k := range sortedKeys {
				if err := ValidateDocumentSchema(s.colName, items[k], schema); err != nil {
					unlock()
					return 0, 0, err
				}
			}
		}

		engStorage, err := s.engine.Storage()
		if err != nil {
			unlock()
			return 0, 0, err
		}
		hasVec := s.hasVectorIndex()
		if hasVec {
			s.vecMu.Lock()
		}
		unlockAll := func() {
			if hasVec {
				s.vecMu.Unlock()
			}
			unlock()
		}

		ctx := context.Background()
		tb, err := s.engine.NewTrackedBatch(hasUnique)
		if err != nil {
			unlockAll()
			return 0, 0, err
		}

		now := time.Now().UTC()
		nowNano := now.UnixNano()
		seq := s.engine.BeginInFlightCommit()

		inserted := 0
		physInserted := int64(0)
		duplicated := 0
		writtenDocKeys := make([]string, 0, len(sortedKeys))
		var missingUniqueKeys [][]byte
		var vecOv *vecBatchOverlay
		var opErr error

		for i, k := range sortedKeys {
			dk := docKeys[i]
			existingEnv, exists, gErr := tb.Get(dk)
			if gErr != nil {
				opErr = gErr
				break
			}
			var oldPayload []byte
			var hadOld bool
			if exists {
				var decErr error
				oldPayload, _, _, decErr = storage.DecodeRecordEnvelope(existingEnv)
				if decErr != nil {
					opErr = decErr
					break
				}
				if !s.IsPayloadExpiredTTL(oldPayload, now) {
					duplicated++
					continue
				}
				hadOld = true
			}
			val := items[k]
			plan, pErr := s.computePlanForDoc(ctx, engStorage, k, oldPayload, hadOld, val, true, allSpecs)
			if pErr != nil {
				opErr = pErr
				break
			}
			for _, uc := range plan.UniqueChecks {
				if _, ok := lockedStripes[hashKeyStripe(uc.Key)]; !ok {
					missingUniqueKeys = append(missingUniqueKeys, uc.Key)
				}
			}
			for _, udk := range plan.UniqueDeletes {
				if _, ok := lockedStripes[hashKeyStripe(udk)]; !ok {
					missingUniqueKeys = append(missingUniqueKeys, udk)
				}
			}
			if len(missingUniqueKeys) > 0 {
				continue
			}
			if err := verifyAndApplyIndexPlan(tb, k, plan); err != nil {
				opErr = err
				break
			}
			if err := s.applyVectorPlanLocked(ctx, engStorage, tb, &vecOv, k, oldPayload, hadOld, val, true, plan.VectorSpecs); err != nil {
				opErr = err
				break
			}
			env := storage.EncodeRecordEnvelope(val, nowNano, seq)
			if err := tb.Set(dk, env); err != nil {
				opErr = err
				break
			}
			if tb.IsTracking() {
				tb.RecordCDCMeta(dk, false, nil)
			}
			inserted++
			if !hadOld {
				physInserted++
			}
			writtenDocKeys = append(writtenDocKeys, string(dk))
		}

		if opErr != nil {
			_ = tb.Close()
			s.engine.EndInFlightCommit(seq)
			unlockAll()
			return 0, 0, opErr
		}
		if len(missingUniqueKeys) > 0 {
			_ = tb.Close()
			s.engine.EndInFlightCommit(seq)
			unlockAll()
			extraLockKeys = append(extraLockKeys, missingUniqueKeys...)
			continue
		}

		if inserted == 0 {
			_ = tb.Close()
			s.engine.EndInFlightCommit(seq)
			unlockAll()
			return 0, duplicated, nil
		}
		commitErr := tb.Commit(ctx)
		committed := commitErr == nil || tb.CommittedLocally()
		_ = tb.Close()
		if committed {
			s.engine.RecordCommitLog(writtenDocKeys, seq)
			if physInserted > 0 {
				s.approxDocCount.Add(physInserted)
			}
			s.mutCounter.Add(uint64(inserted))
			obs.Global.WriteOps.Add(1)
			obs.Global.DocsWritten.Add(uint64(inserted))
		}
		s.engine.EndInFlightCommit(seq)
		unlockAll()
		if commitErr != nil {
			return 0, 0, commitErr
		}
		return inserted, duplicated, nil
	}
	return 0, 0, errors.New("exceeded lock-upgrade retry attempts during SetMany")
}

// PatchMany atomically reads, patches, validates schema & UNIQUE constraints, and commits multiple documents
// under sorted striped LockKeys with automatic lock-upgrade for composite/merged UNIQUE keys (P1-04 & P2-03).
func (s *PebbleStore) PatchMany(patches map[string]func(existing []byte) ([]byte, error)) (int, []string, error) {
	if len(patches) == 0 {
		return 0, nil, nil
	}
	if err := s.engine.CheckQuotaForGrowth(); err != nil {
		return 0, nil, err
	}

	sortedKeys := make([]string, 0, len(patches))
	for k, fn := range patches {
		if k == "" || len(k) > MaxKeySize {
			return 0, nil, ErrInvalidKey
		}
		if fn == nil {
			return 0, nil, errors.New("missing patch function")
		}
		sortedKeys = append(sortedKeys, k)
	}
	sort.Strings(sortedKeys)

	docKeys := make([][]byte, len(sortedKeys))
	for i, k := range sortedKeys {
		docKeys[i] = storage.EncodeDocKey(s.colID, k)
	}

	ctx := context.Background()
	var extraLockKeys [][]byte

	for attempt := 0; attempt < 5; attempt++ {
		lockKeys := make([][]byte, 0, len(docKeys)+len(extraLockKeys))
		lockKeys = append(lockKeys, docKeys...)
		lockKeys = append(lockKeys, extraLockKeys...)

		lockedStripes := make(map[uint32]struct{}, len(lockKeys))
		for _, lk := range lockKeys {
			lockedStripes[hashKeyStripe(lk)] = struct{}{}
		}

		unlock := s.engine.LockKeys(lockKeys)
		if s.dropped.Load() {
			unlock()
			return 0, nil, fmt.Errorf("%w: collection '%s' was dropped", ErrKeyNotFound, s.colName)
		}
		allSpecs := s.snapshotIndexes(true)
		schema := s.currentSchema()
		hasUnique := s.hasUniqueIndex()

		engStorage, sErr := s.engine.Storage()
		if sErr != nil {
			unlock()
			return 0, nil, sErr
		}
		hasVec := s.hasVectorIndex()
		if hasVec {
			s.vecMu.Lock()
		}
		unlockAll := func() {
			if hasVec {
				s.vecMu.Unlock()
			}
			unlock()
		}

		tb, err := s.engine.NewTrackedBatch(true)
		if err != nil {
			unlockAll()
			return 0, nil, err
		}

		now := time.Now().UTC()
		nowNano := now.UnixNano()
		seq := s.engine.BeginInFlightCommit()

		updated := 0
		var failedKeys []string
		writtenDocKeys := make([]string, 0, len(sortedKeys))
		var missingUniqueKeys [][]byte
		var vecOv *vecBatchOverlay
		var opErr error
		_ = hasUnique

		for i, k := range sortedKeys {
			dk := docKeys[i]
			existingEnv, exists, gErr := tb.Get(dk)
			if gErr != nil {
				opErr = gErr
				break
			}
			if !exists {
				failedKeys = append(failedKeys, k)
				continue
			}
			oldPayload, oldCreatedNano, _, decErr := storage.DecodeRecordEnvelope(existingEnv)
			if decErr != nil {
				opErr = decErr
				break
			}
			if s.IsPayloadExpiredTTL(oldPayload, now) {
				failedKeys = append(failedKeys, k)
				continue
			}
			newVal, pFnErr := patches[k](oldPayload)
			if pFnErr != nil {
				opErr = pFnErr
				break
			}
			if err := ValidateDocumentSchema(s.colName, newVal, schema); err != nil {
				opErr = err
				break
			}
			plan, pErr := s.computePlanForDoc(ctx, engStorage, k, oldPayload, true, newVal, true, allSpecs)
			if pErr != nil {
				opErr = pErr
				break
			}
			for _, uc := range plan.UniqueChecks {
				if _, ok := lockedStripes[hashKeyStripe(uc.Key)]; !ok {
					missingUniqueKeys = append(missingUniqueKeys, uc.Key)
				}
			}
			for _, udk := range plan.UniqueDeletes {
				if _, ok := lockedStripes[hashKeyStripe(udk)]; !ok {
					missingUniqueKeys = append(missingUniqueKeys, udk)
				}
			}
			if len(missingUniqueKeys) > 0 {
				continue
			}
			if err := verifyAndApplyIndexPlan(tb, k, plan); err != nil {
				opErr = err
				break
			}
			if err := s.applyVectorPlanLocked(ctx, engStorage, tb, &vecOv, k, oldPayload, true, newVal, true, plan.VectorSpecs); err != nil {
				opErr = err
				break
			}
			createdNano := oldCreatedNano
			if createdNano == 0 {
				createdNano = nowNano
			}
			env := storage.EncodeRecordEnvelope(newVal, createdNano, seq)
			if err := tb.Set(dk, env); err != nil {
				opErr = err
				break
			}
			if tb.IsTracking() {
				tb.RecordCDCMeta(dk, true, ComputeBSONUpdateDiff(oldPayload, newVal))
			}
			updated++
			writtenDocKeys = append(writtenDocKeys, string(dk))
		}

		if opErr != nil {
			_ = tb.Close()
			s.engine.EndInFlightCommit(seq)
			unlockAll()
			return 0, nil, opErr
		}
		if len(missingUniqueKeys) > 0 {
			_ = tb.Close()
			s.engine.EndInFlightCommit(seq)
			unlockAll()
			extraLockKeys = append(extraLockKeys, missingUniqueKeys...)
			continue
		}

		var commitErr error
		if updated > 0 {
			commitErr = tb.Commit(ctx)
			committed := commitErr == nil || tb.CommittedLocally()
			if committed {
				s.engine.RecordCommitLog(writtenDocKeys, seq)
				s.mutCounter.Add(uint64(updated))
				obs.Global.WriteOps.Add(1)
				obs.Global.DocsWritten.Add(uint64(updated))
			}
		}
		_ = tb.Close()
		s.engine.EndInFlightCommit(seq)
		unlockAll()
		if commitErr != nil {
			return 0, nil, commitErr
		}
		return updated, failedKeys, nil
	}
	return 0, nil, errors.New("exceeded lock-upgrade retry attempts during PatchMany")
}

func (s *PebbleStore) DeleteMany(keys []string) (int, error) {
	return s.deleteManyInternal(keys, nil)
}

func (s *PebbleStore) deleteExpiredMany(keys []string, now time.Time) (int, error) {
	return s.deleteManyInternal(keys, &now)
}

func (s *PebbleStore) deleteManyInternal(keys []string, ttlNow *time.Time) (int, error) {
	if len(keys) == 0 {
		return 0, nil
	}
	if err := s.engine.CheckWritable(); err != nil {
		return 0, err
	}

	seen := make(map[string]struct{}, len(keys))
	sortedKeys := make([]string, 0, len(keys))
	for _, k := range keys {
		if k == "" || len(k) > MaxKeySize {
			return 0, ErrInvalidKey
		}
		if _, dup := seen[k]; !dup {
			seen[k] = struct{}{}
			sortedKeys = append(sortedKeys, k)
		}
	}
	sort.Strings(sortedKeys)

	docKeys := make([][]byte, len(sortedKeys))
	for i, k := range sortedKeys {
		docKeys[i] = storage.EncodeDocKey(s.colID, k)
	}

	ctx := context.Background()
	var extraLockKeys [][]byte
	for attempt := 0; attempt < 5; attempt++ {
		lockKeys := make([][]byte, 0, len(docKeys)+len(extraLockKeys))
		lockKeys = append(lockKeys, docKeys...)
		lockKeys = append(lockKeys, extraLockKeys...)

		lockedStripes := make(map[uint32]struct{}, len(lockKeys))
		for _, lk := range lockKeys {
			lockedStripes[hashKeyStripe(lk)] = struct{}{}
		}

		unlock := s.engine.LockKeys(lockKeys)
		if s.dropped.Load() {
			unlock()
			return 0, fmt.Errorf("%w: collection '%s' was dropped", ErrKeyNotFound, s.colName)
		}
		var activeTTLRules []ttlRule
		if ttlNow != nil {
			rulesPtr := s.ttlRules.Load()
			if rulesPtr == nil || len(*rulesPtr) == 0 {
				unlock()
				return 0, nil
			}
			activeTTLRules = *rulesPtr
		}
		allSpecs := s.snapshotIndexes(true)
		indexedBatch := s.hasBuildingUniqueIndex()

		engStorage, err := s.engine.Storage()
		if err != nil {
			unlock()
			return 0, err
		}
		hasVec := s.hasVectorIndex()
		if hasVec {
			s.vecMu.Lock()
		}
		unlockAll := func() {
			if hasVec {
				s.vecMu.Unlock()
			}
			unlock()
		}
		tb, err := s.engine.NewTrackedBatch(indexedBatch)
		if err != nil {
			unlockAll()
			return 0, err
		}

		seq := s.engine.BeginInFlightCommit()

		deleted := 0
		writtenDocKeys := make([]string, 0, len(sortedKeys))
		var missingUniqueKeys [][]byte
		var vecOv *vecBatchOverlay
		var opErr error

		for i, k := range sortedKeys {
			dk := docKeys[i]
			existingEnv, exists, gErr := engStorage.Get(ctx, dk)
			if gErr != nil {
				opErr = gErr
				break
			}
			if !exists {
				continue
			}
			oldPayload, _, _, decErr := storage.DecodeRecordEnvelope(existingEnv)
			if decErr != nil {
				opErr = decErr
				break
			}
			if ttlNow != nil && !isPayloadExpiredTTL(oldPayload, activeTTLRules, *ttlNow) {
				continue
			}
			plan, pErr := s.computePlanForDoc(ctx, engStorage, k, oldPayload, true, nil, false, allSpecs)
			if pErr != nil {
				opErr = pErr
				break
			}
			for _, udk := range plan.UniqueDeletes {
				if _, ok := lockedStripes[hashKeyStripe(udk)]; !ok {
					missingUniqueKeys = append(missingUniqueKeys, udk)
				}
			}
			if len(missingUniqueKeys) > 0 {
				continue
			}
			if err := tb.Delete(dk); err != nil {
				opErr = err
				break
			}
			if err := verifyAndApplyIndexPlan(tb, k, plan); err != nil {
				opErr = err
				break
			}
			if err := s.applyVectorPlanLocked(ctx, engStorage, tb, &vecOv, k, oldPayload, true, nil, false, plan.VectorSpecs); err != nil {
				opErr = err
				break
			}
			deleted++
			writtenDocKeys = append(writtenDocKeys, string(dk))
		}

		if opErr != nil {
			_ = tb.Close()
			s.engine.EndInFlightCommit(seq)
			unlockAll()
			return 0, opErr
		}
		if len(missingUniqueKeys) > 0 {
			_ = tb.Close()
			s.engine.EndInFlightCommit(seq)
			unlockAll()
			extraLockKeys = append(extraLockKeys, missingUniqueKeys...)
			continue
		}

		var commitErr error
		if deleted > 0 {
			commitErr = tb.Commit(ctx)
			committed := commitErr == nil || tb.CommittedLocally()
			if committed {
				s.engine.RecordCommitLog(writtenDocKeys, seq)
				s.approxDocCount.Add(-int64(deleted))
				s.mutCounter.Add(uint64(deleted))
				obs.Global.WriteOps.Add(1)
				obs.Global.DocsWritten.Add(uint64(deleted))
				s.engine.RefreshDiskBytes()

				// Hint non-blocking compaction after large deletes to keep LSM range scans fast!
				if deleted > 5000 {
					go func() {
						bgCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
						defer cancel()
						if st, sErr := s.engine.Storage(); sErr == nil {
							iStart, iEnd := storage.CollectionIndexRange(storage.NSIndex, s.colID)
							_ = st.CompactRange(bgCtx, iStart, iEnd)
						}
					}()
				}
			}
		}
		_ = tb.Close()
		s.engine.EndInFlightCommit(seq)
		unlockAll()
		if commitErr != nil {
			return 0, commitErr
		}
		return deleted, nil
	}
	return 0, errors.New("exceeded lock-upgrade retry attempts during DeleteMany")
}

// =========================================================================
// FULL & PARALLEL KEY-RANGE STREAMING (LOCK-FREE OVER PEBBLE SNAPSHOT)
// =========================================================================

func (s *PebbleStore) StreamAll(callback func(key string, value []byte) bool) {
	_ = s.StreamAllContext(context.Background(), callback)
}

func (s *PebbleStore) StreamAllContext(ctx context.Context, callback func(key string, value []byte) bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	engStorage, err := s.engine.Storage()
	if err != nil {
		return err
	}
	snap, err := engStorage.NewSnapshot(ctx)
	if err != nil {
		return err
	}
	defer snap.Close()

	start, end := storage.CollectionDataRange(s.colID)
	it, err := snap.NewIter(ctx, storage.IterOptions{LowerBound: start, UpperBound: end})
	if err != nil {
		return err
	}
	defer it.Close()

	rowCount := 0
	rulesPtr := s.ttlRules.Load()
	var ttlRules []ttlRule
	var scanNow time.Time
	if rulesPtr != nil {
		ttlRules = *rulesPtr
		scanNow = time.Now().UTC()
	}
	for it.First(); it.Valid(); it.Next() {
		rowCount++
		if rowCount&255 == 0 {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			runtime.Gosched()
		}
		_, docID, ok := storage.DecodeDocKey(it.Key())
		if !ok {
			continue
		}
		payload, _, _, decErr := storage.DecodeRecordEnvelope(it.Value())
		if decErr != nil {
			continue
		}
		if len(ttlRules) > 0 && isPayloadExpiredTTL(payload, ttlRules, scanNow) {
			continue
		}
		if !callback(docID, payload) {
			break
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return it.Error()
}

type docKeyInterval struct {
	first []byte // inclusive existing Pebble key
	last  []byte // inclusive existing Pebble key
}

func commonKeyPrefixLen(a, b []byte) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		if a[i] != b[i] {
			return i
		}
	}
	return n
}

// midpointPivotKey constructs a byte-lexicographic pivot key strictly > a and <= b.
// Precondition: bytes.Compare(a, b) < 0.
func midpointPivotKey(a, b []byte) []byte {
	lcp := commonKeyPrefixLen(a, b)
	if lcp < len(a) && lcp < len(b) {
		lo := int(a[lcp])
		hi := int(b[lcp])
		if hi-lo >= 2 {
			p := make([]byte, lcp+1)
			copy(p, a[:lcp])
			p[lcp] = byte(lo + (hi-lo)/2)
			return p
		}
		// Adjacent byte boundary (e.g. "doc_0..." vs "doc_1..."): split cleanly at b[:lcp+1].
		p := make([]byte, lcp+1)
		copy(p, b[:lcp+1])
		return p
	}
	// lcp == len(a) && len(a) < len(b): a is a strict prefix of b.
	for k := lcp; k < len(b); k++ {
		if b[k] >= 2 {
			p := make([]byte, k+1)
			copy(p, b[:k])
			p[k] = b[k] / 2
			return p
		}
		if b[k] == 1 && k < len(b)-1 {
			p := make([]byte, k+1)
			copy(p, b[:k+1])
			return p
		}
	}
	p := make([]byte, len(b))
	copy(p, b)
	return p
}

// partitionCollectionKeyRanges splits [colStart, colEnd) into up to targetRanges balanced,
// strictly disjoint, non-empty key intervals in O(targetRanges * log N) using BFS LCP + SeekGE/Prev.
// Eliminates single-worker skew on prefixed IDs (e.g. "doc_00001..doc_50000", UUIDs, timestamps).
func partitionCollectionKeyRanges(ctx context.Context, snap storage.Snapshot, colStart, colEnd []byte, targetRanges int) ([]docKeyInterval, error) {
	it, err := snap.NewIter(ctx, storage.IterOptions{LowerBound: colStart, UpperBound: colEnd})
	if err != nil {
		return nil, err
	}
	defer it.Close()

	if !it.First() {
		return nil, it.Error()
	}
	firstKey := append([]byte(nil), it.Key()...)
	if !it.Last() {
		return nil, it.Error()
	}
	lastKey := append([]byte(nil), it.Key()...)

	if targetRanges <= 1 || bytes.Equal(firstKey, lastKey) {
		return []docKeyInterval{{first: firstKey, last: lastKey}}, it.Error()
	}

	splittable := make([]docKeyInterval, 0, targetRanges)
	splittable = append(splittable, docKeyInterval{first: firstKey, last: lastKey})
	final := make([]docKeyInterval, 0, targetRanges)

	for len(splittable) > 0 && len(splittable)+len(final) < targetRanges {
		iv := splittable[0]
		splittable = splittable[1:]

		if bytes.Compare(iv.first, iv.last) >= 0 {
			final = append(final, iv)
			continue
		}

		pivot := midpointPivotKey(iv.first, iv.last)
		if !it.SeekGE(pivot) || bytes.Compare(it.Key(), iv.last) > 0 {
			final = append(final, iv)
			continue
		}
		rightFirst := append([]byte(nil), it.Key()...)

		if !it.Prev() || bytes.Compare(it.Key(), iv.first) < 0 {
			final = append(final, iv)
			continue
		}
		leftLast := append([]byte(nil), it.Key()...)

		left := docKeyInterval{first: iv.first, last: leftLast}
		right := docKeyInterval{first: rightFirst, last: iv.last}

		if bytes.Compare(left.first, left.last) < 0 {
			splittable = append(splittable, left)
		} else {
			final = append(final, left)
		}
		if bytes.Compare(right.first, right.last) < 0 {
			splittable = append(splittable, right)
		} else {
			final = append(final, right)
		}
	}

	final = append(final, splittable...)
	if err := it.Error(); err != nil {
		return nil, err
	}
	return final, nil
}

// inclusiveEndToUpperBound returns the exact smallest byte slice > key (`key || 0x00`),
// matching NewLunaDBComparer's bytes.Compare ordering on NSData (0x01).
func inclusiveEndToUpperBound(lastInclusive []byte) []byte {
	ub := make([]byte, len(lastInclusive)+1)
	copy(ub, lastInclusive)
	ub[len(lastInclusive)] = 0x00
	return ub
}

// StreamAllValuesParallelContext executes a balanced, lock-free parallel scan across at most maxWorkers
// goroutines (`0 <= workerID < maxWorkers` strictly guaranteed) using zero-copy DecodeRecordEnvelopeView
// and adaptive LCP + SeekGE/Prev work-stealing micro-ranges.
// NOTE: payloadView is only valid for the duration of callback and must not be retained or mutated.
func (s *PebbleStore) StreamAllValuesParallelContext(ctx context.Context, maxWorkers int, callback func(workerID int, payloadView []byte) bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	profileCap := storage.ComputeParallelScanWorkers(s.engine.MemoryProfile(), runtime.GOMAXPROCS(0))
	if maxWorkers <= 0 || maxWorkers > profileCap {
		maxWorkers = profileCap
	}
	if maxWorkers < 1 {
		maxWorkers = 1
	}

	engStorage, err := s.engine.Storage()
	if err != nil {
		return err
	}
	snap, err := engStorage.NewSnapshot(ctx)
	if err != nil {
		return err
	}
	defer snap.Close()

	colStart, colEnd := storage.CollectionDataRange(s.colID)
	targetRanges := maxWorkers * 4
	if maxWorkers == 1 {
		targetRanges = 1
	}
	intervals, err := partitionCollectionKeyRanges(ctx, snap, colStart, colEnd, targetRanges)
	if err != nil || len(intervals) == 0 {
		return err
	}

	numWorkers := maxWorkers
	if len(intervals) < numWorkers {
		numWorkers = len(intervals)
	}

	rulesPtr := s.ttlRules.Load()
	var ttlRules []ttlRule
	var scanNow time.Time
	if rulesPtr != nil {
		ttlRules = *rulesPtr
		scanNow = time.Now().UTC()
	}

	// Fast single-worker execution path (1 doc or maxWorkers == 1): zero goroutine spawn overhead.
	if numWorkers == 1 {
		for _, iv := range intervals {
			it, itErr := snap.NewIter(ctx, storage.IterOptions{
				LowerBound: iv.first,
				UpperBound: inclusiveEndToUpperBound(iv.last),
			})
			if itErr != nil {
				return itErr
			}
			rows := 0
			stopped := false
			for it.First(); it.Valid(); it.Next() {
				rows++
				if rows&255 == 0 {
					if ctx.Err() != nil {
						_ = it.Close()
						return ctx.Err()
					}
					runtime.Gosched()
				}
				if !storage.ValidDocKey(it.Key()) {
					continue
				}
				payloadView, _, _, decErr := storage.DecodeRecordEnvelopeView(it.Value())
				if decErr != nil {
					continue
				}
				if len(ttlRules) > 0 && isPayloadExpiredTTL(payloadView, ttlRules, scanNow) {
					continue
				}
				if !callback(0, payloadView) {
					stopped = true
					break
				}
			}
			iterErr := it.Error()
			_ = it.Close()
			if iterErr != nil {
				return iterErr
			}
			if stopped {
				break
			}
		}
		return ctx.Err()
	}

	var nextIdx atomic.Uint32
	var stopFlag atomic.Bool
	var errMu sync.Mutex
	var firstErr error
	var wg sync.WaitGroup

	recordErr := func(e error) {
		if e == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = e
		}
		errMu.Unlock()
	}

	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for {
				if stopFlag.Load() || ctx.Err() != nil {
					return
				}
				idx := int(nextIdx.Add(1) - 1)
				if idx >= len(intervals) {
					return
				}
				iv := intervals[idx]
				it, itErr := snap.NewIter(ctx, storage.IterOptions{
					LowerBound: iv.first,
					UpperBound: inclusiveEndToUpperBound(iv.last),
				})
				if itErr != nil {
					recordErr(itErr)
					stopFlag.Store(true)
					return
				}
				rows := 0
				for it.First(); it.Valid(); it.Next() {
					rows++
					if rows&255 == 0 {
						if stopFlag.Load() || ctx.Err() != nil {
							_ = it.Close()
							return
						}
						runtime.Gosched()
					}
					if !storage.ValidDocKey(it.Key()) {
						continue
					}
					payloadView, _, _, decErr := storage.DecodeRecordEnvelopeView(it.Value())
					if decErr != nil {
						continue
					}
					if len(ttlRules) > 0 && isPayloadExpiredTTL(payloadView, ttlRules, scanNow) {
						continue
					}
					if !callback(workerID, payloadView) {
						stopFlag.Store(true)
						_ = it.Close()
						return
					}
				}
				if iterErr := it.Error(); iterErr != nil {
					recordErr(iterErr)
					stopFlag.Store(true)
					_ = it.Close()
					return
				}
				_ = it.Close()
			}
		}(w)
	}
	wg.Wait()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return firstErr
}

// =========================================================================
// 3-PHASE ONLINE INDEX CREATION (ZERO STOP-THE-WORLD) & INDEX DDL
// =========================================================================

func (s *PebbleStore) CreateIndex(field string) error {
	if strings.TrimSpace(field) == "" {
		return ErrInvalidIndexField
	}
	_, err := s.CreateIndexEx(context.Background(), IndexSpec{
		Name:   field,
		Fields: []IndexFieldSpec{{Field: field, Direction: globalconst.SortAsc}},
	})
	return err
}

// CreateIndexEx builds a B-Tree, Full-Text (BM25), or Vector (HNSW) index online in 3 phases:
//  1. Register in catalog with State=BUILDING under microsecond stripe barrier + capture consistent Snapshot.
//  2. Paginated Snapshot backfill in bounded chunks (500 docs for B-Tree/BM25; 128 docs for HNSW vector; zero global freeze!).
//  3. Atomically transition State=READY in catalog and RAM (purging temporary fulltext build markers).
func (s *PebbleStore) CreateIndexEx(ctx context.Context, rawSpec IndexSpec) (IndexSpec, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.engine.CheckQuotaForGrowth(); err != nil {
		return IndexSpec{}, err
	}
	spec, err := NormalizeIndexSpec(rawSpec)
	if err != nil {
		return IndexSpec{}, err
	}
	specType := spec.EffectiveType()

	engStorage, err := s.engine.Storage()
	if err != nil {
		return IndexSpec{}, err
	}

	// Phase 1: Register BUILDING index atomically in catalog & capture Snapshot under brief stripe barrier
	unlockPhase1 := s.engine.LockAllStripes()
	s.metaMu.Lock()
	if s.dropped.Load() {
		s.metaMu.Unlock()
		unlockPhase1()
		return IndexSpec{}, fmt.Errorf("%w: collection '%s' was dropped", ErrKeyNotFound, s.colName)
	}
	for _, existing := range s.indexes {
		if existing.Name == spec.Name {
			// Idempotent if identical spec already exists and is ready
			if existing.State == IndexStateReady && equalIndexShape(existing, spec) {
				s.metaMu.Unlock()
				unlockPhase1()
				return existing, nil
			}
			s.metaMu.Unlock()
			unlockPhase1()
			return IndexSpec{}, fmt.Errorf("%w: index '%s' already exists on collection '%s'", ErrInvalidIndexField, spec.Name, s.colName)
		}
	}
	spec.ID = s.nextIdxID
	s.nextIdxID++
	spec.State = IndexStateBuilding
	spec.CreatedAt = time.Now().UTC()
	s.indexes = append(s.indexes, spec)

	tb1, err := s.engine.NewTrackedBatch(false)
	if err != nil {
		s.indexes = s.indexes[:len(s.indexes)-1]
		s.metaMu.Unlock()
		unlockPhase1()
		return IndexSpec{}, err
	}
	if err := s.persistCatalogLocked(ctx, tb1); err != nil {
		_ = tb1.Close()
		s.indexes = s.indexes[:len(s.indexes)-1]
		s.metaMu.Unlock()
		unlockPhase1()
		return IndexSpec{}, err
	}
	rollbackBuilding := func() {
		unlockRoll := s.engine.LockAllStripes()
		if specType == IndexTypeVector {
			s.vecMu.Lock()
		}
		s.metaMu.Lock()
		if s.dropped.Load() {
			s.metaMu.Unlock()
			if specType == IndexTypeVector {
				s.vecMu.Unlock()
			}
			unlockRoll()
			return
		}
		filtered := make([]IndexSpec, 0, len(s.indexes))
		for _, idx := range s.indexes {
			if idx.ID != spec.ID {
				filtered = append(filtered, idx)
			}
		}
		if tbRoll, rErr := s.engine.NewTrackedBatch(false); rErr == nil {
			iStart, iEnd := storage.IndexRange(storage.NSIndex, s.colID, spec.ID)
			_ = tbRoll.DeleteRange(iStart, iEnd)
			if spec.HasCI {
				ciStart, ciEnd := storage.IndexRange(storage.NSIndexCI, s.colID, spec.ID)
				_ = tbRoll.DeleteRange(ciStart, ciEnd)
			}
			ftStart, ftEnd := storage.IndexRange(storage.NSFullText, s.colID, spec.ID)
			_ = tbRoll.DeleteRange(ftStart, ftEnd)
			vecStart, vecEnd := storage.IndexRange(storage.NSVector, s.colID, spec.ID)
			_ = tbRoll.DeleteRange(vecStart, vecEnd)
			if pErr := s.persistCatalogMetaLocked(tbRoll, filtered, s.schema); pErr == nil {
				cErr := tbRoll.Commit(context.Background())
				if cErr == nil || tbRoll.CommittedLocally() {
					s.indexes = filtered
				}
			}
			_ = tbRoll.Close()
		}
		s.metaMu.Unlock()
		if specType == IndexTypeVector {
			s.vecMu.Unlock()
		}
		unlockRoll()
	}

	if commitErr := tb1.Commit(ctx); commitErr != nil {
		committed := tb1.CommittedLocally()
		_ = tb1.Close()
		if !committed {
			s.indexes = s.indexes[:len(s.indexes)-1]
		}
		s.metaMu.Unlock()
		unlockPhase1()
		if committed {
			rollbackBuilding()
		}
		return IndexSpec{}, commitErr
	}
	_ = tb1.Close()
	snap, snapErr := engStorage.NewSnapshot(ctx)
	s.metaMu.Unlock()
	unlockPhase1()

	// Phase 2: Online paginated Snapshot backfill (500 docs/chunk for B-Tree/BM25; 128 docs/chunk for HNSW vector)
	if snapErr != nil {
		rollbackBuilding()
		return IndexSpec{}, snapErr
	}

	dStart, dEnd := storage.CollectionDataRange(s.colID)
	it, err := snap.NewIter(ctx, storage.IterOptions{LowerBound: dStart, UpperBound: dEnd})
	if err != nil {
		_ = snap.Close()
		rollbackBuilding()
		return IndexSpec{}, err
	}

	backfillChunkSize := 500
	if storage.IsLowMemoryProfile(s.engine.MemoryProfile()) {
		backfillChunkSize = 200
	}
	if specType == IndexTypeVector {
		if storage.IsLowMemoryProfile(s.engine.MemoryProfile()) {
			backfillChunkSize = 64
		} else {
			backfillChunkSize = 128
		}
	}
	chunkDocIDs := make([]string, 0, backfillChunkSize)

	flushBackfillChunk := func() error {
		if len(chunkDocIDs) == 0 {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		docKeys := make([][]byte, len(chunkDocIDs))
		for i, id := range chunkDocIDs {
			docKeys[i] = storage.EncodeDocKey(s.colID, id)
		}

		var extraLockKeys [][]byte
		for attempt := 0; attempt < 5; attempt++ {
			lockKeys := make([][]byte, 0, len(docKeys)+len(extraLockKeys))
			lockKeys = append(lockKeys, docKeys...)
			lockKeys = append(lockKeys, extraLockKeys...)

			lockedStripes := make(map[uint32]struct{}, len(lockKeys))
			for _, lk := range lockKeys {
				lockedStripes[hashKeyStripe(lk)] = struct{}{}
			}

			unlock := s.engine.LockKeys(lockKeys)
			if s.dropped.Load() {
				unlock()
				return fmt.Errorf("%w: collection '%s' was dropped", ErrKeyNotFound, s.colName)
			}
			if specType == IndexTypeVector {
				s.vecMu.Lock()
			}
			releaseChunkLocks := func() {
				if specType == IndexTypeVector {
					s.vecMu.Unlock()
				}
				unlock()
			}

			tb, bErr := s.engine.NewTrackedBatch(spec.Unique)
			if bErr != nil {
				releaseChunkLocks()
				return bErr
			}

			var missingUniqueKeys [][]byte
			var chunkErr error
			var vecOv *vecBatchOverlay
			if specType == IndexTypeVector {
				vecOv = newVecBatchOverlay(engStorage, tb)
			}

			for i, docID := range chunkDocIDs {
				liveRaw, found, gErr := engStorage.Get(ctx, docKeys[i])
				if gErr != nil {
					chunkErr = gErr
					break
				}
				if !found {
					continue // Deleted concurrently during online build -> skip cleanly!
				}
				payload, _, _, decErr := storage.DecodeRecordEnvelope(liveRaw)
				if decErr != nil {
					chunkErr = decErr
					break
				}

				switch specType {
				case IndexTypeFullText:
					bKey := encodeFullTextBuildMarkerKey(s.colID, spec.ID, docID)
					_, alreadyIndexed, mErr := engStorage.Get(ctx, bKey)
					if mErr != nil {
						chunkErr = mErr
						break
					}
					if alreadyIndexed {
						continue // Concurrent writer already indexed latest live state!
					}
					var ftPlan indexMutationPlan
					if fErr := appendFullTextPlanForIndex(s.colID, docID, nil, false, payload, true, spec, &ftPlan); fErr != nil {
						chunkErr = fErr
						break
					}
					ftPlan.Puts = append(ftPlan.Puts, indexEntry{Key: bKey, Value: []byte{1}})
					if aErr := verifyAndApplyIndexPlan(tb, docID, ftPlan); aErr != nil {
						chunkErr = aErr
						break
					}

				case IndexTypeVector:
					var existingNodeID uint64
					var alreadyInGraph bool
					_, vErr := vecOv.View(ctx, encodeVecDocMapKey(s.colID, spec.ID, docID), func(val []byte) error {
						existingNodeID, _, alreadyInGraph = decodeVecDocMapVal(val)
						_ = existingNodeID
						return nil
					})
					if vErr != nil {
						chunkErr = vErr
						break
					}
					if alreadyInGraph {
						continue // Concurrent writer already inserted latest vector!
					}
					if aErr := applyVectorDocMutation(ctx, vecOv, s.colID, docID, nil, false, payload, true, spec); aErr != nil {
						chunkErr = aErr
						break
					}

				default: // IndexTypeBTree
					entries, eErr := buildEntriesForIndex(s.colID, docID, payload, spec)
					if eErr != nil {
						chunkErr = eErr
						break
					}
					for _, ent := range entries {
						if ent.UniqueSpec != nil {
							if _, ok := lockedStripes[hashKeyStripe(ent.Key)]; !ok {
								missingUniqueKeys = append(missingUniqueKeys, ent.Key)
								continue
							}
							if len(missingUniqueKeys) > 0 {
								continue
							}
							if existVal, exists, uErr := tb.Get(ent.Key); uErr != nil {
								chunkErr = uErr
								break
							} else if exists {
								existID, _, dErr := storage.DecodeUniqueValue(existVal)
								if dErr == nil && existID != docID {
									chunkErr = &UniqueViolationError{Index: spec.Name, Fields: spec.FieldNames()}
									break
								}
							}
						} else if len(missingUniqueKeys) > 0 {
							continue
						}
						if err := tb.Set(ent.Key, ent.Value); err != nil {
							chunkErr = err
							break
						}
					}
				}
				if chunkErr != nil {
					break
				}
			}

			if chunkErr != nil {
				_ = tb.Close()
				releaseChunkLocks()
				return chunkErr
			}
			if len(missingUniqueKeys) > 0 {
				_ = tb.Close()
				releaseChunkLocks()
				extraLockKeys = append(extraLockKeys, missingUniqueKeys...)
				continue
			}

			if tb.Count() > 0 {
				if err := tb.Commit(ctx); err != nil {
					_ = tb.Close()
					releaseChunkLocks()
					return err
				}
			}
			_ = tb.Close()
			releaseChunkLocks()
			chunkDocIDs = chunkDocIDs[:0]
			return nil
		}
		return errors.New("exceeded lock-upgrade retry attempts during UNIQUE index backfill")
	}

	var backfillErr error
	for it.First(); it.Valid(); it.Next() {
		if ctx.Err() != nil {
			backfillErr = ctx.Err()
			break
		}
		_, docID, ok := storage.DecodeDocKey(it.Key())
		if !ok {
			continue
		}
		chunkDocIDs = append(chunkDocIDs, docID)
		if len(chunkDocIDs) >= backfillChunkSize {
			if backfillErr = flushBackfillChunk(); backfillErr != nil {
				break
			}
		}
	}
	if backfillErr == nil {
		backfillErr = it.Error()
	}
	if backfillErr == nil {
		backfillErr = flushBackfillChunk()
	}
	_ = it.Close()
	_ = snap.Close()

	if backfillErr != nil {
		rollbackBuilding()
		return IndexSpec{}, backfillErr
	}

	// Phase 3: Atomically transition State -> READY in catalog under brief stripe barrier & purge temporary 'b' markers!
	unlockPhase3 := s.engine.LockAllStripes()
	s.metaMu.Lock()
	if s.dropped.Load() {
		s.metaMu.Unlock()
		unlockPhase3()
		return IndexSpec{}, fmt.Errorf("%w: collection '%s' was dropped", ErrKeyNotFound, s.colName)
	}
	candidateIndexes := make([]IndexSpec, len(s.indexes))
	copy(candidateIndexes, s.indexes)
	readySpec := spec
	for i := range candidateIndexes {
		if candidateIndexes[i].ID == spec.ID {
			candidateIndexes[i].State = IndexStateReady
			readySpec = candidateIndexes[i]
			break
		}
	}
	tb3, err := s.engine.NewTrackedBatch(false)
	if err != nil {
		s.metaMu.Unlock()
		unlockPhase3()
		rollbackBuilding()
		return IndexSpec{}, err
	}
	if specType == IndexTypeFullText {
		bStart := encodeFullTextBuildMarkerPrefix(s.colID, spec.ID)
		_ = tb3.DeleteRange(bStart, storage.PrefixUpperBound(bStart))
	}
	if err := s.persistCatalogMetaLocked(tb3, candidateIndexes, s.schema); err != nil {
		_ = tb3.Close()
		s.metaMu.Unlock()
		unlockPhase3()
		rollbackBuilding()
		return IndexSpec{}, err
	}
	commitErr := tb3.Commit(ctx)
	committedLocally := commitErr == nil || tb3.CommittedLocally()
	_ = tb3.Close()
	if committedLocally {
		s.indexes = candidateIndexes
		s.refreshTTLRulesLocked()
	}
	s.metaMu.Unlock()
	unlockPhase3()
	if commitErr != nil {
		if !committedLocally {
			rollbackBuilding()
		}
		return IndexSpec{}, commitErr
	}
	return readySpec, nil
}

func equalIndexShape(a, b IndexSpec) bool {
	if a.EffectiveType() != b.EffectiveType() || len(a.Fields) != len(b.Fields) || a.Unique != b.Unique || a.TTLSeconds != b.TTLSeconds || a.Multikey != b.Multikey {
		return false
	}
	for i := range a.Fields {
		if a.Fields[i] != b.Fields[i] {
			return false
		}
	}
	if !equalStringSlices(a.Include, b.Include) {
		return false
	}
	if !equalCanonicalFilterMaps(a.PartialFilter, b.PartialFilter) {
		return false
	}
	if a.EffectiveType() == IndexTypeVector {
		if (a.Vector == nil) != (b.Vector == nil) {
			return false
		}
		if a.Vector != nil && *a.Vector != *b.Vector {
			return false
		}
	}
	if a.EffectiveType() == IndexTypeFullText {
		if (a.FullText == nil) != (b.FullText == nil) {
			return false
		}
		if a.FullText != nil && (a.FullText.Language != b.FullText.Language || a.FullText.PreserveEnie != b.FullText.PreserveEnie) {
			return false
		}
	}
	return true
}

func (s *PebbleStore) DeleteIndex(fieldOrName string) error {
	return s.deleteIndexInternal(fieldOrName, false)
}

func (s *PebbleStore) deleteIndexInternal(fieldOrName string, allowRollupSupport bool) error {
	if strings.TrimSpace(fieldOrName) == "" {
		return ErrInvalidIndexField
	}
	if fieldOrName == globalconst.ID {
		return fmt.Errorf("%w: cannot delete primary '_id' index", ErrInvalidIndexField)
	}
	if err := s.engine.CheckWritable(); err != nil {
		return err
	}

	ctx := context.Background()
	unlockStripes := s.engine.LockAllStripes()
	defer unlockStripes()
	s.vecMu.Lock()
	defer s.vecMu.Unlock()
	s.metaMu.Lock()
	defer s.metaMu.Unlock()
	if s.dropped.Load() {
		return fmt.Errorf("%w: collection '%s' was dropped", ErrKeyNotFound, s.colName)
	}

	targetIdx := -1
	for i, idx := range s.indexes {
		if idx.Name == fieldOrName || (idx.EffectiveType() == IndexTypeBTree && len(idx.Fields) == 1 && idx.Fields[0].Field == fieldOrName) {
			targetIdx = i
			break
		}
	}
	if targetIdx < 0 {
		return nil // Idempotent delete
	}
	spec := s.indexes[targetIdx]
	if !allowRollupSupport {
		if rName, inUse := s.hasSupportIndexRefLocked(spec.ID); inUse {
			return fmt.Errorf("%w: cannot drop index '%s' because it supports active rollup '%s'", ErrInvalidIndexField, spec.Name, rName)
		}
	}
	candidateIndexes := make([]IndexSpec, 0, len(s.indexes)-1)
	candidateIndexes = append(candidateIndexes, s.indexes[:targetIdx]...)
	candidateIndexes = append(candidateIndexes, s.indexes[targetIdx+1:]...)

	tb, err := s.engine.NewTrackedBatch(false)
	if err != nil {
		return err
	}
	defer tb.Close()

	iStart, iEnd := storage.IndexRange(storage.NSIndex, s.colID, spec.ID)
	if err := tb.DeleteRange(iStart, iEnd); err != nil {
		return err
	}
	if spec.HasCI {
		ciStart, ciEnd := storage.IndexRange(storage.NSIndexCI, s.colID, spec.ID)
		if err := tb.DeleteRange(ciStart, ciEnd); err != nil {
			return err
		}
	}
	ftStart, ftEnd := storage.IndexRange(storage.NSFullText, s.colID, spec.ID)
	if err := tb.DeleteRange(ftStart, ftEnd); err != nil {
		return err
	}
	vecStart, vecEnd := storage.IndexRange(storage.NSVector, s.colID, spec.ID)
	if err := tb.DeleteRange(vecStart, vecEnd); err != nil {
		return err
	}
	if err := tb.Delete(storage.EncodeStatsKey(s.colID, spec.ID)); err != nil {
		return err
	}
	if err := s.persistCatalogMetaLocked(tb, candidateIndexes, s.schema); err != nil {
		return err
	}
	commitErr := tb.Commit(ctx)
	if commitErr != nil && !tb.CommittedLocally() {
		return commitErr
	}
	if spec.EffectiveType() == IndexTypeVector && s.engine.vecCache != nil {
		s.engine.vecCache.InvalidateIndex(s.colID, spec.ID)
	}
	s.indexes = candidateIndexes
	s.refreshTTLRulesLocked()
	delete(s.statsByIdx, spec.ID)
	s.engine.RefreshDiskBytes()
	return commitErr
}

func (s *PebbleStore) ListIndexes() []string {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	out := make([]string, 0, len(s.indexes))
	for _, idx := range s.indexes {
		if idx.State == "" || idx.State == IndexStateReady {
			out = append(out, idx.Name)
		}
	}
	sort.Strings(out)
	return out
}

func (s *PebbleStore) ListIndexSpecs() []IndexSpec {
	return s.snapshotIndexes(false)
}

func (s *PebbleStore) HasIndex(field string) bool {
	_, ok := s.GetIndexByField(field)
	return ok
}

// GetIndexByField returns the best ready non-partial B-Tree index whose leftmost field matches `field`.
func (s *PebbleStore) GetIndexByField(field string) (IndexSpec, bool) {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	var best IndexSpec
	found := false
	for _, idx := range s.indexes {
		if idx.State != "" && idx.State != IndexStateReady {
			continue
		}
		if idx.EffectiveType() != IndexTypeBTree {
			continue
		}
		if len(idx.PartialFilter) > 0 || len(idx.Fields) == 0 || idx.Fields[0].Field != field {
			continue
		}
		if !found || (len(idx.Fields) == 1 && len(best.Fields) > 1) || (!idx.Fields[0].IsDesc() && best.Fields[0].IsDesc()) {
			best = idx
			found = true
		}
	}
	return best, found
}

func (s *PebbleStore) GetIndexByName(name string) (IndexSpec, bool) {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	for _, idx := range s.indexes {
		if idx.Name == name && (idx.State == "" || idx.State == IndexStateReady) {
			return idx, true
		}
	}
	return IndexSpec{}, false
}

// FindBestIndex picks the ready non-partial B-Tree index matching the longest leftmost prefix of `fields`.
func (s *PebbleStore) FindBestIndex(fields []string) (IndexSpec, bool) {
	if len(fields) == 0 {
		return IndexSpec{}, false
	}
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	var best IndexSpec
	bestMatchLen := 0
	for _, idx := range s.indexes {
		if (idx.State != "" && idx.State != IndexStateReady) || idx.EffectiveType() != IndexTypeBTree || len(idx.PartialFilter) > 0 {
			continue
		}
		matchLen := 0
		for i := 0; i < len(idx.Fields) && i < len(fields); i++ {
			if idx.Fields[i].Field == fields[i] {
				matchLen++
			} else {
				break
			}
		}
		if matchLen > bestMatchLen {
			bestMatchLen = matchLen
			best = idx
		}
	}
	return best, bestMatchLen > 0
}

// =========================================================================
// SCHEMA & PERSISTENT ANALYZE STATISTICS
// =========================================================================

func (s *PebbleStore) SetSchema(schema *CollectionSchema) error {
	if err := s.engine.CheckWritable(); err != nil {
		return err
	}
	if err := ValidateCollectionSchema(schema); err != nil {
		return err
	}
	ctx := context.Background()
	unlockStripes := s.engine.LockAllStripes()
	defer unlockStripes()
	s.metaMu.Lock()
	defer s.metaMu.Unlock()
	if s.dropped.Load() {
		return fmt.Errorf("%w: collection '%s' was dropped", ErrKeyNotFound, s.colName)
	}
	tb, err := s.engine.NewTrackedBatch(false)
	if err != nil {
		return err
	}
	defer tb.Close()
	if err := s.persistCatalogMetaLocked(tb, s.indexes, schema); err != nil {
		return err
	}
	commitErr := tb.Commit(ctx)
	if commitErr != nil && !tb.CommittedLocally() {
		return commitErr
	}
	s.schema = schema
	s.engine.RefreshDiskBytes()
	return commitErr
}

func (s *PebbleStore) GetSchema() *CollectionSchema {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	if s.schema == nil {
		return nil
	}
	cp := *s.schema
	return &cp
}

func (s *PebbleStore) GetStats(idxID uint32) (*IndexStats, bool) {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	st, ok := s.statsByIdx[idxID]
	return st, ok
}

func (s *PebbleStore) EstimatedDocCount() uint64 {
	if c := s.approxDocCount.Load(); c > 0 {
		return uint64(c)
	}
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	for _, st := range s.statsByIdx {
		if st.DocCount > 0 {
			return st.DocCount
		}
	}
	return 0
}

// Analyze computes persisted optimizer statistics (DocCount, DistinctCount, Top-32 MCV, 64-bucket histogram)
// across all ready indexes of this collection over a single non-blocking Snapshot.
func (s *PebbleStore) Analyze(ctx context.Context) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.engine.CheckWritable(); err != nil {
		return 0, err
	}
	engStorage, err := s.engine.Storage()
	if err != nil {
		return 0, err
	}
	snap, err := engStorage.NewSnapshot(ctx)
	if err != nil {
		return 0, err
	}
	defer snap.Close()

	specs := s.snapshotIndexes(false)
	type computedStat struct {
		idxID uint32
		name  string
		st    *IndexStats
		raw   []byte
	}
	computed := make([]computedStat, 0, len(specs))
	now := time.Now().UTC()

	for _, spec := range specs {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		if spec.EffectiveType() != IndexTypeBTree {
			continue
		}
		iStart, iEnd := storage.IndexRange(storage.NSIndex, s.colID, spec.ID)
		it, itErr := snap.NewIter(ctx, storage.IterOptions{LowerBound: iStart, UpperBound: iEnd})
		if itErr != nil {
			return 0, itErr
		}

		var docCount, distinctCount uint64
		freqMap := make(map[string]uint64, 256)
		var sampleKeys [][]byte
		var lastCol0 []byte
		rows := 0

		for it.First(); it.Valid(); it.Next() {
			rows++
			if rows&255 == 0 {
				if err := ctx.Err(); err != nil {
					_ = it.Close()
					return 0, err
				}
				runtime.Gosched()
			}
			k := it.Key()
			if len(k) <= 9 {
				continue
			}
			col0Len, ok := storage.ScalarEncodedLen(k[9:])
			if !ok {
				continue
			}
			col0 := k[9 : 9+col0Len]
			docCount++
			if lastCol0 == nil || !bytes.Equal(col0, lastCol0) {
				distinctCount++
				lastCol0 = append(lastCol0[:0], col0...)
			}
			if len(freqMap) < 4096 {
				hexK := hex.EncodeToString(col0)
				freqMap[hexK]++
			} else if _, exists := freqMap[hex.EncodeToString(col0)]; exists {
				freqMap[hex.EncodeToString(col0)]++
			}
			// Reservoir / uniform stride sampling for 64-bucket equi-depth histogram
			if docCount <= 64 || docCount%(max(docCount/64, 1)) == 0 {
				if len(sampleKeys) < 128 {
					sampleKeys = append(sampleKeys, append([]byte(nil), col0...))
				}
			}
		}
		_ = it.Close()

		// Keep top-32 Most Common Values (MCV)
		type kv struct {
			k string
			c uint64
		}
		freqs := make([]kv, 0, len(freqMap))
		for k, c := range freqMap {
			freqs = append(freqs, kv{k: k, c: c})
		}
		sort.Slice(freqs, func(i, j int) bool { return freqs[i].c > freqs[j].c })
		mcv := make(map[string]uint64, min(32, len(freqs)))
		for i := 0; i < len(freqs) && i < 32; i++ {
			mcv[freqs[i].k] = freqs[i].c
		}

		// Downsample histogram to at most 64 sorted boundary keys
		var hist [][]byte
		if len(sampleKeys) > 0 {
			sort.Slice(sampleKeys, func(i, j int) bool { return bytes.Compare(sampleKeys[i], sampleKeys[j]) < 0 })
			step := max(len(sampleKeys)/64, 1)
			for i := 0; i < len(sampleKeys); i += step {
				hist = append(hist, sampleKeys[i])
			}
		}

		st := &IndexStats{
			ColID:         s.colID,
			IdxID:         spec.ID,
			DocCount:      docCount,
			DistinctCount: distinctCount,
			MCV:           mcv,
			Histogram:     hist,
			UpdatedAt:     now,
		}
		rawSt, mErr := bson.Marshal(st)
		if mErr != nil {
			return 0, mErr
		}
		computed = append(computed, computedStat{
			idxID: spec.ID,
			name:  spec.Name,
			st:    st,
			raw:   rawSt,
		})
	}

	unlockStripes := s.engine.LockAllStripes()
	defer unlockStripes()
	s.metaMu.Lock()
	defer s.metaMu.Unlock()
	if s.dropped.Load() {
		return 0, fmt.Errorf("%w: collection '%s' was dropped", ErrKeyNotFound, s.colName)
	}
	liveIdxIDs := make(map[uint32]struct{}, len(s.indexes))
	for _, idx := range s.indexes {
		if idx.State == "" || idx.State == IndexStateReady {
			liveIdxIDs[idx.ID] = struct{}{}
		}
	}

	tb, err := s.engine.NewTrackedBatch(false)
	if err != nil {
		return 0, err
	}
	defer tb.Close()

	kept := make([]computedStat, 0, len(computed))
	for _, cs := range computed {
		if _, ok := liveIdxIDs[cs.idxID]; !ok {
			continue
		}
		if err := tb.Set(storage.EncodeStatsKey(s.colID, cs.idxID), storage.EncodeCheckedBytes(cs.raw)); err != nil {
			return 0, err
		}
		kept = append(kept, cs)
	}
	if len(kept) == 0 {
		s.mutCounter.Store(0)
		return 0, nil
	}
	commitErr := tb.Commit(ctx)
	if commitErr != nil && !tb.CommittedLocally() {
		return 0, commitErr
	}
	for _, cs := range kept {
		s.statsByIdx[cs.idxID] = cs.st
		if cs.name == globalconst.ID {
			s.approxDocCount.Store(int64(cs.st.DocCount))
		}
	}
	s.mutCounter.Store(0)
	return len(kept), commitErr
}

// =========================================================================
// INDEX LOOKUPS, COMPOSITE SCANS, COVERING & KEYSET CURSOR (SINGLE PEBBLE!)
// =========================================================================

func (s *PebbleStore) Lookup(field string, value any) ([]string, bool) {
	keys, used, _, _ := s.LookupCappedContext(context.Background(), field, value, 0)
	return keys, used
}

func (s *PebbleStore) LookupContext(ctx context.Context, field string, value any) ([]string, bool, error) {
	keys, used, _, err := s.LookupCappedContext(ctx, field, value, 0)
	return keys, used, err
}

func (s *PebbleStore) LookupCapped(field string, value any, maxKeys int) ([]string, bool, bool) {
	keys, used, truncated, _ := s.LookupCappedContext(context.Background(), field, value, maxKeys)
	return keys, used, truncated
}

func (s *PebbleStore) LookupCappedContext(ctx context.Context, field string, value any, maxKeys int) ([]string, bool, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, false, false, err
	}
	spec, ok := s.GetIndexByField(field)
	if !ok {
		return nil, false, false, nil
	}
	desc := spec.Fields[0].IsDesc()
	encVal := storage.EncodeScalar(value, desc)
	if len(encVal) == 0 {
		return nil, false, false, nil
	}
	engStorage, err := s.engine.Storage()
	if err != nil {
		return nil, false, false, err
	}
	snap, err := engStorage.NewSnapshot(ctx)
	if err != nil {
		return nil, false, false, err
	}
	defer snap.Close()

	prefix := append(storage.EncodeIndexPrefixHeader(storage.NSIndex, s.colID, spec.ID), encVal...)
	upper := storage.PrefixUpperBound(prefix)

	it, err := snap.NewIter(ctx, storage.IterOptions{
		LowerBound:      prefix,
		UpperBound:      upper,
		UsePrefixFilter: true,
	})
	if err != nil {
		return nil, false, false, err
	}
	defer it.Close()

	var keys []string
	truncated := false
	numFields := len(spec.Fields)
	rows := 0

	for okSeek := it.SeekPrefixGE(prefix); okSeek && it.Valid(); okSeek = it.Next() {
		rows++
		if rows&255 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, false, false, err
			}
			runtime.Gosched()
		}
		k := it.Key()
		if !bytes.HasPrefix(k, prefix) {
			break
		}
		docID, _, dErr := storage.DecodeIndexDocID(k, it.Value(), numFields, spec.Unique)
		if dErr != nil || docID == "" {
			continue
		}
		keys = append(keys, docID)
		if maxKeys > 0 && len(keys) >= maxKeys {
			truncated = true
			break
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, false, false, err
	}
	if err := it.Error(); err != nil {
		return nil, false, false, err
	}
	return keys, true, truncated, nil
}

func (s *PebbleStore) LookupRange(field string, low, high any, lowInc, highInc bool) ([]string, bool) {
	keys, used, _ := s.LookupRangeContext(context.Background(), field, low, high, lowInc, highInc)
	return keys, used
}

func (s *PebbleStore) LookupRangeContext(ctx context.Context, field string, low, high any, lowInc, highInc bool) ([]string, bool, error) {
	spec, ok := s.GetIndexByField(field)
	if !ok {
		return nil, false, nil
	}
	var keys []string
	err := s.StreamByIndexEx(ctx, spec, nil, low, high, lowInc, highInc, false, nil, func(row IndexScanRow) bool {
		keys = append(keys, row.DocID)
		return true
	})
	if err != nil {
		return nil, false, err
	}
	return keys, true, nil
}

func (s *PebbleStore) LookupPrefixCI(field string, prefix string) ([]string, bool) {
	keys, used, _ := s.LookupPrefixCICapped(field, prefix, 0)
	return keys, used
}

func (s *PebbleStore) LookupPrefixCICapped(field string, prefix string, maxKeys int) ([]string, bool, bool) {
	keys, used, truncated, _ := s.LookupPrefixCICappedContext(context.Background(), field, prefix, maxKeys)
	return keys, used, truncated
}

func (s *PebbleStore) LookupPrefixCICappedContext(ctx context.Context, field string, prefix string, maxKeys int) ([]string, bool, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, false, false, err
	}
	if prefix == "" {
		return nil, false, false, nil
	}
	spec, ok := s.GetIndexByField(field)
	if !ok || !spec.HasCI {
		return nil, false, false, nil
	}
	engStorage, err := s.engine.Storage()
	if err != nil {
		return nil, false, false, err
	}
	snap, err := engStorage.NewSnapshot(ctx)
	if err != nil {
		return nil, false, false, err
	}
	defer snap.Close()

	foldedRaw := storage.EncodeStringPrefixRaw(storage.CanonicalCaseFold(prefix))
	fullPrefix := append(storage.EncodeIndexPrefixHeader(storage.NSIndexCI, s.colID, spec.ID), foldedRaw...)
	upper := storage.PrefixUpperBound(fullPrefix)

	it, err := snap.NewIter(ctx, storage.IterOptions{
		LowerBound: fullPrefix,
		UpperBound: upper,
	})
	if err != nil {
		return nil, false, false, err
	}
	defer it.Close()

	var keys []string
	truncated := false
	rows := 0
	for it.First(); it.Valid(); it.Next() {
		rows++
		if rows&255 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, false, false, err
			}
			runtime.Gosched()
		}
		k := it.Key()
		if !bytes.HasPrefix(k, fullPrefix) {
			break
		}
		docID, _, dErr := storage.DecodeIndexDocID(k, nil, 1, false)
		if dErr != nil || docID == "" {
			continue
		}
		keys = append(keys, docID)
		if maxKeys > 0 && len(keys) >= maxKeys {
			truncated = true
			break
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, false, false, err
	}
	if err := it.Error(); err != nil {
		return nil, false, false, err
	}
	return keys, true, truncated, nil
}

func (s *PebbleStore) LookupComposite(
	ctx context.Context,
	spec IndexSpec,
	eqPrefix []any,
	low, high any,
	lowInc, highInc bool,
	maxKeys int,
) ([]IndexScanRow, bool, error) {
	var rows []IndexScanRow
	truncated := false
	err := s.StreamByIndexEx(ctx, spec, eqPrefix, low, high, lowInc, highInc, false, nil, func(row IndexScanRow) bool {
		rows = append(rows, row)
		if maxKeys > 0 && len(rows) >= maxKeys {
			truncated = true
			return false
		}
		return true
	})
	return rows, truncated, err
}

func (s *PebbleStore) StreamByIndex(field string, descending bool, callback func(key string) bool) bool {
	used, err := s.StreamByIndexContext(context.Background(), field, descending, callback)
	return used && err == nil
}

func (s *PebbleStore) StreamByIndexContext(ctx context.Context, field string, descending bool, callback func(key string) bool) (bool, error) {
	spec, ok := s.GetIndexByField(field)
	if !ok {
		return false, nil
	}
	err := s.StreamByIndexEx(ctx, spec, nil, nil, nil, false, false, descending, nil, func(row IndexScanRow) bool {
		return callback(row.DocID)
	})
	return true, err
}

func (s *PebbleStore) StreamByIndexRange(field string, low, high any, lowInc, highInc bool, descending bool, callback func(key string) bool) bool {
	used, err := s.StreamByIndexRangeContext(context.Background(), field, low, high, lowInc, highInc, descending, callback)
	return used && err == nil
}

func (s *PebbleStore) StreamByIndexRangeContext(ctx context.Context, field string, low, high any, lowInc, highInc bool, descending bool, callback func(key string) bool) (bool, error) {
	spec, ok := s.GetIndexByField(field)
	if !ok {
		return false, nil
	}
	err := s.StreamByIndexEx(ctx, spec, nil, low, high, lowInc, highInc, descending, nil, func(row IndexScanRow) bool {
		return callback(row.DocID)
	})
	return true, err
}

// StreamByIndexEx executes a bounded single-iterator scan on any index (single, composite ASC/DESC, UNIQUE, covering)
// with optional equality prefix, range bounds on the next column, requested sort direction, and O(log N) afterKey cursor!
func (s *PebbleStore) StreamByIndexEx(
	ctx context.Context,
	spec IndexSpec,
	eqPrefix []any,
	low, high any,
	lowInc, highInc bool,
	descending bool,
	afterKey []byte,
	callback func(row IndexScanRow) bool,
) error {
	return s.StreamByIndexExWithSnapshot(ctx, nil, spec, eqPrefix, low, high, lowInc, highInc, descending, afterKey, callback)
}

// StreamByIndexExWithSnapshot executes a bounded single-iterator scan on any index using either a caller-supplied
// MVCC snapshot or a consistent snapshot acquired for the duration of the scan.
func (s *PebbleStore) StreamByIndexExWithSnapshot(
	ctx context.Context,
	snap storage.Snapshot,
	spec IndexSpec,
	eqPrefix []any,
	low, high any,
	lowInc, highInc bool,
	descending bool,
	afterKey []byte,
	callback func(row IndexScanRow) bool,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(eqPrefix) > len(spec.Fields) {
		return ErrInvalidIndexField
	}
	if snap == nil {
		engStorage, err := s.engine.Storage()
		if err != nil {
			return err
		}
		localSnap, err := engStorage.NewSnapshot(ctx)
		if err != nil {
			return err
		}
		defer localSnap.Close()
		snap = localSnap
	}

	// Build fixed equality prefix: [0x02][colID][idxID][enc(eq0)]...[enc(eq_{m-1})]
	basePrefix := storage.EncodeIndexPrefixHeader(storage.NSIndex, s.colID, spec.ID)
	for i, eqVal := range eqPrefix {
		enc := storage.EncodeScalar(eqVal, spec.Fields[i].IsDesc())
		if len(enc) == 0 {
			return nil
		}
		basePrefix = append(basePrefix, enc...)
	}

	rangeColIdx := len(eqPrefix)
	colDesc := false
	if rangeColIdx < len(spec.Fields) {
		colDesc = spec.Fields[rangeColIdx].IsDesc()
	}

	// Compute physical Pebble [lowerBound, upperBound) respecting both logical bounds and physical ASC/DESC encoding!
	lowerBound := append([]byte(nil), basePrefix...)
	upperBound := storage.PrefixUpperBound(basePrefix)

	if rangeColIdx < len(spec.Fields) && (low != nil || high != nil) {
		// Verify strict same-category type tag on low/high
		var expectedTag byte
		var hasExpectedTag bool
		var lowEnc, highEnc []byte
		if low != nil {
			lowEnc = storage.EncodeScalar(low, colDesc)
			if len(lowEnc) == 0 {
				return nil
			}
			expectedTag = lowEnc[0]
			hasExpectedTag = true
		}
		if high != nil {
			highEnc = storage.EncodeScalar(high, colDesc)
			if len(highEnc) == 0 {
				return nil
			}
			if !hasExpectedTag {
				expectedTag = highEnc[0]
				hasExpectedTag = true
			} else if expectedTag != highEnc[0] {
				return nil // Cross-category range is always empty
			}
		}

		if !colDesc {
			// Physical ASC: logical low -> physical lower, logical high -> physical upper
			if lowEnc != nil {
				kLow := append(append([]byte(nil), basePrefix...), lowEnc...)
				if lowInc {
					lowerBound = kLow
				} else {
					lowerBound = storage.PrefixUpperBound(kLow)
				}
			} else {
				lowerBound = append(append([]byte(nil), basePrefix...), expectedTag)
			}
			if highEnc != nil {
				kHigh := append(append([]byte(nil), basePrefix...), highEnc...)
				if highInc {
					upperBound = storage.PrefixUpperBound(kHigh)
				} else {
					upperBound = kHigh
				}
			} else {
				upperBound = storage.PrefixUpperBound(append(append([]byte(nil), basePrefix...), expectedTag))
			}
		} else {
			// Physical DESC: logical HIGH sorts FIRST (physical lower), logical LOW sorts LAST (physical upper)!
			if highEnc != nil {
				kHigh := append(append([]byte(nil), basePrefix...), highEnc...)
				if highInc {
					lowerBound = kHigh
				} else {
					lowerBound = storage.PrefixUpperBound(kHigh)
				}
			} else {
				lowerBound = append(append([]byte(nil), basePrefix...), expectedTag)
			}
			if lowEnc != nil {
				kLow := append(append([]byte(nil), basePrefix...), lowEnc...)
				if lowInc {
					upperBound = storage.PrefixUpperBound(kLow)
				} else {
					upperBound = kLow
				}
			} else {
				upperBound = storage.PrefixUpperBound(append(append([]byte(nil), basePrefix...), expectedTag))
			}
		}

		if upperBound != nil && bytes.Compare(lowerBound, upperBound) >= 0 {
			return nil // Empty range
		}
	}

	// Determine whether physical iterator walks forward or backward:
	// Walk backward iff (logical descending) XOR (column stored DESC).
	walkReverse := descending != colDesc

	// Apply O(log N) keyset cursor (afterKey): tighten lowerBound (forward) or upperBound (reverse)!
	if len(afterKey) > 0 {
		if !walkReverse {
			nextAfter := append(append([]byte(nil), afterKey...), 0x00)
			if bytes.Compare(nextAfter, lowerBound) > 0 {
				lowerBound = nextAfter
			}
		} else {
			if upperBound == nil || bytes.Compare(afterKey, upperBound) < 0 {
				upperBound = append([]byte(nil), afterKey...)
			}
		}
		if upperBound != nil && bytes.Compare(lowerBound, upperBound) >= 0 {
			return nil
		}
	}

	usePrefix := len(eqPrefix) > 0 && low == nil && high == nil && !walkReverse && len(afterKey) == 0
	it, err := snap.NewIter(ctx, storage.IterOptions{
		LowerBound:      lowerBound,
		UpperBound:      upperBound,
		UsePrefixFilter: usePrefix,
	})
	if err != nil {
		return err
	}
	defer it.Close()

	numFields := len(spec.Fields)
	var valid bool
	if walkReverse {
		valid = it.Last()
	} else if usePrefix {
		valid = it.SeekPrefixGE(lowerBound)
	} else {
		valid = it.First()
	}

	rows := 0
	for valid && it.Valid() {
		rows++
		if rows&255 == 0 {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			runtime.Gosched()
		}
		k := it.Key()
		docID, covBSON, dErr := storage.DecodeIndexDocID(k, it.Value(), numFields, spec.Unique)
		if dErr == nil && docID != "" {
			keyCopy := append([]byte(nil), k...)
			if !callback(IndexScanRow{DocID: docID, CoveringBSON: covBSON, RawIndexKey: keyCopy}) {
				break
			}
		}
		if walkReverse {
			valid = it.Prev()
		} else {
			valid = it.Next()
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return it.Error()
}

// =========================================================================
// INDEX-ONLY DISTINCT, GROUP-BY & OPTIMIZER CARDINALITY ESTIMATES
// =========================================================================

func (s *PebbleStore) GetDistinctValues(field string) ([]any, bool) {
	if s.ttlRules.Load() != nil {
		return nil, false
	}
	spec, ok := s.GetIndexByField(field)
	if !ok {
		return nil, false
	}
	engStorage, err := s.engine.Storage()
	if err != nil {
		return nil, false
	}
	snap, err := engStorage.NewSnapshot(context.Background())
	if err != nil {
		return nil, false
	}
	defer snap.Close()

	iStart, iEnd := storage.IndexRange(storage.NSIndex, s.colID, spec.ID)
	it, err := snap.NewIter(context.Background(), storage.IterOptions{LowerBound: iStart, UpperBound: iEnd})
	if err != nil {
		return nil, false
	}
	defer it.Close()

	var results []any
	var lastCol0 []byte
	rows := 0
	for it.First(); it.Valid(); it.Next() {
		rows++
		if rows&255 == 0 {
			runtime.Gosched()
		}
		k := it.Key()
		if len(k) <= 9 {
			continue
		}
		if k[9] == storage.IdxTypeNull || k[9] == storage.IdxTypeNullDesc {
			continue
		}
		n, okLen := storage.ScalarEncodedLen(k[9:])
		if !okLen {
			continue
		}
		col0 := k[9 : 9+n]
		if lastCol0 != nil && bytes.Equal(col0, lastCol0) {
			continue
		}
		lastCol0 = append(lastCol0[:0], col0...)
		if val, _, okDec := storage.DecodeScalar(col0); okDec && val != nil {
			results = append(results, val)
		}
	}
	return results, true
}

// IndexCount estimates equality cardinality using persisted _stats MCV/NDV in O(1),
// falling back to a fast capped probe (max 5001 keys) if ANALYZE hasn't run yet.
func (s *PebbleStore) IndexCount(field string, value any) int {
	spec, ok := s.GetIndexByField(field)
	if !ok {
		return 0
	}
	enc := storage.EncodeScalar(value, spec.Fields[0].IsDesc())
	if len(enc) == 0 {
		return 0
	}

	// O(1) lookup from persisted ANALYZE stats when available!
	if st, hasStats := s.GetStats(spec.ID); hasStats && st.DocCount > 0 {
		if freq, isMCV := st.MCV[hex.EncodeToString(enc)]; isMCV {
			return int(freq)
		}
		if st.DistinctCount > 0 {
			est := int(st.DocCount / st.DistinctCount)
			if est < 1 {
				est = 1
			}
			return est
		}
	}

	// Bounded fallback probe (capped at 5001 keys — NEVER scans millions of keys in planner!)
	keys, _, trunc := s.LookupCapped(field, value, 5001)
	if trunc {
		return 5001
	}
	return len(keys)
}

func (s *PebbleStore) IndexPrefixCICount(field string, prefix string) int {
	if prefix == "" {
		return 0
	}
	keys, _, trunc := s.LookupPrefixCICapped(field, prefix, 5001)
	if trunc {
		return 5001
	}
	return len(keys)
}

// IndexRangeCount estimates range cardinality using persisted _stats histograms in O(log B)
// (or Pebble EstimateDiskUsage / bounded 5001-key probe when stats are absent).
func (s *PebbleStore) IndexRangeCount(field string, low, high any, lowInc, highInc bool) int {
	spec, ok := s.GetIndexByField(field)
	if !ok {
		return 0
	}
	colDesc := spec.Fields[0].IsDesc()

	if st, hasStats := s.GetStats(spec.ID); hasStats && st.DocCount > 0 && len(st.Histogram) > 1 {
		var lowB, highB []byte
		if low != nil {
			lowB = storage.EncodeScalar(low, colDesc)
		}
		if high != nil {
			highB = storage.EncodeScalar(high, colDesc)
		}
		if colDesc {
			lowB, highB = highB, lowB
		}
		n := len(st.Histogram)
		loIdx := 0
		if lowB != nil {
			loIdx = sort.Search(n, func(i int) bool { return bytes.Compare(st.Histogram[i], lowB) >= 0 })
		}
		hiIdx := n
		if highB != nil {
			hiIdx = sort.Search(n, func(i int) bool { return bytes.Compare(st.Histogram[i], highB) > 0 })
		}
		if hiIdx <= loIdx {
			return 1
		}
		frac := float64(hiIdx-loIdx) / float64(n)
		est := int(float64(st.DocCount) * frac)
		if est < 1 {
			est = 1
		}
		return est
	}

	// Fast bounded probe (max 5001 keys — never scans millions of rows just to pick a query plan!)
	count := 0
	_ = s.StreamByIndexEx(context.Background(), spec, nil, low, high, lowInc, highInc, false, nil, func(_ IndexScanRow) bool {
		count++
		return count < 5001
	})
	return count
}

// =========================================================================
// TTL BACKGROUND SWEEP (BOUNDED BATCHES)
// =========================================================================

func (s *PebbleStore) sweepExpiredTTL(ctx context.Context, now time.Time) int {
	specs := s.snapshotIndexes(false)
	totalDeleted := 0
	for _, spec := range specs {
		if spec.TTLSeconds <= 0 || spec.EffectiveType() != IndexTypeBTree {
			continue
		}
		cutoff := now.Add(-time.Duration(spec.TTLSeconds) * time.Second)
		const maxBatch = 1000
		var expiredIDs []string
		_ = s.StreamByIndexEx(ctx, spec, nil, nil, cutoff, false, true, false, nil, func(row IndexScanRow) bool {
			expiredIDs = append(expiredIDs, row.DocID)
			return len(expiredIDs) < maxBatch
		})
		if len(expiredIDs) > 0 {
			if n, err := s.deleteExpiredMany(expiredIDs, now); err == nil {
				totalDeleted += n
			}
		}
	}
	return totalDeleted
}
