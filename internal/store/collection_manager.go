package store

import (
	"context"
	"encoding/binary"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/globalconst"
	"lunadb/internal/storage"
)

// CollectionManager manages collection metadata, monotonic colIDs, schemas, and background TTL sweeping.
type CollectionManager struct {
	mu              sync.RWMutex
	collections     map[string]*PebbleStore
	byID            map[uint32]*PebbleStore
	historicalNames map[uint32]string

	ttlQuit     chan struct{}
	ttlStopOnce sync.Once
	ttlWG       sync.WaitGroup
}

// NewCollectionManager creates a CollectionManager backed by the active v2 Pebble Engine.
func NewCollectionManager() *CollectionManager {
	cm := &CollectionManager{
		collections:     make(map[string]*PebbleStore),
		byID:            make(map[uint32]*PebbleStore),
		historicalNames: make(map[uint32]string),
		ttlQuit:         make(chan struct{}),
	}
	registerCollectionManager(cm)
	return cm
}

// CollectionNameByID resolves a physical colID to its collection name (including historically dropped collections).
func (cm *CollectionManager) CollectionNameByID(colID uint32) string {
	if cm == nil {
		return ""
	}
	cm.mu.RLock()
	if ps, ok := cm.byID[colID]; ok && ps != nil {
		name := ps.colName
		cm.mu.RUnlock()
		return name
	}
	name := cm.historicalNames[colID]
	cm.mu.RUnlock()
	return name
}

// RecordHistoricalCollection registers a colID -> name mapping observed in WAL/CDC replay.
func (cm *CollectionManager) RecordHistoricalCollection(colID uint32, name string) {
	if cm == nil || name == "" {
		return
	}
	cm.mu.Lock()
	if cm.historicalNames == nil {
		cm.historicalNames = make(map[uint32]string)
	}
	cm.historicalNames[colID] = name
	cm.mu.Unlock()
}

// InitializeFromDisk loads all collection catalogs and persisted index stats from NSMeta (0x04).
func (cm *CollectionManager) InitializeFromDisk() error {
	registerCollectionManager(cm)
	eng := GetEngine()
	if eng == nil {
		return ErrEngineClosed
	}
	return cm.ReloadFromDisk(eng)
}

// ReloadFromDisk refreshes in-memory collection handles from NSMeta/MetaCatalog (used on boot, restore, and replica sync).
func (cm *CollectionManager) ReloadFromDisk(eng *Engine) error {
	s, err := eng.Storage()
	if err != nil {
		return err
	}

	cm.mu.Lock()
	defer cm.mu.Unlock()

	cm.collections = make(map[string]*PebbleStore)
	cm.byID = make(map[uint32]*PebbleStore)

	ctx := context.Background()
	start, end := storage.MetaSubRange(storage.MetaCatalog)
	it, err := s.NewIter(ctx, storage.IterOptions{LowerBound: start, UpperBound: end})
	if err != nil {
		return err
	}
	defer it.Close()

	type orphanCleanup struct {
		loadedIdx     int
		meta          CollectionMeta
		orphans       []IndexSpec
		orphanRollups []RollupSpec
	}
	var pendingCleanups []orphanCleanup
	loadedMetas := make([]CollectionMeta, 0, 16)

	for it.First(); it.Valid(); it.Next() {
		rawBSON, decErr := storage.DecodeCheckedBytes(it.Value())
		if decErr != nil {
			return fmt.Errorf("corrupted catalog metadata for key %x: %w", it.Key(), decErr)
		}
		var meta CollectionMeta
		if err := bson.Unmarshal(rawBSON, &meta); err != nil {
			return fmt.Errorf("failed to unmarshal catalog entry: %w", err)
		}
		if meta.Name == "" {
			continue
		}
		if !eng.IsReplica() && len(meta.Indexes) > 0 {
			var orphans []IndexSpec
			kept := make([]IndexSpec, 0, len(meta.Indexes))
			for _, idx := range meta.Indexes {
				if idx.State == IndexStateBuilding && idx.Name != globalconst.ID {
					orphans = append(orphans, idx)
				} else {
					kept = append(kept, idx)
				}
			}
			if len(orphans) > 0 {
				meta.Indexes = kept
			}
			var orphanRollups []RollupSpec
			if len(meta.Rollups) > 0 {
				keptRollups := make([]RollupSpec, 0, len(meta.Rollups))
				for _, r := range meta.Rollups {
					if r.State == RollupStateBuilding {
						orphanRollups = append(orphanRollups, r)
					} else {
						keptRollups = append(keptRollups, r)
					}
				}
				if len(orphanRollups) > 0 {
					meta.Rollups = keptRollups
				}
			}
			if len(orphans) > 0 || len(orphanRollups) > 0 {
				pendingCleanups = append(pendingCleanups, orphanCleanup{loadedIdx: len(loadedMetas), meta: meta, orphans: orphans, orphanRollups: orphanRollups})
			}
		}
		loadedMetas = append(loadedMetas, meta)
	}
	if err := it.Error(); err != nil {
		return err
	}
	_ = it.Close()

	// Purge orphaned BUILDING indexes left behind by an interrupted crash on primary before exposing stores.
	var cleanCommitErr error
	if len(pendingCleanups) > 0 && !eng.IsReplica() {
		tbClean, cErr := eng.NewTrackedBatch(false)
		if cErr != nil {
			return cErr
		}
		tbClean.SetSkipFencing(true)
		for _, cl := range pendingCleanups {
			for _, orphan := range cl.orphans {
				iStart, iEnd := storage.IndexRange(storage.NSIndex, cl.meta.ID, orphan.ID)
				if err := tbClean.DeleteRange(iStart, iEnd); err != nil {
					_ = tbClean.Close()
					return err
				}
				if orphan.HasCI {
					ciStart, ciEnd := storage.IndexRange(storage.NSIndexCI, cl.meta.ID, orphan.ID)
					if err := tbClean.DeleteRange(ciStart, ciEnd); err != nil {
						_ = tbClean.Close()
						return err
					}
				}
				ftStart, ftEnd := storage.IndexRange(storage.NSFullText, cl.meta.ID, orphan.ID)
				if err := tbClean.DeleteRange(ftStart, ftEnd); err != nil {
					_ = tbClean.Close()
					return err
				}
				vecStart, vecEnd := storage.IndexRange(storage.NSVector, cl.meta.ID, orphan.ID)
				if err := tbClean.DeleteRange(vecStart, vecEnd); err != nil {
					_ = tbClean.Close()
					return err
				}
				if err := tbClean.Delete(storage.EncodeStatsKey(cl.meta.ID, orphan.ID)); err != nil {
					_ = tbClean.Close()
					return err
				}
				slog.Warn("Purged orphaned BUILDING index during catalog recovery", "collection", cl.meta.Name, "index", orphan.Name, "idx_id", orphan.ID)
			}
			for _, orpR := range cl.orphanRollups {
				rStart, rEnd := storage.IndexRange(storage.NSRollup, cl.meta.ID, orpR.ID)
				if err := tbClean.DeleteRange(rStart, rEnd); err != nil {
					_ = tbClean.Close()
					return err
				}
				if len(orpR.OwnedSupportIndexes) > 0 {
					ownedSet := make(map[string]struct{}, len(orpR.OwnedSupportIndexes))
					for _, own := range orpR.OwnedSupportIndexes {
						ownedSet[own] = struct{}{}
					}
					keptIdx := make([]IndexSpec, 0, len(cl.meta.Indexes))
					for _, idx := range cl.meta.Indexes {
						if _, isOwned := ownedSet[idx.Name]; isOwned {
							stillRef := false
							for _, activeR := range cl.meta.Rollups {
								for _, supID := range activeR.SupportIndexIDs {
									if supID == idx.ID {
										stillRef = true
										break
									}
								}
								if stillRef {
									break
								}
							}
							if !stillRef {
								iStart, iEnd := storage.IndexRange(storage.NSIndex, cl.meta.ID, idx.ID)
								if err := tbClean.DeleteRange(iStart, iEnd); err != nil {
									_ = tbClean.Close()
									return err
								}
								if idx.HasCI {
									ciStart, ciEnd := storage.IndexRange(storage.NSIndexCI, cl.meta.ID, idx.ID)
									if err := tbClean.DeleteRange(ciStart, ciEnd); err != nil {
										_ = tbClean.Close()
										return err
									}
								}
								if err := tbClean.Delete(storage.EncodeStatsKey(cl.meta.ID, idx.ID)); err != nil {
									_ = tbClean.Close()
									return err
								}
								slog.Warn("Purged orphaned rollup support index during catalog recovery", "collection", cl.meta.Name, "rollup", orpR.Name, "index", idx.Name, "idx_id", idx.ID)
								continue
							}
						}
						keptIdx = append(keptIdx, idx)
					}
					cl.meta.Indexes = keptIdx
				}
				slog.Warn("Purged orphaned BUILDING rollup during catalog recovery", "collection", cl.meta.Name, "rollup", orpR.Name, "rollup_id", orpR.ID)
			}
			loadedMetas[cl.loadedIdx] = cl.meta
			rawMeta, mErr := bson.Marshal(cl.meta)
			if mErr != nil {
				_ = tbClean.Close()
				return mErr
			}
			if err := tbClean.Set(storage.EncodeMetaKey(storage.MetaCatalog, []byte(cl.meta.Name)), storage.EncodeCheckedBytes(rawMeta)); err != nil {
				_ = tbClean.Close()
				return err
			}
		}
		if err := tbClean.Commit(ctx); err != nil && !tbClean.CommittedLocally() {
			_ = tbClean.Close()
			return err
		} else if err != nil {
			cleanCommitErr = err
		}
		_ = tbClean.Close()
	}

	if cm.historicalNames == nil {
		cm.historicalNames = make(map[uint32]string)
	}
	for _, meta := range loadedMetas {
		ps := newPebbleStoreFromMeta(eng, meta)
		cm.collections[meta.Name] = ps
		cm.byID[meta.ID] = ps
		cm.historicalNames[meta.ID] = meta.Name
	}

	// Single sequential iterator pass over MetaStats ([0x04]['s']) instead of O(Collections * Indexes) point Gets.
	if len(cm.byID) > 0 {
		statsStart, statsEnd := storage.MetaSubRange(storage.MetaStats)
		statsIt, sErr := s.NewIter(ctx, storage.IterOptions{LowerBound: statsStart, UpperBound: statsEnd})
		if sErr != nil {
			return sErr
		}
		defer statsIt.Close()

		for statsIt.First(); statsIt.Valid(); statsIt.Next() {
			colID, idxID, ok := storage.DecodeStatsKey(statsIt.Key())
			if !ok {
				continue
			}
			ps, exists := cm.byID[colID]
			if !exists {
				continue
			}
			dec, cErr := storage.DecodeCheckedBytes(statsIt.Value())
			if cErr != nil {
				continue
			}
			var st IndexStats
			if uErr := bson.Unmarshal(dec, &st); uErr == nil {
				ps.applyLoadedStats(idxID, &st)
			}
		}
		if err := statsIt.Error(); err != nil {
			return err
		}
	}

	// Ensure _system collection exists (colID=0) on primary nodes.
	if _, hasSys := cm.collections[globalconst.SystemCollectionName]; !hasSys && !eng.IsReplica() {
		ps, err := cm.createCollectionLocked(eng, globalconst.SystemCollectionName, true)
		if ps != nil {
			cm.collections[globalconst.SystemCollectionName] = ps
			cm.byID[ps.colID] = ps
			cm.historicalNames[ps.colID] = globalconst.SystemCollectionName
		}
		if err != nil {
			return fmt.Errorf("failed to initialize _system collection: %w", err)
		}
	}

	slog.Info("Collection catalog initialized from Pebble", "collections", len(cm.collections))
	return cleanCommitErr
}

// GetCollectionIfExists returns an existing collection handle under a single RLock without auto-creating it.
func (cm *CollectionManager) GetCollectionIfExists(name string) (DataStore, bool) {
	cm.mu.RLock()
	col, found := cm.collections[name]
	cm.mu.RUnlock()
	if !found || col == nil {
		return nil, false
	}
	return col, true
}

// GetCollection returns an existing DataStore or creates it atomically if missing (writable primary only).
func (cm *CollectionManager) GetCollection(name string) DataStore {
	cm.mu.RLock()
	col, found := cm.collections[name]
	cm.mu.RUnlock()
	if found {
		return col
	}

	eng := GetEngine()
	if eng == nil {
		return nil
	}

	cm.mu.Lock()
	defer cm.mu.Unlock()
	if col, found = cm.collections[name]; found {
		return col
	}

	// On replicas, never auto-create missing collections via writes.
	if eng.IsReplica() {
		return nil
	}

	ps, err := cm.createCollectionLocked(eng, name, name == globalconst.SystemCollectionName)
	if ps != nil {
		cm.collections[name] = ps
		cm.byID[ps.colID] = ps
		if cm.historicalNames == nil {
			cm.historicalNames = make(map[uint32]string)
		}
		cm.historicalNames[ps.colID] = name
	}
	if err != nil {
		slog.Error("Failed to create collection", "name", name, "error", err)
		if ps == nil {
			return nil
		}
	}
	return ps
}

// CreateCollection explicitly creates a new collection, returning ErrReadOnlyReplica or ErrDiskFull on failure.
func (cm *CollectionManager) CreateCollection(name string) (DataStore, error) {
	if name == "" {
		return nil, ErrInvalidCollection
	}
	eng := GetEngine()
	if eng == nil {
		return nil, ErrEngineClosed
	}
	if name == globalconst.SystemCollectionName {
		if err := eng.CheckWritable(); err != nil {
			return nil, err
		}
	} else {
		if err := eng.CheckQuotaForGrowth(); err != nil {
			return nil, err
		}
	}

	cm.mu.Lock()
	defer cm.mu.Unlock()
	if existing, ok := cm.collections[name]; ok {
		return existing, nil
	}
	ps, err := cm.createCollectionLocked(eng, name, name == globalconst.SystemCollectionName)
	if ps != nil {
		cm.collections[name] = ps
		cm.byID[ps.colID] = ps
		if cm.historicalNames == nil {
			cm.historicalNames = make(map[uint32]string)
		}
		cm.historicalNames[ps.colID] = name
	}
	if err != nil {
		return nil, err
	}
	return ps, nil
}

func (cm *CollectionManager) createCollectionLocked(eng *Engine, name string, isSystem bool) (*PebbleStore, error) {
	if isSystem {
		if err := eng.CheckWritable(); err != nil {
			return nil, err
		}
	} else {
		if err := eng.CheckQuotaForGrowth(); err != nil {
			return nil, err
		}
	}
	ctx := context.Background()
	tb, err := eng.NewTrackedBatch(true)
	if err != nil {
		return nil, err
	}
	defer tb.Close()

	var colID uint32
	if isSystem {
		colID = 0
	} else {
		seqKey := storage.EncodeMetaKey(storage.MetaSequence, []byte("next_col_id"))
		var nextID uint32 = 1
		if raw, found, gErr := tb.Get(seqKey); gErr == nil && found && len(raw) == 4 {
			nextID = binary.BigEndian.Uint32(raw)
		}
		if nextID == 0 {
			nextID = 1
		}
		colID = nextID
		var nextBuf [4]byte
		binary.BigEndian.PutUint32(nextBuf[:], colID+1)
		if err := tb.Set(seqKey, nextBuf[:]); err != nil {
			return nil, err
		}
	}

	now := time.Now().UTC()
	idIdx := IndexSpec{
		ID:        1,
		Name:      globalconst.ID,
		Fields:    []IndexFieldSpec{{Field: globalconst.ID, Direction: globalconst.SortAsc}},
		HasCI:     true,
		State:     IndexStateReady,
		CreatedAt: now,
	}
	meta := CollectionMeta{
		ID:        colID,
		Name:      name,
		CreatedAt: now,
		NextIdxID: 2,
		Indexes:   []IndexSpec{idIdx},
	}
	metaBytes, err := bson.Marshal(meta)
	if err != nil {
		return nil, err
	}
	catKey := storage.EncodeMetaKey(storage.MetaCatalog, []byte(name))
	if err := tb.Set(catKey, storage.EncodeCheckedBytes(metaBytes)); err != nil {
		return nil, err
	}
	commitErr := tb.Commit(ctx)
	if commitErr != nil && !tb.CommittedLocally() {
		return nil, commitErr
	}
	return newPebbleStoreFromMeta(eng, meta), commitErr
}

// DeleteCollection drops a collection and all its data, indexes, and stats in O(1) via Pebble DeleteRange!
func (cm *CollectionManager) DeleteCollection(name string) error {
	if name == "" {
		return ErrInvalidCollection
	}
	eng := GetEngine()
	if eng == nil {
		return ErrEngineClosed
	}
	if err := eng.CheckWritable(); err != nil {
		return err
	}

	cm.mu.Lock()
	defer cm.mu.Unlock()

	ps, ok := cm.collections[name]
	if !ok {
		return ErrKeyNotFound
	}
	colID := ps.colID

	ctx := context.Background()
	tb, err := eng.NewTrackedBatch(false)
	if err != nil {
		return err
	}
	defer tb.Close()

	// O(1) range deletions across NSData, NSIndex, NSIndexCI, NSFullText, NSVector, and stats!
	// Strict lock hierarchy: cm.mu -> LockAllStripes -> vecMu -> metaMu.
	unlockStripes := eng.LockAllStripes()
	defer unlockStripes()
	ps.vecMu.Lock()
	defer ps.vecMu.Unlock()
	ps.metaMu.Lock()
	defer ps.metaMu.Unlock()

	dStart, dEnd := storage.CollectionDataRange(colID)
	if err := tb.DeleteRange(dStart, dEnd); err != nil {
		return err
	}
	iStart, iEnd := storage.CollectionIndexRange(storage.NSIndex, colID)
	if err := tb.DeleteRange(iStart, iEnd); err != nil {
		return err
	}
	ciStart, ciEnd := storage.CollectionIndexRange(storage.NSIndexCI, colID)
	if err := tb.DeleteRange(ciStart, ciEnd); err != nil {
		return err
	}
	ftStart, ftEnd := storage.CollectionIndexRange(storage.NSFullText, colID)
	if err := tb.DeleteRange(ftStart, ftEnd); err != nil {
		return err
	}
	vecStart, vecEnd := storage.CollectionIndexRange(storage.NSVector, colID)
	if err := tb.DeleteRange(vecStart, vecEnd); err != nil {
		return err
	}
	rollupStart, rollupEnd := storage.CollectionIndexRange(storage.NSRollup, colID)
	if err := tb.DeleteRange(rollupStart, rollupEnd); err != nil {
		return err
	}
	// Delete stats keys for colID
	stStart := make([]byte, 6)
	stStart[0] = storage.NSMeta
	stStart[1] = storage.MetaStats
	binary.BigEndian.PutUint32(stStart[2:6], colID)
	if stEnd := storage.PrefixUpperBound(stStart); stEnd != nil {
		if err := tb.DeleteRange(stStart, stEnd); err != nil {
			return err
		}
	}
	catKey := storage.EncodeMetaKey(storage.MetaCatalog, []byte(name))
	if err := tb.Delete(catKey); err != nil {
		return err
	}

	commitErr := tb.Commit(ctx)
	if commitErr != nil && !tb.CommittedLocally() {
		return commitErr
	}

	ps.dropped.Store(true)
	delete(cm.collections, name)
	delete(cm.byID, colID)
	eng.RefreshDiskBytes()
	slog.Info("Collection dropped via O(1) DeleteRange", "name", name, "col_id", colID)
	return commitErr
}

// ListCollections returns all known collection names sorted lexicographically.
func (cm *CollectionManager) ListCollections() []string {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	names := make([]string, 0, len(cm.collections))
	for name := range cm.collections {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// CollectionExists reports whether a collection exists in the catalog.
func (cm *CollectionManager) CollectionExists(name string) bool {
	if name == "" {
		return false
	}
	cm.mu.RLock()
	_, exists := cm.collections[name]
	cm.mu.RUnlock()
	return exists
}

// GetPebbleStore returns the concrete *PebbleStore handle for internal/store consumers (e.g. TransactionManager).
func (cm *CollectionManager) GetPebbleStore(name string) (*PebbleStore, bool) {
	cm.mu.RLock()
	ps, ok := cm.collections[name]
	cm.mu.RUnlock()
	return ps, ok
}

// StartTTLWorker launches the background TTL expiration sweeper (safe on primary only; no-op on replica).
func (cm *CollectionManager) StartTTLWorker(interval time.Duration) {
	if interval <= 0 {
		interval = 30 * time.Second
	}
	cm.ttlWG.Add(1)
	go func() {
		defer cm.ttlWG.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				cm.SweepTTLOnce(context.Background())
			case <-cm.ttlQuit:
				return
			}
		}
	}()
}

// StopTTLWorker cleanly stops the background TTL expiration worker.
func (cm *CollectionManager) StopTTLWorker() {
	cm.ttlStopOnce.Do(func() {
		close(cm.ttlQuit)
	})
	cm.ttlWG.Wait()
}

// SweepTTLOnce executes one bounded TTL sweep across all collections with TTL indexes.
func (cm *CollectionManager) SweepTTLOnce(ctx context.Context) int {
	eng := GetEngine()
	if eng == nil || eng.IsReplica() {
		return 0
	}
	cm.mu.RLock()
	stores := make([]*PebbleStore, 0, len(cm.collections))
	for _, ps := range cm.collections {
		stores = append(stores, ps)
	}
	cm.mu.RUnlock()

	totalExpired := 0
	now := time.Now().UTC()
	for _, ps := range stores {
		if ctx.Err() != nil {
			break
		}
		totalExpired += ps.sweepExpiredTTL(ctx, now)
	}
	return totalExpired
}
