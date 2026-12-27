package store

import (
	"context"
	"sync"

	"lunadb/internal/storage"
)

const (
	numVecCacheShards   = 32
	maxVecCacheValBytes = 2048 // Caches 'm' (25B), 'g' (<=514B), 'i' (<=256B), and SQ8/FP16/FP32<=512d 'q' vectors
	vecCacheEntryOvh    = 56
)

type vecCacheEntry struct {
	val       []byte // immutable owned slice
	commitSeq uint64
}

type vecCacheShard struct {
	mu        sync.RWMutex
	items     map[string]vecCacheEntry
	usedBytes int64
	maxBytes  int64
}

// vecPageCache is a strict byte-budgeted, sharded MVCC-aware hot-page cache for Pebble NSVector (0x07)
// traversal records ('m', 'g', 'q', 'i'). Pebble remains 100% the durable source of truth on disk;
// vecPageCache eliminates redundant SSTable block decompression during HNSW traversal while strictly
// respecting low-memory profiles (20 MiB total across all 32 shards in Free/512 MiB containers).
type vecPageCache struct {
	shards [numVecCacheShards]vecCacheShard
}

func vecCacheBudgetForPebbleCache(pebbleCacheBytes int64) int64 {
	switch {
	case pebbleCacheBytes <= 16<<20:
		return 20 << 20 // 20 MiB total in Free / low memory profile
	case pebbleCacheBytes <= 64<<20:
		return 32 << 20 // 32 MiB total in Pro memory profile
	default:
		return 96 << 20 // 96 MiB total in Business / default profile
	}
}

func newVecPageCache(pebbleCacheBytes int64) *vecPageCache {
	total := vecCacheBudgetForPebbleCache(pebbleCacheBytes)
	perShard := total / numVecCacheShards
	if perShard < 64<<10 {
		perShard = 64 << 10
	}
	c := &vecPageCache{}
	for i := range c.shards {
		c.shards[i].maxBytes = perShard
	}
	return c
}

func isCacheableVecTag(key []byte) bool {
	if len(key) < 10 || key[0] != storage.NSVector {
		return false
	}
	switch key[9] {
	case 'm', 'g', 'q', 'i':
		return len(key) <= 272
	default:
		return false
	}
}

func vecCacheShardIndex(key []byte) uint32 {
	var h uint32 = 2166136261
	for _, b := range key {
		h ^= uint32(b)
		h *= 16777619
	}
	return h & (numVecCacheShards - 1)
}

func vecCacheShardIndexStr(key string) uint32 {
	var h uint32 = 2166136261
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= 16777619
	}
	return h & (numVecCacheShards - 1)
}

func (c *vecPageCache) View(key []byte, maxCommitSeq uint64, fn func(val []byte) error) (bool, error) {
	if c == nil || !isCacheableVecTag(key) {
		return false, nil
	}
	sh := &c.shards[vecCacheShardIndex(key)]
	sh.mu.RLock()
	ent, ok := sh.items[string(key)]
	sh.mu.RUnlock()
	if !ok || ent.commitSeq > maxCommitSeq {
		return false, nil
	}
	return true, fn(ent.val)
}

func (c *vecPageCache) Put(key, val []byte, commitSeq uint64) {
	if c == nil || !isCacheableVecTag(key) || len(val) > maxVecCacheValBytes {
		return
	}
	cp := make([]byte, len(val))
	copy(cp, val)
	c.PutOwnedString(string(key), cp, commitSeq)
}

func (c *vecPageCache) PutOwnedString(keyStr string, ownedVal []byte, commitSeq uint64) {
	if c == nil || len(ownedVal) > maxVecCacheValBytes {
		return
	}
	cost := int64(len(keyStr) + len(ownedVal) + vecCacheEntryOvh)
	sh := &c.shards[vecCacheShardIndexStr(keyStr)]
	if cost > sh.maxBytes {
		return
	}

	sh.mu.Lock()
	if sh.items == nil {
		sh.items = make(map[string]vecCacheEntry, 64)
	}
	if prev, existed := sh.items[keyStr]; existed {
		// Never overwrite a newer committed MVCC version with a stale snapshot read-fill!
		if prev.commitSeq > commitSeq {
			sh.mu.Unlock()
			return
		}
		sh.usedBytes -= int64(len(keyStr) + len(prev.val) + vecCacheEntryOvh)
		delete(sh.items, keyStr)
	}
	if sh.usedBytes+cost > sh.maxBytes {
		target := (sh.maxBytes * 7) / 8
		for k, e := range sh.items {
			sh.usedBytes -= int64(len(k) + len(e.val) + vecCacheEntryOvh)
			delete(sh.items, k)
			if sh.usedBytes+cost <= target {
				break
			}
		}
		if sh.usedBytes < 0 {
			sh.usedBytes = 0
		}
	}
	sh.items[keyStr] = vecCacheEntry{val: ownedVal, commitSeq: commitSeq}
	sh.usedBytes += cost
	sh.mu.Unlock()
}

func (c *vecPageCache) DeleteKey(key []byte) {
	if c == nil || len(key) < 10 || key[0] != storage.NSVector {
		return
	}
	c.DeleteKeyString(string(key))
}

func (c *vecPageCache) DeleteKeyString(keyStr string) {
	if c == nil || len(keyStr) < 10 || keyStr[0] != storage.NSVector {
		return
	}
	sh := &c.shards[vecCacheShardIndexStr(keyStr)]
	sh.mu.Lock()
	if sh.items == nil {
		sh.mu.Unlock()
		return
	}
	if prev, existed := sh.items[keyStr]; existed {
		sh.usedBytes -= int64(len(keyStr) + len(prev.val) + vecCacheEntryOvh)
		if sh.usedBytes < 0 {
			sh.usedBytes = 0
		}
		delete(sh.items, keyStr)
	}
	sh.mu.Unlock()
}

func (c *vecPageCache) Clear() {
	if c == nil {
		return
	}
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.Lock()
		clear(sh.items)
		sh.usedBytes = 0
		sh.mu.Unlock()
	}
}

// vecSnapCachedView wraps a point-in-time Pebble Snapshot with MVCC-safe reads from vecPageCache (commitSeq <= readSeq).
type vecSnapCachedView struct {
	store   *PebbleStore
	snap    storage.Snapshot
	cache   *vecPageCache
	readSeq uint64
}

func (s *PebbleStore) newVecSnapView(snap storage.Snapshot, readSeq uint64) vecViewSource {
	if s == nil || s.engine == nil || s.engine.vecCache == nil {
		return snap
	}
	return &vecSnapCachedView{
		store:   s,
		snap:    snap,
		cache:   s.engine.vecCache,
		readSeq: readSeq,
	}
}

func (v *vecSnapCachedView) View(ctx context.Context, key []byte, fn func(val []byte) error) (bool, error) {
	if hit, err := v.cache.View(key, v.readSeq, fn); hit {
		return true, err
	}
	cacheable := isCacheableVecTag(key)
	var fillCopy []byte
	var fnErr error
	found, err := v.snap.View(ctx, key, func(val []byte) error {
		if cacheable && len(val) <= maxVecCacheValBytes {
			fillCopy = make([]byte, len(val))
			copy(fillCopy, val)
		}
		fnErr = fn(val)
		return nil
	})
	if err != nil || !found {
		return false, err
	}
	// Warm cold cache after restart ONLY when no vector mutation holds s.vecMu AND no commits have advanced
	// engine.nextSeq past v.readSeq since v.snap was opened; stamp strictly with v.readSeq (never nextSeq)
	// so older MVCC snapshots can never poison newer committed HNSW graph pages.
	if fillCopy != nil && v.readSeq > 0 && v.store.vecMu.TryLock() {
		curNext := v.store.engine.nextSeq.Load()
		if v.readSeq+1 >= curNext {
			v.cache.PutOwnedString(string(key), fillCopy, v.readSeq)
		}
		v.store.vecMu.Unlock()
	}
	return true, fnErr
}
