package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"sync"
	"sync/atomic"

	"lunadb/internal/obs"
	"lunadb/internal/storage"
)

const (
	numVecCacheShards      = 32
	maxVecCacheValBytes    = 2048 // Core HNSW tags: 'm' (25B), 'g' (<=514B), 'i' (<=256B), SQ8/FP16/FP32<=512d 'q'
	maxVecCacheDocMapBytes = 64   // Tag 'd' (9B: [nodeID 8B][maxLayer 1B])
	maxVecCacheRawBytes    = 6144 // Tag 'r' (exact float32 up to 1536d)
	vecCacheEntryOvh       = 56
)

type vecCacheEntry struct {
	val       []byte // immutable owned slice
	commitSeq uint64
	colID     uint32
	idxID     uint32
	tag       byte
}

type vecCacheShard struct {
	mu           sync.RWMutex
	gen          atomic.Uint64
	items        map[string]vecCacheEntry
	usedBytes    int64
	auxDBytes    int64
	auxRBytes    int64
	maxBytes     int64
	maxAuxDBytes int64
	maxAuxRBytes int64
}

// vecPageCache is a strict byte-budgeted, sharded MVCC-aware hot-page cache for Pebble NSVector (0x07)
// traversal records ('m', 'g', 'q', 'i') plus bounded auxiliary pre_filter records ('d', 'r').
// Shards allocate their internal maps lazily on first Put so idle engines hold 0 bytes.
// Auxiliary 'd' and 'r' entries are capped at 25% each per shard so they cannot evict core HNSW pages
// below 50% of the shard budget. BeginWrite/EndWrite + per-shard generations block read-miss races,
// and active MVCC transactions strictly bypass vecPageCache.
type vecPageCache struct {
	shards          [numVecCacheShards]vecCacheShard
	globalWriteGen  atomic.Uint64
	inFlightWrites  atomic.Int64
	closed          atomic.Bool
	totalUsedBytes  atomic.Int64
	allocatedShards atomic.Int32
	maxBytes        int64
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
	auxCap := perShard / 4
	c := &vecPageCache{maxBytes: perShard * numVecCacheShards}
	for i := range c.shards {
		c.shards[i].maxBytes = perShard
		c.shards[i].maxAuxDBytes = auxCap
		c.shards[i].maxAuxRBytes = auxCap
	}
	return c
}

func isCacheableVecTag(key []byte) bool {
	if len(key) < 10 || key[0] != storage.NSVector || len(key) > 272 {
		return false
	}
	switch key[9] {
	case 'm', 'g', 'q', 'i', 'd', 'r':
		return true
	default:
		return false
	}
}

func isCacheableVecTagStr(key string) bool {
	if len(key) < 10 || key[0] != storage.NSVector || len(key) > 272 {
		return false
	}
	switch key[9] {
	case 'm', 'g', 'q', 'i', 'd', 'r':
		return true
	default:
		return false
	}
}

func maxVecValBytesForTag(tag byte) int {
	switch tag {
	case 'm', 'g', 'q', 'i':
		return maxVecCacheValBytes
	case 'd':
		return maxVecCacheDocMapBytes
	case 'r':
		return maxVecCacheRawBytes
	default:
		return 0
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

func (c *vecPageCache) BeginWrite() {
	if c == nil {
		return
	}
	c.inFlightWrites.Add(1)
}

func (c *vecPageCache) EndWrite() {
	if c == nil {
		return
	}
	c.inFlightWrites.Add(-1)
}

func (c *vecPageCache) InFlightWrites() int64 {
	if c == nil {
		return 0
	}
	return c.inFlightWrites.Load()
}

func (c *vecPageCache) MaxBytes() int64 {
	if c == nil {
		return 0
	}
	return c.maxBytes
}

func (c *vecPageCache) UsedBytes() int64 {
	if c == nil {
		return 0
	}
	return c.totalUsedBytes.Load()
}

func (c *vecPageCache) AllocatedShards() int {
	if c == nil {
		return 0
	}
	return int(c.allocatedShards.Load())
}

func (c *vecPageCache) ShardGen(key []byte) uint64 {
	if c == nil || len(key) < 10 || key[0] != storage.NSVector {
		return 0
	}
	return c.shards[vecCacheShardIndex(key)].gen.Load()
}

func (c *vecPageCache) GlobalWriteGen() uint64 {
	if c == nil {
		return 0
	}
	return c.globalWriteGen.Load()
}

func (c *vecPageCache) Close() {
	if c == nil {
		return
	}
	c.closed.Store(true)
	c.Clear()
}

func (c *vecPageCache) View(key []byte, maxCommitSeq uint64, fn func(val []byte) error) (bool, error) {
	if c == nil || c.closed.Load() || !isCacheableVecTag(key) {
		return false, nil
	}
	sh := &c.shards[vecCacheShardIndex(key)]
	sh.mu.RLock()
	if sh.items == nil {
		sh.mu.RUnlock()
		obs.Global.VecCacheMisses.Add(1)
		return false, nil
	}
	ent, ok := sh.items[string(key)]
	sh.mu.RUnlock()
	if !ok || ent.commitSeq > maxCommitSeq {
		obs.Global.VecCacheMisses.Add(1)
		return false, nil
	}
	obs.Global.VecCacheHits.Add(1)
	return true, fn(ent.val)
}

func (c *vecPageCache) Put(key, val []byte, commitSeq uint64) {
	if c == nil || c.closed.Load() || !isCacheableVecTag(key) {
		return
	}
	maxVal := maxVecValBytesForTag(key[9])
	if maxVal == 0 || len(val) > maxVal {
		return
	}
	cp := make([]byte, len(val))
	copy(cp, val)
	c.PutOwnedString(string(key), cp, commitSeq)
}

func (c *vecPageCache) PutOwnedString(keyStr string, ownedVal []byte, commitSeq uint64) {
	c.putOwnedStringInternal(keyStr, ownedVal, commitSeq, false, 0, false, 0)
}

// PutIfGen inserts ownedVal iff the shard's invalidation generation still equals expectedGen.
func (c *vecPageCache) PutIfGen(keyStr string, ownedVal []byte, commitSeq, expectedGen uint64) {
	c.putOwnedStringInternal(keyStr, ownedVal, commitSeq, true, expectedGen, false, 0)
}

// PutIfGlobalGen inserts ownedVal iff no vector cache writes are in flight and globalWriteGen still equals expectedGlobalGen.
func (c *vecPageCache) PutIfGlobalGen(keyStr string, ownedVal []byte, commitSeq, expectedGlobalGen uint64) {
	c.putOwnedStringInternal(keyStr, ownedVal, commitSeq, false, 0, true, expectedGlobalGen)
}

func (c *vecPageCache) subtractEntryLocked(sh *vecCacheShard, key string, e vecCacheEntry) {
	cost := int64(len(key) + len(e.val) + vecCacheEntryOvh)
	delete(sh.items, key)
	sh.usedBytes -= cost
	if sh.usedBytes < 0 {
		sh.usedBytes = 0
	}
	switch e.tag {
	case 'd':
		sh.auxDBytes -= cost
		if sh.auxDBytes < 0 {
			sh.auxDBytes = 0
		}
	case 'r':
		sh.auxRBytes -= cost
		if sh.auxRBytes < 0 {
			sh.auxRBytes = 0
		}
	}
	c.totalUsedBytes.Add(-cost)
	obs.Global.VecCacheBytes.Add(-cost)
}

func (c *vecPageCache) evictByTagLocked(sh *vecCacheShard, tag byte, limitBytes *int64, targetBytes int64) {
	for k, e := range sh.items {
		if *limitBytes <= targetBytes {
			return
		}
		if e.tag == tag {
			c.subtractEntryLocked(sh, k, e)
			obs.Global.VecCacheEvictions.Add(1)
		}
	}
}

func (c *vecPageCache) putOwnedStringInternal(keyStr string, ownedVal []byte, commitSeq uint64, checkGen bool, expectedGen uint64, checkGlobalGen bool, expectedGlobalGen uint64) {
	if c == nil || c.closed.Load() || !isCacheableVecTagStr(keyStr) {
		return
	}
	tag := keyStr[9]
	maxVal := maxVecValBytesForTag(tag)
	if maxVal == 0 || len(ownedVal) > maxVal {
		return
	}
	cost := int64(len(keyStr) + len(ownedVal) + vecCacheEntryOvh)
	sh := &c.shards[vecCacheShardIndexStr(keyStr)]
	if cost > sh.maxBytes {
		return
	}
	if tag == 'd' && cost > sh.maxAuxDBytes {
		return
	}
	if tag == 'r' && cost > sh.maxAuxRBytes {
		return
	}

	colID := binary.BigEndian.Uint32([]byte{keyStr[1], keyStr[2], keyStr[3], keyStr[4]})
	idxID := binary.BigEndian.Uint32([]byte{keyStr[5], keyStr[6], keyStr[7], keyStr[8]})

	sh.mu.Lock()
	if c.closed.Load() ||
		(checkGen && sh.gen.Load() != expectedGen) ||
		(checkGlobalGen && (c.inFlightWrites.Load() != 0 || c.globalWriteGen.Load() != expectedGlobalGen)) {
		sh.mu.Unlock()
		return
	}
	if sh.items == nil {
		sh.items = make(map[string]vecCacheEntry, 64)
		c.allocatedShards.Add(1)
	}
	if prev, existed := sh.items[keyStr]; existed {
		// Never overwrite a newer committed MVCC version with a stale snapshot read-fill!
		if prev.commitSeq > commitSeq {
			sh.mu.Unlock()
			return
		}
		c.subtractEntryLocked(sh, keyStr, prev)
	}

	// Enforce per-tag auxiliary sub-budgets strictly so 'd' and 'r' never crowd out core HNSW pages.
	switch tag {
	case 'd':
		if sh.auxDBytes+cost > sh.maxAuxDBytes {
			target := sh.maxAuxDBytes - cost
			if target < 0 {
				target = 0
			}
			c.evictByTagLocked(sh, 'd', &sh.auxDBytes, target)
		}
	case 'r':
		if sh.auxRBytes+cost > sh.maxAuxRBytes {
			target := sh.maxAuxRBytes - cost
			if target < 0 {
				target = 0
			}
			c.evictByTagLocked(sh, 'r', &sh.auxRBytes, target)
		}
	}

	// Enforce overall shard hard cap: evict auxiliary 'r' then 'd' first before touching core HNSW ('m','g','q','i').
	if sh.usedBytes+cost > sh.maxBytes {
		target := (sh.maxBytes * 7) / 8
		if sh.maxBytes-cost < target {
			target = sh.maxBytes - cost
		}
		if target < 0 {
			target = 0
		}
		c.evictByTagLocked(sh, 'r', &sh.usedBytes, target)
		if sh.usedBytes+cost > sh.maxBytes {
			c.evictByTagLocked(sh, 'd', &sh.usedBytes, target)
		}
		if sh.usedBytes+cost > sh.maxBytes {
			for k, e := range sh.items {
				c.subtractEntryLocked(sh, k, e)
				obs.Global.VecCacheEvictions.Add(1)
				if sh.usedBytes+cost <= target {
					break
				}
			}
		}
	}

	sh.items[keyStr] = vecCacheEntry{
		val:       ownedVal,
		commitSeq: commitSeq,
		colID:     colID,
		idxID:     idxID,
		tag:       tag,
	}
	sh.usedBytes += cost
	switch tag {
	case 'd':
		sh.auxDBytes += cost
	case 'r':
		sh.auxRBytes += cost
	}
	c.totalUsedBytes.Add(cost)
	obs.Global.VecCacheBytes.Add(cost)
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
	c.globalWriteGen.Add(1)
	sh := &c.shards[vecCacheShardIndexStr(keyStr)]
	sh.mu.Lock()
	sh.gen.Add(1)
	if sh.items != nil {
		if prev, existed := sh.items[keyStr]; existed {
			c.subtractEntryLocked(sh, keyStr, prev)
		}
	}
	sh.mu.Unlock()
}

func (c *vecPageCache) InvalidateIndex(colID, idxID uint32) {
	if c == nil {
		return
	}
	c.globalWriteGen.Add(1)
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.Lock()
		sh.gen.Add(1)
		if sh.items != nil {
			for k, e := range sh.items {
				if e.colID == colID && e.idxID == idxID {
					c.subtractEntryLocked(sh, k, e)
				}
			}
		}
		sh.mu.Unlock()
	}
}

func (c *vecPageCache) InvalidateCollection(colID uint32) {
	if c == nil {
		return
	}
	c.globalWriteGen.Add(1)
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.Lock()
		sh.gen.Add(1)
		if sh.items != nil {
			for k, e := range sh.items {
				if e.colID == colID {
					c.subtractEntryLocked(sh, k, e)
				}
			}
		}
		sh.mu.Unlock()
	}
}

func (c *vecPageCache) Clear() {
	if c == nil {
		return
	}
	c.globalWriteGen.Add(1)
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.Lock()
		sh.gen.Add(1)
		if sh.items != nil {
			if sh.usedBytes > 0 {
				c.totalUsedBytes.Add(-sh.usedBytes)
				obs.Global.VecCacheBytes.Add(-sh.usedBytes)
			}
			sh.items = nil
			sh.usedBytes = 0
			sh.auxDBytes = 0
			sh.auxRBytes = 0
			c.allocatedShards.Add(-1)
		}
		sh.mu.Unlock()
	}
}

func parseExactVectorIndexRange(start, end []byte) (colID, idxID uint32, ok bool) {
	if len(start) != 9 || start[0] != storage.NSVector {
		return 0, 0, false
	}
	colID = binary.BigEndian.Uint32(start[1:5])
	idxID = binary.BigEndian.Uint32(start[5:9])
	vStart, vEnd := storage.IndexRange(storage.NSVector, colID, idxID)
	if !bytes.Equal(start, vStart) || !bytes.Equal(end, vEnd) {
		return 0, 0, false
	}
	return colID, idxID, true
}

func parseExactVectorCollectionRange(start, end []byte) (colID uint32, ok bool) {
	if len(start) != 5 || start[0] != storage.NSVector {
		return 0, false
	}
	colID = binary.BigEndian.Uint32(start[1:5])
	vStart, vEnd := storage.CollectionIndexRange(storage.NSVector, colID)
	if !bytes.Equal(start, vStart) || !bytes.Equal(end, vEnd) {
		return 0, false
	}
	return colID, true
}

// vecSnapCachedView wraps a point-in-time Pebble Snapshot with MVCC-safe reads from vecPageCache (commitSeq <= readSeq).
type vecSnapCachedView struct {
	store         *PebbleStore
	snap          storage.Snapshot
	cache         *vecPageCache
	readSeq       uint64
	snapGlobalGen uint64
}

func (s *PebbleStore) newVecSnapView(snap storage.Snapshot, readSeq uint64, bypassCache bool, snapGlobalGen uint64) vecViewSource {
	if bypassCache || s == nil || s.engine == nil || s.engine.vecCache == nil {
		return snap
	}
	return &vecSnapCachedView{
		store:         s,
		snap:          snap,
		cache:         s.engine.vecCache,
		readSeq:       readSeq,
		snapGlobalGen: snapGlobalGen,
	}
}

func (v *vecSnapCachedView) View(ctx context.Context, key []byte, fn func(val []byte) error) (bool, error) {
	if hit, err := v.cache.View(key, v.readSeq, fn); hit {
		return true, err
	}
	var maxVal int
	var canFill bool
	if isCacheableVecTag(key) {
		maxVal = maxVecValBytesForTag(key[9])
		if maxVal > 0 && v.readSeq > 0 && v.cache.InFlightWrites() == 0 && v.cache.GlobalWriteGen() == v.snapGlobalGen {
			canFill = true
		}
	}
	var fillCopy []byte
	var fnErr error
	found, err := v.snap.View(ctx, key, func(val []byte) error {
		if canFill && len(val) <= maxVal {
			fillCopy = make([]byte, len(val))
			copy(fillCopy, val)
		}
		fnErr = fn(val)
		return nil
	})
	if err != nil || !found {
		return false, err
	}
	// Populate cache strictly via globalWriteGen check + InFlightWrites == 0 + no newer sequence published
	// so concurrent mutations, replica applies, drops, or older MVCC snapshots can never poison committed entries.
	if fillCopy != nil && v.cache.InFlightWrites() == 0 && v.readSeq >= v.store.engine.nextSeq.Load() {
		v.cache.PutIfGlobalGen(string(key), fillCopy, v.readSeq, v.snapGlobalGen)
	}
	return true, fnErr
}
