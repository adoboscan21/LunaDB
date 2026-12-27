package store

import (
	"encoding/binary"
	"sync"
	"sync/atomic"

	"lunadb/internal/obs"
	"lunadb/internal/storage"
)

const (
	numDocCacheShards     = 64
	maxDocCacheEntryBytes = 64 << 10 // 64 KiB; larger documents go straight to Pebble
	docCacheEntryOvh      = 96       // approximate node + map slot overhead in bytes
	docCacheMaxFreq       = 3
	docCacheGhostMaxKey   = 256
	docCacheGhostEntryOvh = 48
)

type docCacheNode struct {
	key     string // full [0x01][colID 4B BE][docID]
	colID   uint32
	payload []byte // immutable owned CRC-verified BSON payload bytes
	cost    int64
	freq    atomic.Int32
	inMain  bool
	prev    *docCacheNode
	next    *docCacheNode
}

type docCacheQueue struct {
	head  *docCacheNode
	tail  *docCacheNode
	bytes int64
	count int
}

func (q *docCacheQueue) pushHead(n *docCacheNode) {
	n.prev = nil
	n.next = q.head
	if q.head != nil {
		q.head.prev = n
	} else {
		q.tail = n
	}
	q.head = n
	q.bytes += n.cost
	q.count++
}

func (q *docCacheQueue) popTail() *docCacheNode {
	n := q.tail
	if n == nil {
		return nil
	}
	q.remove(n)
	return n
}

func (q *docCacheQueue) remove(n *docCacheNode) {
	if n.prev != nil {
		n.prev.next = n.next
	} else {
		q.head = n.next
	}
	if n.next != nil {
		n.next.prev = n.prev
	} else {
		q.tail = n.prev
	}
	n.prev = nil
	n.next = nil
	q.bytes -= n.cost
	if q.bytes < 0 {
		q.bytes = 0
	}
	q.count--
}

type ghostNode struct {
	keyHash uint64
	colID   uint32
	prev    *ghostNode
	next    *ghostNode
}

type ghostQueue struct {
	head  *ghostNode
	tail  *ghostNode
	count int
}

func (q *ghostQueue) pushHead(n *ghostNode) {
	n.prev = nil
	n.next = q.head
	if q.head != nil {
		q.head.prev = n
	} else {
		q.tail = n
	}
	q.head = n
	q.count++
}

func (q *ghostQueue) popTail() *ghostNode {
	n := q.tail
	if n == nil {
		return nil
	}
	q.remove(n)
	return n
}

func (q *ghostQueue) remove(n *ghostNode) {
	if n.prev != nil {
		n.prev.next = n.next
	} else {
		q.head = n.next
	}
	if n.next != nil {
		n.next.prev = n.prev
	} else {
		q.tail = n.prev
	}
	n.prev = nil
	n.next = nil
	q.count--
}

type docCacheShard struct {
	mu              sync.RWMutex
	gen             atomic.Uint64
	items           map[string]*docCacheNode
	small           docCacheQueue
	main            docCacheQueue
	ghostMap        map[uint64]*ghostNode
	ghost           ghostQueue
	usedBytes       int64
	maxBytes        int64
	smallMaxBytes   int64
	mainMaxBytes    int64
	ghostMaxEntries int
}

// docHotCache is a 64-shard, scan-resistant S3-FIFO cache for immutable CRC-verified NSData (0x01) payloads.
// Shards allocate their internal maps lazily on first Put so idle containers hold 0 bytes in docHotCache.
// MVCC transactions strictly bypass docHotCache; shardGen prevents concurrent read-miss stale fills.
type docHotCache struct {
	shards          [numDocCacheShards]docCacheShard
	globalWriteGen  atomic.Uint64
	inFlightWrites  atomic.Int64
	closed          atomic.Bool
	totalUsedBytes  atomic.Int64
	allocatedShards atomic.Int32
	maxBytes        int64
}

func docCacheBudgetForProfile(memoryProfile string) int64 {
	switch storage.NormalizeMemoryProfile(memoryProfile) {
	case "low":
		return 0 // OFF on Free (512 MiB / GOMEMLIMIT 384 MiB)
	case "balanced":
		return 48 << 20 // 48 MiB on Pro (1,024 MiB / GOMEMLIMIT 768 MiB)
	case "high":
		return 256 << 20 // 256 MiB on Business (4,096 MiB / GOMEMLIMIT 3,072 MiB)
	default:
		return 48 << 20
	}
}

func newDocHotCache(totalBytes int64) *docHotCache {
	if totalBytes <= 0 {
		return nil
	}
	perShard := totalBytes / numDocCacheShards
	if perShard < 4<<10 {
		perShard = 4 << 10
	}
	smallMax := perShard / 10
	if smallMax < 1024 {
		smallMax = perShard / 4
		if smallMax < 256 {
			smallMax = 256
		}
	}
	mainMax := perShard - smallMax
	ghostMax := int((smallMax / 2) / docCacheGhostEntryOvh)
	if ghostMax < 32 {
		ghostMax = 32
	} else if ghostMax > 4096 {
		ghostMax = 4096
	}

	c := &docHotCache{maxBytes: perShard * numDocCacheShards}
	for i := range c.shards {
		c.shards[i].maxBytes = perShard
		c.shards[i].smallMaxBytes = smallMax
		c.shards[i].mainMaxBytes = mainMax
		c.shards[i].ghostMaxEntries = ghostMax
	}
	return c
}

func docCacheShardIndex(key []byte) uint32 {
	var h uint32 = 2166136261
	for _, b := range key {
		h ^= uint32(b)
		h *= 16777619
	}
	return h & (numDocCacheShards - 1)
}

func docCacheShardIndexStr(key string) uint32 {
	var h uint32 = 2166136261
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= 16777619
	}
	return h & (numDocCacheShards - 1)
}

func docCacheHash64(key string) uint64 {
	var h uint64 = 14695981039346656037
	for i := 0; i < len(key); i++ {
		h ^= uint64(key[i])
		h *= 1099511628211
	}
	return h
}

func (c *docHotCache) BeginWrite() {
	if c == nil {
		return
	}
	c.inFlightWrites.Add(1)
}

func (c *docHotCache) EndWrite() {
	if c == nil {
		return
	}
	c.inFlightWrites.Add(-1)
}

func (c *docHotCache) InFlightWrites() int64 {
	if c == nil {
		return 0
	}
	return c.inFlightWrites.Load()
}

func (c *docHotCache) Close() {
	if c == nil {
		return
	}
	c.closed.Store(true)
	c.Clear()
}

func (c *docHotCache) Enabled() bool {
	return c != nil && c.maxBytes > 0 && !c.closed.Load()
}

func (c *docHotCache) MaxBytes() int64 {
	if c == nil {
		return 0
	}
	return c.maxBytes
}

func (c *docHotCache) UsedBytes() int64 {
	if c == nil {
		return 0
	}
	return c.totalUsedBytes.Load()
}

func (c *docHotCache) AllocatedShards() int {
	if c == nil {
		return 0
	}
	return int(c.allocatedShards.Load())
}

func (c *docHotCache) ShardGen(docKey []byte) uint64 {
	if c == nil || len(docKey) < 6 || docKey[0] != storage.NSData {
		return 0
	}
	return c.shards[docCacheShardIndex(docKey)].gen.Load()
}

func (c *docHotCache) GlobalWriteGen() uint64 {
	if c == nil {
		return 0
	}
	return c.globalWriteGen.Load()
}

func (c *docHotCache) SnapshotShardGens(dst *[numDocCacheShards]uint64) {
	if c == nil || dst == nil {
		return
	}
	for i := range c.shards {
		dst[i] = c.shards[i].gen.Load()
	}
}

// Lookup returns the cached immutable payload slice for docKey (zero-copy, zero-alloc on hit).
// Callers MUST NOT mutate the returned slice.
func (c *docHotCache) Lookup(docKey []byte) ([]byte, bool) {
	if c == nil || len(docKey) < 6 || docKey[0] != storage.NSData {
		return nil, false
	}
	sh := &c.shards[docCacheShardIndex(docKey)]
	sh.mu.RLock()
	if sh.items == nil {
		sh.mu.RUnlock()
		obs.Global.DocCacheMisses.Add(1)
		return nil, false
	}
	node := sh.items[string(docKey)]
	if node == nil {
		sh.mu.RUnlock()
		obs.Global.DocCacheMisses.Add(1)
		return nil, false
	}
	payload := node.payload
	if f := node.freq.Load(); f < docCacheMaxFreq {
		node.freq.CompareAndSwap(f, f+1)
	}
	sh.mu.RUnlock()
	obs.Global.DocCacheHits.Add(1)
	return payload, true
}

func (c *docHotCache) removeNodeLocked(sh *docCacheShard, n *docCacheNode, evicted bool) {
	if n.inMain {
		sh.main.remove(n)
	} else {
		sh.small.remove(n)
	}
	delete(sh.items, n.key)
	sh.usedBytes -= n.cost
	if sh.usedBytes < 0 {
		sh.usedBytes = 0
	}
	c.totalUsedBytes.Add(-n.cost)
	obs.Global.DocCacheBytes.Add(-n.cost)
	if evicted {
		obs.Global.DocCacheEvictions.Add(1)
	}
}

func (c *docHotCache) pushGhostLocked(sh *docCacheShard, key string, colID uint32) {
	if sh.ghostMaxEntries <= 0 || len(key) > docCacheGhostMaxKey {
		return
	}
	kh := docCacheHash64(key)
	if prev, exists := sh.ghostMap[kh]; exists {
		sh.ghost.remove(prev)
		sh.ghost.pushHead(prev)
		return
	}
	for sh.ghost.count >= sh.ghostMaxEntries {
		old := sh.ghost.popTail()
		if old == nil {
			break
		}
		delete(sh.ghostMap, old.keyHash)
	}
	gn := &ghostNode{keyHash: kh, colID: colID}
	sh.ghostMap[kh] = gn
	sh.ghost.pushHead(gn)
}

func (c *docHotCache) evictMainLocked(sh *docCacheShard) {
	maxIter := sh.main.count*4 + 4
	for iter := 0; iter < maxIter && sh.main.bytes > sh.mainMaxBytes && sh.main.count > 0; iter++ {
		tail := sh.main.popTail()
		if tail == nil {
			return
		}
		if tail.freq.Load() > 0 {
			tail.freq.Add(-1)
			sh.main.pushHead(tail)
			continue
		}
		delete(sh.items, tail.key)
		sh.usedBytes -= tail.cost
		if sh.usedBytes < 0 {
			sh.usedBytes = 0
		}
		c.totalUsedBytes.Add(-tail.cost)
		obs.Global.DocCacheBytes.Add(-tail.cost)
		obs.Global.DocCacheEvictions.Add(1)
	}
	for sh.main.bytes > sh.mainMaxBytes && sh.main.count > 0 {
		tail := sh.main.popTail()
		if tail == nil {
			return
		}
		delete(sh.items, tail.key)
		sh.usedBytes -= tail.cost
		if sh.usedBytes < 0 {
			sh.usedBytes = 0
		}
		c.totalUsedBytes.Add(-tail.cost)
		obs.Global.DocCacheBytes.Add(-tail.cost)
		obs.Global.DocCacheEvictions.Add(1)
	}
}

func (c *docHotCache) evictSmallLocked(sh *docCacheShard) {
	for sh.small.bytes > sh.smallMaxBytes && sh.small.count > 0 {
		tail := sh.small.popTail()
		if tail == nil {
			return
		}
		if tail.freq.Load() > 0 {
			tail.inMain = true
			tail.freq.Store(0)
			sh.main.pushHead(tail)
			if sh.main.bytes > sh.mainMaxBytes {
				c.evictMainLocked(sh)
			}
			continue
		}
		delete(sh.items, tail.key)
		sh.usedBytes -= tail.cost
		if sh.usedBytes < 0 {
			sh.usedBytes = 0
		}
		c.totalUsedBytes.Add(-tail.cost)
		obs.Global.DocCacheBytes.Add(-tail.cost)
		obs.Global.DocCacheEvictions.Add(1)
		c.pushGhostLocked(sh, tail.key, tail.colID)
	}
}

func (c *docHotCache) enforceHardCapLocked(sh *docCacheShard) {
	for sh.usedBytes > sh.maxBytes {
		if sh.small.count > 0 {
			tail := sh.small.popTail()
			if tail == nil {
				break
			}
			delete(sh.items, tail.key)
			sh.usedBytes -= tail.cost
			if sh.usedBytes < 0 {
				sh.usedBytes = 0
			}
			c.totalUsedBytes.Add(-tail.cost)
			obs.Global.DocCacheBytes.Add(-tail.cost)
			obs.Global.DocCacheEvictions.Add(1)
			c.pushGhostLocked(sh, tail.key, tail.colID)
		} else if sh.main.count > 0 {
			tail := sh.main.popTail()
			if tail == nil {
				break
			}
			delete(sh.items, tail.key)
			sh.usedBytes -= tail.cost
			if sh.usedBytes < 0 {
				sh.usedBytes = 0
			}
			c.totalUsedBytes.Add(-tail.cost)
			obs.Global.DocCacheBytes.Add(-tail.cost)
			obs.Global.DocCacheEvictions.Add(1)
		} else {
			break
		}
	}
}

// PutIfGen inserts an immutable copy of payload into docHotCache iff the shard's invalidation generation
// still equals expectedGen (blocking concurrent stale read-miss fills).
func (c *docHotCache) PutIfGen(docKey []byte, colID uint32, payload []byte, expectedGen uint64) {
	if c == nil || c.closed.Load() || len(docKey) < 6 || docKey[0] != storage.NSData || len(payload) > maxDocCacheEntryBytes {
		return
	}
	cost := int64(len(docKey) + len(payload) + docCacheEntryOvh)
	sh := &c.shards[docCacheShardIndex(docKey)]
	if cost > sh.maxBytes {
		return
	}

	sh.mu.Lock()
	if c.closed.Load() || sh.gen.Load() != expectedGen {
		sh.mu.Unlock()
		return
	}
	if sh.items == nil {
		sh.items = make(map[string]*docCacheNode, 64)
		sh.ghostMap = make(map[uint64]*ghostNode, 32)
		c.allocatedShards.Add(1)
	}

	keyStr := string(docKey)
	if _, ok := sh.items[keyStr]; ok {
		// Same shard generation means the existing cached entry is already current;
		// avoid churning/demoting a concurrent read-miss fill or promoted main entry.
		sh.mu.Unlock()
		return
	}

	var gn *ghostNode
	var inGhost bool
	if len(keyStr) <= docCacheGhostMaxKey {
		gn, inGhost = sh.ghostMap[docCacheHash64(keyStr)]
	}
	if inGhost {
		if cost > sh.mainMaxBytes {
			sh.mu.Unlock()
			return
		}
	} else if cost > sh.smallMaxBytes {
		sh.mu.Unlock()
		return
	}

	cp := make([]byte, len(payload))
	copy(cp, payload)
	node := &docCacheNode{
		key:     keyStr,
		colID:   colID,
		payload: cp,
		cost:    cost,
	}

	if inGhost {
		sh.ghost.remove(gn)
		delete(sh.ghostMap, gn.keyHash)
		node.inMain = true
		sh.main.pushHead(node)
		sh.items[keyStr] = node
		sh.usedBytes += cost
		c.totalUsedBytes.Add(cost)
		obs.Global.DocCacheBytes.Add(cost)
		if sh.main.bytes > sh.mainMaxBytes {
			c.evictMainLocked(sh)
		}
	} else {
		node.inMain = false
		sh.small.pushHead(node)
		sh.items[keyStr] = node
		sh.usedBytes += cost
		c.totalUsedBytes.Add(cost)
		obs.Global.DocCacheBytes.Add(cost)
		if sh.small.bytes > sh.smallMaxBytes {
			c.evictSmallLocked(sh)
		}
	}
	if sh.usedBytes > sh.maxBytes {
		c.enforceHardCapLocked(sh)
	}
	sh.mu.Unlock()
}

// InvalidateKey bumps both globalWriteGen and the shard's gen even when uninitialized or absent.
func (c *docHotCache) InvalidateKey(docKey []byte) {
	if c == nil || len(docKey) < 6 || docKey[0] != storage.NSData {
		return
	}
	c.globalWriteGen.Add(1)
	sh := &c.shards[docCacheShardIndex(docKey)]
	sh.mu.Lock()
	sh.gen.Add(1)
	if sh.items != nil {
		if existing, ok := sh.items[string(docKey)]; ok {
			c.removeNodeLocked(sh, existing, false)
		}
	}
	sh.mu.Unlock()
}

func (c *docHotCache) InvalidateKeyString(keyStr string) {
	if c == nil || len(keyStr) < 6 || keyStr[0] != storage.NSData {
		return
	}
	c.globalWriteGen.Add(1)
	sh := &c.shards[docCacheShardIndexStr(keyStr)]
	sh.mu.Lock()
	sh.gen.Add(1)
	if sh.items != nil {
		if existing, ok := sh.items[keyStr]; ok {
			c.removeNodeLocked(sh, existing, false)
		}
	}
	sh.mu.Unlock()
}

func (c *docHotCache) InvalidateCollection(colID uint32) {
	if c == nil {
		return
	}
	c.globalWriteGen.Add(1)
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.Lock()
		sh.gen.Add(1)
		if sh.items != nil {
			for k, node := range sh.items {
				if node.colID == colID {
					c.removeNodeLocked(sh, node, false)
				}
				_ = k
			}
			for gk, gn := range sh.ghostMap {
				if gn.colID == colID {
					sh.ghost.remove(gn)
					delete(sh.ghostMap, gk)
				}
			}
		}
		sh.mu.Unlock()
	}
}

func (c *docHotCache) Clear() {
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
				obs.Global.DocCacheBytes.Add(-sh.usedBytes)
			}
			sh.items = nil
			sh.ghostMap = nil
			sh.small = docCacheQueue{}
			sh.main = docCacheQueue{}
			sh.ghost = ghostQueue{}
			sh.usedBytes = 0
			c.allocatedShards.Add(-1)
		}
		sh.mu.Unlock()
	}
}

func parseExactCollectionDataRange(start, end []byte) (uint32, bool) {
	if len(start) != 5 || start[0] != storage.NSData {
		return 0, false
	}
	colID := binary.BigEndian.Uint32(start[1:5])
	dStart, dEnd := storage.CollectionDataRange(colID)
	if len(end) != len(dEnd) {
		return 0, false
	}
	for i := range dStart {
		if start[i] != dStart[i] {
			return 0, false
		}
	}
	for i := range dEnd {
		if end[i] != dEnd[i] {
			return 0, false
		}
	}
	return colID, true
}
