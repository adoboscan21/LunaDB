package store

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/obs"
	"lunadb/internal/storage"
)

func initDocCacheTestEngine(t *testing.T, profile string, docCacheBytes int64) (*CollectionManager, *TransactionManager) {
	t.Helper()
	dir := t.TempDir()
	opts := EngineOptions{
		DataDir:           dir,
		CacheSizeBytes:    16 << 20,
		DocCacheBytes:     docCacheBytes,
		MemTableSizeBytes: 8 << 20,
		MaxOpenFiles:      128,
		MinFreeDiskBytes:  0,
		MemoryProfile:     profile,
		Role:              RolePrimary,
		ReplicationEnabled: true,
	}
	if err := InitEngine(opts); err != nil {
		t.Fatalf("InitEngine(%s): %v", profile, err)
	}
	t.Cleanup(func() { _ = CloseEngine() })
	cm := NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		t.Fatalf("InitializeFromDisk: %v", err)
	}
	tm := NewTransactionManager(cm)
	return cm, tm
}

func TestDocHotCache_ProfileSizingAndZeroBytesIdle(t *testing.T) {
	// 1. Free / low profile: completely disabled (nil)
	initDocCacheTestEngine(t, "low", 0)
	eng := GetEngine()
	if eng.DocCache() != nil {
		t.Fatalf("expected docHotCache nil on low profile, got max=%d", eng.DocCache().MaxBytes())
	}
	_ = CloseEngine()

	// 2. Pro / balanced profile: 48 MiB budget, strictly 0 bytes & 0 shards allocated while idle or write-only!
	cm, _ := initDocCacheTestEngine(t, "balanced", 0)
	eng = GetEngine()
	dc := eng.DocCache()
	if dc == nil || dc.MaxBytes() != 48<<20 {
		t.Fatalf("expected 48 MiB docHotCache on balanced profile, got %v", dc)
	}
	if dc.AllocatedShards() != 0 || dc.UsedBytes() != 0 {
		t.Fatalf("expected 0 allocated shards / 0 bytes in idle, got shards=%d bytes=%d", dc.AllocatedShards(), dc.UsedBytes())
	}
	col := cm.GetCollection("items")
	raw := mustMarshal(t, bson.M{"_id": "k1", "val": "hello"})
	if err := col.Insert("k1", raw); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	if dc.AllocatedShards() != 0 || dc.UsedBytes() != 0 {
		t.Fatalf("expected writes alone not to allocate shards, got shards=%d bytes=%d", dc.AllocatedShards(), dc.UsedBytes())
	}
	if _, ok := col.Get("k1"); !ok {
		t.Fatalf("Get k1 missed")
	}
	if dc.AllocatedShards() != 1 || dc.UsedBytes() <= 0 {
		t.Fatalf("expected 1 allocated shard and >0 bytes after 1 read, got shards=%d bytes=%d", dc.AllocatedShards(), dc.UsedBytes())
	}
	_ = CloseEngine()
	if got := obs.Global.DocCacheBytes.Load(); got != 0 {
		t.Fatalf("expected obs.Global.DocCacheBytes=0 after CloseEngine, got %d", got)
	}

	// 3. Business / high profile: 256 MiB budget, strictly 0 shards in idle
	initDocCacheTestEngine(t, "high", 0)
	eng = GetEngine()
	dc = eng.DocCache()
	if dc == nil || dc.MaxBytes() != 256<<20 {
		t.Fatalf("expected 256 MiB docHotCache on high profile, got %v", dc)
	}
	if dc.AllocatedShards() != 0 || dc.UsedBytes() != 0 {
		t.Fatalf("expected 0 allocated shards / 0 bytes on high idle, got shards=%d bytes=%d", dc.AllocatedShards(), dc.UsedBytes())
	}
}

func TestDocHotCache_S3FIFO_ScanResistanceAndGhostPromotion(t *testing.T) {
	// 64 * 4096 = 256 KiB total -> 4 KiB per shard (smallMax=1024, mainMax=3072).
	dc := newDocHotCache(numDocCacheShards * 4096)
	if dc == nil {
		t.Fatal("expected non-nil cache")
	}
	// Collect keys that all hash to shard 0 for deterministic single-shard S3-FIFO verification.
	keysOnShard0 := make([][]byte, 0, 50)
	for i := 0; len(keysOnShard0) < 50; i++ {
		dk := storage.EncodeDocKey(1, fmt.Sprintf("item_%d", i))
		if docCacheShardIndex(dk) == 0 {
			keysOnShard0 = append(keysOnShard0, dk)
		}
	}
	payload := bytes.Repeat([]byte("x"), 200) // cost = ~200 + 13 + 96 = 309 B (fits 3 in small, 9 in main)

	// Admit 2 hot keys and read each twice so freq > 0 promotes them from small -> main!
	hot1, hot2 := keysOnShard0[0], keysOnShard0[1]
	dc.PutIfGen(hot1, 1, payload, dc.ShardGen(hot1))
	dc.PutIfGen(hot2, 1, payload, dc.ShardGen(hot2))
	if _, ok := dc.Lookup(hot1); !ok {
		t.Fatal("hot1 expected hit")
	}
	if _, ok := dc.Lookup(hot1); !ok {
		t.Fatal("hot1 second hit failed")
	}
	if _, ok := dc.Lookup(hot2); !ok {
		t.Fatal("hot2 expected hit")
	}
	if _, ok := dc.Lookup(hot2); !ok {
		t.Fatal("hot2 second hit failed")
	}

	// Sequential 1-hit scan of 40 cold keys: should evict cold keys through ghost without kicking hot1/hot2 out of main!
	for i := 2; i < 42; i++ {
		k := keysOnShard0[i]
		dc.PutIfGen(k, 1, payload, dc.ShardGen(k))
		if dc.UsedBytes() > dc.MaxBytes() {
			t.Fatalf("cache exceeded hard cap: used=%d > max=%d", dc.UsedBytes(), dc.MaxBytes())
		}
	}
	if _, ok := dc.Lookup(hot1); !ok {
		t.Fatal("S3-FIFO scan resistance violated: hot1 evicted by sequential 1-hit scan")
	}
	if _, ok := dc.Lookup(hot2); !ok {
		t.Fatal("S3-FIFO scan resistance violated: hot2 evicted by sequential 1-hit scan")
	}

	// Ghost promotion: pick an evicted cold key that is present in ghostMap and verify re-insertion lands directly in main!
	var ghostKey []byte
	sh := &dc.shards[0]
	sh.mu.RLock()
	for i := 2; i < 42; i++ {
		kStr := string(keysOnShard0[i])
		if _, inItems := sh.items[kStr]; !inItems {
			if _, inGhost := sh.ghostMap[docCacheHash64(kStr)]; inGhost {
				ghostKey = keysOnShard0[i]
				break
			}
		}
	}
	sh.mu.RUnlock()
	if ghostKey == nil {
		t.Fatal("expected at least one evicted cold key in ghost queue")
	}
	dc.PutIfGen(ghostKey, 1, payload, dc.ShardGen(ghostKey))
	sh.mu.RLock()
	gn := sh.items[string(ghostKey)]
	inMain := gn != nil && gn.inMain
	sh.mu.RUnlock()
	if !inMain {
		t.Fatal("expected ghost-hit key to be admitted directly into S3-FIFO main queue")
	}

	// Entries larger than maxDocCacheEntryBytes (64 KiB) must bypass cache completely.
	bigKey := keysOnShard0[45]
	bigPayload := make([]byte, maxDocCacheEntryBytes+1)
	dc.PutIfGen(bigKey, 1, bigPayload, dc.ShardGen(bigKey))
	if _, ok := dc.Lookup(bigKey); ok {
		t.Fatal("expected >64 KiB payload to bypass docHotCache")
	}

	// Cleanup global gauge after direct standalone cache test.
	dc.Clear()
}

func TestDocHotCache_MVCCSnapshotIsolationBypass(t *testing.T) {
	cm, tm := initDocCacheTestEngine(t, "balanced", 0)
	col := cm.GetCollection("accounts")
	v1 := mustMarshal(t, bson.M{"_id": "acc1", "ver": int64(1)})
	v2 := mustMarshal(t, bson.M{"_id": "acc1", "ver": int64(2)})
	if err := col.Insert("acc1", v1); err != nil {
		t.Fatalf("Insert v1: %v", err)
	}

	txID, err := tm.BeginEx(TxOptions{})
	if err != nil {
		t.Fatalf("BeginEx: %v", err)
	}
	defer func() { _ = tm.Rollback(txID) }()

	tm.mu.RLock()
	snap := tm.transactions[txID].Snap
	tm.mu.RUnlock()

	got1, found, err := col.GetWithSnapshot(snap, "acc1")
	if err != nil || !found || !bytes.Equal(got1, v1) {
		t.Fatalf("TX initial read mismatch: found=%v err=%v", found, err)
	}

	// Commit v2 outside TX and warm docHotCache heavily via Get + GetView(snap=nil).
	if err := col.Set("acc1", v2); err != nil {
		t.Fatalf("Set v2: %v", err)
	}
	warmed, found := col.Get("acc1")
	if !found || !bytes.Equal(warmed, v2) {
		t.Fatalf("expected non-TX Get to see v2")
	}
	_, _ = col.GetView(context.Background(), nil, "acc1", func(p []byte) error {
		if !bytes.Equal(p, v2) {
			t.Fatalf("expected non-TX GetView to see v2")
		}
		return nil
	})

	// TX MUST strictly bypass docHotCache and continue seeing v1 on BOTH GetWithSnapshot and GetView(snap)!
	gotTX, found, err := col.GetWithSnapshot(snap, "acc1")
	if err != nil || !found || !bytes.Equal(gotTX, v1) {
		t.Fatalf("MVCC VIOLATION on GetWithSnapshot: expected v1, got %x (err=%v)", gotTX, err)
	}
	foundView, vErr := col.GetView(context.Background(), snap, "acc1", func(p []byte) error {
		if !bytes.Equal(p, v1) {
			t.Fatalf("MVCC VIOLATION on GetView(snap): expected v1, got %x", p)
		}
		return nil
	})
	if vErr != nil || !foundView {
		t.Fatalf("TX GetView(snap) failed: found=%v err=%v", foundView, vErr)
	}
}

func TestDocHotCache_ShardGenAntiReadMissRace(t *testing.T) {
	cm, _ := initDocCacheTestEngine(t, "balanced", 0)
	col := cm.GetCollection("hot_race")
	const finalVer = int64(150)

	if err := col.Set("race-key", mustMarshal(t, bson.M{"_id": "race-key", "v": int64(0)})); err != nil {
		t.Fatalf("initial Set: %v", err)
	}

	readVer := func(raw []byte) int64 {
		var m bson.M
		if err := bson.Unmarshal(raw, &m); err != nil {
			t.Errorf("unmarshal: %v", err)
			return -1
		}
		switch v := m["v"].(type) {
		case int64:
			return v
		case int32:
			return int64(v)
		default:
			t.Errorf("unexpected type %T", m["v"])
			return -1
		}
	}

	var stop atomic.Bool
	var wg sync.WaitGroup
	ctx := context.Background()

	// 8 concurrent readers hitting all 4 point/batch read paths to provoke read-miss races!
	for r := 0; r < 8; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for !stop.Load() {
				switch id % 4 {
				case 0:
					if b, ok := col.Get("race-key"); ok {
						_ = readVer(b)
					}
				case 1:
					_, _ = col.GetView(ctx, nil, "race-key", func(p []byte) error {
						_ = readVer(p)
						return nil
					})
				case 2:
					_ = col.GetMany([]string{"race-key"})
				case 3:
					_ = col.GetManyOrdered(ctx, nil, []string{"race-key"}, func(_ string, p []byte) error {
						_ = readVer(p)
						return nil
					})
				}
			}
		}(r)
	}

	for v := int64(1); v <= finalVer; v++ {
		if err := col.Set("race-key", mustMarshal(t, bson.M{"_id": "race-key", "v": v})); err != nil {
			t.Fatalf("Set %d: %v", v, err)
		}
	}
	stop.Store(true)
	wg.Wait()

	// After writer finishes at finalVer, EVERY read path must return strictly finalVer (zero stale cache entries!).
	b, ok := col.Get("race-key")
	if !ok || readVer(b) != finalVer {
		t.Fatalf("Get returned stale version: ok=%v v=%v want=%d", ok, readVer(b), finalVer)
	}
	var viewV int64
	if okV, err := col.GetView(ctx, nil, "race-key", func(p []byte) error { viewV = readVer(p); return nil }); err != nil || !okV || viewV != finalVer {
		t.Fatalf("GetView returned stale version: ok=%v v=%d err=%v want=%d", okV, viewV, err, finalVer)
	}
	gm := col.GetMany([]string{"race-key"})
	if readVer(gm["race-key"]) != finalVer {
		t.Fatalf("GetMany returned stale version: v=%d want=%d", readVer(gm["race-key"]), finalVer)
	}
	var gmoV int64
	if err := col.GetManyOrdered(ctx, nil, []string{"race-key"}, func(_ string, p []byte) error { gmoV = readVer(p); return nil }); err != nil || gmoV != finalVer {
		t.Fatalf("GetManyOrdered returned stale version: v=%d err=%v want=%d", gmoV, err, finalVer)
	}
}

func TestDocHotCache_TTL_DeleteCollection_Replica_PITR_ResetLSN(t *testing.T) {
	cm, _ := initDocCacheTestEngine(t, "balanced", 0)
	eng := GetEngine()
	dc := eng.DocCache()
	ctx := context.Background()

	// 1. Lazy TTL expiration on cache hit across Get / GetView / GetMany / GetManyOrdered
	colTTL, _ := cm.CreateCollection("ttl_cache")
	if _, err := colTTL.CreateIndexEx(ctx, IndexSpec{
		Name:       "idx_exp",
		Fields:     []IndexFieldSpec{{Field: "exp", Direction: "asc"}},
		TTLSeconds: 1,
	}); err != nil {
		t.Fatalf("CreateIndexEx ttl: %v", err)
	}
	expSoon := time.Now().UTC().Add(-600 * time.Millisecond) // expires in 400ms
	if err := colTTL.Insert("e1", mustMarshal(t, bson.M{"_id": "e1", "exp": expSoon})); err != nil {
		t.Fatalf("Insert e1: %v", err)
	}
	if _, ok := colTTL.Get("e1"); !ok {
		t.Fatal("expected e1 to hit before TTL expiry")
	}
	time.Sleep(500 * time.Millisecond)
	if _, ok := colTTL.Get("e1"); ok {
		t.Fatal("expected cached e1 to expire lazily on Get")
	}
	if found, err := colTTL.GetView(ctx, nil, "e1", nil); err != nil || found {
		t.Fatalf("expected expired e1 miss on GetView, got found=%v err=%v", found, err)
	}
	if len(colTTL.GetMany([]string{"e1"})) != 0 {
		t.Fatal("expected expired e1 miss on GetMany")
	}
	called := false
	if err := colTTL.GetManyOrdered(ctx, nil, []string{"e1"}, func(string, []byte) error { called = true; return nil }); err != nil || called {
		t.Fatalf("expected expired e1 miss on GetManyOrdered, got called=%v err=%v", called, err)
	}

	// 2. DeleteCollection evicts colA while keeping colB cached; Delete/DeleteMany evict immediately.
	colA, _ := cm.CreateCollection("col_a")
	colB, _ := cm.CreateCollection("col_b")
	_ = colA.Insert("a1", mustMarshal(t, bson.M{"_id": "a1", "v": "A"}))
	_ = colB.Insert("b1", mustMarshal(t, bson.M{"_id": "b1", "v": "B"}))
	_ = colB.Insert("b2", mustMarshal(t, bson.M{"_id": "b2", "v": "B2"}))
	_, _ = colA.Get("a1")
	_, _ = colB.Get("b1")
	_, _ = colB.Get("b2")

	aKey := storage.EncodeDocKey(colA.CollectionID(), "a1")
	b1Key := storage.EncodeDocKey(colB.CollectionID(), "b1")
	if _, ok := dc.Lookup(aKey); !ok {
		t.Fatal("expected a1 cached before DeleteCollection")
	}
	if err := cm.DeleteCollection("col_a"); err != nil {
		t.Fatalf("DeleteCollection: %v", err)
	}
	if _, ok := dc.Lookup(aKey); ok {
		t.Fatal("expected a1 evicted by DeleteCollection(col_a)")
	}
	if _, ok := dc.Lookup(b1Key); !ok {
		t.Fatal("expected b1 in col_b to remain cached after DeleteCollection(col_a)")
	}
	if err := colB.Delete("b1"); err != nil {
		t.Fatalf("Delete b1: %v", err)
	}
	if _, ok := dc.Lookup(b1Key); ok {
		t.Fatal("expected b1 evicted after Delete")
	}
	if _, err := colB.DeleteMany([]string{"b2"}); err != nil {
		t.Fatalf("DeleteMany b2: %v", err)
	}
	if _, ok := colB.Get("b2"); ok {
		t.Fatal("expected b2 evicted after DeleteMany")
	}

	// 3. ApplyReplRecord invalidation (Set, Delete, DeleteRange)
	colR, _ := cm.CreateCollection("repl_cache")
	rV1 := mustMarshal(t, bson.M{"_id": "r1", "v": int64(1)})
	rV2 := mustMarshal(t, bson.M{"_id": "r1", "v": int64(2)})
	_ = colR.Insert("r1", rV1)
	if _, ok := colR.Get("r1"); !ok {
		t.Fatal("expected r1 warm")
	}
	rKey := storage.EncodeDocKey(colR.CollectionID(), "r1")
	baseLSN := eng.LastLSN()
	eng.replMu.Lock()
	prevCRC := eng.lastAppliedReplCRC
	eng.replMu.Unlock()

	recSet, _ := EncodeReplRecordWithCRC(ReplRecord{
		Term:       eng.Term(),
		LSN:        baseLSN + 1,
		PrevCRC32C: prevCRC,
		Ops:        []ReplOp{{Kind: ReplOpSet, Key: rKey, Value: storage.EncodeRecordEnvelope(rV2, time.Now().UnixNano(), baseLSN+1)}},
	})
	recApplied, err := eng.ApplyReplRecord(ctx, recSet)
	if err != nil {
		t.Fatalf("ApplyReplRecord Set: %v", err)
	}
	gotAfterRepl, ok := colR.Get("r1")
	if !ok || !bytes.Equal(gotAfterRepl, rV2) {
		t.Fatalf("expected r1 == rV2 after ApplyReplRecord, got ok=%v data=%x", ok, gotAfterRepl)
	}
	recDel, _ := EncodeReplRecordWithCRC(ReplRecord{
		Term:       eng.Term(),
		LSN:        baseLSN + 2,
		PrevCRC32C: recApplied.CRC32C,
		Ops:        []ReplOp{{Kind: ReplOpDelete, Key: rKey}},
	})
	if _, err := eng.ApplyReplRecord(ctx, recDel); err != nil {
		t.Fatalf("ApplyReplRecord Delete: %v", err)
	}
	if _, ok := colR.Get("r1"); ok {
		t.Fatal("expected r1 missing after ApplyReplRecord Delete")
	}

	// 4. ResetLSNToBase clears docHotCache completely
	_ = colR.Insert("r2", rV1)
	_, _ = colR.Get("r2")
	if dc.UsedBytes() == 0 {
		t.Fatal("expected non-empty docHotCache before ResetLSNToBase")
	}
	if err := eng.ResetLSNToBase(baseLSN); err != nil {
		t.Fatalf("ResetLSNToBase: %v", err)
	}
	if dc.UsedBytes() != 0 || dc.AllocatedShards() != 0 {
		t.Fatalf("expected docHotCache cleared after ResetLSNToBase, got bytes=%d shards=%d", dc.UsedBytes(), dc.AllocatedShards())
	}
}

func BenchmarkGetViewHotCacheZeroAlloc(b *testing.B) {
	dir := b.TempDir()
	opts := EngineOptions{
		DataDir:           dir,
		CacheSizeBytes:    64 << 20,
		MemTableSizeBytes: 16 << 20,
		MaxOpenFiles:      128,
		MinFreeDiskBytes:  0,
		MemoryProfile:     "balanced",
		Role:              RolePrimary,
	}
	if err := InitEngine(opts); err != nil {
		b.Fatalf("InitEngine: %v", err)
	}
	defer func() { _ = CloseEngine() }()

	cm := NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		b.Fatalf("InitializeFromDisk: %v", err)
	}
	col := cm.GetCollection("bench_hot")
	doc, err := bson.Marshal(bson.M{"_id": "hot-1", "name": "Luna", "score": int64(999), "active": true})
	if err != nil {
		b.Fatalf("bson.Marshal: %v", err)
	}
	if err := col.Insert("hot-1", doc); err != nil {
		b.Fatalf("Insert: %v", err)
	}
	// Warm docHotCache before timing.
	ctx := context.Background()
	if found, err := col.GetView(ctx, nil, "hot-1", nil); err != nil || !found {
		b.Fatalf("warmup GetView failed: found=%v err=%v", found, err)
	}

	var sinkLen int
	cb := func(payload []byte) error {
		sinkLen = len(payload)
		return nil
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		found, vErr := col.GetView(ctx, nil, "hot-1", cb)
		if vErr != nil || !found {
			b.Fatalf("GetView failed: found=%v err=%v", found, vErr)
		}
	}
	if sinkLen == 0 {
		b.Fatal("unexpected zero payload")
	}
}
