package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/globalconst"
	"lunadb/internal/storage"
)

func TestDocHotCache_GhostBoundedAndNoLargeKeyRetention(t *testing.T) {
	dc := newDocHotCache(48 << 20)
	sh := &dc.shards[0]
	sh.ghostMap = make(map[uint64]*ghostNode)
	if sh.ghostMaxEntries <= 0 {
		t.Fatalf("expected positive ghostMaxEntries, got %d", sh.ghostMaxEntries)
	}
	// Verify large keys (> docCacheGhostMaxKey) are never pushed into ghostMap.
	longKey := strings.Repeat("k", docCacheGhostMaxKey+32)
	sh.mu.Lock()
	dc.pushGhostLocked(sh, longKey, 1)
	cnt := len(sh.ghostMap)
	sh.mu.Unlock()
	if cnt != 0 {
		t.Fatalf("expected large key to skip ghostMap, got len=%d", cnt)
	}
	// Verify short keys respect ghostMaxEntries strictly.
	sh.mu.Lock()
	for i := 0; i < sh.ghostMaxEntries+200; i++ {
		dc.pushGhostLocked(sh, fmt.Sprintf("short_%d", i), 1)
	}
	gotCount := sh.ghost.count
	gotMapLen := len(sh.ghostMap)
	sh.mu.Unlock()
	if gotCount != sh.ghostMaxEntries || gotMapLen != sh.ghostMaxEntries {
		t.Fatalf("ghost queue exceeded cap: count=%d map=%d cap=%d", gotCount, gotMapLen, sh.ghostMaxEntries)
	}
}

func TestDocHotCache_CloseAndConcurrentClearAllocatedShards(t *testing.T) {
	dc := newDocHotCache(4 << 20)
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			payload := []byte("0123456789abcdef")
			for i := 0; i < 200; i++ {
				select {
				case <-stop:
					return
				default:
				}
				dk := storage.EncodeDocKey(1, fmt.Sprintf("k_%d_%d", id, i))
				dc.PutIfGen(dk, 1, payload, dc.ShardGen(dk))
			}
		}(g)
	}
	for i := 0; i < 20; i++ {
		dc.Clear()
	}
	close(stop)
	wg.Wait()

	dc.Close()
	if dc.AllocatedShards() != 0 {
		t.Fatalf("expected 0 allocated shards after Close, got %d", dc.AllocatedShards())
	}
	if dc.UsedBytes() != 0 {
		t.Fatalf("expected 0 used bytes after Close, got %d", dc.UsedBytes())
	}
	dk := storage.EncodeDocKey(1, "after_close")
	dc.PutIfGen(dk, 1, []byte("ignored"), dc.ShardGen(dk))
	if dc.AllocatedShards() != 0 || dc.UsedBytes() != 0 {
		t.Fatalf("expected PutIfGen after Close to be rejected, got shards=%d bytes=%d", dc.AllocatedShards(), dc.UsedBytes())
	}
}

func TestDocHotCache_PutIfGenSelfEvictionAndDuplicateMiss(t *testing.T) {
	dc := newDocHotCache(4 << 20)
	dk := storage.EncodeDocKey(1, "dup_key")
	smallMax := dc.shards[docCacheShardIndex(dk)].smallMaxBytes
	if smallMax < maxDocCacheEntryBytes {
		// Force oversized entry > smallMaxBytes check.
		big := make([]byte, min(int(smallMax)+100, maxDocCacheEntryBytes))
		dc.PutIfGen(dk, 1, big, dc.ShardGen(dk))
		if _, ok := dc.Lookup(dk); ok {
			t.Fatal("expected entry larger than smallMaxBytes to be bypassed without self-eviction churn")
		}
	}

	// Duplicate miss with same expectedGen must NOT demote an existing promoted main entry.
	gen := dc.ShardGen(dk)
	smallPayload := []byte("value-1")
	dc.PutIfGen(dk, 1, smallPayload, gen)
	sh := &dc.shards[docCacheShardIndex(dk)]
	sh.mu.Lock()
	node := sh.items[string(dk)]
	sh.small.remove(node)
	node.inMain = true
	sh.main.pushHead(node)
	sh.mu.Unlock()

	dc.PutIfGen(dk, 1, []byte("value-2"), gen)
	sh.mu.RLock()
	stillMain := sh.items[string(dk)] != nil && sh.items[string(dk)].inMain
	val := string(sh.items[string(dk)].payload)
	sh.mu.RUnlock()
	if !stillMain || val != "value-1" {
		t.Fatalf("duplicate PutIfGen unexpectedly replaced/demoted main entry: inMain=%v val=%q", stillMain, val)
	}
}

func TestGetManyOrdered_FailsClosedOnCorruptedRecord(t *testing.T) {
	dir := t.TempDir()
	if err := InitEngine(testEngineOptions(dir)); err != nil {
		t.Fatalf("InitEngine: %v", err)
	}
	defer func() { _ = CloseEngine() }()
	cm := NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		t.Fatalf("InitializeFromDisk: %v", err)
	}
	col, err := cm.CreateCollection("crc_mget")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	doc, _ := bson.Marshal(bson.M{"_id": "d1", "v": "ok"})
	if err := col.Set("d1", doc); err != nil {
		t.Fatalf("Set: %v", err)
	}
	// Bypass docHotCache and corrupt the stored envelope directly in Pebble.
	GetEngine().docCache.Clear()
	engSt, err := GetEngine().Storage()
	if err != nil {
		t.Fatalf("Storage: %v", err)
	}
	docKey := storage.EncodeDocKey(col.CollectionID(), "d1")
	raw, found, err := engSt.Get(context.Background(), docKey)
	if err != nil || !found {
		t.Fatalf("raw get failed: found=%v err=%v", found, err)
	}
	raw[len(raw)-1] ^= 0xFF
	b := engSt.NewBatch(false)
	_ = b.Set(docKey, raw)
	_ = b.Commit(context.Background(), storage.SyncDurable)
	_ = b.Close()

	mErr := col.GetManyOrdered(context.Background(), nil, []string{"d1"}, func(_ string, _ []byte) error {
		return nil
	})
	if !errors.Is(mErr, storage.ErrCorruptedData) {
		t.Fatalf("expected ErrCorruptedData from GetManyOrdered, got %v", mErr)
	}
}

func TestTxGetEffectiveValue_EnforcesLazyTTLOnUncommittedSet(t *testing.T) {
	dir := t.TempDir()
	if err := InitEngine(testEngineOptions(dir)); err != nil {
		t.Fatalf("InitEngine: %v", err)
	}
	defer func() { _ = CloseEngine() }()
	cm := NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		t.Fatalf("InitializeFromDisk: %v", err)
	}
	tm := NewTransactionManager(cm)
	col, err := cm.CreateCollection("tx_ttl")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	if _, err := col.CreateIndexEx(context.Background(), IndexSpec{
		Name:       "idx_exp",
		Fields:     []IndexFieldSpec{{Field: "expires_at", Direction: "asc"}},
		TTLSeconds: 1,
	}); err != nil {
		t.Fatalf("CreateIndexEx: %v", err)
	}
	txID, err := tm.BeginEx(TxOptions{})
	if err != nil {
		t.Fatalf("BeginEx: %v", err)
	}
	defer func() { _ = tm.Rollback(txID) }()

	expiredDoc, _ := bson.Marshal(bson.M{"_id": "t1", "expires_at": time.Now().UTC().Add(-10 * time.Second)})
	if err := tm.RecordWrite(txID, WriteOperation{OpType: OpTypeSet, Collection: "tx_ttl", Key: "t1", Value: expiredDoc}); err != nil {
		t.Fatalf("RecordWrite: %v", err)
	}
	if _, found, err := tm.GetEffectiveValue(txID, "tx_ttl", "t1"); err != nil || found {
		t.Fatalf("expected uncommitted TTL-expired doc to be hidden inside TX: found=%v err=%v", found, err)
	}
}

func TestRollup_PrecisionMinMaxAliasAndAtomicCleanup(t *testing.T) {
	// 1. encodeMicroInt128FromRaw exact precision in (9e9, 9e12)
	b1, _ := bson.Marshal(bson.M{"v": float64(1000000000001.0)})
	b2, _ := bson.Marshal(bson.M{"v": float64(-1000000000000.0)})
	rv1, _ := bson.Raw(b1).LookupErr("v")
	rv2, _ := bson.Raw(b2).LookupErr("v")
	lo1, hi1, ok1 := encodeMicroInt128FromRaw(rv1)
	lo2, hi2, ok2 := encodeMicroInt128FromRaw(rv2)
	if !ok1 || !ok2 {
		t.Fatalf("encodeMicroInt128FromRaw failed: ok1=%v ok2=%v", ok1, ok2)
	}
	sumLo, sumHi := addInt128(lo1, hi1, lo2, hi2)
	got := decodeMicroInt128ToFloat(sumLo, sumHi)
	if got != 1.0 {
		t.Fatalf("expected exact 1.0 from (1e12+1) + (-1e12), got %g", got)
	}

	// 2. Canonical filter equality regardless of map key order
	mA := map[string]any{"field": "a", "op": "=", "value": int64(1)}
	mB := map[string]any{"value": int64(1), "field": "a", "op": "="}
	if !equalCanonicalFilterMaps(mA, mB) {
		t.Fatal("expected equalCanonicalFilterMaps to ignore Go map iteration order")
	}

	// 3. Alias collision with group_by rejected
	if _, err := normalizeRollupSpec(RollupSpec{
		Name:    "bad_alias",
		GroupBy: []string{"region"},
		Metrics: []RollupMetricSpec{{Alias: "region", Func: globalconst.AggCount, Field: "*"}},
	}); !errors.Is(err, ErrInvalidIndexField) {
		t.Fatalf("expected alias collision error, got %v", err)
	}

	// 4. lookupMinMax skips NaN, +/-Inf, and bool values + atomic support index drop
	dir := t.TempDir()
	if err := InitEngine(testEngineOptions(dir)); err != nil {
		t.Fatalf("InitEngine: %v", err)
	}
	defer func() { _ = CloseEngine() }()
	cm := NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		t.Fatalf("InitializeFromDisk: %v", err)
	}
	col, err := cm.CreateCollection("rol_edge")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	docs := []bson.M{
		{"_id": "1", "grp": "g1", "val": math.NaN()},
		{"_id": "2", "grp": "g1", "val": math.Inf(1)},
		{"_id": "3", "grp": "g1", "val": math.Inf(-1)},
		{"_id": "4", "grp": "g1", "val": true},
		{"_id": "5", "grp": "g1", "val": 10.5},
		{"_id": "6", "grp": "g1", "val": 42.25},
	}
	for _, d := range docs {
		raw, _ := bson.Marshal(d)
		if err := col.Set(d["_id"].(string), raw); err != nil {
			t.Fatalf("Set %v: %v", d["_id"], err)
		}
	}
	created, err := col.CreateRollup(context.Background(), RollupSpec{
		Name:    "r_minmax",
		GroupBy: []string{"grp"},
		Metrics: []RollupMetricSpec{
			{Alias: "min_v", Func: globalconst.AggMin, Field: "val"},
			{Alias: "max_v", Func: globalconst.AggMax, Field: "val"},
		},
	})
	if err != nil {
		t.Fatalf("CreateRollup: %v", err)
	}
	rows, _, err := col.QueryRollup(context.Background(), "r_minmax")
	if err != nil || len(rows) != 1 {
		t.Fatalf("QueryRollup failed: len=%d err=%v", len(rows), err)
	}
	if rows[0]["min_v"] != 10.5 || rows[0]["max_v"] != 42.25 {
		t.Fatalf("expected min=10.5 max=42.25 skipping NaN/Inf/bool, got %v", rows[0])
	}
	if len(created.OwnedSupportIndexes) != 1 {
		t.Fatalf("expected 1 owned support index, got %v", created.OwnedSupportIndexes)
	}
	supName := created.OwnedSupportIndexes[0]
	if err := col.DeleteRollup("r_minmax"); err != nil {
		t.Fatalf("DeleteRollup: %v", err)
	}
	if _, ok := col.GetIndexByName(supName); ok {
		t.Fatalf("expected owned support index %q to be dropped atomically with rollup", supName)
	}
	rep, err := ScrubEngineBijectiveIntegrity(context.Background(), GetEngine())
	if err != nil || !rep.OK {
		t.Fatalf("scrubber failed after atomic rollup delete: ok=%v err=%v violations=%v", rep != nil && rep.OK, err, rep.Violations)
	}
}

func TestCoveringIndex_PreservesArrayOfSubdocs(t *testing.T) {
	raw, _ := bson.Marshal(bson.M{
		"_id": "ord_1",
		"cat": "books",
		"items": bson.A{
			bson.M{"price": 12.5, "extra": "ignored"},
			bson.M{"price": 7.5, "extra": "ignored2"},
		},
	})
	spec := IndexSpec{
		Name:    "idx_cat_items",
		Fields:  []IndexFieldSpec{{Field: "cat", Direction: "asc"}},
		Include: []string{"items.price"},
	}
	covBytes, err := buildCoveringBSON("ord_1", raw, spec)
	if err != nil {
		t.Fatalf("buildCoveringBSON: %v", err)
	}
	var cov bson.M
	if err := bson.Unmarshal(covBytes, &cov); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	arr, ok := cov["items"].(bson.A)
	if !ok || len(arr) != 2 {
		t.Fatalf("expected items array of len 2 in covering doc, got %#v", cov["items"])
	}
	p0 := arr[0].(bson.M)["price"]
	p1 := arr[1].(bson.M)["price"]
	if p0 != 12.5 || p1 != 7.5 {
		t.Fatalf("expected extracted item prices [12.5, 7.5], got [%v, %v]", p0, p1)
	}
}

func TestGroupCommit_ConcurrentTrackedBatchesContiguousLSNAndCRC(t *testing.T) {
	dir := t.TempDir()
	opts := testEngineOptions(dir)
	opts.ReplicationEnabled = true
	if err := InitEngine(opts); err != nil {
		t.Fatalf("InitEngine: %v", err)
	}
	defer func() { _ = CloseEngine() }()
	cm := NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		t.Fatalf("InitializeFromDisk: %v", err)
	}
	col, err := cm.CreateCollection("gc_counters")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	const workers = 16
	const opsPerWorker = 10
	var wg sync.WaitGroup
	errCh := make(chan error, workers*opsPerWorker)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < opsPerWorker; i++ {
				doc, _ := bson.Marshal(bson.M{"_id": fmt.Sprintf("w%d_i%d", id, i), "v": i})
				if sErr := col.Set(fmt.Sprintf("w%d_i%d", id, i), doc); sErr != nil {
					errCh <- sErr
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatalf("concurrent Set failed: %v", e)
	}

	eng := GetEngine()
	lastLSN := eng.LastLSN()
	if lastLSN == 0 {
		t.Fatal("expected lastLSN > 0")
	}
	engSt, err := eng.Storage()
	if err != nil {
		t.Fatalf("Storage: %v", err)
	}
	var prevCRC uint32
	for lsn := uint64(1); lsn <= lastLSN; lsn++ {
		raw, found, gErr := engSt.Get(context.Background(), storage.EncodeReplKey(lsn))
		if gErr != nil || !found {
			t.Fatalf("missing NSRepl record at LSN %d (found=%v err=%v)", lsn, found, gErr)
		}
		rec, decErr := DecodeReplRecord(raw)
		if decErr != nil {
			t.Fatalf("corrupt NSRepl record at LSN %d: %v", lsn, decErr)
		}
		if rec.LSN != lsn {
			t.Fatalf("LSN mismatch: got %d want %d", rec.LSN, lsn)
		}
		if lsn > 1 && rec.PrevCRC32C != prevCRC {
			t.Fatalf("PrevCRC32C chain broken at LSN %d: got 0x%x want 0x%x", lsn, rec.PrevCRC32C, prevCRC)
		}
		prevCRC = rec.CRC32C
	}
	if !bytes.Equal([]byte{}, []byte{}) {
		t.Fatal("unreachable")
	}
}

func TestApplyReplRecordsBatch_AtomicCoalesce_DeleteRangeSplit_AndDivergence(t *testing.T) {
	dir := t.TempDir()
	opts := testEngineOptions(dir)
	opts.ReplicationEnabled = true
	opts.Role = RoleReplica
	if err := InitEngine(opts); err != nil {
		t.Fatalf("InitEngine: %v", err)
	}
	defer func() { _ = CloseEngine() }()
	eng := GetEngine()

	// Build contiguous records 1..5 where record 3 contains a DeleteRange (must split cleanly).
	var rawBatch [][]byte
	var prevCRC uint32
	for lsn := uint64(1); lsn <= 5; lsn++ {
		var ops []ReplOp
		switch lsn {
		case 1:
			ops = []ReplOp{{Kind: ReplOpSet, Key: storage.EncodeDocKey(1, "k1"), Value: []byte("v1")}}
		case 2:
			ops = []ReplOp{{Kind: ReplOpSet, Key: storage.EncodeDocKey(1, "k2"), Value: []byte("v2")}}
		case 3:
			ops = []ReplOp{{
				Kind:  ReplOpDeleteRange,
				Key:   storage.EncodeDocKey(1, "k1"),
				Value: storage.EncodeDocKey(1, "k2"),
			}}
		case 4:
			ops = []ReplOp{{Kind: ReplOpSet, Key: storage.EncodeDocKey(1, "k1"), Value: []byte("v1-after")}}
		case 5:
			ops = []ReplOp{{Kind: ReplOpSet, Key: storage.EncodeDocKey(1, "k3"), Value: []byte("v3")}}
		}
		raw, crc := EncodeReplRecordWithCRC(ReplRecord{
			Term:          1,
			LSN:           lsn,
			TimestampNano: int64(lsn),
			PrevCRC32C:    prevCRC,
			Ops:           ops,
		})
		rawBatch = append(rawBatch, raw)
		prevCRC = crc
	}

	recs, err := eng.ApplyReplRecordsBatch(context.Background(), rawBatch)
	if err != nil {
		t.Fatalf("ApplyReplRecordsBatch failed: %v", err)
	}
	if len(recs) != 5 || eng.LastLSN() != 5 {
		t.Fatalf("expected 5 records applied and lastLSN=5, got len=%d lastLSN=%d", len(recs), eng.LastLSN())
	}
	st, err := eng.Storage()
	if err != nil {
		t.Fatalf("Storage: %v", err)
	}
	checkVal := func(id, want string, wantFound bool) {
		t.Helper()
		val, found, gErr := st.Get(context.Background(), storage.EncodeDocKey(1, id))
		if gErr != nil || found != wantFound || (wantFound && string(val) != want) {
			t.Fatalf("key %s mismatch: found=%v (want %v) val=%q (want %q) err=%v", id, found, wantFound, string(val), want, gErr)
		}
	}
	checkVal("k1", "v1-after", true)
	checkVal("k2", "v2", true)
	checkVal("k3", "v3", true)
	// Confirm NSRepl persisted all 5 records on the live replica for failover resumption.
	for lsn := uint64(1); lsn <= 5; lsn++ {
		if _, found, gErr := st.Get(context.Background(), storage.EncodeReplKey(lsn)); gErr != nil || !found {
			t.Fatalf("expected replica NSRepl record at LSN %d (found=%v err=%v)", lsn, found, gErr)
		}
	}

	// Divergence check: non-contiguous LSN inside a batch must reject atomically BEFORE mutating state.
	raw6, _ := EncodeReplRecordWithCRC(ReplRecord{
		Term: 1, LSN: 6, PrevCRC32C: prevCRC,
		Ops: []ReplOp{{Kind: ReplOpSet, Key: storage.EncodeDocKey(1, "k6"), Value: []byte("should-not-apply")}},
	})
	raw8, _ := EncodeReplRecordWithCRC(ReplRecord{
		Term: 1, LSN: 8, PrevCRC32C: prevCRC,
		Ops: []ReplOp{{Kind: ReplOpSet, Key: storage.EncodeDocKey(1, "k8"), Value: []byte("gap")}},
	})
	if _, err := eng.ApplyReplRecordsBatch(context.Background(), [][]byte{raw6, raw8}); !errors.Is(err, ErrReplDivergence) {
		t.Fatalf("expected ErrReplDivergence on LSN gap in batch, got %v", err)
	}
	if eng.LastLSN() != 5 {
		t.Fatalf("expected lastLSN to remain 5 after rejected batch, got %d", eng.LastLSN())
	}
	checkVal("k6", "", false)

	// Bad PrevCRC32C inside batch must also reject atomically.
	raw6Good, _ := EncodeReplRecordWithCRC(ReplRecord{
		Term: 1, LSN: 6, PrevCRC32C: prevCRC,
		Ops: []ReplOp{{Kind: ReplOpSet, Key: storage.EncodeDocKey(1, "k6"), Value: []byte("v6")}},
	})
	raw7BadCRC, _ := EncodeReplRecordWithCRC(ReplRecord{
		Term: 1, LSN: 7, PrevCRC32C: prevCRC ^ 0xDEADBEEF,
		Ops: []ReplOp{{Kind: ReplOpSet, Key: storage.EncodeDocKey(1, "k7"), Value: []byte("bad-crc")}},
	})
	if _, err := eng.ApplyReplRecordsBatch(context.Background(), [][]byte{raw6Good, raw7BadCRC}); !errors.Is(err, ErrReplDivergence) {
		t.Fatalf("expected ErrReplDivergence on PrevCRC32C mismatch in batch, got %v", err)
	}
	if eng.LastLSN() != 5 {
		t.Fatalf("expected lastLSN to remain 5 after bad CRC batch, got %d", eng.LastLSN())
	}
	checkVal("k6", "", false)
}
