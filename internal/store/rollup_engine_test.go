package store

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/storage"
)

func indexRollupRowsByKey(rows []bson.M, keyField string) map[any]bson.M {
	out := make(map[any]bson.M, len(rows))
	for _, r := range rows {
		out[r[keyField]] = r
	}
	return out
}

func TestRollup_ExactACIDLifecycle_Decimal_BigInt_MinMax_TTL(t *testing.T) {
	cm, tm, _ := setupTestEngine(t)
	eng := GetEngine()
	ctx := context.Background()

	col, err := cm.CreateCollection("orders_r")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	if _, err := col.CreateIndexEx(ctx, IndexSpec{
		Name:       "idx_exp",
		Fields:     []IndexFieldSpec{{Field: "exp", Direction: "asc"}},
		TTLSeconds: 1,
	}); err != nil {
		t.Fatalf("CreateIndexEx ttl: %v", err)
	}

	spec, err := col.CreateRollup(ctx, RollupSpec{
		Name:          "sales_by_region",
		GroupBy:       []string{"region"},
		PartialFilter: map[string]any{"field": "status", "op": "=", "value": "paid"},
		Metrics: []RollupMetricSpec{
			{Alias: "cnt", Func: "count", Field: "*"},
			{Alias: "sum_amt", Func: "sum", Field: "amount"},
			{Alias: "avg_amt", Func: "avg", Field: "amount"},
			{Alias: "min_amt", Func: "min", Field: "amount"},
			{Alias: "max_amt", Func: "max", Field: "amount"},
			{Alias: "min_label", Func: "min", Field: "label"},
			{Alias: "max_label", Func: "max", Field: "label"},
			{Alias: "min_ts", Func: "min", Field: "ts"},
			{Alias: "max_ts", Func: "max", Field: "ts"},
		},
	})
	if err != nil {
		t.Fatalf("CreateRollup: %v", err)
	}
	if spec.State != RollupStateReady || len(spec.OwnedSupportIndexes) != 3 {
		t.Fatalf("unexpected rollup spec: %+v", spec)
	}

	// Dropping a coupled support index directly MUST be rejected while rollup is active.
	if err := col.DeleteIndex(spec.OwnedSupportIndexes[0]); !errors.Is(err, ErrInvalidIndexField) {
		t.Fatalf("expected DeleteIndex to block dropping rollup support index, got %v", err)
	}

	t1 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	future := time.Now().UTC().Add(1 * time.Hour)

	// Insert initial docs via Insert + SetMany (including one non-matching status='draft').
	_ = col.Insert("o1", mustMarshal(t, bson.M{"_id": "o1", "region": "us", "status": "paid", "amount": float64(10), "label": "b", "ts": t1, "exp": future}))
	_, _, err = col.SetMany(map[string][]byte{
		"o2": mustMarshal(t, bson.M{"_id": "o2", "region": "us", "status": "paid", "amount": float64(50), "label": "a", "ts": t2, "exp": future}),
		"o3": mustMarshal(t, bson.M{"_id": "o3", "region": "us", "status": "paid", "amount": float64(100), "label": "c", "ts": t1, "exp": future}),
		"o4": mustMarshal(t, bson.M{"_id": "o4", "region": "us", "status": "draft", "amount": float64(999), "label": "z", "ts": t2, "exp": future}),
		"o5": mustMarshal(t, bson.M{"_id": "o5", "region": "eu", "status": "paid", "amount": float64(25), "label": "m", "ts": t1, "exp": future}),
	})
	if err != nil {
		t.Fatalf("SetMany: %v", err)
	}

	// Mutate: $inc o2.amount (+5 -> 55), change o3.region us -> eu AND amount 100 -> 30 (tests group move + MAX drop!).
	upO2, err := CompileUpdateSpec(mustMarshal(t, bson.M{"$inc": bson.M{"amount": 5}}))
	if err != nil {
		t.Fatalf("CompileUpdateSpec o2: %v", err)
	}
	if _, err := col.Mutate("o2", MutateOptions{Update: upO2}); err != nil {
		t.Fatalf("Mutate o2: %v", err)
	}
	upO3, err := CompileUpdateSpec(mustMarshal(t, bson.M{"$set": bson.M{"region": "eu", "amount": float64(30)}}))
	if err != nil {
		t.Fatalf("CompileUpdateSpec o3: %v", err)
	}
	if _, err := col.Mutate("o3", MutateOptions{Update: upO3}); err != nil {
		t.Fatalf("Mutate o3: %v", err)
	}
	// Delete o1 (min of us jumps from 10 to 55!).
	if err := col.Delete("o1"); err != nil {
		t.Fatalf("Delete o1: %v", err)
	}
	// Aborted MVCC TX must cause 0 drift!
	txAbort, _ := tm.BeginEx(TxOptions{})
	_ = tm.RecordWrite(txAbort, WriteOperation{
		Collection: "orders_r",
		Key:        "o_abort",
		Value:      mustMarshal(t, bson.M{"_id": "o_abort", "region": "us", "status": "paid", "amount": float64(99999), "exp": future}),
		OpType:     OpTypeSet,
	})
	_ = tm.Rollback(txAbort)
	// Committed MVCC TX must apply exact delta!
	txOK, _ := tm.BeginEx(TxOptions{})
	_ = tm.RecordWrite(txOK, WriteOperation{
		Collection: "orders_r",
		Key:        "o6",
		Value:      mustMarshal(t, bson.M{"_id": "o6", "region": "apac", "status": "paid", "amount": float64(42), "label": "k", "ts": t2, "exp": future}),
		OpType:     OpTypeSet,
	})
	if err := tm.Commit(txOK); err != nil {
		t.Fatalf("Commit txOK: %v", err)
	}
	// DeleteMany on o6 removes apac completely -> empty group MUST be auto-omitted!
	if _, err := col.DeleteMany([]string{"o6"}); err != nil {
		t.Fatalf("DeleteMany o6: %v", err)
	}
	// TTL sweep removes expired doc cleanly -> rollup updates with 0 drift!
	past := time.Now().UTC().Add(-10 * time.Second)
	_ = col.Insert("o_ttl", mustMarshal(t, bson.M{"_id": "o_ttl", "region": "eu", "status": "paid", "amount": float64(500), "exp": past}))
	ps, _ := cm.GetPebbleStore("orders_r")
	if n := ps.sweepExpiredTTL(ctx, time.Now().UTC()); n != 1 {
		t.Fatalf("expected sweepExpiredTTL to delete 1 doc, got %d", n)
	}

	rows, _, err := col.QueryRollup(ctx, "sales_by_region")
	if err != nil {
		t.Fatalf("QueryRollup: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("expected 2 non-empty groups (eu, us) with apac omitted, got %v", rows)
	}
	byReg := indexRollupRowsByKey(rows, "region")
	us := byReg["us"]
	if us["cnt"] != 1 || us["sum_amt"] != float64(55) || us["avg_amt"] != float64(55) || us["min_amt"] != float64(55) || us["max_amt"] != float64(55) || us["min_label"] != "a" || us["min_ts"] != t2 {
		t.Fatalf("unexpected us rollup row: %v", us)
	}
	eu := byReg["eu"]
	if eu["cnt"] != 2 || eu["sum_amt"] != float64(55) || eu["avg_amt"] != float64(27.5) || eu["min_amt"] != float64(25) || eu["max_amt"] != float64(30) || eu["min_label"] != "c" || eu["max_label"] != "m" || eu["min_ts"] != t1 {
		t.Fatalf("unexpected eu rollup row: %v", eu)
	}

	// Verify exact decimal (+19.99 / -19.99 x 500) and int64 > 2^53 precision in a global rollup!
	decCol, _ := cm.CreateCollection("dec_rollup")
	if _, err := decCol.CreateRollup(ctx, RollupSpec{
		Name: "global_totals",
		Metrics: []RollupMetricSpec{
			{Alias: "cnt", Func: "count", Field: "*"},
			{Alias: "dec_sum", Func: "sum", Field: "price"},
			{Alias: "big_sum", Func: "sum", Field: "big"},
		},
	}); err != nil {
		t.Fatalf("CreateRollup global: %v", err)
	}
	big1 := int64(9007199254740993) // 2^53 + 1
	batch := make(map[string][]byte, 1002)
	for i := 0; i < 500; i++ {
		batch[fmt.Sprintf("p_%d", i)] = mustMarshal(t, bson.M{"_id": fmt.Sprintf("p_%d", i), "price": 19.99})
		batch[fmt.Sprintf("n_%d", i)] = mustMarshal(t, bson.M{"_id": fmt.Sprintf("n_%d", i), "price": -19.99})
	}
	batch["b1"] = mustMarshal(t, bson.M{"_id": "b1", "big": big1})
	batch["b2"] = mustMarshal(t, bson.M{"_id": "b2", "big": int64(1)})
	if _, _, err := decCol.SetMany(batch); err != nil {
		t.Fatalf("SetMany dec_rollup: %v", err)
	}
	gRows, _, err := decCol.QueryRollup(ctx, "global_totals")
	if err != nil || len(gRows) != 1 {
		t.Fatalf("global QueryRollup: err=%v rows=%v", err, gRows)
	}
	if gRows[0]["cnt"] != 1002 || gRows[0]["dec_sum"] != float64(0) {
		t.Fatalf("decimal drift detected! got cnt=%v dec_sum=%v", gRows[0]["cnt"], gRows[0]["dec_sum"])
	}
	if gotBig, ok := gRows[0]["big_sum"].(int64); !ok || gotBig != big1+1 {
		t.Fatalf("big_sum precision lost: got %v (%T), want int64(%d)", gRows[0]["big_sum"], gRows[0]["big_sum"], big1+1)
	}

	// Scrub must pass 100% bijectively across NSData <-> NSIndex <-> NSRollup!
	rep, err := ScrubEngineBijectiveIntegrity(ctx, eng)
	if err != nil || !rep.OK || rep.TotalRollupKeys == 0 {
		t.Fatalf("ScrubEngineBijectiveIntegrity failed: err=%v ok=%v keys=%d violations=%v", err, rep.OK, rep.TotalRollupKeys, rep.Violations)
	}

	// DeleteRollup drops both NSRollup and owned auto-created support indexes!
	ownedCopy := append([]string(nil), spec.OwnedSupportIndexes...)
	if err := col.DeleteRollup("sales_by_region"); err != nil {
		t.Fatalf("DeleteRollup: %v", err)
	}
	for _, idxName := range ownedCopy {
		if _, found := col.GetIndexByName(idxName); found {
			t.Fatalf("expected owned support index %q to be deleted with rollup", idxName)
		}
	}
}

func TestRollup_OnlineBackfillConcurrent_Scrub_And_OrphanPurge(t *testing.T) {
	cm, _, _ := setupTestEngine(t)
	eng := GetEngine()
	ctx := context.Background()

	col, _ := cm.CreateCollection("concurrent_r")
	initBatch := make(map[string][]byte, 300)
	cats := []string{"a", "b", "c"}
	for i := 0; i < 300; i++ {
		id := fmt.Sprintf("init_%04d", i)
		initBatch[id] = mustMarshal(t, bson.M{"_id": id, "cat": cats[i%3], "v": int64(10)})
	}
	if _, _, err := col.SetMany(initBatch); err != nil {
		t.Fatalf("SetMany: %v", err)
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			id := fmt.Sprintf("live_%04d", i)
			_ = col.Insert(id, mustMarshal(t, bson.M{"_id": id, "cat": cats[i%3], "v": int64(5)}))
			if i%5 == 0 {
				_ = col.Delete(fmt.Sprintf("init_%04d", i))
			}
		}
	}()

	if _, err := col.CreateRollup(ctx, RollupSpec{
		Name:    "by_cat",
		GroupBy: []string{"cat"},
		Metrics: []RollupMetricSpec{
			{Alias: "cnt", Func: "count", Field: "*"},
			{Alias: "sum_v", Func: "sum", Field: "v"},
		},
	}); err != nil {
		t.Fatalf("CreateRollup concurrent: %v", err)
	}
	wg.Wait()

	// Compare rollup against ground-truth full scan + bijective scrub!
	wantCnt := map[string]int{}
	wantSum := map[string]int64{}
	col.StreamAll(func(_ string, payload []byte) bool {
		var m bson.M
		if bson.Unmarshal(payload, &m) == nil {
			c := m["cat"].(string)
			wantCnt[c]++
			wantSum[c] += m["v"].(int64)
		}
		return true
	})
	rows, _, err := col.QueryRollup(ctx, "by_cat")
	if err != nil {
		t.Fatalf("QueryRollup: %v", err)
	}
	for _, r := range rows {
		c := r["cat"].(string)
		if r["cnt"] != wantCnt[c] || r["sum_v"] != float64(wantSum[c]) {
			t.Fatalf("concurrent backfill drift on %s: got (%v, %v), want (%d, %d)", c, r["cnt"], r["sum_v"], wantCnt[c], wantSum[c])
		}
	}

	rep, err := ScrubEngineBijectiveIntegrity(ctx, eng)
	if err != nil || !rep.OK {
		t.Fatalf("scrub after concurrent backfill failed: err=%v violations=%v", err, rep.Violations)
	}

	// Simulate orphaned BUILDING rollup and verify ReloadFromDisk purges it!
	ps, _ := cm.GetPebbleStore("concurrent_r")
	ps.metaMu.Lock()
	orpID := ps.nextRollupID
	ps.nextRollupID++
	ps.rollups = append(ps.rollups, RollupSpec{
		ID:      orpID,
		Name:    "crashed_rollup",
		GroupBy: []string{"cat"},
		Metrics: []RollupMetricSpec{{Alias: "c", Func: "count", Field: "*"}},
		State:   RollupStateBuilding,
	})
	tb, _ := eng.NewTrackedBatch(false)
	_ = ps.persistCatalogLocked(ctx, tb)
	_ = tb.Merge(encodeRollupRowKey(ps.colID, orpID, nil), encodeRollupDelta(1, nil))
	_ = tb.Commit(ctx)
	_ = tb.Close()
	ps.metaMu.Unlock()

	if err := cm.ReloadFromDisk(eng); err != nil {
		t.Fatalf("ReloadFromDisk: %v", err)
	}
	if _, exists := cm.GetCollection("concurrent_r").GetRollupByName("crashed_rollup"); exists {
		t.Fatal("expected orphaned BUILDING rollup purged on ReloadFromDisk")
	}

	// DeleteCollection must remove NSRollup cleanly.
	if err := cm.DeleteCollection("concurrent_r"); err != nil {
		t.Fatalf("DeleteCollection: %v", err)
	}
	repAfterDel, err := ScrubEngineBijectiveIntegrity(ctx, eng)
	if err != nil || !repAfterDel.OK {
		t.Fatalf("scrub after DeleteCollection failed: err=%v violations=%v", err, repAfterDel.Violations)
	}
	_ = math.IsNaN(0)
	_ = storage.NSRollup
}
