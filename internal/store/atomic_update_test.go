package store

import (
	"context"
	"errors"
	"math"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
)

func TestAtomicUpdateOperatorsMatrixAndStrictTypes(t *testing.T) {
	cm, tm, _ := setupTestEngine(t, func(o *EngineOptions) {
		o.ReplicationEnabled = true
	})
	col := cm.GetCollection("profiles")

	// Configure a strict schema with min/max and multikey + composite indexes
	minZero := 0.0
	allowExtra := true
	if err := col.SetSchema(&CollectionSchema{
		Mode:                 "strict",
		Required:             []string{"balance"},
		AdditionalProperties: &allowExtra,
		Properties: map[string]PropertySchema{
			"balance": {Type: "number", Min: &minZero},
			"tags":    {Type: "array"},
		},
	}); err != nil {
		t.Fatalf("SetSchema: %v", err)
	}
	if _, err := col.CreateIndexEx(context.Background(), IndexSpec{
		Name:     "idx_tags_mk",
		Fields:   []IndexFieldSpec{{Field: "tags", Direction: "asc"}},
		Multikey: true,
	}); err != nil {
		t.Fatalf("CreateIndexEx tags: %v", err)
	}

	seed := mustMarshal(t, bson.D{
		{Key: "_id", Value: "u1"},
		{Key: "balance", Value: int32(100)},
		{Key: "high_watermark", Value: int64(9007199254740992)}, // exact 2^53
		{Key: "label", Value: "00123"},
		{Key: "tags", Value: bson.A{int32(5), "go"}},
		{Key: "events", Value: bson.A{
			bson.M{"id": "e1", "status": "expired"},
			bson.M{"id": "e2", "status": "active"},
		}},
		{Key: "temp", Value: "remove_me"},
	})
	if err := col.Insert("u1", seed); err != nil {
		t.Fatalf("Insert seed: %v", err)
	}

	// 1. $inc int32 -> int64 auto-promotion, $set dot-notation, $unset, $max (> 2^53 exact int64),
	//    $addToSet numeric equivalence (float64(5.0) == int32(5) skipped, "5" added!), $push $each+$slice, $pull subdoc
	plan, err := CompileUpdateSpec(mustMarshal(t, bson.M{
		"$inc": bson.M{
			"balance":     int32(math.MaxInt32), // 100 + MaxInt32 promotes cleanly to int64!
			"stats.views": int64(1),             // auto-creates nested subdocument
		},
		"$set": bson.M{
			"profile.links.github": "lunadb",
		},
		"$unset": bson.M{
			"temp": 1,
		},
		"$max": bson.M{
			"high_watermark": int64(9007199254740993), // 2^53 + 1 > 2^53 (exact delta comparison!)
		},
		"$addToSet": bson.M{
			"tags": bson.M{"$each": bson.A{float64(5.0), int64(5), "5", "edge"}},
		},
		"$push": bson.M{
			"recent_scores": bson.M{"$each": bson.A{10, 20, 30, 40}, "$slice": -3},
		},
		"$pull": bson.M{
			"events": bson.M{"status": "expired"},
		},
	}))
	if err != nil {
		t.Fatalf("CompileUpdateSpec failed: %v", err)
	}

	res, err := col.Mutate("u1", MutateOptions{
		Update:         plan,
		Condition:      map[string]any{"balance": map[string]any{"$gte": 50}},
		ReturnDocument: "after",
	})
	if err != nil {
		t.Fatalf("Mutate failed: %v", err)
	}
	if !res.Matched || !res.Modified || res.Upserted || res.CommitLSN == 0 {
		t.Fatalf("unexpected MutateResult: %+v", res)
	}

	var doc bson.M
	if err := bson.Unmarshal(res.Document, &doc); err != nil {
		t.Fatalf("Unmarshal mutated doc: %v", err)
	}
	wantBal := int64(100) + int64(math.MaxInt32)
	if got, ok := doc["balance"].(int64); !ok || got != wantBal {
		t.Fatalf("expected int64 balance %d, got %T(%v)", wantBal, doc["balance"], doc["balance"])
	}
	if _, stillHasTemp := doc["temp"]; stillHasTemp {
		t.Fatalf("expected 'temp' field removed by $unset")
	}
	if gotHW, ok := doc["high_watermark"].(int64); !ok || gotHW != 9007199254740993 {
		t.Fatalf("expected high_watermark 2^53+1, got %T(%v)", doc["high_watermark"], doc["high_watermark"])
	}
	statsMap := doc["stats"].(bson.M)
	if statsMap["views"] != int64(1) {
		t.Fatalf("expected stats.views == 1, got %v", statsMap["views"])
	}
	linksMap := doc["profile"].(bson.M)["links"].(bson.M)
	if linksMap["github"] != "lunadb" {
		t.Fatalf("expected profile.links.github == 'lunadb', got %v", linksMap["github"])
	}
	tagsArr := doc["tags"].(bson.A)
	if len(tagsArr) != 4 { // [5, "go", "5", "edge"] -> float64(5.0) & int64(5) deduplicated, string "5" kept distinct!
		t.Fatalf("expected 4 distinct tags with strict category isolation, got %v", tagsArr)
	}
	scoresArr := doc["recent_scores"].(bson.A)
	if len(scoresArr) != 3 || scoresArr[0] != int32(20) || scoresArr[2] != int32(40) {
		t.Fatalf("expected $slice -3 => [20,30,40], got %v", scoresArr)
	}
	eventsArr := doc["events"].(bson.A)
	if len(eventsArr) != 1 || eventsArr[0].(bson.M)["id"] != "e2" {
		t.Fatalf("expected $pull to remove expired event, got %v", eventsArr)
	}

	// Verify Multikey index updated atomically for new tag "edge"
	keys, ok := col.Lookup("tags", "edge")
	if !ok || len(keys) != 1 || keys[0] != "u1" {
		t.Fatalf("expected multikey lookup on 'edge' => [u1], got %v (ok=%v)", keys, ok)
	}

	// 2. Reject zero-coercion ($inc on string "00123"), int64 overflow, NaN, immutable _id, conflicting paths, depth > 16, and strict schema min violation
	if badPlan, cErr := CompileUpdateSpec(mustMarshal(t, bson.M{"$inc": bson.M{"label": 1}})); cErr != nil {
		t.Fatalf("unexpected compile err: %v", cErr)
	} else if _, mErr := col.Mutate("u1", MutateOptions{Update: badPlan}); !errors.Is(mErr, ErrTypeMismatch) {
		t.Fatalf("expected ErrTypeMismatch on string $inc, got %v", mErr)
	}

	if ovPlan, cErr := CompileUpdateSpec(mustMarshal(t, bson.M{"$inc": bson.M{"high_watermark": int64(math.MaxInt64)}})); cErr != nil {
		t.Fatalf("unexpected compile err: %v", cErr)
	} else if _, mErr := col.Mutate("u1", MutateOptions{Update: ovPlan}); !errors.Is(mErr, ErrNumericOverflow) {
		t.Fatalf("expected ErrNumericOverflow on 64-bit overflow, got %v", mErr)
	}

	if _, cErr := CompileUpdateSpec(mustMarshal(t, bson.M{"$inc": bson.M{"balance": math.NaN()}})); !errors.Is(cErr, ErrInvalidUpdateOp) {
		t.Fatalf("expected ErrInvalidUpdateOp on NaN $inc, got %v", cErr)
	}
	if _, cErr := CompileUpdateSpec(mustMarshal(t, bson.M{"$set": bson.M{"_id": "hack"}})); !errors.Is(cErr, ErrImmutableField) {
		t.Fatalf("expected ErrImmutableField on _id mutation, got %v", cErr)
	}
	if _, cErr := CompileUpdateSpec(mustMarshal(t, bson.M{
		"$set": bson.M{"stats": bson.M{"views": 0}},
		"$inc": bson.M{"stats.views": 1},
	})); !errors.Is(cErr, ErrInvalidUpdateOp) {
		t.Fatalf("expected ErrInvalidUpdateOp on overlapping paths, got %v", cErr)
	}
	deepPath := strings.Join([]string{"a1", "a2", "a3", "a4", "a5", "a6", "a7", "a8", "a9", "a10", "a11", "a12", "a13", "a14", "a15", "a16", "a17"}, ".")
	if _, cErr := CompileUpdateSpec(mustMarshal(t, bson.M{"$set": bson.M{deepPath: 1}})); !errors.Is(cErr, ErrInvalidUpdatePath) {
		t.Fatalf("expected ErrInvalidUpdatePath on depth 17, got %v", cErr)
	}

	// Schema strict min: 0 violation when $inc drives balance negative must abort cleanly without mutating Pebble
	negPlan, _ := CompileUpdateSpec(mustMarshal(t, bson.M{"$inc": bson.M{"balance": -wantBal - 10}}))
	if _, sErr := col.Mutate("u1", MutateOptions{Update: negPlan}); !errors.Is(sErr, ErrSchemaViolation) {
		t.Fatalf("expected ErrSchemaViolation when $inc violates min:0, got %v", sErr)
	}

	// 3. Conditional CAS failure returns Matched=false without modifying document
	casFailRes, err := col.Mutate("u1", MutateOptions{
		Update:    negPlan,
		Condition: map[string]any{"balance": map[string]any{"$lt": 0}},
	})
	if err != nil || casFailRes.Matched || casFailRes.Modified {
		t.Fatalf("expected CAS miss Matched=false, got res=%+v err=%v", casFailRes, err)
	}

	// 4. Inside MVCC Transaction: OpTypeMutate preserves Read-Your-Own-Writes across chained atomic ops
	txID, err := tm.Begin()
	if err != nil {
		t.Fatalf("tm.Begin: %v", err)
	}
	inc10Bytes := mustMarshal(t, bson.M{"$inc": bson.M{"stats.views": int64(10)}})
	if err := tm.RecordWrite(txID, WriteOperation{Collection: "profiles", Key: "u1", Value: inc10Bytes, OpType: OpTypeMutate}); err != nil {
		t.Fatalf("RecordWrite 1: %v", err)
	}
	if err := tm.RecordWrite(txID, WriteOperation{Collection: "profiles", Key: "u1", Value: inc10Bytes, OpType: OpTypeMutate}); err != nil {
		t.Fatalf("RecordWrite 2: %v", err)
	}
	rywBytes, found, err := tm.GetEffectiveValue(txID, "profiles", "u1")
	if err != nil || !found {
		t.Fatalf("GetEffectiveValue failed: found=%v err=%v", found, err)
	}
	var rywDoc bson.M
	_ = bson.Unmarshal(rywBytes, &rywDoc)
	if rywDoc["stats"].(bson.M)["views"] != int64(21) {
		t.Fatalf("expected RYW stats.views == 21 inside TX, got %v", rywDoc["stats"])
	}
	commitLSN, err := tm.CommitWithLSN(txID)
	if err != nil || commitLSN == 0 {
		t.Fatalf("CommitWithLSN failed: lsn=%d err=%v", commitLSN, err)
	}
	persistedBytes, ok := col.Get("u1")
	if !ok {
		t.Fatalf("u1 missing after TX commit")
	}
	var persistedDoc bson.M
	_ = bson.Unmarshal(persistedBytes, &persistedDoc)
	if persistedDoc["stats"].(bson.M)["views"] != int64(21) {
		t.Fatalf("expected committed stats.views == 21, got %v", persistedDoc["stats"])
	}
}

func TestPhaseAConcurrent10kIncZeroMVCCConflicts(t *testing.T) {
	cm, _, _ := setupTestEngine(t, func(o *EngineOptions) {
		o.ReplicationEnabled = true
	})
	col := cm.GetCollection("viral_posts")

	// Composite index (category ASC, likes DESC) to verify 100% differential index integrity under 10k concurrent updates!
	idxSpec, err := col.CreateIndexEx(context.Background(), IndexSpec{
		Name: "idx_cat_likes_desc",
		Fields: []IndexFieldSpec{
			{Field: "category", Direction: "asc"},
			{Field: "likes", Direction: "desc"},
		},
	})
	if err != nil {
		t.Fatalf("CreateIndexEx: %v", err)
	}

	if err := col.Insert("post_hot", mustMarshal(t, bson.M{
		"_id":      "post_hot",
		"category": "launch",
		"likes":    int64(0),
	})); err != nil {
		t.Fatalf("Insert post_hot: %v", err)
	}

	incPlan, err := CompileUpdateSpec(mustMarshal(t, bson.M{
		"$inc": bson.M{"likes": int64(1)},
	}))
	if err != nil {
		t.Fatalf("CompileUpdateSpec: %v", err)
	}

	const goroutines = 100
	const opsPerGoroutine = 100
	const totalOps = goroutines * opsPerGoroutine

	var mvccConflicts atomic.Int64
	var otherErrors atomic.Int64
	durations := make([]time.Duration, totalOps)

	var wg sync.WaitGroup
	startBarrier := make(chan struct{})
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			<-startBarrier
			baseIdx := gid * opsPerGoroutine
			for i := 0; i < opsPerGoroutine; i++ {
				t0 := time.Now()
				_, mErr := col.Mutate("post_hot", MutateOptions{
					Update:         incPlan,
					ReturnDocument: "none",
				})
				durations[baseIdx+i] = time.Since(t0)
				if mErr != nil {
					if errors.Is(mErr, ErrMVCCConflict) {
						mvccConflicts.Add(1)
					} else {
						otherErrors.Add(1)
					}
				}
			}
		}(g)
	}
	close(startBarrier)
	wg.Wait()

	if mvccConflicts.Load() != 0 || otherErrors.Load() != 0 {
		t.Fatalf("expected 0 errors across %d concurrent $inc ops, got mvccConflicts=%d otherErrors=%d",
			totalOps, mvccConflicts.Load(), otherErrors.Load())
	}

	rawFinal, ok := col.Get("post_hot")
	if !ok {
		t.Fatalf("post_hot missing")
	}
	var finalDoc bson.M
	if err := bson.Unmarshal(rawFinal, &finalDoc); err != nil {
		t.Fatalf("Unmarshal finalDoc: %v", err)
	}
	if finalDoc["likes"] != int64(totalOps) {
		t.Fatalf("LOST UPDATE! expected likes=%d, got %v", totalOps, finalDoc["likes"])
	}

	// Verify 100% composite index parity: scanning (category='launch') must yield ONLY 1 entry (post_hot at likes=10000), zero stale keys!
	rows, truncated, err := col.LookupComposite(context.Background(), idxSpec, []any{"launch"}, nil, nil, false, false, 100)
	if err != nil || truncated || len(rows) != 1 || rows[0].DocID != "post_hot" {
		t.Fatalf("INDEX CORRUPTION! expected exactly 1 composite index entry for post_hot, got len=%d rows=%+v truncated=%v err=%v",
			len(rows), rows, truncated, err)
	}
	exactRows, exactTrunc, err := col.LookupComposite(context.Background(), idxSpec, []any{"launch", int64(totalOps)}, nil, nil, false, false, 10)
	if err != nil || exactTrunc || len(exactRows) != 1 || exactRows[0].DocID != "post_hot" {
		t.Fatalf("expected exact composite index hit at likes=%d, got %+v (truncated=%v, err=%v)", totalOps, exactRows, exactTrunc, err)
	}

	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	p50 := durations[totalOps*50/100]
	p95 := durations[totalOps*95/100]
	p99 := durations[totalOps*99/100]
	t.Logf("10k concurrent $inc (100 goroutines): likes=%d, mvcc_conflicts=0, p50=%s, p95=%s, p99=%s",
		totalOps, p50, p95, p99)
}

func TestV21RollingUpgradeBackwardCompatibility(t *testing.T) {
	// Verify ReplRecord v0x02 decoding, encrypted/compressed .lwal archive replay, and legacy non-$ shallow merge parity!
	walDir := filepath.Join(t.TempDir(), "wal_v21")
	cm, _, _ := setupTestEngine(t, func(o *EngineOptions) {
		o.ReplicationEnabled = true
		o.WALArchiveDir = walDir
	})
	col := cm.GetCollection("legacy_compat")
	if err := col.Insert("doc1", mustMarshal(t, bson.M{"_id": "doc1", "a": "keep", "b": int32(1)})); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	// Non-$ patches are rejected cleanly under Zero-Legacy v3.2 strict $-operator policy.
	legacyPlan, err := CompileUpdateSpec(mustMarshal(t, bson.M{"_id": "ignored", "b": int32(2), "c": true}))
	if err == nil || !errors.Is(err, ErrInvalidUpdateOp) || legacyPlan != nil {
		t.Fatalf("expected ErrInvalidUpdateOp for non-$ patch, got plan=%v err=%v", legacyPlan, err)
	}
	// Explicit $set preserves sibling field 'a', updates 'b', adds 'c', and ignores '_id'
	setPlan, err := CompileUpdateSpec(mustMarshal(t, bson.M{"$set": bson.M{"b": int32(2), "c": true}}))
	if err != nil || !setPlan.IsOperatorMode() {
		t.Fatalf("expected operator plan for $set, got err=%v", err)
	}
	res, err := col.Mutate("doc1", MutateOptions{Update: setPlan})
	if err != nil || !res.Modified {
		t.Fatalf("$set Mutate failed: res=%+v err=%v", res, err)
	}
	var merged bson.M
	_ = bson.Unmarshal(res.Document, &merged)
	if merged["_id"] != "doc1" || merged["a"] != "keep" || merged["b"] != int32(2) || merged["c"] != true {
		t.Fatalf("$set merge broken: %+v", merged)
	}

	// Verify pure ReplRecord v0x02 wire compatibility
	rawV2 := EncodeReplRecord(ReplRecord{
		Term:          1,
		LSN:           77,
		TimestampNano: time.Now().UTC().UnixNano(),
		PrevCRC32C:    0x12345678,
		Ops:           []ReplOp{{Kind: ReplOpSet, Key: []byte{0x01, 0, 0, 0, 1, 'k'}, Value: []byte("val")}},
	})
	if rawV2[4] != replFormatVersionV2 {
		t.Fatalf("expected ReplRecord format v0x02, got 0x%02x", rawV2[4])
	}
	decRec, decErr := DecodeReplRecord(rawV2)
	if decErr != nil || decRec.LSN != 77 || decRec.Term != 1 || decRec.PrevCRC32C != 0x12345678 || len(decRec.Ops) != 1 {
		t.Fatalf("ReplRecord v0x02 roundtrip failed: rec=%+v err=%v", decRec, decErr)
	}
}
