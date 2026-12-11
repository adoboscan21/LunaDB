package handler

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"golang.org/x/crypto/bcrypt"

	"lunadb/internal/protocol"
	"lunadb/internal/store"
)

func TestExternalMergeSortSpillToDiskAndMemoryBudget(t *testing.T) {
	env := setupHandlerTestEnv(t)
	col := env.cm.GetCollection("bigsort")

	// Insert 1,200 documents with ~200B padding (~240 KB total) on an unindexed sort field.
	pad := strings.Repeat("x", 180)
	batch := make(map[string][]byte, 1200)
	for i := 0; i < 1200; i++ {
		k := fmt.Sprintf("doc-%04d", i)
		// Reverse rank so sorting ASC produces doc-1199, doc-1198, ...
		rank := int64(1200 - i)
		b, _ := bson.Marshal(bson.M{
			"_id":  k,
			"rank": rank,
			"pad":  pad,
		})
		batch[k] = b
	}
	if ins, _, err := col.SetMany(batch); err != nil || ins != 1200 {
		t.Fatalf("SetMany failed: ins=%d err=%v", ins, err)
	}

	// Tighten query memory budget to 64 KiB so unindexed sort MUST exceed RAM.
	origMem, origDur, origSlow := GetQueryRuntimeConfig()
	ConfigureQueryRuntime(64*1024, 15*time.Second, origSlow)
	defer ConfigureQueryRuntime(origMem, origDur, origSlow)

	conn, cleanup := env.startSession(t, false)
	defer cleanup()
	_, _ = authClient(t, conn, "admin", "adminpass")

	// 1. allow_disk_use=false MUST reject cleanly with StatusError (ErrResourceExhausted)
	st, msg, _ := execWireQuery(t, conn, "bigsort", bson.M{
		"order_by":       bson.A{bson.M{"field": "rank", "direction": "asc"}},
		"offset":         10,
		"limit":          5,
		"allow_disk_use": false,
	})
	if st != protocol.StatusError || !strings.Contains(msg, "allow_disk_use") {
		t.Fatalf("expected budget rejection without allow_disk_use, got status=%v msg=%q", st, msg)
	}

	// 2. allow_disk_use=true MUST spill runs to disk, merge accurately, and clean up temp files!
	st, msg, res := execWireQuery(t, conn, "bigsort", bson.M{
		"order_by":       bson.A{bson.M{"field": "rank", "direction": "asc"}},
		"offset":         10,
		"limit":          5,
		"allow_disk_use": true,
	})
	if st != protocol.StatusOk {
		t.Fatalf("external sort failed: %v %s", st, msg)
	}
	arr, ok := res["results"].(bson.A)
	if !ok || len(arr) != 5 {
		t.Fatalf("expected 5 rows from external sort, got %T len=%d", res["results"], len(arr))
	}
	for i := 0; i < 5; i++ {
		doc := arr[i].(bson.M)
		expectedRank := int64(11 + i)
		if doc["rank"] != expectedRank {
			t.Fatalf("row %d rank mismatch: expected %d, got %v", i, expectedRank, doc["rank"])
		}
	}

	// Verify zero leftover spill files in data/tmp
	tmpDir := filepath.Join(store.GetEngine().DataDir(), "tmp")
	entries, _ := os.ReadDir(tmpDir)
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "lunadb_extsort_") {
			t.Fatalf("leftover external sort spill file not cleaned up: %s", e.Name())
		}
	}
}

func TestCompositeCoveringIndexAndKeysetCursorPagination(t *testing.T) {
	env := setupHandlerTestEnv(t)
	col := env.cm.GetCollection("leaderboard")

	// Create composite index (tenant ASC, score DESC) covering ["player"]
	_, err := col.CreateIndexEx(context.Background(), store.IndexSpec{
		Name:    "idx_tenant_score_desc",
		Fields:  []store.IndexFieldSpec{{Field: "tenant", Direction: "asc"}, {Field: "score", Direction: "desc"}},
		Include: []string{"player"},
	})
	if err != nil {
		t.Fatalf("CreateIndexEx failed: %v", err)
	}

	// Seed 45 players in tenant "acme" with exact int64 > 2^53 scores + 10 in tenant "other"
	const baseScore int64 = 9007199254740992
	batch := make(map[string][]byte, 55)
	for i := 1; i <= 45; i++ {
		k := fmt.Sprintf("p-%03d", i)
		b, _ := bson.Marshal(bson.M{
			"_id":    k,
			"tenant": "acme",
			"score":  baseScore + int64(i),
			"player": fmt.Sprintf("Player_%03d", i),
			"secret": "not_covered",
		})
		batch[k] = b
	}
	for i := 1; i <= 10; i++ {
		k := fmt.Sprintf("o-%03d", i)
		b, _ := bson.Marshal(bson.M{
			"_id":    k,
			"tenant": "other",
			"score":  baseScore + int64(i),
			"player": "Other",
		})
		batch[k] = b
	}
	if _, _, err := col.SetMany(batch); err != nil {
		t.Fatalf("SetMany failed: %v", err)
	}
	if _, err := col.Analyze(context.Background()); err != nil {
		t.Fatalf("Analyze failed: %v", err)
	}

	conn, cleanup := env.startSession(t, false)
	defer cleanup()
	_, _ = authClient(t, conn, "admin", "adminpass")

	// 1. EXPLAIN must detect Covering Index-Only Scan + stats_available=true
	st, msg, expRes := execWireQuery(t, conn, "leaderboard", bson.M{
		"filter":     bson.M{"field": "tenant", "op": "=", "value": "acme"},
		"order_by":   bson.A{bson.M{"field": "score", "direction": "desc"}},
		"projection": bson.A{"_id", "score", "player"},
		"limit":      10,
		"explain":    true,
	})
	if st != protocol.StatusOk {
		t.Fatalf("EXPLAIN failed: %v %s", st, msg)
	}
	expPlan := expRes["results"].(bson.A)[0].(bson.M)
	if expPlan["covering_index"] != true || expPlan["index_only_scan"] != true || expPlan["stats_available"] != true {
		t.Fatalf("expected covering index-only scan with stats, got plan: %+v", expPlan)
	}

	// 2. Paginate ALL 45 rows using keyset after_cursor (page size 10 -> 5 pages: 10+10+10+10+5)
	var collectedScores []int64
	var collectedPlayers []string
	cursor := ""
	pages := 0
	for {
		q := bson.M{
			"filter":     bson.M{"field": "tenant", "op": "=", "value": "acme"},
			"order_by":   bson.A{bson.M{"field": "score", "direction": "desc"}},
			"projection": bson.A{"_id", "score", "player"},
			"limit":      10,
		}
		if cursor != "" {
			q["after_cursor"] = cursor
		}
		st, msg, res := execWireQuery(t, conn, "leaderboard", q)
		if st != protocol.StatusOk {
			t.Fatalf("cursor page %d failed: %v %s", pages, st, msg)
		}
		pages++
		arr := res["results"].(bson.A)
		for _, el := range arr {
			doc := el.(bson.M)
			if _, leaked := doc["secret"]; leaked {
				t.Fatalf("covering projection leaked non-projected field: %+v", doc)
			}
			collectedScores = append(collectedScores, doc["score"].(int64))
			collectedPlayers = append(collectedPlayers, doc["player"].(string))
		}
		nc, _ := res["next_cursor"].(string)
		if nc == "" {
			break
		}
		cursor = nc
		if pages > 10 {
			t.Fatalf("cursor pagination did not terminate after 10 pages")
		}
	}

	if pages != 5 || len(collectedScores) != 45 {
		t.Fatalf("expected 5 pages & 45 rows, got pages=%d rows=%d", pages, len(collectedScores))
	}
	for i := 0; i < 45; i++ {
		wantScore := baseScore + int64(45-i)
		wantPlayer := fmt.Sprintf("Player_%03d", 45-i)
		if collectedScores[i] != wantScore || collectedPlayers[i] != wantPlayer {
			t.Fatalf("row %d mismatch: got (%d,%s), want (%d,%s)", i, collectedScores[i], collectedPlayers[i], wantScore, wantPlayer)
		}
	}

	// 3. Invalid cursor must return StatusBadRequest
	stBad, _, _ := execWireQuery(t, conn, "leaderboard", bson.M{
		"after_cursor": "!!!not-valid-base64!!!",
	})
	if stBad != protocol.StatusBadRequest {
		t.Fatalf("expected StatusBadRequest for invalid cursor, got %v", stBad)
	}
}

func TestLockFreeParallelGroupByAndPartialIndexSafety(t *testing.T) {
	env := setupHandlerTestEnv(t)
	col := env.cm.GetCollection("metrics")

	// Partial index only on active=true
	if _, err := col.CreateIndexEx(context.Background(), store.IndexSpec{
		Name:          "idx_partial_region",
		Fields:        []store.IndexFieldSpec{{Field: "region", Direction: "asc"}},
		PartialFilter: map[string]any{"field": "active", "op": "=", "value": true},
	}); err != nil {
		t.Fatalf("CreateIndexEx partial failed: %v", err)
	}

	regions := []string{"us-east", "us-west", "eu-west", "ap-south"}
	batch := make(map[string][]byte, 2000)
	expectedSum := make(map[string]float64)
	for i := 0; i < 2000; i++ {
		reg := regions[i%len(regions)]
		val := float64((i % 100) + 1)
		active := i%2 == 0
		k := fmt.Sprintf("m-%04d", i)
		b, _ := bson.Marshal(bson.M{
			"_id":    k,
			"region": reg,
			"active": active,
			"val":    val,
		})
		batch[k] = b
		expectedSum[reg] += val
	}
	if _, _, err := col.SetMany(batch); err != nil {
		t.Fatalf("SetMany failed: %v", err)
	}

	conn, cleanup := env.startSession(t, false)
	defer cleanup()
	_, _ = authClient(t, conn, "admin", "adminpass")

	// 1. Lock-Free Parallel GROUP BY across 2,000 docs
	st, msg, res := execWireQuery(t, conn, "metrics", bson.M{
		"group_by": bson.A{"region"},
		"aggregations": bson.M{
			"cnt":   bson.M{"func": "count", "field": "*"},
			"total": bson.M{"func": "sum", "field": "val"},
			"avg":   bson.M{"func": "avg", "field": "val"},
			"min":   bson.M{"func": "min", "field": "val"},
			"max":   bson.M{"func": "max", "field": "val"},
		},
		"order_by": bson.A{bson.M{"field": "region", "direction": "asc"}},
	})
	if st != protocol.StatusOk {
		t.Fatalf("Lock-free GROUP BY failed: %v %s", st, msg)
	}
	rows := res["results"].(bson.A)
	if len(rows) != 4 {
		t.Fatalf("expected 4 region groups, got %d", len(rows))
	}
	for _, r := range rows {
		m := r.(bson.M)
		reg := m["region"].(string)
		if m["cnt"] != int32(500) && m["cnt"] != int64(500) {
			t.Fatalf("region %s expected count 500, got %v", reg, m["cnt"])
		}
		if m["total"] != expectedSum[reg] {
			t.Fatalf("region %s expected sum %v, got %v", reg, expectedSum[reg], m["total"])
		}
	}

	// 2. Partial index safety: querying region="us-east" WITHOUT active=true MUST return all 500 docs (not just the 250 active ones!)
	stCount, msgCount, countRes := execWireQuery(t, conn, "metrics", bson.M{
		"filter": bson.M{"field": "region", "op": "=", "value": "us-east"},
		"count":  true,
	})
	if stCount != protocol.StatusOk {
		t.Fatalf("partial safety count query failed: %v %s", stCount, msgCount)
	}
	gotCount := countRes["results"].(bson.M)["count"]
	if gotCount != int32(500) && gotCount != int64(500) {
		t.Fatalf("partial index leaked/missed rows! expected 500, got %v", gotCount)
	}
}

func TestZeroAllocGroupByPrefixedKeysMultiTypeAndPrecomputedDummyBcrypt(t *testing.T) {
	// 1. Verify precomputed static dummyBcryptHash runs full cost-10 verification without format errors.
	cost, err := bcrypt.Cost(dummyBcryptHash)
	if err != nil {
		t.Fatalf("dummyBcryptHash invalid: %v", err)
	}
	if cost != bcrypt.DefaultCost {
		t.Fatalf("expected dummyBcryptHash cost %d, got %d", bcrypt.DefaultCost, cost)
	}
	if cmpErr := bcrypt.CompareHashAndPassword(dummyBcryptHash, []byte("non-matching-probe")); !errors.Is(cmpErr, bcrypt.ErrMismatchedHashAndPassword) {
		t.Fatalf("expected ErrMismatchedHashAndPassword from dummyBcryptHash, got %v", cmpErr)
	}
	if err := ValidateBcryptHash(string(dummyBcryptHash)); err != nil {
		t.Fatalf("ValidateBcryptHash rejected valid cost-10 hash: %v", err)
	}
	if err := ValidateBcryptHash("not-a-hash"); err == nil {
		t.Fatalf("ValidateBcryptHash accepted invalid string")
	}

	// 2. Verify GROUP BY over common-prefix keys ("doc_00001..doc_02500") with multi-column mixed BSON types.
	env := setupHandlerTestEnv(t)
	col := env.cm.GetCollection("events_prefixed")
	const nDocs = 2500
	batch := make(map[string][]byte, nDocs)
	baseTime := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	bigShardA := int64(9007199254740993) // 2^53 + 1
	bigShardB := int64(9007199254740995) // 2^53 + 3

	for i := 1; i <= nDocs; i++ {
		k := fmt.Sprintf("doc_%05d", i)
		cat := fmt.Sprintf("cat_%d", i%5)
		shardID := bigShardA
		if i%2 == 0 {
			shardID = bigShardB
		}
		var flag any = (i%3 == 0)
		if i%10 == 0 {
			flag = nil
		}
		b, _ := bson.Marshal(bson.M{
			"_id":      k,
			"category": cat,
			"shard_id": shardID,
			"day":      baseTime,
			"flag":     flag,
			"amount":   int64(10),
		})
		batch[k] = b
	}
	if _, _, err := col.SetMany(batch); err != nil {
		t.Fatalf("SetMany failed: %v", err)
	}

	conn, cleanup := env.startSession(t, false)
	defer cleanup()
	_, _ = authClient(t, conn, "admin", "adminpass")

	st, msg, res := execWireQuery(t, conn, "events_prefixed", bson.M{
		"group_by": bson.A{"category", "shard_id", "day", "flag"},
		"aggregations": bson.M{
			"cnt": bson.M{"func": "count", "field": "*"},
			"sum": bson.M{"func": "sum", "field": "amount"},
		},
	})
	if st != protocol.StatusOk {
		t.Fatalf("GROUP BY failed: %v %s", st, msg)
	}
	rows := res["results"].(bson.A)
	totalCnt := int64(0)
	totalSum := float64(0)
	for _, r := range rows {
		m := r.(bson.M)
		switch v := m["cnt"].(type) {
		case int32:
			totalCnt += int64(v)
		case int64:
			totalCnt += v
		}
		if s, ok := m["sum"].(float64); ok {
			totalSum += s
		}
		sid, ok := m["shard_id"].(int64)
		if !ok || (sid != bigShardA && sid != bigShardB) {
			t.Fatalf("precision lost on int64 > 2^53 group key: %v (%T)", m["shard_id"], m["shard_id"])
		}
	}
	if totalCnt != nDocs || totalSum != float64(nDocs*10) {
		t.Fatalf("expected totalCnt=%d totalSum=%v, got cnt=%d sum=%v", nDocs, float64(nDocs*10), totalCnt, totalSum)
	}
}
