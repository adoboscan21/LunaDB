package store

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func TestPhase1_GetViewZeroCopyAndLazyTTL(t *testing.T) {
	cm, _, _ := setupTestEngine(t)
	col := cm.GetCollection("sessions")

	if _, err := col.CreateIndexEx(context.Background(), IndexSpec{
		Name:       "ttl_expires",
		Fields:     []IndexFieldSpec{{Field: "created_at", Direction: "asc"}},
		TTLSeconds: 60,
	}); err != nil {
		t.Fatalf("CreateIndexEx TTL failed: %v", err)
	}

	expiredTS := primitive.NewDateTimeFromTime(time.Now().UTC().Add(-120 * time.Second))
	liveTS := primitive.NewDateTimeFromTime(time.Now().UTC().Add(10 * time.Second))

	if err := col.Insert("s-exp", mustMarshal(t, bson.M{"_id": "s-exp", "created_at": expiredTS, "user": "old"})); err != nil {
		t.Fatalf("Insert expired: %v", err)
	}
	if err := col.Insert("s-live", mustMarshal(t, bson.M{"_id": "s-live", "created_at": liveTS, "user": "new"})); err != nil {
		t.Fatalf("Insert live: %v", err)
	}

	// Without running SweepTTLOnce, ALL read APIs MUST immediately hide s-exp via lazy TTL!
	if _, ok := col.Get("s-exp"); ok {
		t.Fatal("Get returned TTL-expired document before sweeper ran")
	}
	if found, err := col.GetView(context.Background(), nil, "s-exp", func(_ []byte) error {
		t.Fatal("GetView callback must not fire for TTL-expired document")
		return nil
	}); err != nil || found {
		t.Fatalf("GetView expected (false, nil) for expired doc, got (%v, %v)", found, err)
	}

	eng := GetEngine()
	st, err := eng.Storage()
	if err != nil {
		t.Fatalf("Storage: %v", err)
	}
	snap, err := st.NewSnapshot(context.Background())
	if err != nil {
		t.Fatalf("NewSnapshot: %v", err)
	}
	defer snap.Close()
	if _, found, err := col.GetWithSnapshot(snap, "s-exp"); err != nil || found {
		t.Fatalf("GetWithSnapshot returned TTL-expired document: found=%v err=%v", found, err)
	}

	gm := col.GetMany([]string{"s-exp", "s-live"})
	if _, hasExp := gm["s-exp"]; hasExp {
		t.Fatal("GetMany returned TTL-expired document")
	}
	if _, hasLive := gm["s-live"]; !hasLive {
		t.Fatal("GetMany omitted live document")
	}

	var gotOrdered []string
	if err := col.GetManyOrdered(context.Background(), nil, []string{"s-live", "s-exp", "s-live", "missing"}, func(k string, payload []byte) error {
		gotOrdered = append(gotOrdered, k)
		var doc bson.M
		if err := bson.Unmarshal(payload, &doc); err != nil {
			return err
		}
		if doc["user"] != "new" {
			return fmt.Errorf("unexpected doc payload: %+v", doc)
		}
		return nil
	}); err != nil {
		t.Fatalf("GetManyOrdered failed: %v", err)
	}
	if len(gotOrdered) != 1 || gotOrdered[0] != "s-live" {
		t.Fatalf("expected only [s-live], got %v", gotOrdered)
	}

	// Verify GetView returns exact bytes for live doc.
	var copied []byte
	found, err := col.GetView(context.Background(), nil, "s-live", func(payload []byte) error {
		copied = append(copied[:0], payload...)
		return nil
	})
	if err != nil || !found || len(copied) == 0 {
		t.Fatalf("GetView s-live failed: found=%v len=%d err=%v", found, len(copied), err)
	}
	rawGet, ok := col.Get("s-live")
	if !ok || !bytes.Equal(rawGet, copied) {
		t.Fatalf("GetView bytes diverged from Get")
	}
}

func TestPhase1_GetManyOrderedSnapshotConsistency(t *testing.T) {
	cm, _, _ := setupTestEngine(t)
	col := cm.GetCollection("items")

	keys := make([]string, 200)
	for i := 0; i < 200; i++ {
		k := fmt.Sprintf("k-%03d", i)
		keys[i] = k
		if err := col.Insert(k, mustMarshal(t, bson.M{"_id": k, "v": int64(i)})); err != nil {
			t.Fatalf("Insert %s: %v", k, err)
		}
	}

	var wg sync.WaitGroup
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Concurrent writer flipping documents
	wg.Add(1)
	go func() {
		defer wg.Done()
		for round := 0; round < 20; round++ {
			for i := 0; i < 50; i++ {
				k := fmt.Sprintf("k-%03d", i)
				_ = col.Set(k, mustMarshal(t, bson.M{"_id": k, "v": int64(1000 + round)}))
			}
		}
	}()

	// Concurrent readers calling GetManyOrdered in reversed order
	revKeys := make([]string, len(keys))
	for i := range keys {
		revKeys[i] = keys[len(keys)-1-i]
	}
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for iter := 0; iter < 10; iter++ {
				prev := ""
				err := col.GetManyOrdered(ctx, nil, revKeys, func(k string, payload []byte) error {
					if prev != "" && k <= prev {
						return fmt.Errorf("keys not strictly sorted ascending: %q after %q", k, prev)
					}
					prev = k
					if len(payload) < 5 {
						return fmt.Errorf("truncated payload for %s", k)
					}
					return nil
				})
				if err != nil {
					t.Errorf("GetManyOrdered failed: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func BenchmarkGetViewZeroAlloc(b *testing.B) {
	dir := b.TempDir()
	opts := testEngineOptions(dir)
	opts.MinFreeDiskBytes = 0
	if err := InitEngine(opts); err != nil {
		b.Fatalf("InitEngine: %v", err)
	}
	defer func() { _ = CloseEngine() }()

	cm := NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		b.Fatalf("InitializeFromDisk: %v", err)
	}
	col := cm.GetCollection("bench_get")
	doc, err := bson.Marshal(bson.M{"_id": "hot-1", "name": "Luna", "score": int64(999), "active": true})
	if err != nil {
		b.Fatalf("bson.Marshal: %v", err)
	}
	if err := col.Insert("hot-1", doc); err != nil {
		b.Fatalf("Insert: %v", err)
	}

	ctx := context.Background()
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
