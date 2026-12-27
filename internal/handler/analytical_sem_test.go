package handler

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/storage"
	"lunadb/internal/store"
)

func TestComputeAnalyticalConcurrencyProfiles(t *testing.T) {
	cases := []struct {
		profile string
		effCPUs int
		want    int
	}{
		{"low", 1, 1},
		{"low", 8, 1},
		{"balanced", 1, 1},
		{"balanced", 2, 2},
		{"balanced", 4, 2},
		{"high", 1, 1},
		{"high", 2, 2},
		{"high", 4, 4},
		{"high", 8, 4},
	}
	for _, tc := range cases {
		if got := storage.ComputeAnalyticalConcurrency(tc.profile, tc.effCPUs); got != tc.want {
			t.Fatalf("ComputeAnalyticalConcurrency(%q, %d) = %d, want %d", tc.profile, tc.effCPUs, got, tc.want)
		}
	}
}

func setupProfiledAnalyticalEnv(t *testing.T, profile string, numDocs int) (*store.CollectionManager, *ConnectionHandler, store.DataStore) {
	t.Helper()
	dir := t.TempDir()
	opts := func(d string) store.EngineOptions { p := storage.DefaultPebbleOptions(d); return store.EngineOptions{DataDir: d, CacheSizeBytes: p.CacheSizeBytes, MemTableSizeBytes: p.MemTableSizeBytes, MaxOpenFiles: p.MaxOpenFiles, MinFreeDiskBytes: p.MinFreeDiskBytes, MemoryProfile: "balanced", Role: store.RolePrimary} }(dir)
	opts.MinFreeDiskBytes = 0
	opts.CacheSizeBytes = 16 << 20
	opts.MemTableSizeBytes = 8 << 20
	opts.MaxOpenFiles = 128
	opts.MemoryProfile = profile
	if err := store.InitEngine(opts); err != nil {
		t.Fatalf("InitEngine(%s): %v", profile, err)
	}
	t.Cleanup(func() { _ = store.CloseEngine() })

	cm := store.NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		t.Fatalf("InitializeFromDisk: %v", err)
	}
	tm := store.NewTransactionManager(cm)
	h := &ConnectionHandler{
		CollectionManager:  cm,
		TransactionManager: tm,
		IsAuthenticated:    true,
		AuthenticatedUser:  "root",
		IsRoot:             true,
	}

	col, err := cm.CreateCollection("posts")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	ctx := context.Background()
	if _, err := col.CreateIndexEx(ctx, store.IndexSpec{
		Name:   "idx_vis_score",
		Fields: []store.IndexFieldSpec{{Field: "visibility", Direction: "asc"}, {Field: "score", Direction: "desc"}},
		Include: []string{"category", "likes"},
	}); err != nil {
		t.Fatalf("CreateIndexEx covering: %v", err)
	}
	if _, err := col.CreateIndexEx(ctx, store.IndexSpec{
		Name:     "idx_bm25",
		Type:     store.IndexTypeFullText,
		Fields:   []store.IndexFieldSpec{{Field: "title"}},
		FullText: &store.FullTextIndexOptions{Language: "es"},
	}); err != nil {
		t.Fatalf("CreateIndexEx bm25: %v", err)
	}

	cats := []string{"tech", "sports", "food", "music"}
	batch := make(map[string][]byte, numDocs)
	for i := 0; i < numDocs; i++ {
		id := fmt.Sprintf("p_%05d", i)
		raw, _ := bson.Marshal(bson.M{
			"_id":        id,
			"visibility": "public",
			"category":   cats[i%len(cats)],
			"score":      float64(i),
			"likes":      int32(i%50 + 1),
			"title":      fmt.Sprintf("Noticia tecnología café número %d", i),
		})
		batch[id] = raw
	}
	if _, _, err := col.SetMany(batch); err != nil {
		t.Fatalf("SetMany: %v", err)
	}
	return cm, h, col
}

func TestAnalyticalScanSemBoundsConcurrentGroupBy(t *testing.T) {
	for _, tc := range []struct {
		profile string
		wantCap int
	}{
		{"low", 1},
		{"balanced", 2},
	} {
		t.Run("profile_"+tc.profile, func(t *testing.T) {
			_, h, col := setupProfiledAnalyticalEnv(t, tc.profile, 2000)
			eng := store.GetEngine()
			if eng.AnalyticalScanConcurrency() != tc.wantCap {
				t.Fatalf("engine AnalyticalScanConcurrency() = %d, want %d", eng.AnalyticalScanConcurrency(), tc.wantCap)
			}

			var peakInFlight atomic.Int32
			stopObs := make(chan struct{})
			obsDone := make(chan struct{})
			go func() {
				defer close(obsDone)
				for {
					select {
					case <-stopObs:
						return
					default:
						cur := int32(eng.AnalyticalScanInFlight())
						for {
							prev := peakInFlight.Load()
							if cur <= prev || peakInFlight.CompareAndSwap(prev, cur) {
								break
							}
						}
					}
				}
			}()

			// Launch 8 concurrent GROUP BY queries (4 pure lock-free + 4 filtered indexed GROUP BY).
			var wg sync.WaitGroup
			var errs atomic.Int32
			for i := 0; i < 8; i++ {
				wg.Add(1)
				go func(idx int) {
					defer wg.Done()
					q := &Query{
						GroupBy: []string{"category"},
						Aggregations: map[string]Aggregation{
							"cnt":      {Func: "count", Field: "*"},
							"sum_like": {Func: "sum", Field: "likes"},
						},
					}
					if idx%2 == 1 {
						q.Filter = map[string]any{"field": "visibility", "op": "=", "value": "public"}
					}
					res, _, err := h.processCollectionQueryWithStoreEx("posts", col, q)
					if err != nil {
						errs.Add(1)
						t.Errorf("GROUP BY %d failed: %v", idx, err)
						return
					}
					rows, ok := res.([]bson.M)
					if !ok || len(rows) != 4 {
						errs.Add(1)
						t.Errorf("GROUP BY %d unexpected row count: %v", idx, res)
					}
				}(i)
			}
			wg.Wait()
			close(stopObs)
			<-obsDone

			if errs.Load() != 0 {
				t.Fatalf("had %d GROUP BY errors", errs.Load())
			}
			if peak := int(peakInFlight.Load()); peak > tc.wantCap {
				t.Fatalf("profile %s exceeded AnalyticalScanSem cap: peak=%d > limit=%d", tc.profile, peak, tc.wantCap)
			}
			if rem := eng.AnalyticalScanInFlight(); rem != 0 {
				t.Fatalf("expected AnalyticalScanInFlight=0 after queries finish, got %d", rem)
			}
		})
	}
}

func TestAnalyticalScanSemCancelDoesNotLeakAndOLTPNotBlocked(t *testing.T) {
	_, h, col := setupProfiledAnalyticalEnv(t, "low", 1000)
	eng := store.GetEngine()
	if eng.AnalyticalScanConcurrency() != 1 {
		t.Fatalf("expected low profile analytical concurrency=1, got %d", eng.AnalyticalScanConcurrency())
	}

	// 1. Occupy the sole analytical semaphore slot to simulate an active heavy GROUP BY.
	releaseHeld, err := eng.AcquireAnalyticalScan(context.Background())
	if err != nil {
		t.Fatalf("AcquireAnalyticalScan hold: %v", err)
	}
	if eng.AnalyticalScanInFlight() != 1 {
		t.Fatalf("expected inFlight=1 while slot held, got %d", eng.AnalyticalScanInFlight())
	}

	rowCount := func(v any) int {
		switch s := v.(type) {
		case []bson.Raw:
			return len(s)
		case []bson.M:
			return len(s)
		default:
			return -1
		}
	}

	// 2. While AnalyticalScanSem is 100% saturated, verify OLTP reads, Covering Index-Only, BM25,
	//    and writes complete immediately without ever waiting on AnalyticalScanSem!
	oltpStart := time.Now()
	if _, found := col.Get("p_00010"); !found {
		t.Fatalf("OLTP Get failed while analytical sem saturated")
	}
	lim := 5
	covRes, _, covErr := h.processCollectionQueryWithStoreEx("posts", col, &Query{
		Filter:     map[string]any{"field": "visibility", "op": "=", "value": "public"},
		OrderBy:    []OrderByClause{{Field: "score", Direction: "desc"}},
		Projection: []string{"_id", "visibility", "score", "category", "likes"},
		Limit:      &lim,
	})
	if covErr != nil || rowCount(covRes) != 5 {
		t.Fatalf("OLTP Covering Index-Only query failed while analytical sem saturated: err=%v count=%d", covErr, rowCount(covRes))
	}
	bm25Res, _, bm25Err := h.processCollectionQueryWithStoreEx("posts", col, &Query{
		Search: &TextSearchClause{Query: "tecnología café"},
		Limit:  &lim,
	})
	if bm25Err != nil || rowCount(bm25Res) <= 0 {
		t.Fatalf("OLTP BM25 search failed while analytical sem saturated: err=%v count=%d", bm25Err, rowCount(bm25Res))
	}
	if elapsed := time.Since(oltpStart); elapsed > 200*time.Millisecond {
		t.Fatalf("OLTP operations took too long while analytical sem saturated: %v", elapsed)
	}

	// 3. Launch a waiting GROUP BY whose context cancels after 30ms -> must abort promptly with ErrTimeout
	//    without blocking or leaking tokens.
	cancelCtx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	waitStart := time.Now()
	_, _, gbErr := h.processCollectionQueryWithContextEx(cancelCtx, "posts", col, &Query{
		GroupBy:      []string{"category"},
		Aggregations: map[string]Aggregation{"cnt": {Func: "count", Field: "*"}},
	})
	waitElapsed := time.Since(waitStart)
	if !errors.Is(gbErr, store.ErrTimeout) {
		t.Fatalf("expected store.ErrTimeout for cancelled GROUP BY waiting on sem, got %v", gbErr)
	}
	if waitElapsed > 200*time.Millisecond {
		t.Fatalf("cancelled GROUP BY took too long to unwind: %v", waitElapsed)
	}

	// 4. Release the held slot -> verify 0 leaked tokens and subsequent GROUP BY succeeds cleanly!
	releaseHeld()
	if eng.AnalyticalScanInFlight() != 0 {
		t.Fatalf("expected AnalyticalScanInFlight=0 after release, got %d", eng.AnalyticalScanInFlight())
	}
	okRes, _, okErr := h.processCollectionQueryWithStoreEx("posts", col, &Query{
		GroupBy:      []string{"category"},
		Aggregations: map[string]Aggregation{"cnt": {Func: "count", Field: "*"}},
	})
	if okErr != nil || len(okRes.([]bson.M)) != 4 {
		t.Fatalf("subsequent GROUP BY after release failed: err=%v res=%v", okErr, okRes)
	}
	if eng.AnalyticalScanInFlight() != 0 {
		t.Fatalf("expected AnalyticalScanInFlight=0 after final GROUP BY, got %d", eng.AnalyticalScanInFlight())
	}
}

func TestResizeAnalyticalScanSemViaSetQuota(t *testing.T) {
	_, _, _ = setupProfiledAnalyticalEnv(t, "high", 10)
	eng := store.GetEngine()
	prev := runtime.GOMAXPROCS(0)
	defer runtime.GOMAXPROCS(prev)

	eng.SetQuota(store.RuntimeQuota{GoMaxProcs: 1})
	if got := eng.AnalyticalScanConcurrency(); got != 1 {
		t.Fatalf("expected AnalyticalScanConcurrency=1 for high/1cpu, got %d", got)
	}
	eng.SetQuota(store.RuntimeQuota{GoMaxProcs: 2})
	if got := eng.AnalyticalScanConcurrency(); got != 2 {
		t.Fatalf("expected AnalyticalScanConcurrency=2 for high/2cpu, got %d", got)
	}
	eng.SetQuota(store.RuntimeQuota{GoMaxProcs: 4})
	if got := eng.AnalyticalScanConcurrency(); got != 4 {
		t.Fatalf("expected AnalyticalScanConcurrency=4 for high/4cpu, got %d", got)
	}
}
