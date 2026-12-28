package admin

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"lunadb/internal/obs"
	"lunadb/internal/storage"
	"lunadb/internal/store"
)

func TestHandleReplAndUsageTelemetry(t *testing.T) {
	tmpDir := t.TempDir()
	p := storage.DefaultPebbleOptions(tmpDir)
	if err := store.InitEngine(store.EngineOptions{
		DataDir:           tmpDir,
		CacheSizeBytes:    p.CacheSizeBytes,
		MemTableSizeBytes: p.MemTableSizeBytes,
		MaxOpenFiles:      p.MaxOpenFiles,
		MinFreeDiskBytes:  0,
		MemoryProfile:     "low",
		Role:              store.RolePrimary,
	}); err != nil {
		t.Fatalf("InitEngine: %v", err)
	}
	defer func() { _ = store.CloseEngine() }()

	var mu sync.Mutex
	cur := ReplAdminStatus{
		SyncMode:        "async",
		MinSyncReplicas: 1,
		SyncTimeoutMs:   5000,
		QuorumHealthy:   true,
		Replicas: []ReplicaLagStatus{
			{ReplicaID: "r1", AppliedLSN: 10, LagLSN: 2, LagMs: 12.5, InSync: true},
		},
		MaxLagLSN: 2,
		MaxLagMs:  12.5,
	}

	cs := &ControlServer{
		cfg: ControlConfig{
			GetReplStatus: func() ReplAdminStatus {
				mu.Lock()
				defer mu.Unlock()
				return cur
			},
			SetReplPolicy: func(mode string, minSync int, timeoutMs int64) error {
				mu.Lock()
				defer mu.Unlock()
				cur.SyncMode = mode
				cur.MinSyncReplicas = minSync
				cur.SyncTimeoutMs = timeoutMs
				return nil
			},
		},
	}

	obs.Global.VecCacheHits.Add(3)
	obs.Global.VecCacheMisses.Add(1)

	// POST invalid min_sync_replicas -> 400
	reqBad := httptest.NewRequest(http.MethodPost, "/admin/repl", bytes.NewBufferString(`{"sync_mode":"strict_sync","min_sync_replicas":-1,"sync_timeout_ms":1000}`))
	rrBad := httptest.NewRecorder()
	cs.handleRepl(rrBad, reqBad)
	if rrBad.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on invalid policy, got %d (%s)", rrBad.Code, rrBad.Body.String())
	}

	// POST valid hot-reload -> 200
	reqPost := httptest.NewRequest(http.MethodPost, "/admin/repl", bytes.NewBufferString(`{"sync_mode":"strict_sync","min_sync_replicas":2,"sync_timeout_ms":2500}`))
	rrPost := httptest.NewRecorder()
	cs.handleRepl(rrPost, reqPost)
	if rrPost.Code != http.StatusOK {
		t.Fatalf("expected 200 on valid policy update, got %d (%s)", rrPost.Code, rrPost.Body.String())
	}

	// GET /admin/repl
	rrGet := httptest.NewRecorder()
	cs.handleRepl(rrGet, httptest.NewRequest(http.MethodGet, "/admin/repl", nil))
	if rrGet.Code != http.StatusOK {
		t.Fatalf("GET /admin/repl failed: %d", rrGet.Code)
	}
	var gotRepl ReplAdminStatus
	if err := json.Unmarshal(rrGet.Body.Bytes(), &gotRepl); err != nil {
		t.Fatalf("decode repl status: %v", err)
	}
	if gotRepl.SyncMode != "strict_sync" || gotRepl.MinSyncReplicas != 2 || gotRepl.SyncTimeoutMs != 2500 {
		t.Fatalf("unexpected repl status: %+v", gotRepl)
	}

	// GET /admin/usage includes new latency, cache, and replication fields
	rrUsage := httptest.NewRecorder()
	cs.handleUsage(rrUsage, httptest.NewRequest(http.MethodGet, "/admin/usage", nil))
	if rrUsage.Code != http.StatusOK {
		t.Fatalf("GET /admin/usage failed: %d", rrUsage.Code)
	}
	var usage UsageResponse
	if err := json.Unmarshal(rrUsage.Body.Bytes(), &usage); err != nil {
		t.Fatalf("decode usage: %v", err)
	}
	if usage.SyncMode != "strict_sync" || usage.MinSyncReplicas != 2 || len(usage.Replicas) != 1 || usage.MaxLagLSN != 2 {
		t.Fatalf("unexpected usage repl telemetry: %+v", usage)
	}
	if usage.VecCacheHitRatio <= 0 {
		t.Fatalf("expected positive vec_cache_hit_ratio, got %v", usage.VecCacheHitRatio)
	}
}
