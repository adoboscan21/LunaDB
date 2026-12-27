//go:build unix

package admin

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/storage"
	"lunadb/internal/store"
)

func newUnixHTTPClient(sockPath string) *http.Client {
	return &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "unix", sockPath)
			},
		},
	}
}

func doAdminReq(t *testing.T, hc *http.Client, method, path string, body any) (int, map[string]any) {
	t.Helper()
	var rdr *bytes.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		rdr = bytes.NewReader(b)
	} else {
		rdr = bytes.NewReader(nil)
	}
	req, err := http.NewRequest(method, "http://unix"+path, rdr)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := hc.Do(req)
	if err != nil {
		t.Fatalf("admin %s %s failed: %v", method, path, err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func TestAdminUnixSocketControlPlaneQuotasSuspendBranchReinitAndLease(t *testing.T) {
	tmpDir := t.TempDir()

	// Create an orphan checkpoint directory before boot -> OpenPebble MUST clean it automatically!
	orphanDir := filepath.Join(tmpDir, "tmp", "ckpt_orphan_crash")
	if err := os.MkdirAll(orphanDir, 0750); err != nil {
		t.Fatalf("mkdir orphanDir: %v", err)
	}
	_ = os.WriteFile(filepath.Join(orphanDir, "stale.sst"), []byte("stale"), 0600)

	opts := func(d string) store.EngineOptions { p := storage.DefaultPebbleOptions(d); return store.EngineOptions{DataDir: d, CacheSizeBytes: p.CacheSizeBytes, MemTableSizeBytes: p.MemTableSizeBytes, MaxOpenFiles: p.MaxOpenFiles, MinFreeDiskBytes: p.MinFreeDiskBytes, MemoryProfile: "balanced", Role: store.RolePrimary} }(tmpDir)
	opts.MinFreeDiskBytes = 0
	opts.ReplicationEnabled = true
	if err := store.InitEngine(opts); err != nil {
		t.Fatalf("InitEngine failed: %v", err)
	}
	defer func() { _ = store.CloseEngine() }()

	if _, err := os.Stat(orphanDir); !os.IsNotExist(err) {
		t.Fatalf("expected orphan tmp/ckpt_* dir to be cleaned on boot, stat err=%v", err)
	}

	cm := store.NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		t.Fatalf("InitializeFromDisk failed: %v", err)
	}
	tm := store.NewTransactionManager(cm)

	// Refusal to unlink non-socket regular file
	regFile := filepath.Join(tmpDir, "not_a_socket.txt")
	_ = os.WriteFile(regFile, []byte("important"), 0600)
	if _, err := StartControlServer(ControlConfig{SocketPath: regFile}); err == nil {
		t.Fatalf("expected StartControlServer to refuse unlinking regular file")
	}

	sockPath := filepath.Join(tmpDir, "admin.sock")
	cs, err := StartControlServer(ControlConfig{
		SocketPath:        sockPath,
		AbortTransactions: tm.AbortAllActiveCount,
		ActiveTxCount:     tm.ActiveCount,
	})
	if err != nil {
		t.Fatalf("StartControlServer failed: %v", err)
	}
	defer func() { _ = cs.Close() }()

	// Verify 0600 socket mode
	fi, err := os.Lstat(sockPath)
	if err != nil {
		t.Fatalf("Lstat socket: %v", err)
	}
	if fi.Mode().Perm() != 0600 {
		t.Fatalf("expected 0600 permissions on admin unix socket, got %o", fi.Mode().Perm())
	}

	hc := newUnixHTTPClient(sockPath)

	// 1. Insert data and inspect GET /admin/usage
	col := cm.GetCollection("items")
	docBytes, _ := bson.Marshal(bson.M{"_id": "k1", "payload": "hello-opencore"})
	if err := col.Insert("k1", docBytes); err != nil {
		t.Fatalf("Insert k1: %v", err)
	}
	_, _ = col.Get("k1")

	code, usage := doAdminReq(t, hc, http.MethodGet, "/admin/usage", nil)
	if code != http.StatusOK {
		t.Fatalf("GET /admin/usage status=%d body=%v", code, usage)
	}
	if usage["disk_bytes"].(float64) <= 0 || usage["term"].(float64) != 1 {
		t.Fatalf("unexpected usage payload: %v", usage)
	}

	// 2. POST /admin/quota: enforce max_disk_bytes=1 -> blocks Insert/Set with ErrQuotaExceeded,
	//    while Reads and Deletes (space-freeing!) REMAIN ALLOWED!
	code, _ = doAdminReq(t, hc, http.MethodPost, "/admin/quota", map[string]any{
		"max_disk_bytes": 1,
	})
	if code != http.StatusOK {
		t.Fatalf("POST /admin/quota failed: %d", code)
	}
	if err := col.Insert("k2", docBytes); !errors.Is(err, store.ErrQuotaExceeded) {
		t.Fatalf("expected ErrQuotaExceeded on Insert above max_disk_bytes, got %v", err)
	}
	if _, ok := col.Get("k1"); !ok {
		t.Fatalf("expected Get to remain allowed while over disk quota")
	}
	if err := col.Delete("k1"); err != nil {
		t.Fatalf("expected space-freeing Delete to succeed while over disk quota, got %v", err)
	}
	// Reset quota and re-insert k1 for checkpoint/branch test
	_, _ = doAdminReq(t, hc, http.MethodPost, "/admin/quota", map[string]any{"max_disk_bytes": 0})
	if err := col.Insert("k1", docBytes); err != nil {
		t.Fatalf("re-insert k1 after clearing quota failed: %v", err)
	}

	// 3. POST /admin/suspend (billing vs scale_to_zero) & POST /admin/resume
	txID, err := tm.Begin()
	if err != nil {
		t.Fatalf("tm.Begin: %v", err)
	}
	_ = txID
	code, suspRes := doAdminReq(t, hc, http.MethodPost, "/admin/suspend", map[string]any{
		"reason": "billing",
		"flush":  true,
	})
	if code != http.StatusOK || suspRes["rolled_back_txs"].(float64) != 1 || suspRes["retryable"].(bool) != false {
		t.Fatalf("unexpected billing suspend response: code=%d body=%v", code, suspRes)
	}
	var tsErr *store.TenantSuspendedError
	if wErr := col.Insert("k_susp", docBytes); !errors.As(wErr, &tsErr) || tsErr.Retryable {
		t.Fatalf("expected non-retryable TenantSuspendedError for billing, got %v", wErr)
	}

	code, suspRes2 := doAdminReq(t, hc, http.MethodPost, "/admin/suspend", map[string]any{
		"reason": "scale_to_zero",
		"flush":  false,
	})
	if code != http.StatusOK || suspRes2["retryable"].(bool) != true {
		t.Fatalf("expected retryable=true for scale_to_zero suspend, got %v", suspRes2)
	}
	_, _ = doAdminReq(t, hc, http.MethodPost, "/admin/resume", nil)

	// 4. POST /admin/flush & POST /admin/checkpoint + .reinit_branch post-clone hygiene
	code, _ = doAdminReq(t, hc, http.MethodPost, "/admin/flush", nil)
	if code != http.StatusOK {
		t.Fatalf("POST /admin/flush failed: %d", code)
	}
	// Traversal must fail with 400
	if badCode, _ := doAdminReq(t, hc, http.MethodPost, "/admin/checkpoint", map[string]any{"dir": "../../escape"}); badCode != http.StatusBadRequest {
		t.Fatalf("expected 400 on checkpoint traversal, got %d", badCode)
	}
	code, ckptRes := doAdminReq(t, hc, http.MethodPost, "/admin/checkpoint", map[string]any{"dir": "branch_clone_1"})
	if code != http.StatusOK {
		t.Fatalf("POST /admin/checkpoint failed: %d %v", code, ckptRes)
	}
	ckptDir := ckptRes["dir"].(string)
	origClusterID := store.GetEngine().ClusterID()
	origLSN := store.GetEngine().LastLSN()
	if origLSN == 0 {
		t.Fatalf("expected origLSN > 0 before branching")
	}

	// 5. HA Lease Fencing + Dynamic Promote
	eng := store.GetEngine()
	eng.SetLeaseRequired(true)
	// Without an active lease, primary self-fences immediately!
	if err := col.Insert("fenced_k", docBytes); !errors.Is(err, store.ErrFencedPrimary) {
		t.Fatalf("expected ErrFencedPrimary when lease required but unacquired, got %v", err)
	}
	// Acquire lease via POST /admin/lease
	code, _ = doAdminReq(t, hc, http.MethodPost, "/admin/lease", map[string]any{
		"term":     1,
		"lease_id": "l1",
		"ttl_ms":   5000,
	})
	if code != http.StatusOK {
		t.Fatalf("POST /admin/lease failed: %d", code)
	}
	if err := col.Insert("leased_k", docBytes); err != nil {
		t.Fatalf("expected write to succeed with valid lease, got %v", err)
	}
	// Switch to replica and promote dynamically via POST /admin/promote to term 2
	eng.SetRole(store.RoleReplica)
	code, promRes := doAdminReq(t, hc, http.MethodPost, "/admin/promote", map[string]any{
		"new_term":     2,
		"lease_id":     "l2",
		"lease_ttl_ms": 5000,
	})
	if code != http.StatusOK || promRes["term"].(float64) != 2 || promRes["role"].(string) != "primary" {
		t.Fatalf("POST /admin/promote failed: %d %v", code, promRes)
	}
	// Stale term 1 lease must return 409 Conflict
	if stCode, _ := doAdminReq(t, hc, http.MethodPost, "/admin/lease", map[string]any{"term": 1, "ttl_ms": 5000}); stCode != http.StatusConflict {
		t.Fatalf("expected 409 Conflict for stale term lease, got %d", stCode)
	}

	// 6. Test .reinit_branch hygiene on the cloned checkpoint directory!
	branchDir := filepath.Join(t.TempDir(), "cloned_branch")
	if err := os.Rename(ckptDir, branchDir); err != nil {
		t.Fatalf("move ckptDir to branchDir: %v", err)
	}
	markerJSON := fmt.Sprintf(`{"parent_cluster_id": %q, "branch_lsn": %d}`, origClusterID, origLSN)
	if err := os.WriteFile(filepath.Join(branchDir, ".reinit_branch"), []byte(markerJSON), 0600); err != nil {
		t.Fatalf("write .reinit_branch: %v", err)
	}

	clonedStorage, err := storage.OpenPebble(storage.PebbleOptions{
		DataDir:          branchDir,
		CacheSizeBytes:   8 << 20,
		MemTableSizeBytes: 4 << 20,
	})
	if err != nil {
		t.Fatalf("OpenPebble on cloned branch with .reinit_branch failed: %v", err)
	}
	defer func() { _ = clonedStorage.Close() }()

	if _, err := os.Stat(filepath.Join(branchDir, ".reinit_branch")); !os.IsNotExist(err) {
		t.Fatalf("expected .reinit_branch marker to be removed after hygiene boot")
	}
	bMeta := clonedStorage.Metadata()
	if bMeta.ClusterID == "" || bMeta.ClusterID == origClusterID {
		t.Fatalf("expected rotated ClusterID on branch, got %q (orig=%q)", bMeta.ClusterID, origClusterID)
	}
	if bMeta.ParentClusterID != origClusterID || bMeta.BranchLSN != origLSN || bMeta.Term != 1 {
		t.Fatalf("unexpected branch metadata: %+v", bMeta)
	}
	// Verify inherited NSRepl (0x05) records were completely purged while user NSData (0x01) survived!
	it, err := clonedStorage.NewIter(context.Background(), storage.IterOptions{
		LowerBound: []byte{storage.NSRepl},
		UpperBound: storage.PrefixUpperBound([]byte{storage.NSRepl}),
	})
	if err != nil {
		t.Fatalf("NewIter NSRepl: %v", err)
	}
	if it.First() {
		_ = it.Close()
		t.Fatalf("expected inherited NSRepl keys to be purged on branch clone!")
	}
	_ = it.Close()

	// Verify k1 user data is intact in the branch
	dataIt, err := clonedStorage.NewIter(context.Background(), storage.IterOptions{
		LowerBound: []byte{storage.NSData},
		UpperBound: storage.PrefixUpperBound([]byte{storage.NSData}),
	})
	if err != nil {
		t.Fatalf("NewIter NSData: %v", err)
	}
	foundDocs := 0
	for dataIt.First(); dataIt.Valid(); dataIt.Next() {
		foundDocs++
	}
	_ = dataIt.Close()
	if foundDocs == 0 {
		t.Fatalf("expected cloned branch to retain user documents in NSData!")
	}
}
