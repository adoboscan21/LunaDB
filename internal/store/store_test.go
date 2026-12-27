package store

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"

	"lunadb/internal/storage"
)

func setupTestEngine(t *testing.T, extraOpts ...func(*EngineOptions)) (*CollectionManager, *TransactionManager, string) {
	t.Helper()
	tmpDir := t.TempDir()
	opts := testEngineOptions(tmpDir)
	opts.MinFreeDiskBytes = 0
	for _, fn := range extraOpts {
		fn(&opts)
	}
	if err := InitEngine(opts); err != nil {
		t.Fatalf("InitEngine failed: %v", err)
	}
	cm := NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		_ = CloseEngine()
		t.Fatalf("InitializeFromDisk failed: %v", err)
	}
	tm := NewTransactionManager(cm)
	t.Cleanup(func() {
		tm.StopGC()
		cm.StopTTLWorker()
		if err := CloseEngine(); err != nil {
			t.Errorf("CloseEngine failed: %v", err)
		}
	})
	return cm, tm, tmpDir
}

func mustMarshal(t *testing.T, v any) []byte {
	t.Helper()
	b, err := bson.Marshal(v)
	if err != nil {
		t.Fatalf("bson.Marshal failed: %v", err)
	}
	return b
}

func TestCRUDPersistenceAndBulkOperations(t *testing.T) {
	tmpDir := t.TempDir()
	opts := testEngineOptions(tmpDir)
	opts.MinFreeDiskBytes = 0
	if err := InitEngine(opts); err != nil {
		t.Fatalf("InitEngine failed: %v", err)
	}
	cm := NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		t.Fatalf("InitializeFromDisk failed: %v", err)
	}

	col := cm.GetCollection("items")
	doc1 := mustMarshal(t, bson.M{"_id": "k1", "name": "Alpha", "qty": int64(10)})
	if err := col.Insert("k1", doc1); err != nil {
		t.Fatalf("Insert failed: %v", err)
	}
	if err := col.Insert("k1", doc1); !errors.Is(err, ErrKeyExists) {
		t.Fatalf("expected ErrKeyExists on duplicate Insert, got %v", err)
	}

	got, found := col.Get("k1")
	if !found || len(got) == 0 {
		t.Fatalf("expected k1 to exist")
	}

	// Patch update via atomic Patch()
	if _, err := col.Patch("k1", func(existing []byte) ([]byte, error) {
		var cur bson.M
		if err := bson.Unmarshal(existing, &cur); err != nil {
			return nil, err
		}
		cur["qty"] = int64(25)
		cur["tag"] = "updated"
		return bson.Marshal(cur)
	}); err != nil {
		t.Fatalf("Patch failed: %v", err)
	}
	got2, _ := col.Get("k1")
	var m bson.M
	_ = bson.Unmarshal(got2, &m)
	if m["name"] != "Alpha" || m["qty"] != int64(25) || m["tag"] != "updated" {
		t.Fatalf("unexpected patched doc: %+v", m)
	}

	// SetMany with 1 existing duplicate
	batch := map[string][]byte{
		"k1": doc1,
		"k2": mustMarshal(t, bson.M{"_id": "k2", "name": "Beta", "qty": int64(20)}),
		"k3": mustMarshal(t, bson.M{"_id": "k3", "name": "Gamma", "qty": int64(30)}),
	}
	ins, skipped, err := col.SetMany(batch)
	if err != nil || ins != 2 || skipped != 1 {
		t.Fatalf("SetMany mismatch: ins=%d skipped=%d err=%v", ins, skipped, err)
	}

	// PatchMany with 1 missing key
	updated, failed, err := col.PatchMany(map[string]func([]byte) ([]byte, error){
		"k2": func(existing []byte) ([]byte, error) {
			return mustMarshal(t, bson.M{"_id": "k2", "name": "Beta", "qty": int64(22)}), nil
		},
		"missing": func(existing []byte) ([]byte, error) {
			return mustMarshal(t, bson.M{"qty": int64(1)}), nil
		},
	})
	if err != nil || updated != 1 || len(failed) != 1 || failed[0] != "missing" {
		t.Fatalf("PatchMany mismatch: updated=%d failed=%v err=%v", updated, failed, err)
	}

	// GetMany
	many := col.GetMany([]string{"k1", "k2", "k3", "missing"})
	if len(many) != 3 {
		t.Fatalf("GetMany expected 3 docs, got %d", len(many))
	}

	// Close & reopen to verify durability
	if err := CloseEngine(); err != nil {
		t.Fatalf("CloseEngine failed: %v", err)
	}
	if err := InitEngine(opts); err != nil {
		t.Fatalf("re-InitEngine failed: %v", err)
	}
	defer func() { _ = CloseEngine() }()

	cm2 := NewCollectionManager()
	if err := cm2.InitializeFromDisk(); err != nil {
		t.Fatalf("re-InitializeFromDisk failed: %v", err)
	}
	col2 := cm2.GetCollection("items")
	reloaded, ok := col2.Get("k2")
	if !ok {
		t.Fatalf("k2 not durable across restart")
	}
	var m2 bson.M
	_ = bson.Unmarshal(reloaded, &m2)
	if m2["qty"] != int64(22) {
		t.Fatalf("expected persisted qty=22, got %+v", m2)
	}

	// DeleteMany
	delCount, err := col2.DeleteMany([]string{"k1", "k3", "nonexistent"})
	if err != nil || delCount != 2 {
		t.Fatalf("DeleteMany expected 2, got %d err=%v", delCount, err)
	}
	if _, ok := col2.Get("k1"); ok {
		t.Fatalf("k1 should have been deleted")
	}
}

func TestCRC32CCorruptionDetection(t *testing.T) {
	cm, _, _ := setupTestEngine(t)
	col := cm.GetCollection("vault")
	if err := col.Insert("doc1", mustMarshal(t, bson.M{"_id": "doc1", "secret": "hello world"})); err != nil {
		t.Fatalf("Insert failed: %v", err)
	}

	// Directly corrupt 1 byte of the stored RecordEnvelope in Pebble
	ps := col.(*PebbleStore)
	rawKey := storage.EncodeDocKey(ps.colID, "doc1")
	st, err := ps.engine.Storage()
	if err != nil {
		t.Fatalf("Storage failed: %v", err)
	}
	rawVal, foundRaw, err := st.Get(context.Background(), rawKey)
	if err != nil || !foundRaw {
		t.Fatalf("Storage.Get failed: found=%v err=%v", foundRaw, err)
	}
	corrupted := append([]byte(nil), rawVal...)
	corrupted[len(corrupted)-1] ^= 0xFF
	b := st.NewBatch(false)
	_ = b.Set(rawKey, corrupted)
	if err := b.Commit(context.Background(), storage.SyncDurable); err != nil {
		t.Fatalf("corrupt write failed: %v", err)
	}
	_ = b.Close()

	// Get must reject the corrupted record (never silently return garbled bytes)
	if _, found := col.Get("doc1"); found {
		t.Fatalf("expected CRC32C check to reject corrupted record")
	}
}

func TestMVCCSnapshotIsolationAndWriteWriteConflict(t *testing.T) {
	cm, tm, _ := setupTestEngine(t)
	col := cm.GetCollection("accounts")
	if err := col.Insert("acc-1", mustMarshal(t, bson.M{"_id": "acc-1", "balance": int64(100)})); err != nil {
		t.Fatalf("seed failed: %v", err)
	}

	// Begin TX1 and TX2 concurrently at the same snapshot
	tx1, err := tm.Begin()
	if err != nil {
		t.Fatalf("TX1 Begin failed: %v", err)
	}
	tx2, err := tm.Begin()
	if err != nil {
		t.Fatalf("TX2 Begin failed: %v", err)
	}

	// Verify TX1 sees balance=100 initially
	v1, exists1, err := tm.GetEffectiveValue(tx1, "accounts", "acc-1")
	if err != nil || !exists1 {
		t.Fatalf("TX1 read failed: exists=%v err=%v", exists1, err)
	}
	var d1 bson.M
	_ = bson.Unmarshal(v1, &d1)
	if d1["balance"] != int64(100) {
		t.Fatalf("expected balance 100 in TX1, got %v", d1["balance"])
	}

	// TX1 updates acc-1 to 150 and commits
	if err := tm.RecordWrite(tx1, WriteOperation{
		Collection: "accounts",
		Key:        "acc-1",
		Value:      mustMarshal(t, bson.M{"$set": bson.M{"balance": int64(150)}}),
		OpType:     OpTypeMutate,
	}); err != nil {
		t.Fatalf("TX1 RecordWrite failed: %v", err)
	}
	// Read-Your-Own-Writes inside TX1 before commit
	ryw, rywOk, err := tm.GetEffectiveValue(tx1, "accounts", "acc-1")
	if err != nil || !rywOk {
		t.Fatalf("TX1 RYW failed: %v", err)
	}
	var dryw bson.M
	_ = bson.Unmarshal(ryw, &dryw)
	if dryw["balance"] != int64(150) {
		t.Fatalf("expected RYW balance=150, got %v", dryw["balance"])
	}

	if err := tm.Commit(tx1); err != nil {
		t.Fatalf("TX1 Commit failed: %v", err)
	}

	// Snapshot Isolation: TX2 MUST STILL see balance=100 (repeatable read)!
	v2, exists2, err := tm.GetEffectiveValue(tx2, "accounts", "acc-1")
	if err != nil || !exists2 {
		t.Fatalf("TX2 snapshot read failed: %v", err)
	}
	var d2 bson.M
	_ = bson.Unmarshal(v2, &d2)
	if d2["balance"] != int64(100) {
		t.Fatalf("Snapshot Isolation violated: TX2 saw %v instead of 100", d2["balance"])
	}

	// First-Committer-Wins: TX2 attempts to update acc-1 -> MUST fail with ErrMVCCConflict (no Lost Update!)
	if err := tm.RecordWrite(tx2, WriteOperation{
		Collection: "accounts",
		Key:        "acc-1",
		Value:      mustMarshal(t, bson.M{"$set": bson.M{"balance": int64(999)}}),
		OpType:     OpTypeMutate,
	}); err != nil {
		t.Fatalf("TX2 RecordWrite failed: %v", err)
	}
	if err := tm.Commit(tx2); !errors.Is(err, ErrMVCCConflict) {
		t.Fatalf("expected ErrMVCCConflict on TX2 lost-update attempt, got %v", err)
	}
	_ = tm.Rollback(tx2)

	// Verify final balance is 150 (TX1 preserved, TX2 blocked)
	finalBytes, _ := col.Get("acc-1")
	var df bson.M
	_ = bson.Unmarshal(finalBytes, &df)
	if df["balance"] != int64(150) {
		t.Fatalf("expected final balance=150, got %v", df["balance"])
	}

	// Read-only TX rejects writes
	roTx, err := tm.BeginEx(TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("BeginEx ReadOnly failed: %v", err)
	}
	if err := tm.RecordWrite(roTx, WriteOperation{Collection: "accounts", Key: "acc-2", OpType: OpTypeDelete}); !errors.Is(err, ErrReadOnlyTx) {
		t.Fatalf("expected ErrReadOnlyTx, got %v", err)
	}
	if err := tm.Commit(roTx); err != nil {
		t.Fatalf("Commit ReadOnly TX failed: %v", err)
	}
}

func TestIndustrialIndexesUniqueCompositeCoveringMultikeyPartialTTL(t *testing.T) {
	cm, _, _ := setupTestEngine(t)
	col := cm.GetCollection("users")

	// Seed initial docs before index creation (tests 3-phase online backfill)
	if err := col.Insert("u1", mustMarshal(t, bson.M{
		"_id": "u1", "email": "alice@example.com", "tenant": "t1", "score": int64(9007199254740995),
		"name": "Alice", "active": true, "tags": bson.A{"go", "db"},
		"created": primitive.NewDateTimeFromTime(time.Now().UTC().Add(-2 * time.Hour)),
	})); err != nil {
		t.Fatalf("seed u1 failed: %v", err)
	}
	if err := col.Insert("u2", mustMarshal(t, bson.M{
		"_id": "u2", "email": "bob@example.com", "tenant": "t1", "score": int64(9007199254740993),
		"name": "Bob", "active": false, "tags": bson.A{"rust", "db"},
		"created": primitive.NewDateTimeFromTime(time.Now().UTC()),
	})); err != nil {
		t.Fatalf("seed u2 failed: %v", err)
	}

	// 1. UNIQUE index on email
	if _, err := col.CreateIndexEx(context.Background(), IndexSpec{
		Name:   "idx_email_unique",
		Fields: []IndexFieldSpec{{Field: "email", Direction: "asc"}},
		Unique: true,
	}); err != nil {
		t.Fatalf("CreateIndexEx UNIQUE failed: %v", err)
	}
	// Duplicate email must fail with ErrUniqueViolation
	err := col.Insert("u3", mustMarshal(t, bson.M{"_id": "u3", "email": "alice@example.com", "tenant": "t2"}))
	if !errors.Is(err, ErrUniqueViolation) {
		t.Fatalf("expected ErrUniqueViolation on duplicate email, got %v", err)
	}
	// NULL / missing email is allowed multiple times (SQL/standard UNIQUE NULLs distinct)
	if err := col.Insert("u_null1", mustMarshal(t, bson.M{"_id": "u_null1", "tenant": "t2"})); err != nil {
		t.Fatalf("expected missing unique field allowed: %v", err)
	}
	if err := col.Insert("u_null2", mustMarshal(t, bson.M{"_id": "u_null2", "email": nil, "tenant": "t2"})); err != nil {
		t.Fatalf("expected nil unique field allowed: %v", err)
	}

	// 2. Composite index (tenant ASC, score DESC) with Covering include ["name"]
	covSpec, err := col.CreateIndexEx(context.Background(), IndexSpec{
		Name:    "idx_tenant_score_cov",
		Fields:  []IndexFieldSpec{{Field: "tenant", Direction: "asc"}, {Field: "score", Direction: "desc"}},
		Include: []string{"name"},
	})
	if err != nil {
		t.Fatalf("CreateIndexEx composite covering failed: %v", err)
	}
	var orderedIDs []string
	var covNames []string
	// Pass descending=true (logical DESC matching score DESC) -> forward scan yielding [u1 (9007199254740995), u2 (9007199254740993)]
	if err := col.StreamByIndexEx(context.Background(), covSpec, []any{"t1"}, nil, nil, false, false, true, nil, func(row IndexScanRow) bool {
		orderedIDs = append(orderedIDs, row.DocID)
		if len(row.CoveringBSON) > 0 {
			var cov bson.M
			_ = bson.Unmarshal(row.CoveringBSON, &cov)
			if s, ok := cov["name"].(string); ok {
				covNames = append(covNames, s)
			}
		}
		return true
	}); err != nil {
		t.Fatalf("StreamByIndexEx DESC failed: %v", err)
	}
	if len(orderedIDs) != 2 || orderedIDs[0] != "u1" || orderedIDs[1] != "u2" {
		t.Fatalf("composite DESC exact int64 > 2^53 order mismatch: got %v", orderedIDs)
	}
	if len(covNames) != 2 || covNames[0] != "Alice" || covNames[1] != "Bob" {
		t.Fatalf("covering payload mismatch: got %v", covNames)
	}
	// Pass descending=false (logical ASC reversing score DESC) -> reverse scan yielding [u2, u1]
	var ascIDs []string
	if err := col.StreamByIndexEx(context.Background(), covSpec, []any{"t1"}, nil, nil, false, false, false, nil, func(row IndexScanRow) bool {
		ascIDs = append(ascIDs, row.DocID)
		return true
	}); err != nil {
		t.Fatalf("StreamByIndexEx ASC failed: %v", err)
	}
	if len(ascIDs) != 2 || ascIDs[0] != "u2" || ascIDs[1] != "u1" {
		t.Fatalf("composite reversed-ASC order mismatch: got %v", ascIDs)
	}

	// 3. Multikey index on tags
	if _, err := col.CreateIndexEx(context.Background(), IndexSpec{
		Name:     "idx_tags",
		Fields:   []IndexFieldSpec{{Field: "tags", Direction: "asc"}},
		Multikey: true,
	}); err != nil {
		t.Fatalf("CreateIndexEx multikey failed: %v", err)
	}
	dbDocs, ok := col.Lookup("tags", "db")
	if !ok || len(dbDocs) != 2 {
		t.Fatalf("expected 2 docs matching multikey tag 'db', ok=%v got=%v", ok, dbDocs)
	}
	goDocs, ok := col.Lookup("tags", "go")
	if !ok || len(goDocs) != 1 || goDocs[0] != "u1" {
		t.Fatalf("expected [u1] matching tag 'go', ok=%v got=%v", ok, goDocs)
	}

	// 4. Partial index only on active=true (standard LunaDB filter AST)
	partSpec, err := col.CreateIndexEx(context.Background(), IndexSpec{
		Name:          "idx_active_name",
		Fields:        []IndexFieldSpec{{Field: "name", Direction: "asc"}},
		PartialFilter: map[string]any{"field": "active", "op": "=", "value": true},
	})
	if err != nil {
		t.Fatalf("CreateIndexEx partial failed: %v", err)
	}
	if rows, _, err := col.LookupComposite(context.Background(), partSpec, []any{"Alice"}, nil, nil, false, false, 0); err != nil || len(rows) != 1 {
		t.Fatalf("expected Alice in partial index, rows=%v err=%v", rows, err)
	}
	if rows, _, err := col.LookupComposite(context.Background(), partSpec, []any{"Bob"}, nil, nil, false, false, 0); err != nil || len(rows) != 0 {
		t.Fatalf("expected Bob excluded from partial index, rows=%v err=%v", rows, err)
	}

	// 5. Case-insensitive prefix index
	if err := func() error { _, e := col.CreateIndexEx(context.Background(), IndexSpec{Name: "name", Fields: []IndexFieldSpec{{Field: "name", Direction: "asc"}}}); return e }(); err != nil {
		t.Fatalf("CreateIndex name failed: %v", err)
	}
	if got, ok := col.LookupPrefixCI("name", "ALI"); !ok || len(got) != 1 || got[0] != "u1" {
		t.Fatalf("LookupPrefixCI failed: ok=%v got=%v", ok, got)
	}

	// 6. ANALYZE persisted stats
	analyzedCount, err := col.Analyze(context.Background())
	if err != nil {
		t.Fatalf("Analyze failed: %v", err)
	}
	if analyzedCount < 1 {
		t.Fatalf("expected Analyze to update >= 1 index stats, got %d", analyzedCount)
	}
	if st, ok := col.GetStats(covSpec.ID); !ok || st.DocCount != 4 {
		t.Fatalf("expected Analyze DocCount=4 on covSpec, ok=%v st=%+v", ok, st)
	}

	// 7. TTL index sweeps expired doc u1 (2h old) while keeping u2 (fresh)
	if _, err := col.CreateIndexEx(context.Background(), IndexSpec{
		Name:       "idx_ttl_created",
		Fields:     []IndexFieldSpec{{Field: "created", Direction: "asc"}},
		TTLSeconds: 3600, // 1 hour
	}); err != nil {
		t.Fatalf("CreateIndexEx TTL failed: %v", err)
	}
	swept := cm.SweepTTLOnce(context.Background())
	if swept != 1 {
		t.Fatalf("expected TTL sweep to expire 1 doc (u1), swept %d", swept)
	}
	if _, ok := col.Get("u1"); ok {
		t.Fatalf("expected u1 to be expired by TTL")
	}
	if _, ok := col.Get("u2"); !ok {
		t.Fatalf("expected fresh u2 to survive TTL sweep")
	}
}

func TestCollectionSchemaValidationStrictAndWarn(t *testing.T) {
	cm, _, _ := setupTestEngine(t)
	col := cm.GetCollection("orders")

	minAmt := 0.0
	noExtra := false
	schema := &CollectionSchema{
		Mode:     "strict",
		Required: []string{"status", "amount"},
		Properties: map[string]PropertySchema{
			"status": {Type: "string", Enum: []any{"open", "paid", "canceled"}},
			"amount": {Type: "number", Min: &minAmt},
		},
		AdditionalProperties: &noExtra,
	}
	if err := col.SetSchema(schema); err != nil {
		t.Fatalf("SetSchema failed: %v", err)
	}

	// Valid doc passes
	if err := col.Insert("o1", mustMarshal(t, bson.M{"_id": "o1", "status": "open", "amount": 49.99})); err != nil {
		t.Fatalf("valid doc rejected: %v", err)
	}
	// Missing required field fails
	if err := col.Insert("o2", mustMarshal(t, bson.M{"_id": "o2", "status": "open"})); !errors.Is(err, ErrSchemaViolation) {
		t.Fatalf("expected ErrSchemaViolation for missing amount, got %v", err)
	}
	// Wrong enum fails
	if err := col.Insert("o3", mustMarshal(t, bson.M{"_id": "o3", "status": "unknown", "amount": 10.0})); !errors.Is(err, ErrSchemaViolation) {
		t.Fatalf("expected ErrSchemaViolation for bad enum, got %v", err)
	}
	// Negative amount fails min constraint
	if err := col.Insert("o4", mustMarshal(t, bson.M{"_id": "o4", "status": "open", "amount": -5.0})); !errors.Is(err, ErrSchemaViolation) {
		t.Fatalf("expected ErrSchemaViolation for negative amount, got %v", err)
	}
	// Additional property rejected when AdditionalProperties=false
	if err := col.Insert("o5", mustMarshal(t, bson.M{"_id": "o5", "status": "open", "amount": 10.0, "extra": 1})); !errors.Is(err, ErrSchemaViolation) {
		t.Fatalf("expected ErrSchemaViolation for extra property, got %v", err)
	}
}

func TestOnlineBackupRestoreAndPITRReplay(t *testing.T) {
	cm, _, tmpDir := setupTestEngine(t, func(o *EngineOptions) {
		o.ReplicationEnabled = true
	})

	col := cm.GetCollection("ledger")
	if err := col.Insert("tx1", mustMarshal(t, bson.M{"_id": "tx1", "val": int64(100)})); err != nil {
		t.Fatalf("insert tx1 failed: %v", err)
	}

	// Take online .tar.zst backup at LSN after tx1
	backupPath := filepath.Join(tmpDir, "backup.tar.zst")
	if _, err := CreateBackup(backupPath); err != nil {
		t.Fatalf("CreateBackup failed: %v", err)
	}

	// Perform tx2 (T1) and tx3 (T2), archiving WAL records in between
	lsnAfterTx1 := GetEngine().LastLSN()
	if err := col.Insert("tx2", mustMarshal(t, bson.M{"_id": "tx2", "val": int64(200)})); err != nil {
		t.Fatalf("insert tx2 failed: %v", err)
	}
	lsnAfterTx2 := GetEngine().LastLSN()
	if err := col.Insert("tx3", mustMarshal(t, bson.M{"_id": "tx3", "val": int64(300)})); err != nil {
		t.Fatalf("insert tx3 failed: %v", err)
	}
	lsnAfterTx3 := GetEngine().LastLSN()

	// Archive WAL records into archiveDir
	archiveDir := filepath.Join(tmpDir, "wal_archive")
	var rawRecords [][]byte
	var minLSN, maxLSN uint64
	st, err := GetEngine().Storage()
	if err != nil {
		t.Fatalf("Storage failed: %v", err)
	}
	it, err := st.NewIter(context.Background(), storage.IterOptions{
		LowerBound: storage.EncodeReplKey(lsnAfterTx1 + 1),
		UpperBound: storage.PrefixUpperBound([]byte{storage.NSRepl}),
	})
	if err != nil {
		t.Fatalf("repl iter failed: %v", err)
	}
	for it.First(); it.Valid(); it.Next() {
		raw := append([]byte(nil), it.Value()...)
		rec, decErr := DecodeReplRecord(raw)
		if decErr != nil {
			t.Fatalf("DecodeReplRecord failed: %v", decErr)
		}
		if minLSN == 0 || rec.LSN < minLSN {
			minLSN = rec.LSN
		}
		if rec.LSN > maxLSN {
			maxLSN = rec.LSN
		}
		rawRecords = append(rawRecords, raw)
	}
	_ = it.Close()
	if len(rawRecords) < 2 {
		t.Fatalf("expected at least 2 repl records after backup, got %d (lsns %d..%d)", len(rawRecords), lsnAfterTx1, lsnAfterTx3)
	}
	if _, err := WriteWALArchiveSegmentEx(archiveDir, 1, minLSN, maxLSN, rawRecords, nil); err != nil {
		t.Fatalf("WriteWALArchiveSegmentEx failed: %v", err)
	}

	// Restore to PITR target LSN = lsnAfterTx2: tx1 & tx2 MUST exist, tx3 MUST NOT exist!
	if err := RestoreBackup(backupPath, RestoreOptions{
		WALArchiveDir: archiveDir,
		TargetLSN:     lsnAfterTx2,
	}); err != nil {
		t.Fatalf("PITR RestoreBackup failed: %v", err)
	}

	colAfter := cm.GetCollection("ledger")
	if _, ok := colAfter.Get("tx1"); !ok {
		t.Fatalf("expected tx1 after PITR restore")
	}
	if _, ok := colAfter.Get("tx2"); !ok {
		t.Fatalf("expected tx2 after PITR restore to lsnAfterTx2")
	}
	if _, ok := colAfter.Get("tx3"); ok {
		t.Fatalf("expected tx3 to be rolled back by PITR target LSN")
	}

	// Tampering with 1 byte of backupPath must fail SHA-256 / zstd verification
	rawBak, _ := os.ReadFile(backupPath)
	rawBak[len(rawBak)/2] ^= 0xFF
	badBackup := filepath.Join(tmpDir, "corrupt.tar.zst")
	_ = os.WriteFile(badBackup, rawBak, 0600)
	if err := RestoreBackup(badBackup, RestoreOptions{}); err == nil {
		t.Fatalf("expected tampered backup restore to fail")
	}
}

func TestReplicaReadOnlyGuardAndConcurrentClose(t *testing.T) {
	cm, _, _ := setupTestEngine(t, func(o *EngineOptions) {
		o.Role = RoleReplica
	})
	if _, err := cm.CreateCollection("ro_col"); !errors.Is(err, ErrReadOnlyReplica) {
		t.Fatalf("expected ErrReadOnlyReplica on replica CreateCollection, got %v", err)
	}
	if col := cm.GetCollection("ro_col"); col != nil {
		t.Fatalf("expected GetCollection on replica for missing collection to return nil")
	}

	// Switch to primary, create collection, then verify switching back to replica blocks document writes
	GetEngine().SetRole(RolePrimary)
	col := cm.GetCollection("ro_col")
	GetEngine().SetRole(RoleReplica)
	if err := col.Insert("k1", mustMarshal(t, bson.M{"_id": "k1"})); !errors.Is(err, ErrReadOnlyReplica) {
		t.Fatalf("expected ErrReadOnlyReplica on replica Insert, got %v", err)
	}

	// Switch to primary and hammer concurrent writes + online CreateIndex
	GetEngine().SetRole(RolePrimary)
	var wg sync.WaitGroup
	var written atomic.Int64
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				k := fmt.Sprintf("w%d-k%d", id, i)
				if err := col.Insert(k, mustMarshal(t, bson.M{"_id": k, "worker": id, "n": i})); err == nil {
					written.Add(1)
				}
			}
		}(w)
	}
	if err := func() error { _, e := col.CreateIndexEx(context.Background(), IndexSpec{Name: "worker", Fields: []IndexFieldSpec{{Field: "worker", Direction: "asc"}}}); return e }(); err != nil {
		t.Fatalf("concurrent online CreateIndex failed: %v", err)
	}
	wg.Wait()
	if written.Load() != 200 {
		t.Fatalf("expected 200 concurrent inserts, got %d", written.Load())
	}
	// Verify every worker's docs are present in the index created concurrently
	totalIdx := 0
	for w := 0; w < 8; w++ {
		keys, _ := col.Lookup("worker", w)
		totalIdx += len(keys)
	}
	if totalIdx != 200 {
		t.Fatalf("expected 200 docs indexed after concurrent online CreateIndex, got %d", totalIdx)
	}
}

func TestStreamAllValuesParallelBalancedOnPrefixedKeysAndMaxWorkers16(t *testing.T) {
	cm, _, _ := setupTestEngine(t)
	col := cm.GetCollection("prefixed_docs")

	const totalDocs = 3200
	batch := make(map[string][]byte, totalDocs)
	for i := 1; i <= totalDocs; i++ {
		k := fmt.Sprintf("doc_%05d", i)
		batch[k] = mustMarshal(t, bson.M{"_id": k, "seq": int64(i)})
	}
	if _, _, err := col.SetMany(batch); err != nil {
		t.Fatalf("SetMany failed: %v", err)
	}

	const maxWorkers = 16
	var perWorker [maxWorkers]atomic.Int64
	var seenSum atomic.Int64
	var seenCount atomic.Int64

	err := col.StreamAllValuesParallelContext(context.Background(), maxWorkers, func(workerID int, payloadView []byte) bool {
		if workerID < 0 || workerID >= maxWorkers {
			t.Errorf("workerID %d out of bounds [0..%d)", workerID, maxWorkers)
			return false
		}
		perWorker[workerID].Add(1)
		seenCount.Add(1)
		v, lErr := bson.Raw(payloadView).LookupErr("seq")
		if lErr == nil {
			seenSum.Add(v.Int64())
		}
		return true
	})
	if err != nil {
		t.Fatalf("StreamAllValuesParallelContext failed: %v", err)
	}
	if seenCount.Load() != totalDocs {
		t.Fatalf("expected %d docs scanned, got %d", totalDocs, seenCount.Load())
	}
	expectedSum := int64(totalDocs) * int64(totalDocs+1) / 2
	if seenSum.Load() != expectedSum {
		t.Fatalf("expected seq sum %d, got %d (duplicate or missed keys!)", expectedSum, seenSum.Load())
	}

	activeWorkers := 0
	maxPerWorker := int64(0)
	for w := 0; w < maxWorkers; w++ {
		c := perWorker[w].Load()
		if c > 0 {
			activeWorkers++
		}
		if c > maxPerWorker {
			maxPerWorker = c
		}
	}
	// Previously 100% (3200/3200) landed on 1 single worker for "doc_*" IDs.
	// With adaptive LCP + SeekGE/Prev work-stealing micro-ranges, multiple workers participate and no single worker takes 100%.
	if activeWorkers < 2 || maxPerWorker == totalDocs {
		t.Fatalf("expected balanced multi-worker scan on prefixed IDs, got activeWorkers=%d maxPerWorker=%d/%d", activeWorkers, maxPerWorker, totalDocs)
	}

	// Also verify single-pass MetaStats reload across multiple collections & indexes.
	col2 := cm.GetCollection("stats_col2")
	_ = func() error { _, e := col.CreateIndexEx(context.Background(), IndexSpec{Name: "seq", Fields: []IndexFieldSpec{{Field: "seq", Direction: "asc"}}}); return e }()
	_ = col2.Insert("s1", mustMarshal(t, bson.M{"_id": "s1", "tag": "alpha"}))
	_ = func() error { _, e := col2.CreateIndexEx(context.Background(), IndexSpec{Name: "tag", Fields: []IndexFieldSpec{{Field: "tag", Direction: "asc"}}}); return e }()
	if _, err := col.Analyze(context.Background()); err != nil {
		t.Fatalf("Analyze col failed: %v", err)
	}
	if _, err := col2.Analyze(context.Background()); err != nil {
		t.Fatalf("Analyze col2 failed: %v", err)
	}
	if err := cm.ReloadFromDisk(GetEngine()); err != nil {
		t.Fatalf("ReloadFromDisk failed: %v", err)
	}
	reloaded1 := cm.GetCollection("prefixed_docs")
	reloaded2 := cm.GetCollection("stats_col2")
	if reloaded1.EstimatedDocCount() != totalDocs {
		t.Fatalf("expected reloaded1 EstimatedDocCount=%d, got %d", totalDocs, reloaded1.EstimatedDocCount())
	}
	if reloaded2.EstimatedDocCount() != 1 {
		t.Fatalf("expected reloaded2 EstimatedDocCount=1, got %d", reloaded2.EstimatedDocCount())
	}
}
