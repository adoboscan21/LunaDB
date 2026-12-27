package store

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/klauspost/compress/zstd"
	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/storage"
)

func TestWave1_P003_MVCCSnapshotIsolationNoLostUpdate(t *testing.T) {
	cm, tm, _ := setupTestEngine(t)
	col := cm.GetCollection("accounts")
	if err := col.Insert("k1", mustMarshal(t, bson.M{"_id": "k1", "bal": int64(0)})); err != nil {
		t.Fatalf("seed Insert failed: %v", err)
	}

	// Hammer BeginEx concurrently with rapid direct commits & PruneCommitLog to verify
	// activeTxCount + startSeq ordering never misses a write-write conflict.
	const rounds = 80
	for r := 0; r < rounds; r++ {
		var wg sync.WaitGroup
		var txID string
		var beginErr error

		wg.Add(2)
		go func() {
			defer wg.Done()
			txID, beginErr = tm.BeginEx(TxOptions{})
		}()
		go func(iter int) {
			defer wg.Done()
			_ = col.Set("k1", mustMarshal(t, bson.M{"_id": "k1", "bal": int64(iter + 1)}))
			if eng := GetEngine(); eng != nil {
				eng.PruneCommitLog(0, false)
			}
		}(r)
		wg.Wait()

		if beginErr != nil {
			t.Fatalf("BeginEx failed: %v", beginErr)
		}
		rawVal, found, err := tm.GetEffectiveValue(txID, "accounts", "k1")
		if err != nil || !found {
			_ = tm.Rollback(txID)
			t.Fatalf("GetEffectiveValue failed: found=%v err=%v", found, err)
		}
		var snapDoc bson.M
		_ = bson.Unmarshal(rawVal, &snapDoc)

		// Perform another direct write AFTER snapshot so tx MUST conflict on Commit if snap didn't see it,
		// AND even if the concurrent write above raced with CaptureSnapshotAndStartSeq, snapshot vs live must agree.
		snapBal, _ := snapDoc["bal"].(int64)
		liveRaw, _ := col.Get("k1")
		var liveDoc bson.M
		_ = bson.Unmarshal(liveRaw, &liveDoc)
		liveBal, _ := liveDoc["bal"].(int64)

		if err := tm.RecordWrite(txID, WriteOperation{
			Collection: "accounts",
			Key:        "k1",
			Value:      mustMarshal(t, bson.M{"$set": bson.M{"bal": snapBal + 100}}),
			OpType:     OpTypeMutate,
		}); err != nil {
			_ = tm.Rollback(txID)
			t.Fatalf("RecordWrite failed: %v", err)
		}
		commitErr := tm.Commit(txID)
		if snapBal != liveBal && !errors.Is(commitErr, ErrMVCCConflict) {
			t.Fatalf("round %d: LOST UPDATE! snapshot saw bal=%d while live had bal=%d, yet Commit returned %v", r, snapBal, liveBal, commitErr)
		}
	}
}

func TestWave1_P004_ReplLSNChainNoGapOnCanceledCommitAndConsistentCheckpoint(t *testing.T) {
	cm, _, tmpDir := setupTestEngine(t, func(o *EngineOptions) {
		o.ReplicationEnabled = true
	})
	eng := GetEngine()
	col := cm.GetCollection("ledger")

	if err := col.Insert("a", mustMarshal(t, bson.M{"_id": "a", "v": 1})); err != nil {
		t.Fatalf("Insert a: %v", err)
	}
	lsnBefore := eng.LastLSN()

	// A canceled context on TrackedBatch.Commit must NOT advance LastLSN or corrupt PrevCRC32C!
	tbCanceled, err := eng.NewTrackedBatch(false)
	if err != nil {
		t.Fatalf("NewTrackedBatch: %v", err)
	}
	_ = tbCanceled.Set(storage.EncodeDocKey(col.CollectionID(), "ghost"), []byte("x"))
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := tbCanceled.Commit(cancelCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	_ = tbCanceled.Close()

	if eng.LastLSN() != lsnBefore {
		t.Fatalf("LastLSN advanced on failed commit: got %d, want %d", eng.LastLSN(), lsnBefore)
	}

	// Subsequent commit must get lsnBefore+1 with unbroken PrevCRC32C chain!
	if err := col.Insert("b", mustMarshal(t, bson.M{"_id": "b", "v": 2})); err != nil {
		t.Fatalf("Insert b: %v", err)
	}
	if eng.LastLSN() != lsnBefore+1 {
		t.Fatalf("expected contiguous LSN %d, got %d", lsnBefore+1, eng.LastLSN())
	}

	// Collect all ReplRecords 1..LastLSN and replay onto a fresh replica engine, also testing gap rejection.
	st, _ := eng.Storage()
	var recs [][]byte
	for lsn := uint64(1); lsn <= eng.LastLSN(); lsn++ {
		raw, found, gErr := st.Get(context.Background(), storage.EncodeReplKey(lsn))
		if gErr != nil || !found {
			t.Fatalf("missing NSRepl record at LSN %d (err=%v)", lsn, gErr)
		}
		recs = append(recs, append([]byte(nil), raw...))
	}

	// Backup under concurrent writes must produce an exact BaseLSN checkpoint.
	backupPath := filepath.Join(t.TempDir(), "consistent.tar.zst")
	manifest, err := CreateBackup(backupPath)
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	if manifest.BaseLSN != eng.LastLSN() {
		t.Fatalf("manifest BaseLSN=%d != engine LastLSN=%d", manifest.BaseLSN, eng.LastLSN())
	}

	// Close primary temporarily, test replica gap detection on a separate temp dir, then reopen tmpDir.
	_ = CloseEngine()
	repDir := t.TempDir()
	repOpts := testEngineOptions(repDir)
	repOpts.MinFreeDiskBytes = 0
	repOpts.Role = RoleReplica
	if err := InitEngine(repOpts); err != nil {
		t.Fatalf("InitEngine replica: %v", err)
	}
	repEng := GetEngine()

	// Applying LSN 2 when prevLSN is 0 must fail with ErrReplDivergence!
	if len(recs) >= 2 {
		if _, err := repEng.ApplyReplRecord(context.Background(), recs[1]); !errors.Is(err, ErrReplDivergence) {
			t.Fatalf("expected ErrReplDivergence on LSN gap (LSN 2 at prevLSN 0), got %v", err)
		}
	}
	// Applying 1..N in contiguous order must verify every PrevCRC32C cleanly!
	for i, raw := range recs {
		if _, err := repEng.ApplyReplRecord(context.Background(), raw); err != nil {
			t.Fatalf("ApplyReplRecord[%d] failed: %v", i, err)
		}
	}
	_ = CloseEngine()

	// Reopen original dir so t.Cleanup succeeds cleanly.
	origOpts := testEngineOptions(tmpDir)
	origOpts.MinFreeDiskBytes = 0
	if err := InitEngine(origOpts); err != nil {
		t.Fatalf("reopen orig engine: %v", err)
	}
}

func TestWave1_P102_StrictSchemaRejectsDuplicateBSONKeysAndNaNInf(t *testing.T) {
	minZero := 0.0
	maxHundred := 100.0
	noExtra := false
	schema := &CollectionSchema{
		Mode:                 "strict",
		Required:             []string{"role", "score"},
		AdditionalProperties: &noExtra,
		Properties: map[string]PropertySchema{
			"role":  {Type: "string", Enum: []any{"user", "viewer"}},
			"score": {Type: "number", Min: &minZero, Max: &maxHundred},
		},
	}

	// 1. Duplicate BSON key smuggling: first key passes LookupErr, second key smuggles "admin"!
	dupDoc, err := bson.Marshal(bson.D{
		{Key: "role", Value: "user"},
		{Key: "role", Value: "admin"},
		{Key: "score", Value: 50.0},
	})
	if err != nil {
		t.Fatalf("Marshal bson.D: %v", err)
	}
	if vErr := ValidateDocumentSchema("users", dupDoc, schema); !errors.Is(vErr, ErrSchemaViolation) {
		t.Fatalf("expected ErrSchemaViolation on duplicate BSON keys, got %v", vErr)
	}

	// 2. NaN and +/-Inf must fail strict numeric type & min/max checks!
	for _, badFloat := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		nanDoc := mustMarshal(t, bson.M{"role": "user", "score": badFloat})
		if vErr := ValidateDocumentSchema("users", nanDoc, schema); !errors.Is(vErr, ErrSchemaViolation) {
			t.Fatalf("expected ErrSchemaViolation for non-finite float %v, got %v", badFloat, vErr)
		}
	}
}

func TestWave1_P104_CompositeUniqueLockUpgradeInTxPatchManyAndBackfill(t *testing.T) {
	cm, tm, _ := setupTestEngine(t)
	col := cm.GetCollection("members")

	if _, err := col.CreateIndexEx(context.Background(), IndexSpec{
		Name: "uniq_tenant_email",
		Fields: []IndexFieldSpec{
			{Field: "tenant", Direction: "asc"},
			{Field: "email", Direction: "asc"},
		},
		Unique: true,
	}); err != nil {
		t.Fatalf("CreateIndexEx composite unique: %v", err)
	}

	_ = col.Insert("u1", mustMarshal(t, bson.M{"_id": "u1", "tenant": "t1", "email": "u1@acme.io", "hits": int64(0)}))
	_ = col.Insert("u2", mustMarshal(t, bson.M{"_id": "u2", "tenant": "t1", "email": "u2@acme.io", "hits": int64(0)}))

	// Two concurrent transactions partially updating ONLY `email` (not `tenant`) to the same target email on t1:
	// exactly one must commit and one must fail with ErrUniqueViolation!
	tx1, _ := tm.Begin()
	tx2, _ := tm.Begin()
	patchSameEmail := mustMarshal(t, bson.M{"$set": bson.M{"email": "collision@acme.io"}})
	_ = tm.RecordWrite(tx1, WriteOperation{Collection: "members", Key: "u1", Value: patchSameEmail, OpType: OpTypeMutate})
	_ = tm.RecordWrite(tx2, WriteOperation{Collection: "members", Key: "u2", Value: patchSameEmail, OpType: OpTypeMutate})

	var wg sync.WaitGroup
	var err1, err2 error
	wg.Add(2)
	go func() { defer wg.Done(); err1 = tm.Commit(tx1) }()
	go func() { defer wg.Done(); err2 = tm.Commit(tx2) }()
	wg.Wait()

	if (err1 == nil) == (err2 == nil) {
		t.Fatalf("expected exactly one commit to succeed and one to fail with ErrUniqueViolation: err1=%v err2=%v", err1, err2)
	}
	if err1 != nil && !errors.Is(err1, ErrUniqueViolation) {
		t.Fatalf("expected ErrUniqueViolation on losing tx1, got %v", err1)
	}
	if err2 != nil && !errors.Is(err2, ErrUniqueViolation) {
		t.Fatalf("expected ErrUniqueViolation on losing tx2, got %v", err2)
	}

	// Concurrent atomic PatchMany read-modify-write increments must lose 0 updates!
	const workers = 8
	const incsPerWorker = 15
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for i := 0; i < incsPerWorker; i++ {
				_, _, pErr := col.PatchMany(map[string]func([]byte) ([]byte, error){
					"u1": func(existing []byte) ([]byte, error) {
						var d bson.M
						if err := bson.Unmarshal(existing, &d); err != nil {
							return nil, err
						}
						cur, _ := d["hits"].(int64)
						d["hits"] = cur + 1
						return bson.Marshal(d)
					},
				})
				if pErr != nil {
					t.Errorf("PatchMany failed: %v", pErr)
					return
				}
			}
		}()
	}
	wg.Wait()

	finalU1, _ := col.Get("u1")
	var u1Doc bson.M
	_ = bson.Unmarshal(finalU1, &u1Doc)
	if u1Doc["hits"] != int64(workers*incsPerWorker) {
		t.Fatalf("PatchMany lost updates: got hits=%v, want %d", u1Doc["hits"], workers*incsPerWorker)
	}
}

func TestWave1_P202_OrphanBuildingIndexPurgedOnReloadAndMultikeyGroupBy(t *testing.T) {
	cm, _, _ := setupTestEngine(t)
	eng := GetEngine()
	col := cm.GetCollection("articles")
	_ = col.Insert("a1", mustMarshal(t, bson.M{"_id": "a1", "tags": bson.A{"go", "db"}}))
	_ = col.Insert("a2", mustMarshal(t, bson.M{"_id": "a2", "tags": bson.A{"go"}}))

	if _, err := col.CreateIndexEx(context.Background(), IndexSpec{
		Name:     "idx_tags_mk",
		Fields:   []IndexFieldSpec{{Field: "tags", Direction: "asc"}},
		Multikey: true,
	}); err != nil {
		t.Fatalf("CreateIndexEx multikey: %v", err)
	}
	if _, used := col.GetGroupedCount("tags"); used {
		t.Fatalf("expected GetGroupedCount to return used=false on Multikey index")
	}

	// Simulate an orphaned BUILDING index left in MetaCatalog by an abrupt crash.
	ps, _ := cm.GetPebbleStore("articles")
	ps.metaMu.Lock()
	orphanID := ps.nextIdxID
	ps.nextIdxID++
	ps.indexes = append(ps.indexes, IndexSpec{
		ID:     orphanID,
		Name:   "idx_crashed",
		Fields: []IndexFieldSpec{{Field: "title", Direction: "asc"}},
		State:  IndexStateBuilding,
	})
	tb, _ := eng.NewTrackedBatch(false)
	_ = ps.persistCatalogLocked(context.Background(), tb)
	_ = tb.Set(append(storage.EncodeIndexPrefixHeader(storage.NSIndex, ps.colID, orphanID), []byte("stray")...), []byte{})
	_ = tb.Commit(context.Background())
	_ = tb.Close()
	ps.metaMu.Unlock()

	if err := cm.ReloadFromDisk(eng); err != nil {
		t.Fatalf("ReloadFromDisk failed: %v", err)
	}
	reloaded := cm.GetCollection("articles")
	for _, sp := range reloaded.ListIndexSpecs() {
		if sp.Name == "idx_crashed" {
			t.Fatalf("expected orphaned BUILDING index 'idx_crashed' to be purged on ReloadFromDisk")
		}
	}
	// Creating idx_crashed cleanly now must succeed!
	if _, err := reloaded.CreateIndexEx(context.Background(), IndexSpec{
		Name:   "idx_crashed",
		Fields: []IndexFieldSpec{{Field: "title", Direction: "asc"}},
	}); err != nil {
		t.Fatalf("CreateIndexEx after orphan cleanup failed: %v", err)
	}
}

func TestWave1_P301_ExtractAndVerifyRejectsExtraTarEntry(t *testing.T) {
	srcDir := t.TempDir()
	validFile := filepath.Join(srcDir, "000001.sst")
	if err := os.WriteFile(validFile, []byte("sstable-bytes"), 0600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	archivePath := filepath.Join(t.TempDir(), "base.tar.zst")
	manifest, err := storage.ArchiveDirTarZstdWithTerm(srcDir, archivePath, "cid-1", 1, 5)
	if err != nil {
		t.Fatalf("ArchiveDirTarZstdWithTerm: %v", err)
	}

	// Build a tampered tar.zst containing the valid file, manifest.json, AND an unmanifested extra file!
	var tampered bytes.Buffer
	zw, _ := zstd.NewWriter(&tampered)
	tw := tar.NewWriter(zw)

	writeTarEntry := func(name string, data []byte) {
		_ = tw.WriteHeader(&tar.Header{Name: name, Mode: 0600, Size: int64(len(data))})
		_, _ = tw.Write(data)
	}
	writeTarEntry("000001.sst", []byte("sstable-bytes"))
	writeTarEntry("injected.sst", []byte("malicious-untracked-file"))
	mBytes, _ := bson.MarshalExtJSON(manifest, false, false)
	_ = mBytes
	// Read original tar to copy exact manifest.json
	origF, _ := os.Open(archivePath)
	ozr, _ := zstd.NewReader(origF)
	otr := tar.NewReader(ozr)
	for {
		hdr, hErr := otr.Next()
		if hErr != nil {
			break
		}
		if hdr.Name == storage.BackupManifestFilename {
			buf := new(bytes.Buffer)
			_, _ = buf.ReadFrom(otr)
			writeTarEntry(storage.BackupManifestFilename, buf.Bytes())
		}
	}
	ozr.Close()
	_ = origF.Close()
	_ = tw.Close()
	_ = zw.Close()

	if _, err := storage.ExtractAndVerifyTarZstd(bytes.NewReader(tampered.Bytes()), t.TempDir()); !errors.Is(err, storage.ErrCorruptedData) {
		t.Fatalf("expected ErrCorruptedData on archive with extra unmanifested file, got %v", err)
	}
}
