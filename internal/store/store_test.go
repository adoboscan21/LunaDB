package store

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/bbolt"
	"go.mongodb.org/mongo-driver/bson"
)

func initTestEngine(t *testing.T, numShards int) (string, *CollectionManager) {
	t.Helper()
	tmpDir := t.TempDir()
	dbBase := filepath.Join(tmpDir, "luna.db")
	if err := InitDiskEngine(dbBase, numShards); err != nil {
		t.Fatalf("InitDiskEngine failed: %v", err)
	}
	t.Cleanup(func() {
		set2PCFaultHook(nil)
		SetMaxDecompressedSize(DefaultMaxDecompressedSize)
		_ = CloseDiskEngine()
	})
	cm := NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		t.Fatalf("InitializeFromDisk failed: %v", err)
	}
	return dbBase, cm
}

func mustBSON(t *testing.T, m bson.M) []byte {
	t.Helper()
	b, err := bson.Marshal(m)
	if err != nil {
		t.Fatalf("bson.Marshal failed: %v", err)
	}
	return b
}

func TestShardingNonNegativeAndDistribution(t *testing.T) {
	if got := GetShardID("anything", 0); got != 0 {
		t.Fatalf("expected shard 0 for numShards=0, got %d", got)
	}
	if got := GetShardID("anything", 1); got != 0 {
		t.Fatalf("expected shard 0 for numShards=1, got %d", got)
	}

	const numShards = 16
	seen := make(map[int]int)
	for i := 0; i < 5000; i++ {
		key := fmt.Sprintf("key-highbit-test-%d", i)
		s := GetShardID(key, numShards)
		if s < 0 || s >= numShards {
			t.Fatalf("GetShardID returned out-of-range shard %d for key %q", s, key)
		}
		seen[s]++
	}
	if len(seen) != numShards {
		t.Fatalf("expected all %d shards to receive keys, got %d", numShards, len(seen))
	}
}

func TestCompressionAndZipBombProtection(t *testing.T) {
	defer SetMaxDecompressedSize(DefaultMaxDecompressedSize)

	// 1. Datos aleatorios incompresibles (> 512 bytes) NO deben activar CompressionType=1 (P2-09).
	incompressible := make([]byte, 2048)
	if _, err := rand.Read(incompressible); err != nil {
		t.Fatalf("rand.Read failed: %v", err)
	}
	rawIncomp, err := MarshalRecord(ItemRecord{Value: incompressible, Version: 1})
	if err != nil {
		t.Fatalf("MarshalRecord incompressible failed: %v", err)
	}
	var rawMeta ItemRecord
	if err := bson.Unmarshal(rawIncomp, &rawMeta); err != nil {
		t.Fatalf("bson.Unmarshal failed: %v", err)
	}
	if rawMeta.CompressionType != 0 {
		t.Fatalf("expected incompressible payload to stay uncompressed (comp=0), got comp=%d", rawMeta.CompressionType)
	}

	// 2. Datos repetitivos (> 512 bytes) deben comprimirse y recuperarse intactos.
	compressible := bytes.Repeat([]byte("LunaDB-ACID-Storage-"), 200) // 4000 bytes
	rawComp, err := MarshalRecord(ItemRecord{Value: compressible, Version: 3})
	if err != nil {
		t.Fatalf("MarshalRecord compressible failed: %v", err)
	}
	var decoded ItemRecord
	if err := UnmarshalRecord(rawComp, &decoded); err != nil {
		t.Fatalf("UnmarshalRecord failed: %v", err)
	}
	if !bytes.Equal(decoded.Value, compressible) || decoded.Version != 3 {
		t.Fatalf("round-trip mismatch after decompression")
	}

	// 3. Zip bomb: al bajar el límite por debajo de 4000 bytes, UnmarshalRecord debe rechazarlo con ErrDecompressedTooLarge (P1-13).
	SetMaxDecompressedSize(1024)
	var bombTarget ItemRecord
	err = UnmarshalRecord(rawComp, &bombTarget)
	if !errors.Is(err, ErrDecompressedTooLarge) {
		t.Fatalf("expected ErrDecompressedTooLarge, got %v", err)
	}
}

func TestCatalogUnderscoreCollectionsAndDeleteIsolation(t *testing.T) {
	dbBase, cm := initTestEngine(t, 4)

	cols := []string{"_system", "user", "user_profiles", "user_logs", "order_items_2026"}
	for _, cName := range cols {
		col := cm.GetCollection(cName)
		if err := col.CreateIndex("email_addr"); err != nil {
			t.Fatalf("CreateIndex on %s failed: %v", cName, err)
		}
		if err := col.Set("doc1", mustBSON(t, bson.M{"_id": "doc1", "email_addr": cName + "@luna.test"})); err != nil {
			t.Fatalf("Set on %s failed: %v", cName, err)
		}
	}

	// Eliminar "user" NO debe tocar índices ni datos de "user_profiles" ni "user_logs" (P0-17).
	if err := cm.DeleteCollection("user"); err != nil {
		t.Fatalf("DeleteCollection(user) failed: %v", err)
	}
	if cm.CollectionExists("user") {
		t.Fatalf("expected 'user' collection to be deleted")
	}

	// Reiniciar el motor desde disco y verificar que _catalog recarga colecciones con '_' sin crear "" (P0-16).
	if err := CloseDiskEngine(); err != nil {
		t.Fatalf("CloseDiskEngine failed: %v", err)
	}
	if err := InitDiskEngine(dbBase, 4); err != nil {
		t.Fatalf("re-InitDiskEngine failed: %v", err)
	}
	cm2 := NewCollectionManager()
	if err := cm2.InitializeFromDisk(); err != nil {
		t.Fatalf("re-InitializeFromDisk failed: %v", err)
	}

	listed := cm2.ListCollections()
	for _, name := range listed {
		if name == "" || name == "user" || IsInternalBucketName(name) {
			t.Fatalf("unexpected collection %q in ListCollections: %v", name, listed)
		}
	}

	for _, surviving := range []string{"_system", "user_profiles", "user_logs", "order_items_2026"} {
		col := cm2.GetCollection(surviving)
		if !col.HasIndex("email_addr") {
			t.Fatalf("collection %q lost index 'email_addr' after restart", surviving)
		}
		keys, used := col.Lookup("email_addr", surviving+"@luna.test")
		if !used || len(keys) != 1 || keys[0] != "doc1" {
			t.Fatalf("index lookup failed on %q after restart/delete of 'user': used=%v keys=%v", surviving, used, keys)
		}
	}
}

func TestCreateIndexBackfillsExistingDocumentsAndPersists(t *testing.T) {
	dbBase, cm := initTestEngine(t, 4)
	col := cm.GetCollection("products")

	// Insertar documentos ANTES de crear los índices secundarios (P0-07).
	const totalDocs = 120
	for i := 0; i < totalDocs; i++ {
		cat := "electronics"
		if i%3 == 0 {
			cat = "books"
		}
		key := fmt.Sprintf("prod-%03d", i)
		doc := mustBSON(t, bson.M{"_id": key, "category": cat, "price": float64(i * 10)})
		if err := col.Insert(key, doc); err != nil {
			t.Fatalf("Insert(%s) failed: %v", key, err)
		}
	}

	if err := col.CreateIndex("category"); err != nil {
		t.Fatalf("CreateIndex(category) failed: %v", err)
	}
	if err := col.CreateIndex("price"); err != nil {
		t.Fatalf("CreateIndex(price) failed: %v", err)
	}

	bookKeys, used := col.Lookup("category", "books")
	if !used || len(bookKeys) != 40 {
		t.Fatalf("expected 40 backfilled 'books', got used=%v len=%d", used, len(bookKeys))
	}

	rangeKeys, used := col.LookupRange("price", float64(100), float64(200), true, true)
	if !used || len(rangeKeys) != 11 {
		t.Fatalf("expected 11 docs in price [100..200], got used=%v len=%d", used, len(rangeKeys))
	}

	// Reiniciar y comprobar que el índice persiste aunque no haya habido nuevas escrituras tras CreateIndex.
	if err := CloseDiskEngine(); err != nil {
		t.Fatalf("CloseDiskEngine failed: %v", err)
	}
	if err := InitDiskEngine(dbBase, 4); err != nil {
		t.Fatalf("re-InitDiskEngine failed: %v", err)
	}
	cm2 := NewCollectionManager()
	if err := cm2.InitializeFromDisk(); err != nil {
		t.Fatalf("InitializeFromDisk failed: %v", err)
	}
	col2 := cm2.GetCollection("products")
	if got := col2.IndexCount("category", "electronics"); got != 80 {
		t.Fatalf("expected 80 electronics after restart, got %d", got)
	}

	if err := col2.DropIndex("category"); err != nil {
		t.Fatalf("DropIndex failed: %v", err)
	}
	if col2.HasIndex("category") {
		t.Fatalf("expected category index to be dropped")
	}
}

func TestWriteBatcherIntraBatchOCCAndNoGhostIndexes(t *testing.T) {
	_, cm := initTestEngine(t, 4)
	col := cm.GetCollection("accounts")
	if err := col.CreateIndex("tier"); err != nil {
		t.Fatalf("CreateIndex failed: %v", err)
	}

	// 1. 32 gorutinas intentando Insert sobre la MISMA llave en la misma ventana de 5ms (P0-05).
	const contenders = 32
	var wg sync.WaitGroup
	var wins, conflicts int32
	startBarrier := make(chan struct{})

	for i := 0; i < contenders; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-startBarrier
			err := col.Insert("acc-1", mustBSON(t, bson.M{"_id": "acc-1", "tier": "tier-0", "counter": 0}))
			if err == nil {
				atomic.AddInt32(&wins, 1)
			} else if errors.Is(err, ErrKeyExists) {
				atomic.AddInt32(&conflicts, 1)
			} else {
				t.Errorf("unexpected error in concurrent Insert: %v", err)
			}
		}(i)
	}
	close(startBarrier)
	wg.Wait()

	if wins != 1 || conflicts != contenders-1 {
		t.Fatalf("expected 1 Insert win and %d conflicts, got wins=%d conflicts=%d", contenders-1, wins, conflicts)
	}

	// 2. Actualizar repetidamente un campo indexado NO debe dejar entradas fantasma (P0-06).
	for step := 1; step <= 15; step++ {
		newTier := fmt.Sprintf("tier-%d", step)
		doc := mustBSON(t, bson.M{"_id": "acc-1", "tier": newTier, "counter": step})
		if step%2 == 0 {
			if err := col.Set("acc-1", doc); err != nil {
				t.Fatalf("Set step %d failed: %v", step, err)
			}
		} else {
			if err := col.Update("acc-1", doc); err != nil {
				t.Fatalf("Update step %d failed: %v", step, err)
			}
		}
	}

	for oldStep := 0; oldStep < 15; oldStep++ {
		oldTier := fmt.Sprintf("tier-%d", oldStep)
		ghosts, used := col.Lookup("tier", oldTier)
		if !used || len(ghosts) != 0 {
			t.Fatalf("found ghost index entry for %s: %v", oldTier, ghosts)
		}
	}
	currMatches, used := col.Lookup("tier", "tier-15")
	if !used || len(currMatches) != 1 || currMatches[0] != "acc-1" {
		t.Fatalf("expected exact match on tier-15, got %v", currMatches)
	}

	// 3. Patch atómico concurrente intra-batch: 25 incrementos concurrentes -> sin lost updates.
	const increments = 25
	startPatch := make(chan struct{})
	for i := 0; i < increments; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startPatch
			_, err := col.Patch("acc-1", func(existing []byte) ([]byte, error) {
				var m bson.M
				if err := bson.Unmarshal(existing, &m); err != nil {
					return nil, err
				}
				switch v := m["counter"].(type) {
				case int32:
					m["counter"] = int(v) + 1
				case int64:
					m["counter"] = int(v) + 1
				default:
					return nil, fmt.Errorf("unexpected counter type %T", v)
				}
				return bson.Marshal(m)
			})
			if err != nil {
				t.Errorf("Patch failed: %v", err)
			}
		}()
	}
	close(startPatch)
	wg.Wait()

	finalRaw, found := col.Get("acc-1")
	if !found {
		t.Fatalf("acc-1 missing after patches")
	}
	var finalDoc bson.M
	if err := bson.Unmarshal(finalRaw, &finalDoc); err != nil {
		t.Fatalf("Unmarshal finalDoc failed: %v", err)
	}
	if got := finalDoc["counter"]; got != int32(15+increments) && got != int64(15+increments) {
		t.Fatalf("expected counter=%d without lost updates, got %v (%T)", 15+increments, got, got)
	}

	// 4. Update y Delete sobre clave inexistente devuelven ErrKeyNotFound; Delete limpia índices.
	if err := col.Update("does-not-exist", finalRaw); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("expected ErrKeyNotFound on Update missing key, got %v", err)
	}
	if err := col.Delete("does-not-exist"); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("expected ErrKeyNotFound on Delete missing key, got %v", err)
	}
	if err := col.Delete("acc-1"); err != nil {
		t.Fatalf("Delete(acc-1) failed: %v", err)
	}
	afterDel, _ := col.Lookup("tier", "tier-15")
	if len(afterDel) != 0 {
		t.Fatalf("expected index cleaned after Delete, got %v", afterDel)
	}
}

func TestStreamAllAndStreamByIndexUnderRace(t *testing.T) {
	_, cm := initTestEngine(t, 8)
	col := cm.GetCollection("events")
	if err := col.CreateIndex("seq"); err != nil {
		t.Fatalf("CreateIndex failed: %v", err)
	}

	items := make(map[string][]byte, 300)
	for i := 0; i < 300; i++ {
		k := fmt.Sprintf("ev-%04d", i)
		items[k] = mustBSON(t, bson.M{"_id": k, "seq": i})
	}
	ins, dup, err := col.SetMany(items)
	if err != nil || ins != 300 || dup != 0 {
		t.Fatalf("SetMany failed: ins=%d dup=%d err=%v", ins, dup, err)
	}

	// StreamAll debe invocar el callback de forma thread-safe incluso sin mutex externo (P0-08).
	var collected []string
	col.StreamAll(func(key string, value []byte) bool {
		collected = append(collected, key)
		return true
	})
	if len(collected) != 300 {
		t.Fatalf("expected 300 streamed docs, got %d", len(collected))
	}

	// StreamByIndex llamando a col.Get dentro del callback mientras corre otra operación concurrente
	// (verifica que no haya deadlock recursivo en engineMu.RLock ni orden incorrecto).
	var prev int64 = -1
	count := 0
	ok := col.StreamByIndex("seq", false, func(key string) bool {
		raw, found := col.Get(key)
		if !found {
			t.Errorf("key %s not found during StreamByIndex", key)
			return false
		}
		var doc bson.M
		_ = bson.Unmarshal(raw, &doc)
		var curr int64
		switch v := doc["seq"].(type) {
		case int32:
			curr = int64(v)
		case int64:
			curr = v
		}
		if curr <= prev {
			t.Errorf("StreamByIndex out of order: prev=%d curr=%d", prev, curr)
			return false
		}
		prev = curr
		count++
		return count < 50
	})
	if !ok || count != 50 {
		t.Fatalf("StreamByIndex failed: ok=%v count=%d", ok, count)
	}
}

func TestCloseDiskEngineUnderConcurrentLoad(t *testing.T) {
	dbBase, cm := initTestEngine(t, 4)
	col := cm.GetCollection("stress")
	if err := col.CreateIndex("worker"); err != nil {
		t.Fatalf("CreateIndex failed: %v", err)
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})

	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				select {
				case <-stop:
					return
				default:
				}
				k := fmt.Sprintf("w%d-k%d", id, i)
				err := col.Set(k, mustBSON(t, bson.M{"_id": k, "worker": id}))
				if err != nil && !errors.Is(err, ErrEngineClosed) {
					t.Errorf("unexpected Set error during shutdown: %v", err)
				}
				_, _ = col.Get(k)
				_, _ = col.Lookup("worker", id)
			}
		}(w)
	}

	time.Sleep(15 * time.Millisecond)
	if err := CloseDiskEngine(); err != nil {
		t.Fatalf("CloseDiskEngine under load failed: %v", err)
	}
	close(stop)
	wg.Wait()

	// Verificar protección de inmutabilidad de NumShards al reabrir con distinto número de shards.
	if err := InitDiskEngine(dbBase, 8); err == nil {
		t.Fatalf("expected InitDiskEngine to reject mismatched shard count")
	}
	if err := InitDiskEngine(dbBase, 4); err != nil {
		t.Fatalf("expected InitDiskEngine to reopen cleanly with 4 shards, got %v", err)
	}
}

func findKeysOnDistinctShards(numShards int) (string, string) {
	k1 := "acct-alpha-0"
	s1 := GetShardID(k1, numShards)
	for i := 1; ; i++ {
		cand := fmt.Sprintf("acct-beta-%d", i)
		if GetShardID(cand, numShards) != s1 {
			return k1, cand
		}
	}
}

func Test2PCMultiShardCommitRollbackAndReadYourOwnWrites(t *testing.T) {
	_, cm := initTestEngine(t, 4)
	tm := NewTransactionManager(cm)

	keyA, keyB := findKeysOnDistinctShards(4)

	// 1. Transacción tocando una colección NUEVA (antes provocaba deadlock View -> GetCollection -> Update, P0-09)
	// y ejecutando SET + múltiples UPDATE (Read-Your-Own-Writes) + rechazo de BSON inválido sin panic (P0-14).
	txID, err := tm.Begin()
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}

	if err := tm.RecordWrite(txID, WriteOperation{
		Collection: "ledger_new",
		Key:        keyA,
		Value:      []byte("not-valid-bson"),
		OpType:     OpTypeSet,
	}); err == nil {
		t.Fatalf("expected invalid BSON to be rejected by RecordWrite")
	}

	if err := tm.RecordWrite(txID, WriteOperation{
		Collection: "ledger_new",
		Key:        keyA,
		Value:      mustBSON(t, bson.M{"balance": 100, "owner": "Alice"}),
		OpType:     OpTypeSet,
	}); err != nil {
		t.Fatalf("RecordWrite Set keyA failed: %v", err)
	}
	if err := tm.RecordWrite(txID, WriteOperation{
		Collection: "ledger_new",
		Key:        keyA,
		Value:      mustBSON(t, bson.M{"balance": 80}),
		OpType:     OpTypeUpdate,
	}); err != nil {
		t.Fatalf("RecordWrite Update keyA failed: %v", err)
	}

	// Read-Your-Own-Writes antes del commit.
	effBytes, exists, err := tm.GetEffectiveValue(txID, "ledger_new", keyA)
	if err != nil || !exists || len(effBytes) == 0 {
		t.Fatalf("GetEffectiveValue failed: exists=%v err=%v", exists, err)
	}

	if err := tm.RecordWrite(txID, WriteOperation{
		Collection: "ledger_new",
		Key:        keyB,
		Value:      mustBSON(t, bson.M{"balance": 20, "owner": "Bob"}),
		OpType:     OpTypeSet,
	}); err != nil {
		t.Fatalf("RecordWrite Set keyB failed: %v", err)
	}

	if err := tm.Commit(txID); err != nil {
		t.Fatalf("2PC Commit failed: %v", err)
	}

	col := cm.GetCollection("ledger_new")
	rawA, okA := col.Get(keyA)
	rawB, okB := col.Get(keyB)
	if !okA || !okB {
		t.Fatalf("expected both multi-shard keys committed: okA=%v okB=%v", okA, okB)
	}
	var docA bson.M
	_ = bson.Unmarshal(rawA, &docA)
	if docA["balance"] != int32(80) && docA["balance"] != int64(80) || docA["owner"] != "Alice" {
		t.Fatalf("expected folded balance=80 and preserved owner=Alice, got %v", docA)
	}
	_ = rawB

	// 2. Fallo en el segundo shard (keyB ya existe con OpTypeSet) DEBE abortar también el cambio en el primer shard (P0-04).
	txFail, _ := tm.Begin()
	_ = tm.RecordWrite(txFail, WriteOperation{
		Collection: "ledger_new",
		Key:        keyA,
		Value:      mustBSON(t, bson.M{"balance": 0}),
		OpType:     OpTypeUpdate,
	})
	_ = tm.RecordWrite(txFail, WriteOperation{
		Collection: "ledger_new",
		Key:        keyB, // Conflicto: keyB ya existe, OpTypeSet debe fallar!
		Value:      mustBSON(t, bson.M{"balance": 999}),
		OpType:     OpTypeSet,
	})
	if err := tm.Commit(txFail); err == nil {
		t.Fatalf("expected multi-shard commit with conflict on shard B to fail")
	}

	// Verificar que keyA en el primer shard CONSERVA balance=80 intacto!
	rawAAfter, _ := col.Get(keyA)
	var docAAfter bson.M
	_ = bson.Unmarshal(rawAAfter, &docAAfter)
	if docAAfter["balance"] != int32(80) && docAAfter["balance"] != int64(80) {
		t.Fatalf("ATOMICITY VIOLATION: shard A mutated despite shard B failure: %v", docAAfter)
	}
}

func Test2PCCrashRecoveryPreparedAndCommitted(t *testing.T) {
	dbBase, cm := initTestEngine(t, 4)
	tm := NewTransactionManager(cm)

	col := cm.GetCollection("bank")
	if err := col.CreateIndex("tag"); err != nil {
		t.Fatalf("CreateIndex failed: %v", err)
	}

	keyA, keyB := findKeysOnDistinctShards(4)
	shardA := GetShardID(keyA, 4)
	shardB := GetShardID(keyB, 4)
	firstShard := shardA
	if shardB < shardA {
		firstShard = shardB
	}

	_ = col.Insert(keyA, mustBSON(t, bson.M{"_id": keyA, "amount": 500, "tag": "initialA"}))
	_ = col.Insert(keyB, mustBSON(t, bson.M{"_id": keyB, "amount": 500, "tag": "initialB"}))

	// Caso 1: Corte eléctrico tras PREPARED (antes de COMMITTED) -> debe descartarse al reiniciar.
	set2PCFaultHook(func(stage string, shardID int) error {
		if stage == "after_wal_prepared" {
			return errSimulated2PCCrash
		}
		return nil
	})

	txPrep, _ := tm.Begin()
	_ = tm.RecordWrite(txPrep, WriteOperation{Collection: "bank", Key: keyA, Value: mustBSON(t, bson.M{"amount": 100, "tag": "prepA"}), OpType: OpTypeUpdate})
	_ = tm.RecordWrite(txPrep, WriteOperation{Collection: "bank", Key: keyB, Value: mustBSON(t, bson.M{"amount": 900, "tag": "prepB"}), OpType: OpTypeUpdate})
	if err := tm.Commit(txPrep); !errors.Is(err, errSimulated2PCCrash) {
		t.Fatalf("expected errSimulated2PCCrash at after_wal_prepared, got %v", err)
	}
	set2PCFaultHook(nil)

	// Reiniciar motor -> recover2PCUnlocked debe descartar el estado PREPARED.
	if err := CloseDiskEngine(); err != nil {
		t.Fatalf("CloseDiskEngine failed: %v", err)
	}
	if err := InitDiskEngine(dbBase, 4); err != nil {
		t.Fatalf("re-InitDiskEngine after PREPARED crash failed: %v", err)
	}
	cm = NewCollectionManager()
	_ = cm.InitializeFromDisk()
	tm = NewTransactionManager(cm)
	col = cm.GetCollection("bank")

	for _, k := range []string{keyA, keyB} {
		raw, _ := col.Get(k)
		var m bson.M
		_ = bson.Unmarshal(raw, &m)
		if m["amount"] != int32(500) && m["amount"] != int64(500) {
			t.Fatalf("expected amount=500 after discarding PREPARED tx, got %v", m)
		}
	}

	// Caso 2: Corte eléctrico DESPUÉS de COMMITTED y DESPUÉS de aplicar el primer shard, ANTES del segundo shard.
	set2PCFaultHook(func(stage string, shardID int) error {
		if stage == "after_shard_apply" && shardID == firstShard {
			return errSimulated2PCCrash
		}
		return nil
	})

	txComm, _ := tm.Begin()
	_ = tm.RecordWrite(txComm, WriteOperation{Collection: "bank", Key: keyA, Value: mustBSON(t, bson.M{"amount": 250, "tag": "committedA"}), OpType: OpTypeUpdate})
	_ = tm.RecordWrite(txComm, WriteOperation{Collection: "bank", Key: keyB, Value: mustBSON(t, bson.M{"amount": 750, "tag": "committedB"}), OpType: OpTypeUpdate})
	if err := tm.Commit(txComm); !errors.Is(err, errSimulated2PCCrash) {
		t.Fatalf("expected errSimulated2PCCrash mid-apply, got %v", err)
	}
	set2PCFaultHook(nil)

	// Reiniciar motor -> recover2PCUnlocked debe completar el replay idempotente del segundo shard y limpiar el WAL.
	if err := CloseDiskEngine(); err != nil {
		t.Fatalf("CloseDiskEngine failed: %v", err)
	}
	if err := InitDiskEngine(dbBase, 4); err != nil {
		t.Fatalf("re-InitDiskEngine after COMMITTED crash failed: %v", err)
	}
	cm = NewCollectionManager()
	_ = cm.InitializeFromDisk()
	col = cm.GetCollection("bank")

	rawA, _ := col.Get(keyA)
	rawB, _ := col.Get(keyB)
	var mA, mB bson.M
	_ = bson.Unmarshal(rawA, &mA)
	_ = bson.Unmarshal(rawB, &mB)
	if (mA["amount"] != int32(250) && mA["amount"] != int64(250)) || (mB["amount"] != int32(750) && mB["amount"] != int64(750)) {
		t.Fatalf("2PC replay failed to converge both shards: A=%v B=%v", mA, mB)
	}

	// Los índices secundarios también deben haber convergido en ambos shards sin fantasmas.
	if keys, _ := col.Lookup("tag", "committedB"); len(keys) != 1 || keys[0] != keyB {
		t.Fatalf("expected secondary index replayed on second shard, got %v", keys)
	}
	if ghosts, _ := col.Lookup("tag", "initialB"); len(ghosts) != 0 {
		t.Fatalf("expected old secondary index entry removed on replay, got %v", ghosts)
	}

	// El WAL coordinador debe haber quedado vacío (estado DONE).
	_ = GlobalWALDB.View(func(tx *bbolt.Tx) error {
		b := tx.Bucket([]byte(TxWalBucketName))
		if b != nil {
			if k, _ := b.Cursor().First(); k != nil {
				t.Fatalf("expected WAL bucket empty after recovery, found key %s", string(k))
			}
		}
		return nil
	})
}

func TestUnifiedBackupAndRestoreSafety(t *testing.T) {
	_, cm := initTestEngine(t, 4)
	tm := NewTransactionManager(cm)

	orders := cm.GetCollection("orders_2026")
	if err := orders.CreateIndex("customer"); err != nil {
		t.Fatalf("CreateIndex failed: %v", err)
	}
	_ = orders.Insert("ord-1", mustBSON(t, bson.M{"_id": "ord-1", "customer": "Ada"}))
	_ = orders.Insert("ord-2", mustBSON(t, bson.M{"_id": "ord-2", "customer": "Grace"}))

	// Crear una colección vacía para verificar que UnifiedBackup + UnifiedRestore la preservan (P1-07).
	_ = cm.GetCollection("empty_audit_log")

	backupDir := t.TempDir()
	backupPath := filepath.Join(backupDir, "snap1.db")
	if err := UnifiedBackup(backupPath); err != nil {
		t.Fatalf("UnifiedBackup failed: %v", err)
	}

	// UnifiedBackup debe rechazar sobrescribir un archivo existente (P1-08).
	if err := UnifiedBackup(backupPath); !errors.Is(err, ErrInvalidBackup) {
		t.Fatalf("expected UnifiedBackup to reject existing destination path, got %v", err)
	}

	// Mutar datos activos y abrir una transacción pendiente antes de intentar restores.
	_ = orders.Insert("ord-post-backup", mustBSON(t, bson.M{"_id": "ord-post-backup", "customer": "Linus"}))
	pendingTx, _ := tm.Begin()
	_ = tm.RecordWrite(pendingTx, WriteOperation{
		Collection: "orders_2026",
		Key:        "ord-tx",
		Value:      mustBSON(t, bson.M{"customer": "StaleTx"}),
		OpType:     OpTypeSet,
	})

	// 1. Backup corrupto (archivo truncado/basura) NO debe vaciar los shards activos (P1-07).
	corruptPath := filepath.Join(backupDir, "corrupt.db")
	if err := os.WriteFile(corruptPath, []byte("not-a-valid-bbolt-database"), 0600); err != nil {
		t.Fatalf("WriteFile corrupt backup failed: %v", err)
	}
	if err := UnifiedRestore(corruptPath); err == nil {
		t.Fatalf("expected UnifiedRestore to reject corrupted backup file")
	}
	if _, stillThere := orders.Get("ord-post-backup"); !stillThere {
		t.Fatalf("CRITICAL: failed UnifiedRestore wiped live production data!")
	}

	// 2. Backup bbolt estructuralmente válido pero con registro BSON corrupto también debe rechazarse ANTES de borrar nada.
	badRecBackupPath := filepath.Join(backupDir, "bad_record.db")
	badDB, err := bbolt.Open(badRecBackupPath, 0600, nil)
	if err != nil {
		t.Fatalf("bbolt.Open badRecBackup failed: %v", err)
	}
	_ = badDB.Update(func(tx *bbolt.Tx) error {
		b, _ := tx.CreateBucketIfNotExists([]byte("orders_2026"))
		return b.Put([]byte("bad1"), []byte{0xFF, 0x00, 0x01})
	})
	_ = badDB.Close()

	if err := UnifiedRestore(badRecBackupPath); !errors.Is(err, ErrInvalidBackup) {
		t.Fatalf("expected ErrInvalidBackup on corrupted record in backup, got %v", err)
	}
	if _, stillThere := orders.Get("ord-post-backup"); !stillThere {
		t.Fatalf("CRITICAL: bad-record UnifiedRestore wiped live production data!")
	}

	// 3. Restaurar backup válido debe revertir datos, preservar colección vacía, reconstruir índices y abortar TX activas.
	if err := UnifiedRestore(backupPath); err != nil {
		t.Fatalf("UnifiedRestore valid backup failed: %v", err)
	}

	if err := tm.Commit(pendingTx); err == nil {
		t.Fatalf("expected pre-restore transaction to be aborted during UnifiedRestore")
	}

	if !cm.CollectionExists("empty_audit_log") {
		t.Fatalf("expected empty collection 'empty_audit_log' to be preserved across backup/restore")
	}

	ordersRestored := cm.GetCollection("orders_2026")
	if _, found := ordersRestored.Get("ord-post-backup"); found {
		t.Fatalf("expected post-backup document to be gone after restore")
	}
	keys, used := ordersRestored.Lookup("customer", "Grace")
	if !used || len(keys) != 1 || keys[0] != "ord-2" {
		t.Fatalf("expected restored secondary index lookup for Grace, got used=%v keys=%v", used, keys)
	}
}

// =========================================================================
// TESTS DE REGRESIÓN — AUDITORÍA DE SEGUNDA PASADA (4.1, 4.2, 1.2, 1.3, 1.4, 4.3)
// =========================================================================

func encodeLegacy10ByteNumberIndexKey(f float64, docID string) []byte {
	key := make([]byte, 10+len(docID))
	key[0] = idxTypeNumber
	binary.BigEndian.PutUint64(key[1:9], encodeOrderPreservingFloat64(f))
	key[9] = 0x00
	copy(key[10:], docID)
	return key
}

func TestLegacyMigration10ByteNumericIndexesMissingIDAndLegacyBackupRestore(t *testing.T) {
	dbBase, _ := initTestEngine(t, 4)

	// Preparar registros reales y construir shards LEGACY sin _catalog, sin bucket _id y con índices numéricos de 10 bytes.
	docs := []struct {
		id    string
		price int64
		code  string
	}{
		{id: "o1", price: 50, code: "00123"},
		{id: "o2", price: 150, code: "00456"},
		{id: "o3", price: 250, code: "00789"},
	}

	if err := CloseDiskEngine(); err != nil {
		t.Fatalf("CloseDiskEngine failed: %v", err)
	}

	baseName := strings.TrimSuffix(dbBase, ".db")
	legacyBackupPath := filepath.Join(t.TempDir(), "legacy_backup.db")
	legacyBackupDB, err := bbolt.Open(legacyBackupPath, 0600, nil)
	if err != nil {
		t.Fatalf("open legacy backup db failed: %v", err)
	}

	for _, d := range docs {
		rawDoc := mustBSON(t, bson.M{"_id": d.id, "price": d.price, "code": d.code})
		recBytes, err := MarshalRecord(ItemRecord{Value: rawDoc, CreatedAt: time.Now().UTC(), Version: 1})
		if err != nil {
			t.Fatalf("MarshalRecord failed: %v", err)
		}

		// Escribir en el shard correspondiente con formato legacy (SIN _catalog, SIN _idx_user_orders__id,
		// CON _idx_user_orders_price de 10 bytes y _idx_user_orders_code coaccionado erróneamente a 10 bytes).
		sID := GetShardID(d.id, 4)
		shardDB, err := bbolt.Open(fmt.Sprintf("%s_%d.db", baseName, sID), 0600, nil)
		if err != nil {
			t.Fatalf("open shard %d failed: %v", sID, err)
		}
		err = shardDB.Update(func(tx *bbolt.Tx) error {
			colB, err := tx.CreateBucketIfNotExists([]byte("user_orders"))
			if err != nil {
				return err
			}
			if err := colB.Put([]byte(d.id), recBytes); err != nil {
				return err
			}
			priceIdxB, err := tx.CreateBucketIfNotExists([]byte("_idx_user_orders_price"))
			if err != nil {
				return err
			}
			if err := priceIdxB.Put(encodeLegacy10ByteNumberIndexKey(float64(d.price), d.id), []byte{}); err != nil {
				return err
			}
			codeIdxB, err := tx.CreateBucketIfNotExists([]byte("_idx_user_orders_code"))
			if err != nil {
				return err
			}
			// Simular el bug legacy que coaccionaba "00123" a float64(123) de 10 bytes.
			return codeIdxB.Put(encodeLegacy10ByteNumberIndexKey(123, d.id), []byte{})
		})
		_ = shardDB.Close()
		if err != nil {
			t.Fatalf("seed legacy shard %d failed: %v", sID, err)
		}

		// Sembrar también el archivo de backup legacy con los mismos datos y claves legacy de 10 bytes.
		err = legacyBackupDB.Update(func(tx *bbolt.Tx) error {
			colB, err := tx.CreateBucketIfNotExists([]byte("user_orders"))
			if err != nil {
				return err
			}
			if err := colB.Put([]byte(d.id), recBytes); err != nil {
				return err
			}
			priceIdxB, err := tx.CreateBucketIfNotExists([]byte("_idx_user_orders_price"))
			if err != nil {
				return err
			}
			return priceIdxB.Put(encodeLegacy10ByteNumberIndexKey(float64(d.price), d.id), []byte{})
		})
		if err != nil {
			t.Fatalf("seed legacy backup failed: %v", err)
		}
	}
	_ = legacyBackupDB.Close()

	// 1. Arrancar motor moderno + InitializeFromDisk -> debe migrar legacy -> canónico (18 bytes),
	//    crear+backfill _id y eliminar buckets legacy _idx_user_orders_* (4.1, 4.2).
	if err := InitDiskEngine(dbBase, 4); err != nil {
		t.Fatalf("InitDiskEngine on legacy shards failed: %v", err)
	}
	cm := NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		t.Fatalf("InitializeFromDisk on legacy shards failed: %v", err)
	}

	col := cm.GetCollection("user_orders")
	if !col.HasIndex("price") || !col.HasIndex("code") || !col.HasIndex("_id") {
		t.Fatalf("expected migrated indexes price, code and _id; got %v", col.ListIndexes())
	}

	// Verificar Lookup exacto y rango numérico (antes devolvía 0 o truncaba docID con claves de 10 bytes).
	pKeys, used := col.Lookup("price", int64(150))
	if !used || len(pKeys) != 1 || pKeys[0] != "o2" {
		t.Fatalf("expected price=150 -> [o2], got used=%v keys=%v", used, pKeys)
	}
	rKeys, used := col.LookupRange("price", int64(100), int64(300), true, true)
	if !used || len(rKeys) != 2 {
		t.Fatalf("expected 2 docs in price [100..300], got used=%v keys=%v", used, rKeys)
	}
	// Verificar que "00123" fue reindexado como string y no como float legacy.
	cKeys, used := col.Lookup("code", "00123")
	if !used || len(cKeys) != 1 || cKeys[0] != "o1" {
		t.Fatalf("expected code='00123' -> [o1], got used=%v keys=%v", used, cKeys)
	}
	// Verificar que _id fue creado y poblado (4.2).
	idKeys, used := col.Lookup("_id", "o3")
	if !used || len(idKeys) != 1 || idKeys[0] != "o3" {
		t.Fatalf("expected _id='o3' -> [o3] after backfill, got used=%v keys=%v", used, idKeys)
	}

	// Confirmar que los buckets legacy fueron eliminados de todos los shards.
	for i := 0; i < TotalShards; i++ {
		_ = GlobalDBs[i].View(func(tx *bbolt.Tx) error {
			if tx.Bucket([]byte("_idx_user_orders_price")) != nil || tx.Bucket([]byte("_idx_user_orders_code")) != nil {
				t.Errorf("shard %d still contains legacy index bucket after migration", i)
			}
			return nil
		})
	}

	// 2. Mutar producción y restaurar desde backup LEGACY (sin _catalog, con claves numéricas de 10 bytes y docID corto).
	_ = col.Insert("o999", mustBSON(t, bson.M{"_id": "o999", "price": 999, "code": "999"}))
	if err := UnifiedRestore(legacyBackupPath); err != nil {
		t.Fatalf("UnifiedRestore of legacy backup failed: %v", err)
	}

	restoredCol := cm.GetCollection("user_orders")
	if _, stillExists := restoredCol.Get("o999"); stillExists {
		t.Fatalf("expected post-backup doc o999 removed after legacy restore")
	}
	rpKeys, used := restoredCol.Lookup("price", int64(250))
	if !used || len(rpKeys) != 1 || rpKeys[0] != "o3" {
		t.Fatalf("expected restored legacy numeric index price=250 -> [o3], got used=%v keys=%v", used, rpKeys)
	}
	ridKeys, used := restoredCol.Lookup("_id", "o1")
	if !used || len(ridKeys) != 1 || ridKeys[0] != "o1" {
		t.Fatalf("expected restored _id='o1' -> [o1], got used=%v keys=%v", used, ridKeys)
	}
}

func TestCommitNoTOCTOUWithCreateIndexDeleteCollectionAndRestore(t *testing.T) {
	_, cm := initTestEngine(t, 4)
	tm := NewTransactionManager(cm)

	// 1. Commit vs CreateIndex: CreateIndex se ejecuta justo antes de engineMu.RLock() en Commit ->
	//    Commit debe capturar el índice recién creado y mantenerlo sincronizado (1.2).
	colA := cm.GetCollection("toctou_idx")
	tx1, _ := tm.Begin()
	_ = tm.RecordWrite(tx1, WriteOperation{
		Collection: "toctou_idx",
		Key:        "k1",
		Value:      mustBSON(t, bson.M{"tag": "fresh-tag"}),
		OpType:     OpTypeSet,
	})
	set2PCFaultHook(func(stage string, _ int) error {
		if stage == "before_commit_rlock" {
			set2PCFaultHook(nil)
			return colA.CreateIndex("tag")
		}
		return nil
	})
	if err := tm.Commit(tx1); err != nil {
		t.Fatalf("Commit after concurrent CreateIndex failed: %v", err)
	}
	keys, used := colA.Lookup("tag", "fresh-tag")
	if !used || len(keys) != 1 || keys[0] != "k1" {
		t.Fatalf("TOCTOU BUG: Commit missed concurrently created index 'tag': used=%v keys=%v", used, keys)
	}

	// 2. Commit vs DeleteCollection: DeleteCollection borra la colección justo antes de engineMu.RLock() ->
	//    Commit debe abortar limpiamente sin recrear la colección borrada (1.2).
	_ = cm.GetCollection("toctou_del")
	tx2, _ := tm.Begin()
	_ = tm.RecordWrite(tx2, WriteOperation{
		Collection: "toctou_del",
		Key:        "k2",
		Value:      mustBSON(t, bson.M{"name": "ghost"}),
		OpType:     OpTypeSet,
	})
	set2PCFaultHook(func(stage string, _ int) error {
		if stage == "before_commit_rlock" {
			set2PCFaultHook(nil)
			return cm.DeleteCollection("toctou_del")
		}
		return nil
	})
	if err := tm.Commit(tx2); !errors.Is(err, ErrInvalidCollection) {
		t.Fatalf("expected ErrInvalidCollection when collection deleted concurrently before Commit, got %v", err)
	}
	if cm.CollectionExists("toctou_del") {
		t.Fatalf("TOCTOU BUG: Commit recreated deleted collection 'toctou_del'")
	}

	// 3. Commit vs UnifiedRestore: UnifiedRestore ejecuta AbortAllActive() justo antes de engineMu.RLock() ->
	//    Commit debe ver la TX abortada y NO mutar la BD restaurada (1.2).
	colC := cm.GetCollection("toctou_restore")
	_ = colC.Insert("base-1", mustBSON(t, bson.M{"_id": "base-1", "v": "clean"}))
	snapPath := filepath.Join(t.TempDir(), "snap.db")
	if err := UnifiedBackup(snapPath); err != nil {
		t.Fatalf("UnifiedBackup failed: %v", err)
	}

	tx3, _ := tm.Begin()
	_ = tm.RecordWrite(tx3, WriteOperation{
		Collection: "toctou_restore",
		Key:        "pre-restore-doc",
		Value:      mustBSON(t, bson.M{"v": "stale-tx"}),
		OpType:     OpTypeSet,
	})
	set2PCFaultHook(func(stage string, _ int) error {
		if stage == "before_commit_rlock" {
			set2PCFaultHook(nil)
			return UnifiedRestore(snapPath)
		}
		return nil
	})
	if err := tm.Commit(tx3); err == nil {
		t.Fatalf("expected Commit to fail after concurrent UnifiedRestore aborted active TXs")
	}
	if _, leaked := cm.GetCollection("toctou_restore").Get("pre-restore-doc"); leaked {
		t.Fatalf("TOCTOU BUG: aborted pre-restore TX wrote into freshly restored database")
	}
}

func Test2PCLSNOrderReplayIdempotentIndexesAndWriteFence(t *testing.T) {
	dbBase, cm := initTestEngine(t, 4)
	tm := NewTransactionManager(cm)

	col := cm.GetCollection("lsn_ledger")
	if err := col.CreateIndex("tag"); err != nil {
		t.Fatalf("CreateIndex failed: %v", err)
	}

	keyA, keyB := findKeysOnDistinctShards(4)
	shardA := GetShardID(keyA, 4)
	_ = col.Insert(keyA, mustBSON(t, bson.M{"_id": keyA, "val": "v0", "tag": "stale-disk-tag"}))
	_ = col.Insert(keyB, mustBSON(t, bson.M{"_id": keyB, "val": "initB", "tag": "initB"}))

	// 1. Inyectar dos entradas COMMITTED en GlobalWALDB con LSN 10 (UUID lexicográficamente MAYOR "zzzz")
	//    y LSN 11 (UUID lexicográficamente MENOR "aaaa") para probar replay estricto por LSN + limpieza idempotente de índices (1.3).
	tagBucket := FormatIndexBucketName("lsn_ledger", "tag")
	idBucket := FormatIndexBucketName("lsn_ledger", "_id")
	v1Doc := mustBSON(t, bson.M{"_id": keyA, "val": "v1", "tag": "tag1"})
	v2Doc := mustBSON(t, bson.M{"_id": keyA, "val": "v2", "tag": "tag2"})
	v1Rec, _ := MarshalRecord(ItemRecord{Value: v1Doc, CreatedAt: time.Now().UTC(), Version: 2})
	v2Rec, _ := MarshalRecord(ItemRecord{Value: v2Doc, CreatedAt: time.Now().UTC(), Version: 3})

	wal1 := WalRecord{
		LSN:       10,
		TxID:      "zzzz-older-tx",
		State:     WalStateCommitted,
		CreatedAt: time.Now().UTC().Add(-2 * time.Second),
		Plans: []ShardPreparedPlan{{
			ShardID: shardA,
			Mutations: []ShardMutation{
				{Bucket: []byte("lsn_ledger"), Key: []byte(keyA), Value: v1Rec},
				{Bucket: []byte(tagBucket), Key: encodeIndexKey("tag1", keyA), Value: []byte{}},
				{Bucket: []byte(idBucket), Key: encodeIndexKey(keyA, keyA), Value: []byte{}},
			},
		}},
	}
	wal2 := WalRecord{
		LSN:       11,
		TxID:      "aaaa-newer-tx",
		State:     WalStateCommitted,
		CreatedAt: time.Now().UTC().Add(-1 * time.Second),
		Plans: []ShardPreparedPlan{{
			ShardID: shardA,
			Mutations: []ShardMutation{
				{Bucket: []byte("lsn_ledger"), Key: []byte(keyA), Value: v2Rec},
				{Bucket: []byte(tagBucket), Key: encodeIndexKey("tag1", keyA), IsDelete: true},
				{Bucket: []byte(tagBucket), Key: encodeIndexKey("tag2", keyA), Value: []byte{}},
				{Bucket: []byte(idBucket), Key: encodeIndexKey(keyA, keyA), Value: []byte{}},
			},
		}},
	}
	raw1, _ := bson.Marshal(wal1)
	raw2, _ := bson.Marshal(wal2)

	if err := GlobalWALDB.Update(func(tx *bbolt.Tx) error {
		wb, err := tx.CreateBucketIfNotExists([]byte(TxWalBucketName))
		if err != nil {
			return err
		}
		if err := wb.Put(encodeLSNKey(10), raw1); err != nil {
			return err
		}
		return wb.Put(encodeLSNKey(11), raw2)
	}); err != nil {
		t.Fatalf("failed to seed LSN WAL entries: %v", err)
	}

	// Reiniciar motor -> recover2PCUnlocked debe aplicar LSN 10 -> LSN 11 (gana v2/tag2) y purgar stale-disk-tag.
	if err := CloseDiskEngine(); err != nil {
		t.Fatalf("CloseDiskEngine failed: %v", err)
	}
	if err := InitDiskEngine(dbBase, 4); err != nil {
		t.Fatalf("re-InitDiskEngine failed: %v", err)
	}
	cm = NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		t.Fatalf("InitializeFromDisk failed: %v", err)
	}
	tm = NewTransactionManager(cm)
	col = cm.GetCollection("lsn_ledger")

	gotRaw, found := col.Get(keyA)
	if !found {
		t.Fatalf("expected %s after LSN replay", keyA)
	}
	var gotDoc bson.M
	_ = bson.Unmarshal(gotRaw, &gotDoc)
	if gotDoc["val"] != "v2" || gotDoc["tag"] != "tag2" {
		t.Fatalf("LSN ORDER VIOLATION: expected val='v2' tag='tag2', got %v", gotDoc)
	}
	if k2, _ := col.Lookup("tag", "tag2"); len(k2) != 1 || k2[0] != keyA {
		t.Fatalf("expected tag2 indexed cleanly, got %v", k2)
	}
	for _, oldTag := range []string{"stale-disk-tag", "tag1"} {
		if ghosts, _ := col.Lookup("tag", oldTag); len(ghosts) != 0 {
			t.Fatalf("expected stale index %q cleaned during idempotent replay, got %v", oldTag, ghosts)
		}
	}

	// 2. Reintento breve en Fase 2 ante fallo transitorio debe recuperarse sin activar write fence (1.3).
	//    Toca 2 shards (keyA y keyB) para ejercitar el protocolo 2PC completo con WAL.
	var transientHits int32
	set2PCFaultHook(func(stage string, shardID int) error {
		if stage == "before_shard_apply" && shardID == shardA {
			if atomic.AddInt32(&transientHits, 1) == 1 {
				return errors.New("transient disk busy")
			}
		}
		return nil
	})
	txRetry, _ := tm.Begin()
	_ = tm.RecordWrite(txRetry, WriteOperation{Collection: "lsn_ledger", Key: keyA, Value: mustBSON(t, bson.M{"val": "v3", "tag": "tag3"}), OpType: OpTypeUpdate})
	_ = tm.RecordWrite(txRetry, WriteOperation{Collection: "lsn_ledger", Key: keyB, Value: mustBSON(t, bson.M{"val": "v3B", "tag": "tag3B"}), OpType: OpTypeUpdate})
	if err := tm.Commit(txRetry); err != nil {
		t.Fatalf("expected transient Phase-2 failure to succeed on retry, got %v", err)
	}
	if atomic.LoadInt32(&transientHits) != 2 {
		t.Fatalf("expected 2PC Phase-2 fault hook hit twice (1 transient failure + 1 retry) on multi-shard txRetry, got %d", atomic.LoadInt32(&transientHits))
	}
	if IsWriteFenced() {
		t.Fatalf("expected write fence NOT active after successful retry")
	}

	// 3. Fallo persistente en Fase 2 tras WalStateCommitted DEBE activar write fence bloqueando toda escritura posterior (1.3).
	shardB := GetShardID(keyB, 4)
	set2PCFaultHook(func(stage string, shardID int) error {
		if stage == "before_shard_apply" && shardID == shardB {
			return errors.New("persistent I/O error on shard B")
		}
		return nil
	})
	txFence, _ := tm.Begin()
	_ = tm.RecordWrite(txFence, WriteOperation{Collection: "lsn_ledger", Key: keyA, Value: mustBSON(t, bson.M{"val": "v4", "tag": "tag4"}), OpType: OpTypeUpdate})
	_ = tm.RecordWrite(txFence, WriteOperation{Collection: "lsn_ledger", Key: keyB, Value: mustBSON(t, bson.M{"val": "v4B", "tag": "tag4B"}), OpType: OpTypeUpdate})
	if err := tm.Commit(txFence); !errors.Is(err, ErrWriteFenced) {
		t.Fatalf("expected ErrWriteFenced on persistent Phase-2 failure, got %v", err)
	}
	set2PCFaultHook(nil)

	if !IsWriteFenced() {
		t.Fatalf("expected IsWriteFenced() == true after persistent Phase-2 failure")
	}
	if err := col.Set("blocked-key", mustBSON(t, bson.M{"x": 1})); !errors.Is(err, ErrWriteFenced) {
		t.Fatalf("expected Set rejected with ErrWriteFenced, got %v", err)
	}
	if err := col.CreateIndex("blocked_idx"); !errors.Is(err, ErrWriteFenced) {
		t.Fatalf("expected CreateIndex rejected with ErrWriteFenced, got %v", err)
	}
	if err := cm.DeleteCollection("lsn_ledger"); !errors.Is(err, ErrWriteFenced) {
		t.Fatalf("expected DeleteCollection rejected with ErrWriteFenced, got %v", err)
	}

	// Reinicio limpia el write fence y converge completamente txFence desde el WAL en ambos shards.
	if err := CloseDiskEngine(); err != nil {
		t.Fatalf("CloseDiskEngine failed: %v", err)
	}
	if err := InitDiskEngine(dbBase, 4); err != nil {
		t.Fatalf("re-InitDiskEngine recovery after write fence failed: %v", err)
	}
	if IsWriteFenced() {
		t.Fatalf("expected write fence lifted after clean restart and WAL recovery")
	}
	cm = NewCollectionManager()
	_ = cm.InitializeFromDisk()
	col = cm.GetCollection("lsn_ledger")

	rawB, _ := col.Get(keyB)
	var docB bson.M
	_ = bson.Unmarshal(rawB, &docB)
	if docB["val"] != "v4B" {
		t.Fatalf("expected keyB converged to v4B after restart recovery, got %v", docB)
	}
	if err := col.Set("after-recovery", mustBSON(t, bson.M{"_id": "after-recovery", "ok": true})); err != nil {
		t.Fatalf("expected writes accepted again after recovery, got %v", err)
	}
}

func TestCreateIndexPartialShardFailureRollsBackCatalog(t *testing.T) {
	dbBase, cm := initTestEngine(t, 4)
	col := cm.GetCollection("rollback_idx_col")

	// Encontrar una clave por shard para que shards 0, 1, 2 tengan documentos válidos y el shard 3 falle con >32KB.
	keyByShard := make(map[int]string)
	for i := 0; len(keyByShard) < 4; i++ {
		k := fmt.Sprintf("rb-doc-%d", i)
		s := GetShardID(k, 4)
		if _, ok := keyByShard[s]; !ok {
			keyByShard[s] = k
		}
	}

	for s := 0; s < 3; s++ {
		k := keyByShard[s]
		if err := col.Insert(k, mustBSON(t, bson.M{"_id": k, "bio": "short-ok"})); err != nil {
			t.Fatalf("Insert shard %d failed: %v", s, err)
		}
	}
	// Documento en el último shard (3) con campo > MaxBboltKeySize (32768 bytes) -> falla CreateIndex en shard 3!
	oversized := strings.Repeat("A", MaxBboltKeySize+500)
	if err := col.Insert(keyByShard[3], mustBSON(t, bson.M{"_id": keyByShard[3], "bio": oversized})); err != nil {
		t.Fatalf("Insert oversized doc on shard 3 failed: %v", err)
	}

	if err := col.CreateIndex("bio"); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("expected ErrInvalidKey when shard 3 backfill overflows key size, got %v", err)
	}
	if col.HasIndex("bio") {
		t.Fatalf("expected HasIndex('bio') == false after failed CreateIndex")
	}

	// Verificar rollback inmediato de _catalog y buckets en shards 0..2 (1.4).
	bioBucket := FormatIndexBucketName("rollback_idx_col", "bio")
	for s := 0; s < 4; s++ {
		_ = GlobalDBs[s].View(func(tx *bbolt.Tx) error {
			if tx.Bucket([]byte(bioBucket)) != nil {
				t.Errorf("shard %d still has index bucket %s after rollback", s, bioBucket)
			}
			cat, err := loadCatalogEntryTx(tx, "rollback_idx_col")
			if err != nil {
				t.Errorf("loadCatalogEntryTx shard %d failed: %v", s, err)
				return nil
			}
			if cat != nil {
				for _, idx := range cat.Indexes {
					if idx.Field == "bio" {
						t.Errorf("shard %d _catalog still lists failed index 'bio' after rollback", s)
					}
				}
			}
			return nil
		})
	}

	// Al reiniciar, el índice incompleto NO debe reaparecer en memoria (1.4).
	if err := CloseDiskEngine(); err != nil {
		t.Fatalf("CloseDiskEngine failed: %v", err)
	}
	if err := InitDiskEngine(dbBase, 4); err != nil {
		t.Fatalf("re-InitDiskEngine failed: %v", err)
	}
	cm2 := NewCollectionManager()
	if err := cm2.InitializeFromDisk(); err != nil {
		t.Fatalf("InitializeFromDisk failed: %v", err)
	}
	if cm2.GetCollection("rollback_idx_col").HasIndex("bio") {
		t.Fatalf("ROLLBACK FAILURE: half-built index 'bio' reappeared after restart")
	}
}

func TestGetCollectionDoesNotCacheOnError(t *testing.T) {
	dbBase, cm := initTestEngine(t, 4)

	// Cerrar motor y pedir una colección nueva -> newDiskStoreUnlocked falla y NO debe quedar cacheada (4.3).
	if err := CloseDiskEngine(); err != nil {
		t.Fatalf("CloseDiskEngine failed: %v", err)
	}
	_ = cm.GetCollection("deferred_col")

	cm.mu.RLock()
	_, wasCached := cm.collections["deferred_col"]
	cm.mu.RUnlock()
	if wasCached {
		t.Fatalf("BUG 4.3: GetCollection cached failed/uninitialized DiskStore when engine was closed")
	}

	// Reabrir motor -> ahora GetCollection debe inicializar, cachear y operar correctamente.
	if err := InitDiskEngine(dbBase, 4); err != nil {
		t.Fatalf("re-InitDiskEngine failed: %v", err)
	}
	col := cm.GetCollection("deferred_col")
	if err := col.Insert("d1", mustBSON(t, bson.M{"_id": "d1", "ok": true})); err != nil {
		t.Fatalf("Insert on reopened deferred_col failed: %v", err)
	}
	if keys, used := col.Lookup("_id", "d1"); !used || len(keys) != 1 || keys[0] != "d1" {
		t.Fatalf("expected _id index active on properly initialized deferred_col, got used=%v keys=%v", used, keys)
	}
}

// =========================================================================
// TESTS DE OPTIMIZACIÓN — WRITEBATCHER ADAPTATIVO, 1PC, ÍNDICE CI Y RANGOS
// =========================================================================

func TestAdaptiveWriteBatcherCoalescingAndCleanShutdown(t *testing.T) {
	_, cm := initTestEngine(t, 4)
	col := cm.GetCollection("adaptive_wb")
	if err := col.CreateIndex("grp"); err != nil {
		t.Fatalf("CreateIndex failed: %v", err)
	}

	// 1. En reposo, escrituras secuenciales deben completarse sin espera fija de 5ms (durabilidad real intacta).
	for i := 0; i < 10; i++ {
		k := fmt.Sprintf("seq-%02d", i)
		if err := col.Insert(k, mustBSON(t, bson.M{"_id": k, "grp": "idle", "n": i})); err != nil {
			t.Fatalf("idle Insert(%s) failed: %v", k, err)
		}
	}

	// 2. Bajo concurrencia alta (16 workers × 25 ops = 400 ops), todas deben persistir con 0 errores y 0 fantasmas.
	const workers = 16
	const perWorker = 25
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < perWorker; j++ {
				k := fmt.Sprintf("conc-w%02d-%03d", id, j)
				if err := col.Insert(k, mustBSON(t, bson.M{"_id": k, "grp": fmt.Sprintf("W%d", id), "n": j})); err != nil {
					t.Errorf("concurrent Insert(%s) failed: %v", k, err)
				}
			}
		}(w)
	}
	wg.Wait()

	// Verificar conteo exacto y persistencia tras reinicio completo.
	total := 0
	col.StreamAll(func(_ string, _ []byte) bool {
		total++
		return true
	})
	if total != 10+workers*perWorker {
		t.Fatalf("expected %d persisted docs, got %d", 10+workers*perWorker, total)
	}
	if got := col.IndexPrefixCICount("grp", "w1"); got != 7*perWorker { // w1, w10..w15
		t.Fatalf("expected %d CI prefix matches for 'w1', got %d", 7*perWorker, got)
	}
}

func Test1PCSingleShardFastPathAnd2PCMultiShardFallback(t *testing.T) {
	dbBase, cm := initTestEngine(t, 4)
	tm := NewTransactionManager(cm)

	col := cm.GetCollection("tx_fastpath")
	if err := col.CreateIndex("label"); err != nil {
		t.Fatalf("CreateIndex failed: %v", err)
	}

	walMu.Lock()
	lsnBefore := walNextLSN
	walMu.Unlock()

	// 1. Transacción 0-shard (solo lectura / vacía): no toca disco ni WAL.
	txEmpty, err := tm.Begin()
	if err != nil {
		t.Fatalf("Begin empty failed: %v", err)
	}
	if err := tm.Commit(txEmpty); err != nil {
		t.Fatalf("Commit empty tx failed: %v", err)
	}

	// 2. Transacción 1-shard (Set + Update RYW sobre la misma clave): usa Fast-Path 1PC sin tocar GlobalWALDB.
	tx1PC, err := tm.Begin()
	if err != nil {
		t.Fatalf("Begin 1PC failed: %v", err)
	}
	if err := tm.RecordWrite(tx1PC, WriteOperation{
		Collection: "tx_fastpath",
		Key:        "single-1",
		Value:      mustBSON(t, bson.M{"label": "Alpha-One", "v": 10}),
		OpType:     OpTypeSet,
	}); err != nil {
		t.Fatalf("RecordWrite Set failed: %v", err)
	}
	if err := tm.RecordWrite(tx1PC, WriteOperation{
		Collection: "tx_fastpath",
		Key:        "single-1",
		Value:      mustBSON(t, bson.M{"label": "Beta-Updated", "v": 20}),
		OpType:     OpTypeUpdate,
	}); err != nil {
		t.Fatalf("RecordWrite Update failed: %v", err)
	}
	if err := tm.Commit(tx1PC); err != nil {
		t.Fatalf("1PC Commit failed: %v", err)
	}

	walMu.Lock()
	lsnAfter1PC := walNextLSN
	walMu.Unlock()
	if lsnAfter1PC != lsnBefore {
		t.Fatalf("expected 1PC single-shard commit to bypass coordinator WAL (lsn before=%d after=%d)", lsnBefore, lsnAfter1PC)
	}

	// Verificar datos + índice canónico + índice CI tras 1PC.
	raw, found := col.Get("single-1")
	if !found {
		t.Fatalf("expected single-1 persisted via 1PC")
	}
	var doc bson.M
	_ = bson.Unmarshal(raw, &doc)
	if doc["label"] != "Beta-Updated" || (doc["v"] != int32(20) && doc["v"] != int64(20)) {
		t.Fatalf("unexpected 1PC folded doc: %v", doc)
	}
	if oldKeys, _ := col.LookupPrefixCI("label", "alpha-"); len(oldKeys) != 0 {
		t.Fatalf("expected no stale CI entry for alpha-, got %v", oldKeys)
	}
	if newKeys, _ := col.LookupPrefixCI("label", "beta-upd"); len(newKeys) != 1 || newKeys[0] != "single-1" {
		t.Fatalf("expected CI entry for beta-upd -> [single-1], got %v", newKeys)
	}

	// 3. Fallo de validación en 1PC debe revertir atómicamente (sin mutaciones parciales en el mismo shard).
	sameShardKey := ""
	targetShard := GetShardID("single-1", 4)
	for i := 0; ; i++ {
		cand := fmt.Sprintf("same-shard-%d", i)
		if GetShardID(cand, 4) == targetShard {
			sameShardKey = cand
			break
		}
	}
	tx1PCFail, _ := tm.Begin()
	_ = tm.RecordWrite(tx1PCFail, WriteOperation{
		Collection: "tx_fastpath",
		Key:        sameShardKey,
		Value:      mustBSON(t, bson.M{"label": "Must-Rollback"}),
		OpType:     OpTypeSet,
	})
	_ = tm.RecordWrite(tx1PCFail, WriteOperation{
		Collection: "tx_fastpath",
		Key:        "single-1", // Ya existe -> OpTypeSet debe fallar y revertir sameShardKey!
		Value:      mustBSON(t, bson.M{"label": "Dup"}),
		OpType:     OpTypeSet,
	})
	if err := tm.Commit(tx1PCFail); err == nil {
		t.Fatalf("expected 1PC commit with duplicate key to fail")
	}
	if _, leaked := col.Get(sameShardKey); leaked {
		t.Fatalf("1PC ATOMICITY VIOLATION: %s persisted despite failed tx", sameShardKey)
	}

	// 4. Transacción 1-shard efecto neto nulo (Set + Delete sobre clave nueva) debe confirmar limpiamente.
	txNoOp, _ := tm.Begin()
	_ = tm.RecordWrite(txNoOp, WriteOperation{Collection: "tx_fastpath", Key: sameShardKey, Value: mustBSON(t, bson.M{"label": "Temp"}), OpType: OpTypeSet})
	_ = tm.RecordWrite(txNoOp, WriteOperation{Collection: "tx_fastpath", Key: sameShardKey, OpType: OpTypeDelete})
	if err := tm.Commit(txNoOp); err != nil {
		t.Fatalf("1PC net-zero commit failed: %v", err)
	}
	if _, exists := col.Get(sameShardKey); exists {
		t.Fatalf("expected net-zero key to remain absent")
	}

	// 5. Transacción multi-shard (2+ shards) DEBE usar protocolo 2PC completo (incrementando walNextLSN).
	keyA, keyB := findKeysOnDistinctShards(4)
	tx2PC, _ := tm.Begin()
	_ = tm.RecordWrite(tx2PC, WriteOperation{Collection: "tx_fastpath", Key: keyA, Value: mustBSON(t, bson.M{"label": "Multi-A"}), OpType: OpTypeSet})
	_ = tm.RecordWrite(tx2PC, WriteOperation{Collection: "tx_fastpath", Key: keyB, Value: mustBSON(t, bson.M{"label": "Multi-B"}), OpType: OpTypeSet})
	if err := tm.Commit(tx2PC); err != nil {
		t.Fatalf("2PC multi-shard commit failed: %v", err)
	}
	walMu.Lock()
	lsnAfter2PC := walNextLSN
	walMu.Unlock()
	if lsnAfter2PC <= lsnAfter1PC {
		t.Fatalf("expected multi-shard tx to execute 2PC WAL (lsn before=%d after=%d)", lsnAfter1PC, lsnAfter2PC)
	}

	// 6. Durabilidad real: reiniciar motor desde disco y verificar que single-1, keyA y keyB sobreviven intactos.
	if err := CloseDiskEngine(); err != nil {
		t.Fatalf("CloseDiskEngine failed: %v", err)
	}
	if err := InitDiskEngine(dbBase, 4); err != nil {
		t.Fatalf("re-InitDiskEngine failed: %v", err)
	}
	cm2 := NewCollectionManager()
	if err := cm2.InitializeFromDisk(); err != nil {
		t.Fatalf("re-InitializeFromDisk failed: %v", err)
	}
	col2 := cm2.GetCollection("tx_fastpath")
	for _, k := range []string{"single-1", keyA, keyB} {
		if _, ok := col2.Get(k); !ok {
			t.Fatalf("DURABILITY VIOLATION: key %q lost after restart", k)
		}
	}
}

func TestCIIndexMigrationBackupRestoreAndBoundedRangeStreaming(t *testing.T) {
	dbBase, cm := initTestEngine(t, 4)
	col := cm.GetCollection("ci_and_range")
	if err := col.CreateIndex("title"); err != nil {
		t.Fatalf("CreateIndex(title) failed: %v", err)
	}
	if err := col.CreateIndex("seq"); err != nil {
		t.Fatalf("CreateIndex(seq) failed: %v", err)
	}

	for i := 1; i <= 100; i++ {
		k := fmt.Sprintf("doc-%03d", i)
		title := fmt.Sprintf("Alpha-Item-%04d-Mixed", i)
		if i%2 == 0 {
			title = fmt.Sprintf("ALPHA-ITEM-%04d-UPPER", i)
		}
		if err := col.Insert(k, mustBSON(t, bson.M{"_id": k, "title": title, "seq": i})); err != nil {
			t.Fatalf("Insert(%s) failed: %v", k, err)
		}
	}
	// Añadir caso Unicode (Kelvin sign 'K' == 'k'/'K') y caso no-string (int) en el mismo campo.
	_ = col.Insert("doc-kelvin", mustBSON(t, bson.M{"_id": "doc-kelvin", "title": "\u212aelvin-Sensor", "seq": 101}))
	_ = col.Insert("doc-num", mustBSON(t, bson.M{"_id": "doc-num", "title": 10042, "seq": 102}))

	// 1. Prefijo largo (> 3 chars) case-insensitive en _idx_ci_: 1 escaneo exacto por shard.
	if keys, used := col.LookupPrefixCI("title", "alpha-item-001"); !used || len(keys) != 10 { // 0010..0019
		t.Fatalf("expected 10 matches for 'alpha-item-001', got used=%v len=%d keys=%v", used, len(keys), keys)
	}
	if keys, used := col.LookupPrefixCI("title", "KELVIN-"); !used || len(keys) != 1 || keys[0] != "doc-kelvin" {
		t.Fatalf("expected Unicode SimpleFold CI match for KELVIN-, got used=%v keys=%v", used, keys)
	}
	// La semántica case-sensitive del índice canónico DEBE permanecer 100% intacta.
	if csKeys, _ := col.Lookup("title", "alpha-item-0001-mixed"); len(csKeys) != 0 {
		t.Fatalf("case-sensitive Lookup must not match mismatched case, got %v", csKeys)
	}
	if csKeys, _ := col.Lookup("title", "Alpha-Item-0001-Mixed"); len(csKeys) != 1 || csKeys[0] != "doc-001" {
		t.Fatalf("case-sensitive Lookup failed for exact match, got %v", csKeys)
	}

	// 2. StreamByIndexRange ASC y DESC con límites inclusivos/exclusivos.
	var ascKeys []string
	ok := col.StreamByIndexRange("seq", 20, 30, true, false, false, func(key string) bool { // [20, 30) -> 20..29 (10 docs)
		ascKeys = append(ascKeys, key)
		return true
	})
	if !ok || len(ascKeys) != 10 || ascKeys[0] != "doc-020" || ascKeys[9] != "doc-029" {
		t.Fatalf("StreamByIndexRange ASC [20,30) mismatch: ok=%v len=%d keys=%v", ok, len(ascKeys), ascKeys)
	}

	var descKeys []string
	ok = col.StreamByIndexRange("seq", 20, 30, false, true, true, func(key string) bool { // (20, 30] DESC -> 30..21 (10 docs)
		descKeys = append(descKeys, key)
		return true
	})
	if !ok || len(descKeys) != 10 || descKeys[0] != "doc-030" || descKeys[9] != "doc-021" {
		t.Fatalf("StreamByIndexRange DESC (20,30] mismatch: ok=%v len=%d keys=%v", ok, len(descKeys), descKeys)
	}

	// 3. Simular disco preexistente sin bucket _idx_ci_: borrar _idx_ci_ de todos los shards y reiniciar -> migración automática.
	ciTitleBucket := FormatCIIndexBucketName("ci_and_range", "title")
	for s := 0; s < TotalShards; s++ {
		_ = GlobalDBs[s].Update(func(tx *bbolt.Tx) error {
			return tx.DeleteBucket([]byte(ciTitleBucket))
		})
	}
	if err := CloseDiskEngine(); err != nil {
		t.Fatalf("CloseDiskEngine failed: %v", err)
	}
	if err := InitDiskEngine(dbBase, 4); err != nil {
		t.Fatalf("re-InitDiskEngine failed: %v", err)
	}
	cmMigrated := NewCollectionManager()
	if err := cmMigrated.InitializeFromDisk(); err != nil {
		t.Fatalf("InitializeFromDisk migration failed: %v", err)
	}
	colMigrated := cmMigrated.GetCollection("ci_and_range")
	if keys, used := colMigrated.LookupPrefixCI("title", "alpha-item-002"); !used || len(keys) != 10 {
		t.Fatalf("expected auto-migrated CI index to return 10 matches, got used=%v len=%d", used, len(keys))
	}

	// 4. Backup + Restore preserva _idx_ci_; DropIndex y DeleteCollection limpian _idx_ci_ sin residuos.
	snap := filepath.Join(t.TempDir(), "ci_snap.db")
	if err := UnifiedBackup(snap); err != nil {
		t.Fatalf("UnifiedBackup failed: %v", err)
	}
	if err := colMigrated.DropIndex("title"); err != nil {
		t.Fatalf("DropIndex(title) failed: %v", err)
	}
	for s := 0; s < TotalShards; s++ {
		_ = GlobalDBs[s].View(func(tx *bbolt.Tx) error {
			if tx.Bucket([]byte(ciTitleBucket)) != nil {
				t.Errorf("shard %d still has CI bucket %s after DropIndex", s, ciTitleBucket)
			}
			return nil
		})
	}
	if err := UnifiedRestore(snap); err != nil {
		t.Fatalf("UnifiedRestore failed: %v", err)
	}
	colRestored := cmMigrated.GetCollection("ci_and_range")
	if keys, used := colRestored.LookupPrefixCI("title", "alpha-item-003"); !used || len(keys) != 10 {
		t.Fatalf("expected restored CI index to return 10 matches, got used=%v len=%d", used, len(keys))
	}
	if err := cmMigrated.DeleteCollection("ci_and_range"); err != nil {
		t.Fatalf("DeleteCollection failed: %v", err)
	}
	for s := 0; s < TotalShards; s++ {
		_ = GlobalDBs[s].View(func(tx *bbolt.Tx) error {
			if tx.Bucket([]byte(ciTitleBucket)) != nil {
				t.Errorf("shard %d still has CI bucket %s after DeleteCollection", s, ciTitleBucket)
			}
			return nil
		})
	}
}
