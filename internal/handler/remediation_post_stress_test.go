package handler

import (
	"context"
	"log/slog"
	"sync"
	"testing"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsontype"

	"lunadb/internal/protocol"
	"lunadb/internal/store"
)

func TestPostStress_CreatedAtSymmetrySetTxSetAndSetMany(t *testing.T) {
	env := setupHandlerTestEnv(t)
	conn, closeFn := env.startSession(t, false)
	defer closeFn()

	negotiateV2AndLogin(t, conn, "admin", "adminpass")

	// 1. Strict schema requiring client-supplied int64 created_at
	const strictCol = "strict_created_at_int"
	if err := protocol.WriteCollectionCreateCommand(conn, strictCol); err != nil {
		t.Fatalf("WriteCollectionCreateCommand: %v", err)
	}
	if st, msg, _, err := protocol.ReadResponse(conn); err != nil || st != protocol.StatusOk {
		t.Fatalf("create %s failed: st=%v msg=%s err=%v", strictCol, st, msg, err)
	}

	schemaSpec := store.CollectionSchema{
		Mode:     "strict",
		Required: []string{"title", "created_at"},
		Properties: map[string]store.PropertySchema{
			"title":      {Type: "string"},
			"created_at": {Type: "int"},
		},
	}
	schemaBytes, _ := bson.Marshal(schemaSpec)
	if err := protocol.WriteCollectionSchemaSetCommand(conn, strictCol, schemaBytes); err != nil {
		t.Fatalf("WriteSchemaSetCommand: %v", err)
	}
	if st, msg, _, err := protocol.ReadResponse(conn); err != nil || st != protocol.StatusOk {
		t.Fatalf("schema set failed: st=%v msg=%s err=%v", st, msg, err)
	}

	const wantTS int64 = 1765640000123

	// 1a. Non-transactional Set
	docSet, _ := bson.Marshal(bson.M{"title": "via-set", "created_at": wantTS})
	if err := protocol.WriteCollectionItemSetCommand(conn, strictCol, "k_set", docSet); err != nil {
		t.Fatalf("WriteCollectionItemSetCommand: %v", err)
	}
	if st, msg, _, err := protocol.ReadResponse(conn); err != nil || st != protocol.StatusOk {
		t.Fatalf("Set with client int64 created_at failed: st=%v msg=%s err=%v", st, msg, err)
	}

	// 1b. Transactional Tx.Set (BEGIN -> SET -> COMMIT)
	if err := protocol.WriteBeginExCommand(conn, nil); err != nil {
		t.Fatalf("WriteBeginCommand: %v", err)
	}
	if st, msg, _, err := protocol.ReadResponse(conn); err != nil || st != protocol.StatusOk {
		t.Fatalf("BEGIN failed: st=%v msg=%s err=%v", st, msg, err)
	}
	docTx, _ := bson.Marshal(bson.M{"title": "via-tx-set", "created_at": wantTS + 1})
	if err := protocol.WriteCollectionItemSetCommand(conn, strictCol, "k_tx", docTx); err != nil {
		t.Fatalf("Tx WriteCollectionItemSetCommand: %v", err)
	}
	if st, msg, _, err := protocol.ReadResponse(conn); err != nil || st != protocol.StatusOk {
		t.Fatalf("Tx.Set failed: st=%v msg=%s err=%v", st, msg, err)
	}
	if err := protocol.WriteCommitCommand(conn); err != nil {
		t.Fatalf("WriteCommitCommand: %v", err)
	}
	if st, msg, _, err := protocol.ReadResponse(conn); err != nil || st != protocol.StatusOk {
		t.Fatalf("Tx COMMIT with client int64 created_at failed: st=%v msg=%s err=%v", st, msg, err)
	}

	// 1c. Bulk SetMany
	manyPayload, _ := bson.Marshal(bson.M{
		"array": bson.A{
			bson.M{"_id": "k_many", "title": "via-set-many", "created_at": wantTS + 2},
		},
	})
	if err := protocol.WriteCollectionItemSetManyCommand(conn, strictCol, manyPayload); err != nil {
		t.Fatalf("WriteCollectionItemSetManyCommand: %v", err)
	}
	if st, msg, _, err := protocol.ReadResponse(conn); err != nil || st != protocol.StatusOk {
		t.Fatalf("SetMany with client int64 created_at failed: st=%v msg=%s err=%v", st, msg, err)
	}

	// Verify all 3 keys persisted exact int64 created_at
	wantByKey := map[string]int64{
		"k_set":  wantTS,
		"k_tx":   wantTS + 1,
		"k_many": wantTS + 2,
	}
	for k, wantVal := range wantByKey {
		if err := protocol.WriteCollectionItemGetCommand(conn, strictCol, k); err != nil {
			t.Fatalf("Get %s: %v", k, err)
		}
		st, msg, data, err := protocol.ReadResponse(conn)
		if err != nil || st != protocol.StatusOk {
			t.Fatalf("Get %s failed: st=%v msg=%s err=%v", k, st, msg, err)
		}
		rv := bson.Raw(data).Lookup("created_at")
		if rv.Type != bsontype.Int64 || rv.Int64() != wantVal {
			t.Fatalf("key %s: expected int64 created_at=%d, got type=%s raw=%v", k, wantVal, rv.Type, rv)
		}
	}

	// 2. Auto-generated UTC datetime when client omits created_at across Set, Tx.Set, and SetMany
	const autoCol = "auto_created_at_utc"
	if err := protocol.WriteCollectionCreateCommand(conn, autoCol); err != nil {
		t.Fatalf("WriteCollectionCreateCommand: %v", err)
	}
	if st, msg, _, err := protocol.ReadResponse(conn); err != nil || st != protocol.StatusOk {
		t.Fatalf("create %s failed: st=%v msg=%s err=%v", autoCol, st, msg, err)
	}

	docAutoSet, _ := bson.Marshal(bson.M{"title": "auto-set"})
	_ = protocol.WriteCollectionItemSetCommand(conn, autoCol, "a_set", docAutoSet)
	if st, msg, _, err := protocol.ReadResponse(conn); err != nil || st != protocol.StatusOk {
		t.Fatalf("auto Set failed: st=%v msg=%s err=%v", st, msg, err)
	}

	_ = protocol.WriteBeginExCommand(conn, nil)
	if st, msg, _, err := protocol.ReadResponse(conn); err != nil || st != protocol.StatusOk {
		t.Fatalf("auto BEGIN failed: st=%v msg=%s err=%v", st, msg, err)
	}
	docAutoTx, _ := bson.Marshal(bson.M{"title": "auto-tx"})
	_ = protocol.WriteCollectionItemSetCommand(conn, autoCol, "a_tx", docAutoTx)
	if st, msg, _, err := protocol.ReadResponse(conn); err != nil || st != protocol.StatusOk {
		t.Fatalf("auto Tx.Set failed: st=%v msg=%s err=%v", st, msg, err)
	}
	_ = protocol.WriteCommitCommand(conn)
	if st, msg, _, err := protocol.ReadResponse(conn); err != nil || st != protocol.StatusOk {
		t.Fatalf("auto COMMIT failed: st=%v msg=%s err=%v", st, msg, err)
	}

	manyAutoPayload, _ := bson.Marshal(bson.M{
		"array": bson.A{bson.M{"_id": "a_many", "title": "auto-many"}},
	})
	_ = protocol.WriteCollectionItemSetManyCommand(conn, autoCol, manyAutoPayload)
	if st, msg, _, err := protocol.ReadResponse(conn); err != nil || st != protocol.StatusOk {
		t.Fatalf("auto SetMany failed: st=%v msg=%s err=%v", st, msg, err)
	}

	for _, k := range []string{"a_set", "a_tx", "a_many"} {
		_ = protocol.WriteCollectionItemGetCommand(conn, autoCol, k)
		st, msg, data, err := protocol.ReadResponse(conn)
		if err != nil || st != protocol.StatusOk {
			t.Fatalf("Get %s failed: st=%v msg=%s err=%v", k, st, msg, err)
		}
		rv := bson.Raw(data).Lookup("created_at")
		if rv.Type != bsontype.DateTime {
			t.Fatalf("key %s: expected auto-generated UTC datetime created_at, got type=%s", k, rv.Type)
		}
	}
}

type capturingLogHandler struct {
	mu      sync.Mutex
	records []slog.Record
}

func (c *capturingLogHandler) Enabled(_ context.Context, _ slog.Level) bool { return true }
func (c *capturingLogHandler) Handle(_ context.Context, r slog.Record) error {
	c.mu.Lock()
	c.records = append(c.records, r.Clone())
	c.mu.Unlock()
	return nil
}
func (c *capturingLogHandler) WithAttrs(_ []slog.Attr) slog.Handler { return c }
func (c *capturingLogHandler) WithGroup(_ string) slog.Handler      { return c }

func TestPostStress_HandleCommitLogsExpectedConflictsAtDebugOnly(t *testing.T) {
	env := setupHandlerTestEnv(t)

	prevLogger := slog.Default()
	capH := &capturingLogHandler{}
	slog.SetDefault(slog.New(capH))
	defer slog.SetDefault(prevLogger)

	conn1, close1 := env.startSession(t, false)
	defer close1()
	conn2, close2 := env.startSession(t, false)
	defer close2()

	negotiateV2AndLogin(t, conn1, "admin", "adminpass")
	negotiateV2AndLogin(t, conn2, "admin", "adminpass")

	const col = "tx_log_test"
	_ = protocol.WriteCollectionCreateCommand(conn1, col)
	if st, _, _, err := protocol.ReadResponse(conn1); err != nil || st != protocol.StatusOk {
		t.Fatalf("create col failed: st=%v err=%v", st, err)
	}
	idxSpec, _ := bson.Marshal(store.IndexSpec{
		Name:   "idx_uniq_code",
		Fields: []store.IndexFieldSpec{{Field: "code", Direction: "asc"}},
		Unique: true,
	})
	_ = protocol.WriteIndexCreateExCommand(conn1, col, idxSpec)
	if st, _, _, err := protocol.ReadResponse(conn1); err != nil || st != protocol.StatusOk {
		t.Fatalf("create unique index failed: st=%v err=%v", st, err)
	}
	schemaBytes, _ := bson.Marshal(store.CollectionSchema{
		Mode:     "strict",
		Required: []string{"code"},
		Properties: map[string]store.PropertySchema{
			"code": {Type: "string"},
		},
	})
	_ = protocol.WriteCollectionSchemaSetCommand(conn1, col, schemaBytes)
	if st, _, _, err := protocol.ReadResponse(conn1); err != nil || st != protocol.StatusOk {
		t.Fatalf("set schema failed: st=%v err=%v", st, err)
	}

	seedDoc, _ := bson.Marshal(bson.M{"code": "C1", "v": 1})
	_ = protocol.WriteCollectionItemSetCommand(conn1, col, "k1", seedDoc)
	if st, _, _, err := protocol.ReadResponse(conn1); err != nil || st != protocol.StatusOk {
		t.Fatalf("seed k1 failed: st=%v err=%v", st, err)
	}

	// Reset captured records before triggering expected commit conflicts
	capH.mu.Lock()
	capH.records = nil
	capH.mu.Unlock()

	// 1. ErrKeyExists inside Tx Commit
	_ = protocol.WriteBeginExCommand(conn1, nil)
	_, _, _, _ = protocol.ReadResponse(conn1)
	_ = protocol.WriteCollectionItemSetCommand(conn1, col, "k1", seedDoc)
	_, _, _, _ = protocol.ReadResponse(conn1)
	_ = protocol.WriteCommitCommand(conn1)
	st, _, data, _ := protocol.ReadResponse(conn1)
	if st == protocol.StatusOk || decodeStructErr(data).Code != protocol.ErrCodeKeyExists {
		t.Fatalf("expected ERR_KEY_EXISTS on duplicate key commit, got st=%v code=%q", st, decodeStructErr(data).Code)
	}

	// 2. ErrUniqueViolation inside Tx Commit
	_ = protocol.WriteBeginExCommand(conn1, nil)
	_, _, _, _ = protocol.ReadResponse(conn1)
	dupUniqDoc, _ := bson.Marshal(bson.M{"code": "C1"})
	_ = protocol.WriteCollectionItemSetCommand(conn1, col, "k2", dupUniqDoc)
	_, _, _, _ = protocol.ReadResponse(conn1)
	_ = protocol.WriteCommitCommand(conn1)
	st, _, data, _ = protocol.ReadResponse(conn1)
	if st == protocol.StatusOk || decodeStructErr(data).Code != protocol.ErrCodeUniqueViolation {
		t.Fatalf("expected ERR_UNIQUE_VIOLATION on commit, got st=%v code=%q", st, decodeStructErr(data).Code)
	}

	// 3. ErrSchemaViolation inside Tx Commit
	_ = protocol.WriteBeginExCommand(conn1, nil)
	_, _, _, _ = protocol.ReadResponse(conn1)
	badSchemaDoc, _ := bson.Marshal(bson.M{"code": 12345})
	_ = protocol.WriteCollectionItemSetCommand(conn1, col, "k3", badSchemaDoc)
	_, _, _, _ = protocol.ReadResponse(conn1)
	_ = protocol.WriteCommitCommand(conn1)
	st, _, data, _ = protocol.ReadResponse(conn1)
	if st == protocol.StatusOk || decodeStructErr(data).Code != protocol.ErrCodeSchemaViolation {
		t.Fatalf("expected ERR_SCHEMA_VIOLATION on commit, got st=%v code=%q", st, decodeStructErr(data).Code)
	}

	// 4. ErrMVCCConflict inside Tx Commit (tx1 & tx2 both update k1)
	_ = protocol.WriteBeginExCommand(conn1, nil)
	_, _, _, _ = protocol.ReadResponse(conn1)
	_ = protocol.WriteBeginExCommand(conn2, nil)
	_, _, _, _ = protocol.ReadResponse(conn2)

	patch1, _ := bson.Marshal(bson.M{"update": bson.M{"$set": bson.M{"v": 2}}})
	patch2, _ := bson.Marshal(bson.M{"update": bson.M{"$set": bson.M{"v": 3}}})
	_ = protocol.WriteCollectionItemMutateCommand(conn1, col, "k1", patch1)
	_, _, _, _ = protocol.ReadResponse(conn1)
	_ = protocol.WriteCommitCommand(conn1)
	if st1, msg1, _, err := protocol.ReadResponse(conn1); err != nil || st1 != protocol.StatusOk {
		t.Fatalf("tx1 commit failed: st=%v msg=%s err=%v", st1, msg1, err)
	}

	_ = protocol.WriteCollectionItemMutateCommand(conn2, col, "k1", patch2)
	_, _, _, _ = protocol.ReadResponse(conn2)
	_ = protocol.WriteCommitCommand(conn2)
	st, _, data, _ = protocol.ReadResponse(conn2)
	if st == protocol.StatusOk || decodeStructErr(data).Code != protocol.ErrCodeMVCCConflict {
		t.Fatalf("expected ERR_MVCC_CONFLICT on tx2 commit, got st=%v code=%q", st, decodeStructErr(data).Code)
	}

	capH.mu.Lock()
	defer capH.mu.Unlock()
	errCount := 0
	debugExpectedCount := 0
	for _, r := range capH.records {
		if r.Level >= slog.LevelError {
			errCount++
			t.Errorf("unexpected ERROR log on expected tx conflict: msg=%q", r.Message)
		}
		if r.Level == slog.LevelDebug && r.Message == "Transaction commit rejected due to expected conflict or constraint" {
			debugExpectedCount++
		}
	}
	if errCount != 0 {
		t.Fatalf("expected 0 ERROR logs for expected tx conflicts, got %d", errCount)
	}
	if debugExpectedCount < 4 {
		t.Fatalf("expected >=4 DEBUG logs for expected tx conflicts, got %d", debugExpectedCount)
	}
}
