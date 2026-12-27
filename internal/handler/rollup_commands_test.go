package handler

import (
	"context"
	"testing"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/protocol"
	"lunadb/internal/store"
)

func execWireRollupCreate(t *testing.T, conn interface {
	Write([]byte) (int, error)
	Read([]byte) (int, error)
}, col string, spec bson.M) (protocol.ResponseStatus, string, store.RollupSpec) {
	t.Helper()
	b, err := bson.Marshal(spec)
	if err != nil {
		t.Fatalf("marshal rollup spec: %v", err)
	}
	if err := protocol.WriteRollupCreateCommand(conn, col, b); err != nil {
		t.Fatalf("WriteRollupCreateCommand: %v", err)
	}
	st, msg, data, err := protocol.ReadResponse(conn)
	if err != nil {
		t.Fatalf("ReadResponse: %v", err)
	}
	var out store.RollupSpec
	if st == protocol.StatusOk && len(data) > 0 {
		_ = bson.Unmarshal(data, &out)
	}
	return st, msg, out
}

func TestRollupWireOpcodes41To44_And_AutoQueryRewrite(t *testing.T) {
	env := setupHandlerTestEnv(t)
	col, err := env.cm.CreateCollection("events_r")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	batch := map[string][]byte{
		"e1": func() []byte { b, _ := bson.Marshal(bson.M{"_id": "e1", "region": "us", "status": "ok", "rev": float64(10.5)}); return b }(),
		"e2": func() []byte { b, _ := bson.Marshal(bson.M{"_id": "e2", "region": "us", "status": "ok", "rev": float64(19.5)}); return b }(),
		"e3": func() []byte { b, _ := bson.Marshal(bson.M{"_id": "e3", "region": "eu", "status": "ok", "rev": float64(7.25)}); return b }(),
		"e4": func() []byte { b, _ := bson.Marshal(bson.M{"_id": "e4", "region": "eu", "status": "fail", "rev": float64(999)}); return b }(),
	}
	if _, _, err := col.SetMany(batch); err != nil {
		t.Fatalf("SetMany: %v", err)
	}

	conn, cleanup := env.startSession(t, false)
	defer cleanup()
	_, _ = authClient(t, conn, "admin", "adminpass")

	// 1. Opcode 41: CmdRollupCreate
	st, msg, created := execWireRollupCreate(t, conn, "events_r", bson.M{
		"name":           "rev_by_region",
		"group_by":       bson.A{"region"},
		"partial_filter": bson.M{"field": "status", "op": "=", "value": "ok"},
		"metrics": bson.A{
			bson.M{"alias": "cnt", "func": "count", "field": "*"},
			bson.M{"alias": "total_rev", "func": "sum", "field": "rev"},
		},
	})
	if st != protocol.StatusOk || created.State != store.RollupStateReady {
		t.Fatalf("CmdRollupCreate failed: st=%v msg=%s spec=%+v", st, msg, created)
	}

	// 2. Opcode 42: CmdRollupList
	if err := protocol.WriteRollupListCommand(conn, "events_r"); err != nil {
		t.Fatalf("WriteRollupListCommand: %v", err)
	}
	st, msg, data, err := protocol.ReadResponse(conn)
	if err != nil || st != protocol.StatusOk {
		t.Fatalf("CmdRollupList failed: st=%v msg=%s err=%v", st, msg, err)
	}
	var listEnv struct {
		Rollups []store.RollupSpec `bson:"rollups"`
	}
	if err := bson.Unmarshal(data, &listEnv); err != nil || len(listEnv.Rollups) != 1 || listEnv.Rollups[0].Name != "rev_by_region" {
		t.Fatalf("unexpected rollup list: %+v err=%v", listEnv, err)
	}

	// 3. Opcode 44: CmdRollupQuery with HAVING + ORDER BY
	qBytes, _ := bson.Marshal(bson.M{
		"having":   bson.M{"field": "total_rev", "op": ">", "value": 10},
		"order_by": bson.A{bson.M{"field": "region", "direction": "asc"}},
	})
	if err := protocol.WriteRollupQueryCommand(conn, "events_r", "rev_by_region", qBytes); err != nil {
		t.Fatalf("WriteRollupQueryCommand: %v", err)
	}
	st, msg, data, err = protocol.ReadResponse(conn)
	if err != nil || st != protocol.StatusOk {
		t.Fatalf("CmdRollupQuery failed: st=%v msg=%s err=%v", st, msg, err)
	}
	var qEnv bson.M
	_ = bson.Unmarshal(data, &qEnv)
	qRows := qEnv["results"].(bson.A)
	if len(qRows) != 1 || qRows[0].(bson.M)["region"] != "us" || qRows[0].(bson.M)["total_rev"] != float64(30) {
		t.Fatalf("unexpected CmdRollupQuery rows: %v", qRows)
	}

	// 4. Automatic CmdCollectionQuery rewrite -> Materialized Rollup Scan!
	st, msg, expRes := execWireQuery(t, conn, "events_r", bson.M{
		"explain":  true,
		"filter":   bson.M{"field": "status", "op": "=", "value": "ok"},
		"group_by": bson.A{"region"},
		"aggregations": bson.M{
			"c": bson.M{"func": "count", "field": "*"},
			"s": bson.M{"func": "sum", "field": "rev"},
		},
	})
	if st != protocol.StatusOk {
		t.Fatalf("EXPLAIN failed: %v %s", st, msg)
	}
	exp := expRes["results"].(bson.A)[0].(bson.M)
	if exp["scan_type"] != "Materialized Rollup Scan" || exp["rollup_used"] != "rev_by_region" || exp["covering_index"] != true {
		t.Fatalf("expected Materialized Rollup Scan auto-rewrite, got %v", exp)
	}

	st, msg, rewRes := execWireQuery(t, conn, "events_r", bson.M{
		"filter":   bson.M{"field": "status", "op": "=", "value": "ok"},
		"group_by": bson.A{"region"},
		"aggregations": bson.M{
			"c": bson.M{"func": "count", "field": "*"},
			"s": bson.M{"func": "sum", "field": "rev"},
		},
		"order_by": bson.A{bson.M{"field": "region", "direction": "asc"}},
	})
	if st != protocol.StatusOk {
		t.Fatalf("auto-rewritten query failed: %v %s", st, msg)
	}
	rRows := rewRes["results"].(bson.A)
	if len(rRows) != 2 || rRows[0].(bson.M)["region"] != "eu" || rRows[0].(bson.M)["s"] != float64(7.25) || rRows[1].(bson.M)["s"] != float64(30) {
		t.Fatalf("unexpected auto-rewritten query results: %v", rRows)
	}

	// Non-matching filter must fall back cleanly (NOT use partial rollup!).
	st, _, expFallback := execWireQuery(t, conn, "events_r", bson.M{
		"explain":      true,
		"group_by":     bson.A{"region"},
		"aggregations": bson.M{"c": bson.M{"func": "count", "field": "*"}},
	})
	if st != protocol.StatusOk || expFallback["results"].(bson.A)[0].(bson.M)["scan_type"] == "Materialized Rollup Scan" {
		t.Fatalf("expected non-matching query to fall back from partial rollup, got %v", expFallback)
	}

	// Dirty TX guard must disable rollup rewrite.
	txID, _ := env.tm.BeginEx(store.TxOptions{})
	defer func() { _ = env.tm.Rollback(txID) }()
	bNew, _ := bson.Marshal(bson.M{"_id": "e5", "region": "eu", "status": "ok", "rev": float64(1)})
	_ = env.tm.RecordWrite(txID, store.WriteOperation{Collection: "events_r", Key: "e5", Value: bNew, OpType: store.OpTypeSet})
	txH := &ConnectionHandler{CollectionManager: env.cm, TransactionManager: env.tm, CurrentTransactionID: txID, IsAuthenticated: true, IsRoot: true, sessionCheckedThisCmd: true}
	if _, _, _, okR := txH.matchReadyRollupForQuery(col, &Query{
		Filter:       map[string]any{"field": "status", "op": "=", "value": "ok"},
		GroupBy:      []string{"region"},
		Aggregations: map[string]Aggregation{"c": {Func: "count", Field: "*"}},
	}); okR {
		t.Fatal("expected dirty TX to disable rollup auto-rewrite")
	}
	_ = context.Background()

	// 5. Opcode 43: CmdRollupDelete
	if err := protocol.WriteRollupDeleteCommand(conn, "events_r", "rev_by_region"); err != nil {
		t.Fatalf("WriteRollupDeleteCommand: %v", err)
	}
	st, msg, _, err = protocol.ReadResponse(conn)
	if err != nil || st != protocol.StatusOk {
		t.Fatalf("CmdRollupDelete failed: st=%v msg=%s err=%v", st, msg, err)
	}
	if len(col.ListRollups()) != 0 {
		t.Fatal("expected rollup list empty after CmdRollupDelete")
	}
}
