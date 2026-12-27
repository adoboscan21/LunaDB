package handler

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/protocol"
	"lunadb/internal/store"
)

func TestValidateQuery_RejectsGroupByWithLookupsProjectionCountDistinct(t *testing.T) {
	env := setupHandlerTestEnv(t)
	h := &ConnectionHandler{CollectionManager: env.cm, TransactionManager: env.tm, IsAuthenticated: true, IsRoot: true}
	cases := []*Query{
		{GroupBy: []string{"cat"}, Projection: []string{"cat"}},
		{GroupBy: []string{"cat"}, Count: true},
		{GroupBy: []string{"cat"}, Distinct: "cat"},
		{GroupBy: []string{"cat"}, Lookups: []LookupClause{{FromCollection: "other", LocalField: "x", ForeignField: "_id", As: "o"}}},
		{Aggregations: map[string]Aggregation{"c": {Func: "count", Field: "*"}}, Projection: []string{"_id"}},
	}
	for i, q := range cases {
		if err := h.validateAndAuthorizeQuery(q); !errors.Is(err, errQueryBadRequest) {
			t.Fatalf("case %d: expected errQueryBadRequest, got %v", i, err)
		}
	}
}

func TestKeyOnlyCoveringGroupBy_RejectsSUMForInt64Precision(t *testing.T) {
	env := setupHandlerTestEnv(t)
	h := &ConnectionHandler{CollectionManager: env.cm, TransactionManager: env.tm, IsAuthenticated: true, IsRoot: true}
	col, err := env.cm.CreateCollection("big_int_sum")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	if _, err := col.CreateIndexEx(context.Background(), store.IndexSpec{
		Name:   "idx_grp_amt",
		Fields: []store.IndexFieldSpec{{Field: "grp", Direction: "asc"}, {Field: "amt", Direction: "asc"}},
	}); err != nil {
		t.Fatalf("CreateIndexEx: %v", err)
	}
	d1, _ := bson.Marshal(bson.M{"_id": "1", "grp": "a", "amt": int64((1 << 53) + 1)})
	d2, _ := bson.Marshal(bson.M{"_id": "2", "grp": "a", "amt": int64(1)})
	_ = col.Set("1", d1)
	_ = col.Set("2", d2)

	q := &Query{
		GroupBy:      []string{"grp"},
		Aggregations: map[string]Aggregation{"total": {Func: "sum", Field: "amt"}},
	}
	if plan := planCompositeAggIndexScan(h, col, q); plan != nil {
		t.Fatalf("expected key-only plan to reject SUM to preserve int64 > 2^53 precision, got %+v", plan)
	}
	res, _, err := h.processCollectionQueryWithStoreEx("big_int_sum", col, q)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	rows := res.([]bson.M)
	if len(rows) != 1 || rows[0]["total"] != int64((1<<53)+2) {
		t.Fatalf("expected exact int64 %d, got %#v", int64((1<<53)+2), rows)
	}
}

func TestMGET_RejectsEmptyKeyAndEnforcesByteBudget(t *testing.T) {
	env := setupHandlerTestEnv(t)
	h := &ConnectionHandler{CollectionManager: env.cm, TransactionManager: env.tm, IsAuthenticated: true, IsRoot: true, sessionCheckedThisCmd: true}
	col, _ := env.cm.CreateCollection("mget_limits")
	big := make([]byte, 200*1024)
	for i := range big {
		big[i] = 'a'
	}
	doc1, _ := bson.Marshal(bson.M{"_id": "d1", "blob": string(big)})
	doc2, _ := bson.Marshal(bson.M{"_id": "d2", "blob": string(big)})
	_ = col.Set("d1", doc1)
	_ = col.Set("d2", doc2)

	// Empty key rejected with StatusBadRequest.
	var reqBuf bytes.Buffer
	if err := protocol.WriteCollectionItemGetManyCommand(&reqBuf, "mget_limits", []string{"d1", ""}); err != nil {
		t.Fatalf("WriteCollectionItemGetManyCommand: %v", err)
	}
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.handleCollectionItemGetMany(bytes.NewReader(reqBuf.Bytes()[1:]), c2)
	}()
	st, _, _, err := protocol.ReadResponse(c1)
	<-done
	if err != nil || st != protocol.StatusBadRequest {
		t.Fatalf("expected StatusBadRequest for empty key, got status=%v err=%v", st, err)
	}

	// Oversized MGET response aborted cleanly by MaxQueryMemoryMB quota.
	prevQuota := store.GetEngine().GetQuota()
	store.GetEngine().SetQuota(store.RuntimeQuota{MaxQueryMemoryMB: 1})
	defer store.GetEngine().SetQuota(prevQuota)

	bigKeys := []string{"d1", "d2"}
	for i := 3; i <= 8; i++ {
		id := string(rune('a'+i)) + "_big"
		raw, _ := bson.Marshal(bson.M{"_id": id, "blob": string(big)})
		_ = col.Set(id, raw)
		bigKeys = append(bigKeys, id)
	}
	reqBuf.Reset()
	_ = protocol.WriteCollectionItemGetManyCommand(&reqBuf, "mget_limits", bigKeys)
	p1, p2 := net.Pipe()
	defer p1.Close()
	defer p2.Close()
	done2 := make(chan struct{})
	go func() {
		defer close(done2)
		h.handleCollectionItemGetMany(bytes.NewReader(reqBuf.Bytes()[1:]), p2)
	}()
	st2, _, data2, err2 := protocol.ReadResponse(p1)
	<-done2
	if err2 != nil || st2 != protocol.StatusError || !bytes.Contains(data2, []byte(protocol.ErrCodeResourceExhausted)) {
		t.Fatalf("expected StatusError ERR_RESOURCE_EXHAUSTED, got st=%v err=%v data=%q", st2, err2, string(data2))
	}
}

func TestWriteResponse_OversizedFrameReturnsStatusError(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()
	h := &ConnectionHandler{Timeouts: ConnectionTimeouts{WriteTimeout: 2 * time.Second}}
	h.bw = bufio.NewWriterSize(c2, 4096)

	done := make(chan struct{})
	go func() {
		defer close(done)
		oversized := make([]byte, int(protocol.MaxBytesLen)+1)
		h.writeResponse(c2, protocol.StatusOk, "OK", oversized)
	}()
	st, msg, _, err := protocol.ReadResponse(c1)
	<-done
	if err != nil || st != protocol.StatusError {
		t.Fatalf("expected StatusError for oversized frame, got st=%v msg=%q err=%v", st, msg, err)
	}
}

func TestRollupQuery_ValidatesOrderByDirection(t *testing.T) {
	env := setupHandlerTestEnv(t)
	h := &ConnectionHandler{CollectionManager: env.cm, TransactionManager: env.tm, IsAuthenticated: true, IsRoot: true, sessionCheckedThisCmd: true}
	_, _ = env.cm.CreateCollection("rol_ob")
	qBytes, _ := bson.Marshal(bson.M{
		"order_by": []bson.M{{"field": "grp", "direction": "sideways"}},
	})
	var buf bytes.Buffer
	_ = protocol.WriteRollupQueryCommand(&buf, "rol_ob", "r1", qBytes)
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.handleRollupQuery(bytes.NewReader(buf.Bytes()[1:]), c2)
	}()
	st, msg, _, err := protocol.ReadResponse(c1)
	<-done
	if err != nil || st != protocol.StatusBadRequest {
		t.Fatalf("expected StatusBadRequest for invalid order_by direction, got st=%v msg=%q err=%v", st, msg, err)
	}
}

func TestJoin_FlattensNestedArraysAndDeduplicatesParentTokens(t *testing.T) {
	doc := bson.M{
		"_id":  "p1",
		"refs": bson.A{"a", bson.A{"b", "a"}, []any{"c", "b"}},
	}
	targets := extractScalarJoinTargets(doc, "refs")
	if len(targets) != 5 {
		t.Fatalf("expected flattened 5 targets, got %v", targets)
	}
	// Verify dedup inside executeLookupsDepth yields each child once per parent.
	env := setupHandlerTestEnv(t)
	h := &ConnectionHandler{CollectionManager: env.cm, TransactionManager: env.tm, IsAuthenticated: true, IsRoot: true, sessionCheckedThisCmd: true}
	childCol, _ := env.cm.CreateCollection("join_kids")
	for _, id := range []string{"a", "b", "c"} {
		raw, _ := bson.Marshal(bson.M{"_id": id, "name": "kid_" + id})
		_ = childCol.Set(id, raw)
	}
	parents := []bson.M{doc}
	budget := newQueryBudget(context.Background(), &Query{})
	defer budget.Close()
	if err := h.executeLookups(budget, parents, []LookupClause{
		{FromCollection: "join_kids", LocalField: "refs", ForeignField: "_id", As: "kids"},
	}); err != nil {
		t.Fatalf("executeLookups: %v", err)
	}
	kids := parents[0]["kids"].([]bson.M)
	if len(kids) != 3 {
		t.Fatalf("expected 3 unique joined kids, got %v", kids)
	}
}
