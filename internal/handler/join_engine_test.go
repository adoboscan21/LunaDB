package handler

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/store"
)

func TestBatchedIndexJoin_2LevelNested_FilterOrderLimitProjection(t *testing.T) {
	env := setupHandlerTestEnv(t)
	h := &ConnectionHandler{CollectionManager: env.cm, TransactionManager: env.tm, IsAuthenticated: true, IsRoot: true, sessionCheckedThisCmd: true}
	ctx := context.Background()

	users, _ := env.cm.CreateCollection("users")
	orders, _ := env.cm.CreateCollection("orders")
	items, _ := env.cm.CreateCollection("order_items")

	if _, err := orders.CreateIndexEx(ctx, store.IndexSpec{
		Name:   "idx_orders_uid",
		Fields: []store.IndexFieldSpec{{Field: "user_id", Direction: "asc"}},
	}); err != nil {
		t.Fatalf("CreateIndexEx orders: %v", err)
	}
	if _, err := items.CreateIndexEx(ctx, store.IndexSpec{
		Name:   "idx_items_oid",
		Fields: []store.IndexFieldSpec{{Field: "order_id", Direction: "asc"}},
	}); err != nil {
		t.Fatalf("CreateIndexEx items: %v", err)
	}

	mustInsert := func(col store.DataStore, id string, doc bson.M) {
		raw, err := bson.Marshal(doc)
		if err != nil {
			t.Fatalf("marshal %s: %v", id, err)
		}
		if err := col.Insert(id, raw); err != nil {
			t.Fatalf("insert %s: %v", id, err)
		}
	}

	mustInsert(users, "u1", bson.M{"_id": "u1", "name": "Alice"})
	mustInsert(users, "u2", bson.M{"_id": "u2", "name": "Bob"})

	mustInsert(orders, "o1", bson.M{"_id": "o1", "user_id": "u1", "status": "paid", "total": int64(50), "secret": "x"})
	mustInsert(orders, "o2", bson.M{"_id": "o2", "user_id": "u1", "status": "paid", "total": int64(200), "secret": "y"})
	mustInsert(orders, "o3", bson.M{"_id": "o3", "user_id": "u1", "status": "paid", "total": int64(120), "secret": "z"})
	mustInsert(orders, "o4", bson.M{"_id": "o4", "user_id": "u1", "status": "cancelled", "total": int64(999), "secret": "w"})
	mustInsert(orders, "o5", bson.M{"_id": "o5", "user_id": "u2", "status": "paid", "total": int64(80), "secret": "k"})

	mustInsert(items, "i1", bson.M{"_id": "i1", "order_id": "o2", "sku": "SKU-B"})
	mustInsert(items, "i2", bson.M{"_id": "i2", "order_id": "o2", "sku": "SKU-A"})
	mustInsert(items, "i3", bson.M{"_id": "i3", "order_id": "o3", "sku": "SKU-C"})
	mustInsert(items, "i4", bson.M{"_id": "i4", "order_id": "o5", "sku": "SKU-D"})

	lim2 := 2
	q := &Query{
		OrderBy: []OrderByClause{{Field: "_id", Direction: "asc"}},
		Lookups: []LookupClause{
			{
				FromCollection: "orders",
				LocalField:     "_id",
				ForeignField:   "user_id",
				As:             "orders",
				Filter:         map[string]any{"field": "status", "op": "=", "value": "paid"},
				OrderBy:        []OrderByClause{{Field: "total", Direction: "desc"}},
				Limit:          &lim2,
				Projection:     []string{"total", "status"},
				Lookups: []LookupClause{
					{
						FromCollection: "order_items",
						LocalField:     "_id",
						ForeignField:   "order_id",
						As:             "items",
						OrderBy:        []OrderByClause{{Field: "sku", Direction: "asc"}},
						Projection:     []string{"sku"},
					},
				},
			},
		},
	}

	expRes, err := h.explainQuery("users", users, q)
	if err != nil {
		t.Fatalf("explainQuery: %v", err)
	}
	jp, ok := expRes.([]bson.M)[0]["join_plans"].([]bson.M)
	if !ok || len(jp) != 2 {
		t.Fatalf("expected 2 join_plans in EXPLAIN, got %#v", expRes)
	}
	if jp[0]["strategy"] != "Batched Index Join" || jp[0]["depth"] != 1 || jp[0]["index_used"] != "idx_orders_uid" {
		t.Fatalf("unexpected join_plans[0]: %v", jp[0])
	}
	if jp[1]["strategy"] != "Batched Index Join" || jp[1]["depth"] != 2 || jp[1]["index_used"] != "idx_items_oid" {
		t.Fatalf("unexpected join_plans[1]: %v", jp[1])
	}

	res, _, err := h.processCollectionQueryWithStoreEx("users", users, q)
	if err != nil {
		t.Fatalf("nested lookup query failed: %v", err)
	}
	docs := res.([]bson.M)
	if len(docs) != 2 {
		t.Fatalf("expected 2 users, got %d", len(docs))
	}
	if _, leaked := docs[0]["items"]; leaked {
		t.Fatalf("nested lookup leaked onto root user document: %v", docs[0])
	}
	aliceOrders := docs[0]["orders"].([]bson.M)
	if len(aliceOrders) != 2 {
		t.Fatalf("expected 2 paid orders for Alice (limit 2), got %v", aliceOrders)
	}
	if aliceOrders[0]["total"] != int64(200) || aliceOrders[1]["total"] != int64(120) {
		t.Fatalf("expected Alice orders sorted DESC [200, 120], got %v", aliceOrders)
	}
	if _, hasSecret := aliceOrders[0]["secret"]; hasSecret {
		t.Fatalf("projection failed to strip 'secret' from nested order: %v", aliceOrders[0])
	}
	o2Items := aliceOrders[0]["items"].([]bson.M)
	if len(o2Items) != 2 || o2Items[0]["sku"] != "SKU-A" || o2Items[1]["sku"] != "SKU-B" {
		t.Fatalf("expected o2 items sorted ASC [SKU-A, SKU-B], got %v", o2Items)
	}
	o3Items := aliceOrders[1]["items"].([]bson.M)
	if len(o3Items) != 1 || o3Items[0]["sku"] != "SKU-C" {
		t.Fatalf("expected o3 items [SKU-C], got %v", o3Items)
	}
	bobOrders := docs[1]["orders"].([]bson.M)
	if len(bobOrders) != 1 || bobOrders[0]["total"] != int64(80) {
		t.Fatalf("expected 1 paid order for Bob, got %v", bobOrders)
	}
	if len(bobOrders[0]["items"].([]bson.M)) != 1 || bobOrders[0]["items"].([]bson.M)[0]["sku"] != "SKU-D" {
		t.Fatalf("expected o5 item [SKU-D], got %v", bobOrders[0]["items"])
	}
}

func TestBatchedIndexJoin_CoveringIndexZeroNSDataReads(t *testing.T) {
	env := setupHandlerTestEnv(t)
	h := &ConnectionHandler{CollectionManager: env.cm, TransactionManager: env.tm, IsAuthenticated: true, IsRoot: true, sessionCheckedThisCmd: true}
	ctx := context.Background()

	users, _ := env.cm.CreateCollection("cov_users")
	orders, _ := env.cm.CreateCollection("cov_orders")
	spec, err := orders.CreateIndexEx(ctx, store.IndexSpec{
		Name:    "idx_uid_cov",
		Fields:  []store.IndexFieldSpec{{Field: "user_id", Direction: "asc"}},
		Include: []string{"total", "status"},
	})
	if err != nil {
		t.Fatalf("CreateIndexEx: %v", err)
	}
	uRaw, _ := bson.Marshal(bson.M{"_id": "u1", "name": "Alice"})
	_ = users.Insert("u1", uRaw)
	for i := 0; i < 4; i++ {
		status := "paid"
		if i%2 == 0 {
			status = "pending"
		}
		oRaw, _ := bson.Marshal(bson.M{"_id": fmt.Sprintf("o_%d", i), "user_id": "u1", "total": int64(i * 10), "status": status})
		_ = orders.Insert(fmt.Sprintf("o_%d", i), oRaw)
	}

	lk := LookupClause{
		FromCollection: "cov_orders",
		LocalField:     "_id",
		ForeignField:   "user_id",
		As:             "orders",
		Filter:         map[string]any{"field": "status", "op": "=", "value": "paid"},
		Projection:     []string{"_id", "total", "status"},
	}

	// Verify EXPLAIN reports Batched Index Join + covering_index=true
	expRes, err := h.explainQuery("cov_users", users, &Query{Lookups: []LookupClause{lk}})
	if err != nil {
		t.Fatalf("explainQuery: %v", err)
	}
	jp := expRes.([]bson.M)[0]["join_plans"].([]bson.M)[0]
	if jp["strategy"] != "Batched Index Join" || jp["covering_index"] != true {
		t.Fatalf("expected covering Batched Index Join in EXPLAIN, got %v", jp)
	}

	// Verify zero NSData reads via aggSpyDataStore directly on executeBatchedIndexJoin!
	spyOrders := &aggSpyDataStore{DataStore: orders}
	tok, _ := joinKeyToken("u1")
	out := make(map[string][]bson.Raw)
	budget := newQueryBudget(ctx, &Query{})
	defer budget.Close()
	if err := h.executeBatchedIndexJoin(budget, spyOrders, spec, lk, map[string]any{tok: "u1"}, h.compileFilter(lk.Filter), out); err != nil {
		t.Fatalf("executeBatchedIndexJoin: %v", err)
	}
	if len(out[tok]) != 2 {
		t.Fatalf("expected 2 paid orders from covering join, got %d", len(out[tok]))
	}
	if reads := spyOrders.nsDataReads(); reads != 0 {
		t.Fatalf("expected 0 NSData reads on covering Batched Index Join, got %d", reads)
	}
}

func TestBoundedHashJoin_Unindexed_Multikey_SemAndBudget(t *testing.T) {
	_, h, colPosts := setupProfiledAnalyticalEnv(t, "low", 10)
	h.sessionCheckedThisCmd = true
	eng := store.GetEngine()
	_ = colPosts

	articles, _ := h.CollectionManager.CreateCollection("hash_articles")
	topics, _ := h.CollectionManager.CreateCollection("hash_topics")

	tRaw, _ := bson.Marshal(bson.M{"_id": "t1", "slug": "go"})
	_ = topics.Insert("t1", tRaw)
	tRaw2, _ := bson.Marshal(bson.M{"_id": "t2", "slug": "db"})
	_ = topics.Insert("t2", tRaw2)

	// Unindexed multikey foreign field "tags"
	for i := 0; i < 4; i++ {
		tags := bson.A{"go", "systems"}
		if i == 2 {
			tags = bson.A{"go", "db"}
		} else if i == 3 {
			tags = bson.A{"rust"}
		}
		aRaw, _ := bson.Marshal(bson.M{"_id": fmt.Sprintf("a_%d", i), "tags": tags, "active": i%2 == 0})
		_ = articles.Insert(fmt.Sprintf("a_%d", i), aRaw)
	}

	q := &Query{
		OrderBy: []OrderByClause{{Field: "_id", Direction: "asc"}},
		Lookups: []LookupClause{
			{
				FromCollection: "hash_articles",
				LocalField:     "slug",
				ForeignField:   "tags",
				As:             "articles",
				Filter:         map[string]any{"field": "active", "op": "=", "value": true},
			},
		},
	}

	expRes, err := h.explainQuery("hash_topics", topics, q)
	if err != nil {
		t.Fatalf("explainQuery: %v", err)
	}
	jp := expRes.([]bson.M)[0]["join_plans"].([]bson.M)[0]
	if jp["strategy"] != "Bounded Hash Join" || jp["index_used"] != "" {
		t.Fatalf("expected Bounded Hash Join, got %v", jp)
	}

	res, _, err := h.processCollectionQueryWithStoreEx("hash_topics", topics, q)
	if err != nil {
		t.Fatalf("hash join query failed: %v", err)
	}
	docs := res.([]bson.M)
	if len(docs[0]["articles"].([]bson.M)) != 2 { // a_0 and a_2
		t.Fatalf("expected 2 active 'go' articles, got %v", docs[0]["articles"])
	}
	if len(docs[1]["articles"].([]bson.M)) != 1 { // a_2
		t.Fatalf("expected 1 active 'db' article, got %v", docs[1]["articles"])
	}

	// Verify Bounded Hash Join respects AnalyticalScanSem and returns ErrTimeout on cancelled ctx without leaking!
	releaseHeld, err := eng.AcquireAnalyticalScan(context.Background())
	if err != nil {
		t.Fatalf("AcquireAnalyticalScan: %v", err)
	}
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, semErr := h.processCollectionQueryWithContextEx(cancelCtx, "hash_topics", topics, q)
	if !errors.Is(semErr, store.ErrTimeout) {
		releaseHeld()
		t.Fatalf("expected ErrTimeout when AnalyticalScanSem busy + ctx cancelled, got %v", semErr)
	}
	releaseHeld()
	if eng.AnalyticalScanInFlight() != 0 {
		t.Fatalf("semaphore token leaked: %d", eng.AnalyticalScanInFlight())
	}

	// Verify tiny budget aborts Bounded Hash Join with ErrResourceExhausted!
	tok, _ := joinKeyToken("go")
	tinyBudget := &queryBudget{ctx: context.Background(), maxMemBytes: 10}
	out := make(map[string][]bson.Raw)
	if err := h.executeBoundedHashJoin(tinyBudget, articles, q.Lookups[0], map[string]any{tok: "go"}, nil, out); !errors.Is(err, store.ErrResourceExhausted) {
		t.Fatalf("expected ErrResourceExhausted from tiny hash join budget, got %v", err)
	}
}

func TestLookupDepthGuardAndValidation(t *testing.T) {
	env := setupHandlerTestEnv(t)
	h := &ConnectionHandler{
		CollectionManager:  env.cm,
		TransactionManager: env.tm,
		IsAuthenticated:       true,
		IsRoot:                false,
		sessionCheckedThisCmd: true,
		Permissions:           map[string]string{"users": "read", "orders": "read"},
	}

	// Depth 3 must be rejected with errQueryBadRequest.
	depth3 := &Query{
		Lookups: []LookupClause{
			{
				FromCollection: "orders", LocalField: "_id", ForeignField: "uid", As: "o",
				Lookups: []LookupClause{
					{
						FromCollection: "orders", LocalField: "_id", ForeignField: "oid", As: "i",
						Lookups: []LookupClause{
							{FromCollection: "orders", LocalField: "_id", ForeignField: "iid", As: "too_deep"},
						},
					},
				},
			},
		},
	}
	if err := h.validateAndAuthorizeQuery(depth3); !errors.Is(err, errQueryBadRequest) {
		t.Fatalf("expected errQueryBadRequest on depth 3 lookup, got %v", err)
	}

	// Negative limit must be rejected.
	neg := -1
	if err := h.validateAndAuthorizeQuery(&Query{
		Lookups: []LookupClause{{FromCollection: "orders", LocalField: "_id", ForeignField: "uid", As: "o", Limit: &neg}},
	}); !errors.Is(err, errQueryBadRequest) {
		t.Fatalf("expected errQueryBadRequest on negative lookup limit, got %v", err)
	}

	// Invalid sort direction must be rejected.
	if err := h.validateAndAuthorizeQuery(&Query{
		Lookups: []LookupClause{{FromCollection: "orders", LocalField: "_id", ForeignField: "uid", As: "o", OrderBy: []OrderByClause{{Field: "x", Direction: "sideways"}}}},
	}); !errors.Is(err, errQueryBadRequest) {
		t.Fatalf("expected errQueryBadRequest on invalid lookup sort direction, got %v", err)
	}

	// Unauthorized depth-2 collection must be rejected with errQueryUnauthorized.
	if err := h.validateAndAuthorizeQuery(&Query{
		Lookups: []LookupClause{
			{
				FromCollection: "orders", LocalField: "_id", ForeignField: "uid", As: "o",
				Lookups: []LookupClause{
					{FromCollection: "secrets", LocalField: "_id", ForeignField: "oid", As: "s"},
				},
			},
		},
	}); !errors.Is(err, errQueryUnauthorized) {
		t.Fatalf("expected errQueryUnauthorized on forbidden nested lookup collection, got %v", err)
	}
}
