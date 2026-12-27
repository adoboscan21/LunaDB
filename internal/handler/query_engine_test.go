package handler

import (
	"context"
	"fmt"
	"math"
	"net"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/protocol"
	"lunadb/internal/storage"
	"lunadb/internal/store"
)

func execWireQuery(t *testing.T, conn net.Conn, collection string, q bson.M) (protocol.ResponseStatus, string, bson.M) {
	t.Helper()
	qBytes, err := bson.Marshal(q)
	if err != nil {
		t.Fatalf("bson.Marshal query failed: %v", err)
	}
	if err := protocol.WriteCollectionQueryCommand(conn, collection, qBytes); err != nil {
		t.Fatalf("WriteCollectionQueryCommand failed: %v", err)
	}
	st, msg, data := readClientResponse(t, conn)
	var out bson.M
	if len(data) > 0 {
		if err := bson.Unmarshal(data, &out); err != nil {
			t.Fatalf("Unmarshal query response failed: %v", err)
		}
	}
	return st, msg, out
}

func TestNotFilterCountOver1000AndDistinctOver1000(t *testing.T) {
	env := setupHandlerTestEnv(t)
	col := env.cm.GetCollection("inventory")
	_ = func() error { _, e := col.CreateIndexEx(context.Background(), store.IndexSpec{Name: "status", Fields: []store.IndexFieldSpec{{Field: "status", Direction: "asc"}}}); return e }()

	// Insertar 1,350 documentos (1,200 activos y 150 archivados) para probar P0-12 (NOT) y P0-13 (COUNT/DISTINCT > 1000).
	batch := make(map[string][]byte, 1350)
	for i := 0; i < 1350; i++ {
		st := "active"
		if i < 150 {
			st = "archived"
		}
		k := fmt.Sprintf("item-%04d", i)
		b, _ := bson.Marshal(bson.M{
			"_id":    k,
			"status": st,
			"sku":    fmt.Sprintf("SKU-%04d", i),
		})
		batch[k] = b
	}
	if ins, _, err := col.SetMany(batch); err != nil || ins != 1350 {
		t.Fatalf("SetMany failed: ins=%d err=%v", ins, err)
	}

	conn, cleanup := env.startSession(t, false)
	defer cleanup()
	_, _ = authClient(t, conn, "admin", "adminpass")

	// 1. NOT filter + COUNT(*) > 1000: debe devolver exactamente 1200 (antes NOT devolvía 0 y COUNT se truncaba a 1000).
	st, msg, res := execWireQuery(t, conn, "inventory", bson.M{
		"filter": bson.M{
			"not": bson.M{"field": "status", "op": "=", "value": "archived"},
		},
		"count": true,
	})
	if st != protocol.StatusOk {
		t.Fatalf("NOT + COUNT query failed: %v %s", st, msg)
	}
	countDoc, ok := res["results"].(bson.M)
	if !ok {
		t.Fatalf("expected map results for count, got %T: %v", res["results"], res["results"])
	}
	if got := countDoc["count"]; got != int32(1200) && got != int64(1200) {
		t.Fatalf("expected COUNT(*)=1200 without 1000 cap, got %v (%T)", got, got)
	}

	// 2. DISTINCT filtrado sobre 1,200 filas: debe devolver los 1,200 valores únicos sin truncar a 1,000 (P0-13).
	st, msg, res = execWireQuery(t, conn, "inventory", bson.M{
		"filter":   bson.M{"field": "status", "op": "=", "value": "active"},
		"distinct": "sku",
	})
	if st != protocol.StatusOk {
		t.Fatalf("DISTINCT query failed: %v %s", st, msg)
	}
	distinctArr, ok := res["results"].(bson.A)
	if !ok || len(distinctArr) != 1200 {
		t.Fatalf("expected 1200 distinct SKUs, got len=%d (%T)", len(distinctArr), res["results"])
	}
}

func TestAggregationsAvgSumMixedTypesAndNestedGroupBy(t *testing.T) {
	env := setupHandlerTestEnv(t)
	col := env.cm.GetCollection("sales")

	docs := []bson.M{
		{"_id": "s1", "tier": int32(5), "meta": bson.M{"country": "VE"}, "amount": 100},
		{"_id": "s2", "tier": int64(5), "meta": bson.M{"country": "VE"}, "amount": 200},
		{"_id": "s3", "tier": float64(5.0), "meta": bson.M{"country": "VE"}, "amount": "N/A"}, // No numérico: NO debe dividir AVG!
		{"_id": "s4", "tier": int32(9), "meta": bson.M{"country": "CO"}, "amount": "pending"}, // Grupo sin números -> SUM/AVG = nil
	}
	for _, d := range docs {
		raw, _ := bson.Marshal(d)
		_ = col.Insert(d["_id"].(string), raw)
	}

	conn, cleanup := env.startSession(t, false)
	defer cleanup()
	_, _ = authClient(t, conn, "admin", "adminpass")

	// 1. Streaming aggregation (sin filtro) con GROUP BY anidado "meta.country" y mezcla de tipos en amount (P1-04).
	st, msg, res := execWireQuery(t, conn, "sales", bson.M{
		"group_by": []string{"meta.country"},
		"aggregations": bson.M{
			"avg_amt":   bson.M{"func": "avg", "field": "amount"},
			"sum_amt":   bson.M{"func": "sum", "field": "amount"},
			"cnt_field": bson.M{"func": "count", "field": "amount"},
		},
		"order_by": []bson.M{{"field": "meta.country", "direction": "asc"}},
	})
	if st != protocol.StatusOk {
		t.Fatalf("streaming aggregation failed: %v %s", st, msg)
	}
	rows := res["results"].(bson.A)
	if len(rows) != 2 {
		t.Fatalf("expected 2 country groups (CO, VE), got %d: %v", len(rows), rows)
	}

	rowCO := rows[0].(bson.M)
	rowVE := rows[1].(bson.M)
	if rowCO["sum_amt"] != nil || rowCO["avg_amt"] != nil {
		t.Fatalf("expected nil SUM/AVG when all values are non-numeric, got %v", rowCO)
	}
	if rowVE["avg_amt"] != float64(150) || rowVE["sum_amt"] != float64(300) {
		t.Fatalf("expected VE avg=150 (300/2 numeric, ignoring 'N/A') and sum=300, got %v", rowVE)
	}
	if rowVE["cnt_field"] != int32(3) && rowVE["cnt_field"] != int64(3) {
		t.Fatalf("expected VE count(amount)=3 non-null values, got %v", rowVE["cnt_field"])
	}

	// 2. Normalización numérica en GROUP BY: int32(5), int64(5) y float64(5.0) deben colapsar en UN solo grupo tier=5 (P2-11).
	st, _, res = execWireQuery(t, conn, "sales", bson.M{
		"group_by": []string{"tier"},
		"aggregations": bson.M{
			"total": bson.M{"func": "count", "field": "*"},
		},
	})
	if st != protocol.StatusOk {
		t.Fatalf("tier group_by failed")
	}
	tierRows := res["results"].(bson.A)
	if len(tierRows) != 2 {
		t.Fatalf("expected 2 normalized numeric tier groups (5 and 9), got %d: %v", len(tierRows), tierRows)
	}
}

func TestLikeCaseInsensitiveAndNumericPrefixWithAndWithoutIndex(t *testing.T) {
	env := setupHandlerTestEnv(t)
	col := env.cm.GetCollection("directory")

	entries := []bson.M{
		{"_id": "1", "label": "Alice"},
		{"_id": "2", "label": "alice"},
		{"_id": "3", "label": "ALICE Cooper"},
		{"_id": "4", "label": "Bob"},
		{"_id": "5", "label": "10_apples"},
		{"_id": "6", "label": "100_oranges"},
		{"_id": "7", "label": 10},
		{"_id": "8", "label": 99999},
	}
	for _, e := range entries {
		raw, _ := bson.Marshal(e)
		_ = col.Insert(e["_id"].(string), raw)
	}

	conn, cleanup := env.startSession(t, false)
	defer cleanup()
	_, _ = authClient(t, conn, "admin", "adminpass")

	checkLikes := func(phase string) {
		st, msg, res := execWireQuery(t, conn, "directory", bson.M{
			"filter": bson.M{"field": "label", "op": "like", "value": "alice%"},
		})
		if st != protocol.StatusOk {
			t.Fatalf("%s LIKE alice%% failed: %v %s", phase, st, msg)
		}
		if got := len(res["results"].(bson.A)); got != 3 {
			t.Fatalf("%s expected 3 case-insensitive matches for 'alice%%', got %d: %v", phase, got, res["results"])
		}

		st, msg, res = execWireQuery(t, conn, "directory", bson.M{
			"filter": bson.M{"field": "label", "op": "like", "value": "10%"},
		})
		if st != protocol.StatusOk {
			t.Fatalf("%s LIKE 10%% failed: %v %s", phase, st, msg)
		}
		if got := len(res["results"].(bson.A)); got != 2 {
			t.Fatalf("%s expected 2 string matches for '10%%' (zero numeric leaks), got %d: %v", phase, got, res["results"])
		}
	}

	// Antes del índice (Full Table Scan) y después del índice (B-Tree Range + Regex) deben coincidir 100% (P1-03).
	checkLikes("unindexed")
	if err := func() error { _, e := col.CreateIndexEx(context.Background(), store.IndexSpec{Name: "label", Fields: []store.IndexFieldSpec{{Field: "label", Direction: "asc"}}}); return e }(); err != nil {
		t.Fatalf("CreateIndex(label) failed: %v", err)
	}
	checkLikes("indexed")
}

func TestStrictComparatorTransitivityAndLargeInt64Queries(t *testing.T) {
	// 1. Verificar transitividad estricta sobre una muestra diversa de tipos mezclados (P1-02).
	big0 := int64(1) << 53
	big1 := big0 + 1
	sample := []any{
		nil,
		math.NaN(),
		math.Inf(-1),
		int64(math.MinInt64),
		-10,
		math.Copysign(0, -1),
		0.0,
		2,
		10,
		10.5,
		big0,
		float64(big0),
		big1,
		int64(math.MaxInt64),
		math.Inf(1),
		"001",
		"1",
		"10",
		"10a",
		"2",
		"Nan",
		false,
		true,
		time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
	}

	for i := range sample {
		if compareForSort(sample[i], sample[i]) != 0 {
			t.Fatalf("reflexivity failed for %v (%T)", sample[i], sample[i])
		}
		for j := range sample {
			cij := compareForSort(sample[i], sample[j])
			cji := compareForSort(sample[j], sample[i])
			if cij != -cji {
				t.Fatalf("antisymmetry failed for (%v, %v): %d vs %d", sample[i], sample[j], cij, cji)
			}
			for k := range sample {
				cjk := compareForSort(sample[j], sample[k])
				cik := compareForSort(sample[i], sample[k])
				if cij < 0 && cjk < 0 && !(cik < 0) {
					t.Fatalf("transitivity (<) failed for (%v, %v, %v)", sample[i], sample[j], sample[k])
				}
				if cij == 0 && cjk == 0 && cik != 0 {
					t.Fatalf("transitivity (==) failed for (%v, %v, %v)", sample[i], sample[j], sample[k])
				}
			}
		}
	}

	// 2. Verificar en consultas reales que "001" != 1, true != "true", DateTime funciona y big1 != big0.
	env := setupHandlerTestEnv(t)
	col := env.cm.GetCollection("strict_types")
	_ = func() error { _, e := col.CreateIndexEx(context.Background(), store.IndexSpec{Name: "v", Fields: []store.IndexFieldSpec{{Field: "v", Direction: "asc"}}}); return e }()
	_ = func() error { _, e := col.CreateIndexEx(context.Background(), store.IndexSpec{Name: "ts", Fields: []store.IndexFieldSpec{{Field: "ts", Direction: "asc"}}}); return e }()

	ts1 := time.Date(2026, 3, 10, 15, 0, 0, 0, time.UTC)
	ts2 := time.Date(2026, 3, 20, 15, 0, 0, 0, time.UTC)

	testDocs := []bson.M{
		{"_id": "d1", "v": "001", "ts": ts1},
		{"_id": "d2", "v": 1, "ts": ts2},
		{"_id": "d3", "v": true},
		{"_id": "d4", "v": "true"},
		{"_id": "d5", "v": big0},
		{"_id": "d6", "v": big1},
	}
	for _, d := range testDocs {
		raw, _ := bson.Marshal(d)
		_ = col.Insert(d["_id"].(string), raw)
	}

	conn, cleanup := env.startSession(t, false)
	defer cleanup()
	_, _ = authClient(t, conn, "admin", "adminpass")

	_, _, rCode := execWireQuery(t, conn, "strict_types", bson.M{"filter": bson.M{"field": "v", "op": "=", "value": "001"}})
	if len(rCode["results"].(bson.A)) != 1 || rCode["results"].(bson.A)[0].(bson.M)["_id"] != "d1" {
		t.Fatalf("expected strict '001' match only d1, got %v", rCode["results"])
	}

	_, _, rBool := execWireQuery(t, conn, "strict_types", bson.M{"filter": bson.M{"field": "v", "op": "=", "value": true}})
	if len(rBool["results"].(bson.A)) != 1 || rBool["results"].(bson.A)[0].(bson.M)["_id"] != "d3" {
		t.Fatalf("expected strict bool true match only d3, got %v", rBool["results"])
	}

	_, _, rBig := execWireQuery(t, conn, "strict_types", bson.M{"filter": bson.M{"field": "v", "op": "=", "value": big1}})
	if len(rBig["results"].(bson.A)) != 1 || rBig["results"].(bson.A)[0].(bson.M)["_id"] != "d6" {
		t.Fatalf("expected exact int64 > 2^53 match only d6, got %v", rBig["results"])
	}

	_, _, rDate := execWireQuery(t, conn, "strict_types", bson.M{"filter": bson.M{"field": "ts", "op": "between", "value": bson.A{ts1, ts2}}})
	if len(rDate["results"].(bson.A)) != 2 {
		t.Fatalf("expected 2 DateTime BETWEEN matches, got %v", rDate["results"])
	}
}

func TestLookupsRBACChained1ToNAndUnhashableLocalField(t *testing.T) {
	env := setupHandlerTestEnv(t)

	pub := env.cm.GetCollection("public")
	rawPub, _ := bson.Marshal(bson.M{"_id": "p1", "target": "user:root", "tags": bson.A{"unhashable", "slice"}})
	_ = pub.Insert("p1", rawPub)

	priv := env.cm.GetCollection("secret_hr")
	rawPriv, _ := bson.Marshal(bson.M{"_id": "user:root", "ssn": "999-00-1111"})
	_ = priv.Insert("user:root", rawPriv)

	// 1. Usuario 'reader' (solo permiso sobre 'public') intenta hacer LOOKUP hacia '_system' y hacia 'secret_hr' -> BLOQUEADO (P0-02).
	readerConn, readerClean := env.startSession(t, false)
	defer readerClean()
	_, _ = authClient(t, readerConn, "reader", "readpass")

	for _, forbidden := range []string{"_system", "secret_hr"} {
		st, _, _ := execWireQuery(t, readerConn, "public", bson.M{
			"lookups": []bson.M{
				{"from": forbidden, "localField": "target", "foreignField": "_id", "as": "leaked"},
			},
		})
		if st != protocol.StatusUnauthorized {
			t.Fatalf("SECURITY BREACH: reader executed LOOKUP against unauthorized collection %q (status=%v)", forbidden, st)
		}
	}

	// 2. Con admin: clave local no hashable (bson.A "tags") NO debe hacer panic, y joins 1-a-N + encadenados + proyección deben funcionar (P0-14, P1-05).
	suppliers := env.cm.GetCollection("suppliers")
	sRaw, _ := bson.Marshal(bson.M{"_id": "sup-1", "name": "Acme Corp"})
	_ = suppliers.Insert("sup-1", sRaw)

	products := env.cm.GetCollection("products")
	_ = func() error { _, e := products.CreateIndexEx(context.Background(), store.IndexSpec{Name: "category_id", Fields: []store.IndexFieldSpec{{Field: "category_id", Direction: "asc"}}}); return e }()
	p1Raw, _ := bson.Marshal(bson.M{"_id": "prod-1", "category_id": "cat-A", "name": "Laptop", "supplierId": "sup-1"})
	p2Raw, _ := bson.Marshal(bson.M{"_id": "prod-2", "category_id": "cat-A", "name": "Monitor", "supplierId": "sup-1"})
	_ = products.Insert("prod-1", p1Raw)
	_ = products.Insert("prod-2", p2Raw)

	categories := env.cm.GetCollection("categories")
	cRaw, _ := bson.Marshal(bson.M{"_id": "cat-A", "badLocal": bson.M{"nested": 1}})
	_ = categories.Insert("cat-A", cRaw)

	adminConn, adminClean := env.startSession(t, false)
	defer adminClean()
	_, _ = authClient(t, adminConn, "admin", "adminpass")

	// Probar primero campo local no hashable (mapa/slice) -> cero panic.
	st, msg, _ := execWireQuery(t, adminConn, "categories", bson.M{
		"lookups": []bson.M{
			{"from": "products", "localField": "badLocal", "foreignField": "category_id", "as": "items"},
		},
	})
	if st != protocol.StatusOk {
		t.Fatalf("unhashable localField lookup failed: %v %s", st, msg)
	}

	// Probar Join 1-a-N (cat-A -> 2 productos) encadenado con suppliers (products.supplierId -> sup-1) + projection anidada.
	st, msg, res := execWireQuery(t, adminConn, "categories", bson.M{
		"lookups": []bson.M{
			{"from": "products", "localField": "_id", "foreignField": "category_id", "as": "products"},
			{"from": "suppliers", "localField": "products.supplierId", "foreignField": "_id", "as": "supplier"},
		},
		"projection": []string{"_id", "products.name", "supplier.name"},
	})
	if st != protocol.StatusOk {
		t.Fatalf("chained 1-to-N lookup + projection failed: %v %s", st, msg)
	}
	docs := res["results"].(bson.A)
	if len(docs) != 1 {
		t.Fatalf("expected 1 category row, got %d", len(docs))
	}
	row := docs[0].(bson.M)
	prodSub, _ := row["products"].(bson.M)
	namesArr, ok := prodSub["name"].(bson.A)
	if !ok || len(namesArr) != 2 {
		t.Fatalf("expected 1-to-N 2 projected product names, got %v", row)
	}
	suppSub, _ := row["supplier"].(bson.M)
	if suppSub["name"] != "Acme Corp" {
		t.Fatalf("expected chained lookup supplier.name='Acme Corp', got %v", row)
	}
}

func TestNegativeAndHugeLimitOffsetExplainRegexLRUAndConcurrentWhereMutations(t *testing.T) {
	env := setupHandlerTestEnv(t)
	col := env.cm.GetCollection("logs_table")
	for i := 0; i < 80; i++ {
		k := fmt.Sprintf("log-%03d", i)
		lvl := "INFO"
		if i%2 == 0 {
			lvl = "WARN"
		}
		raw, _ := bson.Marshal(bson.M{"_id": k, "level": lvl, "seq": i})
		_ = col.Insert(k, raw)
	}

	conn, cleanup := env.startSession(t, false)
	defer cleanup()
	_, _ = authClient(t, conn, "admin", "adminpass")

	// 1. Limit y Offset negativos deben rechazarse con StatusBadRequest sin panic (P0-14).
	st, _, _ := execWireQuery(t, conn, "logs_table", bson.M{"limit": -5})
	if st != protocol.StatusBadRequest {
		t.Fatalf("expected StatusBadRequest on negative limit, got %v", st)
	}
	st, _, _ = execWireQuery(t, conn, "logs_table", bson.M{"offset": -10})
	if st != protocol.StatusBadRequest {
		t.Fatalf("expected StatusBadRequest on negative offset, got %v", st)
	}

	// 2. Offset gigantesco (1,000,000,000) NO debe causar OOM makeslice panic (P0-14).
	st, msg, res := execWireQuery(t, conn, "logs_table", bson.M{"offset": 1000000000, "limit": 10})
	if st != protocol.StatusOk || len(res["results"].(bson.A)) != 0 {
		t.Fatalf("huge offset query failed: st=%v msg=%s res=%v", st, msg, res)
	}

	// 3. EXPLAIN alineado con Streaming Aggregation Scan (P2-03).
	st, _, expRes := execWireQuery(t, conn, "logs_table", bson.M{
		"explain":      true,
		"group_by":     []string{"level"},
		"aggregations": bson.M{"c": bson.M{"func": "count", "field": "*"}},
	})
	if st != protocol.StatusOk {
		t.Fatalf("EXPLAIN failed")
	}
	expDoc := expRes["results"].(bson.A)[0].(bson.M)
	if !strings.Contains(fmt.Sprint(expDoc["scan_type"]), "Streaming Aggregation") {
		t.Fatalf("expected EXPLAIN to report Streaming Aggregation Scan, got %v", expDoc)
	}

	// 4. LRU regexCache debe mantenerse acotado en <= maxRegexCacheEntries tras 700 patrones distintos (P2-04).
	for i := 0; i < 700; i++ {
		_, err := getCompiledLikeRegex(fmt.Sprintf("pat_%d_%%", i))
		if err != nil {
			t.Fatalf("getCompiledLikeRegex failed: %v", err)
		}
	}
	regexCache.mu.Lock()
	cacheLen := regexCache.ll.Len()
	regexCache.mu.Unlock()
	if cacheLen > maxRegexCacheEntries {
		t.Fatalf("regexCache exceeded bound %d: got %d", maxRegexCacheEntries, cacheLen)
	}

	// 5. UPDATE_WHERE y DELETE_WHERE concurrentes por streaming (P0-08, P2-05).
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			wConn, wClean := env.startSession(t, false)
			defer wClean()
			_, _ = authClient(t, wConn, "admin", "adminpass")

			qB, _ := bson.Marshal(bson.M{"filter": bson.M{"field": "level", "op": "=", "value": "WARN"}})
			pB, _ := bson.Marshal(bson.M{"$set": bson.M{"patched_by": worker}})
			_ = protocol.WriteCollectionUpdateWhereCommand(wConn, "logs_table", qB, pB)
			if stU, _, _ := readClientResponse(t, wConn); stU != protocol.StatusOk {
				t.Errorf("concurrent UPDATE_WHERE failed: %v", stU)
			}
		}(w)
	}
	wg.Wait()

	delQuery, _ := bson.Marshal(bson.M{"filter": bson.M{"field": "level", "op": "=", "value": "WARN"}})
	_ = protocol.WriteCollectionDeleteWhereCommand(conn, "logs_table", delQuery)
	if stDel, msgDel, _ := readClientResponse(t, conn); stDel != protocol.StatusOk || !strings.Contains(msgDel, "40 items deleted") {
		t.Fatalf("DELETE_WHERE mismatch: st=%v msg=%s", stDel, msgDel)
	}

	// Verificar orden determinista de los 40 restantes (Fast Path con < 1000 filas sin doble escaneo, P2-02).
	st, _, remRes := execWireQuery(t, conn, "logs_table", bson.M{})
	remDocs := remRes["results"].(bson.A)
	if st != protocol.StatusOk || len(remDocs) != 40 {
		t.Fatalf("expected 40 remaining INFO docs, got %d", len(remDocs))
	}
	ids := make([]string, len(remDocs))
	for i, d := range remDocs {
		ids[i] = d.(bson.M)["_id"].(string)
	}
	if !sort.StringsAreSorted(ids) {
		t.Fatalf("expected remaining docs sorted by default _id ASC, got %v", ids[:5])
	}
}

type countingDataStore struct {
	store.DataStore
	indexCountCalls         int64
	indexRangeCountCalls    int64
	indexPrefixCICountCalls int64
	getCalls                int64
	getManyKeyCount         int64
}

func (c *countingDataStore) IndexCount(field string, value any) int {
	atomic.AddInt64(&c.indexCountCalls, 1)
	return c.DataStore.IndexCount(field, value)
}

func (c *countingDataStore) IndexRangeCount(field string, low, high any, lowInclusive, highInclusive bool) int {
	atomic.AddInt64(&c.indexRangeCountCalls, 1)
	return c.DataStore.IndexRangeCount(field, low, high, lowInclusive, highInclusive)
}

func (c *countingDataStore) IndexPrefixCICount(field string, prefix string) int {
	atomic.AddInt64(&c.indexPrefixCICountCalls, 1)
	return c.DataStore.IndexPrefixCICount(field, prefix)
}

func (c *countingDataStore) Get(key string) ([]byte, bool) {
	atomic.AddInt64(&c.getCalls, 1)
	return c.DataStore.Get(key)
}

func (c *countingDataStore) GetMany(keys []string) map[string][]byte {
	atomic.AddInt64(&c.getManyKeyCount, int64(len(keys)))
	return c.DataStore.GetMany(keys)
}

func (c *countingDataStore) GetManyOrdered(ctx context.Context, snap storage.Snapshot, keys []string, fn func(key string, payloadView []byte) error) error {
	atomic.AddInt64(&c.getManyKeyCount, int64(len(keys)))
	return c.DataStore.GetManyOrdered(ctx, snap, keys, fn)
}

func TestCardCacheMemoizationHitsWithoutRedundantDiskScans(t *testing.T) {
	env := setupHandlerTestEnv(t)
	col := env.cm.GetCollection("planner_cache")
	if err := func() error { _, e := col.CreateIndexEx(context.Background(), store.IndexSpec{Name: "score", Fields: []store.IndexFieldSpec{{Field: "score", Direction: "asc"}}}); return e }(); err != nil {
		t.Fatalf("CreateIndex(score) failed: %v", err)
	}
	if err := func() error { _, e := col.CreateIndexEx(context.Background(), store.IndexSpec{Name: "status", Fields: []store.IndexFieldSpec{{Field: "status", Direction: "asc"}}}); return e }(); err != nil {
		t.Fatalf("CreateIndex(status) failed: %v", err)
	}
	if err := func() error { _, e := col.CreateIndexEx(context.Background(), store.IndexSpec{Name: "label", Fields: []store.IndexFieldSpec{{Field: "label", Direction: "asc"}}}); return e }(); err != nil {
		t.Fatalf("CreateIndex(label) failed: %v", err)
	}

	for i := 0; i < 20; i++ {
		k := fmt.Sprintf("p-%02d", i)
		label := "abcdefghijklmnop_match"
		if i%2 == 0 {
			label = "zzzz_other"
		}
		doc, _ := bson.Marshal(bson.M{"_id": k, "score": i, "status": "active", "label": label})
		if err := col.Insert(k, doc); err != nil {
			t.Fatalf("Insert failed: %v", err)
		}
	}

	// Simular el árbol Query exactamente como llega por red (bson.Marshal -> bson.Unmarshal produce bson.D anidados).
	rawQueryBytes, err := bson.Marshal(bson.M{
		"filter": bson.M{
			"and": bson.A{
				bson.M{"field": "status", "op": "=", "value": "active"},
				bson.M{"field": "label", "op": "like", "value": "abcdefghijklmnop%"},
			},
		},
		"order_by": bson.A{bson.M{"field": "score", "direction": "desc"}},
		"limit":    5,
	})
	if err != nil {
		t.Fatalf("bson.Marshal query failed: %v", err)
	}
	var q Query
	if err := bson.Unmarshal(rawQueryBytes, &q); err != nil {
		t.Fatalf("bson.Unmarshal query failed: %v", err)
	}

	spy := &countingDataStore{DataStore: col}
	h := &ConnectionHandler{CollectionManager: env.cm}
	cardCache := make(map[uintptr]int)

	// 1. Primera evaluación: escanea status (=) una vez y label (LIKE -> exactamente 1 llamada O(1) a IndexPrefixCICount, sin explosión 2^3).
	cost1 := h.estimateFilterCardinalityCached(spy, q.Filter, cardCache)
	if cost1 <= 0 {
		t.Fatalf("expected positive estimated cost, got %d", cost1)
	}
	icAfter1 := atomic.LoadInt64(&spy.indexCountCalls)
	ircAfter1 := atomic.LoadInt64(&spy.indexRangeCountCalls)
	ciAfter1 := atomic.LoadInt64(&spy.indexPrefixCICountCalls)
	if icAfter1 != 1 || ircAfter1 != 0 || ciAfter1 != 1 {
		t.Fatalf("expected 1 IndexCount, 0 IndexRangeCount and 1 IndexPrefixCICount on first pass, got ic=%d irc=%d ci=%d",
			icAfter1, ircAfter1, ciAfter1)
	}

	// 2. Segunda evaluación (AND planner + EXPLAIN) compartiendo cardCache: DEBE acertar al 100% sin repetir scans en disco (2.2).
	cost2 := h.estimateFilterCardinalityCached(spy, q.Filter, cardCache)
	if cost2 != cost1 {
		t.Fatalf("expected cached cost %d, got %d", cost1, cost2)
	}
	_, _, _ = h.findCandidateKeysFromFilter(spy, q.Filter, cardCache)
	selected := func() string { idx, _ := h.determineSelectedFilterIndexWithMode(spy, q.Filter, cardCache); return idx }()
	if selected == "" {
		t.Fatalf("expected an index selected for AND filter")
	}

	icAfter2 := atomic.LoadInt64(&spy.indexCountCalls)
	ircAfter2 := atomic.LoadInt64(&spy.indexRangeCountCalls)
	ciAfter2 := atomic.LoadInt64(&spy.indexPrefixCICountCalls)
	if icAfter2 != icAfter1 || ircAfter2 != ircAfter1 || ciAfter2 != ciAfter1 {
		t.Fatalf("CARDCACHE MISS BUG: redundant disk scans detected after memoization: before=(%d,%d,%d) after=(%d,%d,%d)",
			icAfter1, ircAfter1, ciAfter1, icAfter2, ircAfter2, ciAfter2)
	}
}

func TestIndexOnlyOffsetSkippingCILikeExplainAndRawBSONEnvelope(t *testing.T) {
	env := setupHandlerTestEnv(t)
	col := env.cm.GetCollection("opt_orders")
	if err := func() error { _, e := col.CreateIndexEx(context.Background(), store.IndexSpec{Name: "seq", Fields: []store.IndexFieldSpec{{Field: "seq", Direction: "asc"}}}); return e }(); err != nil {
		t.Fatalf("CreateIndex(seq) failed: %v", err)
	}
	if err := func() error { _, e := col.CreateIndexEx(context.Background(), store.IndexSpec{Name: "title", Fields: []store.IndexFieldSpec{{Field: "title", Direction: "asc"}}}); return e }(); err != nil {
		t.Fatalf("CreateIndex(title) failed: %v", err)
	}
	if err := func() error { _, e := col.CreateIndexEx(context.Background(), store.IndexSpec{Name: "customer_id", Fields: []store.IndexFieldSpec{{Field: "customer_id", Direction: "asc"}}}); return e }(); err != nil {
		t.Fatalf("CreateIndex(customer_id) failed: %v", err)
	}

	batch := make(map[string][]byte, 500)
	for i := 1; i <= 500; i++ {
		k := fmt.Sprintf("ord-%04d", i)
		title := fmt.Sprintf("Alpha-Item-%04d-desc", i)
		if i%2 == 0 {
			title = fmt.Sprintf("ALPHA-ITEM-%04d-DESC", i)
		}
		raw, _ := bson.Marshal(bson.M{
			"_id":         k,
			"seq":         i,
			"customer_id": fmt.Sprintf("cust-%02d", i%25),
			"title":       title,
		})
		batch[k] = raw
	}
	if ins, _, err := col.SetMany(batch); err != nil || ins != 500 {
		t.Fatalf("SetMany failed: ins=%d err=%v", ins, err)
	}

	conn, cleanup := env.startSession(t, false)
	defer cleanup()
	_, _ = authClient(t, conn, "admin", "adminpass")

	// 1. Verificar EXPLAIN para LIKE prefijo case-insensitive sobre campo indexado.
	st, msg, expRes := execWireQuery(t, conn, "opt_orders", bson.M{
		"explain": true,
		"filter":  bson.M{"field": "title", "op": "like", "value": "alpha-item-01%"},
	})
	if st != protocol.StatusOk {
		t.Fatalf("EXPLAIN LIKE failed: %v %s", st, msg)
	}
	expDoc := expRes["results"].(bson.A)[0].(bson.M)
	if expDoc["scan_type"] != "Case-Insensitive Index Prefix Scan" || expDoc["index_used"] != "title" || expDoc["case_insensitive_index"] != true {
		t.Fatalf("unexpected EXPLAIN for CI LIKE prefix: %v", expDoc)
	}

	// 2. Verificar resultados exactos de LIKE prefijo largo case-insensitive (0100..0199 = 100 docs).
	st, msg, likeRes := execWireQuery(t, conn, "opt_orders", bson.M{
		"filter": bson.M{"field": "title", "op": "like", "value": "aLpHa-ItEm-01%"},
	})
	if st != protocol.StatusOk {
		t.Fatalf("LIKE prefix query failed: %v %s", st, msg)
	}
	if got := len(likeRes["results"].(bson.A)); got != 100 {
		t.Fatalf("expected 100 CI LIKE prefix matches, got %d", got)
	}

	// 3. Verificar Index-Only Offset Skipping en rango + ORDER BY ASC/DESC + LIMIT/OFFSET:
	//    seq >= 100 ORDER BY seq ASC LIMIT 10 OFFSET 50 -> seq 150..159.
	st, msg, rangeAsc := execWireQuery(t, conn, "opt_orders", bson.M{
		"filter":   bson.M{"field": "seq", "op": ">=", "value": 100},
		"order_by": bson.A{bson.M{"field": "seq", "direction": "asc"}},
		"limit":    10,
		"offset":   50,
	})
	if st != protocol.StatusOk {
		t.Fatalf("range ASC query failed: %v %s", st, msg)
	}
	ascRows := rangeAsc["results"].(bson.A)
	if len(ascRows) != 10 {
		t.Fatalf("expected 10 rows for range ASC, got %d", len(ascRows))
	}
	for i, r := range ascRows {
		gotSeq := r.(bson.M)["seq"]
		want := int32(150 + i)
		if gotSeq != want && gotSeq != int64(want) {
			t.Fatalf("range ASC row %d: want seq=%d, got %v", i, want, gotSeq)
		}
	}

	// 4. Verificar $and acotado en orderField + ORDER BY DESC + LIMIT/OFFSET:
	//    seq >= 100 AND seq <= 300 ORDER BY seq DESC LIMIT 10 OFFSET 20 -> seq 280..271.
	st, msg, rangeDesc := execWireQuery(t, conn, "opt_orders", bson.M{
		"filter": bson.M{
			"and": bson.A{
				bson.M{"field": "seq", "op": ">=", "value": 100},
				bson.M{"field": "seq", "op": "<=", "value": 300},
			},
		},
		"order_by": bson.A{bson.M{"field": "seq", "direction": "desc"}},
		"limit":    10,
		"offset":   20,
	})
	if st != protocol.StatusOk {
		t.Fatalf("range DESC query failed: %v %s", st, msg)
	}
	descRows := rangeDesc["results"].(bson.A)
	if len(descRows) != 10 {
		t.Fatalf("expected 10 rows for range DESC, got %d", len(descRows))
	}
	for i, r := range descRows {
		gotSeq := r.(bson.M)["seq"]
		want := int32(280 - i)
		if gotSeq != want && gotSeq != int64(want) {
			t.Fatalf("range DESC row %d: want seq=%d, got %v", i, want, gotSeq)
		}
	}

	// 5. Verificar con spy que Index-Only Offset Skipping lee del bucket de datos ÚNICAMENTE las `limit` llaves (0 Get para OFFSET=200).
	spy := &countingDataStore{DataStore: col}
	h := &ConnectionHandler{CollectionManager: env.cm}
	lim := 10
	spyRes, _, err := h.processCollectionQueryWithStoreEx("opt_orders", spy, &Query{
		Filter:  map[string]any{"field": "seq", "op": ">=", "value": 100},
		OrderBy: []OrderByClause{{Field: "seq", Direction: "asc"}},
		Limit:   &lim,
		Offset:  200,
	})
	if err != nil {
		t.Fatalf("processCollectionQueryWithStore failed: %v", err)
	}
	rawSlice, ok := spyRes.([]bson.Raw)
	if !ok || len(rawSlice) != 10 {
		t.Fatalf("expected 10 raw docs from Index-Only Offset Skipping, got %T len=%d", spyRes, len(rawSlice))
	}
	if gets := atomic.LoadInt64(&spy.getCalls); gets != 0 {
		t.Fatalf("INDEX-ONLY OFFSET SKIPPING VIOLATION: expected 0 single Get calls, got %d", gets)
	}
	if gmKeys := atomic.LoadInt64(&spy.getManyKeyCount); gmKeys != 10 {
		t.Fatalf("INDEX-ONLY OFFSET SKIPPING VIOLATION: expected GetMany to fetch only 10 LIMIT keys (skipping 200 OFFSET keys), got %d", gmKeys)
	}
	if irc := atomic.LoadInt64(&spy.indexRangeCountCalls); irc != 0 {
		t.Fatalf("expected 0 redundant IndexRangeCount scans on bounded order scan, got %d", irc)
	}

	st, _, expRange := execWireQuery(t, conn, "opt_orders", bson.M{
		"explain":  true,
		"filter":   bson.M{"field": "seq", "op": ">=", "value": 100},
		"order_by": bson.A{bson.M{"field": "seq", "direction": "asc"}},
		"limit":    10,
		"offset":   200,
	})
	if st != protocol.StatusOk {
		t.Fatalf("EXPLAIN range failed")
	}
	expRangeDoc := expRange["results"].(bson.A)[0].(bson.M)
	if expRangeDoc["index_only_offset_skip"] != true || expRangeDoc["scan_type"] != "B-Tree Order Scan (Deep Pagination Fast Path)" {
		t.Fatalf("expected index_only_offset_skip=true on bounded order scan, got %v", expRangeDoc)
	}

	// 6. Verificar que marshalRawResultsEnvelopeWithCursor produce BSON 100% válido e idéntico tanto vacío como poblado.
	emptyEnv := marshalRawResultsEnvelopeWithCursor(nil, "")
	var emptyOut bson.M
	if err := bson.Unmarshal(emptyEnv, &emptyOut); err != nil {
		t.Fatalf("Unmarshal empty raw envelope failed: %v", err)
	}
	if arr, ok := emptyOut["results"].(bson.A); !ok || len(arr) != 0 {
		t.Fatalf("expected empty bson.A from empty raw envelope, got %T %v", emptyOut["results"], emptyOut["results"])
	}

	raw1, _ := bson.Marshal(bson.M{"_id": "a", "n": int64(9007199254740993)})
	raw2, _ := bson.Marshal(bson.M{"_id": "b", "s": "hola"})
	popEnv := marshalRawResultsEnvelopeWithCursor([]bson.Raw{raw1, raw2}, "")
	var popOut bson.M
	if err := bson.Unmarshal(popEnv, &popOut); err != nil {
		t.Fatalf("Unmarshal populated raw envelope failed: %v", err)
	}
	popArr := popOut["results"].(bson.A)
	if len(popArr) != 2 || popArr[0].(bson.M)["n"] != int64(9007199254740993) || popArr[1].(bson.M)["s"] != "hola" {
		t.Fatalf("populated raw envelope mismatch: %v", popArr)
	}
}
