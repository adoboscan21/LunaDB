package handler

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"net"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/cdc"
	"lunadb/internal/globalconst"
	"lunadb/internal/protocol"
	"lunadb/internal/storage"
	"lunadb/internal/store"
)

type hybridSpyStore struct {
	store.DataStore
	estCount     uint64
	capturedVec  store.VectorSearchOptions
	vecCalled    bool
	capturedText store.TextSearchOptions
	textCalled   bool
}

func (s *hybridSpyStore) EstimatedDocCount() uint64 {
	if s.estCount > 0 {
		return s.estCount
	}
	return s.DataStore.EstimatedDocCount()
}

func (s *hybridSpyStore) SearchVector(ctx context.Context, opts store.VectorSearchOptions) ([]store.VectorSearchHit, store.VectorSearchStats, error) {
	s.vecCalled = true
	s.capturedVec = opts
	return s.DataStore.SearchVector(ctx, opts)
}

func (s *hybridSpyStore) SearchFullText(ctx context.Context, opts store.TextSearchOptions) ([]store.TextSearchHit, store.TextSearchStats, error) {
	s.textCalled = true
	s.capturedText = opts
	return s.DataStore.SearchFullText(ctx, opts)
}

func TestWave1_P008_PlanCompositeIndexScanIgnoresFTAndVector(t *testing.T) {
	env := setupHandlerTestEnv(t)
	h := &ConnectionHandler{CollectionManager: env.cm, TransactionManager: env.tm, IsAuthenticated: true, IsRoot: true}
	col, err := env.cm.CreateCollection("hybrid_only")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	ctx := context.Background()
	if _, err := col.CreateIndexEx(ctx, store.IndexSpec{
		Name:   "idx_ft_title",
		Type:   store.IndexTypeFullText,
		Fields: []store.IndexFieldSpec{{Field: "title"}},
	}); err != nil {
		t.Fatalf("CreateIndexEx FT: %v", err)
	}
	if _, err := col.CreateIndexEx(ctx, store.IndexSpec{
		Name:   "idx_vec_emb",
		Type:   store.IndexTypeVector,
		Fields: []store.IndexFieldSpec{{Field: "emb"}},
		Vector: &store.VectorIndexOptions{Dimensions: 4, Metric: "cosine", Quantization: "int8"},
	}); err != nil {
		t.Fatalf("CreateIndexEx Vector: %v", err)
	}

	// Query filtering and ordering by "title" and "emb" must NOT select FT or Vector indexes.
	for _, tc := range []struct {
		name string
		q    *Query
	}{
		{
			name: "fulltext_field",
			q: &Query{
				Filter:  map[string]any{"field": "title", "op": "=", "value": "hello"},
				OrderBy: []OrderByClause{{Field: "title", Direction: "asc"}},
			},
		},
		{
			name: "vector_field",
			q: &Query{
				OrderBy: []OrderByClause{{Field: "emb", Direction: "asc"}},
			},
		},
	} {
		plan, pErr := planCompositeIndexScan(h, col, tc.q, "", make(map[uintptr]int))
		if pErr != nil {
			t.Fatalf("%s: unexpected error: %v", tc.name, pErr)
		}
		if plan != nil {
			t.Fatalf("%s: expected nil composite plan for non-btree index, got index=%q type=%q",
				tc.name, plan.Spec.Name, plan.Spec.EffectiveType())
		}
	}
}

func TestWave1_P109_WatchDrainsOver512NonMatchingCommitsImmediately(t *testing.T) {
	env := setupHandlerTestEnv(t)
	eng := store.GetEngine()
	eng.SetReplicationEnabled(true)

	noiseCol, err := env.cm.CreateCollection("noise")
	if err != nil {
		t.Fatalf("CreateCollection noise: %v", err)
	}
	targetCol, err := env.cm.CreateCollection("target")
	if err != nil {
		t.Fatalf("CreateCollection target: %v", err)
	}

	startLSN := eng.LastLSN() + 1

	// Write 550 non-matching commits (> maxRecordsScannedPerCall = 512) followed by 1 matching commit.
	for i := 0; i < 550; i++ {
		raw, _ := bson.Marshal(bson.M{"_id": fmt.Sprintf("n-%d", i), "v": i})
		if err := noiseCol.Insert(fmt.Sprintf("n-%d", i), raw); err != nil {
			t.Fatalf("noise insert %d: %v", i, err)
		}
	}
	targetRaw, _ := bson.Marshal(bson.M{"_id": "t-1", "msg": "wake"})
	if err := targetCol.Insert("t-1", targetRaw); err != nil {
		t.Fatalf("target insert: %v", err)
	}

	serverConn, clientConn := net.Pipe()
	defer clientConn.Close()

	h := &ConnectionHandler{
		CollectionManager:  env.cm,
		TransactionManager: env.tm,
		IsAuthenticated:    true,
		AuthenticatedUser:  "root",
		IsRoot:             true,
		AuthGeneration:     currentAuthGeneration(),
		Timeouts:           ConnectionTimeouts{ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second},
	}

	optsRaw, _ := bson.Marshal(cdc.WatchOptions{
		Collections: []string{"target"},
		StartAtLSN:  startLSN,
		HeartbeatMs: 15000,
	})
	var reqBuf bytes.Buffer
	_ = protocol.WriteWatchCommand(&reqBuf, optsRaw)
	reqPayload := reqBuf.Bytes()[1:] // strip command opcode byte

	done := make(chan struct{})
	go func() {
		defer close(done)
		defer serverConn.Close()
		h.HandleWatch(bytes.NewReader(reqPayload), serverConn)
	}()

	_ = clientConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	status, msg, _, rErr := protocol.ReadResponse(clientConn)
	if rErr != nil || status != protocol.StatusOk {
		t.Fatalf("WATCH handshake failed: status=%v msg=%q err=%v", status, msg, rErr)
	}

	kind, evRaw, sfErr := protocol.ReadWatchSubFrame(clientConn)
	if sfErr != nil {
		t.Fatalf("expected target event immediately without waiting 15s heartbeat, got err=%v", sfErr)
	}
	if kind != protocol.WatchFrameEvent {
		t.Fatalf("expected WatchFrameEvent (%d), got %d", protocol.WatchFrameEvent, kind)
	}
	var ev cdc.ChangeEvent
	if err := bson.Unmarshal(evRaw, &ev); err != nil {
		t.Fatalf("unmarshal event: %v", err)
	}
	if ev.Collection != "target" || ev.DocumentKey != "t-1" {
		t.Fatalf("unexpected event: %+v", ev)
	}

	_ = clientConn.Close()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("HandleWatch goroutine did not exit after client close")
	}
}

func TestWave1_P111_CombinedFTVectorPreFilterFallback(t *testing.T) {
	env := setupHandlerTestEnv(t)
	h := &ConnectionHandler{CollectionManager: env.cm, TransactionManager: env.tm, IsAuthenticated: true, IsRoot: true}
	col, err := env.cm.CreateCollection("comb")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	ctx := context.Background()
	if _, err := col.CreateIndexEx(ctx, store.IndexSpec{
		Name:   "idx_group",
		Fields: []store.IndexFieldSpec{{Field: "grp", Direction: "asc"}},
	}); err != nil {
		t.Fatalf("CreateIndexEx btree: %v", err)
	}
	if _, err := col.CreateIndexEx(ctx, store.IndexSpec{
		Name:   "idx_ft",
		Type:   store.IndexTypeFullText,
		Fields: []store.IndexFieldSpec{{Field: "body"}},
	}); err != nil {
		t.Fatalf("CreateIndexEx FT: %v", err)
	}
	if _, err := col.CreateIndexEx(ctx, store.IndexSpec{
		Name:   "idx_vec",
		Type:   store.IndexTypeVector,
		Fields: []store.IndexFieldSpec{{Field: "vec"}},
		Vector: &store.VectorIndexOptions{Dimensions: 4, Metric: "cosine", Quantization: "int8"},
	}); err != nil {
		t.Fatalf("CreateIndexEx vec: %v", err)
	}

	// Insert 4200 matching docs (>4096 pre_filter cap in combined branch) and 50 non-matching docs.
	const matchN = 4200
	batch := make(map[string][]byte, matchN+50)
	for i := 0; i < matchN; i++ {
		id := fmt.Sprintf("m_%04d", i)
		raw, _ := bson.Marshal(bson.M{
			"_id":  id,
			"grp":  "vip",
			"body": "distributed vector database engine",
			"vec":  []float64{1.0, float64(i%10) * 0.01, 0.1, 0.0},
		})
		batch[id] = raw
	}
	for i := 0; i < 50; i++ {
		id := fmt.Sprintf("o_%02d", i)
		raw, _ := bson.Marshal(bson.M{
			"_id":  id,
			"grp":  "other",
			"body": "distributed vector database engine",
			"vec":  []float64{1.0, 0.0, 0.1, 0.0},
		})
		batch[id] = raw
	}
	if _, _, err := col.SetMany(batch); err != nil {
		t.Fatalf("SetMany: %v", err)
	}
	if _, err := col.Analyze(ctx); err != nil {
		t.Fatalf("Analyze: %v", err)
	}

	// Force EstimatedDocCount=100000 so preThresh=5000 >= est(4200), selecting "pre_filter" initially
	// while the combined branch's 4096 cap rejects pre_filter and must downgrade to beam_filter.
	spy := &hybridSpyStore{DataStore: col, estCount: 100000}
	lim := 5
	res, _, qErr := h.processCollectionQueryWithStoreEx("comb", spy, &Query{
		Filter:       map[string]any{"field": "grp", "op": "=", "value": "vip"},
		Search:       &TextSearchClause{Query: "distributed vector"},
		VectorSearch: &VectorSearchClause{Field: "vec", Vector: []float64{1, 0, 0.1, 0}, K: 5},
		Limit:        &lim,
		Projection:   []string{"_id", "grp", "_score"},
	})
	if qErr != nil {
		t.Fatalf("combined hybrid query failed: %v", qErr)
	}
	if !spy.vecCalled || spy.capturedVec.Strategy != "beam_filter" {
		t.Fatalf("expected fallback to beam_filter, called=%v strategy=%q", spy.vecCalled, spy.capturedVec.Strategy)
	}
	if spy.capturedVec.CandidateIDs == nil && spy.capturedVec.FilterFn == nil {
		t.Fatal("expected CandidateIDs or FilterFn to be populated on beam_filter fallback")
	}
	docs := res.([]bson.M)
	if len(docs) != 5 {
		t.Fatalf("expected 5 hits after pre_filter->beam_filter fallback, got %d", len(docs))
	}
	for _, d := range docs {
		if d["grp"] != "vip" {
			t.Fatalf("leaked non-matching doc: %+v", d)
		}
	}
}

func TestWave1_P113_ReplicaMissingCollectionNilSafe(t *testing.T) {
	dir := t.TempDir()
	opts := store.EngineOptions{
		DataDir:           dir,
		CacheSizeBytes:    16 << 20,
		MemTableSizeBytes: 8 << 20,
		MaxOpenFiles:      128,
		MinFreeDiskBytes:  0,
		MemoryProfile:     "low",
		Role:              store.RoleReplica,
	}
	if err := store.InitEngine(opts); err != nil {
		t.Fatalf("InitEngine replica: %v", err)
	}
	defer func() { _ = store.CloseEngine() }()

	cm := store.NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		t.Fatalf("InitializeFromDisk replica: %v", err)
	}
	tm := store.NewTransactionManager(cm)
	h := &ConnectionHandler{
		CollectionManager:  cm,
		TransactionManager: tm,
		IsAuthenticated:    true,
		AuthenticatedUser:  "root",
		IsRoot:             true,
		AuthGeneration:     currentAuthGeneration(),
		Timeouts:           ConnectionTimeouts{ReadTimeout: 2 * time.Second, WriteTimeout: 2 * time.Second},
	}

	callCmd := func(writeFn func(*bytes.Buffer), handlerFn func(r io.Reader, c net.Conn)) (protocol.ResponseStatus, string) {
		var buf bytes.Buffer
		writeFn(&buf)
		payload := buf.Bytes()[1:]
		sConn, cConn := net.Pipe()
		defer cConn.Close()
		done := make(chan struct{})
		go func() {
			defer close(done)
			defer sConn.Close()
			handlerFn(bytes.NewReader(payload), sConn)
		}()
		_ = cConn.SetReadDeadline(time.Now().Add(2 * time.Second))
		st, msg, _, err := protocol.ReadResponse(cConn)
		<-done
		if err != nil {
			t.Fatalf("ReadResponse failed: %v", err)
		}
		return st, msg
	}

	docRaw, _ := bson.Marshal(bson.M{"_id": "1", "a": 1})
	st, _ := callCmd(func(b *bytes.Buffer) { _ = protocol.WriteCollectionItemSetCommand(b, "missing", "1", docRaw) }, h.HandleCollectionItemSet)
	if st != protocol.StatusError {
		t.Fatalf("expected StatusError on replica Set, got %v", st)
	}

	st, _ = callCmd(func(b *bytes.Buffer) { _ = protocol.WriteCollectionItemGetCommand(b, "missing", "1") }, h.handleCollectionItemGet)
	if st != protocol.StatusNotFound {
		t.Fatalf("expected StatusNotFound on replica Get, got %v", st)
	}

	h.AuthGeneration = currentAuthGeneration() - 1
	if h.refreshAuthenticatedSession() {
		t.Fatal("expected refreshAuthenticatedSession to return false cleanly when _system does not exist on replica")
	}

	h.IsAuthenticated = true
	h.IsRoot = true
	h.AuthGeneration = currentAuthGeneration()
	st, _ = callCmd(func(b *bytes.Buffer) {
		perms, _ := bson.Marshal(map[string]string{"missing": globalconst.PermissionRead})
		_ = protocol.WriteUserCreateCommand(b, "bob", "secret123", perms)
	}, h.HandleUserCreate)
	if st != protocol.StatusError {
		t.Fatalf("expected StatusError on replica UserCreate, got %v", st)
	}

	mutReq, _ := bson.Marshal(bson.M{"update": bson.M{"$set": bson.M{"a": 2}}, "upsert": true})
	st, _ = callCmd(func(b *bytes.Buffer) {
		_ = protocol.WriteCollectionItemMutateCommand(b, "missing", "1", mutReq)
	}, h.HandleCollectionItemMutate)
	if st != protocol.StatusError {
		t.Fatalf("expected StatusError on replica Mutate(upsert:true), got %v", st)
	}
}

func TestWave1_P2_HybridHugeOffsetNoOverflow(t *testing.T) {
	env := setupHandlerTestEnv(t)
	h := &ConnectionHandler{CollectionManager: env.cm, TransactionManager: env.tm, IsAuthenticated: true, IsRoot: true}
	col, err := env.cm.CreateCollection("huge_off")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	ctx := context.Background()
	if _, err := col.CreateIndexEx(ctx, store.IndexSpec{
		Name:   "idx_ft",
		Type:   store.IndexTypeFullText,
		Fields: []store.IndexFieldSpec{{Field: "body"}},
	}); err != nil {
		t.Fatalf("CreateIndexEx FT: %v", err)
	}
	raw, _ := bson.Marshal(bson.M{"_id": "d1", "body": "hello world"})
	if err := col.Set("d1", raw); err != nil {
		t.Fatalf("Set: %v", err)
	}

	lim := 5
	res, _, qErr := h.processCollectionQueryEx("huge_off", &Query{
		Search: &TextSearchClause{Query: "hello"},
		Filter: map[string]any{"field": "body", "op": "!=", "value": "never"},
		Limit:  &lim,
		Offset: math.MaxInt - 2,
	})
	if qErr != nil {
		t.Fatalf("expected huge offset hybrid query to succeed cleanly without overflow, got %v", qErr)
	}
	if docs, ok := res.([]bson.Raw); !ok || len(docs) != 0 {
		t.Fatalf("expected empty []bson.Raw result for huge offset, got %T len=%d", res, len(docs))
	}
}

func TestWave1_P2_ReadPreferenceAndMutateNonFiniteAndUpdateManyTxAtomicity(t *testing.T) {
	env := setupHandlerTestEnv(t)
	h := &ConnectionHandler{CollectionManager: env.cm, TransactionManager: env.tm, IsAuthenticated: true, AuthenticatedUser: "root", IsRoot: true, AuthGeneration: currentAuthGeneration()}

	// 1. read_preference enum validation
	for _, valid := range []string{"", "primary", "secondaryPreferred", "secondary_preferred"} {
		if err := h.validateAndAuthorizeQuery(&Query{ReadPreference: valid}); err != nil {
			t.Fatalf("expected valid read_preference %q, got %v", valid, err)
		}
	}
	if err := h.validateAndAuthorizeQuery(&Query{ReadPreference: "invalid_mode"}); err == nil {
		t.Fatal("expected invalid read_preference to be rejected")
	}

	col, err := env.cm.CreateCollection("p2_col")
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	doc1, _ := bson.Marshal(bson.M{"_id": "k1", "n": int64(1)})
	if err := col.Set("k1", doc1); err != nil {
		t.Fatalf("Set k1: %v", err)
	}

	// 2. Non-finite float in Mutate remaps to ERR_INVALID_UPDATE_OP
	mutReq, _ := bson.Marshal(bson.M{"update": bson.M{"$set": bson.M{"x": math.NaN()}}})
	var mutBuf bytes.Buffer
	_ = protocol.WriteCollectionItemMutateCommand(&mutBuf, "p2_col", "k1", mutReq)
	sConn, cConn := net.Pipe()
	go func() {
		defer sConn.Close()
		h.HandleCollectionItemMutate(bytes.NewReader(mutBuf.Bytes()[1:]), sConn)
	}()
	_ = cConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _, data, rErr := protocol.ReadResponse(cConn)
	_ = cConn.Close()
	if rErr != nil {
		t.Fatalf("ReadResponse mutate: %v", rErr)
	}
	var stErr protocol.StructuredError
	if err := bson.Unmarshal(data, &stErr); err != nil {
		t.Fatalf("expected structured error payload for NaN mutate, got err=%v", err)
	}
	if stErr.Code != protocol.ErrCodeInvalidUpdateOp {
		t.Fatalf("expected ERR_INVALID_UPDATE_OP for NaN mutate, got %q", stErr.Code)
	}

	// 3. UpdateMany in TX must validate ALL items before recording ANY TX ops
	txID, err := env.tm.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	defer func() { _ = env.tm.Rollback(txID) }()
	h.CurrentTransactionID = txID

	goodPatch, _ := bson.Marshal(bson.M{"$set": bson.M{"n": int64(99)}})
	badPatch, _ := bson.Marshal(bson.M{"$bogus": bson.M{"n": int64(1)}})
	updManyPayload, _ := bson.Marshal(bson.M{
		"array": []bson.M{
			{"_id": "k1", "patch": bson.Raw(goodPatch)},
			{"_id": "k1", "patch": bson.Raw(badPatch)},
		},
	})
	var umBuf bytes.Buffer
	_ = protocol.WriteCollectionItemUpdateManyCommand(&umBuf, "p2_col", updManyPayload)
	sConn2, cConn2 := net.Pipe()
	go func() {
		defer sConn2.Close()
		h.HandleCollectionItemUpdateMany(bytes.NewReader(umBuf.Bytes()[1:]), sConn2)
	}()
	_ = cConn2.SetReadDeadline(time.Now().Add(2 * time.Second))
	st, _, _, rErr := protocol.ReadResponse(cConn2)
	_ = cConn2.Close()
	if rErr != nil || st != protocol.StatusBadRequest {
		t.Fatalf("expected StatusBadRequest for invalid UpdateMany batch, got st=%v err=%v", st, rErr)
	}
	// Verify k1 was NOT modified in TX effective view (first op was NOT recorded!).
	eff, found, err := env.tm.GetEffectiveValue(txID, "p2_col", "k1")
	if err != nil || !found {
		t.Fatalf("GetEffectiveValue k1: found=%v err=%v", found, err)
	}
	var docMap bson.M
	_ = bson.Unmarshal(eff, &docMap)
	if docMap["n"] != int64(1) {
		t.Fatalf("expected first UpdateMany op NOT to be recorded on partial failure; got n=%v", docMap["n"])
	}

	// Ensure unused import guard for storage isn't triggered (check package).
	_ = storage.NSData
}
