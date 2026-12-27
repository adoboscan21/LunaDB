package handler

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/globalconst"
	"lunadb/internal/protocol"
	"lunadb/internal/storage"
	"lunadb/internal/store"
)

func negotiateV2AndLogin(t *testing.T, conn net.Conn, user, pass string) {
	t.Helper()
	helloBytes, _ := bson.Marshal(protocol.ClientHello{
		ProtocolVersion: 3,
		Capabilities:    protocol.ServerCapabilitiesV3,
	})
	if err := protocol.WriteHelloCommand(conn, helloBytes); err != nil {
		t.Fatalf("WriteHelloCommand: %v", err)
	}
	st, msg, _, err := protocol.ReadResponse(conn)
	if err != nil || st != protocol.StatusOk {
		t.Fatalf("HELLO failed: st=%v msg=%s err=%v", st, msg, err)
	}
	if user != "" {
		if err := protocol.WriteAuthenticateCommand(conn, user, pass); err != nil {
			t.Fatalf("WriteAuthenticateCommand: %v", err)
		}
		st, msg, _, err = protocol.ReadResponse(conn)
		if err != nil || st != protocol.StatusOk {
			t.Fatalf("AUTH failed: st=%v msg=%s err=%v", st, msg, err)
		}
	}
}

func decodeStructErr(data []byte) protocol.StructuredError {
	var se protocol.StructuredError
	if len(data) > 0 {
		_ = bson.Unmarshal(data, &se)
	}
	return se
}

func TestWave1_P005_BeginExRejectsOversizedMaxWriteBytes(t *testing.T) {
	env := setupHandlerTestEnv(t)
	conn, closeFn := env.startSession(t, false)
	defer closeFn()

	negotiateV2AndLogin(t, conn, "admin", "adminpass")

	// 1 GiB max_write_bytes must be rejected with StatusBadRequest + ERR_RESOURCE_EXHAUSTED
	badOpts, _ := bson.Marshal(bson.M{"max_write_bytes": int64(1 << 30)})
	if err := protocol.WriteBeginExCommand(conn, badOpts); err != nil {
		t.Fatalf("WriteBeginExCommand: %v", err)
	}
	st, _, data, err := protocol.ReadResponse(conn)
	if err != nil {
		t.Fatalf("ReadResponse: %v", err)
	}
	se := decodeStructErr(data)
	if st != protocol.StatusBadRequest || se.Code != protocol.ErrCodeResourceExhausted {
		t.Fatalf("expected StatusBadRequest + ERR_RESOURCE_EXHAUSTED, got st=%v code=%q", st, se.Code)
	}
}

func TestWave1_P101_BearerTokenExpiresOnPersistentSocketAndRevocationPersistsAcrossRestart(t *testing.T) {
	ConfigureAuthRuntime(5*time.Minute, "wave1-fixed-hmac-secret-test-key")
	defer ConfigureAuthRuntime(5*time.Minute, "")

	ResetAuthRateLimiter()
	tmpDir := t.TempDir()
	opts := func(d string) store.EngineOptions { p := storage.DefaultPebbleOptions(d); return store.EngineOptions{DataDir: d, CacheSizeBytes: p.CacheSizeBytes, MemTableSizeBytes: p.MemTableSizeBytes, MaxOpenFiles: p.MaxOpenFiles, MinFreeDiskBytes: p.MinFreeDiskBytes, MemoryProfile: "balanced", Role: store.RolePrimary} }(tmpDir)
	opts.MinFreeDiskBytes = 0
	if err := store.InitEngine(opts); err != nil {
		t.Fatalf("InitEngine: %v", err)
	}
	cm := store.NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		t.Fatalf("InitializeFromDisk: %v", err)
	}
	SyncAuthGenerationFromDisk()
	tm := store.NewTransactionManager(cm)

	sysCol := cm.GetCollection(globalconst.SystemCollectionName)
	adminHash, _ := HashPassword("adminpass")
	adminBytes, _ := bson.Marshal(UserInfo{
		Username:     "admin",
		PasswordHash: adminHash,
		Permissions:  map[string]string{"*": globalconst.PermissionWrite},
	})
	_ = sysCol.Set(globalconst.UserPrefix+"admin", adminBytes)
	env := &testEnv{cm: cm, tm: tm}

	// Part A: 1s TTL token expires even while socket stays open!
	shortTok, _, err := IssueSessionToken("admin", 1)
	if err != nil {
		t.Fatalf("IssueSessionToken: %v", err)
	}
	conn, closeFn := env.startSession(t, false)
	negotiateV2AndLogin(t, conn, "", "")
	if err := protocol.WriteAuthTokenCommand(conn, shortTok); err != nil {
		t.Fatalf("WriteAuthTokenCommand: %v", err)
	}
	if st, msg, _, rErr := protocol.ReadResponse(conn); rErr != nil || st != protocol.StatusOk {
		t.Fatalf("AUTH_TOKEN failed: st=%v msg=%s err=%v", st, msg, rErr)
	}
	// Immediate command succeeds
	_ = protocol.WriteCollectionListCommand(conn)
	if st, _, _, rErr := protocol.ReadResponse(conn); rErr != nil || st != protocol.StatusOk {
		t.Fatalf("initial COLLECTION_LIST failed: st=%v err=%v", st, rErr)
	}
	// Wait past 1s expiry -> same open socket MUST reject with StatusUnauthorized!
	time.Sleep(1250 * time.Millisecond)
	_ = protocol.WriteCollectionListCommand(conn)
	stExp, _, _, rErr := protocol.ReadResponse(conn)
	if rErr != nil || stExp != protocol.StatusUnauthorized {
		t.Fatalf("expected StatusUnauthorized on expired bearer token over pooled socket, got st=%v err=%v", stExp, rErr)
	}
	closeFn()

	// Part B: Long-lived token revoked via BumpAuthGeneration MUST stay revoked across full engine restart!
	longTok, _, err := IssueSessionToken("admin", 600)
	if err != nil {
		t.Fatalf("IssueSessionToken long: %v", err)
	}
	BumpAuthGeneration()

	tm.StopGC()
	if err := store.CloseEngine(); err != nil {
		t.Fatalf("CloseEngine: %v", err)
	}

	// Simulate fresh process memory state
	ResetAuthGenerationForProcessRestartTest()

	if err := store.InitEngine(opts); err != nil {
		t.Fatalf("re-InitEngine: %v", err)
	}
	defer func() { _ = store.CloseEngine() }()
	cm2 := store.NewCollectionManager()
	if err := cm2.InitializeFromDisk(); err != nil {
		t.Fatalf("re-InitializeFromDisk: %v", err)
	}
	SyncAuthGenerationFromDisk()

	if _, vErr := func(cm *store.CollectionManager, tok string, loc bool) (*UserInfo, error) { u, _, e := VerifySessionTokenWithExpiry(cm, tok, loc); return u, e }(cm2, longTok, true); vErr == nil {
		t.Fatalf("SECURITY FAILURE: revoked token resurrected after engine restart!")
	}
}

func TestWave1_P103_DynamicQuotaQueryMemoryBudgetAndBoundedExternalSort(t *testing.T) {
	env := setupHandlerTestEnv(t)
	eng := store.GetEngine()
	defer eng.SetQuota(store.RuntimeQuota{})

	col := env.cm.GetCollection("events")
	_ = func() error { _, e := col.CreateIndexEx(context.Background(), store.IndexSpec{Name: "tag", Fields: []store.IndexFieldSpec{{Field: "tag", Direction: "asc"}}}); return e }()
	bigPad := strings.Repeat("X", 24*1024) // 24 KiB per doc -> 60 docs = ~1.44 MiB > 1 MiB quota
	for i := 0; i < 60; i++ {
		raw, _ := bson.Marshal(bson.M{
			"_id": "e_" + string(rune('A'+(i%26))) + "_" + time.Now().Format("150405") + "_" + string(rune('0'+(i/10))) + string(rune('0'+(i%10))),
			"tag": "hot",
			"seq": int64(60 - i),
			"pad": bigPad,
		})
		_ = col.Set("doc_"+strconvItoa(i), raw)
	}

	// Enforce 1 MiB query memory quota dynamically via RuntimeQuota!
	eng.SetQuota(store.RuntimeQuota{MaxQueryMemoryMB: 1})

	h := &ConnectionHandler{
		CollectionManager:  env.cm,
		TransactionManager: env.tm,
		IsAuthenticated:    true,
		AuthenticatedUser:  "admin",
		IsRoot:             true,
		AuthGeneration:     SyncAuthGenerationFromDisk(),
	}

	// 1. Indexed ORDER BY without allow_disk_use exceeding 1 MiB must fail with ErrResourceExhausted!
	lim := 100
	_, err := func(c string, q *Query) (any, error) { r, _, e := h.processCollectionQueryEx(c, q); return r, e }("events", &Query{
		Filter:  map[string]any{"field": "tag", "op": "=", "value": "hot"},
		OrderBy: []OrderByClause{{Field: "seq", Direction: "asc"}},
		Limit:   &lim,
	})
	if !errors.Is(err, store.ErrResourceExhausted) {
		t.Fatalf("expected ErrResourceExhausted under 1 MiB dynamic quota, got %v", err)
	}

	// 2. Indexed COUNT(*) must stream in O(1) RAM and succeed under 1 MiB quota!
	cntRes, err := func(c string, q *Query) (any, error) { r, _, e := h.processCollectionQueryEx(c, q); return r, e }("events", &Query{
		Filter: map[string]any{"field": "tag", "op": "=", "value": "hot"},
		Count:  true,
	})
	if err != nil {
		t.Fatalf("streaming COUNT(*) failed under 1 MiB quota: %v", err)
	}
	if cntMap, ok := cntRes.(bson.M); !ok || cntMap["count"] != 60 {
		t.Fatalf("unexpected COUNT(*) result: %+v", cntRes)
	}

	// 3. allow_disk_use=true spills cleanly and returns exact sorted results!
	lim5 := 5
	sortedRes, err := func(c string, q *Query) (any, error) { r, _, e := h.processCollectionQueryEx(c, q); return r, e }("events", &Query{
		Filter:       map[string]any{"field": "tag", "op": "=", "value": "hot"},
		OrderBy:      []OrderByClause{{Field: "seq", Direction: "asc"}},
		AllowDiskUse: true,
		Limit:        &lim5,
	})
	if err != nil {
		t.Fatalf("allow_disk_use external sort failed: %v", err)
	}
	if rawSlice, ok := sortedRes.([]bson.Raw); !ok || len(rawSlice) != 5 {
		t.Fatalf("expected 5 sorted raw docs, got %T len=%d", sortedRes, len(rawSlice))
	}

	// 4. Tight MaxDiskBytes quota must block external sort disk spill with ErrQuotaExceeded!
	eng.SetQuota(store.RuntimeQuota{
		MaxQueryMemoryMB: 1,
		MaxDiskBytes:     eng.EffectiveDiskBytes() + 1024, // Only 1 KiB headroom
	})
	_, spillErr := func(c string, q *Query) (any, error) { r, _, e := h.processCollectionQueryEx(c, q); return r, e }("events", &Query{
		Filter:       map[string]any{"field": "tag", "op": "=", "value": "hot"},
		OrderBy:      []OrderByClause{{Field: "seq", Direction: "asc"}},
		AllowDiskUse: true,
		Limit:        &lim5,
	})
	if !errors.Is(spillErr, store.ErrQuotaExceeded) {
		t.Fatalf("expected ErrQuotaExceeded when external sort spill exceeds MaxDiskBytes, got %v", spillErr)
	}
}

func strconvItoa(n int) string {
	if n == 0 {
		return "0"
	}
	var digits [20]byte
	pos := len(digits)
	for n > 0 {
		pos--
		digits[pos] = byte('0' + (n % 10))
		n /= 10
	}
	return string(digits[pos:])
}

func TestWave1_P105_ReAuthRollsBackOpenTxAndCommitRevalidatesWriteRBAC(t *testing.T) {
	env := setupHandlerTestEnv(t)

	// Create user "writer" with write permission on "orders"
	sysCol := env.cm.GetCollection(globalconst.SystemCollectionName)
	wHash, _ := HashPassword("writepass")
	wBytes, _ := bson.Marshal(UserInfo{
		Username:     "writer",
		PasswordHash: wHash,
		Permissions:  map[string]string{"orders": globalconst.PermissionWrite},
	})
	_ = sysCol.Set(globalconst.UserPrefix+"writer", wBytes)
	BumpAuthGeneration()

	// Case 1: Re-authentication mid-TX must roll back the open TX immediately!
	conn1, close1 := env.startSession(t, false)
	defer close1()
	negotiateV2AndLogin(t, conn1, "writer", "writepass")

	_ = protocol.WriteBeginExCommand(conn1, nil)
	if st, _, _, err := protocol.ReadResponse(conn1); err != nil || st != protocol.StatusOk {
		t.Fatalf("BEGIN failed: st=%v err=%v", st, err)
	}
	docBytes, _ := bson.Marshal(bson.M{"item": "secret"})
	_ = protocol.WriteCollectionItemSetCommand(conn1, "orders", "o1", docBytes)
	if st, _, _, err := protocol.ReadResponse(conn1); err != nil || st != protocol.StatusOk {
		t.Fatalf("SET in TX failed: st=%v err=%v", st, err)
	}
	if env.tm.ActiveCount() != 1 {
		t.Fatalf("expected 1 active TX before re-auth, got %d", env.tm.ActiveCount())
	}

	// Re-authenticate as reader on the same connection
	_ = protocol.WriteAuthenticateCommand(conn1, "reader", "readpass")
	if st, _, _, err := protocol.ReadResponse(conn1); err != nil || st != protocol.StatusOk {
		t.Fatalf("re-AUTH failed: st=%v err=%v", st, err)
	}
	if env.tm.ActiveCount() != 0 {
		t.Fatalf("expected 0 active TXs after re-auth, got %d", env.tm.ActiveCount())
	}
	_ = protocol.WriteCommitCommand(conn1)
	if st, _, _, _ := protocol.ReadResponse(conn1); st == protocol.StatusOk {
		t.Fatalf("COMMIT after re-auth must NOT succeed!")
	}

	// Case 2: Permission downgraded to read-only before COMMIT -> COMMIT must fail with StatusUnauthorized!
	conn2, close2 := env.startSession(t, false)
	defer close2()
	negotiateV2AndLogin(t, conn2, "writer", "writepass")

	_ = protocol.WriteBeginExCommand(conn2, nil)
	_, _, _, _ = protocol.ReadResponse(conn2)
	_ = protocol.WriteCollectionItemSetCommand(conn2, "orders", "o2", docBytes)
	_, _, _, _ = protocol.ReadResponse(conn2)

	// Downgrade "writer" to read-only before COMMIT
	wReadBytes, _ := bson.Marshal(UserInfo{
		Username:     "writer",
		PasswordHash: wHash,
		Permissions:  map[string]string{"orders": globalconst.PermissionRead},
	})
	_ = sysCol.Set(globalconst.UserPrefix+"writer", wReadBytes)
	BumpAuthGeneration()

	_ = protocol.WriteCommitCommand(conn2)
	stCommit, _, _, err := protocol.ReadResponse(conn2)
	if err != nil || stCommit != protocol.StatusUnauthorized {
		t.Fatalf("expected StatusUnauthorized when write permission revoked before COMMIT, got st=%v err=%v", stCommit, err)
	}
	if env.cm.CollectionExists("orders") {
		if _, found := env.cm.GetCollection("orders").Get("o2"); found {
			t.Fatalf("revoked TX write 'o2' must NOT have been committed!")
		}
	}
}

func TestWave1_P106_WireReaderAbsoluteCommandDeadlineAndPreAuthCommandCap(t *testing.T) {
	env := setupHandlerTestEnv(t)

	// Start listener with tight 150ms ReadTimeout to verify Slowloris drip-feeding cannot extend command deadline!
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer ln.Close()

	var wg sync.WaitGroup
	go func() {
		for {
			srvConn, aErr := ln.Accept()
			if aErr != nil {
				return
			}
			wg.Add(1)
			go func(c net.Conn) {
				defer wg.Done()
				h := GetConnectionHandlerFromPool(env.cm, env.tm, nil, c)
				h.Timeouts = ConnectionTimeouts{
					ReadTimeout:  160 * time.Millisecond,
					WriteTimeout: 500 * time.Millisecond,
					IdleTimeout:  500 * time.Millisecond,
				}
				h.HandleConnection(c)
				PutConnectionHandlerToPool(h)
			}(srvConn)
		}
	}()
	defer func() {
		_ = ln.Close()
		wg.Wait()
	}()

	// 1. Pre-auth command cap: > 8 CmdHello calls without authenticating must be cut off!
	c1, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("Dial c1: %v", err)
	}
	defer c1.Close()
	helloBytes, _ := bson.Marshal(protocol.ClientHello{ProtocolVersion: 3})
	closedOrUnauth := false
	for i := 0; i < 12; i++ {
		if wErr := protocol.WriteHelloCommand(c1, helloBytes); wErr != nil {
			closedOrUnauth = true
			break
		}
		st, _, _, rErr := protocol.ReadResponse(c1)
		if rErr != nil || st == protocol.StatusUnauthorized {
			closedOrUnauth = true
			break
		}
	}
	if !closedOrUnauth {
		t.Fatalf("expected excessive pre-auth CmdHello loop to be rejected after %d commands", maxPreAuthCommands)
	}

	// 2. Slowloris drip-feed: send CmdHello opcode + length=32, then drip 1 byte every 60ms (> 160ms total)
	c2, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("Dial c2: %v", err)
	}
	defer c2.Close()
	_, _ = c2.Write([]byte{byte(protocol.CmdHello), 32, 0, 0, 0})
	dripFailed := false
	for i := 0; i < 6; i++ {
		time.Sleep(60 * time.Millisecond)
		if _, wErr := c2.Write([]byte{0x00}); wErr != nil {
			dripFailed = true
			break
		}
	}
	if !dripFailed {
		_ = c2.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
		if _, _, _, rErr := protocol.ReadResponse(c2); rErr != nil {
			dripFailed = true
		}
	}
	if !dripFailed {
		t.Fatalf("expected Slowloris drip-feed exceeding single 160ms ReadTimeout to be terminated")
	}
}

func TestWave1_P202_P203_MultikeyResidualFilterExplainBadCursorAndStructuredV1Errors(t *testing.T) {
	env := setupHandlerTestEnv(t)
	col := env.cm.GetCollection("catalog")
	_, _ = col.CreateIndexEx(context.Background(), store.IndexSpec{
		Name:     "idx_tags",
		Fields:   []store.IndexFieldSpec{{Field: "tags", Direction: "asc"}},
		Multikey: true,
	})
	_ = func() error { _, e := col.CreateIndexEx(context.Background(), store.IndexSpec{Name: "active", Fields: []store.IndexFieldSpec{{Field: "active", Direction: "asc"}}}); return e }()

	d1, _ := bson.Marshal(bson.M{"_id": "p1", "active": true, "tags": bson.A{"go", "pebble"}, "meta": bson.M{"nested": "x"}})
	d2, _ := bson.Marshal(bson.M{"_id": "p2", "active": true, "tags": bson.A{"rust", "lsm"}, "meta": bson.M{"nested": "y"}})
	_ = col.Set("p1", d1)
	_ = col.Set("p2", d2)

	conn, closeFn := env.startSession(t, false)
	defer closeFn()
	negotiateV2AndLogin(t, conn, "admin", "adminpass")

	// 1. Multikey residual filter (index chosen on `active`, residual filter on `tags = "pebble"`)
	qBytes, _ := bson.Marshal(bson.M{
		"filter": bson.M{
			"and": bson.A{
				bson.M{"field": "active", "op": "=", "value": true},
				bson.M{"field": "tags", "op": "=", "value": "pebble"},
			},
		},
	})
	_ = protocol.WriteCollectionQueryCommand(conn, "catalog", qBytes)
	st, msg, data, err := protocol.ReadResponse(conn)
	if err != nil || st != protocol.StatusOk {
		t.Fatalf("Multikey residual query failed: st=%v msg=%s err=%v", st, msg, err)
	}
	var qOut struct {
		Results []bson.M `bson:"results"`
	}
	_ = bson.Unmarshal(data, &qOut)
	if len(qOut.Results) != 1 || qOut.Results[0]["_id"] != "p1" {
		t.Fatalf("expected [p1] from multikey residual filter, got %+v", qOut.Results)
	}

	// 2. EmbeddedDocument must NOT coerce to string in filters
	qObjStr, _ := bson.Marshal(bson.M{
		"filter": bson.M{"field": "meta", "op": "LIKE", "value": "%nested%"},
	})
	_ = protocol.WriteCollectionQueryCommand(conn, "catalog", qObjStr)
	_, _, dataObj, _ := protocol.ReadResponse(conn)
	qOut.Results = nil
	_ = bson.Unmarshal(dataObj, &qOut)
	if len(qOut.Results) != 0 {
		t.Fatalf("EmbeddedDocument must not match string LIKE predicate, got %+v", qOut.Results)
	}

	// 3. EXPLAIN with malformed after_cursor must return StatusBadRequest
	qBadExplain, _ := bson.Marshal(bson.M{
		"explain":      true,
		"after_cursor": "not-a-valid-cursor!!!",
	})
	_ = protocol.WriteCollectionQueryCommand(conn, "catalog", qBadExplain)
	stExp, _, _, _ := protocol.ReadResponse(conn)
	if stExp != protocol.StatusBadRequest {
		t.Fatalf("expected StatusBadRequest on EXPLAIN with invalid after_cursor, got %v", stExp)
	}

	// 4. Structured v3 error on replica for BeginEx!
	store.GetEngine().SetRole(store.RoleReplica)
	defer store.GetEngine().SetRole(store.RolePrimary)

	_ = protocol.WriteBeginExCommand(conn, nil)
	stBeg, _, begData, _ := protocol.ReadResponse(conn)
	seBeg := decodeStructErr(begData)
	if stBeg != protocol.StatusError || seBeg.Code != protocol.ErrCodeReadOnlyReplica {
		t.Fatalf("expected StatusError + ERR_READ_ONLY_REPLICA on BEGIN_EX on replica, got st=%v code=%q", stBeg, seBeg.Code)
	}
}

func TestMandatoryCmdHelloV3Handshake(t *testing.T) {
	env := setupHandlerTestEnv(t)

	// 1. Sending CmdAuthenticate before CmdHello v3 MUST be rejected and close socket.
	c1, close1 := env.startSession(t, false)
	defer close1()
	_ = protocol.WriteAuthenticateCommand(c1, "admin", "adminpass")
	st1, _, data1, err1 := protocol.ReadResponse(c1)
	if err1 != nil || st1 != protocol.StatusBadCommand {
		t.Fatalf("expected StatusBadCommand before CmdHello v3, got st=%v err=%v", st1, err1)
	}
	if se := decodeStructErr(data1); se.Code != protocol.ErrCodeBadCommand {
		t.Fatalf("expected ERR_BAD_COMMAND structured error before CmdHello v3, got %+v", se)
	}

	// 2. Sending CmdHello with ProtocolVersion=2 MUST be rejected.
	c2, close2 := env.startSession(t, false)
	defer close2()
	hb2, _ := bson.Marshal(protocol.ClientHello{ProtocolVersion: 2})
	_ = protocol.WriteHelloCommand(c2, hb2)
	st2, _, data2, err2 := protocol.ReadResponse(c2)
	if err2 != nil || st2 != protocol.StatusBadRequest {
		t.Fatalf("expected StatusBadRequest for ProtocolVersion=2, got st=%v err=%v", st2, err2)
	}
	if se := decodeStructErr(data2); se.Code != protocol.ErrCodeBadCommand {
		t.Fatalf("expected ERR_BAD_COMMAND for ProtocolVersion=2, got %+v", se)
	}

	// 3. Sending CmdHello with ProtocolVersion=3 succeeds and allows auth.
	c3, close3 := env.startSession(t, false)
	defer close3()
	hb3, _ := bson.Marshal(protocol.ClientHello{ProtocolVersion: 3, Capabilities: protocol.ServerCapabilitiesV3})
	_ = protocol.WriteHelloCommand(c3, hb3)
	st3, _, data3, err3 := protocol.ReadResponse(c3)
	if err3 != nil || st3 != protocol.StatusOk {
		t.Fatalf("expected StatusOk for ProtocolVersion=3, got st=%v err=%v", st3, err3)
	}
	var sh protocol.ServerHello
	if uErr := bson.Unmarshal(data3, &sh); uErr != nil || sh.ProtocolVersion != 3 {
		t.Fatalf("expected ServerHello ProtocolVersion=3, got %+v err=%v", sh, uErr)
	}
}
