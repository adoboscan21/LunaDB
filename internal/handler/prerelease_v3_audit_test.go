package handler

import (
	"encoding/binary"
	"net"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/globalconst"
	"lunadb/internal/protocol"
)

func TestPreReleaseV3_P101_MutateRejectsDuplicateBSONKeysUnconditionally(t *testing.T) {
	env := setupHandlerTestEnv(t)
	conn, closeFn := env.startSession(t, false)
	defer closeFn()

	negotiateV2AndLogin(t, conn, "admin", "adminpass")

	if err := protocol.WriteCollectionCreateCommand(conn, "schemaless_mut"); err != nil {
		t.Fatalf("WriteCollectionCreateCommand: %v", err)
	}
	if st, msg, _, err := protocol.ReadResponse(conn); err != nil || st != protocol.StatusOk {
		t.Fatalf("create collection failed: st=%v msg=%s err=%v", st, msg, err)
	}

	// Construct raw BSON mutation envelope with duplicate "update" keys so an attacker cannot exploit parser mismatch.
	patch1, _ := bson.Marshal(bson.M{"$set": bson.M{"role": "viewer"}})
	patch2, _ := bson.Marshal(bson.M{"$set": bson.M{"role": "admin"}})
	var body []byte
	appendDoc := func(k string, doc []byte) {
		body = append(body, 0x03)
		body = append(body, []byte(k)...)
		body = append(body, 0x00)
		body = append(body, doc...)
	}
	appendDoc("update", patch1)
	appendDoc("update", patch2)
	body = append(body, 0x00)
	rawReq := make([]byte, 4+len(body))
	binary.LittleEndian.PutUint32(rawReq[:4], uint32(len(rawReq)))
	copy(rawReq[4:], body)

	if err := protocol.WriteCollectionItemMutateCommand(conn, "schemaless_mut", "u1", rawReq); err != nil {
		t.Fatalf("WriteCollectionItemMutateCommand: %v", err)
	}
	st, _, _, err := protocol.ReadResponse(conn)
	if err != nil {
		t.Fatalf("ReadResponse: %v", err)
	}
	if st != protocol.StatusBadRequest {
		t.Fatalf("expected duplicate BSON keys in CmdCollectionItemMutate to fail with StatusBadRequest, got %v", st)
	}
}

func TestPreReleaseV3_P102_WatchStreamRevokesImmediatelyOnAuthGenBumpOrPermissionRemoval(t *testing.T) {
	ConfigureAuthRuntime(5*time.Minute, "prerelease-v3-watch-hmac-test-secret")
	defer ConfigureAuthRuntime(5*time.Minute, "")

	env := setupHandlerTestEnv(t)

	// Create collection "feed" and user "alice" with read permission on "feed".
	adminConn, closeAdmin := env.startSession(t, false)
	defer closeAdmin()
	negotiateV2AndLogin(t, adminConn, "admin", "adminpass")

	if err := protocol.WriteCollectionCreateCommand(adminConn, "feed"); err != nil {
		t.Fatalf("WriteCollectionCreateCommand: %v", err)
	}
	if st, _, _, err := protocol.ReadResponse(adminConn); err != nil || st != protocol.StatusOk {
		t.Fatalf("create feed failed: st=%v err=%v", st, err)
	}

	aliceHash, err := HashPassword("alicepass123")
	if err != nil {
		t.Fatalf("HashPassword: %v", err)
	}
	sysCol := env.cm.GetCollection(globalconst.SystemCollectionName)
	aliceBytes, _ := bson.Marshal(UserInfo{
		Username:     "alice",
		PasswordHash: aliceHash,
		Permissions: map[string]string{
			"feed": globalconst.PermissionRead,
		},
	})
	if err := sysCol.Set(globalconst.UserPrefix+"alice", aliceBytes); err != nil {
		t.Fatalf("seed alice: %v", err)
	}

	// Subtest A: Bearer token authenticated WATCH stream terminates on BumpAuthGeneration().
	tok, _, err := IssueSessionToken("alice", 300)
	if err != nil {
		t.Fatalf("IssueSessionToken: %v", err)
	}
	watchConn1, closeWatch1 := env.startSession(t, false)
	defer closeWatch1()

	helloBytes, _ := bson.Marshal(protocol.ClientHello{
		ProtocolVersion: 2,
		Capabilities:    protocol.ServerCapabilitiesV2,
	})
	_ = protocol.WriteHelloCommand(watchConn1, helloBytes)
	_, _, _, _ = protocol.ReadResponse(watchConn1)

	if err := protocol.WriteAuthTokenCommand(watchConn1, tok); err != nil {
		t.Fatalf("WriteAuthTokenCommand: %v", err)
	}
	if st, msg, _, err := protocol.ReadResponse(watchConn1); err != nil || st != protocol.StatusOk {
		t.Fatalf("AuthToken failed: st=%v msg=%s err=%v", st, msg, err)
	}

	watchOpts, _ := bson.Marshal(bson.M{
		"collections":  bson.A{"feed"},
		"heartbeat_ms": 120,
	})
	if err := protocol.WriteWatchCommand(watchConn1, watchOpts); err != nil {
		t.Fatalf("WriteWatchCommand: %v", err)
	}
	// Read initial StatusOk handshake frame from WATCH.
	if st, msg, _, err := protocol.ReadResponse(watchConn1); err != nil || st != protocol.StatusOk {
		t.Fatalf("initial WATCH handshake failed: st=%v msg=%s err=%v", st, msg, err)
	}

	// Revoke all bearer tokens globally while WATCH is live.
	BumpAuthGeneration()

	_ = watchConn1.SetReadDeadline(time.Now().Add(3 * time.Second))
	gotAuthErr := false
	for i := 0; i < 8; i++ {
		kind, payload, rErr := protocol.ReadWatchSubFrame(watchConn1)
		if rErr != nil {
			break
		}
		if kind == protocol.WatchFrameEnd {
			se := decodeStructErr(payload)
			if se.Code == protocol.ErrCodeAuthInvalid {
				gotAuthErr = true
			}
			break
		}
	}
	if !gotAuthErr {
		t.Fatalf("expected active bearer-token WATCH stream to send WatchFrameEnd with ERR_AUTH_INVALID after BumpAuthGeneration()")
	}

	// Subtest B: Password-authenticated WATCH stream terminates when collection read permission is revoked.
	watchConn2, closeWatch2 := env.startSession(t, false)
	defer closeWatch2()
	negotiateV2AndLogin(t, watchConn2, "alice", "alicepass123")

	if err := protocol.WriteWatchCommand(watchConn2, watchOpts); err != nil {
		t.Fatalf("WriteWatchCommand(2): %v", err)
	}
	if st, msg, _, err := protocol.ReadResponse(watchConn2); err != nil || st != protocol.StatusOk {
		t.Fatalf("initial WATCH(2) handshake failed: st=%v msg=%s err=%v", st, msg, err)
	}

	// Revoke alice's PermissionRead on "feed" in _system and bump auth generation (as HandleUserUpdate / /admin/users do)!
	aliceRevokedBytes, _ := bson.Marshal(UserInfo{
		Username:     "alice",
		PasswordHash: aliceHash,
		Permissions:  map[string]string{},
	})
	if err := sysCol.Set(globalconst.UserPrefix+"alice", aliceRevokedBytes); err != nil {
		t.Fatalf("revoke alice feed permission: %v", err)
	}
	BumpAuthGeneration()

	_ = watchConn2.SetReadDeadline(time.Now().Add(3 * time.Second))
	gotPermRevoke := false
	for i := 0; i < 8; i++ {
		kind, payload, rErr := protocol.ReadWatchSubFrame(watchConn2)
		if rErr != nil {
			if ne, ok := rErr.(net.Error); ok && ne.Timeout() {
				t.Fatalf("timed out waiting for permission revocation on active WATCH stream")
			}
			break
		}
		if kind == protocol.WatchFrameEnd {
			se := decodeStructErr(payload)
			if se.Code == protocol.ErrCodeAuthInvalid {
				gotPermRevoke = true
			}
			break
		}
	}
	if !gotPermRevoke {
		t.Fatalf("expected active WATCH stream to send WatchFrameEnd with ERR_AUTH_INVALID after collection read permission removal")
	}
}
