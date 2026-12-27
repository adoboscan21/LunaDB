package handler

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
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

type testEnv struct {
	cm *store.CollectionManager
	tm *store.TransactionManager
}

func setupHandlerTestEnv(t *testing.T) *testEnv {
	t.Helper()
	ResetAuthRateLimiter()
	tmpDir := t.TempDir()
	opts := func(d string) store.EngineOptions { p := storage.DefaultPebbleOptions(d); return store.EngineOptions{DataDir: d, CacheSizeBytes: p.CacheSizeBytes, MemTableSizeBytes: p.MemTableSizeBytes, MaxOpenFiles: p.MaxOpenFiles, MinFreeDiskBytes: p.MinFreeDiskBytes, MemoryProfile: "balanced", Role: store.RolePrimary} }(tmpDir)
	opts.MinFreeDiskBytes = 0
	if err := store.InitEngine(opts); err != nil {
		t.Fatalf("InitEngine failed: %v", err)
	}
	cm := store.NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		t.Fatalf("InitializeFromDisk failed: %v", err)
	}
	tm := store.NewTransactionManager(cm)

	// Crear usuarios root y admin (sin permiso _system).
	sysCol := cm.GetCollection(globalconst.SystemCollectionName)
	rootHash, _ := HashPassword("rootpass")
	rootBytes, _ := bson.Marshal(UserInfo{
		Username:     "root",
		PasswordHash: rootHash,
		IsRoot:       true,
		Permissions:  map[string]string{"*": globalconst.PermissionWrite},
	})
	_ = sysCol.Set(globalconst.UserPrefix+"root", rootBytes)

	adminHash, _ := HashPassword("adminpass")
	adminBytes, _ := bson.Marshal(UserInfo{
		Username:     "admin",
		PasswordHash: adminHash,
		IsRoot:       false,
		Permissions:  map[string]string{"*": globalconst.PermissionWrite},
	})
	_ = sysCol.Set(globalconst.UserPrefix+"admin", adminBytes)

	readerHash, _ := HashPassword("readpass")
	readerBytes, _ := bson.Marshal(UserInfo{
		Username:     "reader",
		PasswordHash: readerHash,
		IsRoot:       false,
		Permissions:  map[string]string{"public": globalconst.PermissionRead},
	})
	_ = sysCol.Set(globalconst.UserPrefix+"reader", readerBytes)

	t.Cleanup(func() {
		ResetAuthRateLimiter()
		tm.StopGC()
		_ = store.CloseEngine()
	})

	return &testEnv{cm: cm, tm: tm}
}

// startLocalSession abre una sesión TCP real sobre 127.0.0.1:0 (cumpliendo la regla de solo escuchar en localhost).
func (e *testEnv) startSession(t *testing.T, forceNonLocalhost bool) (net.Conn, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen on 127.0.0.1:0 failed: %v", err)
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		srvConn, err := ln.Accept()
		if err != nil {
			return
		}
		h := GetConnectionHandlerFromPool(e.cm, e.tm, nil, srvConn)
		if forceNonLocalhost {
			h.IsLocalhostConn = false
		}
		h.Timeouts = ConnectionTimeouts{
			ReadTimeout:  2 * time.Second,
			WriteTimeout: 2 * time.Second,
			IdleTimeout:  5 * time.Second,
		}
		h.HandleConnection(srvConn)
		PutConnectionHandlerToPool(h)
	}()

	cliConn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		_ = ln.Close()
		t.Fatalf("net.Dial failed: %v", err)
	}

	cleanup := func() {
		_ = cliConn.Close()
		_ = ln.Close()
		wg.Wait()
	}
	return cliConn, cleanup
}

func readClientResponse(t *testing.T, r io.Reader) (protocol.ResponseStatus, string, []byte) {
	t.Helper()
	var st [1]byte
	if _, err := io.ReadFull(r, st[:]); err != nil {
		t.Fatalf("failed reading response status: %v", err)
	}
	msg, err := protocol.ReadString(r)
	if err != nil {
		t.Fatalf("failed reading response message: %v", err)
	}
	data, err := protocol.ReadBytes(r)
	if err != nil {
		t.Fatalf("failed reading response data: %v", err)
	}
	return protocol.ResponseStatus(st[0]), msg, data
}

func authClient(t *testing.T, conn net.Conn, user, pass string) (protocol.ResponseStatus, string) {
	t.Helper()
	hb, _ := bson.Marshal(protocol.ClientHello{ProtocolVersion: 3, Capabilities: protocol.ServerCapabilitiesV3})
	if err := protocol.WriteHelloCommand(conn, hb); err != nil {
		t.Fatalf("WriteHelloCommand failed: %v", err)
	}
	if st, msg, _ := readClientResponse(t, conn); st != protocol.StatusOk {
		t.Fatalf("HELLO v3 failed: st=%v msg=%s", st, msg)
	}
	if err := protocol.WriteAuthenticateCommand(conn, user, pass); err != nil {
		t.Fatalf("WriteAuthenticateCommand failed: %v", err)
	}
	st, msg, _ := readClientResponse(t, conn)
	return st, msg
}

func TestPrivilegeEscalationBlockedOnSystemAndInternalCollections(t *testing.T) {
	env := setupHandlerTestEnv(t)
	conn, cleanup := env.startSession(t, false)
	defer cleanup()

	if st, msg := authClient(t, conn, "admin", "adminpass"); st != protocol.StatusOk {
		t.Fatalf("admin login failed: %v %s", st, msg)
	}

	// 1. admin (con "*": "write") NO debe poder leer, escribir, consultar ni borrar _system, _catalog o _idx_* (P0-01, P1-15).
	escalateDoc, _ := bson.Marshal(bson.M{"is_root": true})
	escalateMut, _ := bson.Marshal(bson.M{"update": bson.M{"$set": bson.M{"is_root": true}}})
	for _, reserved := range []string{"_system", "_catalog", "_idx_5:users_email", "_2pc_prepared"} {
		_ = protocol.WriteCollectionItemGetCommand(conn, reserved, "user:root")
		if st, _, _ := readClientResponse(t, conn); st == protocol.StatusOk {
			t.Fatalf("SECURITY BREACH: admin could GET from reserved collection %s", reserved)
		}

		_ = protocol.WriteCollectionItemMutateCommand(conn, reserved, "user:admin", escalateMut)
		if st, _, _ := readClientResponse(t, conn); st == protocol.StatusOk {
			t.Fatalf("SECURITY BREACH: admin could MUTATE reserved collection %s", reserved)
		}

		_ = protocol.WriteCollectionItemSetCommand(conn, reserved, "user:evil", escalateDoc)
		if st, _, _ := readClientResponse(t, conn); st == protocol.StatusOk {
			t.Fatalf("SECURITY BREACH: admin could SET in reserved collection %s", reserved)
		}

		_ = protocol.WriteCollectionDeleteCommand(conn, reserved)
		if st, _, _ := readClientResponse(t, conn); st == protocol.StatusOk {
			t.Fatalf("SECURITY BREACH: admin could DELETE_COLLECTION %s", reserved)
		}

		emptyQuery, _ := bson.Marshal(bson.M{})
		_ = protocol.WriteCollectionQueryCommand(conn, reserved, emptyQuery)
		if st, _, _ := readClientResponse(t, conn); st == protocol.StatusOk {
			t.Fatalf("SECURITY BREACH: admin could QUERY reserved collection %s", reserved)
		}
	}

	// 2. admin (con "*": "write" pero sin "_system": "write") tampoco debe poder crear usuarios ("*" no cubre _system).
	permsBytes, _ := bson.Marshal(map[string]string{"*": "write"})
	_ = protocol.WriteUserCreateCommand(conn, "attacker", "StrongPass123", permsBytes)
	if st, _, _ := readClientResponse(t, conn); st != protocol.StatusUnauthorized {
		t.Fatalf("expected StatusUnauthorized when admin creates user without explicit _system write, got %v", st)
	}
}

func TestUnauthorizedSetDoesNotCreateCollectionOrLeakKeyExistence(t *testing.T) {
	env := setupHandlerTestEnv(t)

	// Preparar colección privada con una clave existente.
	privCol := env.cm.GetCollection("payroll")
	secretDoc, _ := bson.Marshal(bson.M{"_id": "ceo", "salary": 999999})
	_ = privCol.Insert("ceo", secretDoc)

	conn, cleanup := env.startSession(t, false)
	defer cleanup()

	if st, _ := authClient(t, conn, "reader", "readpass"); st != protocol.StatusOk {
		t.Fatalf("reader login failed")
	}

	// 1. Intentar SET sobre una clave existente ("ceo") vs inexistente ("intern") en colección sin permiso:
	// Ambos deben devolver exactamente el mismo StatusUnauthorized sin revelar si la clave existe (P0-03).
	payload, _ := bson.Marshal(bson.M{"hack": 1})
	_ = protocol.WriteCollectionItemSetCommand(conn, "payroll", "ceo", payload)
	st1, msg1, _ := readClientResponse(t, conn)

	_ = protocol.WriteCollectionItemSetCommand(conn, "payroll", "intern", payload)
	st2, msg2, _ := readClientResponse(t, conn)

	if st1 != protocol.StatusUnauthorized || st2 != protocol.StatusUnauthorized || msg1 != msg2 {
		t.Fatalf("KEY ORACLE DETECTED: existing=(%v, %q) missing=(%v, %q)", st1, msg1, st2, msg2)
	}

	// 2. Intentar SET o GET sobre una colección nueva NO debe crearla en disco (P0-03, P1-15).
	_ = protocol.WriteCollectionItemSetCommand(conn, "phantom_col", "k1", payload)
	_, _, _ = readClientResponse(t, conn)
	if env.cm.CollectionExists("phantom_col") {
		t.Fatalf("unauthorized SET created phantom_col on disk!")
	}

	// Incluso un usuario con permisos haciendo GET sobre colección inexistente no debe crearla en disco (P1-15).
	adminConn, adminCleanup := env.startSession(t, false)
	defer adminCleanup()
	_, _ = authClient(t, adminConn, "admin", "adminpass")

	_ = protocol.WriteCollectionItemGetCommand(adminConn, "typo_collection", "k1")
	if st, _, _ := readClientResponse(t, adminConn); st != protocol.StatusNotFound {
		t.Fatalf("expected StatusNotFound on GET missing collection, got %v", st)
	}
	if env.cm.CollectionExists("typo_collection") {
		t.Fatalf("GET on non-existent collection created empty bucket on disk!")
	}
}

func tryReadClientResponse(r io.Reader) (protocol.ResponseStatus, string, []byte, error) {
	var st [1]byte
	if _, err := io.ReadFull(r, st[:]); err != nil {
		return 0, "", nil, err
	}
	msg, err := protocol.ReadString(r)
	if err != nil {
		return protocol.ResponseStatus(st[0]), "", nil, err
	}
	data, err := protocol.ReadBytes(r)
	if err != nil {
		return protocol.ResponseStatus(st[0]), msg, nil, err
	}
	return protocol.ResponseStatus(st[0]), msg, data, nil
}

func TestPreAuthOOMAndStreamDesyncClosesConnection(t *testing.T) {
	env := setupHandlerTestEnv(t)
	var probe [1]byte

	// 1a. Pre-Hello comando sin bytes extra en el buffer: debe responder StatusBadCommand y cerrar el socket antes de pedir payload.
	connHdr, cleanupHdr := env.startSession(t, false)
	defer cleanupHdr()
	if _, err := connHdr.Write([]byte{byte(protocol.CmdCollectionUpdateWhere)}); err != nil {
		t.Fatalf("failed writing pre-hello command byte: %v", err)
	}
	stHdr, _, _ := readClientResponse(t, connHdr)
	if stHdr != protocol.StatusBadCommand {
		t.Fatalf("expected StatusBadCommand pre-hello, got %v", stHdr)
	}
	if _, err := connHdr.Read(probe[:]); !errors.Is(err, io.EOF) && err == nil {
		t.Fatalf("expected server to close connection immediately after pre-hello command violation")
	}

	// 1a-post-hello. Post-Hello / Pre-Auth comando sin bytes extra: debe responder StatusUnauthorized y cerrar el socket antes de pedir payload (P0-10).
	connPreAuth, cleanupPreAuth := env.startSession(t, false)
	defer cleanupPreAuth()
	hb, _ := bson.Marshal(protocol.ClientHello{ProtocolVersion: 3, Capabilities: protocol.ServerCapabilitiesV3})
	if err := protocol.WriteHelloCommand(connPreAuth, hb); err != nil {
		t.Fatalf("WriteHelloCommand failed: %v", err)
	}
	if stHello, msgHello, _ := readClientResponse(t, connPreAuth); stHello != protocol.StatusOk {
		t.Fatalf("HELLO v3 failed: st=%v msg=%s", stHello, msgHello)
	}
	if _, err := connPreAuth.Write([]byte{byte(protocol.CmdCollectionUpdateWhere)}); err != nil {
		t.Fatalf("failed writing pre-auth command byte: %v", err)
	}
	stPreAuth, _, _ := readClientResponse(t, connPreAuth)
	if stPreAuth != protocol.StatusUnauthorized {
		t.Fatalf("expected StatusUnauthorized pre-auth post-hello, got %v", stPreAuth)
	}
	if _, err := connPreAuth.Read(probe[:]); !errors.Is(err, io.EOF) && err == nil {
		t.Fatalf("expected server to close connection immediately after pre-auth command violation")
	}

	// 1b. Pre-Auth ráfaga OOM: enviar CmdCollectionItemDeleteMany con keysCount=0xFFFFFFFF sin autenticarse (P0-10).
	// Nota: En Windows (Winsock), cuando el servidor cierra el socket dejando bytes sin leer en SO_RCVBUF,
	// el kernel puede emitir RST (WSAECONNRESET) antes o después de entregar la trama StatusUnauthorized.
	conn, cleanup := env.startSession(t, false)
	defer cleanup()

	var attack bytes.Buffer
	attack.WriteByte(byte(protocol.CmdCollectionItemDeleteMany))
	var strLen [4]byte
	protocol.ByteOrder.PutUint32(strLen[:], uint32(len("users")))
	attack.Write(strLen[:])
	attack.WriteString("users")
	_ = binary.Write(&attack, protocol.ByteOrder, uint32(0xFFFFFFFF))
	_, _ = conn.Write(attack.Bytes())

	if st, _, _, readErr := tryReadClientResponse(conn); readErr == nil {
		if st != protocol.StatusUnauthorized && st != protocol.StatusBadCommand {
			t.Fatalf("expected StatusUnauthorized/StatusBadCommand pre-auth, got %v", st)
		}
	}
	if _, err := conn.Read(probe[:]); err == nil {
		t.Fatalf("expected server to close connection after pre-auth OOM burst")
	}
	cleanup()

	// 2. Post-Auth error de framing: longitud de string > MaxStringLen DEBE cerrar el socket (nunca continue / desync, P1-09).
	conn2, cleanup2 := env.startSession(t, false)
	defer cleanup2()
	if st2, _ := authClient(t, conn2, "admin", "adminpass"); st2 != protocol.StatusOk {
		t.Fatalf("admin login failed")
	}

	var malformed bytes.Buffer
	malformed.WriteByte(byte(protocol.CmdCollectionCreate))
	_ = binary.Write(&malformed, protocol.ByteOrder, protocol.MaxStringLen+100)
	malformed.Write([]byte{byte(protocol.CmdCollectionCreate), 4, 0, 0, 0, 'p', 'w', 'n', '!'})
	_, _ = conn2.Write(malformed.Bytes())

	if stMal, _, _, readErr := tryReadClientResponse(conn2); readErr == nil {
		if stMal == protocol.StatusOk {
			t.Fatalf("expected error response on malformed oversized string")
		}
	}
	if _, err := conn2.Read(probe[:]); err == nil {
		t.Fatalf("expected connection closed on framing error to prevent TCP stream desync")
	}
	cleanup2()
	if env.cm.CollectionExists("pwn!") {
		t.Fatalf("CRITICAL: TCP stream desynchronized and executed trailing smuggled command!")
	}
}

func TestRemoteRootOracleBlockedAndSessionRevocation(t *testing.T) {
	env := setupHandlerTestEnv(t)

	// 1. Conexión remota (IsLocalhostConn=false): contraseña incorrecta vs contraseña correcta de root
	// deben devolver EXACTAMENTE el mismo mensaje genérico (P1-10).
	remConn1, remClean1 := env.startSession(t, true)
	defer remClean1()
	stWrong, msgWrong := authClient(t, remConn1, "root", "wrong-password")

	remConn2, remClean2 := env.startSession(t, true)
	defer remClean2()
	stRight, msgRight := authClient(t, remConn2, "root", "rootpass")

	if stWrong != protocol.StatusUnauthorized || stRight != protocol.StatusUnauthorized || msgWrong != msgRight {
		t.Fatalf("REMOTE ROOT ORACLE DETECTED: wrong=(%v,%q) right=(%v,%q)", stWrong, msgWrong, stRight, msgRight)
	}

	// 2. Revocación inmediata de sesión cuando root elimina un usuario con conexión activa (P1-10).
	rootConn, rootClean := env.startSession(t, false)
	defer rootClean()
	if st, _ := authClient(t, rootConn, "root", "rootpass"); st != protocol.StatusOk {
		t.Fatalf("localhost root login failed")
	}

	perms, _ := bson.Marshal(map[string]string{"docs": "write"})
	_ = protocol.WriteUserCreateCommand(rootConn, "tempuser", "TempPass123", perms)
	if st, msg, _ := readClientResponse(t, rootConn); st != protocol.StatusOk {
		t.Fatalf("user create failed: %v %s", st, msg)
	}

	userConn, userClean := env.startSession(t, false)
	defer userClean()
	if st, _ := authClient(t, userConn, "tempuser", "TempPass123"); st != protocol.StatusOk {
		t.Fatalf("tempuser login failed")
	}

	_ = protocol.WriteCollectionCreateCommand(userConn, "docs")
	if st, _, _ := readClientResponse(t, userConn); st != protocol.StatusOk {
		t.Fatalf("tempuser create collection failed")
	}

	// Root elimina a tempuser mientras userConn sigue abierta.
	_ = protocol.WriteUserDeleteCommand(rootConn, "tempuser")
	if st, _, _ := readClientResponse(t, rootConn); st != protocol.StatusOk {
		t.Fatalf("root user delete failed")
	}

	// El siguiente comando en userConn DEBE ser rechazado con StatusUnauthorized.
	_ = protocol.WriteCollectionListCommand(userConn)
	if st, msg, _ := readClientResponse(t, userConn); st != protocol.StatusUnauthorized {
		t.Fatalf("expected revoked session to receive StatusUnauthorized, got %v (%s)", st, msg)
	}
}

func TestCorruptedRootRecordCannotBeDeletedOrModified(t *testing.T) {
	env := setupHandlerTestEnv(t)

	rootConn, rootClean := env.startSession(t, false)
	defer rootClean()
	if st, _ := authClient(t, rootConn, "root", "rootpass"); st != protocol.StatusOk {
		t.Fatalf("root login failed")
	}

	// Crear un usuario administrador de _system y corromper un registro para verificar fail-closed (P1-11).
	sysPerms, _ := bson.Marshal(map[string]string{globalconst.SystemCollectionName: "write"})
	_ = protocol.WriteUserCreateCommand(rootConn, "secadmin", "SecAdminPass1", sysPerms)
	_, _, _ = readClientResponse(t, rootConn)

	// Permisos con nivel inválido ("superadmin") deben ser rechazados con StatusBadRequest.
	badPerms, _ := bson.Marshal(map[string]string{"orders": "superadmin"})
	_ = protocol.WriteUserCreateCommand(rootConn, "badpermuser", "ValidPass1", badPerms)
	if st, _, _ := readClientResponse(t, rootConn); st != protocol.StatusBadRequest {
		t.Fatalf("expected StatusBadRequest for invalid permission level, got %v", st)
	}

	// Corromper un registro de usuario en _system y verificar que UserDelete / UserUpdate fallan en cerrado.
	sysCol := env.cm.GetCollection(globalconst.SystemCollectionName)
	_ = sysCol.Set(globalconst.UserPrefix+"brokenuser", []byte{0xFF, 0x01, 0x02})

	secConn, secClean := env.startSession(t, false)
	defer secClean()
	_, _ = authClient(t, secConn, "secadmin", "SecAdminPass1")

	_ = protocol.WriteUserDeleteCommand(secConn, "brokenuser")
	if st, _, _ := readClientResponse(t, secConn); st != protocol.StatusError {
		t.Fatalf("expected fail-closed StatusError on corrupted user delete, got %v", st)
	}

	validPerms, _ := bson.Marshal(map[string]string{"orders": "read"})
	_ = protocol.WriteUserUpdateCommand(secConn, "brokenuser", validPerms)
	if st, _, _ := readClientResponse(t, secConn); st != protocol.StatusError {
		t.Fatalf("expected fail-closed StatusError on corrupted user update, got %v", st)
	}
}

func TestSetManyMalformedBSONNoPanicAndIDCoherence(t *testing.T) {
	env := setupHandlerTestEnv(t)
	conn, cleanup := env.startSession(t, false)
	defer cleanup()
	_, _ = authClient(t, conn, "admin", "adminpass")

	// 1. "array" no es un BSON Array (es un string) -> NO debe hacer panic (P0-14).
	notAnArray, _ := bson.Marshal(bson.M{"array": "not-an-array"})
	_ = protocol.WriteCollectionItemSetManyCommand(conn, "items", notAnArray)
	if st, _, _ := readClientResponse(t, conn); st != protocol.StatusBadRequest {
		t.Fatalf("expected StatusBadRequest when 'array' is not a BSON array, got %v", st)
	}

	// 2. Elementos mixtos: primitivos inválidos + _id numérico (no string) + _id duplicado en el mismo lote (P0-14, P1-16).
	mixedBatch, _ := bson.Marshal(bson.M{
		"array": bson.A{
			12345,
			"invalid-primitive",
			bson.M{"_id": 999, "name": "NumericID"},
			bson.M{"_id": "dup-key", "name": "First"},
			bson.M{"_id": "dup-key", "name": "SecondDuplicate"},
		},
	})
	_ = protocol.WriteCollectionItemSetManyCommand(conn, "items", mixedBatch)
	st, msg, _ := readClientResponse(t, conn)
	if st != protocol.StatusOk {
		t.Fatalf("expected StatusOk on mixed SetMany, got %v: %s", st, msg)
	}
	if !strings.Contains(msg, "2 items set") || !strings.Contains(msg, "1 duplicates skipped") || !strings.Contains(msg, "2 invalid") {
		t.Fatalf("unexpected SetMany summary counters: %s", msg)
	}

	// Verify that every stored document has a string _id identical to its physical Pebble key.
	col := env.cm.GetCollection("items")
	docCount := 0
	col.StreamAll(func(key string, val []byte) bool {
		docCount++
		var m bson.M
		if err := bson.Unmarshal(val, &m); err != nil {
			t.Errorf("Unmarshal failed: %v", err)
			return false
		}
		idStr, ok := m[globalconst.ID].(string)
		if !ok || idStr != key {
			t.Errorf("_id mismatch: storageKey=%q doc[_id]=%v (%T)", key, m[globalconst.ID], m[globalconst.ID])
		}
		return true
	})
	if docCount != 2 {
		t.Fatalf("expected 2 stored items, got %d", docCount)
	}
}

func TestTransactionWireReadYourOwnWritesAndItemList(t *testing.T) {
	env := setupHandlerTestEnv(t)
	conn, cleanup := env.startSession(t, false)
	defer cleanup()
	_, _ = authClient(t, conn, "root", "rootpass")

	// BEGIN -> SET -> UPDATE -> GET (Read-Your-Own-Writes) -> COMMIT -> ITEM_LIST
	_ = protocol.WriteBeginExCommand(conn, nil)
	if st, _, _ := readClientResponse(t, conn); st != protocol.StatusOk {
		t.Fatalf("BEGIN failed")
	}

	initialDoc, _ := bson.Marshal(bson.M{"title": "Draft", "views": 1})
	_ = protocol.WriteCollectionItemSetCommand(conn, "articles", "art-1", initialDoc)
	if st, _, _ := readClientResponse(t, conn); st != protocol.StatusOk {
		t.Fatalf("SET in TX failed")
	}

	patchDoc, _ := bson.Marshal(bson.M{"update": bson.M{"$set": bson.M{"title": "Published", "views": 10}}})
	_ = protocol.WriteCollectionItemMutateCommand(conn, "articles", "art-1", patchDoc)
	if st, msg, _ := readClientResponse(t, conn); st != protocol.StatusOk {
		t.Fatalf("MUTATE after SET in same TX failed: %v %s", st, msg)
	}

	_ = protocol.WriteCollectionItemGetCommand(conn, "articles", "art-1")
	stGet, _, dataGet := readClientResponse(t, conn)
	if stGet != protocol.StatusOk {
		t.Fatalf("GET in TX (Read-Your-Own-Writes) failed")
	}
	var txDoc bson.M
	_ = bson.Unmarshal(dataGet, &txDoc)
	if txDoc["title"] != "Published" {
		t.Fatalf("expected Read-Your-Own-Writes title='Published', got %v", txDoc)
	}

	_ = protocol.WriteCommitCommand(conn)
	if st, msg, _ := readClientResponse(t, conn); st != protocol.StatusOk {
		t.Fatalf("COMMIT failed: %v %s", st, msg)
	}

	_ = protocol.WriteCollectionItemListCommand(conn, "articles")
	stList, _, listBytes := readClientResponse(t, conn)
	if stList != protocol.StatusOk || len(listBytes) == 0 {
		t.Fatalf("ITEM_LIST failed: %v", stList)
	}
}

func TestBackupUniquenessAndRestorePathTraversalBlocked(t *testing.T) {
	origWD, err := os.Getwd()
	if err != nil {
		t.Fatalf("Getwd failed: %v", err)
	}
	tmpWork := t.TempDir()
	if err := os.Chdir(tmpWork); err != nil {
		t.Fatalf("Chdir failed: %v", err)
	}
	defer func() {
		_ = os.Chdir(origWD)
	}()

	env := setupHandlerTestEnv(t)
	conn, cleanup := env.startSession(t, false)
	defer cleanup()
	_, _ = authClient(t, conn, "root", "rootpass")

	// Dos backups consecutivos inmediatos NO deben colisionar en nombre (P1-08).
	_ = protocol.WriteBackupCommand(conn)
	st1, msg1, _ := readClientResponse(t, conn)
	_ = protocol.WriteBackupCommand(conn)
	st2, msg2, _ := readClientResponse(t, conn)
	if st1 != protocol.StatusOk || st2 != protocol.StatusOk || msg1 == msg2 {
		t.Fatalf("concurrent/rapid backups failed or collided: (%v,%s) vs (%v,%s)", st1, msg1, st2, msg2)
	}

	// Path traversal ("..", "../secret.db", "sub/file.db") debe rechazarse con StatusBadRequest (P1-07).
	for _, badName := range []string{"..", ".", "../luna.db", `..\luna.db`, "sub/snap.db"} {
		_ = protocol.WriteRestoreCommand(conn, badName)
		if st, _, _ := readClientResponse(t, conn); st != protocol.StatusBadRequest {
			t.Fatalf("expected StatusBadRequest for unsafe restore filename %q, got %v", badName, st)
		}
	}
}

func TestPerIPUserRateLimiterIsolationBoundedMapAndDisableRemoteRoot(t *testing.T) {
	env := setupHandlerTestEnv(t)
	ResetAuthRateLimiter()
	defer func() {
		SetDisableRemoteRoot(false)
		ResetAuthRateLimiter()
	}()

	sharedNATIP := "203.0.113.88"
	now := time.Now()
	// Exhaust 10 failures for (sharedNATIP, "alice")
	for i := 0; i < authMaxFailuresPerPair; i++ {
		recordAuthFailure(sharedNATIP, "alice", now)
	}
	if !isAuthRateLimited(sharedNATIP, "alice", now) {
		t.Fatalf("expected (sharedNATIP, alice) to be rate-limited after %d failures", authMaxFailuresPerPair)
	}
	// Legitimate user "admin" behind the exact same NAT/proxy IP MUST NOT be rate-limited!
	if isAuthRateLimited(sharedNATIP, "admin", now) {
		t.Fatalf("expected (sharedNATIP, admin) NOT to be blocked by alice's failures")
	}
	if _, err := VerifyPasswordCredentials(env.cm, "admin", "adminpass", false, sharedNATIP); err != nil {
		t.Fatalf("expected admin login from sharedNATIP to succeed, got %v", err)
	}

	// Verify bounded 16,384 map deterministic eviction never grows past maxAuthRateMapEntries
	ResetAuthRateLimiter()
	for i := 0; i < maxAuthRateMapEntries+250; i++ {
		recordAuthFailure(fmt.Sprintf("10.0.%d.%d", (i>>8)&0xFF, i&0xFF), "probe", now)
	}
	authRateMu.Lock()
	pairLen := len(authPairFailuresMap)
	ipLen := len(authIPFailuresMap)
	authRateMu.Unlock()
	if pairLen > maxAuthRateMapEntries || ipLen > maxAuthRateMapEntries {
		t.Fatalf("rate-limiter maps exceeded bounded capacity %d: pair=%d ip=%d", maxAuthRateMapEntries, pairLen, ipLen)
	}
	ResetAuthRateLimiter()

	// Verify LUNADB_DISABLE_REMOTE_ROOT blocks root password AND root session token even when isLocal=true
	rootToken, _, err := IssueSessionToken("root", 300)
	if err != nil {
		t.Fatalf("IssueSessionToken root: %v", err)
	}
	if _, err := func(cm *store.CollectionManager, tok string, loc bool) (*UserInfo, error) { u, _, e := VerifySessionTokenWithExpiry(cm, tok, loc); return u, e }(env.cm, rootToken, true); err != nil {
		t.Fatalf("expected root token to succeed when disableRemoteRoot=false, got %v", err)
	}

	SetDisableRemoteRoot(true)
	if _, err := VerifyPasswordCredentials(env.cm, "root", "rootpass", true, "127.0.0.1"); err == nil {
		t.Fatalf("expected root password login over TCP to be rejected when LUNADB_DISABLE_REMOTE_ROOT=true")
	}
	if _, err := func(cm *store.CollectionManager, tok string, loc bool) (*UserInfo, error) { u, _, e := VerifySessionTokenWithExpiry(cm, tok, loc); return u, e }(env.cm, rootToken, true); err == nil {
		t.Fatalf("expected root token over TCP to be rejected when LUNADB_DISABLE_REMOTE_ROOT=true")
	}
	// Non-root admin login still succeeds cleanly!
	if _, err := VerifyPasswordCredentials(env.cm, "admin", "adminpass", true, "127.0.0.1"); err != nil {
		t.Fatalf("expected admin login to remain allowed when LUNADB_DISABLE_REMOTE_ROOT=true, got %v", err)
	}
}
