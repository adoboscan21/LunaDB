package handler

import (
	"bytes"
	"net"
	"testing"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/globalconst"
	"lunadb/internal/protocol"
)

func TestHandleChangeUserPasswordSystemWritePermissions(t *testing.T) {
	env := setupHandlerTestEnv(t)
	sysCol := env.cm.GetCollection(globalconst.SystemCollectionName)

	// Create _console_sys (explicit _system:write, non-root) and app user.
	consoleHash, _ := HashPassword("consolepass")
	consoleBytes, _ := bson.Marshal(UserInfo{
		Username:     "_console_sys",
		PasswordHash: consoleHash,
		IsRoot:       false,
		Permissions:  map[string]string{"*": globalconst.PermissionWrite, globalconst.SystemCollectionName: globalconst.PermissionWrite},
	})
	_ = sysCol.Set(globalconst.UserPrefix+"_console_sys", consoleBytes)

	appHash, _ := HashPassword("oldapppass")
	appBytes, _ := bson.Marshal(UserInfo{
		Username:     "app",
		PasswordHash: appHash,
		IsRoot:       false,
		Permissions:  map[string]string{"*": globalconst.PermissionWrite},
	})
	_ = sysCol.Set(globalconst.UserPrefix+"app", appBytes)

	callChange := func(caller string, isRoot bool, perms map[string]string, target, newPass string) protocol.ResponseStatus {
		t.Helper()
		var reqBuf bytes.Buffer
		if err := protocol.WriteChangeUserPasswordCommand(&reqBuf, target, newPass); err != nil {
			t.Fatalf("write cmd: %v", err)
		}
		// Skip leading command byte because HandleChangeUserPassword reads payload only.
		payload := reqBuf.Bytes()[1:]
		clientConn, serverConn := net.Pipe()
		defer clientConn.Close()
		defer serverConn.Close()

		h := &ConnectionHandler{
			CollectionManager:     env.cm,
			TransactionManager:    env.tm,
			AuthenticatedUser:     caller,
			IsRoot:                isRoot,
			Permissions:           perms,
			sessionCheckedThisCmd: true,
			AuthGeneration:        currentAuthGeneration(),
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			h.HandleChangeUserPassword(bytes.NewReader(payload), serverConn)
		}()
		st, _, _, err := protocol.ReadResponse(clientConn)
		if err != nil {
			t.Fatalf("ReadResponse: %v", err)
		}
		<-done
		return st
	}

	// 1. Regular admin ("*": write, NO "_system": write) must be denied.
	if st := callChange("admin", false, map[string]string{"*": "write"}, "app", "newpass1"); st != protocol.StatusUnauthorized {
		t.Fatalf("expected admin without _system:write to be rejected, got %v", st)
	}
	// 2. _console_sys ("_system": write) succeeds on non-root user "app".
	if st := callChange("_console_sys", false, map[string]string{"*": "write", "_system": "write"}, "app", "rotatedpass2"); st != protocol.StatusOk {
		t.Fatalf("expected _console_sys to rotate app password, got %v", st)
	}
	// 3. _console_sys ("_system": write) is STRICTLY blocked from modifying "root".
	if st := callChange("_console_sys", false, map[string]string{"*": "write", "_system": "write"}, "root", "hijacked"); st != protocol.StatusUnauthorized {
		t.Fatalf("expected _console_sys to be blocked from modifying root, got %v", st)
	}
	// 4. root can still change root password.
	if st := callChange("root", true, map[string]string{"*": "write"}, "root", "newrootpass"); st != protocol.StatusOk {
		t.Fatalf("expected root to change root password, got %v", st)
	}
}
