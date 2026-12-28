package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/objstore"
	"lunadb/internal/protocol"
	"lunadb/internal/proxyproto"
	"lunadb/internal/store"
)

func resolveAdminSocketFromEnv() string {
	sock := strings.TrimSpace(os.Getenv("LUNADB_ADMIN_SOCKET"))
	if sock == "" {
		sock = "/run/lunadb/admin.sock"
	}
	return sock
}

func callLocalAdminSocket(method, path string, body []byte) (int, []byte, error) {
	sock := resolveAdminSocketFromEnv()
	tr := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", sock)
		},
	}
	cli := &http.Client{
		Transport: tr,
		Timeout:   60 * time.Second,
	}
	var reader io.Reader
	if len(body) > 0 {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, "http://unix"+path, reader)
	if err != nil {
		return 0, nil, err
	}
	if len(body) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := cli.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	raw, rErr := io.ReadAll(resp.Body)
	return resp.StatusCode, raw, rErr
}

// runServerAdminScrub queries GET /admin/scrub over the local Unix Domain Socket,
// prints the JSON ScrubReport to stdout, and exits 0 iff rep.OK == true.
func runServerAdminScrub() int {
	code, raw, err := callLocalAdminSocket(http.MethodGet, "/admin/scrub", nil)
	if err != nil {
		fmt.Fprintf(os.Stderr, "admin-scrub failed: %v\n", err)
		return 1
	}
	_, _ = os.Stdout.Write(raw)
	if len(raw) == 0 || raw[len(raw)-1] != '\n' {
		_, _ = os.Stdout.Write([]byte("\n"))
	}
	var parsed struct {
		OK bool `json:"ok"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil || !parsed.OK || code != http.StatusOK {
		return 2
	}
	return 0
}

// runServerAdminUsage queries GET /admin/usage over the local Unix Domain Socket and prints JSON to stdout.
func runServerAdminUsage() int {
	code, raw, err := callLocalAdminSocket(http.MethodGet, "/admin/usage", nil)
	if err != nil {
		fmt.Fprintf(os.Stderr, "admin-usage failed: %v\n", err)
		return 1
	}
	_, _ = os.Stdout.Write(raw)
	if len(raw) == 0 || raw[len(raw)-1] != '\n' {
		_, _ = os.Stdout.Write([]byte("\n"))
	}
	if code != http.StatusOK {
		return 2
	}
	return 0
}

// runServerAdminGet sends a local UDS GET to /admin/* (e.g. /admin/repl, /admin/health).
// Usage: lunadb-server admin-get </admin/path>
func runServerAdminGet(args []string) int {
	if len(args) < 1 || !strings.HasPrefix(args[0], "/admin/") {
		fmt.Fprintln(os.Stderr, "usage: lunadb-server admin-get </admin/path>")
		return 2
	}
	code, raw, err := callLocalAdminSocket(http.MethodGet, args[0], nil)
	if err != nil {
		fmt.Fprintf(os.Stderr, "admin-get %s failed: %v\n", args[0], err)
		return 1
	}
	_, _ = os.Stdout.Write(raw)
	if len(raw) == 0 || raw[len(raw)-1] != '\n' {
		_, _ = os.Stdout.Write([]byte("\n"))
	}
	if code < 200 || code >= 300 {
		return 2
	}
	return 0
}

// runServerAdminPost sends an authenticated local UDS POST to /admin/* (e.g. /admin/lease, /admin/promote, /admin/repoint).
// Usage: lunadb-server admin-post </admin/path> [jsonBody]
func runServerAdminPost(args []string) int {
	if len(args) < 1 || !strings.HasPrefix(args[0], "/admin/") {
		fmt.Fprintln(os.Stderr, "usage: lunadb-server admin-post </admin/path> [jsonBody]")
		return 2
	}
	var payload []byte
	if len(args) >= 2 {
		payload = []byte(args[1])
	}
	code, raw, err := callLocalAdminSocket(http.MethodPost, args[0], payload)
	if err != nil {
		fmt.Fprintf(os.Stderr, "admin-post %s failed: %v\n", args[0], err)
		return 1
	}
	_, _ = os.Stdout.Write(raw)
	if len(raw) == 0 || raw[len(raw)-1] != '\n' {
		_, _ = os.Stdout.Write([]byte("\n"))
	}
	if code < 200 || code >= 300 {
		return 2
	}
	return 0
}

// runVerifyLocalPITR tests fail-closed encrypted backup + .lwal.zst.enc PITR restoration in an isolated directory.
// Usage: lunadb-server verify-pitr <backupFile> <walArchiveDir> <targetDataDir> <hexEncryptionKey>
func runVerifyLocalPITR(args []string) int {
	if len(args) < 4 {
		fmt.Fprintln(os.Stderr, "usage: lunadb-server verify-pitr <backupFile> <walArchiveDir> <targetDataDir> <hexEncryptionKey>")
		return 2
	}
	backupPath := args[0]
	walDir := args[1]
	targetDir := args[2]
	hexKey := strings.TrimSpace(args[3])

	encKey, err := objstore.ParseEncryptionKey(hexKey)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid encryption key: %v\n", err)
		return 2
	}
	if err := os.MkdirAll(targetDir, 0750); err != nil {
		fmt.Fprintf(os.Stderr, "mkdir targetDir: %v\n", err)
		return 1
	}
	if err := store.InitEngine(store.EngineOptions{
		DataDir:             targetDir,
		CacheSizeBytes:      16 << 20,
		MemTableSizeBytes:   8 << 20,
		MinFreeDiskBytes:    0,
		BackupEncryptionKey: encKey,
	}); err != nil {
		fmt.Fprintf(os.Stderr, "InitEngine: %v\n", err)
		return 1
	}
	defer func() { _ = store.CloseEngine() }()

	f, err := os.Open(backupPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open backup %s: %v\n", backupPath, err)
		return 1
	}
	defer f.Close()

	if err := store.RestoreBackupFromReader(context.Background(), f, store.RestoreOptions{
		EncryptionKey:    encKey,
		RequireEncrypted: len(encKey) > 0,
		WALArchiveDir:    walDir,
	}); err != nil {
		fmt.Fprintf(os.Stderr, "PITR restore rejected (fail-closed): %v\n", err)
		return 3
	}
	rep, err := store.ScrubEngineBijectiveIntegrity(context.Background(), store.GetEngine())
	if err != nil || !rep.OK {
		fmt.Fprintf(os.Stderr, "post-PITR scrub failed: err=%v violations=%v\n", err, rep)
		return 4
	}
	out, _ := json.Marshal(rep)
	fmt.Println(string(out))
	return 0
}

func dialLocalLoopbackRoot() (*tls.Conn, error) {
	target := rewriteServerLoopback(os.Getenv("LUNADB_PORT"), "5876")
	rootPass := os.Getenv("LUNADB_ROOT_PASSWORD")
	if rootPass == "" {
		rootPass = "rootpass"
	}
	rawConn, err := (&net.Dialer{Timeout: 5 * time.Second}).Dial("tcp", target)
	if err != nil {
		return nil, err
	}
	_ = rawConn.SetDeadline(time.Now().Add(10 * time.Second))

	if trustedCIDRs, cErr := proxyproto.ParseTrustedCIDRs(os.Getenv("LUNADB_TRUSTED_PROXY_CIDRS")); cErr == nil && len(trustedCIDRs) > 0 {
		if proxyproto.IsTrustedAddr(rawConn.LocalAddr(), trustedCIDRs) {
			hdr, hErr := proxyproto.BuildV2Header(true, nil, nil)
			if hErr != nil {
				_ = rawConn.Close()
				return nil, fmt.Errorf("failed to build PROXY v2 LOCAL header: %w", hErr)
			}
			if _, wErr := rawConn.Write(hdr); wErr != nil {
				_ = rawConn.Close()
				return nil, fmt.Errorf("failed to write PROXY v2 LOCAL header: %w", wErr)
			}
		}
	}

	conn := tls.Client(rawConn, &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: true,
	})
	if err := conn.Handshake(); err != nil {
		_ = rawConn.Close()
		return nil, err
	}
	hb, _ := bson.Marshal(protocol.ClientHello{
		ProtocolVersion: 3,
		ClientName:      "lunadb-local-admin",
		Capabilities:    protocol.ServerCapabilitiesV3,
	})
	if err := protocol.WriteHelloCommand(conn, hb); err != nil {
		_ = conn.Close()
		return nil, err
	}
	if st, msg, _, err := protocol.ReadResponse(conn); err != nil || st != protocol.StatusOk {
		_ = conn.Close()
		return nil, fmt.Errorf("hello failed: %v %s %v", st, msg, err)
	}
	if err := protocol.WriteAuthenticateCommand(conn, "root", rootPass); err != nil {
		_ = conn.Close()
		return nil, err
	}
	if st, msg, _, err := protocol.ReadResponse(conn); err != nil || st != protocol.StatusOk {
		_ = conn.Close()
		return nil, fmt.Errorf("local root auth failed: %v %s %v", st, msg, err)
	}
	_ = conn.SetDeadline(time.Time{})
	return conn, nil
}

// runLocalCreateReplUser creates a replication operator user over 127.0.0.1 loopback root auth.
func runLocalCreateReplUser(args []string) int {
	if len(args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: lunadb-server local-create-repl-user <username> <password>")
		return 2
	}
	conn, err := dialLocalLoopbackRoot()
	if err != nil {
		fmt.Fprintf(os.Stderr, "local-create-repl-user dial failed: %v\n", err)
		return 1
	}
	defer conn.Close()

	permsRaw, _ := bson.Marshal(map[string]string{"*": "write", "_system": "write"})
	if err := protocol.WriteUserCreateCommand(conn, args[0], args[1], permsRaw); err != nil {
		fmt.Fprintf(os.Stderr, "WriteUserCreateCommand: %v\n", err)
		return 1
	}
	st, msg, _, err := protocol.ReadResponse(conn)
	if err != nil {
		fmt.Fprintf(os.Stderr, "ReadResponse: %v\n", err)
		return 1
	}
	if st != protocol.StatusOk && !strings.Contains(strings.ToLower(msg), "already exists") {
		fmt.Fprintf(os.Stderr, "user create rejected: %v %s\n", st, msg)
		return 1
	}
	fmt.Println(msg)
	return 0
}

// runLocalRootBackup triggers CmdBackup over 127.0.0.1 loopback root auth.
func runLocalRootBackup() int {
	conn, err := dialLocalLoopbackRoot()
	if err != nil {
		fmt.Fprintf(os.Stderr, "local-root-backup dial failed: %v\n", err)
		return 1
	}
	defer conn.Close()
	if err := protocol.WriteBackupCommand(conn); err != nil {
		fmt.Fprintf(os.Stderr, "WriteBackupCommand: %v\n", err)
		return 1
	}
	st, msg, _, err := protocol.ReadResponse(conn)
	if err != nil || st != protocol.StatusOk {
		fmt.Fprintf(os.Stderr, "backup failed: %v %s %v\n", st, msg, err)
		return 1
	}
	fmt.Println(msg)
	return 0
}

// runLocalRootCompact triggers full-database CmdCompact("") over 127.0.0.1 loopback root auth.
func runLocalRootCompact() int {
	conn, err := dialLocalLoopbackRoot()
	if err != nil {
		fmt.Fprintf(os.Stderr, "local-root-compact dial failed: %v\n", err)
		return 1
	}
	defer conn.Close()
	if err := protocol.WriteCompactCommand(conn, ""); err != nil {
		fmt.Fprintf(os.Stderr, "WriteCompactCommand: %v\n", err)
		return 1
	}
	st, msg, _, err := protocol.ReadResponse(conn)
	if err != nil || st != protocol.StatusOk {
		fmt.Fprintf(os.Stderr, "compact failed: %v %s %v\n", st, msg, err)
		return 1
	}
	fmt.Println(msg)
	return 0
}
