package main

import (
	"bytes"
	"encoding/base64"
	"lunadb/internal/globalconst"
	"lunadb/internal/handler"
	"lunadb/internal/store"
	"math"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
)

func TestSplitCLIArgs_InlineJSONAndQuotedPasswords(t *testing.T) {
	raw := `orders   {"filter": {"field": "status", "op": "=", "value": "Pending {Review}"}}   {"status": "Shipped [Fast]"}`
	tokens, err := splitCLIArgs(raw)
	if err != nil {
		t.Fatalf("unexpected error splitting inline JSON args: %v", err)
	}
	if len(tokens) != 3 {
		t.Fatalf("expected 3 tokens, got %d: %#v", len(tokens), tokens)
	}
	if tokens[0] != "orders" {
		t.Fatalf("unexpected collection token: %q", tokens[0])
	}
	if !strings.Contains(tokens[1], `"Pending {Review}"`) {
		t.Fatalf("expected full filter JSON preserved, got %q", tokens[1])
	}
	if !strings.Contains(tokens[2], `"Shipped [Fast]"`) {
		t.Fatalf("expected full patch JSON preserved, got %q", tokens[2])
	}

	// Quoted passwords with spaces and escaped characters
	userArgs := `alice "My Secret \"Pass\" 2026" {"orders": "write", "audit": "read"}`
	uTokens, err := splitCLIArgs(userArgs)
	if err != nil {
		t.Fatalf("unexpected error splitting user create args: %v", err)
	}
	if len(uTokens) != 3 || uTokens[0] != "alice" || uTokens[1] != `My Secret "Pass" 2026` {
		t.Fatalf("unexpected user tokens: %#v", uTokens)
	}

	// Malformed inputs must fail cleanly
	if _, err := splitCLIArgs(`alice "unterminated password`); err == nil {
		t.Fatalf("expected error on unterminated quote")
	}
	if _, err := splitCLIArgs(`orders {"filter": {"unclosed": true}`); err == nil {
		t.Fatalf("expected error on unterminated inline JSON")
	}
}

func TestJSONToBson_PreservesExactInt64AndFloats(t *testing.T) {
	// 9007199254740993 = 2^53 + 1 (cannot be represented accurately in IEEE-754 float64)
	input := []byte(`{
		"exact_high": 9007199254740993,
		"max_i64": 9223372036854775807,
		"min_i64": -9223372036854775808,
		"price": 19.99,
		"sci": 1e5,
		"nested": {"seq": 9007199254740995},
		"arr": [9007199254740997, 2.5]
	}`)

	bsonBytes, err := jsonToBson(input)
	if err != nil {
		t.Fatalf("jsonToBson failed: %v", err)
	}

	raw := bson.Raw(bsonBytes)
	valHigh, ok := raw.Lookup("exact_high").Int64OK()
	if !ok || valHigh != 9007199254740993 {
		t.Fatalf("expected exact int64 9007199254740993, got ok=%v val=%d (type=%s)", ok, valHigh, raw.Lookup("exact_high").Type)
	}

	valMax, ok := raw.Lookup("max_i64").Int64OK()
	if !ok || valMax != math.MaxInt64 {
		t.Fatalf("expected MaxInt64, got ok=%v val=%d", ok, valMax)
	}

	valMin, ok := raw.Lookup("min_i64").Int64OK()
	if !ok || valMin != math.MinInt64 {
		t.Fatalf("expected MinInt64, got ok=%v val=%d", ok, valMin)
	}

	if _, ok := raw.Lookup("price").DoubleOK(); !ok {
		t.Fatalf("expected price to remain float64/Double")
	}
	if _, ok := raw.Lookup("sci").DoubleOK(); !ok {
		t.Fatalf("expected scientific notation 1e5 to become float64/Double")
	}

	nestedSeq, ok := raw.Lookup("nested", "seq").Int64OK()
	if !ok || nestedSeq != 9007199254740995 {
		t.Fatalf("expected nested int64 9007199254740995, got ok=%v val=%d", ok, nestedSeq)
	}
}

func TestTryDecodeBase64_RejectsBinaryNoise(t *testing.T) {
	binaryGarbage := []byte{0x00, 0xff, 0xfe, 0x01, 0x07, 0x80}
	encodedGarbage := []byte(base64.StdEncoding.EncodeToString(binaryGarbage))
	if decoded, ok := tryDecodeBase64(encodedGarbage); ok {
		t.Fatalf("expected binary garbage base64 to be rejected, got %q", decoded)
	}

	validPayload := []byte(base64.StdEncoding.EncodeToString([]byte(`{"hello":"lunadb"}`)))
	decoded, ok := tryDecodeBase64(validPayload)
	if !ok || !strings.Contains(decoded, `"lunadb"`) {
		t.Fatalf("expected valid UTF-8 JSON base64 to decode, got ok=%v decoded=%q", ok, decoded)
	}
}

func TestRenderDynamicTableTo_CountAndLookups1ToN(t *testing.T) {
	// 1. Scalar COUNT response: {"results": {"count": 1245}}
	var countOut bytes.Buffer
	countJSON := []byte(`{"results": {"count": 1245}}`)
	if err := renderDynamicTableTo(&countOut, countJSON); err != nil {
		t.Fatalf("renderDynamicTableTo failed on COUNT response: %v", err)
	}
	renderedCount := countOut.String()
	if !strings.Contains(renderedCount, "1245") {
		t.Fatalf("expected COUNT table output to contain 1245, got:\n%s", renderedCount)
	}
	if strings.Contains(renderedCount, "not in array format") {
		t.Fatalf("COUNT output still showed legacy array error:\n%s", renderedCount)
	}

	// 2. 1-to-N LOOKUPS array field
	var lookupOut bytes.Buffer
	lookupJSON := []byte(`{"results": [{"_id": "order-1", "items": [{"sku": "SKU-A"}, {"sku": "SKU-B"}]}]}`)
	if err := renderDynamicTableTo(&lookupOut, lookupJSON); err != nil {
		t.Fatalf("renderDynamicTableTo failed on 1-to-N LOOKUPS response: %v", err)
	}
	renderedLookup := lookupOut.String()
	if !strings.Contains(renderedLookup, "SKU-A") || !strings.Contains(renderedLookup, "SKU-B") {
		t.Fatalf("expected 1-to-N lookup items in table output, got:\n%s", renderedLookup)
	}
}

func TestSensitiveCommandsAndColorErrFormatting(t *testing.T) {
	for _, cmd := range []string{"login", "user create", "update password"} {
		if !isSensitiveCommand(cmd) {
			t.Fatalf("expected %q to be marked sensitive", cmd)
		}
	}
	for _, cmd := range []string{"collection list", "collection query", "collection item set", "user update"} {
		if isSensitiveCommand(cmd) {
			t.Fatalf("did not expect %q to be marked sensitive", cmd)
		}
	}

	formatted := colorErr("Failed on %s with code %d", "[::1]:5876", 403)
	if strings.Contains(formatted, "%s") || strings.Contains(formatted, "%d") || !strings.Contains(formatted, "[::1]:5876") || !strings.Contains(formatted, "403") {
		t.Fatalf("colorErr failed to format verbs properly: %q", formatted)
	}

	host, port, err := net.SplitHostPort("[::1]:5876")
	if err != nil || host != "::1" || port != "5876" {
		t.Fatalf("expected net.SplitHostPort to parse IPv6 cleanly, got host=%q port=%q err=%v", host, port, err)
	}
}

func TestResolveCertPathAndJSONDirFromSubdirectory(t *testing.T) {
	origWD, err := os.Getwd()
	if err != nil {
		t.Fatalf("os.Getwd failed: %v", err)
	}
	defer func() {
		_ = os.Chdir(origWD)
	}()

	fakeRepo := t.TempDir()
	if err := os.WriteFile(filepath.Join(fakeRepo, "go.mod"), []byte("module lunadb\n"), 0600); err != nil {
		t.Fatalf("write go.mod failed: %v", err)
	}
	certDir := filepath.Join(fakeRepo, "certificates")
	jsonDir := filepath.Join(fakeRepo, "json")
	cmdClientDir := filepath.Join(fakeRepo, "cmd", "client")
	for _, d := range []string{certDir, jsonDir, cmdClientDir} {
		if err := os.MkdirAll(d, 0700); err != nil {
			t.Fatalf("MkdirAll(%s) failed: %v", d, err)
		}
	}
	expectedCert := filepath.Join(certDir, "server.crt")
	if err := os.WriteFile(expectedCert, []byte("FAKE-PEM"), 0600); err != nil {
		t.Fatalf("write server.crt failed: %v", err)
	}

	// Simulate running `go run .\client\` from `<repo>\cmd`
	if err := os.Chdir(filepath.Join(fakeRepo, "cmd")); err != nil {
		t.Fatalf("Chdir to cmd failed: %v", err)
	}
	t.Setenv("LUNADB_CERT", "")

	resolved := resolveCertPath(defaultCertRelPath, false)
	if resolved != expectedCert {
		t.Fatalf("expected cert resolved to %q from cmd/, got %q", expectedCert, resolved)
	}
	if gotJSON := resolveJSONDir(); gotJSON != jsonDir {
		t.Fatalf("expected json dir resolved to %q from cmd/, got %q", jsonDir, gotJSON)
	}

	// Explicit -cert flag must NOT fall back to parent directories (fail-closed)
	explicit := resolveCertPath("custom/missing.crt", true)
	if explicit != "custom/missing.crt" {
		t.Fatalf("expected explicit -cert path untouched, got %q", explicit)
	}

	// LUNADB_CERT env override when -cert is omitted
	t.Setenv("LUNADB_CERT", "/etc/lunadb/prod.crt")
	if envResolved := resolveCertPath(defaultCertRelPath, false); envResolved != "/etc/lunadb/prod.crt" {
		t.Fatalf("expected LUNADB_CERT override, got %q", envResolved)
	}
}

func TestCLISession_EndToEndCommandsCacheAndConcurrency(t *testing.T) {
	tmpDir := t.TempDir()
	opts := store.DefaultEngineOptions(tmpDir)
	opts.MinFreeDiskBytes = 0
	if err := store.InitEngine(opts); err != nil {
		t.Fatalf("InitEngine failed: %v", err)
	}
	defer store.CloseEngine()

	cm := store.NewCollectionManager()
	cm.InitializeFromDisk()
	tm := store.NewTransactionManager(cm)

	// Bootstrap root user on _system
	sysCol := cm.GetCollection(globalconst.SystemCollectionName)
	rootHash, err := handler.HashPassword("Root Pass With Spaces!")
	if err != nil {
		t.Fatalf("HashPassword failed: %v", err)
	}
	rootDoc, err := bson.Marshal(handler.UserInfo{
		PasswordHash: rootHash,
		IsRoot:       true,
		Permissions:  map[string]string{"*": globalconst.PermissionWrite},
	})
	if err != nil {
		t.Fatalf("bson.Marshal failed: %v", err)
	}
	if err := sysCol.Set(globalconst.UserPrefix+"root", rootDoc); err != nil {
		t.Fatalf("failed to seed root user: %v", err)
	}

	// Bind strictly to 127.0.0.1:0
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen failed: %v", err)
	}
	defer ln.Close()

	var serverWG sync.WaitGroup
	serverWG.Add(1)
	go func() {
		defer serverWG.Done()
		conn, acceptErr := ln.Accept()
		if acceptErr != nil {
			return
		}
		h := handler.GetConnectionHandlerFromPool(cm, tm, nil, conn)
		h.HandleConnection(conn)
		handler.PutConnectionHandlerToPool(h)
	}()

	clientConn, err := net.DialTimeout("tcp", ln.Addr().String(), 3*time.Second)
	if err != nil {
		t.Fatalf("net.DialTimeout failed: %v", err)
	}
	defer clientConn.Close()

	c := newCLI(clientConn)

	// 1. Login with password containing spaces via quoted CLI argument
	if err := c.handleLogin(`root "Root Pass With Spaces!"`); err != nil {
		t.Fatalf("handleLogin with spaces failed: %v", err)
	}
	if !c.isAuthenticated || c.currentUser != "root" {
		t.Fatalf("expected authenticated root session")
	}

	// 2. Create collection & verify autocomplete cache invalidation
	_ = c.fetchCollectionNames("")
	if err := c.handleCollectionCreate("orders"); err != nil {
		t.Fatalf("handleCollectionCreate failed: %v", err)
	}
	suggestions := c.fetchCollectionNames("collection query ord")
	foundOrders := false
	for _, s := range suggestions {
		if s == "orders" {
			foundOrders = true
		}
	}
	if !foundOrders {
		t.Fatalf("expected 'orders' in autocomplete suggestions after invalidation, got %#v", suggestions)
	}

	// 3. Insert document with exact int64 > 2^53 and inline JSON spaces, then update where with inline JSON spaces
	if err := c.handleItemSet(`orders ord-1 {"status": "Pending Review", "snowflake": 9007199254740993}`); err != nil {
		t.Fatalf("handleItemSet failed: %v", err)
	}
	if err := c.handleUpdateWhere(`orders {"filter": {"field": "status", "op": "=", "value": "Pending Review"}} {"status": "Approved Order"}`); err != nil {
		t.Fatalf("handleUpdateWhere with inline JSON spaces failed: %v", err)
	}

	// Verify directly in store that both update where and exact int64 succeeded
	ordersCol := cm.GetCollection("orders")
	storedRaw, exists := ordersCol.Get("ord-1")
	if !exists {
		t.Fatalf("expected ord-1 to exist")
	}
	var storedDoc bson.M
	if err := bson.Unmarshal(storedRaw, &storedDoc); err != nil {
		t.Fatalf("bson.Unmarshal failed: %v", err)
	}
	if storedDoc["status"] != "Approved Order" {
		t.Fatalf("expected status 'Approved Order', got %v", storedDoc["status"])
	}
	if storedDoc["snowflake"] != int64(9007199254740993) {
		t.Fatalf("expected exact int64 9007199254740993, got %T(%v)", storedDoc["snowflake"], storedDoc["snowflake"])
	}

	// 4. Verify concurrent fetchCollectionNames (Tab autocomplete) + CLI commands never race or deadlock on connMutex
	var concWG sync.WaitGroup
	for g := 0; g < 4; g++ {
		concWG.Add(1)
		go func() {
			defer concWG.Done()
			for i := 0; i < 5; i++ {
				c.invalidateCollectionCache()
				_ = c.fetchCollectionNames("collection item get ")
			}
		}()
	}
	concWG.Wait()

	// 5. Transaction begin + rollback under connMutex
	if err := c.handleBegin(""); err != nil {
		t.Fatalf("handleBegin failed: %v", err)
	}
	if !c.inTransaction {
		t.Fatalf("expected inTransaction=true")
	}
	if err := c.handleRollback(""); err != nil {
		t.Fatalf("handleRollback failed: %v", err)
	}
	if c.inTransaction {
		t.Fatalf("expected inTransaction=false")
	}

	_ = clientConn.Close()
	serverWG.Wait()
}

func TestParseCLIURIAndOptionalSystemRootCAFallback(t *testing.T) {
	// 1. Standard URI + IPv6 URI + Fast-Auth token + ServerName
	parsed, err := parseCLIURI("lunadb://alice:s3cr3t@ep-123.us-east-1.lunadb.cloud/default?token=tok_abc&servername=ep-123.lunadb.cloud")
	if err != nil {
		t.Fatalf("parseCLIURI failed: %v", err)
	}
	if parsed.Addr != "ep-123.us-east-1.lunadb.cloud:5876" || parsed.Username != "alice" || parsed.Password != "s3cr3t" || parsed.Token != "tok_abc" || parsed.Database != "default" || parsed.ServerName != "ep-123.lunadb.cloud" {
		t.Fatalf("unexpected parsed URI: %+v", parsed)
	}

	parsedV6, err := parseCLIURI("lunadbs://admin@[::1]:15876?insecureSkipVerify=true")
	if err != nil || parsedV6.Addr != "[::1]:15876" || !parsedV6.InsecureSkipVerify {
		t.Fatalf("IPv6 URI parse failed: %+v err=%v", parsedV6, err)
	}

	// 2. Credential redaction on invalid URI error
	if _, err := parseCLIURI("lunadb://root:TopSecretPass123@:badport"); err == nil || strings.Contains(err.Error(), "TopSecretPass123") {
		t.Fatalf("expected invalid URI error without leaking password, got %v", err)
	}

	// 3. Optional -cert behavior: when no local cert file exists and -cert was NOT explicit,
	//    loadOptionalRootCAs returns (nil, false, nil) so OS Root CAs are used; when -cert IS explicit, it fails closed!
	origWD, _ := os.Getwd()
	defer func() { _ = os.Chdir(origWD) }()
	emptyDir := t.TempDir()
	_ = os.Chdir(emptyDir)
	t.Setenv("LUNADB_CERT", "")

	pool, custom, err := loadOptionalRootCAs("/nonexistent/default/server.crt", false, "")
	if err != nil || pool != nil || custom {
		t.Fatalf("expected nil CertPool (OS Root CAs) when -cert not explicit and file absent, got pool=%v custom=%v err=%v", pool, custom, err)
	}
	if _, _, err := loadOptionalRootCAs("/nonexistent/explicit.crt", true, ""); err == nil {
		t.Fatalf("expected explicit -cert pointing to missing file to fail closed!")
	}
}

func TestWave1_P301_SensitiveCommandAndMultiSpaceParsing(t *testing.T) {
	c := newCLI(nil)

	sensitiveInputs := []string{
		"login alice secret",
		"login   alice   secret",
		"login   token   v2.abc.def",
		"user   create   bob   SuperSecret123   {\"*\":\"read\"}",
		"update   password   bob   NewSecret456",
		"  USER    CREATE   eve   pass  ",
	}
	for _, in := range sensitiveInputs {
		cmd, _ := c.getCommandAndRawArgs(in)
		if !isSensitiveCommand(cmd) && !isSensitiveCommand(in) {
			t.Fatalf("expected %q (parsed cmd=%q) to be detected as sensitive", in, cmd)
		}
	}

	cmd, args := c.getCommandAndRawArgs(`collection   update   where   orders {"filter":{"field":"x","op":"=","value":1}} {"x":2}`)
	if cmd != "collection update where" || !strings.HasPrefix(args, "orders ") {
		t.Fatalf("unexpected multi-space command parse: cmd=%q args=%q", cmd, args)
	}
}
