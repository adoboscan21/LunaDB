package httpapi_test

import (
	"bytes"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"testing"
	"time"

	"lunadb/internal/httpapi"
	"lunadb/internal/protocol"
)

func TestHTTP2EdgeAtomicMutateAndCommitLSNHeaders(t *testing.T) {
	upPort, certPath, keyPath, stopServer := startTempLunaServer(t, []string{
		"LUNADB_REPL_ENABLED=true",
	})
	defer stopServer()

	gwCert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		t.Fatalf("LoadX509KeyPair: %v", err)
	}

	gw, err := httpapi.StartGateway(httpapi.GatewayConfig{
		ListenAddr: "127.0.0.1:0",
		TLSConfig: &tls.Config{
			Certificates: []tls.Certificate{gwCert},
			MinVersion:   tls.VersionTLS12,
		},
		Upstream: httpapi.UpstreamConfig{
			Host:           "127.0.0.1",
			Port:           upPort,
			CACertPath:     certPath,
			PoolSize:       8,
			DialTimeout:    5 * time.Second,
			RequestTimeout: 10 * time.Second,
			AcquireTimeout: 5 * time.Second,
		},
	})
	if err != nil {
		t.Fatalf("StartGateway failed: %v", err)
	}
	defer func() { _ = gw.Close() }()

	hc := newHTTP2TestClient(certPath)
	baseURL := "https://" + gw.Addr()
	authHdr := "Basic " + base64.StdEncoding.EncodeToString([]byte("admin:httpadminpass"))

	doReq := func(method, path string, payload any) (*http.Response, map[string]any) {
		t.Helper()
		b, _ := json.Marshal(payload)
		req, err := http.NewRequest(method, baseURL+path, bytes.NewReader(b))
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		req.Header.Set("Authorization", authHdr)
		req.Header.Set("Content-Type", "application/json")
		resp, err := hc.Do(req)
		if err != nil {
			t.Fatalf("hc.Do %s %s: %v", method, path, err)
		}
		defer resp.Body.Close()
		var out map[string]any
		dec := json.NewDecoder(resp.Body)
		dec.UseNumber()
		_ = dec.Decode(&out)
		return resp, out
	}

	// 1. Upsert initial wallet via PATCH /v1/collections/wallets/documents/w1
	resp1, out1 := doReq(http.MethodPatch, "/v1/collections/wallets/documents/w1", map[string]any{
		"upsert": true,
		"update": map[string]any{
			"$set": map[string]any{"owner": "Luna", "tier": "pro"},
			"$inc": map[string]any{"balance": 100},
		},
	})
	if resp1.StatusCode != http.StatusOK || out1["upserted"] != true || out1["modified"] != true {
		t.Fatalf("PATCH upsert failed: status=%d body=%+v", resp1.StatusCode, out1)
	}
	lsnHdr1 := resp1.Header.Get("X-LunaDB-LSN")
	lsn1, _ := strconv.ParseUint(lsnHdr1, 10, 64)
	if lsn1 == 0 {
		t.Fatalf("expected positive X-LunaDB-LSN header on PATCH upsert, got %q (body=%+v)", lsnHdr1, out1)
	}

	// 2. Conditional atomic debit (balance >= 40 -> $inc -40) succeeds in 1 RTT and advances X-LunaDB-LSN
	resp2, out2 := doReq(http.MethodPatch, "/v1/collections/wallets/documents/w1", map[string]any{
		"condition": map[string]any{"balance": map[string]any{"$gte": 40}},
		"update":    map[string]any{"$inc": map[string]any{"balance": -40}, "$push": map[string]any{"ledger": -40}},
	})
	if resp2.StatusCode != http.StatusOK || out2["matched"] != true || out2["modified"] != true {
		t.Fatalf("PATCH conditional debit failed: status=%d body=%+v", resp2.StatusCode, out2)
	}
	lsn2, _ := strconv.ParseUint(resp2.Header.Get("X-LunaDB-LSN"), 10, 64)
	if lsn2 <= lsn1 {
		t.Fatalf("expected monotonic X-LunaDB-LSN (%d > %d)", lsn2, lsn1)
	}
	valMap := out2["value"].(map[string]any)
	if fmt.Sprintf("%v", valMap["balance"]) != "60" {
		t.Fatalf("expected balance 60, got %v", valMap["balance"])
	}

	// 3. Conditional debit exceeding remaining balance (balance >= 100) returns matched=false without modifying
	resp3, out3 := doReq(http.MethodPatch, "/v1/collections/wallets/documents/w1", map[string]any{
		"condition": map[string]any{"balance": map[string]any{"$gte": 100}},
		"update":    map[string]any{"$inc": map[string]any{"balance": -100}},
	})
	if resp3.StatusCode != http.StatusOK || out3["matched"] != false || out3["modified"] != false {
		t.Fatalf("expected matched=false on insufficient balance, got status=%d body=%+v", resp3.StatusCode, out3)
	}

	// 4. Type mismatch ($inc on string 'owner') returns HTTP 400 + ERR_TYPE_MISMATCH
	resp4, out4 := doReq(http.MethodPatch, "/v1/collections/wallets/documents/w1", map[string]any{
		"update": map[string]any{"$inc": map[string]any{"owner": 1}},
	})
	if resp4.StatusCode != http.StatusBadRequest || out4["code"] != protocol.ErrCodeTypeMismatch {
		t.Fatalf("expected HTTP 400 + %s, got status=%d body=%+v", protocol.ErrCodeTypeMismatch, resp4.StatusCode, out4)
	}
}
