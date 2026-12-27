package httpapi_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/httpapi"
	"lunadb/internal/protocol"
)

func TestHTTP2EdgeWatchSSEResumeLiveRBACRevocationAndSlowConsumer(t *testing.T) {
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
			ServerName:   "127.0.0.1",
		},
		WriteTimeout: 2 * time.Second, // Deliberately short global WriteTimeout to prove ResponseController bypasses it!
		Upstream: httpapi.UpstreamConfig{
			Host:           "127.0.0.1",
			Port:           upPort,
			CACertPath:     certPath,
			PoolSize:       4,
			DialTimeout:    5 * time.Second,
			RequestTimeout: 10 * time.Second,
			AcquireTimeout: 5 * time.Second,
		},
	})
	if err != nil {
		t.Fatalf("StartGateway: %v", err)
	}
	defer func() { _ = gw.Close() }()

	// Create a restricted DB user ('reader_posts') with read-only access ONLY to 'posts' (NOT 'secrets') via L4 root
	dialRootL4 := func() *tls.Conn {
		t.Helper()
		rootCertPool := newHTTP2TestClient(certPath).Transport.(*http.Transport).TLSClientConfig.RootCAs
		c, dErr := tls.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", upPort), &tls.Config{
			RootCAs:    rootCertPool,
			ServerName: "127.0.0.1",
			MinVersion: tls.VersionTLS12,
		})
		if dErr != nil {
			t.Fatalf("tls.Dial root: %v", dErr)
		}
		helloRaw, _ := bson.Marshal(protocol.ClientHello{ProtocolVersion: 3, Capabilities: protocol.ServerCapabilitiesV3})
		_ = protocol.WriteHelloCommand(c, helloRaw)
		_, _, _, _ = protocol.ReadResponse(c)
		_ = protocol.WriteAuthenticateCommand(c, "root", "httprootpass")
		st, msg, _, rErr := protocol.ReadResponse(c)
		if rErr != nil || st != protocol.StatusOk {
			t.Fatalf("root auth failed: st=%v msg=%s err=%v", st, msg, rErr)
		}
		return c
	}

	rootConn := dialRootL4()
	permBSON, _ := bson.Marshal(map[string]string{"posts": "read"})
	_ = protocol.WriteUserCreateCommand(rootConn, "reader_posts", "StrongPass#12345", permBSON)
	stCreate, msgCreate, _, _ := protocol.ReadResponse(rootConn)
	if stCreate != protocol.StatusOk {
		t.Fatalf("UserCreate reader_posts failed: %v %s", stCreate, msgCreate)
	}
	_ = rootConn.Close()

	baseURL := "https://" + gw.Addr()
	streamTransport := newHTTP2TestClient(certPath).Transport
	streamCli := &http.Client{Transport: streamTransport} // No global client timeout for streaming
	shortCli := newHTTP2TestClient(certPath)

	adminAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("admin:httpadminpass"))
	readerAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("reader_posts:StrongPass#12345"))

	writeDoc := func(col, key string, doc map[string]any) {
		t.Helper()
		b, _ := json.Marshal(map[string]any{
			"op":         "set",
			"collection": col,
			"key":        key,
			"doc":        doc,
		})
		req, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/rpc", bytes.NewReader(b))
		req.Header.Set("Authorization", adminAuth)
		req.Header.Set("Content-Type", "application/json")
		resp, err := shortCli.Do(req)
		if err != nil {
			t.Fatalf("writeDoc %s/%s: %v", col, key, err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("writeDoc %s/%s status=%d", col, key, resp.StatusCode)
		}
	}

	// 1. Open SSE stream as restricted user 'reader_posts' across all collections (collections omitted) with 400ms heartbeat.
	// Gateway WriteTimeout is 2s, so keeping it alive > 2.6s proves ResponseController per-chunk deadline refresh works!
	watchCtx, watchCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer watchCancel()

	sseReq, _ := http.NewRequestWithContext(watchCtx, http.MethodGet, baseURL+"/v1/watch?heartbeat_ms=400&full_document=always", nil)
	sseReq.Header.Set("Authorization", readerAuth)
	sseReq.Header.Set("Accept", "text/event-stream")
	sseResp, err := streamCli.Do(sseReq)
	if err != nil {
		t.Fatalf("GET /v1/watch SSE failed: %v", err)
	}
	defer sseResp.Body.Close()
	if sseResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK on SSE /v1/watch, got %d", sseResp.StatusCode)
	}

	type sseFrame struct {
		id    string
		event string
		data  string
	}
	framesCh := make(chan sseFrame, 32)
	sseDone := make(chan error, 1)
	go func() {
		sc := bufio.NewScanner(sseResp.Body)
		var cur sseFrame
		for sc.Scan() {
			line := sc.Text()
			if line == "" {
				if cur.event != "" || cur.data != "" {
					framesCh <- cur
				}
				cur = sseFrame{}
				continue
			}
			switch {
			case strings.HasPrefix(line, "id:"):
				cur.id = strings.TrimSpace(strings.TrimPrefix(line, "id:"))
			case strings.HasPrefix(line, "event:"):
				cur.event = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
			case strings.HasPrefix(line, "data:"):
				cur.data = strings.TrimSpace(strings.TrimPrefix(line, "data:"))
			}
		}
		sseDone <- sc.Err()
	}()

	// Wait for initial 'ready' SSE frame + survive past the 2s global WriteTimeout via heartbeats!
	firstFrame := <-framesCh
	if firstFrame.event != "ready" || firstFrame.id == "" {
		t.Fatalf("expected initial SSE 'ready' frame with resume token, got %+v", firstFrame)
	}
	time.Sleep(2400 * time.Millisecond)

	// Write to 'secrets' (unauthorized for reader_posts) AND 'posts' (authorized for reader_posts)
	writeDoc("secrets", "sec-1", map[string]any{"top": "classified"})
	writeDoc("posts", "post-1", map[string]any{"title": "Public Post 1", "likes": 1})
	writeDoc("posts", "post-2", map[string]any{"title": "Public Post 2", "likes": 2})

	var receivedChanges []map[string]any
	var firstPostToken string
	deadline := time.After(5 * time.Second)
	for len(receivedChanges) < 2 {
		select {
		case fr := <-framesCh:
			if fr.event == "change" {
				var ev map[string]any
				_ = json.Unmarshal([]byte(fr.data), &ev)
				if ev["collection"] == "secrets" {
					t.Fatalf("SECURITY FAILURE: restricted watcher received event from unauthorized 'secrets' collection: %+v", ev)
				}
				receivedChanges = append(receivedChanges, ev)
				if firstPostToken == "" {
					firstPostToken = fr.id
				}
			}
		case <-deadline:
			t.Fatalf("timed out waiting for 2 authorized SSE change events (got %d)", len(receivedChanges))
		}
	}

	// 2. Reconnect a second SSE watcher using standard Last-Event-ID header set to firstPostToken -> must receive ONLY post-2!
	resCtx, resCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer resCancel()
	resReq, _ := http.NewRequestWithContext(resCtx, http.MethodGet, baseURL+"/v1/watch", nil)
	resReq.Header.Set("Authorization", adminAuth)
	resReq.Header.Set("Last-Event-ID", firstPostToken)
	resResp, err := streamCli.Do(resReq)
	if err != nil {
		t.Fatalf("SSE Last-Event-ID resume failed: %v", err)
	}
	resScanner := bufio.NewScanner(resResp.Body)
	var resumedDocKey string
	var curEv string
	for resScanner.Scan() {
		line := resScanner.Text()
		if strings.HasPrefix(line, "event:") {
			curEv = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		} else if strings.HasPrefix(line, "data:") && curEv == "change" {
			var ev map[string]any
			_ = json.Unmarshal([]byte(strings.TrimSpace(strings.TrimPrefix(line, "data:"))), &ev)
			resumedDocKey, _ = ev["document_key"].(string)
			break
		}
	}
	scanErr := resScanner.Err()
	_ = resResp.Body.Close()
	if scanErr != nil {
		t.Fatalf("SSE Last-Event-ID scanner failed: %v", scanErr)
	}
	if resumedDocKey != "post-2" {
		t.Fatalf("expected Last-Event-ID resume after post-1 to deliver 'post-2', got %q", resumedDocKey)
	}

	// 3. Delete user 'reader_posts' while the first SSE stream is still open -> must emit event: end with ERR_AUTH_INVALID!
	rootConn2 := dialRootL4()
	_ = protocol.WriteUserDeleteCommand(rootConn2, "reader_posts")
	_, _, _, _ = protocol.ReadResponse(rootConn2)
	_ = rootConn2.Close()

	revoked := false
	revokeTimer := time.After(3 * time.Second)
	for !revoked {
		select {
		case fr := <-framesCh:
			if fr.event == "end" && strings.Contains(fr.data, protocol.ErrCodeAuthInvalid) {
				revoked = true
			}
		case <-revokeTimer:
			t.Fatalf("expected active SSE stream to terminate with %s upon live user deletion", protocol.ErrCodeAuthInvalid)
		}
	}
}
