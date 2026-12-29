package httpapi_test

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/httpapi"
	"lunadb/internal/protocol"
)

func TestEdgeMGet_CausalMinLSNAndCorruptDecode502(t *testing.T) {
	// 1. Real server causal MGET with X-LunaDB-Min-LSN (static single-upstream mode).
	srvPort, certPath, keyPath, stopSrv := startTempLunaServer(t, []string{"LUNADB_REPL_ENABLED=true"})
	defer stopSrv()
	gwCert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		t.Fatalf("LoadX509KeyPair: %v", err)
	}
	gw, err := httpapi.StartGateway(httpapi.GatewayConfig{
		ListenAddr: "127.0.0.1:0",
		TLSConfig:  &tls.Config{Certificates: []tls.Certificate{gwCert}, MinVersion: tls.VersionTLS12},
		Upstream: httpapi.UpstreamConfig{
			Host:           "127.0.0.1",
			Port:           srvPort,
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

	hc := newHTTP2TestClient(certPath)
	baseURL := "https://" + gw.Addr()
	tokReq, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/auth/token", bytes.NewReader([]byte(`{"username":"admin","password":"httpadminpass"}`)))
	tokReq.Header.Set("Content-Type", "application/json")
	tokResp, err := hc.Do(tokReq)
	if err != nil || tokResp.StatusCode != 200 {
		t.Fatalf("auth token failed: %v %v", tokResp, err)
	}
	var tokBody struct {
		Token string `json:"token"`
	}
	_ = json.NewDecoder(tokResp.Body).Decode(&tokBody)
	_ = tokResp.Body.Close()
	authHdr := "Bearer " + tokBody.Token

	seedReq, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/rpc", bytes.NewReader([]byte(`{"op":"set_many","collection":"causal_mget","docs":[{"_id":"k2","n":2},{"_id":"k1","n":1}]}`)))
	seedReq.Header.Set("Authorization", authHdr)
	seedReq.Header.Set("Content-Type", "application/json")
	seedResp, _ := hc.Do(seedReq)
	_ = seedResp.Body.Close()

	// Causal MGET with min_lsn=1 preserves requested key order and missing slice.
	mgReq, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/collections/causal_mget/mget", bytes.NewReader([]byte(`{"keys":["k2","missing","k1"],"min_lsn":1}`)))
	mgReq.Header.Set("Authorization", authHdr)
	mgReq.Header.Set("Content-Type", "application/json")
	mgResp, err := hc.Do(mgReq)
	if err != nil || mgResp.StatusCode != 200 {
		t.Fatalf("causal mget failed: resp=%v err=%v", mgResp, err)
	}
	var mgOut struct {
		OK      bool             `json:"ok"`
		Results []map[string]any `json:"results"`
		Missing []string         `json:"missing"`
	}
	_ = json.NewDecoder(mgResp.Body).Decode(&mgOut)
	_ = mgResp.Body.Close()
	if !mgOut.OK || len(mgOut.Results) != 2 || mgOut.Results[0]["_id"] != "k2" || mgOut.Results[1]["_id"] != "k1" || len(mgOut.Missing) != 1 || mgOut.Missing[0] != "missing" {
		t.Fatalf("unexpected causal mget payload: %+v", mgOut)
	}

	// 2. Corrupt upstream BSON on MGET returns HTTP 502 ERR_UPSTREAM_DECODE (never silent 200 empty).
	var sawMGet atomic.Bool
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{gwCert}, MinVersion: tls.VersionTLS12})
	if err != nil {
		t.Fatalf("mock tls listen: %v", err)
	}
	defer ln.Close()
	go func() {
		for {
			conn, aErr := ln.Accept()
			if aErr != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				for {
					cmd, rErr := protocol.ReadCommandType(c)
					if rErr != nil {
						return
					}
					switch cmd {
					case protocol.CmdHello:
						_, _ = protocol.ReadHelloCommand(c)
						raw, _ := bson.Marshal(protocol.ServerHello{ProtocolVersion: 3, ServerVersion: "3.3.0", Role: "primary", Capabilities: []string{"mget"}})
						_ = protocol.WriteResponse(c, protocol.StatusOk, "OK", raw)
					case protocol.CmdAuthToken, protocol.CmdAuthenticate:
						_ = protocol.DiscardCommandPayload(c, cmd)
						_ = protocol.WriteResponse(c, protocol.StatusOk, "OK", nil)
					case protocol.CmdCollectionItemGetMany:
						_, _, _ = protocol.ReadCollectionItemGetManyCommand(c)
						sawMGet.Store(true)
						_ = protocol.WriteResponse(c, protocol.StatusOk, "OK", []byte{0xFF, 0x01, 0x02})
					default:
						_ = protocol.DiscardCommandPayload(c, cmd)
						_ = protocol.WriteResponse(c, protocol.StatusOk, "OK", nil)
					}
				}
			}(conn)
		}
	}()
	_, mockPortStr, _ := net.SplitHostPort(ln.Addr().String())
	var mockPort int
	for i := 0; i < len(mockPortStr); i++ {
		mockPort = mockPort*10 + int(mockPortStr[i]-'0')
	}
	gwBad, err := httpapi.StartGateway(httpapi.GatewayConfig{
		ListenAddr: "127.0.0.1:0",
		TLSConfig:  &tls.Config{Certificates: []tls.Certificate{gwCert}, MinVersion: tls.VersionTLS12},
		Upstream: httpapi.UpstreamConfig{
			Host:           "127.0.0.1",
			Port:           mockPort,
			CACertPath:     certPath,
			PoolSize:       2,
			DialTimeout:    3 * time.Second,
			RequestTimeout: 3 * time.Second,
			AcquireTimeout: 3 * time.Second,
		},
	})
	if err != nil {
		t.Fatalf("StartGateway bad mock: %v", err)
	}
	defer func() { _ = gwBad.Close() }()

	badReq, _ := http.NewRequest(http.MethodPost, "https://"+gwBad.Addr()+"/v1/collections/c/mget", bytes.NewReader([]byte(`{"keys":["k1"]}`)))
	badReq.Header.Set("Authorization", "Bearer tok")
	badReq.Header.Set("Content-Type", "application/json")
	badResp, err := hc.Do(badReq)
	if err != nil {
		t.Fatalf("bad mget request error: %v", err)
	}
	body, _ := io.ReadAll(badResp.Body)
	_ = badResp.Body.Close()
	if !sawMGet.Load() || badResp.StatusCode != http.StatusBadGateway || !bytes.Contains(body, []byte("ERR_UPSTREAM_DECODE")) {
		t.Fatalf("expected 502 ERR_UPSTREAM_DECODE, got status=%d saw=%v body=%s", badResp.StatusCode, sawMGet.Load(), string(body))
	}
}
