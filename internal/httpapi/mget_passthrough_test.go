package httpapi_test

import (
	"bytes"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/httpapi"
)

func TestPhase1_EdgeMGetBSONPassthroughAndRootTokenCache(t *testing.T) {
	srvPort, certPath, keyPath, stopSrv := startTempLunaServer(t, nil)
	defer stopSrv()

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

	// Auth bearer for admin
	tokReq, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/auth/token", bytes.NewReader([]byte(`{"username":"admin","password":"httpadminpass"}`)))
	tokReq.Header.Set("Content-Type", "application/json")
	tokResp, err := hc.Do(tokReq)
	if err != nil || tokResp.StatusCode != 200 {
		t.Fatalf("auth token failed: resp=%v err=%v", tokResp, err)
	}
	var tokBody struct {
		Token string `json:"token"`
	}
	_ = json.NewDecoder(tokResp.Body).Decode(&tokBody)
	_ = tokResp.Body.Close()
	authHdr := "Bearer " + tokBody.Token

	// Seed docs via /v1/rpc set_many
	seedReq, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/rpc", bytes.NewReader([]byte(`{"op":"set_many","collection":"mget_edge","docs":[{"_id":"e1","n":10},{"_id":"e2","n":20}]}`)))
	seedReq.Header.Set("Authorization", authHdr)
	seedReq.Header.Set("Content-Type", "application/json")
	seedResp, err := hc.Do(seedReq)
	if err != nil || seedResp.StatusCode != 200 {
		t.Fatalf("seed failed: resp=%v err=%v", seedResp, err)
	}
	_ = seedResp.Body.Close()

	// 1. GET with Accept: application/bson (zero-unmarshal passthrough)
	getReq, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/rpc", bytes.NewReader([]byte(`{"op":"get","collection":"mget_edge","key":"e1"}`)))
	getReq.Header.Set("Authorization", authHdr)
	getReq.Header.Set("Content-Type", "application/json")
	getReq.Header.Set("Accept", "application/bson")
	getResp, err := hc.Do(getReq)
	if err != nil || getResp.StatusCode != 200 || !strings.Contains(getResp.Header.Get("Content-Type"), "application/bson") {
		t.Fatalf("BSON get failed: resp=%v err=%v", getResp, err)
	}
	rawGet, _ := io.ReadAll(getResp.Body)
	_ = getResp.Body.Close()
	var getDoc struct {
		OK    bool   `bson:"ok"`
		Found bool   `bson:"found"`
		Value bson.M `bson:"value"`
	}
	if err := bson.Unmarshal(rawGet, &getDoc); err != nil || !getDoc.OK || !getDoc.Found || getDoc.Value["n"] != int64(10) {
		t.Fatalf("unexpected BSON get passthrough: %+v err=%v", getDoc, err)
	}

	// 2. POST /v1/collections/mget_edge/mget (JSON)
	mgetReq, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/collections/mget_edge/mget", bytes.NewReader([]byte(`{"keys":["e2","miss","e1"]}`)))
	mgetReq.Header.Set("Authorization", authHdr)
	mgetReq.Header.Set("Content-Type", "application/json")
	mgetResp, err := hc.Do(mgetReq)
	if err != nil || mgetResp.StatusCode != 200 {
		t.Fatalf("JSON mget failed: resp=%v err=%v", mgetResp, err)
	}
	var mgetJSON struct {
		OK        bool           `json:"ok"`
		Documents map[string]any `json:"documents"`
		Results   []struct {
			ID string `json:"_id"`
		} `json:"results"`
		Missing []string `json:"missing"`
	}
	_ = json.NewDecoder(mgetResp.Body).Decode(&mgetJSON)
	_ = mgetResp.Body.Close()
	if !mgetJSON.OK || len(mgetJSON.Results) != 2 || mgetJSON.Results[0].ID != "e2" || mgetJSON.Results[1].ID != "e1" || len(mgetJSON.Missing) != 1 || mgetJSON.Missing[0] != "miss" {
		t.Fatalf("unexpected JSON mget response: %+v", mgetJSON)
	}

	// 3. POST /v1/collections/mget_edge/mget (Accept: application/bson passthrough)
	mgetBReq, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/collections/mget_edge/mget", bytes.NewReader([]byte(`{"keys":["e1","miss"]}`)))
	mgetBReq.Header.Set("Authorization", authHdr)
	mgetBReq.Header.Set("Content-Type", "application/json")
	mgetBReq.Header.Set("Accept", "application/bson")
	mgetBResp, err := hc.Do(mgetBReq)
	if err != nil || mgetBResp.StatusCode != 200 || !strings.Contains(mgetBResp.Header.Get("Content-Type"), "application/bson") {
		t.Fatalf("BSON mget failed: resp=%v err=%v", mgetBResp, err)
	}
	rawMGetB, _ := io.ReadAll(mgetBResp.Body)
	_ = mgetBResp.Body.Close()
	var mgetB struct {
		OK      bool `bson:"ok"`
		Results []struct {
			ID  string `bson:"_id"`
			Doc bson.M `bson:"doc"`
		} `bson:"results"`
		Missing []string `bson:"missing"`
	}
	if err := bson.Unmarshal(rawMGetB, &mgetB); err != nil || !mgetB.OK || len(mgetB.Results) != 1 || mgetB.Results[0].ID != "e1" || len(mgetB.Missing) != 1 {
		t.Fatalf("unexpected BSON mget passthrough: %+v err=%v", mgetB, err)
	}

	// 4. Root bearer token rejected consistently (cache miss + cache hit) with HTTP 403.
	rootPayload, _ := bson.Marshal(bson.M{"u": "root"})
	fakeRootTok := "v2." + base64.RawURLEncoding.EncodeToString(rootPayload) + ".sig"
	for i := 0; i < 2; i++ {
		rReq, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/collections/mget_edge/mget", bytes.NewReader([]byte(`{"keys":["e1"]}`)))
		rReq.Header.Set("Authorization", "Bearer "+fakeRootTok)
		rReq.Header.Set("Content-Type", "application/json")
		rResp, rErr := hc.Do(rReq)
		if rErr != nil {
			t.Fatalf("root bearer req %d failed: %v", i, rErr)
		}
		_ = rResp.Body.Close()
		if rResp.StatusCode != http.StatusForbidden {
			t.Fatalf("expected HTTP 403 on root bearer attempt %d, got %d", i, rResp.StatusCode)
		}
	}
}
