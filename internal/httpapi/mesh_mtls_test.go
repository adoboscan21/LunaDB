package httpapi_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"lunadb/internal/httpapi"
)

func buildTestMeshPKI(t *testing.T) (caPEM, serverCertPEM, serverKeyPEM, clientCertPEM, clientKeyPEM string) {
	t.Helper()
	caPriv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("ca GenerateKey: %v", err)
	}
	now := time.Now().UTC()
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "Test Mesh Root CA"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caPriv.PublicKey, caPriv)
	if err != nil {
		t.Fatalf("CreateCertificate CA: %v", err)
	}
	caCert, _ := x509.ParseCertificate(caDER)
	caPEM = string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}))

	srvPriv, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	srvTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "host:hst_remote"},
		DNSNames:     []string{"localhost", "*.mesh.internal"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		URIs:         []*url.URL{{Scheme: "spiffe", Host: "lunadb.internal", Path: "/host/hst_remote"}},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(12 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	srvDER, err := x509.CreateCertificate(rand.Reader, srvTmpl, caCert, &srvPriv.PublicKey, caPriv)
	if err != nil {
		t.Fatalf("CreateCertificate srv: %v", err)
	}
	srvKeyDER, _ := x509.MarshalECPrivateKey(srvPriv)
	serverCertPEM = string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srvDER}))
	serverKeyPEM = string(pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: srvKeyDER}))

	cliPriv, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	cliTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(3),
		Subject:      pkix.Name{CommonName: "gateway:api:default"},
		URIs:         []*url.URL{{Scheme: "spiffe", Host: "lunadb.internal", Path: "/gateway/api/default"}},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(12 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	cliDER, err := x509.CreateCertificate(rand.Reader, cliTmpl, caCert, &cliPriv.PublicKey, caPriv)
	if err != nil {
		t.Fatalf("CreateCertificate cli: %v", err)
	}
	cliKeyDER, _ := x509.MarshalECPrivateKey(cliPriv)
	clientCertPEM = string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cliDER}))
	clientKeyPEM = string(pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: cliKeyDER}))
	return
}

func TestPhaseG_HTTPAPIMeshMTLSTunnelingToRemoteNode(t *testing.T) {
	portRemote, certPathRemote, _, stopRemote := startTempLunaServer(t, nil)
	defer stopRemote()
	tenantCAPEM, err := os.ReadFile(certPathRemote)
	if err != nil {
		t.Fatalf("ReadFile cert: %v", err)
	}

	caPEM, srvCertPEM, srvKeyPEM, cliCertPEM, cliKeyPEM := buildTestMeshPKI(t)
	srvPair, err := tls.X509KeyPair([]byte(srvCertPEM), []byte(srvKeyPEM))
	if err != nil {
		t.Fatalf("X509KeyPair: %v", err)
	}
	meshPool := x509.NewCertPool()
	meshPool.AppendCertsFromPEM([]byte(caPEM))

	var meshHits atomic.Int32
	var lastSNI atomic.Value

	meshLn, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{srvPair},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    meshPool,
	})
	if err != nil {
		t.Fatalf("meshLn listen: %v", err)
	}
	defer meshLn.Close()

	go func() {
		for {
			c, aErr := meshLn.Accept()
			if aErr != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				tc := conn.(*tls.Conn)
				if err := tc.Handshake(); err != nil {
					return
				}
				meshHits.Add(1)
				lastSNI.Store(tc.ConnectionState().ServerName)
				up, dErr := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", itoaPort(portRemote)), 5*time.Second)
				if dErr != nil {
					return
				}
				defer up.Close()
				var wg sync.WaitGroup
				wg.Add(2)
				go func() {
					defer wg.Done()
					_, _ = io.Copy(up, tc)
					if tcpUp, ok := up.(*net.TCPConn); ok {
						_ = tcpUp.CloseWrite()
					}
				}()
				go func() {
					defer wg.Done()
					_, _ = io.Copy(tc, up)
					_ = tc.CloseWrite()
				}()
				wg.Wait()
			}(c)
		}
	}()

	meshPort := meshLn.Addr().(*net.TCPAddr).Port
	const resolverTok = "mesh-resolver-secret"

	resolverSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+resolverTok {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/internal/mesh/identity":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":         true,
				"ca_pem":     caPEM,
				"cert_pem":   cliCertPEM,
				"key_pem":    cliKeyPEM,
				"expires_at": time.Now().UTC().Add(6 * time.Hour),
			})
		case "/v1/resolve":
			_ = json.NewEncoder(w).Encode(httpapi.ResolvedEndpoint{
				EndpointID: "ep-mesh-remote",
				Host:       "127.0.0.1",
				Port:       meshPort,
				ServerName: "localhost",
				CAPEM:      string(tenantCAPEM),
				PoolSize:   4,
				Status:     "ready",
				MeshMTLS:   true,
				MeshSNI:    "ep_mesh_remote.mesh.internal",
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer resolverSrv.Close()

	gw, err := httpapi.StartGateway(httpapi.GatewayConfig{
		ListenAddr: "127.0.0.1:0",
		Upstream: httpapi.UpstreamConfig{
			Host: "127.0.0.1",
			Port: portRemote,
		},
		Resolver: httpapi.ResolverConfig{
			URL:                 resolverSrv.URL,
			Token:               resolverTok,
			TrustEndpointHeader: true,
		},
	})
	if err != nil {
		t.Fatalf("StartGateway: %v", err)
	}
	defer gw.Close()

	hc := &http.Client{Timeout: 10 * time.Second}
	baseURL := "http://" + gw.Addr()

	code, _, tokRes := doGatewayReq(t, hc, baseURL+"/v1/auth/token", "ep-mesh-remote.lunadb.test", "", map[string]any{
		"username": "admin",
		"password": "httpadminpass",
	})
	if code != http.StatusOK {
		t.Fatalf("auth token over :15877 mTLS mesh failed: %d %v", code, tokRes)
	}
	bearer := "Bearer " + tokRes["token"].(string)

	code, _, docOut := doGatewayReq(t, hc, baseURL+"/v1/rpc", "ep-mesh-remote.lunadb.test", bearer, map[string]any{
		"op":         "set",
		"collection": "mesh_items",
		"key":        "m1",
		"doc":        map[string]any{"node": "remote-b"},
	})
	if code != http.StatusCreated && code != http.StatusOK {
		t.Fatalf("RPC set over :15877 mTLS mesh failed: %d %v", code, docOut)
	}

	code, _, getOut := doGatewayReq(t, hc, baseURL+"/v1/rpc", "ep-mesh-remote.lunadb.test", bearer, map[string]any{
		"op":         "get",
		"collection": "mesh_items",
		"key":        "m1",
	})
	if code != http.StatusOK || getOut["found"] != true {
		t.Fatalf("RPC get over :15877 mTLS mesh failed: %d %v", code, getOut)
	}

	if meshHits.Load() == 0 {
		t.Fatal("expected HTTP/2 gateway to tunnel through :15877 mTLS Mesh listener")
	}
	if gotSNI, _ := lastSNI.Load().(string); gotSNI != "ep_mesh_remote.mesh.internal" {
		t.Fatalf("expected outer mTLS SNI ep_mesh_remote.mesh.internal, got %q", gotSNI)
	}
}

func itoaPort(p int) string {
	return (&net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: p}).String()[len("127.0.0.1:"):]
}
