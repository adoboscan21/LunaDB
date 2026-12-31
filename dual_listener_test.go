package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/config"
	"lunadb/internal/protocol"
	"lunadb/internal/proxyproto"
	"lunadb/internal/storage"
	"lunadb/internal/store"
)

func selfSignedTestCert(t *testing.T) tls.Certificate {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	kDer, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := tls.X509KeyPair(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kDer}),
	)
	if err != nil {
		t.Fatal(err)
	}
	return cert
}

func TestV33_DualListener_LANPureTLSAndUDSMandatoryProxyV2(t *testing.T) {
	tmpDir := t.TempDir()
	p := storage.DefaultPebbleOptions(tmpDir)
	if err := store.InitEngine(store.EngineOptions{
		DataDir:           tmpDir,
		CacheSizeBytes:    p.CacheSizeBytes,
		MemTableSizeBytes: p.MemTableSizeBytes,
		MaxOpenFiles:      p.MaxOpenFiles,
		MinFreeDiskBytes:  0,
		MemoryProfile:     "low",
		Role:              store.RolePrimary,
	}); err != nil {
		t.Fatalf("InitEngine: %v", err)
	}
	defer func() { _ = store.CloseEngine() }()

	cm := store.NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		t.Fatalf("InitializeFromDisk: %v", err)
	}
	tm := store.NewTransactionManager(cm)
	defer tm.StopGC()

	cfg := config.NewDefaultConfig()
	cfg.WorkerPoolSize = 8
	cfg.IdleTimeout = 2 * time.Second
	cfg.ReadTimeout = 2 * time.Second
	cfg.WriteTimeout = 2 * time.Second
	cfg.ShutdownTimeout = time.Second

	tcpLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	sockPath := filepath.Join(tmpDir, "proxy.sock")
	udsLn, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatal(err)
	}
	_ = os.Chmod(sockPath, 0660)

	srv := NewServer(cfg, cm, tm, tcpLn)
	srv.SetTLSAndProxy(&tls.Config{Certificates: []tls.Certificate{selfSignedTestCert(t)}, MinVersion: tls.VersionTLS12}, nil)
	srv.SetProxySocketListener(udsLn, sockPath)
	srv.Start()
	defer func() { _ = srv.Shutdown() }()

	hello := func(c net.Conn) {
		hb, _ := bson.Marshal(protocol.ClientHello{ProtocolVersion: 3, Capabilities: protocol.ServerCapabilitiesV3})
		if err := protocol.WriteHelloCommand(c, hb); err != nil {
			t.Fatalf("WriteHelloCommand: %v", err)
		}
		st, msg, _, err := protocol.ReadResponse(c)
		if err != nil || st != protocol.StatusOk {
			t.Fatalf("HELLO failed: st=%v msg=%q err=%v", st, msg, err)
		}
	}

	// 1. Direct TCP (LAN) MUST accept raw TLS without PROXY v2 header!
	tcpConn, err := tls.Dial("tcp", tcpLn.Addr().String(), &tls.Config{InsecureSkipVerify: true})
	if err != nil {
		t.Fatalf("direct TCP TLS failed: %v", err)
	}
	hello(tcpConn)
	_ = tcpConn.Close()

	// 2. UDS proxy.sock MUST reject raw TLS without PROXY v2 header (fail-closed)!
	rawUDS, err := net.Dial("unix", sockPath)
	if err != nil {
		t.Fatalf("dial unix: %v", err)
	}
	rawTLS := tls.Client(rawUDS, &tls.Config{InsecureSkipVerify: true, ServerName: "localhost"})
	_ = rawTLS.SetDeadline(time.Now().Add(2 * time.Second))
	if err := rawTLS.Handshake(); err == nil {
		_ = rawTLS.Close()
		t.Fatal("expected UDS proxy.sock to reject raw TLS without PROXY v2 header")
	}
	_ = rawTLS.Close()

	// 3. UDS proxy.sock MUST accept PROXY v2 LOCAL + TLS.
	localUDS, err := net.Dial("unix", sockPath)
	if err != nil {
		t.Fatalf("dial unix local: %v", err)
	}
	localHdr, err := proxyproto.BuildV2Header(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := localUDS.Write(localHdr); err != nil {
		t.Fatal(err)
	}
	localTLS := tls.Client(localUDS, &tls.Config{InsecureSkipVerify: true, ServerName: "localhost"})
	if err := localTLS.Handshake(); err != nil {
		t.Fatalf("UDS PROXY v2 LOCAL TLS handshake failed: %v", err)
	}
	hello(localTLS)
	_ = localTLS.Close()

	// 4. UDS proxy.sock MUST accept PROXY v2 PROXY (real IP) + TLS.
	proxyUDS, err := net.Dial("unix", sockPath)
	if err != nil {
		t.Fatalf("dial unix proxy: %v", err)
	}
	proxyHdr, err := proxyproto.BuildV2Header(false,
		&net.TCPAddr{IP: net.ParseIP("203.0.113.42"), Port: 54321},
		&net.TCPAddr{IP: net.ParseIP("10.225.0.2"), Port: 5876},
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := proxyUDS.Write(proxyHdr); err != nil {
		t.Fatal(err)
	}
	proxyTLS := tls.Client(proxyUDS, &tls.Config{InsecureSkipVerify: true, ServerName: "localhost"})
	if err := proxyTLS.Handshake(); err != nil {
		t.Fatalf("UDS PROXY v2 PROXY TLS handshake failed: %v", err)
	}
	hello(proxyTLS)
	_ = proxyTLS.Close()
}

func TestPreCloud_P1_1_P1_2_ProxySocketBlocksRootAndProtectsNonSocket(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix domain socket permissions test is Unix-only")
	}
	tmpDir := t.TempDir()
	// P1-2a: listenProxySocket MUST refuse to unlink a non-socket regular file.
	regFile := filepath.Join(tmpDir, "not_a_socket.txt")
	if err := os.WriteFile(regFile, []byte("precious"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := listenProxySocket(regFile); err == nil {
		t.Fatal("expected listenProxySocket to refuse unlinking regular file")
	}
	if data, err := os.ReadFile(regFile); err != nil || string(data) != "precious" {
		t.Fatalf("regular file was modified/deleted: err=%v data=%q", err, string(data))
	}

	// P1-2b: listenProxySocket MUST create socket with 0660 mode.
	sockPath := filepath.Join(tmpDir, "safe_proxy.sock")
	udsLn, err := listenProxySocket(sockPath)
	if err != nil {
		t.Fatalf("listenProxySocket: %v", err)
	}
	fi, err := os.Lstat(sockPath)
	if err != nil {
		_ = udsLn.Close()
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0660 {
		_ = udsLn.Close()
		t.Fatalf("expected socket mode 0660, got %04o", fi.Mode().Perm())
	}

	// P1-1: UDS PROXY v2 asserting 127.0.0.1 / ::1 / ::ffff:127.0.0.1 MUST NOT allow root login.
	p := storage.DefaultPebbleOptions(tmpDir)
	if err := store.InitEngine(store.EngineOptions{
		DataDir:           tmpDir,
		CacheSizeBytes:    p.CacheSizeBytes,
		MemTableSizeBytes: p.MemTableSizeBytes,
		MaxOpenFiles:      p.MaxOpenFiles,
		MinFreeDiskBytes:  0,
		MemoryProfile:     "low",
		Role:              store.RolePrimary,
	}); err != nil {
		_ = udsLn.Close()
		t.Fatalf("InitEngine: %v", err)
	}
	defer func() { _ = store.CloseEngine() }()
	cm := store.NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		_ = udsLn.Close()
		t.Fatalf("InitializeFromDisk: %v", err)
	}
	cfg := config.NewDefaultConfig()
	cfg.DefaultRootPassword = "TestRootPass!2026"
	cfg.DefaultAdminPassword = "TestAdminPass!2026"
	cfg.DisableRemoteRoot = false
	if err := BootstrapDefaultUsers(cm, cfg); err != nil {
		_ = udsLn.Close()
		t.Fatalf("BootstrapDefaultUsers: %v", err)
	}
	tm := store.NewTransactionManager(cm)
	defer tm.StopGC()

	tcpLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = udsLn.Close()
		t.Fatal(err)
	}
	srv := NewServer(cfg, cm, tm, tcpLn)
	srv.SetTLSAndProxy(&tls.Config{Certificates: []tls.Certificate{selfSignedTestCert(t)}, MinVersion: tls.VersionTLS12}, nil)
	srv.SetProxySocketListener(udsLn, sockPath)
	srv.Start()
	defer func() { _ = srv.Shutdown() }()

	spoofIPs := []string{"127.0.0.1", "::1", "::ffff:127.0.0.1"}
	for _, ipStr := range spoofIPs {
		raw, err := net.Dial("unix", sockPath)
		if err != nil {
			t.Fatalf("dial unix (%s): %v", ipStr, err)
		}
		hdr, err := proxyproto.BuildV2Header(false,
			&net.TCPAddr{IP: net.ParseIP(ipStr), Port: 54321},
			&net.TCPAddr{IP: net.ParseIP("10.225.0.2"), Port: 5876},
		)
		if err != nil {
			_ = raw.Close()
			t.Fatalf("BuildV2Header(%s): %v", ipStr, err)
		}
		if _, err := raw.Write(hdr); err != nil {
			_ = raw.Close()
			t.Fatalf("write hdr(%s): %v", ipStr, err)
		}
		tc := tls.Client(raw, &tls.Config{InsecureSkipVerify: true, ServerName: "localhost"})
		if err := tc.Handshake(); err != nil {
			_ = tc.Close()
			t.Fatalf("tls(%s): %v", ipStr, err)
		}
		hb, _ := bson.Marshal(protocol.ClientHello{ProtocolVersion: 3, Capabilities: protocol.ServerCapabilitiesV3})
		if err := protocol.WriteHelloCommand(tc, hb); err != nil {
			_ = tc.Close()
			t.Fatal(err)
		}
		if st, _, _, err := protocol.ReadResponse(tc); err != nil || st != protocol.StatusOk {
			_ = tc.Close()
			t.Fatalf("hello(%s): st=%v err=%v", ipStr, st, err)
		}
		if err := protocol.WriteAuthenticateCommand(tc, "root", cfg.DefaultRootPassword); err != nil {
			_ = tc.Close()
			t.Fatal(err)
		}
		st, msg, _, err := protocol.ReadResponse(tc)
		_ = tc.Close()
		if err != nil {
			t.Fatalf("auth read(%s): %v", ipStr, err)
		}
		if st == protocol.StatusOk {
			t.Fatalf("P1-1 SECURITY FAILURE: root login succeeded over UDS PROXY v2 claiming %s", ipStr)
		}
		_ = msg
	}
}
