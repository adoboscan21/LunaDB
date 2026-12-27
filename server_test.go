package main

import (
	"net"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/config"
	"lunadb/internal/globalconst"
	"lunadb/internal/handler"
	"lunadb/internal/protocol"
	"lunadb/internal/storage"
	"lunadb/internal/store"
)

func TestBootstrapUsersAndGracefulShutdownWithTimeouts(t *testing.T) {
	tmpDir := t.TempDir()
	opts := func(d string) store.EngineOptions { p := storage.DefaultPebbleOptions(d); return store.EngineOptions{DataDir: d, CacheSizeBytes: p.CacheSizeBytes, MemTableSizeBytes: p.MemTableSizeBytes, MaxOpenFiles: p.MaxOpenFiles, MinFreeDiskBytes: p.MinFreeDiskBytes, MemoryProfile: "balanced", Role: store.RolePrimary} }(tmpDir)
	opts.MinFreeDiskBytes = 0
	if err := store.InitEngine(opts); err != nil {
		t.Fatalf("InitEngine failed: %v", err)
	}
	defer func() {
		_ = store.CloseEngine()
	}()

	cm := store.NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		t.Fatalf("InitializeFromDisk failed: %v", err)
	}
	tm := store.NewTransactionManager(cm)
	defer tm.StopGC()

	// 1. Contraseña > 72 bytes debe devolver error explícito (nunca crear usuario con hash vacío, P1-12).
	badCfg := config.NewDefaultConfig()
	badCfg.DefaultAdminPassword = string(make([]byte, 80))
	if err := BootstrapDefaultUsers(cm, badCfg); err == nil {
		t.Fatalf("expected BootstrapDefaultUsers to fail on >72-byte bcrypt password")
	}

	// 2. Bootstrap válido: admin NO debe recibir permisos de lectura sobre _system (P0-01).
	cfg := config.NewDefaultConfig()
	cfg.Port = "127.0.0.1:0"
	cfg.IdleTimeout = 150 * time.Millisecond
	cfg.ReadTimeout = 150 * time.Millisecond
	cfg.WriteTimeout = 500 * time.Millisecond
	cfg.ShutdownTimeout = 300 * time.Millisecond
	cfg.WorkerPoolSize = 8

	if err := BootstrapDefaultUsers(cm, cfg); err != nil {
		t.Fatalf("BootstrapDefaultUsers failed: %v", err)
	}

	sysCol := cm.GetCollection(globalconst.SystemCollectionName)
	adminBytes, found := sysCol.Get(globalconst.UserPrefix + "admin")
	if !found {
		t.Fatalf("admin user missing after bootstrap")
	}
	var adminInfo handler.UserInfo
	if err := bson.Unmarshal(adminBytes, &adminInfo); err != nil {
		t.Fatalf("Unmarshal adminInfo failed: %v", err)
	}
	if _, hasSys := adminInfo.Permissions[globalconst.SystemCollectionName]; hasSys {
		t.Fatalf("expected admin to have NO _system permission, got %v", adminInfo.Permissions)
	}

	// 3. Levantar Server real en 127.0.0.1:0, verificar desconexión por IdleTimeout (anti-Slowloris P0-11)
	// y apagado limpio respetando ShutdownTimeout antes de CloseDiskEngine (P0-18).
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen failed: %v", err)
	}
	srv := NewServer(cfg, cm, tm, ln)
	srv.Start()

	slowConn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("net.Dial slowConn failed: %v", err)
	}
	defer slowConn.Close()

	// No enviar nada durante > IdleTimeout -> el servidor debe cerrar slowConn automáticamente.
	time.Sleep(260 * time.Millisecond)
	var oneByte [1]byte
	_ = slowConn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	if _, err := slowConn.Read(oneByte[:]); err == nil {
		t.Fatalf("expected idle Slowloris connection to be closed by server IdleTimeout")
	}

	// Abrir una conexión autenticada activa y ejecutar Shutdown().
	activeConn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("net.Dial activeConn failed: %v", err)
	}
	defer activeConn.Close()
	hb, _ := bson.Marshal(protocol.ClientHello{ProtocolVersion: 3, Capabilities: protocol.ServerCapabilitiesV3})
	_ = protocol.WriteHelloCommand(activeConn, hb)
	_, _, _, _ = protocol.ReadResponse(activeConn)
	_ = protocol.WriteAuthenticateCommand(activeConn, "admin", cfg.DefaultAdminPassword)

	if err := srv.Shutdown(); err != nil {
		t.Fatalf("srv.Shutdown failed: %v", err)
	}
}
