package main

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestPreReleaseV3_P103_APIConfigMeshFailClosedAndClientCAFlags(t *testing.T) {
	dir := t.TempDir()
	caPath := filepath.Join(dir, "ca.crt")
	certPath := filepath.Join(dir, "mesh.crt")
	keyPath := filepath.Join(dir, "mesh.key")
	generateAPITestCert(t, caPath, keyPath)
	generateAPITestCert(t, certPath, keyPath)

	// 1. Partial mesh mTLS configuration must fail closed instead of silently disabling mesh mTLS.
	t.Setenv("LUNADB_API_MESH_CA", caPath)
	t.Setenv("LUNADB_API_MESH_CERT", "")
	t.Setenv("LUNADB_API_MESH_KEY", "")
	if _, err := LoadAPIConfig(nil); err == nil || !strings.Contains(err.Error(), "must all be set together") {
		t.Fatalf("expected partial LUNADB_API_MESH_CA to fail closed, got %v", err)
	}

	// 2. Complete mesh mTLS + inbound -tls-client-ca flags parse cleanly.
	t.Setenv("LUNADB_API_MESH_CA", "")
	cfg, err := LoadAPIConfig([]string{
		"-listen", "127.0.0.1:18443",
		"-tls-cert", certPath,
		"-tls-key", keyPath,
		"-tls-client-ca", caPath,
		"-mesh-ca", caPath,
		"-mesh-cert", certPath,
		"-mesh-key", keyPath,
	})
	if err != nil {
		t.Fatalf("LoadAPIConfig(complete mesh + client CA): %v", err)
	}
	if cfg.TLSClientCAPath != caPath || cfg.MeshCAPath != caPath || cfg.MeshCertPath != certPath || cfg.MeshKeyPath != keyPath {
		t.Fatalf("unexpected parsed TLS/Mesh fields: %+v", cfg)
	}
}
