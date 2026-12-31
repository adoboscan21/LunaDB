//go:build unix

package main

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"syscall"
)

var proxyUmaskMu sync.Mutex

// listenProxySocket binds LUNADB_PROXY_SOCKET atomically with 0660 permissions (no TOCTOU window)
// and refuses to unlink existing non-socket paths.
func listenProxySocket(sockPath string) (net.Listener, error) {
	cleanPath := filepath.Clean(sockPath)
	parentDir := filepath.Dir(cleanPath)
	if err := os.MkdirAll(parentDir, 0750); err != nil {
		return nil, fmt.Errorf("failed to create LUNADB_PROXY_SOCKET parent dir '%s': %w", parentDir, err)
	}

	if fi, err := os.Lstat(cleanPath); err == nil {
		if fi.Mode()&os.ModeSocket == 0 {
			return nil, fmt.Errorf("refusing to unlink non-socket path '%s' (mode=%v)", cleanPath, fi.Mode())
		}
		if rmErr := os.Remove(cleanPath); rmErr != nil {
			return nil, fmt.Errorf("failed to remove stale proxy socket '%s': %w", cleanPath, rmErr)
		}
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("failed to stat proxy socket '%s': %w", cleanPath, err)
	}

	// Enforce 0660 creation atomically via temporary process umask 0117 + explicit Chmod(0660).
	proxyUmaskMu.Lock()
	oldMask := syscall.Umask(0117)
	ln, err := net.Listen("unix", cleanPath)
	syscall.Umask(oldMask)
	proxyUmaskMu.Unlock()
	if err != nil {
		return nil, fmt.Errorf("failed to listen on LUNADB_PROXY_SOCKET '%s': %w", cleanPath, err)
	}

	if err := os.Chmod(cleanPath, 0660); err != nil {
		_ = ln.Close()
		removeSocketIfUnixSocket(cleanPath)
		return nil, fmt.Errorf("failed to chmod 0660 LUNADB_PROXY_SOCKET '%s': %w", cleanPath, err)
	}
	return ln, nil
}

func removeSocketIfUnixSocket(sockPath string) {
	if sockPath == "" {
		return
	}
	cleanPath := filepath.Clean(sockPath)
	if fi, err := os.Lstat(cleanPath); err == nil && fi.Mode()&os.ModeSocket != 0 {
		_ = os.Remove(cleanPath)
	}
}
