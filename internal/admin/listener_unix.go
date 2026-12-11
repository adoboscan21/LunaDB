//go:build unix

package admin

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"syscall"
)

var umaskMu sync.Mutex

// listenAdminSocket binds a local Unix Domain Socket with strict 0600 permissions,
// safely removing any stale socket file after verifying os.ModeSocket.
func listenAdminSocket(socketPath string) (net.Listener, error) {
	cleanPath := filepath.Clean(socketPath)
	parentDir := filepath.Dir(cleanPath)
	if err := os.MkdirAll(parentDir, 0750); err != nil {
		return nil, fmt.Errorf("admin: failed to create socket parent dir '%s': %w", parentDir, err)
	}

	if fi, err := os.Lstat(cleanPath); err == nil {
		if fi.Mode()&os.ModeSocket == 0 {
			return nil, fmt.Errorf("admin: refusing to unlink non-socket path '%s' (mode=%v)", cleanPath, fi.Mode())
		}
		if rmErr := os.Remove(cleanPath); rmErr != nil {
			return nil, fmt.Errorf("admin: failed to remove stale unix socket '%s': %w", cleanPath, rmErr)
		}
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("admin: failed to stat socket path '%s': %w", cleanPath, err)
	}

	// Enforce 0600 creation atomically via temporary process umask 0177 + explicit Chmod(0600).
	umaskMu.Lock()
	oldMask := syscall.Umask(0177)
	ln, err := net.Listen("unix", cleanPath)
	syscall.Umask(oldMask)
	umaskMu.Unlock()
	if err != nil {
		return nil, fmt.Errorf("admin: failed to bind unix socket '%s': %w", cleanPath, err)
	}

	if err := os.Chmod(cleanPath, 0600); err != nil {
		_ = ln.Close()
		_ = os.Remove(cleanPath)
		return nil, fmt.Errorf("admin: failed to chmod 0600 unix socket '%s': %w", cleanPath, err)
	}
	return ln, nil
}
