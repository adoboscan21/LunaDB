package obs

import (
	"crypto/tls"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// TLSReloader serves tls.Config.GetCertificate lock-free and hot-reloads certificates on mtime change or SIGHUP (Unix).
type TLSReloader struct {
	certPath    string
	keyPath     string
	certPtr     atomic.Pointer[tls.Certificate]
	reloadCount atomic.Uint64
	lastCertMod time.Time
	lastKeyMod  time.Time
	mu          sync.Mutex
	quit        chan struct{}
	stopOnce    sync.Once
	wg          sync.WaitGroup
}

// NewTLSReloader loads the initial certificate/key pair and starts portable background hot-reload watchers.
func NewTLSReloader(certPath, keyPath string, pollInterval time.Duration) (*TLSReloader, error) {
	r := &TLSReloader{
		certPath: certPath,
		keyPath:  keyPath,
		quit:     make(chan struct{}),
	}
	if err := r.Reload(); err != nil {
		return nil, err
	}
	if pollInterval <= 0 {
		pollInterval = 5 * time.Second
	}
	r.wg.Add(1)
	go r.watchLoop(pollInterval)
	r.startSignalWatcher()
	return r, nil
}

// GetCertificate implements tls.Config.GetCertificate with zero lock overhead on every TLS handshake.
func (r *TLSReloader) GetCertificate(_ *tls.ClientHelloInfo) (*tls.Certificate, error) {
	c := r.certPtr.Load()
	if c == nil {
		return nil, fmt.Errorf("no TLS certificate loaded")
	}
	return c, nil
}

// Reload re-reads the certificate and key pair from disk and atomically swaps it only if valid.
func (r *TLSReloader) Reload() error {
	r.mu.Lock()
	defer r.mu.Unlock()

	cert, err := tls.LoadX509KeyPair(r.certPath, r.keyPath)
	if err != nil {
		return fmt.Errorf("failed to load TLS key pair (%s, %s): %w", r.certPath, r.keyPath, err)
	}
	if fi, sErr := os.Stat(r.certPath); sErr == nil {
		r.lastCertMod = fi.ModTime()
	}
	if fi, sErr := os.Stat(r.keyPath); sErr == nil {
		r.lastKeyMod = fi.ModTime()
	}
	r.certPtr.Store(&cert)
	n := r.reloadCount.Add(1)
	if n > 1 {
		slog.Info("Hot-reloaded TLS certificate successfully", "cert", r.certPath, "reloads", n-1)
	}
	return nil
}

// ReloadCount returns how many times the certificate has been loaded (1 = initial load, >1 = hot reloads).
func (r *TLSReloader) ReloadCount() uint64 {
	return r.reloadCount.Load()
}

func (r *TLSReloader) watchLoop(interval time.Duration) {
	defer r.wg.Done()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			fiCert, errC := os.Stat(r.certPath)
			fiKey, errK := os.Stat(r.keyPath)
			if errC != nil || errK != nil {
				continue
			}
			r.mu.Lock()
			changed := !fiCert.ModTime().Equal(r.lastCertMod) || !fiKey.ModTime().Equal(r.lastKeyMod)
			r.mu.Unlock()
			if changed {
				if err := r.Reload(); err != nil {
					slog.Warn("TLS hot-reload failed (keeping previous valid certificate)", "error", err)
				}
			}
		case <-r.quit:
			return
		}
	}
}

// Close stops background watchers cleanly.
func (r *TLSReloader) Close() {
	if r == nil {
		return
	}
	r.stopOnce.Do(func() {
		close(r.quit)
	})
	r.wg.Wait()
}
