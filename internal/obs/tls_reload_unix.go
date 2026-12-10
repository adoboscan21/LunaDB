//go:build !windows

package obs

import (
	"log/slog"
	"os"
	"os/signal"
	"syscall"
)

func (r *TLSReloader) startSignalWatcher() {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGHUP)
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		defer signal.Stop(sigCh)
		for {
			select {
			case <-sigCh:
				if err := r.Reload(); err != nil {
					slog.Warn("SIGHUP TLS reload failed (keeping existing certificate)", "error", err)
				}
			case <-r.quit:
				return
			}
		}
	}()
}
