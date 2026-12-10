//go:build windows

package obs

// startSignalWatcher is a no-op on Windows (mtime polling in watchLoop handles hot TLS reload portably).
func (r *TLSReloader) startSignalWatcher() {}
