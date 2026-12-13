package obs

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// RotatingFileWriter implements a thread-safe size-based rotating log file writer with zero external deps.
type RotatingFileWriter struct {
	mu         sync.Mutex
	path       string
	maxBytes   int64
	maxBackups int
	file       *os.File
	curSize    int64
}

// NewRotatingFileWriter opens or creates the log file and rotates once it reaches maxBytes.
func NewRotatingFileWriter(path string, maxBytes int64, maxBackups int) (*RotatingFileWriter, error) {
	if maxBytes <= 0 {
		maxBytes = 100 << 20 // 100 MiB default
	}
	if maxBackups <= 0 {
		maxBackups = 5
	}
	if err := os.MkdirAll(filepath.Dir(path), 0750); err != nil {
		return nil, err
	}
	w := &RotatingFileWriter{
		path:       path,
		maxBytes:   maxBytes,
		maxBackups: maxBackups,
	}
	if err := w.openExistingOrNew(); err != nil {
		return nil, err
	}
	return w, nil
}

func (w *RotatingFileWriter) openExistingOrNew() error {
	f, err := os.OpenFile(w.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0640)
	if err != nil {
		return err
	}
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return err
	}
	w.file = f
	w.curSize = fi.Size()
	return nil
}

func (w *RotatingFileWriter) rotateLocked() error {
	if w.file != nil {
		if err := w.file.Close(); err != nil {
			w.file = nil
			return err
		}
		w.file = nil
	}
	// Shift .N-1 -> .N ... .1 -> .2, base -> .1
	for i := w.maxBackups - 1; i >= 1; i-- {
		src := fmt.Sprintf("%s.%d", w.path, i)
		if _, err := os.Stat(src); err != nil {
			if os.IsNotExist(err) {
				continue
			}
			_ = w.openExistingOrNew()
			return err
		}
		dst := fmt.Sprintf("%s.%d", w.path, i+1)
		if err := os.Remove(dst); err != nil && !os.IsNotExist(err) {
			_ = w.openExistingOrNew()
			return fmt.Errorf("failed removing old rotated log %s: %w", dst, err)
		}
		if err := os.Rename(src, dst); err != nil {
			_ = w.openExistingOrNew()
			return fmt.Errorf("failed rotating log %s -> %s: %w", src, dst, err)
		}
	}
	if _, err := os.Stat(w.path); err == nil {
		dst1 := fmt.Sprintf("%s.1", w.path)
		if err := os.Remove(dst1); err != nil && !os.IsNotExist(err) {
			_ = w.openExistingOrNew()
			return fmt.Errorf("failed removing rotated log target %s: %w", dst1, err)
		}
		if err := os.Rename(w.path, dst1); err != nil {
			_ = w.openExistingOrNew()
			return fmt.Errorf("failed rotating active log %s -> %s: %w", w.path, dst1, err)
		}
	}

	return w.openExistingOrNew()
}

// Write appends p to the log file, rotating cleanly if curSize + len(p) exceeds maxBytes.
func (w *RotatingFileWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		if err := w.openExistingOrNew(); err != nil {
			return 0, err
		}
	}
	if w.curSize+int64(len(p)) > w.maxBytes && w.curSize > 0 {
		if err := w.rotateLocked(); err != nil {
			return 0, err
		}
	}
	n, err := w.file.Write(p)
	w.curSize += int64(n)
	return n, err
}

// Close flushes and closes the active log file.
func (w *RotatingFileWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return nil
	}
	err := w.file.Close()
	w.file = nil
	return err
}
