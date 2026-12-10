//go:build !windows

package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// SyncDir fsyncs a directory descriptor to guarantee POSIX rename/create durability across power loss.
func SyncDir(dirPath string) error {
	f, err := os.Open(dirPath)
	if err != nil {
		return fmt.Errorf("failed to open directory '%s' for fsync: %w", dirPath, err)
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil {
		return fmt.Errorf("failed to fsync directory '%s': %w", dirPath, syncErr)
	}
	return closeErr
}

// SyncParentDir fsyncs the parent directory of path.
func SyncParentDir(path string) error {
	return SyncDir(filepath.Dir(path))
}

// FreeDiskBytes returns the available bytes for unprivileged writes on the filesystem containing dirPath.
func FreeDiskBytes(dirPath string) (uint64, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(dirPath, &st); err != nil {
		return 0, fmt.Errorf("statfs failed on '%s': %w", dirPath, err)
	}
	if st.Bsize <= 0 {
		return 0, nil
	}
	return st.Bavail * uint64(st.Bsize), nil
}
