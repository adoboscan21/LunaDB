//go:build windows

package storage

import (
	"fmt"
	"path/filepath"

	"golang.org/x/sys/windows"
)

// SyncDir is a clean no-op on Windows NTFS, where directory metadata updates are journaled by NTFS
// alongside FlushFileBuffers on file handles.
func SyncDir(_ string) error {
	return nil
}

// SyncParentDir is a clean no-op on Windows.
func SyncParentDir(_ string) error {
	return nil
}

// FreeDiskBytes returns the available bytes on the volume containing dirPath via GetDiskFreeSpaceExW.
func FreeDiskBytes(dirPath string) (uint64, error) {
	absPath, err := filepath.Abs(dirPath)
	if err != nil {
		return 0, err
	}
	ptr, err := windows.UTF16PtrFromString(absPath)
	if err != nil {
		return 0, err
	}
	var freeBytesAvailable, totalBytes, totalFreeBytes uint64
	if err := windows.GetDiskFreeSpaceEx(ptr, &freeBytesAvailable, &totalBytes, &totalFreeBytes); err != nil {
		return 0, fmt.Errorf("GetDiskFreeSpaceEx failed on '%s': %w", absPath, err)
	}
	return freeBytesAvailable, nil
}
