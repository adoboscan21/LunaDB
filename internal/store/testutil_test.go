package store

import "lunadb/internal/storage"

func testEngineOptions(dataDir string) EngineOptions {
	p := storage.DefaultPebbleOptions(dataDir)
	return EngineOptions{
		DataDir:           dataDir,
		CacheSizeBytes:    p.CacheSizeBytes,
		MemTableSizeBytes: p.MemTableSizeBytes,
		MaxOpenFiles:      p.MaxOpenFiles,
		MinFreeDiskBytes:  p.MinFreeDiskBytes,
		MemoryProfile:     "balanced",
		Role:              RolePrimary,
	}
}
