package storage

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestComputeCompactionConcurrencyByProfile(t *testing.T) {
	tests := []struct {
		name    string
		profile string
		effCPUs int
		wantMin int
		wantMax int
	}{
		{name: "low-1cpu", profile: "low", effCPUs: 1, wantMin: 1, wantMax: 1},
		{name: "low-12cpu", profile: "low", effCPUs: 12, wantMin: 1, wantMax: 1},
		{name: "balanced-1cpu", profile: "balanced", effCPUs: 1, wantMin: 1, wantMax: 1},
		{name: "balanced-2cpu", profile: "balanced", effCPUs: 2, wantMin: 1, wantMax: 2},
		{name: "balanced-12cpu", profile: "balanced", effCPUs: 12, wantMin: 1, wantMax: 2},
		{name: "high-1cpu", profile: "high", effCPUs: 1, wantMin: 1, wantMax: 1},
		{name: "high-2cpu", profile: "high", effCPUs: 2, wantMin: 1, wantMax: 2},
		{name: "high-16cpu", profile: "high", effCPUs: 16, wantMin: 1, wantMax: 2},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotMin, gotMax := ComputeCompactionConcurrency(tc.profile, tc.effCPUs)
			if gotMin != tc.wantMin || gotMax != tc.wantMax {
				t.Fatalf("ComputeCompactionConcurrency(%q, %d) = (%d, %d), want (%d, %d)",
					tc.profile, tc.effCPUs, gotMin, gotMax, tc.wantMin, tc.wantMax)
			}
			if gotMin > gotMax || gotMin < 1 {
				t.Fatalf("invalid compaction range (%d, %d)", gotMin, gotMax)
			}
		})
	}
}

func TestComputeParallelScanWorkersByProfile(t *testing.T) {
	if got := ComputeParallelScanWorkers("low", 12); got != 1 {
		t.Fatalf("low profile must cap parallel scan workers to 1, got %d", got)
	}
	if got := ComputeParallelScanWorkers("balanced", 12); got != 4 {
		t.Fatalf("balanced profile with 12 CPUs want 4, got %d", got)
	}
	if got := ComputeParallelScanWorkers("balanced", 2); got != 2 {
		t.Fatalf("balanced profile with 2 CPUs want 2, got %d", got)
	}
	if got := ComputeParallelScanWorkers("high", 1); got != 1 {
		t.Fatalf("high profile with 1 CPU want 1, got %d", got)
	}
	if got := ComputeParallelScanWorkers("high", 32); got != 16 {
		t.Fatalf("high profile with 32 CPUs want 16, got %d", got)
	}
}

func TestLowMemZstdTarRoundTripAcrossProfiles(t *testing.T) {
	srcDir := t.TempDir()
	payload := bytes.Repeat([]byte("lunadb-v3-low-mem-zstd-verification-"), 2048)
	if err := os.WriteFile(filepath.Join(srcDir, "000001.sst"), payload, 0600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	for _, prof := range []string{"low", "balanced", "high"} {
		t.Run(prof, func(t *testing.T) {
			SetActiveMemoryProfile(prof)
			var buf bytes.Buffer
			manifest, err := StreamDirTarZstdWithTerm(srcDir, &buf, "cluster-zstd-test", 3, 42)
			if err != nil {
				t.Fatalf("StreamDirTarZstdWithTerm(%s): %v", prof, err)
			}
			if manifest.BaseLSN != 42 || manifest.Term != 3 {
				t.Fatalf("unexpected manifest: %+v", manifest)
			}

			dstDir := t.TempDir()
			extManifest, err := ExtractAndVerifyTarZstd(&buf, dstDir)
			if err != nil {
				t.Fatalf("ExtractAndVerifyTarZstd(%s): %v", prof, err)
			}
			if extManifest.ClusterID != "cluster-zstd-test" || extManifest.BaseLSN != 42 {
				t.Fatalf("unexpected extracted manifest: %+v", extManifest)
			}
			got, err := os.ReadFile(filepath.Join(dstDir, "000001.sst"))
			if err != nil {
				t.Fatalf("ReadFile extracted: %v", err)
			}
			if !bytes.Equal(got, payload) {
				t.Fatalf("extracted payload mismatch: got %d bytes, want %d", len(got), len(payload))
			}
		})
	}
	SetActiveMemoryProfile("balanced")
}
