package extjson

import (
	"errors"
	"strings"
	"testing"
)

func TestWave1_ExtJSONHardening(t *testing.T) {
	// 1. ParseDocumentBytes rejects trailing tokens.
	if _, _, err := ParseDocumentBytes([]byte(`{"a":1} {"b":2}`), Options{}); err == nil {
		t.Fatal("expected error for trailing JSON token")
	}
	if _, _, err := ParseDocumentBytes([]byte(`{"a":1}   `), Options{}); err != nil {
		t.Fatalf("expected trailing whitespace to be accepted, got %v", err)
	}

	// 2. streamJSONArray enforces maxBytes incrementally per element.
	bigArray := `[{"a":"ok"},{"b":"` + strings.Repeat("x", 256) + `"}]`
	err := StreamDocuments(strings.NewReader(bigArray), "json-array", Options{MaxDocumentBytes: 64}, func(map[string]any, string) error {
		return nil
	})
	if !errors.Is(err, ErrDocumentTooLarge) {
		t.Fatalf("expected ErrDocumentTooLarge for oversized array element, got %v", err)
	}

	// Trailing comma rejected in json-array.
	err = StreamDocuments(strings.NewReader(`[{"a":1},]`), "json-array", Options{}, func(map[string]any, string) error {
		return nil
	})
	if err == nil {
		t.Fatal("expected trailing comma in json-array to be rejected")
	}

	// 3. float64 _id >= 2^63 must not overflow int64 conversion.
	_, id, err := NormalizeDocumentMap(map[string]any{"_id": float64(1e20)}, Options{})
	if err != nil {
		t.Fatalf("NormalizeDocumentMap float64 _id: %v", err)
	}
	if strings.HasPrefix(id, "-") {
		t.Fatalf("float64 _id overflowed into negative int64 string: %q", id)
	}

	// 4. $timestamp range check [0, math.MaxUint32].
	for _, raw := range []string{
		`{"ts":{"$timestamp":{"t":-1,"i":0}}}`,
		`{"ts":{"$timestamp":{"t":4294967296,"i":0}}}`,
		`{"ts":{"$timestamp":{"t":1,"i":-5}}}`,
		`{"ts":{"$timestamp":{"t":1,"i":4294967296}}}`,
	} {
		if _, _, err := ParseDocumentBytes([]byte(raw), Options{}); err == nil {
			t.Fatalf("expected out-of-range $timestamp %s to be rejected", raw)
		}
	}
	if _, _, err := ParseDocumentBytes([]byte(`{"ts":{"$timestamp":{"t":4294967295,"i":0}}}`), Options{}); err != nil {
		t.Fatalf("expected max uint32 $timestamp to be accepted, got %v", err)
	}
}
