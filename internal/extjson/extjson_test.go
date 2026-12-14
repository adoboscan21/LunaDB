package extjson

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func TestExtJSONv2NormalizationExactPrecisionAndTypes(t *testing.T) {
	input := `{
		"_id": {"$oid": "65f1a2b3c4d5e6f708192a3b"},
		"trace_id": {"$uuid": "c4a760a8-dbcf-5254-a0d9-6a4474bd1b62"},
		"exact_i64": {"$numberLong": "9007199254740993"},
		"plain_big_i64": 9007199254740995,
		"small_i32": {"$numberInt": "42"},
		"ratio": {"$numberDouble": "3.14159"},
		"created_iso": {"$date": "2026-12-14T03:30:00Z"},
		"updated_epoch": {"$date": {"$numberLong": "1797219000123"}},
		"payload": {"$binary": {"base64": "THVuYURC", "subType": "00"}},
		"legacy_bin": {"$binary": "THVuYQ==", "$type": "04"}
	}`

	rawBSON, docID, err := MarshalNormalizedBSON(mustDecodeRawMap(t, input), Options{
		RejectNonFinite: true,
		AutoGenerateID:  true,
	})
	if err != nil {
		t.Fatalf("MarshalNormalizedBSON failed: %v", err)
	}
	if docID != "65f1a2b3c4d5e6f708192a3b" {
		t.Fatalf("expected $oid _id '65f1a2b3c4d5e6f708192a3b', got %q", docID)
	}

	var decoded bson.M
	if err := bson.Unmarshal(rawBSON, &decoded); err != nil {
		t.Fatalf("bson.Unmarshal failed: %v", err)
	}

	if got, ok := decoded["exact_i64"].(int64); !ok || got != 9007199254740993 {
		t.Fatalf("expected exact int64 9007199254740993 (> 2^53), got %T %v", decoded["exact_i64"], decoded["exact_i64"])
	}
	if got, ok := decoded["plain_big_i64"].(int64); !ok || got != 9007199254740995 {
		t.Fatalf("expected plain int64 9007199254740995 (> 2^53), got %T %v", decoded["plain_big_i64"], decoded["plain_big_i64"])
	}
	if got, ok := decoded["small_i32"].(int32); !ok || got != 42 {
		t.Fatalf("expected int32(42), got %T %v", decoded["small_i32"], decoded["small_i32"])
	}
	if got, ok := decoded["trace_id"].(string); !ok || got != "c4a760a8-dbcf-5254-a0d9-6a4474bd1b62" {
		t.Fatalf("expected $uuid string, got %T %v", decoded["trace_id"], decoded["trace_id"])
	}
	isoDT, ok := decoded["created_iso"].(primitive.DateTime)
	if !ok || !isoDT.Time().UTC().Equal(time.Date(2026, 12, 14, 3, 30, 0, 0, time.UTC)) {
		t.Fatalf("unexpected created_iso DateTime: %T %v", decoded["created_iso"], decoded["created_iso"])
	}
	epochDT, ok := decoded["updated_epoch"].(primitive.DateTime)
	if !ok || int64(epochDT) != 1797219000123 {
		t.Fatalf("unexpected updated_epoch DateTime: %T %v", decoded["updated_epoch"], decoded["updated_epoch"])
	}
	bin, ok := decoded["payload"].(primitive.Binary)
	if !ok || bin.Subtype != 0x00 || string(bin.Data) != "LunaDB" {
		t.Fatalf("unexpected $binary: %+v", decoded["payload"])
	}
	legBin, ok := decoded["legacy_bin"].(primitive.Binary)
	if !ok || legBin.Subtype != 0x04 || string(legBin.Data) != "Luna" {
		t.Fatalf("unexpected legacy $binary: %+v", decoded["legacy_bin"])
	}

	// Reject NaN/Infinity when RejectNonFinite is enabled
	_, _, nanErr := ParseDocumentBytes([]byte(`{"score": {"$numberDouble": "NaN"}}`), Options{RejectNonFinite: true})
	if nanErr == nil {
		t.Fatal("expected RejectNonFinite to reject $numberDouble NaN")
	}
}

func TestStreamDocumentsNDJSONArrayAndAntiOOMLineLimit(t *testing.T) {
	ndjson := strings.Join([]string{
		`{"_id":{"$oid":"0001"},"n":{"$numberLong":"10"}}`,
		`{"_id":{"$oid":"0002"},"n":{"$numberLong":"20"}}`,
		"",
	}, "\n")

	var ids []string
	err := StreamDocuments(strings.NewReader(ndjson), "ndjson", Options{MaxDocumentBytes: 1024}, func(doc map[string]any, docID string) error {
		ids = append(ids, docID)
		return nil
	})
	if err != nil || len(ids) != 2 || ids[0] != "0001" || ids[1] != "0002" {
		t.Fatalf("NDJSON stream failed: ids=%v err=%v", ids, err)
	}

	// Auto-detect JSON array with UTF-8 BOM
	arrInput := append([]byte{0xEF, 0xBB, 0xBF}, []byte(`[{"_id":"a1","x":1},{"_id":"a2","x":2}]`)...)
	ids = nil
	if err := StreamDocuments(bytes.NewReader(arrInput), "auto", Options{MaxDocumentBytes: 1024}, func(_ map[string]any, docID string) error {
		ids = append(ids, docID)
		return nil
	}); err != nil || len(ids) != 2 || ids[0] != "a1" || ids[1] != "a2" {
		t.Fatalf("JSON-array auto-detect stream failed: ids=%v err=%v", ids, err)
	}

	// Anti-OOM JSON Bomb guard: single line without newline > MaxDocumentBytes must fail immediately
	giantLine := `{"_id":"bomb","blob":"` + strings.Repeat("A", 4096) + `"}`
	err = StreamDocuments(strings.NewReader(giantLine), "ndjson", Options{MaxDocumentBytes: 512}, func(_ map[string]any, _ string) error {
		return nil
	})
	if err == nil {
		t.Fatal("expected ErrDocumentTooLarge on oversized NDJSON line")
	}
}

func mustDecodeRawMap(t *testing.T, s string) map[string]any {
	t.Helper()
	doc, _, err := ParseDocumentBytes([]byte(s), Options{})
	if err != nil {
		t.Fatalf("ParseDocumentBytes: %v", err)
	}
	return doc
}
