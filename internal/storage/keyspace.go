package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"strings"
	"time"
	"unicode"

	"go.mongodb.org/mongo-driver/bson/primitive"
)

// Strict canonical BSON type tags in ascending order:
// Null (0) < Number (1) < String (2) < Bool (3) < DateTime (4).
// DESC encoding applies bitwise NOT (^b) to every byte, producing disjoint tags:
// DateTime (0xFB) < Bool (0xFC) < String (0xFD) < Number (0xFE) < Null (0xFF).
const (
	IdxTypeNull     byte = 0x00 // ASC: [0x00][0x00] (2B)
	IdxTypeNumber   byte = 0x01 // ASC: [0x01][8B float64][8B exact delta][0x00] (18B)
	IdxTypeString   byte = 0x02 // ASC: [0x02][escaped UTF-8][0x00] (var)
	IdxTypeBool     byte = 0x03 // ASC: [0x03][0x00|0x01][0x00] (3B)
	IdxTypeDateTime byte = 0x04 // ASC: [0x04][8B signed UnixMilli][0x00] (10B)

	IdxTypeNullDesc     byte = ^IdxTypeNull     // 0xFF
	IdxTypeNumberDesc   byte = ^IdxTypeNumber   // 0xFE
	IdxTypeStringDesc   byte = ^IdxTypeString   // 0xFD
	IdxTypeBoolDesc     byte = ^IdxTypeBool     // 0xFC
	IdxTypeDateTimeDesc byte = ^IdxTypeDateTime // 0xFB

	signBitMask   uint64 = 0x8000000000000000
	twoPow63F64          = 9223372036854775808.0 // exact +2^63 in IEEE-754 float64
	MaxKeySize           = 32768
	RecordMagicV2 byte   = 0x02
	RecordHdrSize        = 22 // [Magic 1B][Flags 1B][CreatedAtNano 8B][CommitSeq 8B][CRC32C 4B]
)

var castagnoliTable = crc32.MakeTable(crc32.Castagnoli)

// IndexNullType marks an explicit null or missing field in secondary indexes.
type IndexNullType struct{}

var indexNullVal = IndexNullType{}

// IndexNull returns the typed sentinel used for indexing/querying null or absent fields.
func IndexNull() any {
	return indexNullVal
}

// IsIndexNull reports whether v is the IndexNull sentinel or nil.
func IsIndexNull(v any) bool {
	if v == nil {
		return true
	}
	_, ok := v.(IndexNullType)
	return ok
}

// ChecksumCRC32C computes hardware-accelerated Castagnoli CRC32C.
func ChecksumCRC32C(data []byte) uint32 {
	return crc32.Checksum(data, castagnoliTable)
}

// ChecksumCRC32CChain computes Castagnoli CRC32C across multiple slices without concatenating/allocating.
func ChecksumCRC32CChain(parts ...[]byte) uint32 {
	var crc uint32
	for _, p := range parts {
		if len(p) > 0 {
			crc = crc32.Update(crc, castagnoliTable, p)
		}
	}
	return crc
}

// =========================================================================
// KEYSPACE ENCODING HELPERS
// =========================================================================

// EncodeDocKey builds [0x01][colID 4B BE][docID].
func EncodeDocKey(colID uint32, docID string) []byte {
	buf := make([]byte, 5+len(docID))
	buf[0] = NSData
	binary.BigEndian.PutUint32(buf[1:5], colID)
	copy(buf[5:], docID)
	return buf
}

// EncodeDocKeyInto writes [0x01][colID 4B BE][docID] into dst[:0] to avoid heap allocation.
func EncodeDocKeyInto(dst []byte, colID uint32, docID string) []byte {
	needed := 5 + len(docID)
	if cap(dst) < needed {
		dst = make([]byte, needed)
	} else {
		dst = dst[:needed]
	}
	dst[0] = NSData
	binary.BigEndian.PutUint32(dst[1:5], colID)
	copy(dst[5:], docID)
	return dst
}

// ValidDocKey checks whether key is a valid 0x01 document key without allocating a docID string.
func ValidDocKey(key []byte) bool {
	return len(key) >= 6 && key[0] == NSData
}

// DecodeDocKey extracts (colID, docID, ok) from a 0x01 document key.
func DecodeDocKey(key []byte) (uint32, string, bool) {
	if len(key) < 6 || key[0] != NSData {
		return 0, "", false
	}
	return binary.BigEndian.Uint32(key[1:5]), string(key[5:]), true
}

// CollectionDataRange returns [start, end) covering all documents in colID.
func CollectionDataRange(colID uint32) (start, end []byte) {
	start = make([]byte, 5)
	start[0] = NSData
	binary.BigEndian.PutUint32(start[1:5], colID)
	end = PrefixUpperBound(start)
	return start, end
}

// EncodeIndexPrefixHeader builds [ns][colID 4B BE][idxID 4B BE] (9 bytes).
func EncodeIndexPrefixHeader(ns byte, colID, idxID uint32) []byte {
	buf := make([]byte, 9)
	buf[0] = ns
	binary.BigEndian.PutUint32(buf[1:5], colID)
	binary.BigEndian.PutUint32(buf[5:9], idxID)
	return buf
}

// IndexRange returns [start, end) covering all entries of (ns, colID, idxID).
func IndexRange(ns byte, colID, idxID uint32) (start, end []byte) {
	start = EncodeIndexPrefixHeader(ns, colID, idxID)
	end = PrefixUpperBound(start)
	return start, end
}

// CollectionIndexRange returns [start, end) covering all indexes of colID in namespace ns (NSIndex or NSIndexCI).
func CollectionIndexRange(ns byte, colID uint32) (start, end []byte) {
	start = make([]byte, 5)
	start[0] = ns
	binary.BigEndian.PutUint32(start[1:5], colID)
	end = PrefixUpperBound(start)
	return start, end
}

// EncodeMetaKey builds [0x04][subTag][suffix].
func EncodeMetaKey(subTag byte, suffix []byte) []byte {
	buf := make([]byte, 2+len(suffix))
	buf[0] = NSMeta
	buf[1] = subTag
	copy(buf[2:], suffix)
	return buf
}

// MetaSubRange returns [start, end) covering all keys under (NSMeta, subTag).
func MetaSubRange(subTag byte) (start, end []byte) {
	start = []byte{NSMeta, subTag}
	end = PrefixUpperBound(start)
	return start, end
}

// EncodeStatsKey builds [0x04]['s'][colID 4B BE][idxID 4B BE].
func EncodeStatsKey(colID, idxID uint32) []byte {
	buf := make([]byte, 10)
	buf[0] = NSMeta
	buf[1] = MetaStats
	binary.BigEndian.PutUint32(buf[2:6], colID)
	binary.BigEndian.PutUint32(buf[6:10], idxID)
	return buf
}

// DecodeStatsKey extracts (colID, idxID, ok) from a [0x04]['s'][colID 4B BE][idxID 4B BE] metadata key.
func DecodeStatsKey(key []byte) (uint32, uint32, bool) {
	if len(key) != 10 || key[0] != NSMeta || key[1] != MetaStats {
		return 0, 0, false
	}
	return binary.BigEndian.Uint32(key[2:6]), binary.BigEndian.Uint32(key[6:10]), true
}

// EncodeReplKey builds [0x05][lsn 8B BE].
func EncodeReplKey(lsn uint64) []byte {
	buf := make([]byte, 9)
	buf[0] = NSRepl
	binary.BigEndian.PutUint64(buf[1:9], lsn)
	return buf
}

// DecodeReplLSN extracts the LSN from a 0x05 replication log key.
func DecodeReplLSN(key []byte) (uint64, bool) {
	if len(key) != 9 || key[0] != NSRepl {
		return 0, false
	}
	return binary.BigEndian.Uint64(key[1:9]), true
}

// PrefixUpperBound returns the smallest byte slice strictly greater than any key having `prefix` as a prefix.
// Works uniformly for ASC prefixes (ending in 0x00), DESC prefixes (ending in 0xFF with carry), and raw headers.
// Returns nil only if prefix is empty or consists exclusively of 0xFF bytes.
func PrefixUpperBound(prefix []byte) []byte {
	for i := len(prefix) - 1; i >= 0; i-- {
		if prefix[i] < 0xFF {
			out := make([]byte, i+1)
			copy(out, prefix[:i+1])
			out[i]++
			return out
		}
	}
	return nil
}

// =========================================================================
// RECORD ENVELOPE & METADATA CHECKSUM ENCODING
// =========================================================================

// EncodeRecordEnvelope encodes a document into a compact 22-byte header + raw BSON with CRC32C.
func EncodeRecordEnvelope(payload []byte, createdAtNano int64, commitSeq uint64) []byte {
	out := make([]byte, RecordHdrSize+len(payload))
	out[0] = RecordMagicV2
	out[1] = 0x00
	binary.LittleEndian.PutUint64(out[2:10], uint64(createdAtNano))
	binary.LittleEndian.PutUint64(out[10:18], commitSeq)
	binary.LittleEndian.PutUint32(out[18:22], ChecksumCRC32C(payload))
	copy(out[RecordHdrSize:], payload)
	return out
}

// DecodeRecordEnvelopeView verifies RecordMagicV2 and CRC32C in-place and returns a zero-copy
// subslice view of the BSON payload. The returned slice is only valid while raw remains valid
// (e.g., within the current Pebble iterator callback step) and must not be mutated or retained.
func DecodeRecordEnvelopeView(raw []byte) (payloadView []byte, createdAtNano int64, commitSeq uint64, err error) {
	if len(raw) < RecordHdrSize {
		return nil, 0, 0, fmt.Errorf("%w: record too short (%d bytes)", ErrCorruptedData, len(raw))
	}
	if raw[0] != RecordMagicV2 {
		return nil, 0, 0, fmt.Errorf("%w: unsupported record magic 0x%02x", ErrCorruptedData, raw[0])
	}
	createdAtNano = int64(binary.LittleEndian.Uint64(raw[2:10]))
	commitSeq = binary.LittleEndian.Uint64(raw[10:18])
	expectedCRC := binary.LittleEndian.Uint32(raw[18:22])
	body := raw[RecordHdrSize:]
	if actualCRC := ChecksumCRC32C(body); actualCRC != expectedCRC {
		return nil, 0, 0, fmt.Errorf("%w: record CRC32C mismatch (expected 0x%08x, got 0x%08x)", ErrCorruptedData, expectedCRC, actualCRC)
	}
	return body, createdAtNano, commitSeq, nil
}

// DecodeRecordEnvelope verifies CRC32C and extracts a safe independent copy of the BSON payload and metadata.
func DecodeRecordEnvelope(raw []byte) (payload []byte, createdAtNano int64, commitSeq uint64, err error) {
	body, createdAtNano, commitSeq, err := DecodeRecordEnvelopeView(raw)
	if err != nil {
		return nil, 0, 0, err
	}
	out := make([]byte, len(body))
	copy(out, body)
	return out, createdAtNano, commitSeq, nil
}

// DecodeRecordCommitSeq validates the envelope CRC32C and returns only commitSeq without copying payload.
func DecodeRecordCommitSeq(raw []byte) (uint64, error) {
	if len(raw) < RecordHdrSize || raw[0] != RecordMagicV2 {
		return 0, fmt.Errorf("%w: invalid record header", ErrCorruptedData)
	}
	expectedCRC := binary.LittleEndian.Uint32(raw[18:22])
	if actualCRC := ChecksumCRC32C(raw[RecordHdrSize:]); actualCRC != expectedCRC {
		return 0, fmt.Errorf("%w: record CRC32C mismatch", ErrCorruptedData)
	}
	return binary.LittleEndian.Uint64(raw[10:18]), nil
}

// EncodeCheckedBytes wraps arbitrary metadata bytes with [0x01][CRC32C 4B LE][payload].
func EncodeCheckedBytes(payload []byte) []byte {
	out := make([]byte, 5+len(payload))
	out[0] = 0x01
	binary.LittleEndian.PutUint32(out[1:5], ChecksumCRC32C(payload))
	copy(out[5:], payload)
	return out
}

// DecodeCheckedBytes verifies the CRC32C wrapper and returns an owned slice copy.
func DecodeCheckedBytes(raw []byte) ([]byte, error) {
	if len(raw) < 5 || raw[0] != 0x01 {
		return nil, fmt.Errorf("%w: invalid checked metadata envelope", ErrCorruptedData)
	}
	expected := binary.LittleEndian.Uint32(raw[1:5])
	body := raw[5:]
	if actual := ChecksumCRC32C(body); actual != expected {
		return nil, fmt.Errorf("%w: metadata CRC32C mismatch (expected 0x%08x, got 0x%08x)", ErrCorruptedData, expected, actual)
	}
	out := make([]byte, len(body))
	copy(out, body)
	return out, nil
}

// EncodeCoveringValue wraps optional covering projection BSON for non-unique index values.
func EncodeCoveringValue(coveringBSON []byte) []byte {
	if len(coveringBSON) == 0 {
		return nil
	}
	return EncodeCheckedBytes(coveringBSON)
}

// DecodeCoveringValue extracts covering BSON from a non-unique index value (nil if empty).
func DecodeCoveringValue(raw []byte) ([]byte, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	return DecodeCheckedBytes(raw)
}

// EncodeUniqueValue encodes a UNIQUE index value: [0x02][docIDLen 4B LE][docID][hasCovering 1B][covering...].
func EncodeUniqueValue(docID string, coveringBSON []byte) []byte {
	hasCov := byte(0)
	var covWrapped []byte
	if len(coveringBSON) > 0 {
		hasCov = 1
		covWrapped = EncodeCheckedBytes(coveringBSON)
	}
	out := make([]byte, 1+4+len(docID)+1+len(covWrapped))
	out[0] = 0x02
	binary.LittleEndian.PutUint32(out[1:5], uint32(len(docID)))
	copy(out[5:5+len(docID)], docID)
	out[5+len(docID)] = hasCov
	if hasCov == 1 {
		copy(out[6+len(docID):], covWrapped)
	}
	return out
}

// DecodeUniqueValue extracts docID and optional covering BSON from a UNIQUE index value.
func DecodeUniqueValue(raw []byte) (docID string, coveringBSON []byte, err error) {
	if len(raw) < 6 || raw[0] != 0x02 {
		return "", nil, fmt.Errorf("%w: invalid unique index value header", ErrCorruptedData)
	}
	idLen := int(binary.LittleEndian.Uint32(raw[1:5]))
	if 5+idLen+1 > len(raw) {
		return "", nil, fmt.Errorf("%w: truncated unique index docID", ErrCorruptedData)
	}
	docID = string(raw[5 : 5+idLen])
	hasCov := raw[5+idLen]
	if hasCov == 1 {
		cov, decErr := DecodeCheckedBytes(raw[6+idLen:])
		if decErr != nil {
			return "", nil, decErr
		}
		return docID, cov, nil
	}
	return docID, nil, nil
}

// =========================================================================
// STRICT ORDER-PRESERVING SCALAR & COMPOSITE TUPLE ENCODING (ASC / DESC)
// =========================================================================

// EscapeString escapes 0x00 -> 0x01 0x01 and 0x01 -> 0x01 0x02 preserving exact lexicographic order
// and guaranteeing 0x00 never appears in the escaped string body.
func EscapeString(b []byte) []byte {
	res := make([]byte, 0, len(b))
	for _, ch := range b {
		switch ch {
		case 0x00:
			res = append(res, 0x01, 0x01)
		case 0x01:
			res = append(res, 0x01, 0x02)
		default:
			res = append(res, ch)
		}
	}
	return res
}

// UnescapeString reverses EscapeString.
func UnescapeString(b []byte) []byte {
	res := make([]byte, 0, len(b))
	for i := 0; i < len(b); i++ {
		if b[i] == 0x01 && i+1 < len(b) {
			switch b[i+1] {
			case 0x01:
				res = append(res, 0x00)
				i++
			case 0x02:
				res = append(res, 0x01)
				i++
			default:
				res = append(res, b[i])
			}
		} else {
			res = append(res, b[i])
		}
	}
	return res
}

func encodeOrderPreservingFloat64(f float64) uint64 {
	if math.IsNaN(f) {
		return 0
	}
	if f == 0 {
		f = 0
	}
	bits := math.Float64bits(f)
	if math.Signbit(f) {
		return ^bits
	}
	return bits ^ signBitMask
}

func decodeOrderPreservingFloat64(encoded uint64) float64 {
	if encoded == 0 {
		return math.NaN()
	}
	var bits uint64
	if (encoded & signBitMask) != 0 {
		bits = encoded ^ signBitMask
	} else {
		bits = ^encoded
	}
	return math.Float64frombits(bits)
}

func encodeSignedInt64(v int64) uint64 {
	return uint64(v) ^ signBitMask
}

func decodeSignedInt64(encoded uint64) int64 {
	return int64(encoded ^ signBitMask)
}

func encodeInt64Components(i int64) (uint64, uint64, bool) {
	f := float64(i)
	var delta int64
	if f >= twoPow63F64 {
		delta = (i - math.MaxInt64) - 1
	} else {
		approx := int64(f)
		delta = i - approx
	}
	return encodeOrderPreservingFloat64(f), encodeSignedInt64(delta), true
}

func encodeNumberComponents(value any) (uint64, uint64, bool) {
	switch v := value.(type) {
	case int:
		return encodeInt64Components(int64(v))
	case int8:
		return encodeInt64Components(int64(v))
	case int16:
		return encodeInt64Components(int64(v))
	case int32:
		return encodeInt64Components(int64(v))
	case int64:
		return encodeInt64Components(v)
	case uint:
		if uint64(v) <= math.MaxInt64 {
			return encodeInt64Components(int64(v))
		}
		return encodeOrderPreservingFloat64(float64(v)), encodeSignedInt64(0), true
	case uint8:
		return encodeInt64Components(int64(v))
	case uint16:
		return encodeInt64Components(int64(v))
	case uint32:
		return encodeInt64Components(int64(v))
	case uint64:
		if v <= math.MaxInt64 {
			return encodeInt64Components(int64(v))
		}
		return encodeOrderPreservingFloat64(float64(v)), encodeSignedInt64(0), true
	case float32:
		return encodeOrderPreservingFloat64(float64(v)), encodeSignedInt64(0), true
	case float64:
		return encodeOrderPreservingFloat64(v), encodeSignedInt64(0), true
	default:
		return 0, 0, false
	}
}

func invertBytesInPlace(b []byte) {
	for i := range b {
		b[i] = ^b[i]
	}
}

// EncodeScalar encodes a single BSON scalar value into a prefix-free, strictly ordered byte slice.
// When desc == true, every byte (tag, payload, terminator) is bitwise inverted (^b),
// reversing total order cleanly with disjoint tags {0xFB..0xFF}.
func EncodeScalar(value any, desc bool) []byte {
	var raw []byte
	if IsIndexNull(value) {
		raw = []byte{IdxTypeNull, 0x00}
	} else if fBits, dBits, isNum := encodeNumberComponents(value); isNum {
		raw = make([]byte, 18)
		raw[0] = IdxTypeNumber
		binary.BigEndian.PutUint64(raw[1:9], fBits)
		binary.BigEndian.PutUint64(raw[9:17], dBits)
		raw[17] = 0x00
	} else {
		switch v := value.(type) {
		case string:
			escaped := EscapeString([]byte(v))
			raw = make([]byte, 0, 1+len(escaped)+1)
			raw = append(raw, IdxTypeString)
			raw = append(raw, escaped...)
			raw = append(raw, 0x00)
		case bool:
			b := byte(0x00)
			if v {
				b = 0x01
			}
			raw = []byte{IdxTypeBool, b, 0x00}
		case time.Time:
			raw = make([]byte, 10)
			raw[0] = IdxTypeDateTime
			binary.BigEndian.PutUint64(raw[1:9], encodeSignedInt64(v.UTC().UnixMilli()))
			raw[9] = 0x00
		case primitive.DateTime:
			raw = make([]byte, 10)
			raw[0] = IdxTypeDateTime
			binary.BigEndian.PutUint64(raw[1:9], encodeSignedInt64(v.Time().UTC().UnixMilli()))
			raw[9] = 0x00
		default:
			return nil
		}
	}
	if desc {
		invertBytesInPlace(raw)
	}
	return raw
}

// ScalarEncodedLen determines the exact byte length of the next encoded scalar at raw[0:]
// for BOTH ASC (0x00..0x04) and DESC (0xFB..0xFF) encodings without needing index metadata.
func ScalarEncodedLen(raw []byte) (int, bool) {
	if len(raw) == 0 {
		return 0, false
	}
	switch raw[0] {
	case IdxTypeNull, IdxTypeNullDesc:
		if len(raw) >= 2 {
			return 2, true
		}
	case IdxTypeNumber, IdxTypeNumberDesc:
		if len(raw) >= 18 {
			return 18, true
		}
	case IdxTypeBool, IdxTypeBoolDesc:
		if len(raw) >= 3 {
			return 3, true
		}
	case IdxTypeDateTime, IdxTypeDateTimeDesc:
		if len(raw) >= 10 {
			return 10, true
		}
	case IdxTypeString:
		if idx := bytes.IndexByte(raw[1:], 0x00); idx >= 0 {
			return 1 + idx + 1, true
		}
	case IdxTypeStringDesc:
		if idx := bytes.IndexByte(raw[1:], 0xFF); idx >= 0 {
			return 1 + idx + 1, true
		}
	}
	return 0, false
}

// WalkTupleEnd walks `numFields` concatenated encoded scalars starting at buf[0] and returns the byte offset after them.
func WalkTupleEnd(buf []byte, numFields int) (int, bool) {
	pos := 0
	for i := 0; i < numFields; i++ {
		n, ok := ScalarEncodedLen(buf[pos:])
		if !ok {
			return 0, false
		}
		pos += n
	}
	return pos, true
}

// DecodeScalar decodes a single encoded scalar (ASC or DESC) and returns (val, bytesConsumed, ok).
func DecodeScalar(raw []byte) (any, int, bool) {
	n, ok := ScalarEncodedLen(raw)
	if !ok {
		return nil, 0, false
	}
	seg := raw[:n]
	if seg[0] >= IdxTypeDateTimeDesc { // DESC tag in 0xFB..0xFF
		tmp := make([]byte, n)
		for i := 0; i < n; i++ {
			tmp[i] = ^seg[i]
		}
		seg = tmp
	}

	switch seg[0] {
	case IdxTypeNull:
		return nil, n, true
	case IdxTypeNumber:
		fVal := decodeOrderPreservingFloat64(binary.BigEndian.Uint64(seg[1:9]))
		delta := decodeSignedInt64(binary.BigEndian.Uint64(seg[9:17]))
		if delta != 0 && !math.IsNaN(fVal) && !math.IsInf(fVal, 0) {
			if fVal >= twoPow63F64 {
				return (int64(math.MaxInt64) + delta) + 1, n, true
			}
			return int64(fVal) + delta, n, true
		}
		return fVal, n, true
	case IdxTypeString:
		return string(UnescapeString(seg[1 : n-1])), n, true
	case IdxTypeBool:
		return seg[1] != 0x00, n, true
	case IdxTypeDateTime:
		ms := decodeSignedInt64(binary.BigEndian.Uint64(seg[1:9]))
		return time.UnixMilli(ms).UTC(), n, true
	default:
		return nil, 0, false
	}
}

// EncodeCompositeTuple encodes a slice of values with per-field directions (true=DESC, false=ASC).
// Returns (encodedBytes, hasNull, ok).
func EncodeCompositeTuple(vals []any, descFlags []bool) ([]byte, bool, bool) {
	if len(vals) != len(descFlags) || len(vals) == 0 {
		return nil, false, false
	}
	out := make([]byte, 0, len(vals)*18)
	hasNull := false
	for i, v := range vals {
		if IsIndexNull(v) {
			hasNull = true
		}
		enc := EncodeScalar(v, descFlags[i])
		if enc == nil {
			return nil, false, false
		}
		out = append(out, enc...)
	}
	return out, hasNull, true
}

// EncodeStringPrefixRaw encodes an ASC string prefix WITHOUT trailing 0x00 for prefix range scans in NSIndexCI.
func EncodeStringPrefixRaw(s string) []byte {
	escaped := EscapeString([]byte(s))
	res := make([]byte, 1+len(escaped))
	res[0] = IdxTypeString
	copy(res[1:], escaped)
	return res
}

// CanonicalCaseFold maps any UTF-8 string to a deterministic canonical representative under unicode.SimpleFold
// (100% consistent with Go regexp (?i)), using a zero-UTF8-decode fast path for ASCII.
func CanonicalCaseFold(s string) string {
	asciiOnly := true
	needsFold := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 0x80 {
			asciiOnly = false
			break
		}
		if c >= 'A' && c <= 'Z' {
			needsFold = true
		}
	}
	if asciiOnly {
		if !needsFold {
			return s
		}
		buf := make([]byte, len(s))
		for i := 0; i < len(s); i++ {
			c := s[i]
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			buf[i] = c
		}
		return string(buf)
	}
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		b.WriteRune(canonicalFoldRune(r))
	}
	return b.String()
}

func canonicalFoldRune(r rune) rune {
	if r < 0x80 {
		if r >= 'A' && r <= 'Z' {
			return r + ('a' - 'A')
		}
		return r
	}
	best := r
	var asciiLower rune
	for f := unicode.SimpleFold(r); f != r && f != 0; f = unicode.SimpleFold(f) {
		if f >= 'a' && f <= 'z' {
			asciiLower = f
		}
		if f < best {
			best = f
		}
	}
	if asciiLower != 0 {
		return asciiLower
	}
	return best
}

// EncodeCIKey builds a 0x03 case-insensitive index key for a string value.
func EncodeCIKey(colID, idxID uint32, val any, docID string) ([]byte, bool) {
	strVal, ok := val.(string)
	if !ok {
		return nil, false
	}
	folded := EncodeScalar(CanonicalCaseFold(strVal), false)
	key := make([]byte, 9+len(folded)+len(docID))
	key[0] = NSIndexCI
	binary.BigEndian.PutUint32(key[1:5], colID)
	binary.BigEndian.PutUint32(key[5:9], idxID)
	copy(key[9:], folded)
	copy(key[9+len(folded):], docID)
	return key, true
}

// DecodeIndexDocID extracts docID from a 0x02 or 0x03 index key given numFields and whether the index is UNIQUE.
// For non-unique entries (or null-distinct entries in UNIQUE), docID is the trailing key bytes after numFields scalars.
// For UNIQUE entries with no trailing key bytes, docID is extracted from val via DecodeUniqueValue.
func DecodeIndexDocID(key, val []byte, numFields int, isUnique bool) (docID string, coveringBSON []byte, err error) {
	if len(key) < 9 {
		return "", nil, errors.New("storage: truncated index key")
	}
	tupleEnd, ok := WalkTupleEnd(key[9:], numFields)
	if !ok {
		return "", nil, errors.New("storage: corrupted index key tuple")
	}
	tailOffset := 9 + tupleEnd
	if tailOffset < len(key) {
		docID = string(key[tailOffset:])
		if len(val) > 0 {
			cov, decErr := DecodeCoveringValue(val)
			if decErr != nil {
				return "", nil, decErr
			}
			return docID, cov, nil
		}
		return docID, nil, nil
	}
	if isUnique {
		return DecodeUniqueValue(val)
	}
	return "", nil, errors.New("storage: non-unique index key missing trailing docID")
}
