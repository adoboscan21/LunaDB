package extjson

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

const (
	// DefaultMaxDocumentBytes caps a single NDJSON line / JSON document at 16 MiB against JSON bombs.
	DefaultMaxDocumentBytes = 16 << 20
	// HardMaxDocumentBytes matches LunaDB protocol MaxBytesLen (64 MiB).
	HardMaxDocumentBytes = 64 << 20
)

var (
	ErrDocumentTooLarge = errors.New("extjson: document exceeds maximum allowed byte size")
	ErrNonFiniteNumber  = errors.New("extjson: non-finite float (NaN/Infinity) rejected")
	ErrInvalidDocument  = errors.New("extjson: top-level JSON document must be an object")
)

// Options configures Extended JSON v2 normalization and streaming limits.
type Options struct {
	MaxDocumentBytes int
	RejectNonFinite  bool
	AutoGenerateID   bool
}

func (o Options) maxBytes() int {
	if o.MaxDocumentBytes <= 0 {
		return DefaultMaxDocumentBytes
	}
	if o.MaxDocumentBytes > HardMaxDocumentBytes {
		return HardMaxDocumentBytes
	}
	return o.MaxDocumentBytes
}

// ParseDocumentBytes decodes a single JSON / MongoDB Extended JSON v2 object into a normalized Go map
// ready for bson.Marshal (preserving int64 > 2^53, primitive.DateTime, primitive.Binary, etc.) and extracts/assigns string _id.
func ParseDocumentBytes(raw []byte, opts Options) (map[string]any, string, error) {
	if len(raw) > opts.maxBytes() {
		return nil, "", fmt.Errorf("%w (%d > %d bytes)", ErrDocumentTooLarge, len(raw), opts.maxBytes())
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var top any
	if err := dec.Decode(&top); err != nil {
		return nil, "", err
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, "", errors.New("extjson: unexpected trailing data after JSON document")
	}
	obj, ok := top.(map[string]any)
	if !ok {
		return nil, "", ErrInvalidDocument
	}
	return NormalizeDocumentMap(obj, opts)
}

// NormalizeDocumentMap normalizes a decoded JSON object (with json.Number preserved) recursively.
func NormalizeDocumentMap(obj map[string]any, opts Options) (map[string]any, string, error) {
	normAny, err := NormalizeValue(obj, opts)
	if err != nil {
		return nil, "", err
	}
	normMap, ok := normAny.(map[string]any)
	if !ok {
		return nil, "", ErrInvalidDocument
	}

	var docID string
	if rawID, hasID := normMap["_id"]; hasID && rawID != nil {
		switch v := rawID.(type) {
		case string:
			docID = strings.TrimSpace(v)
		case int32:
			docID = strconv.FormatInt(int64(v), 10)
		case int64:
			docID = strconv.FormatInt(v, 10)
		case float64:
			const (
				minInt64Float = -9223372036854775808.0 // -2^63 exact in float64
				maxInt64Float = 9223372036854775808.0  // +2^63 exact in float64 (exclusive)
			)
			if !math.IsNaN(v) && !math.IsInf(v, 0) && v == math.Trunc(v) && v >= minInt64Float && v < maxInt64Float {
				docID = strconv.FormatInt(int64(v), 10)
			} else {
				docID = strconv.FormatFloat(v, 'f', -1, 64)
			}
		default:
			docID = fmt.Sprint(v)
		}
	}
	if docID == "" && opts.AutoGenerateID {
		docID = uuid.New().String()
	}
	if docID != "" {
		normMap["_id"] = docID
	}
	return normMap, docID, nil
}

// NormalizeValue recursively converts MongoDB Extended JSON v2 canonical/relaxed wrappers and json.Number values
// into native BSON-compatible Go types.
func NormalizeValue(v any, opts Options) (any, error) {
	switch x := v.(type) {
	case json.Number:
		return parseJSONNumber(x, opts.RejectNonFinite)
	case float64:
		if opts.RejectNonFinite && (math.IsNaN(x) || math.IsInf(x, 0)) {
			return nil, ErrNonFiniteNumber
		}
		return x, nil
	case []any:
		out := make([]any, len(x))
		for i, elem := range x {
			nv, err := NormalizeValue(elem, opts)
			if err != nil {
				return nil, err
			}
			out[i] = nv
		}
		return out, nil
	case map[string]any:
		if converted, matched, err := tryConvertExtJSONWrapper(x, opts); matched || err != nil {
			return converted, err
		}
		out := make(map[string]any, len(x))
		for k, val := range x {
			nv, err := NormalizeValue(val, opts)
			if err != nil {
				return nil, err
			}
			out[k] = nv
		}
		return out, nil
	default:
		return v, nil
	}
}

func parseJSONNumber(n json.Number, rejectNonFinite bool) (any, error) {
	s := n.String()
	if !strings.ContainsAny(s, ".eE") {
		if i64, err := strconv.ParseInt(s, 10, 64); err == nil {
			return i64, nil
		}
	}
	f64, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return nil, fmt.Errorf("extjson: invalid number %q: %w", s, err)
	}
	if rejectNonFinite && (math.IsNaN(f64) || math.IsInf(f64, 0)) {
		return nil, ErrNonFiniteNumber
	}
	return f64, nil
}

func tryConvertExtJSONWrapper(m map[string]any, opts Options) (any, bool, error) {
	switch len(m) {
	case 1:
		if rawOID, ok := m["$oid"]; ok {
			s, okS := rawOID.(string)
			if !okS {
				return nil, true, errors.New("extjson: $oid must be a string")
			}
			return s, true, nil
		}
		if rawUUID, ok := m["$uuid"]; ok {
			s, okS := rawUUID.(string)
			if !okS {
				return nil, true, errors.New("extjson: $uuid must be a string")
			}
			return s, true, nil
		}
		if rawInt, ok := m["$numberInt"]; ok {
			i64, err := coerceInt64Value(rawInt)
			if err != nil || i64 < math.MinInt32 || i64 > math.MaxInt32 {
				return nil, true, fmt.Errorf("extjson: invalid $numberInt %v", rawInt)
			}
			return int32(i64), true, nil
		}
		if rawLong, ok := m["$numberLong"]; ok {
			i64, err := coerceInt64Value(rawLong)
			if err != nil {
				return nil, true, fmt.Errorf("extjson: invalid $numberLong %v: %w", rawLong, err)
			}
			return i64, true, nil
		}
		if rawDbl, ok := m["$numberDouble"]; ok {
			f64, err := coerceFloat64Value(rawDbl)
			if err != nil {
				return nil, true, fmt.Errorf("extjson: invalid $numberDouble %v: %w", rawDbl, err)
			}
			if opts.RejectNonFinite && (math.IsNaN(f64) || math.IsInf(f64, 0)) {
				return nil, true, ErrNonFiniteNumber
			}
			return f64, true, nil
		}
		if rawDec, ok := m["$numberDecimal"]; ok {
			f64, err := coerceFloat64Value(rawDec)
			if err != nil {
				if s, okS := rawDec.(string); okS {
					return s, true, nil
				}
				return nil, true, fmt.Errorf("extjson: invalid $numberDecimal %v: %w", rawDec, err)
			}
			if opts.RejectNonFinite && (math.IsNaN(f64) || math.IsInf(f64, 0)) {
				return nil, true, ErrNonFiniteNumber
			}
			return f64, true, nil
		}
		if rawDate, ok := m["$date"]; ok {
			dt, err := parseExtDate(rawDate)
			if err != nil {
				return nil, true, err
			}
			return dt, true, nil
		}
		if rawBin, ok := m["$binary"]; ok {
			binMap, okM := rawBin.(map[string]any)
			if !okM {
				return nil, true, errors.New("extjson: $binary must be an object with base64 and subType")
			}
			bin, err := parseExtBinaryMap(binMap)
			if err != nil {
				return nil, true, err
			}
			return bin, true, nil
		}
		if rawRE, ok := m["$regularExpression"]; ok {
			reMap, okM := rawRE.(map[string]any)
			if !okM {
				return nil, true, errors.New("extjson: $regularExpression must be an object")
			}
			pat, _ := reMap["pattern"].(string)
			opt, _ := reMap["options"].(string)
			return primitive.Regex{Pattern: pat, Options: opt}, true, nil
		}
		if rawTS, ok := m["$timestamp"]; ok {
			tsMap, okM := rawTS.(map[string]any)
			if !okM {
				return nil, true, errors.New("extjson: $timestamp must be an object")
			}
			tVal, err1 := coerceInt64Value(tsMap["t"])
			iVal, err2 := coerceInt64Value(tsMap["i"])
			if err1 != nil || err2 != nil || tVal < 0 || tVal > math.MaxUint32 || iVal < 0 || iVal > math.MaxUint32 {
				return nil, true, errors.New("extjson: invalid $timestamp fields")
			}
			return primitive.Timestamp{T: uint32(tVal), I: uint32(iVal)}, true, nil
		}
		if _, ok := m["$minKey"]; ok {
			return primitive.MinKey{}, true, nil
		}
		if _, ok := m["$maxKey"]; ok {
			return primitive.MaxKey{}, true, nil
		}
	}
	return nil, false, nil
}

func coerceInt64Value(v any) (int64, error) {
	switch x := v.(type) {
	case string:
		return strconv.ParseInt(strings.TrimSpace(x), 10, 64)
	case json.Number:
		return strconv.ParseInt(x.String(), 10, 64)
	case int64:
		return x, nil
	case int:
		return int64(x), nil
	case float64:
		return int64(x), nil
	default:
		return 0, fmt.Errorf("unsupported integer value %T", v)
	}
}

func coerceFloat64Value(v any) (float64, error) {
	switch x := v.(type) {
	case string:
		s := strings.TrimSpace(x)
		switch s {
		case "Infinity", "+Infinity":
			return math.Inf(1), nil
		case "-Infinity":
			return math.Inf(-1), nil
		case "NaN":
			return math.NaN(), nil
		}
		return strconv.ParseFloat(s, 64)
	case json.Number:
		return strconv.ParseFloat(x.String(), 64)
	case float64:
		return x, nil
	case int64:
		return float64(x), nil
	default:
		return 0, fmt.Errorf("unsupported float value %T", v)
	}
}

func parseExtDate(v any) (primitive.DateTime, error) {
	switch x := v.(type) {
	case string:
		s := strings.TrimSpace(x)
		if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
			return primitive.NewDateTimeFromTime(t.UTC()), nil
		}
		if ms, err := strconv.ParseInt(s, 10, 64); err == nil {
			return primitive.DateTime(ms), nil
		}
		return 0, fmt.Errorf("extjson: invalid $date string %q", x)
	case json.Number:
		ms, err := strconv.ParseInt(x.String(), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("extjson: invalid $date number %q: %w", x.String(), err)
		}
		return primitive.DateTime(ms), nil
	case float64:
		return primitive.DateTime(int64(x)), nil
	case int64:
		return primitive.DateTime(x), nil
	case map[string]any:
		if nl, ok := x["$numberLong"]; ok {
			ms, err := coerceInt64Value(nl)
			if err != nil {
				return 0, fmt.Errorf("extjson: invalid $date.$numberLong: %w", err)
			}
			return primitive.DateTime(ms), nil
		}
	}
	return 0, fmt.Errorf("extjson: unsupported $date value %T", v)
}

func parseExtBinaryMap(m map[string]any) (primitive.Binary, error) {
	b64Str, ok := m["base64"].(string)
	if !ok {
		return primitive.Binary{}, errors.New("extjson: $binary.base64 must be a string")
	}
	subStr, _ := m["subType"].(string)
	if subStr == "" {
		subStr = "00"
	}
	return decodeBinaryFields(b64Str, subStr)
}

func decodeBinaryFields(b64Str, subTypeHex string) (primitive.Binary, error) {
	raw, err := base64.StdEncoding.DecodeString(b64Str)
	if err != nil {
		return primitive.Binary{}, fmt.Errorf("extjson: invalid $binary base64: %w", err)
	}
	subClean := strings.TrimPrefix(strings.TrimPrefix(strings.TrimSpace(subTypeHex), "0x"), "0X")
	if len(subClean) == 1 {
		subClean = "0" + subClean
	}
	var subByte byte
	if subClean != "" {
		sb, hErr := hex.DecodeString(subClean)
		if hErr != nil || len(sb) != 1 {
			return primitive.Binary{}, fmt.Errorf("extjson: invalid $binary subType %q", subTypeHex)
		}
		subByte = sb[0]
	}
	return primitive.Binary{Subtype: subByte, Data: raw}, nil
}

// MarshalNormalizedBSON parses/normalizes an Extended JSON document and encodes it directly into BSON bytes.
func MarshalNormalizedBSON(doc map[string]any, opts Options) ([]byte, string, error) {
	normMap, docID, err := NormalizeDocumentMap(doc, opts)
	if err != nil {
		return nil, "", err
	}
	raw, err := bson.Marshal(normMap)
	if err != nil {
		return nil, "", err
	}
	return raw, docID, nil
}

// StreamDocuments streams arbitrarily large (50+ GB) NDJSON, mongoexport Extended JSON, or JSON-array files
// in O(1) bounded memory, enforcing opts.MaxDocumentBytes (default 16 MiB) per individual document to prevent OOM.
func StreamDocuments(r io.Reader, format string, opts Options, onDoc func(doc map[string]any, docID string) error) error {
	maxBytes := opts.maxBytes()
	br := bufio.NewReaderSize(r, 64<<10)

	// Peek first non-whitespace byte to auto-detect JSON array ('[') vs line-delimited NDJSON ('{').
	mode := strings.ToLower(strings.TrimSpace(format))
	firstByte, peekErr := peekFirstNonSpace(br)
	if errors.Is(peekErr, io.EOF) {
		return nil
	}
	if peekErr != nil {
		return peekErr
	}

	if mode == "json-array" || (mode != "ndjson" && firstByte == '[') {
		return streamJSONArray(br, maxBytes, opts, onDoc)
	}
	return streamNDJSONLines(br, maxBytes, opts, onDoc)
}

func peekFirstNonSpace(br *bufio.Reader) (byte, error) {
	for {
		b, err := br.ReadByte()
		if err != nil {
			return 0, err
		}
		switch b {
		case ' ', '\t', '\r', '\n':
			continue
		case 0xEF:
			// Strip optional UTF-8 BOM (EF BB BF)
			if next2, pErr := br.Peek(2); pErr == nil && len(next2) == 2 && next2[0] == 0xBB && next2[1] == 0xBF {
				_, _ = br.Discard(2)
				continue
			}
			_ = br.UnreadByte()
			return b, nil
		default:
			_ = br.UnreadByte()
			return b, nil
		}
	}
}

func streamNDJSONLines(br *bufio.Reader, maxBytes int, opts Options, onDoc func(doc map[string]any, docID string) error) error {
	var lineBuf []byte
	lineNum := 0
	for {
		lineBuf = lineBuf[:0]
		eof := false
		for {
			frag, isPrefix, err := br.ReadLine()
			if err != nil {
				if errors.Is(err, io.EOF) {
					eof = true
					break
				}
				return err
			}
			if len(lineBuf)+len(frag) > maxBytes {
				return fmt.Errorf("%w at line %d (limit %d bytes)", ErrDocumentTooLarge, lineNum+1, maxBytes)
			}
			lineBuf = append(lineBuf, frag...)
			if !isPrefix {
				break
			}
		}
		lineNum++
		trimmed := bytes.TrimSpace(lineBuf)
		if len(trimmed) > 0 {
			doc, docID, pErr := ParseDocumentBytes(trimmed, opts)
			if pErr != nil {
				return fmt.Errorf("line %d: %w", lineNum, pErr)
			}
			if err := onDoc(doc, docID); err != nil {
				return err
			}
		}
		if eof {
			return nil
		}
	}
}

func streamJSONArray(br *bufio.Reader, maxBytes int, opts Options, onDoc func(doc map[string]any, docID string) error) error {
	first, err := readNextNonSpaceByte(br)
	if err != nil {
		return err
	}
	if first != '[' {
		return errors.New("extjson: expected '[' at start of json-array")
	}

	var elemBuf []byte
	idx := 0
	expectElem := false
	for {
		b, err := readNextNonSpaceByte(br)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return errors.New("extjson: expected closing ']' at end of json-array")
			}
			return err
		}
		if b == ']' {
			if expectElem {
				return errors.New("extjson: trailing comma before ']' in json-array")
			}
			return nil
		}
		if idx > 0 && !expectElem {
			if b != ',' {
				return errors.New("extjson: expected ',' or ']' in json-array")
			}
			expectElem = true
			continue
		}
		if err := br.UnreadByte(); err != nil {
			return err
		}
		expectElem = false
		idx++
		elemBuf, err = readBoundedJSONValue(br, elemBuf[:0], maxBytes)
		if err != nil {
			if errors.Is(err, ErrDocumentTooLarge) {
				return fmt.Errorf("%w at array element %d (limit %d bytes)", ErrDocumentTooLarge, idx, maxBytes)
			}
			return fmt.Errorf("array element %d: %w", idx, err)
		}
		doc, docID, pErr := ParseDocumentBytes(elemBuf, opts)
		if pErr != nil {
			return fmt.Errorf("array element %d: %w", idx, pErr)
		}
		if err := onDoc(doc, docID); err != nil {
			return err
		}
	}
}

func readNextNonSpaceByte(br *bufio.Reader) (byte, error) {
	for {
		b, err := br.ReadByte()
		if err != nil {
			return 0, err
		}
		switch b {
		case ' ', '\t', '\r', '\n':
			continue
		default:
			return b, nil
		}
	}
}

func readBoundedJSONValue(br *bufio.Reader, dst []byte, maxBytes int) ([]byte, error) {
	appendBounded := func(b byte) error {
		if len(dst) >= maxBytes {
			return ErrDocumentTooLarge
		}
		dst = append(dst, b)
		return nil
	}
	first, err := br.ReadByte()
	if err != nil {
		return dst, err
	}
	if first == ',' || first == ']' {
		return dst, fmt.Errorf("unexpected '%c'", first)
	}
	if err := appendBounded(first); err != nil {
		return dst, err
	}

	switch first {
	case '{', '[':
		depth := 1
		inString := false
		escaped := false
		for depth > 0 {
			b, err := br.ReadByte()
			if err != nil {
				return dst, err
			}
			if err := appendBounded(b); err != nil {
				return dst, err
			}
			if inString {
				if escaped {
					escaped = false
				} else if b == '\\' {
					escaped = true
				} else if b == '"' {
					inString = false
				}
				continue
			}
			switch b {
			case '"':
				inString = true
			case '{', '[':
				depth++
			case '}', ']':
				depth--
			}
		}
		return dst, nil

	case '"':
		escaped := false
		for {
			b, err := br.ReadByte()
			if err != nil {
				return dst, err
			}
			if err := appendBounded(b); err != nil {
				return dst, err
			}
			if escaped {
				escaped = false
			} else if b == '\\' {
				escaped = true
			} else if b == '"' {
				return dst, nil
			}
		}

	default:
		for {
			b, err := br.ReadByte()
			if errors.Is(err, io.EOF) {
				return dst, nil
			}
			if err != nil {
				return dst, err
			}
			if b == ' ' || b == '\t' || b == '\r' || b == '\n' || b == ',' || b == ']' {
				_ = br.UnreadByte()
				return dst, nil
			}
			if err := appendBounded(b); err != nil {
				return dst, err
			}
		}
	}
}
