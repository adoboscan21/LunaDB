package store

import (
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsontype"
)

const (
	// DefaultMaxDecompressedSize define el límite por defecto (64 MB) contra bombas de descompresión.
	DefaultMaxDecompressedSize int64 = 64 * 1024 * 1024
)

var (
	ErrEngineClosed         = errors.New("disk engine is closed")
	ErrKeyExists            = errors.New("key already exists")
	ErrKeyNotFound          = errors.New("key does not exist")
	ErrMVCCConflict         = errors.New("mvcc version conflict")
	ErrDecompressedTooLarge = errors.New("decompressed record exceeds maximum allowed size")
	ErrInvalidKey           = errors.New("invalid or oversized key")
	ErrInvalidCollection    = errors.New("invalid collection name")
	ErrInvalidIndexField    = errors.New("invalid index field name")
	ErrInvalidBackup        = errors.New("invalid or corrupted backup file")
	ErrWriteFenced          = errors.New("disk engine is write-fenced after unrecoverable 2PC phase-2 failure; restart required for WAL recovery")
)

var maxDecompressedSize int64 = DefaultMaxDecompressedSize

// SetMaxDecompressedSize ajusta de forma atómica el tamaño máximo permitido al descomprimir un registro.
func SetMaxDecompressedSize(limit int64) {
	if limit <= 0 {
		limit = DefaultMaxDecompressedSize
	}
	atomic.StoreInt64(&maxDecompressedSize, limit)
}

// GetMaxDecompressedSize obtiene el límite actual de descompresión.
func GetMaxDecompressedSize() int64 {
	limit := atomic.LoadInt64(&maxDecompressedSize)
	if limit <= 0 {
		return DefaultMaxDecompressedSize
	}
	return limit
}

// ItemRecord es la estructura que serializaremos en el disco (bbolt).
// Usamos tags cortos de BSON para ahorrar espacio en disco.
type ItemRecord struct {
	Value           []byte    `bson:"v"`
	CreatedAt       time.Time `bson:"c"`
	Version         uint64    `bson:"ver"`
	CompressionType byte      `bson:"comp,omitempty"` // 0: sin compresión, 1: zlib
}

func compressBytes(data []byte) ([]byte, error) {
	var b bytes.Buffer
	w := zlib.NewWriter(&b)
	if _, err := w.Write(data); err != nil {
		_ = w.Close()
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}

func decompressBytes(data []byte) ([]byte, error) {
	b := bytes.NewReader(data)
	r, err := zlib.NewReader(b)
	if err != nil {
		return nil, err
	}

	limit := GetMaxDecompressedSize()
	limited := io.LimitReader(r, limit+1)
	var out bytes.Buffer
	n, copyErr := io.Copy(&out, limited)
	closeErr := r.Close()
	if copyErr != nil {
		return nil, copyErr
	}
	if n > limit {
		return nil, fmt.Errorf("%w: limit is %d bytes", ErrDecompressedTooLarge, limit)
	}
	if closeErr != nil {
		return nil, closeErr
	}
	return out.Bytes(), nil
}

// MarshalRecord serializa un ItemRecord, comprimiendo el valor solo si supera 512 bytes
// y el resultado comprimido es estrictamente menor que el original.
func MarshalRecord(rec ItemRecord) ([]byte, error) {
	rec.CompressionType = 0
	if len(rec.Value) > 512 {
		compressed, err := compressBytes(rec.Value)
		if err != nil {
			return nil, fmt.Errorf("failed to compress record: %w", err)
		}
		if len(compressed) < len(rec.Value) {
			rec.Value = compressed
			rec.CompressionType = 1
		}
	}
	encoded, err := bson.Marshal(rec)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal record: %w", err)
	}
	return encoded, nil
}

// UnmarshalRecord deserializa los bytes a un ItemRecord y los descomprime si CompressionType == 1.
func UnmarshalRecord(data []byte, rec *ItemRecord) error {
	*rec = ItemRecord{}
	if err := bson.Unmarshal(data, rec); err != nil {
		return fmt.Errorf("failed to unmarshal record: %w", err)
	}
	switch rec.CompressionType {
	case 0:
		return nil
	case 1:
		decompressed, err := decompressBytes(rec.Value)
		if err != nil {
			return err
		}
		rec.Value = decompressed
		return nil
	default:
		return fmt.Errorf("unsupported record compression type: %d", rec.CompressionType)
	}
}

// UnmarshalRecordValue extrae el payload BSON del documento almacenado en ItemRecord sin reflexión,
// devolviendo siempre una copia segura e independiente de mmap (y descomprimiendo si comp == 1).
func UnmarshalRecordValue(data []byte) ([]byte, error) {
	if len(data) < 5 {
		return nil, errors.New("truncated record BSON")
	}
	docLen := int(int32(binary.LittleEndian.Uint32(data[:4])))
	if docLen != len(data) || data[docLen-1] != 0x00 {
		return nil, errors.New("corrupted record BSON envelope")
	}

	var valSlice []byte
	var compType int32
	pos := 4
	end := docLen - 1

	for pos < end {
		t := bsontype.Type(data[pos])
		pos++

		// Leer nombre del campo terminado en 0x00.
		nulRel := bytes.IndexByte(data[pos:end], 0x00)
		if nulRel < 0 {
			return nil, errors.New("corrupted record field name")
		}
		keyStart := pos
		keyEnd := pos + nulRel
		pos = keyEnd + 1

		switch t {
		case bsontype.Binary:
			if pos+5 > end {
				return nil, errors.New("truncated binary field in record")
			}
			binLen := int(int32(binary.LittleEndian.Uint32(data[pos : pos+4])))
			pos += 5 // length (4) + subtype (1)
			if binLen < 0 || pos+binLen > end {
				return nil, errors.New("invalid binary length in record")
			}
			if keyEnd-keyStart == 1 && data[keyStart] == 'v' {
				valSlice = data[pos : pos+binLen]
			}
			pos += binLen

		case bsontype.DateTime, bsontype.Int64, bsontype.Double, bsontype.Timestamp:
			if pos+8 > end {
				return nil, errors.New("truncated 64-bit field in record")
			}
			if keyEnd-keyStart == 4 && string(data[keyStart:keyEnd]) == "comp" && t == bsontype.Int64 {
				compType = int32(binary.LittleEndian.Uint64(data[pos : pos+8]))
			}
			pos += 8

		case bsontype.Int32:
			if pos+4 > end {
				return nil, errors.New("truncated int32 field in record")
			}
			if keyEnd-keyStart == 4 && string(data[keyStart:keyEnd]) == "comp" {
				compType = int32(binary.LittleEndian.Uint32(data[pos : pos+4]))
			}
			pos += 4

		case bsontype.Boolean:
			if pos+1 > end {
				return nil, errors.New("truncated bool field in record")
			}
			pos++

		case bsontype.Null, bsontype.Undefined:
			// 0 bytes

		default:
			// Fallback seguro al decodificador BSON completo ante cualquier tipo inesperado.
			var rec ItemRecord
			if err := UnmarshalRecord(data, &rec); err != nil {
				return nil, err
			}
			out := make([]byte, len(rec.Value))
			copy(out, rec.Value)
			return out, nil
		}
	}

	switch compType {
	case 0:
		out := make([]byte, len(valSlice))
		copy(out, valSlice)
		return out, nil
	case 1:
		return decompressBytes(valSlice)
	default:
		return nil, fmt.Errorf("unsupported record compression type: %d", compType)
	}
}

// DataStore define el contrato de almacenamiento particionado e indexado en disco.
type DataStore interface {
	Set(key string, value []byte) error
	Insert(key string, value []byte) error
	SetMany(items map[string][]byte) (int, int, error)
	Get(key string) ([]byte, bool)
	GetMany(keys []string) map[string][]byte
	Delete(key string) error
	DeleteMany(keys []string) (int, error)
	StreamAll(callback func(key string, value []byte) bool)
	StreamAllParallel(callback func(key string, value []byte) bool)
	CreateIndex(field string) error
	DeleteIndex(field string) error
	DropIndex(field string) error
	ListIndexes() []string
	HasIndex(field string) bool
	Lookup(field string, value any) ([]string, bool)
	LookupCapped(field string, value any, maxKeys int) ([]string, bool, bool)
	LookupRange(field string, low, high any, lowInclusive, highInclusive bool) ([]string, bool)
	LookupPrefixCI(field string, prefix string) ([]string, bool)
	LookupPrefixCICapped(field string, prefix string, maxKeys int) ([]string, bool, bool)
	StreamByIndex(field string, descending bool, callback func(key string) bool) bool
	StreamByIndexRange(field string, low, high any, lowInclusive, highInclusive bool, descending bool, callback func(key string) bool) bool
	Update(key string, newValue []byte) error
	Patch(key string, patchFn func(existing []byte) ([]byte, error)) ([]byte, error)
	UpdateMany(patches map[string][]byte) (int, []string, error)
	GetDistinctValues(field string) ([]any, bool)
	GetGroupedCount(field string) (map[any]int, bool)
	IndexCount(field string, value any) int
	IndexRangeCount(field string, low, high any, lowInclusive, highInclusive bool) int
	IndexPrefixCICount(field string, prefix string) int
}
