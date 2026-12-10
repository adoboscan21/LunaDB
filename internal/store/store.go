package store

import (
	"bytes"
	"compress/zlib"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/bson"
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
	LookupRange(field string, low, high any, lowInclusive, highInclusive bool) ([]string, bool)
	StreamByIndex(field string, descending bool, callback func(key string) bool) bool
	Update(key string, newValue []byte) error
	Patch(key string, patchFn func(existing []byte) ([]byte, error)) ([]byte, error)
	UpdateMany(patches map[string][]byte) (int, []string, error)
	GetDistinctValues(field string) ([]any, bool)
	GetGroupedCount(field string) (map[any]int, bool)
	IndexCount(field string, value any) int
	IndexRangeCount(field string, low, high any, lowInclusive, highInclusive bool) int
}
