package store

import (
	"errors"
	"fmt"

	"lunadb/internal/storage"
)

const (
	// MaxKeySize is the maximum allowed document key length in bytes (32 KB).
	MaxKeySize = storage.MaxKeySize

	// DefaultMaxTxWriteSetBytes caps uncommitted write buffering inside a single transaction (64 MB).
	DefaultMaxTxWriteSetBytes = 64 * 1024 * 1024

	// DefaultMaxMultikeyElements caps scalar elements indexed per array field to prevent index explosion.
	DefaultMaxMultikeyElements = 10000
)

var (
	ErrEngineClosed       = storage.ErrEngineClosed
	ErrDiskFull           = storage.ErrDiskFull
	ErrIncompatibleFormat = storage.ErrIncompatibleFormat
	ErrCorruptedData      = storage.ErrCorruptedData

	ErrKeyExists         = errors.New("key already exists")
	ErrKeyNotFound       = errors.New("key does not exist")
	ErrMVCCConflict      = errors.New("mvcc write-write conflict: retry transaction")
	ErrUniqueViolation   = errors.New("unique index constraint violation")
	ErrSchemaViolation   = errors.New("collection schema validation failed")
	ErrReadOnlyReplica   = errors.New("node is a read-only replica")
	ErrResourceExhausted = errors.New("resource budget exceeded")
	ErrTimeout           = errors.New("operation timed out")
	ErrInvalidKey        = errors.New("invalid or oversized key")
	ErrInvalidCollection = errors.New("invalid collection name")
	ErrInvalidIndexField = errors.New("invalid index specification")
	ErrInvalidBackup     = errors.New("invalid or corrupted backup archive")
	ErrReadOnlyTx        = errors.New("cannot write inside a read-only transaction")
)

// UniqueViolationError provides structured details when a UNIQUE index rejects a write.
type UniqueViolationError struct {
	Index  string
	Fields []string
}

func (e *UniqueViolationError) Error() string {
	return fmt.Sprintf("%s: duplicate key on unique index '%s' (%v)", ErrUniqueViolation.Error(), e.Index, e.Fields)
}

func (e *UniqueViolationError) Unwrap() error { return ErrUniqueViolation }

// SchemaViolationError provides structured details when a document fails collection schema validation.
type SchemaViolationError struct {
	Field  string
	Rule   string
	Reason string
}

func (e *SchemaViolationError) Error() string {
	return fmt.Sprintf("%s: field '%s' failed rule '%s': %s", ErrSchemaViolation.Error(), e.Field, e.Rule, e.Reason)
}

func (e *SchemaViolationError) Unwrap() error { return ErrSchemaViolation }
