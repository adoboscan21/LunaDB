package store

import (
	"errors"
	"fmt"

	"lunadb/internal/storage"
)

const (
	// MaxKeySize is the maximum allowed document key length in bytes (32 KB).
	MaxKeySize = storage.MaxKeySize

	// DefaultMaxTxWriteSetBytes caps uncommitted write buffering inside a single transaction (32 MiB).
	DefaultMaxTxWriteSetBytes = 32 * 1024 * 1024

	// DefaultMaxMultikeyElements caps scalar elements indexed per array field to prevent index explosion.
	DefaultMaxMultikeyElements = 10000

	// MaxUpdatePathDepth caps dot-notation nesting depth in atomic update operators ($set, $inc, etc.).
	MaxUpdatePathDepth = 16

	// MaxArrayElements caps array growth in $push / $addToSet operations (aligned with DefaultMaxMultikeyElements).
	MaxArrayElements = DefaultMaxMultikeyElements
)

var (
	ErrEngineClosed  = storage.ErrEngineClosed
	ErrDiskFull      = storage.ErrDiskFull
	ErrCorruptedData = storage.ErrCorruptedData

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
	ErrQuotaExceeded     = errors.New("quota exceeded")
	ErrRateLimited       = errors.New("operation rate limit exceeded")
	ErrTenantSuspended   = errors.New("database instance is suspended")
	ErrFencedPrimary         = errors.New("primary lease expired or fenced")
	ErrReplDivergence        = errors.New("replication timeline term or PrevCRC32C divergence detected")
	ErrSyncQuorumUnavailable = errors.New("synchronous replication quorum unavailable")

	// Atomic update operator errors (v2.2+)
	ErrInvalidUpdateOp   = errors.New("invalid atomic update operator or conflicting paths")
	ErrInvalidUpdatePath = errors.New("invalid or non-object intermediate update path")
	ErrTypeMismatch      = errors.New("BSON type mismatch for update operator")
	ErrNumericOverflow   = errors.New("numeric overflow in atomic update")
	ErrImmutableField    = errors.New("cannot mutate immutable system field")

	// Change Streams / CDC & Causal Read Scaling errors (v2.2+ / v3.0+)
	ErrResumeTokenExpired = errors.New("resume token expired or invalid")
	ErrReplicaLagExceeded = errors.New("replica lag exceeded causal min_lsn wait budget")
)

// ResumeTokenExpiredError indicates that a requested Change Stream resume_token or LSN is invalid,
// belongs to a different cluster/term timeline, or has already been compacted beyond available WAL history.
type ResumeTokenExpiredError struct {
	Reason             string
	CurrentResumeToken string
}

func (e *ResumeTokenExpiredError) Error() string {
	if e.Reason != "" {
		return fmt.Sprintf("%s: %s", ErrResumeTokenExpired.Error(), e.Reason)
	}
	return ErrResumeTokenExpired.Error()
}

func (e *ResumeTokenExpiredError) Unwrap() error { return ErrResumeTokenExpired }

// QuotaExceededError provides structured resource and limit details when an administrative quota rejects an operation.
type QuotaExceededError struct {
	Resource string
	Reason   string
	Current  int64
	Limit    int64
}

func (e *QuotaExceededError) Error() string {
	if e.Limit > 0 {
		return fmt.Sprintf("%s: resource '%s' (%s: current=%d, limit=%d)", ErrQuotaExceeded.Error(), e.Resource, e.Reason, e.Current, e.Limit)
	}
	return fmt.Sprintf("%s: resource '%s' (%s)", ErrQuotaExceeded.Error(), e.Resource, e.Reason)
}

func (e *QuotaExceededError) Unwrap() error { return ErrQuotaExceeded }

// TenantSuspendedError distinguishes retryable scale-to-zero draining from non-retryable administrative/billing suspension.
type TenantSuspendedError struct {
	Reason    string
	Retryable bool
}

func (e *TenantSuspendedError) Error() string {
	if e.Reason != "" {
		return fmt.Sprintf("%s (%s)", ErrTenantSuspended.Error(), e.Reason)
	}
	return ErrTenantSuspended.Error()
}

func (e *TenantSuspendedError) Unwrap() error { return ErrTenantSuspended }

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
