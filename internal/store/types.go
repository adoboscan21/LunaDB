package store

import (
	"context"
	"time"

	"lunadb/internal/storage"
)

// NodeRole distinguishes a writable primary node from a read-only streaming replica.
type NodeRole string

const (
	RolePrimary NodeRole = "primary"
	RoleReplica NodeRole = "replica"
)

// IndexState tracks the lifecycle of an online-built index.
const (
	IndexStateBuilding = "building"
	IndexStateReady    = "ready"
)

// IndexFieldSpec defines a single field and sort direction inside an index.
type IndexFieldSpec struct {
	Field     string `bson:"field" json:"field"`
	Direction string `bson:"direction,omitempty" json:"direction,omitempty"` // "asc" (default) or "desc"
}

// IsDesc reports whether this field sorts descending.
func (f IndexFieldSpec) IsDesc() bool {
	return f.Direction == "desc" || f.Direction == "DESC"
}

// IndexSpec defines a single-field, composite, UNIQUE, covering, partial, multikey, or TTL index.
type IndexSpec struct {
	ID                  uint32           `bson:"id" json:"id"`
	Name                string           `bson:"name" json:"name"`
	Fields              []IndexFieldSpec `bson:"fields" json:"fields"`
	Unique              bool             `bson:"unique,omitempty" json:"unique,omitempty"`
	UniqueNullsDistinct *bool            `bson:"unique_nulls_distinct,omitempty" json:"unique_nulls_distinct,omitempty"` // nil/true = SQL NULLS DISTINCT
	PartialFilter       map[string]any   `bson:"partial_filter,omitempty" json:"partial_filter,omitempty"`
	TTLSeconds          int64            `bson:"ttl_seconds,omitempty" json:"ttl_seconds,omitempty"`
	Include             []string         `bson:"include,omitempty" json:"include,omitempty"` // Covering projection fields
	Multikey            bool             `bson:"multikey,omitempty" json:"multikey,omitempty"`
	HasCI               bool             `bson:"has_ci,omitempty" json:"has_ci,omitempty"`
	State               string           `bson:"state" json:"state"` // "building" | "ready"
	CreatedAt           time.Time        `bson:"created_at" json:"created_at"`
}

// NullsDistinct reports whether null/missing fields allow multiple entries in a UNIQUE index (default true).
func (s IndexSpec) NullsDistinct() bool {
	if s.UniqueNullsDistinct == nil {
		return true
	}
	return *s.UniqueNullsDistinct
}

// FieldNames returns the ordered slice of indexed field paths.
func (s IndexSpec) FieldNames() []string {
	out := make([]string, len(s.Fields))
	for i, f := range s.Fields {
		out[i] = f.Field
	}
	return out
}

// DescFlags returns the per-field descending booleans.
func (s IndexSpec) DescFlags() []bool {
	out := make([]bool, len(s.Fields))
	for i, f := range s.Fields {
		out[i] = f.IsDesc()
	}
	return out
}

// PropertySchema defines validation constraints on a single document property.
type PropertySchema struct {
	Type string   `bson:"type,omitempty" json:"type,omitempty"` // string|number|int|float|bool|datetime|object|array|binary|any
	Min  *float64 `bson:"min,omitempty" json:"min,omitempty"`
	Max  *float64 `bson:"max,omitempty" json:"max,omitempty"`
	Enum []any    `bson:"enum,omitempty" json:"enum,omitempty"`
}

// CollectionSchema defines optional BSON document validation for a collection.
type CollectionSchema struct {
	Mode                 string                    `bson:"mode,omitempty" json:"mode,omitempty"` // "strict" (default) or "warn"
	Required             []string                  `bson:"required,omitempty" json:"required,omitempty"`
	Properties           map[string]PropertySchema `bson:"properties,omitempty" json:"properties,omitempty"`
	AdditionalProperties *bool                     `bson:"additional_properties,omitempty" json:"additional_properties,omitempty"`
}

// CollectionMeta is persisted in NSMeta/MetaCatalog ([0x04]['c'][colName]).
type CollectionMeta struct {
	ID        uint32            `bson:"id"`
	Name      string            `bson:"name"`
	CreatedAt time.Time         `bson:"created_at"`
	NextIdxID uint32            `bson:"next_idx_id"`
	Indexes   []IndexSpec       `bson:"indexes"`
	Schema    *CollectionSchema `bson:"schema,omitempty"`
}

// IndexStats holds persisted optimizer statistics computed by ANALYZE.
type IndexStats struct {
	ColID         uint32            `bson:"col_id"`
	IdxID         uint32            `bson:"idx_id"`
	DocCount      uint64            `bson:"doc_count"`
	DistinctCount uint64            `bson:"distinct_count"`
	MCV           map[string]uint64 `bson:"mcv,omitempty"`       // hex(encodedScalar) -> frequency
	Histogram     [][]byte          `bson:"histogram,omitempty"` // equi-depth boundary keys (col0 encoded)
	UpdatedAt     time.Time         `bson:"updated_at"`
}

// IndexScanRow represents a single row yielded by an advanced index scan (with optional covering BSON and raw key).
type IndexScanRow struct {
	DocID        string
	CoveringBSON []byte
	RawIndexKey  []byte
}

// DataStore defines the collection-level storage, indexing, stats, and schema contract.
type DataStore interface {
	CollectionID() uint32
	CollectionName() string

	// CRUD
	Set(key string, value []byte) error
	Insert(key string, value []byte) error
	SetMany(items map[string][]byte) (int, int, error)
	Get(key string) ([]byte, bool)
	GetWithSnapshot(snap storage.Snapshot, key string) ([]byte, bool, error)
	GetMany(keys []string) map[string][]byte
	Update(key string, newValue []byte) error
	Patch(key string, patchFn func(existing []byte) ([]byte, error)) ([]byte, error)
	PatchMany(patches map[string]func(existing []byte) ([]byte, error)) (int, []string, error)
	Mutate(key string, opts MutateOptions) (MutateResult, error)
	UpdateMany(patches map[string][]byte) (int, []string, error)
	Delete(key string) error
	DeleteMany(keys []string) (int, error)

	// Full & parallel streaming (cooperative context cancellation supported)
	StreamAll(callback func(key string, value []byte) bool)
	StreamAllContext(ctx context.Context, callback func(key string, value []byte) bool) error
	StreamAllParallel(callback func(key string, value []byte) bool)
	StreamAllParallelContext(ctx context.Context, callback func(workerID int, key string, value []byte) bool) error
	StreamAllValuesParallelContext(ctx context.Context, maxWorkers int, callback func(workerID int, payloadView []byte) bool) error

	// Index DDL & Metadata
	CreateIndex(field string) error
	CreateIndexEx(ctx context.Context, spec IndexSpec) (IndexSpec, error)
	DeleteIndex(fieldOrName string) error
	DropIndex(fieldOrName string) error
	ListIndexes() []string
	ListIndexSpecs() []IndexSpec
	HasIndex(field string) bool
	FindBestIndex(fields []string) (IndexSpec, bool)
	GetIndexByField(field string) (IndexSpec, bool)
	GetIndexByName(name string) (IndexSpec, bool)

	// Schema & Statistics
	SetSchema(schema *CollectionSchema) error
	GetSchema() *CollectionSchema
	Analyze(ctx context.Context) (int, error)
	GetStats(idxID uint32) (*IndexStats, bool)
	EstimatedDocCount() uint64

	// Index Lookups & Ordered Scans
	Lookup(field string, value any) ([]string, bool)
	LookupContext(ctx context.Context, field string, value any) ([]string, bool, error)
	LookupCapped(field string, value any, maxKeys int) ([]string, bool, bool)
	LookupCappedContext(ctx context.Context, field string, value any, maxKeys int) ([]string, bool, bool, error)
	LookupRange(field string, low, high any, lowInclusive, highInclusive bool) ([]string, bool)
	LookupRangeContext(ctx context.Context, field string, low, high any, lowInclusive, highInclusive bool) ([]string, bool, error)
	LookupPrefixCI(field string, prefix string) ([]string, bool)
	LookupPrefixCICapped(field string, prefix string, maxKeys int) ([]string, bool, bool)
	LookupPrefixCICappedContext(ctx context.Context, field string, prefix string, maxKeys int) ([]string, bool, bool, error)
	LookupComposite(ctx context.Context, spec IndexSpec, eqPrefix []any, low, high any, lowInc, highInc bool, maxKeys int) ([]IndexScanRow, bool, error)
	StreamByIndex(field string, descending bool, callback func(key string) bool) bool
	StreamByIndexContext(ctx context.Context, field string, descending bool, callback func(key string) bool) (bool, error)
	StreamByIndexRange(field string, low, high any, lowInclusive, highInclusive bool, descending bool, callback func(key string) bool) bool
	StreamByIndexRangeContext(ctx context.Context, field string, low, high any, lowInclusive, highInclusive bool, descending bool, callback func(key string) bool) (bool, error)
	StreamByIndexEx(ctx context.Context, spec IndexSpec, eqPrefix []any, low, high any, lowInc, highInc bool, descending bool, afterKey []byte, callback func(row IndexScanRow) bool) error

	// Index-Only Aggregations & Optimizer Cardinality Estimates
	GetDistinctValues(field string) ([]any, bool)
	GetGroupedCount(field string) (map[any]int, bool)
	IndexCount(field string, value any) int
	IndexRangeCount(field string, low, high any, lowInclusive, highInclusive bool) int
	IndexPrefixCICount(field string, prefix string) int
}

// Re-export helpers so internal/handler does not need to import storage directly for basic queries.
func IndexNull() any                   { return storage.IndexNull() }
func CanonicalCaseFold(s string) string { return storage.CanonicalCaseFold(s) }
