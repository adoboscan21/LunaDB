package store

import (
	"context"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/bson"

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

// Rollup lifecycle states and bounds (NSRollup = 0x08).
const (
	RollupStateBuilding = "building"
	RollupStateReady    = "ready"
	MaxRollupMetrics    = 32
)

// RollupMetricSpec defines one aggregated metric inside a native incremental rollup.
type RollupMetricSpec struct {
	Alias string `bson:"alias" json:"alias"`
	Func  string `bson:"func" json:"func"`   // "count" | "sum" | "avg" | "min" | "max"
	Field string `bson:"field" json:"field"` // "*" (for count) or dot-delimited field path
}

// RollupSpec defines a synchronous ACID materialized rollup stored in NSRollup (0x08).
type RollupSpec struct {
	ID                  uint32             `bson:"id" json:"id"`
	Name                string             `bson:"name" json:"name"`
	GroupBy             []string           `bson:"group_by,omitempty" json:"group_by,omitempty"`
	Metrics             []RollupMetricSpec `bson:"metrics" json:"metrics"`
	PartialFilter       map[string]any     `bson:"partial_filter,omitempty" json:"partial_filter,omitempty"`
	SupportIndexIDs     map[string]uint32  `bson:"support_index_ids,omitempty" json:"support_index_ids,omitempty"`
	OwnedSupportIndexes []string           `bson:"owned_support_indexes,omitempty" json:"owned_support_indexes,omitempty"`
	State               string             `bson:"state" json:"state"` // "building" | "ready"
	CreatedAt           time.Time          `bson:"created_at" json:"created_at"`
}

// Physical index architecture types supported by LunaDB v2.2+.
const (
	IndexTypeBTree    = "btree"
	IndexTypeFullText = "fulltext"
	IndexTypeVector   = "vector"
)

// FullTextIndexOptions configures an inverted Okapi BM25 index persisted in NSFullText (0x06).
type FullTextIndexOptions struct {
	Language     string             `bson:"language,omitempty" json:"language,omitempty"`           // "none" (default) | "en" | "es"
	Weights      map[string]float64 `bson:"weights,omitempty" json:"weights,omitempty"`             // optional per-field weights (default 1.0)
	PreserveEnie bool               `bson:"preserve_enie,omitempty" json:"preserve_enie,omitempty"` // if true, keep ñ distinct from n
	K1           float64            `bson:"k1,omitempty" json:"k1,omitempty"`                       // default 1.2
	B            float64            `bson:"b,omitempty" json:"b,omitempty"`                         // default 0.75
}

// VectorIndexOptions configures a Pebble-paged HNSW approximate nearest-neighbor index in NSVector (0x07).
type VectorIndexOptions struct {
	Dimensions     int    `bson:"dimensions" json:"dimensions"`                               // 1..4096 (e.g. 384, 768, 1536)
	Metric         string `bson:"metric" json:"metric"`                                       // "cosine" | "dot" | "l2"
	Quantization   string `bson:"quantization,omitempty" json:"quantization,omitempty"`       // "int8" (default) | "float16" | "float32"
	M              int    `bson:"m,omitempty" json:"m,omitempty"`                             // default 16 (4..64)
	EfConstruction int    `bson:"ef_construction,omitempty" json:"ef_construction,omitempty"` // default 128 (16..512)
}

// IndexFieldSpec defines a single field and sort direction inside an index.
type IndexFieldSpec struct {
	Field     string `bson:"field" json:"field"`
	Direction string `bson:"direction,omitempty" json:"direction,omitempty"` // "asc" (default) or "desc"
}

// IsDesc reports whether this field sorts descending.
func (f IndexFieldSpec) IsDesc() bool {
	return f.Direction == "desc" || f.Direction == "DESC"
}

// IndexSpec defines a B-Tree (single/composite/UNIQUE/covering/partial/multikey/TTL), Full-Text (BM25), or Vector (HNSW) index.
type IndexSpec struct {
	ID                  uint32                `bson:"id" json:"id"`
	Name                string                `bson:"name" json:"name"`
	Type                string                `bson:"type,omitempty" json:"type,omitempty"` // "btree" (default) | "fulltext" | "vector"
	Fields              []IndexFieldSpec      `bson:"fields" json:"fields"`
	Unique              bool                  `bson:"unique,omitempty" json:"unique,omitempty"`
	UniqueNullsDistinct *bool                 `bson:"unique_nulls_distinct,omitempty" json:"unique_nulls_distinct,omitempty"` // nil/true = SQL NULLS DISTINCT
	PartialFilter       map[string]any        `bson:"partial_filter,omitempty" json:"partial_filter,omitempty"`
	TTLSeconds          int64                 `bson:"ttl_seconds,omitempty" json:"ttl_seconds,omitempty"`
	Include             []string              `bson:"include,omitempty" json:"include,omitempty"` // Covering projection fields
	Multikey            bool                  `bson:"multikey,omitempty" json:"multikey,omitempty"`
	HasCI               bool                  `bson:"has_ci,omitempty" json:"has_ci,omitempty"`
	FullText            *FullTextIndexOptions `bson:"fulltext,omitempty" json:"fulltext,omitempty"`
	Vector              *VectorIndexOptions   `bson:"vector,omitempty" json:"vector,omitempty"`
	State               string                `bson:"state" json:"state"` // "building" | "ready"
	CreatedAt           time.Time             `bson:"created_at" json:"created_at"`
}

// EffectiveType returns the normalized physical index type ("btree", "fulltext", or "vector").
func (s IndexSpec) EffectiveType() string {
	t := strings.ToLower(strings.TrimSpace(s.Type))
	switch t {
	case IndexTypeFullText:
		return IndexTypeFullText
	case IndexTypeVector:
		return IndexTypeVector
	case "", IndexTypeBTree:
		if t == "" {
			if s.FullText != nil {
				return IndexTypeFullText
			}
			if s.Vector != nil {
				return IndexTypeVector
			}
		}
		return IndexTypeBTree
	default:
		return t
	}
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
	Type       string   `bson:"type,omitempty" json:"type,omitempty"` // string|number|int|float|bool|datetime|object|array|vector|binary|any
	Min        *float64 `bson:"min,omitempty" json:"min,omitempty"`
	Max        *float64 `bson:"max,omitempty" json:"max,omitempty"`
	Enum       []any    `bson:"enum,omitempty" json:"enum,omitempty"`
	Dimensions int      `bson:"dimensions,omitempty" json:"dimensions,omitempty"` // Fixed length when type is "vector" or "array"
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
	ID           uint32            `bson:"id"`
	Name         string            `bson:"name"`
	CreatedAt    time.Time         `bson:"created_at"`
	NextIdxID    uint32            `bson:"next_idx_id"`
	NextRollupID uint32            `bson:"next_rollup_id,omitempty"`
	Indexes      []IndexSpec       `bson:"indexes"`
	Rollups      []RollupSpec      `bson:"rollups,omitempty"`
	Schema       *CollectionSchema `bson:"schema,omitempty"`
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

// TextSearchOptions configures an Okapi BM25 WAND Top-K search over an NSFullText index.
type TextSearchOptions struct {
	Query        string
	IndexName    string
	Operator     string   // "or" (default) | "and"
	Phrases      []string // exact normalized token phrases required in indexed fields
	MinScore     float64
	Limit        int
	CandidateIDs map[string]struct{} // optional pre-filtered B-Tree candidate docIDs
	OnMemAlloc   func(bytes int64) error
}

// TextSearchHit holds one BM25-scored document match.
type TextSearchHit struct {
	DocID string
	Score float64
}

// TextSearchStats summarizes execution metadata for EXPLAIN and query observability.
type TextSearchStats struct {
	IndexName       string
	Terms           []string
	ScannedPostings int
}

// VectorSearchOptions configures an adaptive Pebble-paged HNSW nearest-neighbor search over NSVector.
type VectorSearchOptions struct {
	Field        string
	IndexName    string
	Vector       []float32
	K            int
	EfSearch     int
	MaxDistance  *float64
	Strategy     string                           // ""/"none" | "pre_filter" | "beam_filter" | "post_filter"
	CandidateIDs map[string]struct{}              // exact candidate set for pre_filter or indexed beam_filter
	FilterFn     func(docID string) (bool, error) // fallback predicate for non-indexed beam_filter
	OnMemAlloc   func(bytes int64) error
	Snapshot     storage.Snapshot                 // optional caller-owned MVCC snapshot (forces vecPageCache bypass)
	ReadSeq      uint64                           // MVCC readSeq matching Snapshot
	BypassCache  bool                             // forces direct Pebble snapshot reads bypassing vecPageCache
}

// VectorSearchHit holds one KNN match with exact/reranked distance and normalized similarity score.
type VectorSearchHit struct {
	DocID    string
	Distance float64
	Score    float64
}

// VectorSearchStats summarizes HNSW traversal metadata for EXPLAIN and query observability.
type VectorSearchStats struct {
	IndexName    string
	Metric       string
	Quantization string
	EfSearch     int
	Strategy     string
	VisitedNodes int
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
	GetView(ctx context.Context, snap storage.Snapshot, key string, fn func(payload []byte) error) (bool, error)
	GetWithSnapshot(snap storage.Snapshot, key string) ([]byte, bool, error)
	GetMany(keys []string) map[string][]byte
	GetManyOrdered(ctx context.Context, snap storage.Snapshot, keys []string, fn func(key string, payloadView []byte) error) error
	Patch(key string, patchFn func(existing []byte) ([]byte, error)) ([]byte, error)
	PatchMany(patches map[string]func(existing []byte) ([]byte, error)) (int, []string, error)
	Mutate(key string, opts MutateOptions) (MutateResult, error)
	Delete(key string) error
	DeleteMany(keys []string) (int, error)

	// Full & parallel streaming (cooperative context cancellation supported)
	StreamAll(callback func(key string, value []byte) bool)
	StreamAllContext(ctx context.Context, callback func(key string, value []byte) bool) error
	StreamAllValuesParallelContext(ctx context.Context, maxWorkers int, callback func(workerID int, payloadView []byte) bool) error

	// Index DDL & Metadata
	CreateIndexEx(ctx context.Context, spec IndexSpec) (IndexSpec, error)
	DeleteIndex(fieldOrName string) error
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
	StreamByIndexExWithSnapshot(ctx context.Context, snap storage.Snapshot, spec IndexSpec, eqPrefix []any, low, high any, lowInc, highInc bool, descending bool, afterKey []byte, callback func(row IndexScanRow) bool) error
	TTLFields() []string
	IsPayloadExpiredTTL(raw []byte, now time.Time) bool

	// Index-Only Aggregations & Optimizer Cardinality Estimates
	GetDistinctValues(field string) ([]any, bool)
	IndexCount(field string, value any) int
	IndexRangeCount(field string, low, high any, lowInclusive, highInclusive bool) int
	IndexPrefixCICount(field string, prefix string) int

	// Native Full-Text (BM25) & Vector (HNSW) Search (v2.2+)
	FindFullTextIndex(indexName string) (IndexSpec, bool)
	FindVectorIndex(field, indexName string) (IndexSpec, bool)
	EstimateFullTextPostings(ctx context.Context, spec IndexSpec, query string) ([]string, uint64, error)
	SearchFullText(ctx context.Context, opts TextSearchOptions) ([]TextSearchHit, TextSearchStats, error)
	SearchVector(ctx context.Context, opts VectorSearchOptions) ([]VectorSearchHit, VectorSearchStats, error)

	// Native Incremental Rollups (NSRollup = 0x08)
	CreateRollup(ctx context.Context, spec RollupSpec) (RollupSpec, error)
	DeleteRollup(name string) error
	ListRollups() []RollupSpec
	GetRollupByName(name string) (RollupSpec, bool)
	QueryRollup(ctx context.Context, name string) ([]bson.M, RollupSpec, error)
}

// Re-export helpers so internal/handler does not need to import storage directly for basic queries.
func IndexNull() any                   { return storage.IndexNull() }
func CanonicalCaseFold(s string) string { return storage.CanonicalCaseFold(s) }
