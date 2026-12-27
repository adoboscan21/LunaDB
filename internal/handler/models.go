package handler

import "sync"

// MaxLookupDepth caps nested LookupClause recursion (depth 1 = root lookup, depth 2 = nested lookup).
const MaxLookupDepth = 2

// LookupClause defines the structure for a collection join operation (1-2 levels deep).
type LookupClause struct {
	FromCollection string          `bson:"from" json:"from"`                       // The collection to join with
	LocalField     string          `bson:"localField" json:"localField"`           // Field from the input documents
	ForeignField   string          `bson:"foreignField" json:"foreignField"`       // Field from the documents of the "from" collection
	As             string          `bson:"as" json:"as"`                           // The new array field to add to the input documents
	Filter         map[string]any  `bson:"filter,omitempty" json:"filter,omitempty"`
	Projection     []string        `bson:"projection,omitempty" json:"projection,omitempty"`
	OrderBy        []OrderByClause `bson:"order_by,omitempty" json:"order_by,omitempty"`
	Limit          *int            `bson:"limit,omitempty" json:"limit,omitempty"`
	Lookups        []LookupClause  `bson:"lookups,omitempty" json:"lookups,omitempty"`
}

// UserInfo structure holds user details and permissions.
type UserInfo struct {
	Username     string            `bson:"username"`
	PasswordHash string            `bson:"password_hash"`
	IsRoot       bool              `bson:"is_root,omitempty"`
	Permissions  map[string]string `bson:"permissions,omitempty"` // Key: collection name, Value: "read" or "write". "*" for all collections.
}

// TextSearchClause defines an Okapi BM25 full-text search query over an NSFullText index.
type TextSearchClause struct {
	Query    string   `bson:"query" json:"query"`
	Index    string   `bson:"index,omitempty" json:"index,omitempty"`
	Operator string   `bson:"operator,omitempty" json:"operator,omitempty"` // "or" (default) or "and"
	Phrases  []string `bson:"phrases,omitempty" json:"phrases,omitempty"`
	MinScore float64  `bson:"min_score,omitempty" json:"min_score,omitempty"`
}

// VectorSearchClause defines an HNSW approximate/hybrid nearest-neighbor query over an NSVector index.
type VectorSearchClause struct {
	Field       string    `bson:"field,omitempty" json:"field,omitempty"`
	Index       string    `bson:"index,omitempty" json:"index,omitempty"`
	Vector      []float64 `bson:"vector" json:"vector"`
	K           int       `bson:"k" json:"k"`
	EfSearch    int       `bson:"ef_search,omitempty" json:"ef_search,omitempty"`
	MaxDistance *float64  `bson:"max_distance,omitempty" json:"max_distance,omitempty"`
}

// Query defines the structure for a collection query command,
// encompassing filtering, full-text BM25, vector KNN, ordering, limiting, and aggregation.
type Query struct {
	Filter       map[string]any         `bson:"filter,omitempty"`        // WHERE clause equivalents (AND, OR, NOT, LIKE, BETWEEN, IN, IS NULL)
	Search       *TextSearchClause      `bson:"search,omitempty"`        // Native Okapi BM25 Full-Text Search (v2.2+)
	VectorSearch *VectorSearchClause    `bson:"vector_search,omitempty"` // Native HNSW Vector KNN Search (v2.2+)
	OrderBy      []OrderByClause        `bson:"order_by,omitempty"`      // ORDER BY clause
	Limit        *int                   `bson:"limit,omitempty"`         // LIMIT clause
	Offset       int                    `bson:"offset,omitempty"`        // OFFSET clause
	Count        bool                   `bson:"count,omitempty"`         // COUNT(*) equivalent
	Aggregations map[string]Aggregation `bson:"aggregations,omitempty"`  // SUM, AVG, MIN, MAX
	GroupBy      []string               `bson:"group_by,omitempty"`      // GROUP BY clause
	Having       map[string]any         `bson:"having,omitempty"`        // HAVING clause (filters aggregated results)
	Distinct     string                 `bson:"distinct,omitempty"`      // DISTINCT field
	Projection   []string               `bson:"projection,omitempty"`
	Lookups      []LookupClause         `bson:"lookups,omitempty"`
	Explain      bool                   `bson:"explain,omitempty"`
	AfterCursor  string                 `bson:"after_cursor,omitempty"`
	MaxTimeMs      int64                  `bson:"max_time_ms,omitempty" json:"max_time_ms,omitempty"`
	AllowDiskUse   bool                   `bson:"allow_disk_use,omitempty" json:"allow_disk_use,omitempty"`
	MinLSN         uint64                 `bson:"min_lsn,omitempty" json:"min_lsn,omitempty"`
	ReadPreference string                 `bson:"read_preference,omitempty" json:"read_preference,omitempty"`
}

// OrderByClause defines a single ordering criterion.
type OrderByClause struct {
	Field     string `bson:"field"`
	Direction string `bson:"direction"` // "asc" or "desc"
}

// Aggregation defines an aggregation function.
type Aggregation struct {
	Func  string `bson:"func"`  // "sum", "avg", "min", "max", "count"
	Field string `bson:"field"` // Field to aggregate on, "*" for count
}

// Reset clears the Query structure for reuse.
func (q *Query) Reset() {
	q.Filter = nil
	q.Search = nil
	q.VectorSearch = nil
	q.OrderBy = nil
	q.Limit = nil
	q.Offset = 0
	q.Count = false
	q.Aggregations = nil
	q.GroupBy = nil
	q.Having = nil
	q.Distinct = ""
	q.Projection = nil
	q.Lookups = nil
	q.Explain = false
	q.AfterCursor = ""
	q.MaxTimeMs = 0
	q.AllowDiskUse = false
	q.MinLSN = 0
	q.ReadPreference = ""
}

// A pool for Query objects to reduce memory allocation overhead.
var queryPool = sync.Pool{
	New: func() any {
		return new(Query)
	},
}
