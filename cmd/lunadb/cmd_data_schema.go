package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/extjson"
	"lunadb/internal/store"
)

func bindDBFlags(fs *flag.FlagSet, opts *dbConnectOptions) {
	fs.StringVar(&opts.URI, "uri", "", "L4 TLS URI (lunadb://user:pass@host:15876/default or LUNADB_URI)")
	fs.StringVar(&opts.EdgeURL, "edge-url", "", "HTTP/2 Edge URL (https://host:8443 or LUNADB_EDGE_URL)")
	fs.StringVar(&opts.Token, "token", "", "Fast-Auth Bearer token (or LUNADB_AUTH_TOKEN)")
	fs.StringVar(&opts.Username, "user", "", "Database username override")
	fs.StringVar(&opts.Password, "password", "", "Database password override (prefer URI or LUNADB_PASSWORD)")
	fs.StringVar(&opts.CertPath, "cert", "", "Optional PEM CA certificate path")
	fs.StringVar(&opts.ServerName, "servername", "", "Optional TLS SNI servername override")
	fs.BoolVar(&opts.Insecure, "insecure", false, "Skip TLS certificate verification (development only)")
}

func bindCausalReadFlags(fs *flag.FlagSet, readPref *string, minLSN *uint64) {
	fs.StringVar(readPref, "read-preference", "", "Optional read preference: primary | secondaryPreferred")
	fs.Uint64Var(minLSN, "min-lsn", 0, "Optional causal minimum LSN watermark")
}

// ============================================================================
// Streaming Import & Keyset Export (O(1) Bounded RAM)
// ============================================================================

func runImportCommand(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("lunadb import", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var dbOpts dbConnectOptions
	bindDBFlags(fs, &dbOpts)
	collection := fs.String("collection", "", "Target collection name")
	filePath := fs.String("file", "-", "Input file path or '-' for stdin")
	format := fs.String("format", "auto", "Input format: auto|ndjson|json-array|mongo-extjson")
	batchSize := fs.Int("batch-size", 500, "Documents per bulk write batch (1..5000)")
	concurrency := fs.Int("concurrency", 4, "Concurrent batch writers (1..16)")
	onDuplicate := fs.String("on-duplicate", "upsert", "Duplicate _id policy: upsert|skip|fail")
	maxDocMB := fs.Int("max-doc-mb", 16, "Maximum single document size in MiB (1..64)")
	rejectNonFinite := fs.Bool("reject-non-finite", false, "Reject NaN/Infinity numeric values during Extended JSON import")
	if err := fs.Parse(args); err != nil {
		return 1
	}

	col := strings.TrimSpace(*collection)
	if col == "" {
		fmt.Fprintln(stderr, "error: --collection <name> is required")
		return 1
	}
	dupPolicy := strings.ToLower(strings.TrimSpace(*onDuplicate))
	if dupPolicy != "upsert" && dupPolicy != "skip" && dupPolicy != "fail" {
		fmt.Fprintf(stderr, "error: invalid --on-duplicate %q (expected upsert, skip, or fail)\n", *onDuplicate)
		return 1
	}
	bSize := *batchSize
	if bSize < 1 {
		bSize = 1
	} else if bSize > 5000 {
		bSize = 5000
	}
	workers := *concurrency
	if workers < 1 {
		workers = 1
	} else if workers > 16 {
		workers = 16
	}
	maxBytes := *maxDocMB << 20
	if maxBytes < 1<<20 {
		maxBytes = 1 << 20
	} else if maxBytes > extjson.HardMaxDocumentBytes {
		maxBytes = extjson.HardMaxDocumentBytes
	}

	var inReader io.Reader = stdin
	if *filePath != "" && *filePath != "-" {
		f, err := os.Open(*filePath)
		if err != nil {
			fmt.Fprintf(stderr, "error opening %s: %v\n", *filePath, err)
			return 1
		}
		defer f.Close()
		inReader = f
	}

	db, err := openDBClient(ctx, dbOpts)
	if err != nil {
		fmt.Fprintf(stderr, "connection error: %v\n", err)
		return 1
	}
	defer db.Close()

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	batchesCh := make(chan map[string][]byte, workers)
	var totalInserted atomic.Int64
	var totalUpdated atomic.Int64
	var totalSkipped atomic.Int64

	var errMu sync.Mutex
	var workerErr error
	setWorkerErr := func(e error) {
		if e == nil {
			return
		}
		errMu.Lock()
		if workerErr == nil {
			workerErr = e
			cancel()
		}
		errMu.Unlock()
	}

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for batch := range batchesCh {
				if runCtx.Err() != nil {
					continue
				}
				ins, upd, skp, bErr := db.InsertBatch(runCtx, col, batch, dupPolicy)
				if bErr != nil {
					setWorkerErr(bErr)
					continue
				}
				totalInserted.Add(int64(ins))
				totalUpdated.Add(int64(upd))
				totalSkipped.Add(int64(skp))
			}
		}()
	}

	start := time.Now()
	curBatch := make(map[string][]byte, bSize)
	extOpts := extjson.Options{
		MaxDocumentBytes: maxBytes,
		RejectNonFinite:  *rejectNonFinite,
		AutoGenerateID:   true,
	}

	flushCurBatch := func() error {
		if len(curBatch) == 0 {
			return nil
		}
		toSend := curBatch
		curBatch = make(map[string][]byte, bSize)
		select {
		case <-runCtx.Done():
			errMu.Lock()
			we := workerErr
			errMu.Unlock()
			if we != nil {
				return we
			}
			return runCtx.Err()
		case batchesCh <- toSend:
			return nil
		}
	}

	streamErr := extjson.StreamDocuments(inReader, *format, extOpts, func(doc map[string]any, docID string) error {
		rawBSON, err := bson.Marshal(doc)
		if err != nil {
			return fmt.Errorf("marshal document %q: %w", docID, err)
		}
		// If the same _id appears twice in the exact same in-memory chunk, flush first so semantics match sequential order!
		if _, existsInChunk := curBatch[docID]; existsInChunk {
			if err := flushCurBatch(); err != nil {
				return err
			}
		}
		curBatch[docID] = rawBSON
		if len(curBatch) >= bSize {
			return flushCurBatch()
		}
		return nil
	})
	if streamErr == nil {
		streamErr = flushCurBatch()
	}
	close(batchesCh)
	wg.Wait()

	errMu.Lock()
	finalErr := workerErr
	errMu.Unlock()
	if finalErr == nil {
		finalErr = streamErr
	}
	if finalErr != nil {
		fmt.Fprintf(stderr, "import failed: %v\n", finalErr)
		return 1
	}

	writePrettyJSON(stdout, map[string]any{
		"ok":          true,
		"collection":  col,
		"inserted":    totalInserted.Load(),
		"updated":     totalUpdated.Load(),
		"skipped":     totalSkipped.Load(),
		"duration_ms": time.Since(start).Milliseconds(),
	})
	return 0
}

// normalizeCLIFilter translates natural MongoDB/JSON equality shorthand (e.g. {"bucket": 7} or {"a": 1, "b": 2})
// into canonical LunaDB predicate ASTs while preserving native {"field", "op", "value"} / {"and": ...} / {"or": ...} / {"not": ...} filters untouched.
func normalizeCLIFilter(f map[string]any) map[string]any {
	if len(f) == 0 {
		return f
	}
	for k := range f {
		low := strings.ToLower(strings.TrimSpace(k))
		if low == "op" || low == "and" || low == "or" || low == "not" {
			return f
		}
	}
	keys := make([]string, 0, len(f))
	for k := range f {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if len(keys) == 1 {
		k := keys[0]
		return map[string]any{
			"field": k,
			"op":    "=",
			"value": f[k],
		}
	}
	clauses := make([]any, 0, len(keys))
	for _, k := range keys {
		clauses = append(clauses, map[string]any{
			"field": k,
			"op":    "=",
			"value": f[k],
		})
	}
	return map[string]any{"and": clauses}
}

func runExportCommand(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("lunadb export", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var dbOpts dbConnectOptions
	bindDBFlags(fs, &dbOpts)
	collection := fs.String("collection", "", "Collection to export")
	outPath := fs.String("out", "-", "Output NDJSON file path or '-' for stdout")
	filterStr := fs.String("filter", "", "Optional JSON filter object")
	pageSize := fs.Int("page-size", 1000, "Keyset page size (1..5000)")
	if err := fs.Parse(args); err != nil {
		return 1
	}
	col := strings.TrimSpace(*collection)
	if col == "" {
		fmt.Fprintln(stderr, "error: --collection <name> is required")
		return 1
	}
	pSize := *pageSize
	if pSize < 1 {
		pSize = 1
	} else if pSize > 5000 {
		pSize = 5000
	}

	var filterMap map[string]any
	if strings.TrimSpace(*filterStr) != "" {
		parsed, _, err := extjson.ParseDocumentBytes([]byte(*filterStr), extjson.Options{})
		if err != nil {
			fmt.Fprintf(stderr, "invalid --filter JSON: %v\n", err)
			return 1
		}
		filterMap = normalizeCLIFilter(parsed)
	}

	var outWriter io.Writer = stdout
	if *outPath != "" && *outPath != "-" {
		f, err := os.OpenFile(*outPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0640)
		if err != nil {
			fmt.Fprintf(stderr, "error creating %s: %v\n", *outPath, err)
			return 1
		}
		defer f.Close()
		outWriter = f
	}
	bw := bufio.NewWriterSize(outWriter, 128<<10)
	defer bw.Flush()

	db, err := openDBClient(ctx, dbOpts)
	if err != nil {
		fmt.Fprintf(stderr, "connection error: %v\n", err)
		return 1
	}
	defer db.Close()

	enc := json.NewEncoder(bw)
	enc.SetEscapeHTML(false)

	cursor := ""
	lastDocID := ""
	exported := 0
	for {
		q := map[string]any{
			"order_by": []map[string]any{
				{"field": "_id", "direction": "ASC"},
			},
			"limit": pSize,
		}
		if cursor != "" {
			if len(filterMap) > 0 {
				q["filter"] = filterMap
			}
			q["after_cursor"] = cursor
		} else if lastDocID != "" {
			idBound := map[string]any{"field": "_id", "op": ">", "value": lastDocID}
			if len(filterMap) > 0 {
				q["filter"] = map[string]any{"and": []any{filterMap, idBound}}
			} else {
				q["filter"] = idBound
			}
		} else if len(filterMap) > 0 {
			q["filter"] = filterMap
		}

		docs, nextCursor, _, qErr := db.QueryPage(ctx, col, q)
		if qErr != nil {
			fmt.Fprintf(stderr, "export failed: %v\n", qErr)
			return 1
		}
		if len(docs) == 0 {
			break
		}
		for _, doc := range docs {
			if err := enc.Encode(doc); err != nil {
				fmt.Fprintf(stderr, "write error: %v\n", err)
				return 1
			}
			if idStr, ok := doc["_id"].(string); ok && idStr != "" {
				lastDocID = idStr
			}
			exported++
		}
		if len(docs) < pSize {
			break
		}
		cursor = nextCursor
		if cursor == "" && lastDocID == "" {
			break
		}
	}
	if err := bw.Flush(); err != nil {
		fmt.Fprintf(stderr, "flush error: %v\n", err)
		return 1
	}
	if *outPath != "" && *outPath != "-" {
		fmt.Fprintf(stderr, "Exported %d document(s) from %q to %s\n", exported, col, *outPath)
	}
	return 0
}

// ============================================================================
// Declarative Schema & Index Migrations (lunadb.schema.json)
// ============================================================================

// DeclarativeSchemaFile models lunadb.schema.json committed in Git repositories.
type DeclarativeSchemaFile struct {
	Version     int                                  `json:"version"`
	Collections map[string]DeclarativeCollectionSpec `json:"collections"`
}

type DeclarativeCollectionSpec struct {
	Schema  *store.CollectionSchema `json:"schema,omitempty"`
	Indexes []store.IndexSpec       `json:"indexes,omitempty"`
}

type SchemaActionKind string

const (
	ActionCreateCollection SchemaActionKind = "create_collection"
	ActionSetSchema        SchemaActionKind = "set_schema"
	ActionCreateIndex      SchemaActionKind = "create_index"
	ActionReplaceIndex     SchemaActionKind = "replace_index"
	ActionDropIndex        SchemaActionKind = "drop_index"
)

type SchemaPlanAction struct {
	Kind       SchemaActionKind        `json:"kind"`
	Collection string                  `json:"collection"`
	Schema     *store.CollectionSchema `json:"schema,omitempty"`
	Index      *store.IndexSpec        `json:"index,omitempty"`
	IndexName  string                  `json:"index_name,omitempty"`
	Detail     string                  `json:"detail"`
}

func canonicalizeSchema(in *store.CollectionSchema) *store.CollectionSchema {
	if in == nil {
		return nil
	}
	mode := strings.ToLower(strings.TrimSpace(in.Mode))
	if mode == "" || mode == "off" {
		if len(in.Properties) == 0 && len(in.Required) == 0 {
			return nil
		}
		if mode == "" {
			mode = "strict"
		}
	}
	out := &store.CollectionSchema{
		Mode:                 mode,
		AdditionalProperties: in.AdditionalProperties,
	}
	if len(in.Required) > 0 {
		seen := make(map[string]struct{}, len(in.Required))
		for _, r := range in.Required {
			r = strings.TrimSpace(r)
			if r != "" {
				if _, dup := seen[r]; !dup {
					seen[r] = struct{}{}
					out.Required = append(out.Required, r)
				}
			}
		}
		sort.Strings(out.Required)
	}
	if len(in.Properties) > 0 {
		out.Properties = make(map[string]store.PropertySchema, len(in.Properties))
		for k, prop := range in.Properties {
			cp := store.PropertySchema{
				Type:       strings.ToLower(strings.TrimSpace(prop.Type)),
				Dimensions: prop.Dimensions,
				Min:        prop.Min,
				Max:        prop.Max,
			}
			if len(prop.Enum) > 0 {
				cp.Enum = append([]any(nil), prop.Enum...)
			}
			out.Properties[k] = cp
		}
	}
	return out
}

func canonicalizeIndexSpec(raw store.IndexSpec) (store.IndexSpec, error) {
	norm, err := store.NormalizeIndexSpec(raw)
	if err != nil {
		return store.IndexSpec{}, err
	}
	// Strip server-assigned runtime fields so desired vs live comparison is 100% deterministic & idempotent!
	norm.ID = 0
	norm.State = ""
	norm.CreatedAt = time.Time{}
	if len(norm.PartialFilter) == 0 {
		norm.PartialFilter = nil
	}
	if norm.FullText != nil && len(norm.FullText.Weights) == 0 {
		norm.FullText.Weights = nil
	}
	return norm, nil
}

func isImplicitPrimaryKeyIndex(spec store.IndexSpec) bool {
	if spec.Name == "_id" && len(spec.Fields) == 1 && spec.Fields[0].Field == "_id" {
		return true
	}
	return false
}

func pullLiveSchemaState(ctx context.Context, db dbClient) (DeclarativeSchemaFile, map[string]bool, error) {
	cols, err := db.ListCollections(ctx)
	if err != nil {
		return DeclarativeSchemaFile{}, nil, err
	}
	existingCols := make(map[string]bool, len(cols))
	out := DeclarativeSchemaFile{
		Version:     1,
		Collections: make(map[string]DeclarativeCollectionSpec, len(cols)),
	}
	for _, col := range cols {
		if strings.HasPrefix(col, "_") {
			continue
		}
		existingCols[col] = true
		sc, err := db.GetSchema(ctx, col)
		if err != nil {
			return DeclarativeSchemaFile{}, nil, fmt.Errorf("get schema %q: %w", col, err)
		}
		idxs, err := db.ListIndexes(ctx, col)
		if err != nil {
			return DeclarativeSchemaFile{}, nil, fmt.Errorf("list indexes %q: %w", col, err)
		}
		cleanIdxs := make([]store.IndexSpec, 0, len(idxs))
		for _, idx := range idxs {
			if isImplicitPrimaryKeyIndex(idx) {
				continue
			}
			norm, nErr := canonicalizeIndexSpec(idx)
			if nErr == nil {
				cleanIdxs = append(cleanIdxs, norm)
			}
		}
		sort.Slice(cleanIdxs, func(i, j int) bool { return cleanIdxs[i].Name < cleanIdxs[j].Name })
		out.Collections[col] = DeclarativeCollectionSpec{
			Schema:  canonicalizeSchema(sc),
			Indexes: cleanIdxs,
		}
	}
	return out, existingCols, nil
}

func computeSchemaDiffPlan(desired DeclarativeSchemaFile, live DeclarativeSchemaFile, existingCols map[string]bool) ([]SchemaPlanAction, error) {
	var actions []SchemaPlanAction

	colNames := make([]string, 0, len(desired.Collections))
	for c := range desired.Collections {
		colNames = append(colNames, c)
	}
	sort.Strings(colNames)

	for _, col := range colNames {
		desCol := desired.Collections[col]
		liveCol := live.Collections[col]

		if !existingCols[col] {
			actions = append(actions, SchemaPlanAction{
				Kind:       ActionCreateCollection,
				Collection: col,
				Detail:     fmt.Sprintf("+ create collection %s", col),
			})
		}

		// Index diff: build desired map and live map
		desIdxByName := make(map[string]store.IndexSpec, len(desCol.Indexes))
		desIdxNames := make([]string, 0, len(desCol.Indexes))
		for _, rawIdx := range desCol.Indexes {
			if isImplicitPrimaryKeyIndex(rawIdx) {
				continue
			}
			norm, err := canonicalizeIndexSpec(rawIdx)
			if err != nil {
				return nil, fmt.Errorf("collection %q index %q: %w", col, rawIdx.Name, err)
			}
			if _, dup := desIdxByName[norm.Name]; dup {
				return nil, fmt.Errorf("collection %q defines duplicate index name %q", col, norm.Name)
			}
			desIdxByName[norm.Name] = norm
			desIdxNames = append(desIdxNames, norm.Name)
		}
		sort.Strings(desIdxNames)

		liveIdxByName := make(map[string]store.IndexSpec, len(liveCol.Indexes))
		for _, lIdx := range liveCol.Indexes {
			if norm, err := canonicalizeIndexSpec(lIdx); err == nil {
				liveIdxByName[norm.Name] = norm
			}
		}

		// 1. New or modified indexes BEFORE schema tightening so newly indexed fields are ready immediately
		for _, name := range desIdxNames {
			dSpec := desIdxByName[name]
			specCopy := dSpec
			if lSpec, exists := liveIdxByName[name]; !exists {
				actions = append(actions, SchemaPlanAction{
					Kind:       ActionCreateIndex,
					Collection: col,
					Index:      &specCopy,
					IndexName:  name,
					Detail:     fmt.Sprintf("+ create %s index %s.%s", dSpec.EffectiveType(), col, name),
				})
			} else if !reflect.DeepEqual(dSpec, lSpec) {
				actions = append(actions, SchemaPlanAction{
					Kind:       ActionReplaceIndex,
					Collection: col,
					Index:      &specCopy,
					IndexName:  name,
					Detail:     fmt.Sprintf("~ replace modified %s index %s.%s", dSpec.EffectiveType(), col, name),
				})
			}
		}

		// 2. Schema diff
		desSchema := canonicalizeSchema(desCol.Schema)
		liveSchema := canonicalizeSchema(liveCol.Schema)
		if !reflect.DeepEqual(desSchema, liveSchema) {
			if desSchema != nil || liveSchema != nil {
				target := desSchema
				if target == nil {
					target = &store.CollectionSchema{Mode: "off"}
				}
				actions = append(actions, SchemaPlanAction{
					Kind:       ActionSetSchema,
					Collection: col,
					Schema:     target,
					Detail:     fmt.Sprintf("~ update schema on %s (mode=%s)", col, target.Mode),
				})
			}
		}

		// 3. Obsolete indexes present in live collection but removed from desired spec
		var obsolete []string
		for name := range liveIdxByName {
			if _, wanted := desIdxByName[name]; !wanted {
				obsolete = append(obsolete, name)
			}
		}
		sort.Strings(obsolete)
		for _, name := range obsolete {
			actions = append(actions, SchemaPlanAction{
				Kind:       ActionDropIndex,
				Collection: col,
				IndexName:  name,
				Detail:     fmt.Sprintf("- drop obsolete index %s.%s", col, name),
			})
		}
	}
	return actions, nil
}

func loadDeclarativeSchemaFile(path string) (DeclarativeSchemaFile, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return DeclarativeSchemaFile{}, err
	}
	var out DeclarativeSchemaFile
	if err := json.Unmarshal(raw, &out); err != nil {
		return DeclarativeSchemaFile{}, fmt.Errorf("parse %s: %w", path, err)
	}
	if out.Collections == nil {
		out.Collections = map[string]DeclarativeCollectionSpec{}
	}
	return out, nil
}

func runSchemaCommand(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "Usage: lunadb schema <pull|diff|apply> [flags]")
		return 1
	}
	sub := args[0]
	rest := args[1:]

	switch sub {
	case "pull":
		fs := flag.NewFlagSet("lunadb schema pull", flag.ContinueOnError)
		fs.SetOutput(stderr)
		var dbOpts dbConnectOptions
		bindDBFlags(fs, &dbOpts)
		outFile := fs.String("out", "", "Optional file path to write lunadb.schema.json (defaults to stdout)")
		if err := fs.Parse(rest); err != nil {
			return 1
		}
		db, err := openDBClient(ctx, dbOpts)
		if err != nil {
			fmt.Fprintf(stderr, "connection error: %v\n", err)
			return 1
		}
		defer db.Close()

		state, _, err := pullLiveSchemaState(ctx, db)
		if err != nil {
			fmt.Fprintf(stderr, "schema pull failed: %v\n", err)
			return 1
		}
		encoded, err := json.MarshalIndent(state, "", "  ")
		if err != nil {
			fmt.Fprintf(stderr, "marshal error: %v\n", err)
			return 1
		}
		encoded = append(encoded, '\n')
		if strings.TrimSpace(*outFile) != "" {
			if err := os.WriteFile(*outFile, encoded, 0644); err != nil {
				fmt.Fprintf(stderr, "write %s failed: %v\n", *outFile, err)
				return 1
			}
			fmt.Fprintf(stderr, "Pulled live schema (%d collections) to %s\n", len(state.Collections), *outFile)
			return 0
		}
		_, _ = stdout.Write(encoded)
		return 0

	case "diff":
		fs := flag.NewFlagSet("lunadb schema diff", flag.ContinueOnError)
		fs.SetOutput(stderr)
		var dbOpts dbConnectOptions
		bindDBFlags(fs, &dbOpts)
		filePath := fs.String("file", "lunadb.schema.json", "Path to declarative schema JSON file")
		exitCode := fs.Bool("exit-code", false, "Return exit code 2 when drift is detected")
		output := fs.String("output", "text", "Output format: text|json")
		if err := fs.Parse(rest); err != nil {
			return 1
		}
		desired, err := loadDeclarativeSchemaFile(*filePath)
		if err != nil {
			fmt.Fprintf(stderr, "error: %v\n", err)
			return 1
		}
		db, err := openDBClient(ctx, dbOpts)
		if err != nil {
			fmt.Fprintf(stderr, "connection error: %v\n", err)
			return 1
		}
		defer db.Close()

		live, existingCols, err := pullLiveSchemaState(ctx, db)
		if err != nil {
			fmt.Fprintf(stderr, "schema diff failed: %v\n", err)
			return 1
		}
		actions, err := computeSchemaDiffPlan(desired, live, existingCols)
		if err != nil {
			fmt.Fprintf(stderr, "schema plan error: %v\n", err)
			return 1
		}

		if strings.EqualFold(*output, "json") {
			writePrettyJSON(stdout, map[string]any{
				"in_sync": len(actions) == 0,
				"changes": len(actions),
				"actions": actions,
			})
		} else if len(actions) == 0 {
			fmt.Fprintln(stdout, "0 changes — database schema and indexes match declarative specification.")
		} else {
			fmt.Fprintf(stdout, "Detected %d planned change(s):\n", len(actions))
			for _, a := range actions {
				fmt.Fprintf(stdout, "  %s\n", a.Detail)
			}
		}
		if len(actions) > 0 && *exitCode {
			return 2
		}
		return 0

	case "apply":
		fs := flag.NewFlagSet("lunadb schema apply", flag.ContinueOnError)
		fs.SetOutput(stderr)
		var dbOpts dbConnectOptions
		bindDBFlags(fs, &dbOpts)
		filePath := fs.String("file", "lunadb.schema.json", "Path to declarative schema JSON file")
		allowDropIndex := fs.Bool("allow-drop-index", false, "Permit dropping obsolete or replaced indexes")
		output := fs.String("output", "text", "Output format: text|json")
		if err := fs.Parse(rest); err != nil {
			return 1
		}
		desired, err := loadDeclarativeSchemaFile(*filePath)
		if err != nil {
			fmt.Fprintf(stderr, "error: %v\n", err)
			return 1
		}
		db, err := openDBClient(ctx, dbOpts)
		if err != nil {
			fmt.Fprintf(stderr, "connection error: %v\n", err)
			return 1
		}
		defer db.Close()

		live, existingCols, err := pullLiveSchemaState(ctx, db)
		if err != nil {
			fmt.Fprintf(stderr, "schema introspect failed: %v\n", err)
			return 1
		}
		actions, err := computeSchemaDiffPlan(desired, live, existingCols)
		if err != nil {
			fmt.Fprintf(stderr, "schema plan error: %v\n", err)
			return 1
		}

		applied := make([]SchemaPlanAction, 0, len(actions))
		skippedDrops := 0
		for _, a := range actions {
			switch a.Kind {
			case ActionCreateCollection:
				if err := db.CreateCollection(ctx, a.Collection); err != nil {
					fmt.Fprintf(stderr, "create collection %s failed: %v\n", a.Collection, err)
					return 1
				}
				applied = append(applied, a)

			case ActionCreateIndex:
				if _, err := db.CreateIndexEx(ctx, a.Collection, *a.Index); err != nil {
					fmt.Fprintf(stderr, "create index %s.%s failed: %v\n", a.Collection, a.IndexName, err)
					return 1
				}
				applied = append(applied, a)

			case ActionReplaceIndex:
				if !*allowDropIndex {
					fmt.Fprintf(stderr, "error: replacing modified index %s.%s requires --allow-drop-index\n", a.Collection, a.IndexName)
					return 1
				}
				if err := db.DeleteIndex(ctx, a.Collection, a.IndexName); err != nil {
					fmt.Fprintf(stderr, "drop old index %s.%s failed: %v\n", a.Collection, a.IndexName, err)
					return 1
				}
				if _, err := db.CreateIndexEx(ctx, a.Collection, *a.Index); err != nil {
					fmt.Fprintf(stderr, "recreate index %s.%s failed: %v\n", a.Collection, a.IndexName, err)
					return 1
				}
				applied = append(applied, a)

			case ActionSetSchema:
				if err := db.SetSchema(ctx, a.Collection, a.Schema); err != nil {
					fmt.Fprintf(stderr, "set schema %s failed: %v\n", a.Collection, err)
					return 1
				}
				applied = append(applied, a)

			case ActionDropIndex:
				if !*allowDropIndex {
					skippedDrops++
					continue
				}
				if err := db.DeleteIndex(ctx, a.Collection, a.IndexName); err != nil {
					fmt.Fprintf(stderr, "drop index %s.%s failed: %v\n", a.Collection, a.IndexName, err)
					return 1
				}
				applied = append(applied, a)
			}
		}

		if strings.EqualFold(*output, "json") {
			writePrettyJSON(stdout, map[string]any{
				"ok":            true,
				"applied_count": len(applied),
				"skipped_drops": skippedDrops,
				"applied":       applied,
			})
		} else {
			if len(applied) == 0 {
				fmt.Fprintln(stdout, "0 changes applied — schema is already up to date.")
			} else {
				fmt.Fprintf(stdout, "Applied %d change(s):\n", len(applied))
				for _, a := range applied {
					fmt.Fprintf(stdout, "  %s\n", a.Detail)
				}
			}
			if skippedDrops > 0 {
				fmt.Fprintf(stdout, "  (Skipped %d index drop(s); pass --allow-drop-index to remove obsolete indexes)\n", skippedDrops)
			}
		}
		return 0

	default:
		fmt.Fprintf(stderr, "unknown schema subcommand %q (expected pull, diff, apply)\n", sub)
		return 1
	}
}

// ============================================================================
// Direct Data-Plane Operations: query, explain, watch
// ============================================================================

func runQueryOrExplainCommand(ctx context.Context, forceExplain bool, args []string, stdout, stderr io.Writer) int {
	cmdName := "query"
	if forceExplain {
		cmdName = "explain"
	}
	fs := flag.NewFlagSet("lunadb "+cmdName, flag.ContinueOnError)
	fs.SetOutput(stderr)
	var dbOpts dbConnectOptions
	bindDBFlags(fs, &dbOpts)
	collection := fs.String("collection", "", "Target collection name")
	queryStr := fs.String("query", "{}", "JSON query specification (filter, search, vector_search, order_by, limit, ...)")
	var readPref string
	var minLSN uint64
	bindCausalReadFlags(fs, &readPref, &minLSN)
	if err := fs.Parse(args); err != nil {
		return 1
	}
	col := strings.TrimSpace(*collection)
	if col == "" {
		fmt.Fprintln(stderr, "error: --collection <name> is required")
		return 1
	}
	qMap, _, err := extjson.ParseDocumentBytes([]byte(*queryStr), extjson.Options{})
	if err != nil {
		fmt.Fprintf(stderr, "invalid --query JSON: %v\n", err)
		return 1
	}
	if rawF, ok := qMap["filter"].(map[string]any); ok {
		qMap["filter"] = normalizeCLIFilter(rawF)
	}
	if rp := strings.TrimSpace(readPref); rp != "" {
		qMap["read_preference"] = rp
	}
	if minLSN > 0 {
		qMap["min_lsn"] = int64(minLSN)
	}
	if forceExplain {
		qMap["explain"] = true
	}

	db, err := openDBClient(ctx, dbOpts)
	if err != nil {
		fmt.Fprintf(stderr, "connection error: %v\n", err)
		return 1
	}
	defer db.Close()

	docs, nextCur, exp, err := db.QueryPage(ctx, col, qMap)
	if err != nil {
		fmt.Fprintf(stderr, "%s failed: %v\n", cmdName, err)
		return 1
	}
	if forceExplain || exp != nil {
		writePrettyJSON(stdout, exp)
		return 0
	}
	if docs == nil {
		docs = []bson.M{}
	}
	writePrettyJSON(stdout, map[string]any{
		"ok":          true,
		"count":       len(docs),
		"results":     docs,
		"next_cursor": nextCur,
	})
	return 0
}

func runMutateCommand(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("lunadb mutate", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var dbOpts dbConnectOptions
	bindDBFlags(fs, &dbOpts)
	collection := fs.String("collection", "", "Target collection name")
	key := fs.String("key", "", "Document _id key")
	updateStr := fs.String("update", "", "Atomic update JSON document (e.g. '{\"$inc\":{\"views\":1}}')")
	condStr := fs.String("condition", "", "Optional CAS filter JSON condition")
	upsert := fs.Bool("upsert", false, "Insert document if key does not exist")
	returnDoc := fs.String("return-document", "after", "Return document mode: none | before | after")
	if err := fs.Parse(args); err != nil {
		return 1
	}
	col := strings.TrimSpace(*collection)
	if col == "" || strings.TrimSpace(*updateStr) == "" {
		fmt.Fprintln(stderr, "usage: lunadb mutate [flags] --collection <name> [--key <id>] --update '<json>' [--condition '<json>'] [--upsert] [--return-document after|before|none]")
		return 1
	}
	if strings.TrimSpace(*key) == "" && !*upsert {
		fmt.Fprintln(stderr, "error: --key is required unless --upsert is set")
		return 1
	}
	updateMap, _, err := extjson.ParseDocumentBytes([]byte(*updateStr), extjson.Options{})
	if err != nil {
		fmt.Fprintf(stderr, "invalid --update JSON: %v\n", err)
		return 1
	}
	var condMap map[string]any
	if strings.TrimSpace(*condStr) != "" {
		condMap, _, err = extjson.ParseDocumentBytes([]byte(*condStr), extjson.Options{})
		if err != nil {
			fmt.Fprintf(stderr, "invalid --condition JSON: %v\n", err)
			return 1
		}
		condMap = normalizeCLIFilter(condMap)
	}
	reqObj := map[string]any{
		"update":          updateMap,
		"upsert":          *upsert,
		"return_document": strings.TrimSpace(*returnDoc),
	}
	if len(condMap) > 0 {
		reqObj["condition"] = condMap
	}

	db, err := openDBClient(ctx, dbOpts)
	if err != nil {
		fmt.Fprintf(stderr, "connection error: %v\n", err)
		return 1
	}
	defer db.Close()

	res, err := db.Mutate(ctx, col, strings.TrimSpace(*key), reqObj)
	if err != nil {
		fmt.Fprintf(stderr, "mutate failed: %v\n", err)
		return 1
	}
	writePrettyJSON(stdout, res)
	return 0
}

func runWatchCommand(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("lunadb watch", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var dbOpts dbConnectOptions
	bindDBFlags(fs, &dbOpts)
	collections := fs.String("collections", "", "Comma-separated collection filter (empty = all authorized)")
	operations := fs.String("operations", "", "Comma-separated operation filter (insert,update,delete,collection_drop)")
	resumeAfter := fs.String("resume-after", "", "Optional resume token")
	fullDoc := fs.String("full-document", "always", "Payload mode: default|always|omit")
	maxEvents := fs.Int("max-events", 0, "Optional limit of events before exiting cleanly (0 = stream until Ctrl+C)")
	if err := fs.Parse(args); err != nil {
		return 1
	}

	opts := map[string]any{
		"full_document": strings.TrimSpace(*fullDoc),
	}
	if strings.TrimSpace(*collections) != "" {
		var cols []string
		for _, p := range strings.Split(*collections, ",") {
			if s := strings.TrimSpace(p); s != "" {
				cols = append(cols, s)
			}
		}
		opts["collections"] = cols
	}
	if strings.TrimSpace(*operations) != "" {
		var ops []string
		for _, p := range strings.Split(*operations, ",") {
			if s := strings.TrimSpace(p); s != "" {
				ops = append(ops, s)
			}
		}
		opts["operations"] = ops
	}
	if strings.TrimSpace(*resumeAfter) != "" {
		opts["resume_after"] = strings.TrimSpace(*resumeAfter)
	}

	db, err := openDBClient(ctx, dbOpts)
	if err != nil {
		fmt.Fprintf(stderr, "connection error: %v\n", err)
		return 1
	}
	defer db.Close()

	watchCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	enc := json.NewEncoder(stdout)
	enc.SetEscapeHTML(false)

	seen := 0
	err = db.Watch(watchCtx, opts, func(ev map[string]any) error {
		if err := enc.Encode(ev); err != nil {
			return err
		}
		seen++
		if *maxEvents > 0 && seen >= *maxEvents {
			cancel()
			return io.EOF
		}
		return nil
	})
	if err != nil && !errors.Is(err, io.EOF) && watchCtx.Err() == nil {
		fmt.Fprintf(stderr, "watch error: %v\n", err)
		return 1
	}
	return 0
}
