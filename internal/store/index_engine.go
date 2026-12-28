package store

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"regexp"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsontype"
	"go.mongodb.org/mongo-driver/bson/primitive"

	"lunadb/internal/globalconst"
	"lunadb/internal/storage"
)

// indexEntry represents one physical KV entry in NSIndex (0x02) or NSIndexCI (0x03).
type indexEntry struct {
	Key        []byte
	Value      []byte
	UniqueSpec *IndexSpec // non-nil iff this key enforces a UNIQUE constraint (no docID suffix)
}

// indexMutationPlan describes exact index deletions, unique checks, insertions, associative merges,
// and HNSW vector index specs requiring mutation for one document change.
type indexMutationPlan struct {
	Deletes       [][]byte
	UniqueDeletes [][]byte // UNIQUE keys deleted during BUILDING state; verified to belong to docID before Delete
	Puts          []indexEntry
	UniqueChecks  []indexEntry // subset of Puts whose Key must not belong to another docID
	Merges        []indexMergeOp
	VectorSpecs   []IndexSpec
}

// NormalizeIndexSpec validates and normalizes an IndexSpec (auto-generating Name, Type, directions, HasCI, FullText/Vector defaults).
func NormalizeIndexSpec(spec IndexSpec) (IndexSpec, error) {
	if len(spec.Fields) == 0 {
		return IndexSpec{}, fmt.Errorf("%w: index requires at least one field", ErrInvalidIndexField)
	}
	effType := spec.EffectiveType()
	switch effType {
	case IndexTypeBTree, IndexTypeFullText, IndexTypeVector:
	default:
		return IndexSpec{}, fmt.Errorf("%w: unsupported index type '%s' (must be 'btree', 'fulltext', or 'vector')", ErrInvalidIndexField, spec.Type)
	}
	spec.Type = effType

	seenFields := make(map[string]struct{}, len(spec.Fields))
	var nameParts []string
	var rawFieldNames []string
	for i := range spec.Fields {
		f := strings.TrimSpace(spec.Fields[i].Field)
		if f == "" {
			return IndexSpec{}, fmt.Errorf("%w: empty field name at position %d", ErrInvalidIndexField, i)
		}
		if _, dup := seenFields[f]; dup {
			return IndexSpec{}, fmt.Errorf("%w: duplicate field '%s' in index", ErrInvalidIndexField, f)
		}
		seenFields[f] = struct{}{}
		dir := strings.ToLower(strings.TrimSpace(spec.Fields[i].Direction))
		if dir == "" {
			dir = globalconst.SortAsc
		} else if dir != globalconst.SortAsc && dir != globalconst.SortDesc {
			return IndexSpec{}, fmt.Errorf("%w: invalid direction '%s' for field '%s'", ErrInvalidIndexField, dir, f)
		}
		if effType != IndexTypeBTree {
			dir = globalconst.SortAsc
		}
		spec.Fields[i].Field = f
		spec.Fields[i].Direction = dir
		nameParts = append(nameParts, f+"_"+dir)
		rawFieldNames = append(rawFieldNames, f)
	}
	if spec.TTLSeconds < 0 {
		return IndexSpec{}, fmt.Errorf("%w: ttl_seconds cannot be negative", ErrInvalidIndexField)
	}

	switch effType {
	case IndexTypeFullText:
		if spec.Unique || spec.TTLSeconds > 0 || len(spec.Include) > 0 || spec.Vector != nil {
			return IndexSpec{}, fmt.Errorf("%w: fulltext index cannot combine unique, ttl_seconds, include, or vector options", ErrInvalidIndexField)
		}
		ft := &FullTextIndexOptions{}
		if spec.FullText != nil {
			cp := *spec.FullText
			ft = &cp
		}
		lang := strings.ToLower(strings.TrimSpace(ft.Language))
		switch lang {
		case "", "none":
			ft.Language = "none"
		case "en", "es":
			ft.Language = lang
		default:
			return IndexSpec{}, fmt.Errorf("%w: unsupported fulltext language '%s' (must be 'none', 'en', or 'es')", ErrInvalidIndexField, ft.Language)
		}
		if ft.K1 == 0 {
			ft.K1 = defaultBM25K1
		} else if math.IsNaN(ft.K1) || math.IsInf(ft.K1, 0) || ft.K1 <= 0 || ft.K1 > 10 {
			return IndexSpec{}, fmt.Errorf("%w: fulltext k1 must be in (0, 10]", ErrInvalidIndexField)
		}
		if ft.B == 0 && spec.FullText == nil {
			ft.B = defaultBM25B
		} else if ft.B == 0 {
			ft.B = defaultBM25B
		} else if math.IsNaN(ft.B) || math.IsInf(ft.B, 0) || ft.B < 0 || ft.B > 1 {
			return IndexSpec{}, fmt.Errorf("%w: fulltext b must be in [0, 1]", ErrInvalidIndexField)
		}
		for wf, wv := range ft.Weights {
			if math.IsNaN(wv) || math.IsInf(wv, 0) || wv <= 0 || wv > 1000 {
				return IndexSpec{}, fmt.Errorf("%w: invalid fulltext weight for '%s' (must be in (0, 1000])", ErrInvalidIndexField, wf)
			}
		}
		spec.FullText = ft
		spec.HasCI = false
		if strings.TrimSpace(spec.Name) == "" {
			spec.Name = "idx_ft_" + strings.Join(rawFieldNames, "__")
		}
		return spec, nil

	case IndexTypeVector:
		if len(spec.Fields) != 1 {
			return IndexSpec{}, fmt.Errorf("%w: vector index must target exactly one field", ErrInvalidIndexField)
		}
		if spec.Vector == nil {
			return IndexSpec{}, fmt.Errorf("%w: vector index requires vector options (dimensions, metric)", ErrInvalidIndexField)
		}
		if spec.Unique || spec.TTLSeconds > 0 || len(spec.Include) > 0 || spec.Multikey || spec.FullText != nil {
			return IndexSpec{}, fmt.Errorf("%w: vector index cannot combine unique, ttl_seconds, include, multikey, or fulltext options", ErrInvalidIndexField)
		}
		vc := *spec.Vector
		if vc.Dimensions < 1 || vc.Dimensions > MaxVectorDimensions {
			return IndexSpec{}, fmt.Errorf("%w: vector dimensions %d out of range [1, %d]", ErrInvalidIndexField, vc.Dimensions, MaxVectorDimensions)
		}
		metric := strings.ToLower(strings.TrimSpace(vc.Metric))
		if metric == "" {
			metric = VectorMetricCosine
		}
		switch metric {
		case VectorMetricCosine, VectorMetricDot, VectorMetricL2:
			vc.Metric = metric
		default:
			return IndexSpec{}, fmt.Errorf("%w: invalid vector metric '%s' (must be 'cosine', 'dot', or 'l2')", ErrInvalidIndexField, vc.Metric)
		}
		quant := strings.ToLower(strings.TrimSpace(vc.Quantization))
		if quant == "" {
			quant = VectorQuantInt8
		}
		switch quant {
		case VectorQuantInt8, VectorQuantFloat16, VectorQuantFloat32:
			vc.Quantization = quant
		default:
			return IndexSpec{}, fmt.Errorf("%w: invalid vector quantization '%s' (must be 'int8', 'float16', or 'float32')", ErrInvalidIndexField, vc.Quantization)
		}
		if vc.M == 0 {
			vc.M = DefaultHNSWM
		} else if vc.M < 4 || vc.M > MaxHNSWM {
			return IndexSpec{}, fmt.Errorf("%w: vector HNSW m %d out of range [4, %d]", ErrInvalidIndexField, vc.M, MaxHNSWM)
		}
		if vc.EfConstruction == 0 {
			vc.EfConstruction = DefaultHNSWEfConstruct
		} else if vc.EfConstruction < 16 || vc.EfConstruction > MaxHNSWEfConstruct {
			return IndexSpec{}, fmt.Errorf("%w: vector HNSW ef_construction %d out of range [16, %d]", ErrInvalidIndexField, vc.EfConstruction, MaxHNSWEfConstruct)
		}
		spec.Vector = &vc
		spec.HasCI = false
		if strings.TrimSpace(spec.Name) == "" {
			spec.Name = "idx_vec_" + spec.Fields[0].Field
		}
		return spec, nil

	default: // IndexTypeBTree
		if spec.FullText != nil || spec.Vector != nil {
			return IndexSpec{}, fmt.Errorf("%w: btree index cannot define fulltext or vector options", ErrInvalidIndexField)
		}
		if spec.TTLSeconds > 0 && len(spec.Fields) != 1 {
			return IndexSpec{}, fmt.Errorf("%w: TTL index must be defined on a single DateTime field", ErrInvalidIndexField)
		}
		if strings.TrimSpace(spec.Name) == "" {
			if len(spec.Fields) == 1 && spec.Fields[0].Direction == globalconst.SortAsc && !spec.Unique && len(spec.PartialFilter) == 0 && spec.TTLSeconds == 0 && len(spec.Include) == 0 {
				spec.Name = spec.Fields[0].Field
			} else {
				spec.Name = "idx_" + strings.Join(nameParts, "__")
			}
		}
		// Enable auxiliary case-folded index (_idx_ci_) automatically for single-field ASC indexes (or leftmost ASC field)
		// so LIKE 'prefix%' works in O(1) per index without altering case-sensitive semantics.
		spec.HasCI = len(spec.Fields) >= 1 && spec.Fields[0].Direction == globalconst.SortAsc && spec.TTLSeconds == 0
		return spec, nil
	}
}

// extractFieldValues extracts scalar value(s) for a single field path from rawBSON.
// When multikey is true and the field is a BSON Array, returns all distinct scalar elements (capped at DefaultMaxMultikeyElements).
func extractFieldValues(docID string, raw bson.Raw, field string, multikey bool) (vals []any, isArray bool, err error) {
	if len(raw) > 0 {
		var rv bson.RawValue
		var lErr error
		if strings.IndexByte(field, '.') < 0 {
			rv, lErr = raw.LookupErr(field)
		} else {
			rv, lErr = raw.LookupErr(strings.Split(field, ".")...)
		}
		if lErr == nil && rv.Type != bsontype.Null && rv.Type != bsontype.Undefined {
			if rv.Type == bsontype.Array {
				if !multikey {
					return nil, false, nil // Non-multikey index skips arrays
				}
				arrRaw := bson.Raw(rv.Value)
				elems, eErr := arrRaw.Values()
				if eErr != nil || len(elems) == 0 {
					return []any{storage.IndexNull()}, true, nil
				}
				out := make([]any, 0, min(len(elems), 64))
				seen := make(map[string]struct{}, min(len(elems), 64))
				for _, el := range elems {
					sVal, ok := extractScalarRawValue(el)
					if !ok {
						continue
					}
					enc := storage.EncodeScalar(sVal, false)
					if len(enc) == 0 {
						continue
					}
					tok := string(enc)
					if _, dup := seen[tok]; dup {
						continue
					}
					seen[tok] = struct{}{}
					out = append(out, sVal)
					if len(out) > DefaultMaxMultikeyElements {
						return nil, true, fmt.Errorf("%w: multikey array on '%s' exceeds %d elements", ErrResourceExhausted, field, DefaultMaxMultikeyElements)
					}
				}
				if len(out) == 0 {
					return []any{storage.IndexNull()}, true, nil
				}
				return out, true, nil
			}
			if sVal, ok := extractScalarRawValue(rv); ok {
				return []any{sVal}, false, nil
			}
			return nil, false, nil // Non-scalar (embedded document/binary) skipped
		}
	}
	if field == globalconst.ID && docID != "" {
		return []any{docID}, false, nil
	}
	return []any{storage.IndexNull()}, false, nil
}

func extractScalarRawValue(rv bson.RawValue) (any, bool) {
	switch rv.Type {
	case bsontype.Double:
		return rv.Double(), true
	case bsontype.String:
		return rv.StringValue(), true
	case bsontype.Int32:
		return int64(rv.Int32()), true
	case bsontype.Int64:
		return rv.Int64(), true
	case bsontype.Boolean:
		return rv.Boolean(), true
	case bsontype.DateTime:
		return rv.Time().UTC(), true
	case bsontype.Null, bsontype.Undefined:
		return storage.IndexNull(), true
	default:
		return nil, false
	}
}

// buildCoveringBSON projects ONLY the indexed fields + Include fields + _id into a small BSON document
// stored inside the index value for true Index-Only / Covering Scans.
func buildCoveringBSON(docID string, raw bson.Raw, spec IndexSpec) ([]byte, error) {
	if len(spec.Include) == 0 {
		return nil, nil
	}
	var doc bson.M
	if err := bson.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	cov := make(bson.M, len(spec.Include)+len(spec.Fields)+1)
	cov[globalconst.ID] = docID
	for _, f := range spec.Fields {
		if v, ok := getNestedMapValue(doc, f.Field); ok {
			setNestedMapValue(cov, f.Field, v)
		}
	}
	for _, inc := range spec.Include {
		if !strings.ContainsRune(inc, '.') {
			if v, ok := doc[inc]; ok {
				cov[inc] = v
			}
			continue
		}
		extractNestedPathInto(doc, cov, strings.Split(inc, "."))
	}
	return bson.Marshal(cov)
}

func extractNestedPathInto(src any, dst bson.M, parts []string) {
	if len(parts) == 0 || src == nil || dst == nil {
		return
	}
	key := parts[0]
	var m map[string]any
	switch tv := src.(type) {
	case bson.M:
		m = tv
	case map[string]any:
		m = tv
	default:
		return
	}
	nextVal, exists := m[key]
	if !exists {
		return
	}
	if len(parts) == 1 {
		dst[key] = nextVal
		return
	}
	switch arr := nextVal.(type) {
	case bson.A:
		dstArr, _ := dst[key].(bson.A)
		if len(dstArr) != len(arr) {
			grown := make(bson.A, len(arr))
			copy(grown, dstArr)
			dstArr = grown
		}
		anyExtracted := false
		for i, elem := range arr {
			subDst, ok := dstArr[i].(bson.M)
			if !ok {
				subDst = make(bson.M)
			}
			extractNestedPathInto(elem, subDst, parts[1:])
			if len(subDst) > 0 {
				dstArr[i] = subDst
				anyExtracted = true
			}
		}
		if anyExtracted {
			dst[key] = dstArr
		}
	case []any:
		dstArr, _ := dst[key].(bson.A)
		if len(dstArr) != len(arr) {
			grown := make(bson.A, len(arr))
			copy(grown, dstArr)
			dstArr = grown
		}
		anyExtracted := false
		for i, elem := range arr {
			subDst, ok := dstArr[i].(bson.M)
			if !ok {
				subDst = make(bson.M)
			}
			extractNestedPathInto(elem, subDst, parts[1:])
			if len(subDst) > 0 {
				dstArr[i] = subDst
				anyExtracted = true
			}
		}
		if anyExtracted {
			dst[key] = dstArr
		}
	case bson.M, map[string]any:
		subDst, ok := dst[key].(bson.M)
		if !ok {
			subDst = make(bson.M)
		}
		extractNestedPathInto(nextVal, subDst, parts[1:])
		if len(subDst) > 0 {
			dst[key] = subDst
		}
	}
}

func getNestedMapValue(doc bson.M, path string) (any, bool) {
	if !strings.ContainsRune(path, '.') {
		v, ok := doc[path]
		return v, ok
	}
	parts := strings.Split(path, ".")
	var curr any = doc
	for _, p := range parts {
		m, ok := curr.(bson.M)
		if !ok {
			if m2, ok2 := curr.(map[string]any); ok2 {
				m = m2
			} else {
				return nil, false
			}
		}
		next, exists := m[p]
		if !exists {
			return nil, false
		}
		curr = next
	}
	return curr, true
}

func setNestedMapValue(dst bson.M, path string, val any) {
	if !strings.ContainsRune(path, '.') {
		dst[path] = val
		return
	}
	parts := strings.Split(path, ".")
	curr := dst
	for i := 0; i < len(parts)-1; i++ {
		next, ok := curr[parts[i]].(bson.M)
		if !ok {
			next = make(bson.M)
			curr[parts[i]] = next
		}
		curr = next
	}
	curr[parts[len(parts)-1]] = val
}

// buildEntriesForIndex generates all NSIndex (0x02) and NSIndexCI (0x03) entries for a single document + IndexSpec.
func buildEntriesForIndex(colID uint32, docID string, rawDoc []byte, spec IndexSpec) ([]indexEntry, error) {
	if len(spec.PartialFilter) > 0 {
		if !MatchesPartialFilter(bson.Raw(rawDoc), spec.PartialFilter) {
			return nil, nil
		}
	}

	raw := bson.Raw(rawDoc)
	numFields := len(spec.Fields)
	fieldVals := make([][]any, numFields)
	arrayFieldCount := 0
	for i, f := range spec.Fields {
		vals, isArr, err := extractFieldValues(docID, raw, f.Field, spec.Multikey)
		if err != nil {
			return nil, err
		}
		if len(vals) == 0 {
			return nil, nil // Unindexable non-scalar field -> skip index entry cleanly
		}
		if isArr {
			arrayFieldCount++
			if arrayFieldCount > 1 {
				return nil, fmt.Errorf("%w: cannot index parallel arrays in composite index '%s'", ErrInvalidIndexField, spec.Name)
			}
		}
		fieldVals[i] = vals
	}

	var coveringRaw []byte
	if len(spec.Include) > 0 {
		var cErr error
		coveringRaw, cErr = buildCoveringBSON(docID, raw, spec)
		if cErr != nil {
			return nil, cErr
		}
	}

	// Build Cartesian tuples (at most 1 array field, so total tuples == len(arrayField) or 1).
	tuples := [][]any{{}}
	for _, vals := range fieldVals {
		next := make([][]any, 0, len(tuples)*len(vals))
		for _, base := range tuples {
			for _, v := range vals {
				row := make([]any, len(base)+1)
				copy(row, base)
				row[len(base)] = v
				next = append(next, row)
			}
		}
		tuples = next
	}

	descFlags := spec.DescFlags()
	hdr02 := storage.EncodeIndexPrefixHeader(storage.NSIndex, colID, spec.ID)
	entries := make([]indexEntry, 0, len(tuples)*2)
	specCopy := spec

	for _, tup := range tuples {
		encodedTuple, hasNull, ok := storage.EncodeCompositeTuple(tup, descFlags)
		if !ok {
			continue
		}
		enforceUnique := spec.Unique && (!hasNull || !spec.NullsDistinct())
		if enforceUnique {
			key := make([]byte, 9+len(encodedTuple))
			copy(key, hdr02)
			copy(key[9:], encodedTuple)
			if len(key) > MaxKeySize {
				return nil, fmt.Errorf("%w: unique index key on '%s' exceeds %d bytes", ErrInvalidKey, spec.Name, MaxKeySize)
			}
			entries = append(entries, indexEntry{
				Key:        key,
				Value:      storage.EncodeUniqueValue(docID, coveringRaw),
				UniqueSpec: &specCopy,
			})
		} else {
			key := make([]byte, 9+len(encodedTuple)+len(docID))
			copy(key, hdr02)
			copy(key[9:], encodedTuple)
			copy(key[9+len(encodedTuple):], docID)
			if len(key) > MaxKeySize {
				return nil, fmt.Errorf("%w: index key on '%s' exceeds %d bytes", ErrInvalidKey, spec.Name, MaxKeySize)
			}
			entries = append(entries, indexEntry{
				Key:   key,
				Value: storage.EncodeCoveringValue(coveringRaw),
			})
		}

		// Auxiliary Case-Insensitive Prefix Index (0x03) on leftmost field when string
		if spec.HasCI && len(tup) > 0 {
			if ciKey, isStr := storage.EncodeCIKey(colID, spec.ID, tup[0], docID); isStr {
				if len(ciKey) > MaxKeySize {
					return nil, fmt.Errorf("%w: case-insensitive index key on '%s' exceeds %d bytes", ErrInvalidKey, spec.Name, MaxKeySize)
				}
				entries = append(entries, indexEntry{
					Key:   ciKey,
					Value: nil,
				})
			}
		}
	}

	return entries, nil
}

func computeIndexPlanWithBuildCheck(
	colID uint32,
	docID string,
	oldRaw []byte, hadOld bool,
	newRaw []byte, hasNew bool,
	specs []IndexSpec,
	hasBuildMarker func(bKey []byte) (bool, error),
) (indexMutationPlan, error) {
	var plan indexMutationPlan
	if len(specs) == 0 {
		return plan, nil
	}

	for _, spec := range specs {
		switch spec.EffectiveType() {
		case IndexTypeFullText:
			effHadOld := hadOld
			var bKey []byte
			var markerPresent bool
			if spec.State == IndexStateBuilding && hasBuildMarker != nil {
				bKey = encodeFullTextBuildMarkerKey(colID, spec.ID, docID)
				var mErr error
				markerPresent, mErr = hasBuildMarker(bKey)
				if mErr != nil {
					return plan, mErr
				}
				effHadOld = hadOld && markerPresent
			}
			if err := appendFullTextPlanForIndex(colID, docID, oldRaw, effHadOld, newRaw, hasNew, spec, &plan); err != nil {
				return plan, err
			}
			if len(bKey) > 0 {
				if hasNew && !markerPresent {
					plan.Puts = append(plan.Puts, indexEntry{Key: bKey, Value: []byte{1}})
				} else if !hasNew && markerPresent {
					plan.Deletes = append(plan.Deletes, bKey)
				}
			}
			continue

		case IndexTypeVector:
			var oldVec, newVec []float32
			var hadOldVec, hasNewVec bool
			if hadOld {
				if ov, okV, oErr := extractVectorFromBSON(oldRaw, spec); oErr == nil && okV {
					oldVec = ov
					hadOldVec = true
				}
			}
			if hasNew {
				nv, okV, nErr := extractVectorFromBSON(newRaw, spec)
				if nErr != nil {
					return plan, nErr
				}
				newVec = nv
				hasNewVec = okV
			}
			if !hadOldVec && !hasNewVec && spec.State != IndexStateBuilding {
				continue
			}
			if hadOldVec && hasNewVec && spec.State != IndexStateBuilding && vectorsEqualExact(oldVec, newVec) {
				continue
			}
			if !hadOld && !hasNewVec {
				continue
			}
			plan.VectorSpecs = append(plan.VectorSpecs, spec)
			continue
		}

		var oldEntries, newEntries []indexEntry
		var err error
		if hadOld {
			oldEntries, err = buildEntriesForIndex(colID, docID, oldRaw, spec)
			if err != nil {
				return plan, err
			}
		}
		if hasNew {
			newEntries, err = buildEntriesForIndex(colID, docID, newRaw, spec)
			if err != nil {
				return plan, err
			}
		}

		isBuildingUnique := spec.Unique && spec.State == IndexStateBuilding

		// Fast path: single entry identical key & value -> 0 index writes!
		// Never skip UNIQUE verification while an index is still BUILDING.
		if !isBuildingUnique && len(oldEntries) == 1 && len(newEntries) == 1 &&
			bytes.Equal(oldEntries[0].Key, newEntries[0].Key) &&
			bytes.Equal(oldEntries[0].Value, newEntries[0].Value) {
			continue
		}

		newByKey := make(map[string]indexEntry, len(newEntries))
		for _, ne := range newEntries {
			newByKey[string(ne.Key)] = ne
		}
		oldByKey := make(map[string]indexEntry, len(oldEntries))
		for _, oe := range oldEntries {
			kStr := string(oe.Key)
			oldByKey[kStr] = oe
			if _, stillPresent := newByKey[kStr]; !stillPresent {
				if isBuildingUnique && oe.UniqueSpec != nil {
					plan.UniqueDeletes = append(plan.UniqueDeletes, oe.Key)
				} else {
					plan.Deletes = append(plan.Deletes, oe.Key)
				}
			}
		}
		for _, ne := range newEntries {
			kStr := string(ne.Key)
			oe, existed := oldByKey[kStr]
			if !isBuildingUnique && existed && bytes.Equal(oe.Value, ne.Value) {
				continue
			}
			if !(isBuildingUnique && existed && bytes.Equal(oe.Value, ne.Value)) || ne.UniqueSpec != nil {
				plan.Puts = append(plan.Puts, ne)
			}
			if ne.UniqueSpec != nil {
				if !existed || isBuildingUnique {
					plan.UniqueChecks = append(plan.UniqueChecks, ne)
				}
			}
		}
	}
	return plan, nil
}

// collectCandidateUniqueKeys extracts candidate UNIQUE index keys for lock acquisition BEFORE reading live DB.
func collectCandidateUniqueKeys(colID uint32, docID string, rawDoc []byte, specs []IndexSpec) [][]byte {
	var keys [][]byte
	for _, spec := range specs {
		if !spec.Unique || spec.EffectiveType() != IndexTypeBTree {
			continue
		}
		entries, err := buildEntriesForIndex(colID, docID, rawDoc, spec)
		if err != nil {
			continue
		}
		for _, e := range entries {
			if e.UniqueSpec != nil {
				keys = append(keys, e.Key)
			}
		}
	}
	return keys
}

// verifyAndApplyIndexPlan checks UNIQUE constraints inside an indexed TrackedBatch and writes all index diffs & BM25 merges.
func verifyAndApplyIndexPlan(tb *TrackedBatch, docID string, plan indexMutationPlan) error {
	for _, uCheck := range plan.UniqueChecks {
		existingVal, found, err := tb.Get(uCheck.Key)
		if err != nil {
			return err
		}
		if found {
			existingDocID, _, decErr := storage.DecodeUniqueValue(existingVal)
			if decErr == nil && existingDocID != docID {
				return &UniqueViolationError{
					Index:  uCheck.UniqueSpec.Name,
					Fields: uCheck.UniqueSpec.FieldNames(),
				}
			}
		}
	}
	for _, delKey := range plan.UniqueDeletes {
		existingVal, found, err := tb.Get(delKey)
		if err != nil {
			return err
		}
		if found {
			existingDocID, _, decErr := storage.DecodeUniqueValue(existingVal)
			if decErr == nil && existingDocID == docID {
				if err := tb.Delete(delKey); err != nil {
					return err
				}
			}
		}
	}
	for _, delKey := range plan.Deletes {
		if err := tb.Delete(delKey); err != nil {
			return err
		}
	}
	for _, put := range plan.Puts {
		if err := tb.Set(put.Key, put.Value); err != nil {
			return err
		}
	}
	for _, m := range plan.Merges {
		if err := tb.Merge(m.Key, m.Value); err != nil {
			return err
		}
	}
	return nil
}

// =========================================================================
// PARTIAL INDEX FILTER EVALUATOR (STRICT BSON SEMANTICS)
// =========================================================================

const maxFilterDepth = 32

// MatchesPartialFilter evaluates a LunaDB filter map against a raw BSON document for partial indexes.
func MatchesPartialFilter(raw bson.Raw, filter map[string]any) bool {
	return matchesPartialFilterDepth(raw, filter, 0)
}

func matchesPartialFilterDepth(raw bson.Raw, filter map[string]any, depth int) bool {
	if depth > maxFilterDepth {
		return false
	}
	if len(filter) == 0 {
		return true
	}
	if andRaw, ok := filter[globalconst.OpAnd]; ok {
		for _, sub := range toAnySlice(andRaw) {
			if sm, isM := toFilterMap(sub); !isM || !matchesPartialFilterDepth(raw, sm, depth+1) {
				return false
			}
		}
		return true
	}
	if orRaw, ok := filter[globalconst.OpOr]; ok {
		conds := toAnySlice(orRaw)
		if len(conds) == 0 {
			return false
		}
		for _, sub := range conds {
			if sm, isM := toFilterMap(sub); isM && matchesPartialFilterDepth(raw, sm, depth+1) {
				return true
			}
		}
		return false
	}
	if notRaw, ok := filter[globalconst.OpNot]; ok {
		if sm, isM := toFilterMap(notRaw); isM {
			return !matchesPartialFilterDepth(raw, sm, depth+1)
		}
		return false
	}

	field, fOk := filter["field"].(string)
	op, oOk := filter["op"].(string)
	if !fOk || !oOk {
		// Also support shorthand equality map (e.g. {"active": true, "tier": "pro"}) when not a LunaDB AST leaf.
		if _, hasField := filter["field"]; hasField {
			return false
		}
		if _, hasOp := filter["op"]; hasOp {
			return false
		}
		for k, v := range filter {
			if !matchesPartialFilterDepth(raw, map[string]any{"field": k, "op": globalconst.OpEqual, "value": v}, depth+1) {
				return false
			}
		}
		return true
	}
	target := filter["value"]

	var rv bson.RawValue
	var lErr error
	if strings.IndexByte(field, '.') < 0 {
		rv, lErr = raw.LookupErr(field)
	} else {
		rv, lErr = raw.LookupErr(strings.Split(field, ".")...)
	}
	isNull := lErr != nil || rv.Type == bsontype.Null || rv.Type == bsontype.Undefined

	switch op {
	case globalconst.OpIsNull:
		return isNull
	case globalconst.OpIsNotNull:
		return !isNull
	}
	if isNull {
		if op == globalconst.OpEqual && target == nil {
			return true
		}
		if op == globalconst.OpNotEqual && target != nil {
			return true
		}
		return false
	}
	docVal, ok := extractScalarRawValue(rv)
	if !ok {
		return false
	}
	switch op {
	case globalconst.OpEqual:
		cmp, sameCat := compareScalars(docVal, target)
		return sameCat && cmp == 0
	case globalconst.OpNotEqual:
		cmp, sameCat := compareScalars(docVal, target)
		return !sameCat || cmp != 0
	case globalconst.OpGreaterThan:
		cmp, sameCat := compareScalars(docVal, target)
		return sameCat && cmp > 0
	case globalconst.OpGreaterThanOrEqual:
		cmp, sameCat := compareScalars(docVal, target)
		return sameCat && cmp >= 0
	case globalconst.OpLessThan:
		cmp, sameCat := compareScalars(docVal, target)
		return sameCat && cmp < 0
	case globalconst.OpLessThanOrEqual:
		cmp, sameCat := compareScalars(docVal, target)
		return sameCat && cmp <= 0
	case globalconst.OpIn:
		for _, elem := range toAnySlice(target) {
			cmp, sameCat := compareScalars(docVal, elem)
			if sameCat && cmp == 0 {
				return true
			}
		}
		return false
	case globalconst.OpBetween:
		bounds := toAnySlice(target)
		if len(bounds) != 2 {
			return false
		}
		c1, ok1 := compareScalars(docVal, bounds[0])
		c2, ok2 := compareScalars(docVal, bounds[1])
		return ok1 && ok2 && c1 >= 0 && c2 <= 0
	case globalconst.OpLike:
		ds, ok1 := docVal.(string)
		pat, ok2 := target.(string)
		if !ok1 || !ok2 {
			return false
		}
		expr := "(?i)^" + strings.ReplaceAll(regexp.QuoteMeta(pat), "%", ".*") + "$"
		re, err := regexp.Compile(expr)
		return err == nil && re.MatchString(ds)
	default:
		return false
	}
}

func compareScalars(a, b any) (int, bool) {
	ea := storage.EncodeScalar(a, false)
	eb := storage.EncodeScalar(b, false)
	if len(ea) == 0 || len(eb) == 0 {
		return 0, false
	}
	if ea[0] != eb[0] {
		return 0, false
	}
	return bytes.Compare(ea, eb), true
}

func toFilterMap(v any) (map[string]any, bool) {
	switch m := v.(type) {
	case map[string]any:
		return m, true
	case bson.M:
		return m, true
	case bson.D:
		return m.Map(), true
	default:
		return nil, false
	}
}

func toAnySlice(v any) []any {
	switch s := v.(type) {
	case []any:
		return s
	case bson.A:
		return s
	default:
		return nil
	}
}

// Helper for numeric comparison avoiding unused math warning if needed.
var _ = math.IsNaN
var _ = primitive.DateTime(0)
var _ = binary.BigEndian
var _ = time.UTC
