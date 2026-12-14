package store

import (
	"bytes"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsontype"
	"go.mongodb.org/mongo-driver/bson/primitive"

	"lunadb/internal/globalconst"
	"lunadb/internal/protocol"
	"lunadb/internal/storage"
)

// UpdateDiff records the logical field-level delta applied by an UpdatePlan (reused by Change Streams CDC).
type UpdateDiff struct {
	UpdatedFields map[string]any `bson:"updated_fields,omitempty" json:"updated_fields,omitempty"`
	RemovedFields []string       `bson:"removed_fields,omitempty" json:"removed_fields,omitempty"`
}

type atomicOpKind uint8

const (
	atomicOpSet atomicOpKind = iota + 1
	atomicOpUnset
	atomicOpInc
	atomicOpMin
	atomicOpMax
	atomicOpPush
	atomicOpAddToSet
	atomicOpPull
)

type compiledFieldOp struct {
	kind      atomicOpKind
	path      string
	segments  []string
	val       any
	eachVals  []any
	hasSlice  bool
	sliceN    int
	pullMatch func(elem any) bool
}

// UpdatePlan is a validated, deterministic update specification supporting both legacy v2.1 shallow merges
// (no $-prefixed keys) and v2.2+ atomic in-place operators ($set, $unset, $inc, $min, $max, $push, $addToSet, $pull).
type UpdatePlan struct {
	operatorMode bool
	legacyFields bson.D
	ops          []compiledFieldOp
}

// IsOperatorMode reports whether this plan uses $-prefixed atomic operators rather than a legacy v2.1 merge.
func (p *UpdatePlan) IsOperatorMode() bool {
	return p != nil && p.operatorMode
}

// MutateOptions configures an atomic single-RTT conditional update/upsert (CmdCollectionItemMutate = 38).
type MutateOptions struct {
	Update         *UpdatePlan
	Condition      map[string]any
	Upsert         bool
	ReturnDocument string // "after" (default), "before", or "none"
}

// MutateResult reports the outcome of a single-document atomic Mutate operation.
type MutateResult struct {
	Matched   bool
	Modified  bool
	Upserted  bool
	Exists    bool
	Key       string
	CommitLSN uint64
	Document  []byte
	Diff      *UpdateDiff
}

// CompileUpdateSpec parses, validates, and compiles a raw BSON update payload into an UpdatePlan.
func CompileUpdateSpec(rawPatch []byte) (*UpdatePlan, error) {
	if len(rawPatch) < 5 {
		return nil, fmt.Errorf("%w: malformed or empty BSON update payload", ErrInvalidUpdateOp)
	}
	raw := bson.Raw(rawPatch)
	if err := checkNoDuplicateBSONKeys(raw, ""); err != nil {
		if svErr, ok := err.(*SchemaViolationError); ok && svErr.Rule == "type" {
			return nil, fmt.Errorf("%w: %v", ErrInvalidUpdateOp, err)
		}
		return nil, err
	}
	elems, err := raw.Elements()
	if err != nil {
		return nil, fmt.Errorf("%w: invalid BSON update payload: %v", ErrInvalidUpdateOp, err)
	}

	hasDollar := false
	hasPlain := false
	for _, el := range elems {
		k := el.Key()
		if strings.HasPrefix(k, "$") {
			hasDollar = true
		} else {
			hasPlain = true
		}
	}
	if hasDollar && hasPlain {
		return nil, fmt.Errorf("%w: cannot mix $-operators and plain fields in the same update document", ErrInvalidUpdateOp)
	}

	if !hasDollar {
		legacy := make(bson.D, 0, len(elems))
		for _, el := range elems {
			k := el.Key()
			if k == globalconst.ID || k == globalconst.CREATED_AT || k == globalconst.UPDATED_AT {
				continue
			}
			val, decErr := decodeRawValueOrdered(el.Value())
			if decErr != nil {
				return nil, fmt.Errorf("%w: invalid value for field '%s': %v", ErrInvalidUpdateOp, k, decErr)
			}
			legacy = append(legacy, bson.E{Key: k, Value: val})
		}
		return &UpdatePlan{
			operatorMode: false,
			legacyFields: legacy,
		}, nil
	}

	var ops []compiledFieldOp
	for _, opElem := range elems {
		opName := opElem.Key()
		opVal := opElem.Value()
		if opVal.Type != bsontype.EmbeddedDocument {
			return nil, fmt.Errorf("%w: operator '%s' requires an embedded document operand", ErrInvalidUpdateOp, opName)
		}
		subElems, subErr := opVal.Document().Elements()
		if subErr != nil {
			return nil, fmt.Errorf("%w: malformed operand for '%s'", ErrInvalidUpdateOp, opName)
		}
		if len(subElems) == 0 {
			return nil, fmt.Errorf("%w: operator '%s' cannot have an empty operand document", ErrInvalidUpdateOp, opName)
		}

		switch opName {
		case "$set":
			for _, fe := range subElems {
				segs, pErr := validateUpdateFieldPath(fe.Key())
				if pErr != nil {
					return nil, pErr
				}
				val, dErr := decodeRawValueOrdered(fe.Value())
				if dErr != nil {
					return nil, fmt.Errorf("%w: invalid $set value at '%s': %v", ErrInvalidUpdateOp, fe.Key(), dErr)
				}
				ops = append(ops, compiledFieldOp{
					kind:     atomicOpSet,
					path:     fe.Key(),
					segments: segs,
					val:      val,
				})
			}

		case "$unset":
			for _, fe := range subElems {
				segs, pErr := validateUpdateFieldPath(fe.Key())
				if pErr != nil {
					return nil, pErr
				}
				ops = append(ops, compiledFieldOp{
					kind:     atomicOpUnset,
					path:     fe.Key(),
					segments: segs,
				})
			}

		case "$inc":
			for _, fe := range subElems {
				segs, pErr := validateUpdateFieldPath(fe.Key())
				if pErr != nil {
					return nil, pErr
				}
				numVal, nErr := decodeStrictFiniteNumeric(fe.Key(), fe.Value())
				if nErr != nil {
					return nil, nErr
				}
				ops = append(ops, compiledFieldOp{
					kind:     atomicOpInc,
					path:     fe.Key(),
					segments: segs,
					val:      numVal,
				})
			}

		case "$min", "$max":
			kind := atomicOpMin
			if opName == "$max" {
				kind = atomicOpMax
			}
			for _, fe := range subElems {
				segs, pErr := validateUpdateFieldPath(fe.Key())
				if pErr != nil {
					return nil, pErr
				}
				sVal, sErr := decodeStrictComparableScalar(fe.Key(), fe.Value())
				if sErr != nil {
					return nil, sErr
				}
				ops = append(ops, compiledFieldOp{
					kind:     kind,
					path:     fe.Key(),
					segments: segs,
					val:      sVal,
				})
			}

		case "$push":
			for _, fe := range subElems {
				segs, pErr := validateUpdateFieldPath(fe.Key())
				if pErr != nil {
					return nil, pErr
				}
				eachVals, hasSlice, sliceN, pushErr := parsePushOperand(fe.Key(), fe.Value())
				if pushErr != nil {
					return nil, pushErr
				}
				ops = append(ops, compiledFieldOp{
					kind:     atomicOpPush,
					path:     fe.Key(),
					segments: segs,
					eachVals: eachVals,
					hasSlice: hasSlice,
					sliceN:   sliceN,
				})
			}

		case "$addToSet":
			for _, fe := range subElems {
				segs, pErr := validateUpdateFieldPath(fe.Key())
				if pErr != nil {
					return nil, pErr
				}
				eachVals, addErr := parseAddToSetOperand(fe.Key(), fe.Value())
				if addErr != nil {
					return nil, addErr
				}
				ops = append(ops, compiledFieldOp{
					kind:     atomicOpAddToSet,
					path:     fe.Key(),
					segments: segs,
					eachVals: eachVals,
				})
			}

		case "$pull":
			for _, fe := range subElems {
				segs, pErr := validateUpdateFieldPath(fe.Key())
				if pErr != nil {
					return nil, pErr
				}
				matcher, pullErr := compilePullMatcher(fe.Key(), fe.Value())
				if pullErr != nil {
					return nil, pullErr
				}
				ops = append(ops, compiledFieldOp{
					kind:      atomicOpPull,
					path:      fe.Key(),
					segments:  segs,
					pullMatch: matcher,
				})
			}

		default:
			return nil, fmt.Errorf("%w: unsupported update operator '%s'", ErrInvalidUpdateOp, opName)
		}
	}

	// Sort operations canonically by path and check for duplicate or ancestor/descendant path conflicts.
	sort.Slice(ops, func(i, j int) bool {
		return ops[i].path < ops[j].path
	})
	for i := 0; i < len(ops); i++ {
		for j := i + 1; j < len(ops); j++ {
			if ops[i].path == ops[j].path {
				return nil, fmt.Errorf("%w: conflicting operators targeting identical path '%s'", ErrInvalidUpdateOp, ops[i].path)
			}
			if strings.HasPrefix(ops[j].path, ops[i].path+".") {
				return nil, fmt.Errorf("%w: conflicting operators targeting overlapping paths '%s' and '%s'", ErrInvalidUpdateOp, ops[i].path, ops[j].path)
			}
		}
	}

	return &UpdatePlan{
		operatorMode: true,
		ops:          ops,
	}, nil
}

func validateUpdateFieldPath(path string) ([]string, error) {
	if path == "" {
		return nil, fmt.Errorf("%w: field path cannot be empty", ErrInvalidUpdatePath)
	}
	if strings.ContainsRune(path, 0) {
		return nil, fmt.Errorf("%w: field path cannot contain NUL byte", ErrInvalidUpdatePath)
	}
	segs := strings.Split(path, ".")
	if len(segs) > MaxUpdatePathDepth {
		return nil, fmt.Errorf("%w: field path '%s' depth (%d) exceeds maximum (%d)", ErrInvalidUpdatePath, path, len(segs), MaxUpdatePathDepth)
	}
	for _, s := range segs {
		if s == "" {
			return nil, fmt.Errorf("%w: field path '%s' contains empty segment", ErrInvalidUpdatePath, path)
		}
		if strings.HasPrefix(s, "$") {
			return nil, fmt.Errorf("%w: field segment '%s' in '%s' cannot start with '$'", ErrInvalidUpdatePath, s, path)
		}
	}
	root := segs[0]
	if root == globalconst.ID || root == globalconst.CREATED_AT || root == globalconst.UPDATED_AT {
		return nil, fmt.Errorf("%w: field '%s' is system-managed and immutable", ErrImmutableField, root)
	}
	return segs, nil
}

func decodeStrictFiniteNumeric(field string, rv bson.RawValue) (any, error) {
	switch rv.Type {
	case bsontype.Int32:
		return rv.Int32(), nil
	case bsontype.Int64:
		return rv.Int64(), nil
	case bsontype.Double:
		f := rv.Double()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, fmt.Errorf("%w: non-finite float (NaN/Infinity) is not allowed for '$inc' on '%s'", ErrInvalidUpdateOp, field)
		}
		return f, nil
	default:
		return nil, fmt.Errorf("%w: '$inc' on '%s' requires numeric operand (int32, int64, or float64), got %s", ErrTypeMismatch, field, rv.Type.String())
	}
}

func decodeStrictComparableScalar(field string, rv bson.RawValue) (any, error) {
	switch rv.Type {
	case bsontype.Int32:
		return rv.Int32(), nil
	case bsontype.Int64:
		return rv.Int64(), nil
	case bsontype.Double:
		f := rv.Double()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, fmt.Errorf("%w: non-finite float (NaN/Infinity) is not allowed for '$min'/'$max' on '%s'", ErrInvalidUpdateOp, field)
		}
		return f, nil
	case bsontype.String:
		return rv.StringValue(), nil
	case bsontype.Boolean:
		return rv.Boolean(), nil
	case bsontype.DateTime:
		return primitive.DateTime(rv.DateTime()), nil
	default:
		return nil, fmt.Errorf("%w: '$min'/'$max' on '%s' requires scalar operand (number, string, bool, or datetime), got %s", ErrTypeMismatch, field, rv.Type.String())
	}
}

func parsePushOperand(field string, rv bson.RawValue) (eachVals []any, hasSlice bool, sliceN int, err error) {
	if rv.Type == bsontype.EmbeddedDocument {
		elems, eErr := rv.Document().Elements()
		if eErr != nil {
			return nil, false, 0, fmt.Errorf("%w: malformed $push document on '%s'", ErrInvalidUpdateOp, field)
		}
		hasDollarMod := false
		for _, el := range elems {
			if strings.HasPrefix(el.Key(), "$") {
				hasDollarMod = true
				break
			}
		}
		if hasDollarMod {
			hasEach := false
			for _, el := range elems {
				switch el.Key() {
				case "$each":
					if el.Value().Type != bsontype.Array {
						return nil, false, 0, fmt.Errorf("%w: $push.$each on '%s' must be an array", ErrTypeMismatch, field)
					}
					rawVals, aErr := el.Value().Array().Values()
					if aErr != nil {
						return nil, false, 0, fmt.Errorf("%w: invalid $push.$each array on '%s'", ErrInvalidUpdateOp, field)
					}
					if len(rawVals) > MaxArrayElements {
						return nil, false, 0, fmt.Errorf("%w: $push.$each on '%s' (%d items) exceeds maximum %d elements", ErrResourceExhausted, field, len(rawVals), MaxArrayElements)
					}
					eachVals = make([]any, 0, len(rawVals))
					for _, itemRV := range rawVals {
						v, dErr := decodeRawValueOrdered(itemRV)
						if dErr != nil {
							return nil, false, 0, dErr
						}
						eachVals = append(eachVals, v)
					}
					hasEach = true
				case "$slice":
					hasSlice = true
					switch el.Value().Type {
					case bsontype.Int32:
						i32 := int(el.Value().Int32())
						if i32 > MaxArrayElements || i32 < -MaxArrayElements {
							return nil, false, 0, fmt.Errorf("%w: $push.$slice on '%s' out of bounds", ErrInvalidUpdateOp, field)
						}
						sliceN = i32
					case bsontype.Int64:
						i64 := el.Value().Int64()
						if i64 > int64(MaxArrayElements) || i64 < -int64(MaxArrayElements) {
							return nil, false, 0, fmt.Errorf("%w: $push.$slice on '%s' out of bounds", ErrInvalidUpdateOp, field)
						}
						sliceN = int(i64)
					default:
						return nil, false, 0, fmt.Errorf("%w: $push.$slice on '%s' must be an integer", ErrTypeMismatch, field)
					}
				default:
					return nil, false, 0, fmt.Errorf("%w: unsupported $push modifier '%s' on '%s'", ErrInvalidUpdateOp, el.Key(), field)
				}
			}
			if !hasEach {
				return nil, false, 0, fmt.Errorf("%w: $push modifiers on '%s' require '$each'", ErrInvalidUpdateOp, field)
			}
			return eachVals, hasSlice, sliceN, nil
		}
	}
	v, dErr := decodeRawValueOrdered(rv)
	if dErr != nil {
		return nil, false, 0, dErr
	}
	return []any{v}, false, 0, nil
}

func parseAddToSetOperand(field string, rv bson.RawValue) ([]any, error) {
	if rv.Type == bsontype.EmbeddedDocument {
		elems, eErr := rv.Document().Elements()
		if eErr != nil {
			return nil, fmt.Errorf("%w: malformed $addToSet document on '%s'", ErrInvalidUpdateOp, field)
		}
		hasDollarMod := false
		for _, el := range elems {
			if strings.HasPrefix(el.Key(), "$") {
				hasDollarMod = true
				break
			}
		}
		if hasDollarMod {
			if len(elems) != 1 || elems[0].Key() != "$each" {
				return nil, fmt.Errorf("%w: $addToSet on '%s' only supports the '$each' modifier", ErrInvalidUpdateOp, field)
			}
			if elems[0].Value().Type != bsontype.Array {
				return nil, fmt.Errorf("%w: $addToSet.$each on '%s' must be an array", ErrTypeMismatch, field)
			}
			rawVals, aErr := elems[0].Value().Array().Values()
			if aErr != nil {
				return nil, fmt.Errorf("%w: invalid $addToSet.$each array on '%s'", ErrInvalidUpdateOp, field)
			}
			if len(rawVals) > MaxArrayElements {
				return nil, fmt.Errorf("%w: $addToSet.$each on '%s' (%d items) exceeds maximum %d elements", ErrResourceExhausted, field, len(rawVals), MaxArrayElements)
			}
			out := make([]any, 0, len(rawVals))
			for _, itemRV := range rawVals {
				v, dErr := decodeRawValueOrdered(itemRV)
				if dErr != nil {
					return nil, dErr
				}
				out = append(out, v)
			}
			return out, nil
		}
	}
	v, dErr := decodeRawValueOrdered(rv)
	if dErr != nil {
		return nil, dErr
	}
	return []any{v}, nil
}

func compilePullMatcher(field string, rv bson.RawValue) (func(elem any) bool, error) {
	if rv.Type == bsontype.EmbeddedDocument {
		elems, eErr := rv.Document().Elements()
		if eErr != nil {
			return nil, fmt.Errorf("%w: malformed $pull predicate on '%s'", ErrInvalidUpdateOp, field)
		}
		if len(elems) > 0 {
			hasDollar := false
			hasPlain := false
			for _, el := range elems {
				if strings.HasPrefix(el.Key(), "$") {
					hasDollar = true
				} else {
					hasPlain = true
				}
			}
			if hasDollar && hasPlain {
				return nil, fmt.Errorf("%w: $pull on '%s' cannot mix $-operators and field predicates", ErrInvalidUpdateOp, field)
			}
			if hasDollar {
				predFn, pErr := compileScalarOperatorPredicate(field, elems)
				if pErr != nil {
					return nil, pErr
				}
				return predFn, nil
			}
			// Embedded document field-subset matcher: e.g. $pull: {items: {status: "expired"}}
			type subFieldCond struct {
				key   string
				match func(any) bool
			}
			conds := make([]subFieldCond, 0, len(elems))
			for _, el := range elems {
				subMatcher, subErr := compilePullSubfieldMatcher(field+"."+el.Key(), el.Value())
				if subErr != nil {
					return nil, subErr
				}
				conds = append(conds, subFieldCond{key: el.Key(), match: subMatcher})
			}
			return func(elem any) bool {
				subDoc, ok := toOrderedDoc(elem)
				if !ok {
					return false
				}
				for _, c := range conds {
					v, exists := getDocField(subDoc, c.key)
					if !exists || !c.match(v) {
						return false
					}
				}
				return true
			}, nil
		}
	}
	targetVal, err := decodeRawValueOrdered(rv)
	if err != nil {
		return nil, err
	}
	return func(elem any) bool {
		return bsonValuesEquivalent(elem, targetVal)
	}, nil
}

func compilePullSubfieldMatcher(field string, rv bson.RawValue) (func(any) bool, error) {
	if rv.Type == bsontype.EmbeddedDocument {
		elems, err := rv.Document().Elements()
		if err == nil && len(elems) > 0 && strings.HasPrefix(elems[0].Key(), "$") {
			return compileScalarOperatorPredicate(field, elems)
		}
	}
	targetVal, err := decodeRawValueOrdered(rv)
	if err != nil {
		return nil, err
	}
	return func(v any) bool {
		return bsonValuesEquivalent(v, targetVal)
	}, nil
}

func compileScalarOperatorPredicate(field string, elems []bson.RawElement) (func(any) bool, error) {
	var checks []func(any) bool
	for _, el := range elems {
		op := el.Key()
		val, dErr := decodeRawValueOrdered(el.Value())
		if dErr != nil {
			return nil, dErr
		}
		switch op {
		case "$eq":
			target := val
			checks = append(checks, func(cand any) bool {
				return bsonValuesEquivalent(cand, target)
			})
		case "$ne":
			target := val
			checks = append(checks, func(cand any) bool {
				return !bsonValuesEquivalent(cand, target)
			})
		case "$gt", "$gte", "$lt", "$lte":
			if f, isF := val.(float64); isF && (math.IsNaN(f) || math.IsInf(f, 0)) {
				return nil, fmt.Errorf("%w: non-finite float in '%s' predicate on '%s'", ErrInvalidUpdateOp, op, field)
			}
			targetEnc := storage.EncodeScalar(val, false)
			if len(targetEnc) == 0 || targetEnc[0] == storage.IdxTypeNull {
				return nil, fmt.Errorf("%w: '%s' on '%s' requires comparable non-null scalar", ErrTypeMismatch, op, field)
			}
			opCopy := op
			checks = append(checks, func(cand any) bool {
				if cand == nil {
					return false
				}
				candEnc := storage.EncodeScalar(cand, false)
				if len(candEnc) == 0 || candEnc[0] != targetEnc[0] {
					return false
				}
				cmp := bytes.Compare(candEnc, targetEnc)
				switch opCopy {
				case "$gt":
					return cmp > 0
				case "$gte":
					return cmp >= 0
				case "$lt":
					return cmp < 0
				case "$lte":
					return cmp <= 0
				default:
					return false
				}
			})
		case "$in":
			arr, ok := toAnySliceGeneric(val)
			if !ok {
				return nil, fmt.Errorf("%w: '$in' on '%s' requires an array operand", ErrTypeMismatch, field)
			}
			targets := arr
			checks = append(checks, func(cand any) bool {
				for _, t := range targets {
					if bsonValuesEquivalent(cand, t) {
						return true
					}
				}
				return false
			})
		default:
			return nil, fmt.Errorf("%w: unsupported predicate operator '%s' on '%s'", ErrInvalidUpdateOp, op, field)
		}
	}
	return func(cand any) bool {
		for _, fn := range checks {
			if !fn(cand) {
				return false
			}
		}
		return true
	}, nil
}

// Apply executes the compiled UpdatePlan against existingRaw (or creates a new base document when isUpsertInsert == true).
// Preserves _id and created_at, updates updated_at when fields mutate (or in legacy merge mode), and returns the raw BSON + UpdateDiff.
func (p *UpdatePlan) Apply(existingRaw []byte, docKey string, now time.Time, isUpsertInsert bool) ([]byte, *UpdateDiff, error) {
	if p == nil {
		return nil, nil, fmt.Errorf("%w: nil update plan", ErrInvalidUpdateOp)
	}
	nowDT := primitive.NewDateTimeFromTime(now.UTC())

	// Fast path for legacy v2.1 shallow merge when document already exists.
	if !p.operatorMode && !isUpsertInsert {
		return applyLegacyMergeOrdered(existingRaw, docKey, p.legacyFields, nowDT)
	}

	var doc bson.D
	var preservedCreated any
	hasPreservedCreated := false

	if !isUpsertInsert && len(existingRaw) > 0 {
		decoded, err := decodeRawDocOrdered(bson.Raw(existingRaw))
		if err != nil {
			return nil, nil, fmt.Errorf("%w: corrupted existing BSON document: %v", ErrCorruptedData, err)
		}
		doc = decoded
		if cVal, ok := getDocField(doc, globalconst.CREATED_AT); ok && cVal != nil {
			preservedCreated = cVal
			hasPreservedCreated = true
		}
	} else {
		doc = bson.D{
			{Key: globalconst.ID, Value: docKey},
			{Key: globalconst.CREATED_AT, Value: nowDT},
		}
		preservedCreated = nowDT
		hasPreservedCreated = true
	}

	diff := &UpdateDiff{
		UpdatedFields: make(map[string]any),
	}
	changed := isUpsertInsert

	if !p.operatorMode {
		// Upsert insert with plain fields
		for _, kv := range p.legacyFields {
			doc = setDocFieldDirect(doc, kv.Key, cloneBSONValue(kv.Value))
			diff.UpdatedFields[kv.Key] = kv.Value
			changed = true
		}
	} else {
		for _, op := range p.ops {
			opChanged, newVal, removed, err := applySingleFieldOp(&doc, op)
			if err != nil {
				return nil, nil, err
			}
			if opChanged {
				changed = true
				if removed {
					diff.RemovedFields = append(diff.RemovedFields, op.path)
				} else {
					diff.UpdatedFields[op.path] = newVal
				}
			}
		}
	}

	// Enforce immutable system fields _id, created_at, and refresh updated_at if changed.
	doc = setDocFieldDirect(doc, globalconst.ID, docKey)
	if hasPreservedCreated {
		doc = setDocFieldDirect(doc, globalconst.CREATED_AT, preservedCreated)
	} else {
		doc = setDocFieldDirect(doc, globalconst.CREATED_AT, nowDT)
	}
	if changed || !now.IsZero() {
		if changed {
			doc = setDocFieldDirect(doc, globalconst.UPDATED_AT, nowDT)
			diff.UpdatedFields[globalconst.UPDATED_AT] = nowDT
		} else if _, hasUpd := getDocField(doc, globalconst.UPDATED_AT); !hasUpd {
			doc = setDocFieldDirect(doc, globalconst.UPDATED_AT, nowDT)
		}
	}

	if !changed && !isUpsertInsert && len(existingRaw) > 0 {
		// True no-op: return a safe copy of existingRaw without mutating updated_at or generating redundant diffs.
		cp := make([]byte, len(existingRaw))
		copy(cp, existingRaw)
		return cp, &UpdateDiff{}, nil
	}

	if err := validatePostMutationDoc(doc, 0); err != nil {
		return nil, nil, err
	}

	encoded, err := bson.Marshal(doc)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to marshal updated BSON document: %w", err)
	}
	if uint32(len(encoded)) > protocol.MaxBytesLen {
		return nil, nil, fmt.Errorf("%w: updated document size (%d bytes) exceeds maximum (%d bytes)", ErrResourceExhausted, len(encoded), protocol.MaxBytesLen)
	}
	return encoded, diff, nil
}

func applyLegacyMergeOrdered(existingRaw []byte, docKey string, legacyFields bson.D, nowDT primitive.DateTime) ([]byte, *UpdateDiff, error) {
	rawDoc := bson.Raw(existingRaw)
	elements, err := rawDoc.Elements()
	if err != nil {
		return nil, nil, err
	}

	patchMap := make(map[string]any, len(legacyFields))
	for _, kv := range legacyFields {
		patchMap[kv.Key] = kv.Value
	}

	newDoc := make(bson.D, 0, len(elements)+len(legacyFields)+2)
	patchedKeys := make(map[string]bool, len(legacyFields))
	hasID := false
	diff := &UpdateDiff{
		UpdatedFields: make(map[string]any, len(legacyFields)+1),
	}

	for _, elem := range elements {
		key := elem.Key()
		if key == globalconst.ID {
			hasID = true
			if docKey != "" {
				newDoc = append(newDoc, bson.E{Key: globalconst.ID, Value: docKey})
			} else {
				newDoc = append(newDoc, bson.E{Key: key, Value: elem.Value()})
			}
			continue
		}
		if key == globalconst.CREATED_AT {
			newDoc = append(newDoc, bson.E{Key: key, Value: elem.Value()})
			continue
		}
		if key == globalconst.UPDATED_AT {
			continue
		}
		if patchVal, exists := patchMap[key]; exists {
			newDoc = append(newDoc, bson.E{Key: key, Value: patchVal})
			patchedKeys[key] = true
			diff.UpdatedFields[key] = patchVal
		} else {
			newDoc = append(newDoc, bson.E{Key: key, Value: elem.Value()})
		}
	}
	if !hasID && docKey != "" {
		newDoc = append(bson.D{{Key: globalconst.ID, Value: docKey}}, newDoc...)
	}
	for _, kv := range legacyFields {
		if !patchedKeys[kv.Key] {
			newDoc = append(newDoc, bson.E{Key: kv.Key, Value: kv.Value})
			diff.UpdatedFields[kv.Key] = kv.Value
		}
	}
	newDoc = append(newDoc, bson.E{Key: globalconst.UPDATED_AT, Value: nowDT})
	diff.UpdatedFields[globalconst.UPDATED_AT] = nowDT

	encoded, err := bson.Marshal(newDoc)
	if err != nil {
		return nil, nil, err
	}
	if uint32(len(encoded)) > protocol.MaxBytesLen {
		return nil, nil, fmt.Errorf("%w: updated document size (%d bytes) exceeds maximum (%d bytes)", ErrResourceExhausted, len(encoded), protocol.MaxBytesLen)
	}
	return encoded, diff, nil
}

func applySingleFieldOp(rootDoc *bson.D, op compiledFieldOp) (changed bool, finalVal any, removed bool, err error) {
	return applyFieldOpAtDepth(rootDoc, op, 0)
}

func applyFieldOpAtDepth(doc *bson.D, op compiledFieldOp, depth int) (changed bool, finalVal any, removed bool, err error) {
	seg := op.segments[depth]
	isLeaf := depth == len(op.segments)-1

	idx := findDocFieldIndex(*doc, seg)
	if !isLeaf {
		if idx < 0 {
			if op.kind == atomicOpUnset || op.kind == atomicOpPull {
				return false, nil, false, nil
			}
			var child bson.D
			cChanged, cVal, cRem, cErr := applyFieldOpAtDepth(&child, op, depth+1)
			if cErr != nil || !cChanged {
				return false, nil, false, cErr
			}
			*doc = append(*doc, bson.E{Key: seg, Value: child})
			return true, cVal, cRem, nil
		}
		existingVal := (*doc)[idx].Value
		childDoc, ok := toOrderedDoc(existingVal)
		if !ok {
			return false, nil, false, fmt.Errorf("%w: cannot traverse non-object segment '%s' in path '%s'", ErrInvalidUpdatePath, seg, op.path)
		}
		cChanged, cVal, cRem, cErr := applyFieldOpAtDepth(&childDoc, op, depth+1)
		if cErr != nil || !cChanged {
			return false, nil, false, cErr
		}
		(*doc)[idx].Value = childDoc
		return true, cVal, cRem, nil
	}

	// Leaf operation
	exists := idx >= 0
	var currVal any
	if exists {
		currVal = (*doc)[idx].Value
	}

	switch op.kind {
	case atomicOpSet:
		newVal := cloneBSONValue(op.val)
		if exists && bsonValuesStrictTypeEqual(currVal, newVal) {
			return false, currVal, false, nil
		}
		if exists {
			(*doc)[idx].Value = newVal
		} else {
			*doc = append(*doc, bson.E{Key: seg, Value: newVal})
		}
		return true, newVal, false, nil

	case atomicOpUnset:
		if !exists {
			return false, nil, false, nil
		}
		*doc = append((*doc)[:idx], (*doc)[idx+1:]...)
		return true, nil, true, nil

	case atomicOpInc:
		if !exists {
			newVal := op.val
			*doc = append(*doc, bson.E{Key: seg, Value: newVal})
			return true, newVal, false, nil
		}
		sumVal, sChanged, sErr := addStrictNumbers(op.path, currVal, op.val)
		if sErr != nil {
			return false, nil, false, sErr
		}
		if !sChanged {
			return false, currVal, false, nil
		}
		(*doc)[idx].Value = sumVal
		return true, sumVal, false, nil

	case atomicOpMin, atomicOpMax:
		if !exists {
			newVal := cloneBSONValue(op.val)
			*doc = append(*doc, bson.E{Key: seg, Value: newVal})
			return true, newVal, false, nil
		}
		if currVal == nil {
			return false, nil, false, fmt.Errorf("%w: existing field '%s' is null and incompatible with '$min'/'$max'", ErrTypeMismatch, op.path)
		}
		if f, isF := currVal.(float64); isF && (math.IsNaN(f) || math.IsInf(f, 0)) {
			return false, nil, false, fmt.Errorf("%w: existing field '%s' contains non-finite float", ErrTypeMismatch, op.path)
		}
		encCurr := storage.EncodeScalar(currVal, false)
		encCand := storage.EncodeScalar(op.val, false)
		if len(encCurr) == 0 || len(encCand) == 0 || encCurr[0] != encCand[0] {
			return false, nil, false, fmt.Errorf("%w: existing field '%s' has incompatible BSON type category for '$min'/'$max'", ErrTypeMismatch, op.path)
		}
		cmp := bytes.Compare(encCand, encCurr)
		shouldUpdate := (op.kind == atomicOpMin && cmp < 0) || (op.kind == atomicOpMax && cmp > 0)
		if !shouldUpdate {
			return false, currVal, false, nil
		}
		newVal := cloneBSONValue(op.val)
		(*doc)[idx].Value = newVal
		return true, newVal, false, nil

	case atomicOpPush:
		var arr bson.A
		if exists {
			existingArr, ok := toAnySliceGeneric(currVal)
			if !ok {
				return false, nil, false, fmt.Errorf("%w: cannot apply '$push' to non-array field '%s'", ErrTypeMismatch, op.path)
			}
			arr = make(bson.A, len(existingArr), len(existingArr)+len(op.eachVals))
			copy(arr, existingArr)
		} else {
			arr = make(bson.A, 0, len(op.eachVals))
		}
		for _, item := range op.eachVals {
			arr = append(arr, cloneBSONValue(item))
		}
		if op.hasSlice {
			switch {
			case op.sliceN == 0:
				arr = bson.A{}
			case op.sliceN > 0:
				if len(arr) > op.sliceN {
					arr = arr[:op.sliceN]
				}
			case op.sliceN < 0:
				keep := -op.sliceN
				if len(arr) > keep {
					arr = arr[len(arr)-keep:]
				}
			}
		}
		if len(arr) > MaxArrayElements {
			return false, nil, false, fmt.Errorf("%w: array '%s' length (%d) exceeds maximum %d elements", ErrResourceExhausted, op.path, len(arr), MaxArrayElements)
		}
		if exists && len(op.eachVals) == 0 && !op.hasSlice {
			return false, currVal, false, nil
		}
		if exists {
			(*doc)[idx].Value = arr
		} else {
			*doc = append(*doc, bson.E{Key: seg, Value: arr})
		}
		return true, arr, false, nil

	case atomicOpAddToSet:
		var arr bson.A
		if exists {
			existingArr, ok := toAnySliceGeneric(currVal)
			if !ok {
				return false, nil, false, fmt.Errorf("%w: cannot apply '$addToSet' to non-array field '%s'", ErrTypeMismatch, op.path)
			}
			arr = make(bson.A, len(existingArr), len(existingArr)+len(op.eachVals))
			copy(arr, existingArr)
		} else {
			arr = make(bson.A, 0, len(op.eachVals))
		}
		addedAny := false
		for _, cand := range op.eachVals {
			dup := false
			for _, existingElem := range arr {
				if bsonValuesEquivalent(existingElem, cand) {
					dup = true
					break
				}
			}
			if !dup {
				arr = append(arr, cloneBSONValue(cand))
				addedAny = true
			}
		}
		if len(arr) > MaxArrayElements {
			return false, nil, false, fmt.Errorf("%w: array '%s' length (%d) exceeds maximum %d elements", ErrResourceExhausted, op.path, len(arr), MaxArrayElements)
		}
		if exists && !addedAny {
			return false, currVal, false, nil
		}
		if exists {
			(*doc)[idx].Value = arr
		} else {
			*doc = append(*doc, bson.E{Key: seg, Value: arr})
		}
		return true, arr, false, nil

	case atomicOpPull:
		if !exists {
			return false, nil, false, nil
		}
		existingArr, ok := toAnySliceGeneric(currVal)
		if !ok {
			return false, nil, false, fmt.Errorf("%w: cannot apply '$pull' to non-array field '%s'", ErrTypeMismatch, op.path)
		}
		filtered := make(bson.A, 0, len(existingArr))
		removedAny := false
		for _, elem := range existingArr {
			if op.pullMatch(elem) {
				removedAny = true
			} else {
				filtered = append(filtered, elem)
			}
		}
		if !removedAny {
			return false, currVal, false, nil
		}
		(*doc)[idx].Value = filtered
		return true, filtered, false, nil

	default:
		return false, nil, false, fmt.Errorf("%w: unknown atomic op kind %d", ErrInvalidUpdateOp, op.kind)
	}
}

func addStrictNumbers(path string, curr, delta any) (any, bool, error) {
	currI64, currF64, currIsInt, currIsI32, currOk := classifyStrictNum(curr)
	if !currOk {
		return nil, false, fmt.Errorf("%w: cannot apply '$inc' to non-numeric field '%s'", ErrTypeMismatch, path)
	}
	deltaI64, deltaF64, deltaIsInt, deltaIsI32, deltaOk := classifyStrictNum(delta)
	if !deltaOk {
		return nil, false, fmt.Errorf("%w: invalid '$inc' numeric delta on '%s'", ErrTypeMismatch, path)
	}

	if currIsInt && deltaIsInt {
		if (deltaI64 > 0 && currI64 > math.MaxInt64-deltaI64) || (deltaI64 < 0 && currI64 < math.MinInt64-deltaI64) {
			return nil, false, fmt.Errorf("%w: 64-bit integer overflow in '$inc' on '%s'", ErrNumericOverflow, path)
		}
		sum := currI64 + deltaI64
		if currIsI32 && deltaIsI32 && sum >= math.MinInt32 && sum <= math.MaxInt32 {
			return int32(sum), deltaI64 != 0, nil
		}
		// If curr was int32 and sum overflowed int32 (or delta was int64), promote cleanly to int64.
		changed := deltaI64 != 0 || (currIsI32 && !deltaIsI32)
		return sum, changed, nil
	}

	var cf, df float64
	if currIsInt {
		cf = float64(currI64)
	} else {
		cf = currF64
	}
	if deltaIsInt {
		df = float64(deltaI64)
	} else {
		df = deltaF64
	}
	if math.IsNaN(cf) || math.IsInf(cf, 0) {
		return nil, false, fmt.Errorf("%w: cannot apply '$inc' to non-finite float field '%s'", ErrTypeMismatch, path)
	}
	res := cf + df
	if math.IsNaN(res) || math.IsInf(res, 0) {
		return nil, false, fmt.Errorf("%w: float64 overflow in '$inc' on '%s'", ErrNumericOverflow, path)
	}
	changed := !currIsInt && res != cf || currIsInt
	return res, changed, nil
}

func classifyStrictNum(v any) (i64 int64, f64 float64, isInt bool, isI32 bool, ok bool) {
	switch n := v.(type) {
	case int32:
		return int64(n), 0, true, true, true
	case int64:
		return n, 0, true, false, true
	case int:
		return int64(n), 0, true, false, true
	case float64:
		return 0, n, false, false, true
	case float32:
		return 0, float64(n), false, false, true
	default:
		return 0, 0, false, false, false
	}
}

// MatchesCondition evaluates a conditional Mutate filter against a raw BSON document, supporting both
// LunaDB canonical filter AST ({"field": "balance", "op": ">=", "value": 50}, {"and": [...]}) AND
// concise Mongo-style conditions ({"balance": {"$gte": 50}, "status": "active"}, {"$and": [...]}).
func MatchesCondition(raw bson.Raw, cond map[string]any) (bool, error) {
	if len(cond) == 0 {
		return true, nil
	}
	if len(raw) == 0 {
		return false, nil
	}

	for _, andKey := range []string{globalconst.OpAnd, "$and"} {
		if andRaw, ok := cond[andKey]; ok {
			subs, isArr := toAnySliceGeneric(andRaw)
			if !isArr {
				return false, fmt.Errorf("%w: '%s' condition requires an array", ErrInvalidUpdateOp, andKey)
			}
			for _, sub := range subs {
				sm, isM := toFilterMap(sub)
				if !isM {
					return false, fmt.Errorf("%w: '%s' clause must be an object", ErrInvalidUpdateOp, andKey)
				}
				matched, err := MatchesCondition(raw, sm)
				if err != nil || !matched {
					return false, err
				}
			}
			if len(cond) == 1 {
				return true, nil
			}
		}
	}
	for _, orKey := range []string{globalconst.OpOr, "$or"} {
		if orRaw, ok := cond[orKey]; ok {
			subs, isArr := toAnySliceGeneric(orRaw)
			if !isArr {
				return false, fmt.Errorf("%w: '%s' condition requires an array", ErrInvalidUpdateOp, orKey)
			}
			anyMatched := false
			for _, sub := range subs {
				sm, isM := toFilterMap(sub)
				if !isM {
					return false, fmt.Errorf("%w: '%s' clause must be an object", ErrInvalidUpdateOp, orKey)
				}
				matched, err := MatchesCondition(raw, sm)
				if err != nil {
					return false, err
				}
				if matched {
					anyMatched = true
					break
				}
			}
			if !anyMatched {
				return false, nil
			}
			if len(cond) == 1 {
				return true, nil
			}
		}
	}
	for _, notKey := range []string{globalconst.OpNot, "$not"} {
		if notRaw, ok := cond[notKey]; ok {
			sm, isM := toFilterMap(notRaw)
			if !isM {
				return false, fmt.Errorf("%w: '%s' condition requires an object", ErrInvalidUpdateOp, notKey)
			}
			matched, err := MatchesCondition(raw, sm)
			if err != nil {
				return false, err
			}
			if matched {
				return false, nil
			}
			if len(cond) == 1 {
				return true, nil
			}
		}
	}

	// Canonical LunaDB single-leaf AST: {"field": "...", "op": "...", "value": ...}
	if _, hasField := cond["field"]; hasField {
		if _, hasOp := cond["op"]; hasOp {
			return MatchesPartialFilter(raw, cond), nil
		}
	}

	// Field-map conditions: {"balance": {"$gte": 50, "$lte": 1000}, "status": "active"}
	for k, v := range cond {
		if k == globalconst.OpAnd || k == "$and" || k == globalconst.OpOr || k == "$or" || k == globalconst.OpNot || k == "$not" {
			continue
		}
		if strings.HasPrefix(k, "$") {
			return false, fmt.Errorf("%w: unsupported top-level condition operator '%s'", ErrInvalidUpdateOp, k)
		}
		if subMap, isM := toFilterMap(v); isM && hasAnyDollarKey(subMap) {
			ok, err := matchFieldDollarOperators(raw, k, subMap)
			if err != nil || !ok {
				return false, err
			}
			continue
		}
		if err := validateConditionFinite(k, v); err != nil {
			return false, err
		}
		// Exact equality (scalar or null)
		if !MatchesPartialFilter(raw, map[string]any{"field": k, "op": globalconst.OpEqual, "value": v}) {
			return false, nil
		}
	}
	return true, nil
}

func hasAnyDollarKey(m map[string]any) bool {
	for k := range m {
		if strings.HasPrefix(k, "$") {
			return true
		}
	}
	return false
}

func matchFieldDollarOperators(raw bson.Raw, field string, ops map[string]any) (bool, error) {
	var rv bson.RawValue
	var lErr error
	if strings.IndexByte(field, '.') < 0 {
		rv, lErr = raw.LookupErr(field)
	} else {
		rv, lErr = raw.LookupErr(strings.Split(field, ".")...)
	}
	exists := lErr == nil && rv.Type != bsontype.Undefined

	for op, operand := range ops {
		if err := validateConditionFinite(field, operand); err != nil {
			return false, err
		}
		switch op {
		case "$exists":
			want, ok := operand.(bool)
			if !ok {
				return false, fmt.Errorf("%w: '$exists' on '%s' requires boolean", ErrTypeMismatch, field)
			}
			if exists != want {
				return false, nil
			}
		case "$eq":
			if !MatchesPartialFilter(raw, map[string]any{"field": field, "op": globalconst.OpEqual, "value": operand}) {
				return false, nil
			}
		case "$ne":
			if !MatchesPartialFilter(raw, map[string]any{"field": field, "op": globalconst.OpNotEqual, "value": operand}) {
				return false, nil
			}
		case "$gt":
			if !MatchesPartialFilter(raw, map[string]any{"field": field, "op": globalconst.OpGreaterThan, "value": operand}) {
				return false, nil
			}
		case "$gte":
			if !MatchesPartialFilter(raw, map[string]any{"field": field, "op": globalconst.OpGreaterThanOrEqual, "value": operand}) {
				return false, nil
			}
		case "$lt":
			if !MatchesPartialFilter(raw, map[string]any{"field": field, "op": globalconst.OpLessThan, "value": operand}) {
				return false, nil
			}
		case "$lte":
			if !MatchesPartialFilter(raw, map[string]any{"field": field, "op": globalconst.OpLessThanOrEqual, "value": operand}) {
				return false, nil
			}
		case "$in":
			if !MatchesPartialFilter(raw, map[string]any{"field": field, "op": globalconst.OpIn, "value": operand}) {
				return false, nil
			}
		default:
			return false, fmt.Errorf("%w: unsupported condition operator '%s' on '%s'", ErrInvalidUpdateOp, op, field)
		}
	}
	return true, nil
}

// =========================================================================
// ORDERED BSON DOCUMENT & EQUIVALENCE HELPERS
// =========================================================================

func validateConditionFinite(field string, v any) error {
	switch val := v.(type) {
	case float64:
		if math.IsNaN(val) || math.IsInf(val, 0) {
			return fmt.Errorf("%w: non-finite float (NaN/Infinity) is not allowed in condition on '%s'", ErrInvalidUpdateOp, field)
		}
	case float32:
		f := float64(val)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return fmt.Errorf("%w: non-finite float (NaN/Infinity) is not allowed in condition on '%s'", ErrInvalidUpdateOp, field)
		}
	case []any:
		for _, item := range val {
			if err := validateConditionFinite(field, item); err != nil {
				return err
			}
		}
	case bson.A:
		for _, item := range val {
			if err := validateConditionFinite(field, item); err != nil {
				return err
			}
		}
	}
	return nil
}

func validatePostMutationDoc(doc bson.D, depth int) error {
	if depth > MaxUpdatePathDepth {
		return fmt.Errorf("%w: document nesting depth (%d) exceeds maximum (%d)", ErrInvalidUpdatePath, depth, MaxUpdatePathDepth)
	}
	for _, kv := range doc {
		if err := validatePostMutationValue(kv.Key, kv.Value, depth+1); err != nil {
			return err
		}
	}
	return nil
}

func validatePostMutationValue(field string, v any, depth int) error {
	switch val := v.(type) {
	case float64:
		if math.IsNaN(val) || math.IsInf(val, 0) {
			return fmt.Errorf("%w: non-finite float (NaN/Infinity) is not allowed on '%s'", ErrInvalidUpdateOp, field)
		}
	case float32:
		f := float64(val)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return fmt.Errorf("%w: non-finite float (NaN/Infinity) is not allowed on '%s'", ErrInvalidUpdateOp, field)
		}
	case bson.D:
		if depth > MaxUpdatePathDepth {
			return fmt.Errorf("%w: document nesting depth (%d) exceeds maximum (%d)", ErrInvalidUpdatePath, depth, MaxUpdatePathDepth)
		}
		for _, sub := range val {
			if err := validatePostMutationValue(sub.Key, sub.Value, depth+1); err != nil {
				return err
			}
		}
	case map[string]any:
		if depth > MaxUpdatePathDepth {
			return fmt.Errorf("%w: document nesting depth (%d) exceeds maximum (%d)", ErrInvalidUpdatePath, depth, MaxUpdatePathDepth)
		}
		for k, sub := range val {
			if err := validatePostMutationValue(k, sub, depth+1); err != nil {
				return err
			}
		}
	case bson.A:
		if len(val) > MaxArrayElements {
			return fmt.Errorf("%w: array '%s' length (%d) exceeds maximum (%d)", ErrResourceExhausted, field, len(val), MaxArrayElements)
		}
		if depth > MaxUpdatePathDepth {
			return fmt.Errorf("%w: array nesting depth (%d) exceeds maximum (%d)", ErrInvalidUpdatePath, depth, MaxUpdatePathDepth)
		}
		for _, item := range val {
			if err := validatePostMutationValue(field, item, depth+1); err != nil {
				return err
			}
		}
	case []any:
		if len(val) > MaxArrayElements {
			return fmt.Errorf("%w: array '%s' length (%d) exceeds maximum (%d)", ErrResourceExhausted, field, len(val), MaxArrayElements)
		}
		if depth > MaxUpdatePathDepth {
			return fmt.Errorf("%w: array nesting depth (%d) exceeds maximum (%d)", ErrInvalidUpdatePath, depth, MaxUpdatePathDepth)
		}
		for _, item := range val {
			if err := validatePostMutationValue(field, item, depth+1); err != nil {
				return err
			}
		}
	}
	return nil
}

func decodeRawDocOrdered(raw bson.Raw) (bson.D, error) {
	return decodeRawDocOrderedDepth(raw, 1)
}

func decodeRawDocOrderedDepth(raw bson.Raw, depth int) (bson.D, error) {
	if depth > MaxUpdatePathDepth {
		return nil, fmt.Errorf("%w: embedded document depth (%d) exceeds maximum (%d)", ErrInvalidUpdatePath, depth, MaxUpdatePathDepth)
	}
	elems, err := raw.Elements()
	if err != nil {
		return nil, err
	}
	out := make(bson.D, 0, len(elems))
	for _, el := range elems {
		v, dErr := decodeRawValueOrderedDepth(el.Value(), depth+1)
		if dErr != nil {
			return nil, dErr
		}
		out = append(out, bson.E{Key: el.Key(), Value: v})
	}
	return out, nil
}

func decodeRawValueOrdered(rv bson.RawValue) (any, error) {
	return decodeRawValueOrderedDepth(rv, 1)
}

func decodeRawValueOrderedDepth(rv bson.RawValue, depth int) (any, error) {
	switch rv.Type {
	case bsontype.Double:
		f := rv.Double()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, fmt.Errorf("%w: non-finite float (NaN/Infinity) is not allowed in update payload", ErrInvalidUpdateOp)
		}
		return f, nil
	case bsontype.String:
		return rv.StringValue(), nil
	case bsontype.EmbeddedDocument:
		return decodeRawDocOrderedDepth(rv.Document(), depth)
	case bsontype.Array:
		if depth > MaxUpdatePathDepth {
			return nil, fmt.Errorf("%w: array nesting depth (%d) exceeds maximum (%d)", ErrInvalidUpdatePath, depth, MaxUpdatePathDepth)
		}
		vals, err := rv.Array().Values()
		if err != nil {
			return nil, err
		}
		if len(vals) > MaxArrayElements {
			return nil, fmt.Errorf("%w: array length (%d) exceeds maximum %d elements", ErrResourceExhausted, len(vals), MaxArrayElements)
		}
		arr := make(bson.A, 0, len(vals))
		for _, item := range vals {
			v, dErr := decodeRawValueOrderedDepth(item, depth+1)
			if dErr != nil {
				return nil, dErr
			}
			arr = append(arr, v)
		}
		return arr, nil
	case bsontype.Binary:
		sub, data := rv.Binary()
		cp := make([]byte, len(data))
		copy(cp, data)
		return primitive.Binary{Subtype: sub, Data: cp}, nil
	case bsontype.Boolean:
		return rv.Boolean(), nil
	case bsontype.DateTime:
		return primitive.DateTime(rv.DateTime()), nil
	case bsontype.Null, bsontype.Undefined:
		return nil, nil
	case bsontype.Int32:
		return rv.Int32(), nil
	case bsontype.Int64:
		return rv.Int64(), nil
	case bsontype.ObjectID:
		return rv.ObjectID(), nil
	case bsontype.Regex:
		p, o := rv.Regex()
		return primitive.Regex{Pattern: p, Options: o}, nil
	case bsontype.Timestamp:
		t, i := rv.Timestamp()
		return primitive.Timestamp{T: t, I: i}, nil
	default:
		var generic any
		if err := rv.Unmarshal(&generic); err != nil {
			return nil, err
		}
		return generic, nil
	}
}

func findDocFieldIndex(doc bson.D, key string) int {
	for i := range doc {
		if doc[i].Key == key {
			return i
		}
	}
	return -1
}

func getDocField(doc bson.D, key string) (any, bool) {
	idx := findDocFieldIndex(doc, key)
	if idx < 0 {
		return nil, false
	}
	return doc[idx].Value, true
}

func setDocFieldDirect(doc bson.D, key string, val any) bson.D {
	idx := findDocFieldIndex(doc, key)
	if idx >= 0 {
		doc[idx].Value = val
		return doc
	}
	return append(doc, bson.E{Key: key, Value: val})
}

func toOrderedDoc(v any) (bson.D, bool) {
	switch d := v.(type) {
	case bson.D:
		return d, true
	case bson.M:
		keys := make([]string, 0, len(d))
		for k := range d {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		out := make(bson.D, 0, len(keys))
		for _, k := range keys {
			out = append(out, bson.E{Key: k, Value: d[k]})
		}
		return out, true
	case map[string]any:
		keys := make([]string, 0, len(d))
		for k := range d {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		out := make(bson.D, 0, len(keys))
		for _, k := range keys {
			out = append(out, bson.E{Key: k, Value: d[k]})
		}
		return out, true
	default:
		return nil, false
	}
}

func toAnySliceGeneric(v any) ([]any, bool) {
	switch s := v.(type) {
	case bson.A:
		return []any(s), true
	case []any:
		return s, true
	default:
		return nil, false
	}
}

func cloneBSONValue(v any) any {
	switch x := v.(type) {
	case bson.D:
		cp := make(bson.D, len(x))
		for i, el := range x {
			cp[i] = bson.E{Key: el.Key, Value: cloneBSONValue(el.Value)}
		}
		return cp
	case bson.A:
		cp := make(bson.A, len(x))
		for i, el := range x {
			cp[i] = cloneBSONValue(el)
		}
		return cp
	case []any:
		cp := make(bson.A, len(x))
		for i, el := range x {
			cp[i] = cloneBSONValue(el)
		}
		return cp
	case primitive.Binary:
		b := make([]byte, len(x.Data))
		copy(b, x.Data)
		return primitive.Binary{Subtype: x.Subtype, Data: b}
	default:
		return x
	}
}

// bsonValuesEquivalent checks canonical BSON value equivalence (used by $addToSet and $pull),
// preserving strict BSON category isolation ("5" != 5) while equating int32(5) == int64(5) == float64(5.0).
func bsonValuesEquivalent(a, b any) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if fa, ok := a.(float64); ok && math.IsNaN(fa) {
		fb, okB := b.(float64)
		return okB && math.IsNaN(fb)
	}
	ea := storage.EncodeScalar(a, false)
	eb := storage.EncodeScalar(b, false)
	if len(ea) > 0 && len(eb) > 0 {
		return bytes.Equal(ea, eb)
	}
	if len(ea) > 0 || len(eb) > 0 {
		return false
	}
	if arrA, okA := toAnySliceGeneric(a); okA {
		arrB, okB := toAnySliceGeneric(b)
		if !okB || len(arrA) != len(arrB) {
			return false
		}
		for i := range arrA {
			if !bsonValuesEquivalent(arrA[i], arrB[i]) {
				return false
			}
		}
		return true
	}
	if docA, okA := toOrderedDoc(a); okA {
		docB, okB := toOrderedDoc(b)
		if !okB || len(docA) != len(docB) {
			return false
		}
		for _, elA := range docA {
			valB, exists := getDocField(docB, elA.Key)
			if !exists || !bsonValuesEquivalent(elA.Value, valB) {
				return false
			}
		}
		return true
	}
	if binA, okA := a.(primitive.Binary); okA {
		binB, okB := b.(primitive.Binary)
		return okB && binA.Subtype == binB.Subtype && bytes.Equal(binA.Data, binB.Data)
	}
	return a == b
}

// bsonValuesStrictTypeEqual checks whether two values have the exact same Go/BSON representation
// (so $set changing int32(5) -> float64(5.5) or int32(5) -> int64(5) is applied, while identical value is a true no-op).
func bsonValuesStrictTypeEqual(a, b any) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if fmt.Sprintf("%T", a) != fmt.Sprintf("%T", b) {
		return false
	}
	return bsonValuesEquivalent(a, b)
}

// ComputeBSONUpdateDiff computes a concise field-level UpdateDiff between oldBSON and newBSON
// for Change Streams CDC on full-document or shallow-merge updates.
func ComputeBSONUpdateDiff(oldBSON, newBSON []byte) *UpdateDiff {
	if len(oldBSON) == 0 || len(newBSON) == 0 {
		return nil
	}
	var oldDoc, newDoc bson.D
	if err := bson.Unmarshal(oldBSON, &oldDoc); err != nil {
		return nil
	}
	if err := bson.Unmarshal(newBSON, &newDoc); err != nil {
		return nil
	}
	diff := &UpdateDiff{
		UpdatedFields: make(map[string]any),
	}
	newByKey := make(map[string]any, len(newDoc))
	for _, el := range newDoc {
		newByKey[el.Key] = el.Value
	}
	oldByKey := make(map[string]any, len(oldDoc))
	for _, el := range oldDoc {
		oldByKey[el.Key] = el.Value
		if _, stillPresent := newByKey[el.Key]; !stillPresent && el.Key != "_id" {
			diff.RemovedFields = append(diff.RemovedFields, el.Key)
		}
	}
	for _, el := range newDoc {
		if el.Key == "_id" {
			continue
		}
		oldVal, existed := oldByKey[el.Key]
		if !existed || !bsonValuesStrictTypeEqual(oldVal, el.Value) {
			diff.UpdatedFields[el.Key] = el.Value
		}
	}
	if len(diff.RemovedFields) > 1 {
		sort.Strings(diff.RemovedFields)
	}
	return diff
}
