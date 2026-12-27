package handler

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"runtime"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsontype"

	"lunadb/internal/globalconst"
	"lunadb/internal/storage"
	"lunadb/internal/store"
)

// =========================================================================
// UNIFIED STREAMING ZERO-COPY BSON.RAW AGGREGATION & COVERING GROUP BY ENGINE
// =========================================================================

const maxExactIntFloat64 int64 = 1 << 53

type aggOp struct {
	Alias      string
	Func       string
	Field      string
	ParsedPath []string
}

type aggAccumulator struct {
	GroupValues  []any
	NonNullCount []int
	NumericCount []int
	IntSums      []int64
	FloatSums    []float64
	HasFloat     []bool
	IntOverflow  []bool
	MinVals      []any
	MaxVals      []any
	HasMinMax    []bool
}

func newAggAccumulator(groupVals []any, numOps int) *aggAccumulator {
	return &aggAccumulator{
		GroupValues:  groupVals,
		NonNullCount: make([]int, numOps),
		NumericCount: make([]int, numOps),
		IntSums:      make([]int64, numOps),
		FloatSums:    make([]float64, numOps),
		HasFloat:     make([]bool, numOps),
		IntOverflow:  make([]bool, numOps),
		MinVals:      make([]any, numOps),
		MaxVals:      make([]any, numOps),
		HasMinMax:    make([]bool, numOps),
	}
}

func resetAggAccumulator(acc *aggAccumulator, numGroupFields, numOps int) {
	if cap(acc.GroupValues) < numGroupFields {
		acc.GroupValues = make([]any, numGroupFields)
	} else {
		acc.GroupValues = acc.GroupValues[:numGroupFields]
		clear(acc.GroupValues)
	}
	for i := 0; i < numOps; i++ {
		acc.NonNullCount[i] = 0
		acc.NumericCount[i] = 0
		acc.IntSums[i] = 0
		acc.FloatSums[i] = 0
		acc.HasFloat[i] = false
		acc.IntOverflow[i] = false
		acc.MinVals[i] = nil
		acc.MaxVals[i] = nil
		acc.HasMinMax[i] = false
	}
}

func buildAggOps(query *Query) ([]aggOp, [][]string, error) {
	ops := make([]aggOp, 0, len(query.Aggregations))
	for alias, agg := range query.Aggregations {
		switch agg.Func {
		case globalconst.AggCount, globalconst.AggSum, globalconst.AggAvg, globalconst.AggMin, globalconst.AggMax:
		default:
			return nil, nil, fmt.Errorf("%w: unsupported aggregation function '%s'", errQueryBadRequest, agg.Func)
		}
		var parsed []string
		if agg.Field != "*" {
			parsed = strings.Split(agg.Field, ".")
		}
		ops = append(ops, aggOp{Alias: alias, Func: agg.Func, Field: agg.Field, ParsedPath: parsed})
	}
	sort.Slice(ops, func(i, j int) bool { return ops[i].Alias < ops[j].Alias })

	parsedGroupPaths := make([][]string, len(query.GroupBy))
	for i, field := range query.GroupBy {
		parsedGroupPaths[i] = strings.Split(field, ".")
	}
	return ops, parsedGroupPaths, nil
}

// lookupRawValues resolves path against raw BSON with zero allocations for scalars,
// transparently expanding arrays and nested document arrays (e.g. "items.price").
func lookupRawValues(raw bson.Raw, path []string, scratch []bson.RawValue) []bson.RawValue {
	scratch = scratch[:0]
	if len(path) == 0 || len(raw) < 5 {
		return scratch
	}
	rv, err := raw.LookupErr(path...)
	if err == nil {
		if rv.Type == bsontype.Null || rv.Type == bsontype.Undefined {
			return scratch
		}
		if rv.Type != bsontype.Array {
			return append(scratch, rv)
		}
		return appendRawArrayElements(rv.Value, scratch)
	}
	if len(path) == 1 {
		return scratch
	}
	return collectRawPathValues(raw, path, scratch)
}

func appendRawArrayElements(arrBytes []byte, out []bson.RawValue) []bson.RawValue {
	elems, err := bson.Raw(arrBytes).Elements()
	if err != nil {
		return out
	}
	for _, el := range elems {
		v := el.Value()
		if v.Type == bsontype.Null || v.Type == bsontype.Undefined {
			continue
		}
		if v.Type == bsontype.Array {
			out = appendRawArrayElements(v.Value, out)
		} else {
			out = append(out, v)
		}
	}
	return out
}

func collectRawPathValues(doc bson.Raw, path []string, out []bson.RawValue) []bson.RawValue {
	if len(path) == 0 || len(doc) < 5 {
		return out
	}
	rv, err := doc.LookupErr(path[0])
	if err != nil || rv.Type == bsontype.Null || rv.Type == bsontype.Undefined {
		return out
	}
	rest := path[1:]
	if len(rest) == 0 {
		if rv.Type == bsontype.Array {
			return appendRawArrayElements(rv.Value, out)
		}
		return append(out, rv)
	}
	switch rv.Type {
	case bsontype.EmbeddedDocument:
		return collectRawPathValues(bson.Raw(rv.Value), rest, out)
	case bsontype.Array:
		elems, aErr := bson.Raw(rv.Value).Elements()
		if aErr != nil {
			return out
		}
		for _, el := range elems {
			v := el.Value()
			if v.Type == bsontype.EmbeddedDocument {
				out = collectRawPathValues(bson.Raw(v.Value), rest, out)
			} else if v.Type == bsontype.Array {
				out = collectRawPathValuesFromArray(v.Value, rest, out)
			}
		}
	}
	return out
}

func collectRawPathValuesFromArray(arrBytes []byte, path []string, out []bson.RawValue) []bson.RawValue {
	elems, err := bson.Raw(arrBytes).Elements()
	if err != nil {
		return out
	}
	for _, el := range elems {
		v := el.Value()
		if v.Type == bsontype.EmbeddedDocument {
			out = collectRawPathValues(bson.Raw(v.Value), path, out)
		} else if v.Type == bsontype.Array {
			out = collectRawPathValuesFromArray(v.Value, path, out)
		}
	}
	return out
}

func addInt64ToOp(acc *aggAccumulator, i int, v int64) {
	if acc.IntOverflow[i] {
		acc.FloatSums[i] += float64(v)
		return
	}
	cur := acc.IntSums[i]
	if (v > 0 && cur > math.MaxInt64-v) || (v < 0 && cur < math.MinInt64-v) {
		acc.FloatSums[i] += float64(cur) + float64(v)
		acc.IntSums[i] = 0
		acc.IntOverflow[i] = true
		acc.HasFloat[i] = true
		return
	}
	acc.IntSums[i] = cur + v
}

func updateMinMaxOp(acc *aggAccumulator, i int, opFunc string, val any) {
	if !acc.HasMinMax[i] {
		acc.MinVals[i] = val
		acc.MaxVals[i] = val
		acc.HasMinMax[i] = true
		return
	}
	if opFunc == globalconst.AggMin {
		if compareForSort(val, acc.MinVals[i]) < 0 {
			acc.MinVals[i] = val
		}
		return
	}
	if compareForSort(val, acc.MaxVals[i]) > 0 {
		acc.MaxVals[i] = val
	}
}

func accumulateRawValueIntoOp(acc *aggAccumulator, i int, opFunc string, val bson.RawValue) {
	if val.Type == bsontype.Null || val.Type == bsontype.Undefined {
		return
	}
	acc.NonNullCount[i]++
	if opFunc == globalconst.AggCount {
		return
	}

	switch val.Type {
	case bsontype.Int32:
		v := int64(val.Int32())
		if opFunc == globalconst.AggSum || opFunc == globalconst.AggAvg {
			acc.NumericCount[i]++
			addInt64ToOp(acc, i, v)
		} else {
			updateMinMaxOp(acc, i, opFunc, v)
		}
	case bsontype.Int64:
		v := val.Int64()
		if opFunc == globalconst.AggSum || opFunc == globalconst.AggAvg {
			acc.NumericCount[i]++
			addInt64ToOp(acc, i, v)
		} else {
			updateMinMaxOp(acc, i, opFunc, v)
		}
	case bsontype.Double:
		f := val.Double()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return
		}
		if opFunc == globalconst.AggSum || opFunc == globalconst.AggAvg {
			acc.NumericCount[i]++
			acc.HasFloat[i] = true
			acc.FloatSums[i] += f
		} else {
			updateMinMaxOp(acc, i, opFunc, f)
		}
	case bsontype.String:
		if opFunc == globalconst.AggMin || opFunc == globalconst.AggMax {
			updateMinMaxOp(acc, i, opFunc, val.StringValue())
		}
	case bsontype.DateTime:
		if opFunc == globalconst.AggMin || opFunc == globalconst.AggMax {
			updateMinMaxOp(acc, i, opFunc, val.Time().UTC())
		}
	}
}

func accumulateAnyIntoOp(acc *aggAccumulator, i int, opFunc string, val any) {
	if val == nil {
		return
	}
	acc.NonNullCount[i]++
	if opFunc == globalconst.AggCount {
		return
	}

	switch v := val.(type) {
	case int32:
		n := int64(v)
		if opFunc == globalconst.AggSum || opFunc == globalconst.AggAvg {
			acc.NumericCount[i]++
			addInt64ToOp(acc, i, n)
		} else {
			updateMinMaxOp(acc, i, opFunc, n)
		}
	case int64:
		if opFunc == globalconst.AggSum || opFunc == globalconst.AggAvg {
			acc.NumericCount[i]++
			addInt64ToOp(acc, i, v)
		} else {
			updateMinMaxOp(acc, i, opFunc, v)
		}
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return
		}
		if opFunc == globalconst.AggSum || opFunc == globalconst.AggAvg {
			acc.NumericCount[i]++
			acc.HasFloat[i] = true
			acc.FloatSums[i] += v
		} else {
			updateMinMaxOp(acc, i, opFunc, v)
		}
	case string:
		if opFunc == globalconst.AggMin || opFunc == globalconst.AggMax {
			updateMinMaxOp(acc, i, opFunc, v)
		}
	case time.Time:
		if opFunc == globalconst.AggMin || opFunc == globalconst.AggMax {
			updateMinMaxOp(acc, i, opFunc, v.UTC())
		}
	}
}

func accumulateDocIntoGroup(acc *aggAccumulator, item bson.Raw, ops []aggOp, scratch []bson.RawValue) []bson.RawValue {
	for i, op := range ops {
		if op.Field == "*" {
			if op.Func == globalconst.AggCount {
				acc.NonNullCount[i]++
			}
			continue
		}
		scratch = lookupRawValues(item, op.ParsedPath, scratch)
		for _, rv := range scratch {
			accumulateRawValueIntoOp(acc, i, op.Func, rv)
		}
	}
	return scratch
}

func mergeAggAccumulator(dst, src *aggAccumulator, numOps int) {
	for i := 0; i < numOps; i++ {
		dst.NonNullCount[i] += src.NonNullCount[i]
		if src.NumericCount[i] > 0 {
			dst.NumericCount[i] += src.NumericCount[i]
			dst.FloatSums[i] += src.FloatSums[i]
			if src.HasFloat[i] {
				dst.HasFloat[i] = true
			}
			if src.IntOverflow[i] {
				if !dst.IntOverflow[i] {
					dst.FloatSums[i] += float64(dst.IntSums[i])
					dst.IntSums[i] = 0
					dst.IntOverflow[i] = true
					dst.HasFloat[i] = true
				}
			} else if dst.IntOverflow[i] {
				dst.FloatSums[i] += float64(src.IntSums[i])
			} else {
				addInt64ToOp(dst, i, src.IntSums[i])
			}
		}
		if src.HasMinMax[i] {
			if !dst.HasMinMax[i] {
				dst.MinVals[i] = src.MinVals[i]
				dst.MaxVals[i] = src.MaxVals[i]
				dst.HasMinMax[i] = true
			} else {
				if compareForSort(src.MinVals[i], dst.MinVals[i]) < 0 {
					dst.MinVals[i] = src.MinVals[i]
				}
				if compareForSort(src.MaxVals[i], dst.MaxVals[i]) > 0 {
					dst.MaxVals[i] = src.MaxVals[i]
				}
			}
		}
	}
}

func finalizeAccumulatorRow(acc *aggAccumulator, groupFields []string, ops []aggOp) bson.M {
	resultRow := make(bson.M, len(groupFields)+len(ops))
	for i, field := range groupFields {
		setNestedValue(resultRow, field, acc.GroupValues[i])
	}

	for i, op := range ops {
		var finalVal any
		switch op.Func {
		case globalconst.AggCount:
			finalVal = acc.NonNullCount[i]
		case globalconst.AggSum:
			if acc.NumericCount[i] == 0 {
				finalVal = nil
			} else if !acc.HasFloat[i] && !acc.IntOverflow[i] {
				if acc.IntSums[i] >= -maxExactIntFloat64 && acc.IntSums[i] <= maxExactIntFloat64 {
					finalVal = float64(acc.IntSums[i])
				} else {
					finalVal = acc.IntSums[i]
				}
			} else {
				finalVal = float64(acc.IntSums[i]) + acc.FloatSums[i]
			}
		case globalconst.AggAvg:
			if acc.NumericCount[i] == 0 {
				finalVal = nil
			} else {
				finalVal = (float64(acc.IntSums[i]) + acc.FloatSums[i]) / float64(acc.NumericCount[i])
			}
		case globalconst.AggMin:
			if acc.HasMinMax[i] {
				finalVal = acc.MinVals[i]
			} else {
				finalVal = nil
			}
		case globalconst.AggMax:
			if acc.HasMinMax[i] {
				finalVal = acc.MaxVals[i]
			} else {
				finalVal = nil
			}
		}
		resultRow[op.Alias] = finalVal
	}
	return resultRow
}

func evalHavingOnRow(havingEvaluator func(bson.Raw) bool, row bson.M) (bool, error) {
	if havingEvaluator == nil {
		return true, nil
	}
	rowBytes, err := bson.Marshal(row)
	if err != nil {
		return false, err
	}
	return havingEvaluator(bson.Raw(rowBytes)), nil
}

// =========================================================================
// COVERING AGGREGATION PLANNER: STREAMING GROUP BY (O(1) RAM) & HASH GROUP BY
// =========================================================================

type compositeAggPlan struct {
	Spec            store.IndexSpec
	EqPrefix        []any
	HasRange        bool
	Low, High       any
	LowInc, HighInc bool
	EmptyResult     bool
	LogicalDesc     bool
	ResidualFilter  map[string]any
	UsesCoveringDoc bool
	IsStreaming     bool
	OrderSatisfied  bool
	ActiveGroupCols int
	GroupColMap     []int // key-only mode: spec.Fields index or -2 for _id
	AggColMap       []int // key-only mode: spec.Fields index, -1 for "*", or -2 for _id
	Score           int
}

func extractFilterLeafFields(filter map[string]any) ([]string, bool) {
	if len(filter) == 0 {
		return nil, true
	}
	var out []string
	var walk func(m map[string]any) bool
	walk = func(m map[string]any) bool {
		if len(m) == 0 {
			return false
		}
		matchedNode := false
		if andRaw, ok := m[globalconst.OpAnd]; ok {
			matchedNode = true
			conds := asSlice(andRaw)
			if len(conds) == 0 {
				return false
			}
			for _, c := range conds {
				cm, isM := asMap(c)
				if !isM || !walk(cm) {
					return false
				}
			}
		}
		if orRaw, ok := m[globalconst.OpOr]; ok {
			matchedNode = true
			conds := asSlice(orRaw)
			if len(conds) == 0 {
				return false
			}
			for _, c := range conds {
				cm, isM := asMap(c)
				if !isM || !walk(cm) {
					return false
				}
			}
		}
		if notRaw, ok := m[globalconst.OpNot]; ok {
			matchedNode = true
			nm, isM := asMap(notRaw)
			if !isM || !walk(nm) {
				return false
			}
		}
		if fieldRaw, hasField := m["field"]; hasField {
			matchedNode = true
			field, fOk := fieldRaw.(string)
			if !fOk || field == "" {
				return false
			}
			out = append(out, field)
		}
		return matchedNode
	}
	if !walk(filter) {
		return nil, false
	}
	return out, true
}

func planCompositeAggIndexScan(
	h *ConnectionHandler,
	colStore store.DataStore,
	query *Query,
) *compositeAggPlan {
	if len(query.Lookups) > 0 || len(query.Projection) > 0 || query.Distinct != "" || query.Count ||
		query.Search != nil || query.VectorSearch != nil ||
		(len(query.GroupBy) == 0 && len(query.Aggregations) == 0) {
		return nil
	}
	if h != nil && h.hasDirtyTxCollection(colStore.CollectionName()) {
		return nil
	}

	specs := colStore.ListIndexSpecs()
	if len(specs) == 0 {
		return nil
	}
	ops, _, err := buildAggOps(query)
	if err != nil {
		return nil
	}

	ttlFields := colStore.TTLFields()
	leaves, canFlatten := flattenAndLeaves(query.Filter)

	var best *compositeAggPlan

	for _, spec := range specs {
		if spec.EffectiveType() != store.IndexTypeBTree {
			continue
		}
		if spec.State != "" && spec.State != store.IndexStateReady {
			continue
		}
		if len(spec.Fields) == 0 || spec.Multikey {
			continue
		}
		if len(spec.PartialFilter) > 0 && !filterImpliesPartial(query.Filter, spec.PartialFilter) {
			continue
		}

		eqPrefix, eqFields, rangeBounds, residual, contradiction := matchIndexFilterPrefix(spec, leaves, canFlatten, query.Filter)
		usesCovDoc := len(spec.Include) > 0

		fieldPos := make(map[string]int, len(spec.Fields))
		for i, f := range spec.Fields {
			fieldPos[f.Field] = i
		}

		var groupColMap, aggColMap []int
		if !usesCovDoc {
			if len(residual) > 0 || len(ttlFields) > 0 {
				continue
			}
			// Key-only index scans decode scalar numbers via float64 (lossy above 2^53 and
			// alters int32/int64 output types). Restrict key-only Covering Group By strictly
			// to COUNT(*)/COUNT(field); SUM/AVG/MIN/MAX require a covering doc (Include).
			allCountOnly := true
			for _, op := range ops {
				if op.Func != globalconst.AggCount {
					allCountOnly = false
					break
				}
			}
			if !allCountOnly {
				continue
			}
			covered := true
			groupColMap = make([]int, len(query.GroupBy))
			for i, gf := range query.GroupBy {
				if pos, ok := fieldPos[gf]; ok {
					groupColMap[i] = pos
				} else if gf == globalconst.ID {
					groupColMap[i] = -2
				} else {
					covered = false
					break
				}
			}
			if !covered {
				continue
			}
			aggColMap = make([]int, len(ops))
			for i, op := range ops {
				if op.Field == "*" {
					aggColMap[i] = -1
				} else if pos, ok := fieldPos[op.Field]; ok {
					aggColMap[i] = pos
				} else if op.Field == globalconst.ID {
					aggColMap[i] = -2
				} else {
					covered = false
					break
				}
			}
			if !covered {
				continue
			}
		} else {
			resFields, okRes := extractFilterLeafFields(residual)
			if !okRes {
				continue
			}
			required := make([]string, 0, len(query.GroupBy)+len(ops)+len(ttlFields)+len(resFields))
			required = append(required, query.GroupBy...)
			for _, op := range ops {
				if op.Field != "*" {
					required = append(required, op.Field)
				}
			}
			required = append(required, ttlFields...)
			required = append(required, resFields...)
			if len(required) > 0 && !areFieldsCoveredByIndex(spec, required, true) {
				continue
			}
		}

		// Determine active (unfixed) group-by fields and whether they form a contiguous prefix right after eqPrefix.
		activeGroupSet := make(map[string]struct{}, len(query.GroupBy))
		for _, gf := range query.GroupBy {
			if _, fixed := eqFields[gf]; !fixed {
				activeGroupSet[gf] = struct{}{}
			}
		}

		isStreaming := false
		activeGroupCols := len(activeGroupSet)
		if activeGroupCols == 0 {
			isStreaming = true
		} else if len(eqPrefix)+activeGroupCols <= len(spec.Fields) {
			isStreaming = true
			for j := 0; j < activeGroupCols; j++ {
				if _, ok := activeGroupSet[spec.Fields[len(eqPrefix)+j].Field]; !ok {
					isStreaming = false
					break
				}
			}
		}

		logicalDesc := false
		if len(eqPrefix) < len(spec.Fields) {
			logicalDesc = spec.Fields[len(eqPrefix)].IsDesc()
		} else {
			logicalDesc = spec.Fields[len(spec.Fields)-1].IsDesc()
		}

		orderSatisfied := false
		if isStreaming {
			aggAliasSet := make(map[string]struct{}, len(ops))
			for _, op := range ops {
				aggAliasSet[op.Alias] = struct{}{}
			}
			var activeOrder []OrderByClause
			for _, ob := range query.OrderBy {
				if _, shadowed := aggAliasSet[ob.Field]; shadowed {
					activeOrder = append(activeOrder, ob)
					continue
				}
				if _, fixed := eqFields[ob.Field]; !fixed {
					activeOrder = append(activeOrder, ob)
				}
			}
			if len(activeOrder) == 0 {
				orderSatisfied = true
			} else if len(eqPrefix)+len(activeOrder) <= len(spec.Fields) {
				allInGroup := true
				for _, ob := range activeOrder {
					if _, shadowed := aggAliasSet[ob.Field]; shadowed {
						allInGroup = false
						break
					}
					if _, inGrp := activeGroupSet[ob.Field]; !inGrp {
						allInGroup = false
						break
					}
				}
				if allInGroup {
					matchForward := true
					matchReverse := true
					for j, ob := range activeOrder {
						fSpec := spec.Fields[len(eqPrefix)+j]
						if fSpec.Field != ob.Field {
							matchForward = false
							matchReverse = false
							break
						}
						wantDesc := strings.EqualFold(ob.Direction, globalconst.SortDesc)
						if wantDesc != fSpec.IsDesc() {
							matchForward = false
						}
						if wantDesc == fSpec.IsDesc() {
							matchReverse = false
						}
					}
					if matchForward {
						orderSatisfied = true
						logicalDesc = spec.Fields[len(eqPrefix)].IsDesc()
					} else if matchReverse {
						orderSatisfied = true
						logicalDesc = !spec.Fields[len(eqPrefix)].IsDesc()
					}
				}
			}
		}

		score := len(eqPrefix)*1000 + 200
		if rangeBounds.hasBounds {
			score += 400
		}
		if isStreaming {
			score += 600
		}
		if orderSatisfied {
			score += 300
		}
		if len(residual) == 0 {
			score += 200
		}
		if usesCovDoc {
			score += 20
		}
		score -= len(spec.Fields)

		if best == nil || score > best.Score {
			best = &compositeAggPlan{
				Spec:            spec,
				EqPrefix:        eqPrefix,
				HasRange:        rangeBounds.hasBounds,
				Low:             rangeBounds.low,
				High:            rangeBounds.high,
				LowInc:          rangeBounds.lInc,
				HighInc:         rangeBounds.hInc,
				EmptyResult:     contradiction,
				LogicalDesc:     logicalDesc,
				ResidualFilter:  residual,
				UsesCoveringDoc: usesCovDoc,
				IsStreaming:     isStreaming,
				OrderSatisfied:  orderSatisfied,
				ActiveGroupCols: activeGroupCols,
				GroupColMap:     groupColMap,
				AggColMap:       aggColMap,
				Score:           score,
			}
		}
	}

	return best
}

func keyColumnSlice(keyAfterHeader []byte, colIdx int) ([]byte, bool) {
	off := 0
	for i := 0; i <= colIdx; i++ {
		n, ok := storage.ScalarEncodedLen(keyAfterHeader[off:])
		if !ok {
			return nil, false
		}
		if i == colIdx {
			return keyAfterHeader[off : off+n], true
		}
		off += n
	}
	return nil, false
}

func decodeKeyColumn(keyAfterHeader []byte, colIdx int) (any, bool) {
	seg, ok := keyColumnSlice(keyAfterHeader, colIdx)
	if !ok {
		return nil, false
	}
	val, _, okDec := storage.DecodeScalar(seg)
	return val, okDec
}

func contiguousKeySlice(keyAfterHeader []byte, startCol, count int) ([]byte, bool) {
	if count == 0 {
		return nil, true
	}
	startOff := 0
	for i := 0; i < startCol; i++ {
		n, ok := storage.ScalarEncodedLen(keyAfterHeader[startOff:])
		if !ok {
			return nil, false
		}
		startOff += n
	}
	endOff := startOff
	for i := 0; i < count; i++ {
		n, ok := storage.ScalarEncodedLen(keyAfterHeader[endOff:])
		if !ok {
			return nil, false
		}
		endOff += n
	}
	return keyAfterHeader[startOff:endOff], true
}

func (h *ConnectionHandler) executeCompositeAggIndexPlan(
	budget *queryBudget,
	colStore store.DataStore,
	query *Query,
	plan *compositeAggPlan,
) ([]bson.M, error) {
	if plan.EmptyResult {
		return []bson.M{}, nil
	}
	ops, parsedGroupPaths, err := buildAggOps(query)
	if err != nil {
		return nil, err
	}

	var compiledResidual func(bson.Raw) bool
	if len(plan.ResidualFilter) > 0 {
		compiledResidual = h.compileFilter(plan.ResidualFilter)
	}
	var havingEvaluator func(bson.Raw) bool
	if len(query.Having) > 0 {
		havingEvaluator = h.compileFilter(query.Having)
	}

	hasTTL := len(colStore.TTLFields()) > 0
	scanNow := time.Now().UTC()

	// Branch A: Covering Streaming Group By (O(1) accumulator RAM + early LIMIT/OFFSET termination!)
	if plan.IsStreaming {
		curAcc := newAggAccumulator(make([]any, len(query.GroupBy)), len(ops))
		var prevGroupKey []byte
		hasCurrent := false
		var valScratch []bson.RawValue
		var results []bson.M
		passedOffset := 0
		offset := max(query.Offset, 0)
		limit := -1
		if query.Limit != nil {
			limit = *query.Limit
		}
		stoppedEarly := false
		var cbErr error

		emitCurrent := func() bool {
			row := finalizeAccumulatorRow(curAcc, query.GroupBy, ops)
			okHaving, hErr := evalHavingOnRow(havingEvaluator, row)
			if hErr != nil {
				cbErr = hErr
				return false
			}
			if !okHaving {
				return true
			}
			if plan.OrderSatisfied {
				if passedOffset < offset {
					passedOffset++
					return true
				}
				if limit == 0 {
					stoppedEarly = true
					return false
				}
			}
			if err := budget.AddMem(int64(128 + len(query.GroupBy)*32 + len(ops)*32)); err != nil {
				cbErr = err
				return false
			}
			results = append(results, row)
			if plan.OrderSatisfied && limit > 0 && len(results) >= limit {
				stoppedEarly = true
				return false
			}
			return true
		}

		m := len(plan.EqPrefix)
		k := plan.ActiveGroupCols
		scanErr := colStore.StreamByIndexEx(
			budget.ctx,
			plan.Spec,
			plan.EqPrefix,
			plan.Low,
			plan.High,
			plan.LowInc,
			plan.HighInc,
			plan.LogicalDesc,
			nil,
			func(row store.IndexScanRow) bool {
				if plan.UsesCoveringDoc {
					if hasTTL && len(row.CoveringBSON) > 0 && colStore.IsPayloadExpiredTTL(row.CoveringBSON, scanNow) {
						return true
					}
					if compiledResidual != nil && !compiledResidual(bson.Raw(row.CoveringBSON)) {
						return true
					}
				}
				if len(row.RawIndexKey) < 9 {
					return true
				}
				keyTail := row.RawIndexKey[9:]
				groupSlice, okSlice := contiguousKeySlice(keyTail, m, k)
				if !okSlice {
					return true
				}
				if !hasCurrent || (k > 0 && !bytes.Equal(prevGroupKey, groupSlice)) {
					if hasCurrent {
						if !emitCurrent() {
							return false
						}
					}
					prevGroupKey = append(prevGroupKey[:0], groupSlice...)
					resetAggAccumulator(curAcc, len(query.GroupBy), len(ops))
					if plan.UsesCoveringDoc {
						rawCov := bson.Raw(row.CoveringBSON)
						for i, gp := range parsedGroupPaths {
							gv, lErr := rawCov.LookupErr(gp...)
							if lErr == nil {
								curAcc.GroupValues[i] = extractGroupDisplayValue(gv)
							} else if query.GroupBy[i] == globalconst.ID {
								curAcc.GroupValues[i] = row.DocID
							} else {
								curAcc.GroupValues[i] = nil
							}
						}
					} else {
						for i, colIdx := range plan.GroupColMap {
							if colIdx == -2 {
								curAcc.GroupValues[i] = row.DocID
							} else if val, okDec := decodeKeyColumn(keyTail, colIdx); okDec {
								curAcc.GroupValues[i] = val
							} else {
								curAcc.GroupValues[i] = nil
							}
						}
					}
					hasCurrent = true
				}
				if plan.UsesCoveringDoc {
					valScratch = accumulateDocIntoGroup(curAcc, bson.Raw(row.CoveringBSON), ops, valScratch)
				} else {
					for i, colIdx := range plan.AggColMap {
						if colIdx == -1 {
							if ops[i].Func == globalconst.AggCount {
								curAcc.NonNullCount[i]++
							}
						} else if colIdx == -2 {
							accumulateAnyIntoOp(curAcc, i, ops[i].Func, row.DocID)
						} else if val, okDec := decodeKeyColumn(keyTail, colIdx); okDec {
							accumulateAnyIntoOp(curAcc, i, ops[i].Func, val)
						}
					}
				}
				return true
			},
		)
		if cbErr != nil {
			return nil, cbErr
		}
		if scanErr != nil {
			if errors.Is(scanErr, context.DeadlineExceeded) || errors.Is(scanErr, context.Canceled) {
				return nil, fmt.Errorf("%w: %v", store.ErrTimeout, scanErr)
			}
			return nil, scanErr
		}
		if !stoppedEarly && hasCurrent {
			if !emitCurrent() && cbErr != nil {
				return nil, cbErr
			}
		}
		if results == nil {
			results = []bson.M{}
		}
		if plan.OrderSatisfied {
			return results, nil
		}
		return applyAggregatedPostProcessing(results, query), nil
	}

	// Branch B: Covering Hash Group By (zero NSData reads!)
	groups := make(map[string]*aggAccumulator, 64)
	keyBuf := make([]byte, 0, 128)
	var valScratch []bson.RawValue
	var cbErr error

	scanErr := colStore.StreamByIndexEx(
		budget.ctx,
		plan.Spec,
		plan.EqPrefix,
		plan.Low,
		plan.High,
		plan.LowInc,
		plan.HighInc,
		plan.LogicalDesc,
		nil,
		func(row store.IndexScanRow) bool {
			if plan.UsesCoveringDoc {
				if hasTTL && len(row.CoveringBSON) > 0 && colStore.IsPayloadExpiredTTL(row.CoveringBSON, scanNow) {
					return true
				}
				if compiledResidual != nil && !compiledResidual(bson.Raw(row.CoveringBSON)) {
					return true
				}
			}
			if len(row.RawIndexKey) < 9 {
				return true
			}
			keyTail := row.RawIndexKey[9:]
			keyBuf = keyBuf[:0]
			if len(query.GroupBy) == 0 {
				keyBuf = append(keyBuf, "_no_group_"...)
			} else if plan.UsesCoveringDoc {
				rawCov := bson.Raw(row.CoveringBSON)
				for i, gp := range parsedGroupPaths {
					gv, lErr := rawCov.LookupErr(gp...)
					if lErr != nil {
						if query.GroupBy[i] == globalconst.ID {
							keyBuf = append(keyBuf, byte(catString))
							var lb [4]byte
							binary.BigEndian.PutUint32(lb[:], uint32(len(row.DocID)))
							keyBuf = append(keyBuf, lb[:]...)
							keyBuf = append(keyBuf, row.DocID...)
						} else {
							keyBuf = append(keyBuf, byte(catNil))
						}
					} else {
						keyBuf = appendCanonicalGroupKeyOnly(keyBuf, gv)
					}
				}
			} else {
				for _, colIdx := range plan.GroupColMap {
					if colIdx == -2 {
						keyBuf = append(keyBuf, byte(catString))
						var lb [4]byte
						binary.BigEndian.PutUint32(lb[:], uint32(len(row.DocID)))
						keyBuf = append(keyBuf, lb[:]...)
						keyBuf = append(keyBuf, row.DocID...)
					} else if seg, ok := keyColumnSlice(keyTail, colIdx); ok {
						keyBuf = append(keyBuf, seg...)
					} else {
						keyBuf = append(keyBuf, byte(catNil))
					}
				}
			}
			acc, exists := groups[string(keyBuf)]
			if !exists {
				if err := budget.AddMem(int64(len(keyBuf) + 128 + len(ops)*64)); err != nil {
					cbErr = err
					return false
				}
				groupVals := make([]any, len(query.GroupBy))
				if plan.UsesCoveringDoc {
					rawCov := bson.Raw(row.CoveringBSON)
					for i, gp := range parsedGroupPaths {
						gv, lErr := rawCov.LookupErr(gp...)
						if lErr == nil {
							groupVals[i] = extractGroupDisplayValue(gv)
						} else if query.GroupBy[i] == globalconst.ID {
							groupVals[i] = row.DocID
						} else {
							groupVals[i] = nil
						}
					}
				} else {
					for i, colIdx := range plan.GroupColMap {
						if colIdx == -2 {
							groupVals[i] = row.DocID
						} else if val, okDec := decodeKeyColumn(keyTail, colIdx); okDec {
							groupVals[i] = val
						} else {
							groupVals[i] = nil
						}
					}
				}
				acc = newAggAccumulator(groupVals, len(ops))
				groups[string(keyBuf)] = acc
			}
			if plan.UsesCoveringDoc {
				valScratch = accumulateDocIntoGroup(acc, bson.Raw(row.CoveringBSON), ops, valScratch)
			} else {
				for i, colIdx := range plan.AggColMap {
					if colIdx == -1 {
						if ops[i].Func == globalconst.AggCount {
							acc.NonNullCount[i]++
						}
					} else if colIdx == -2 {
						accumulateAnyIntoOp(acc, i, ops[i].Func, row.DocID)
					} else if val, okDec := decodeKeyColumn(keyTail, colIdx); okDec {
						accumulateAnyIntoOp(acc, i, ops[i].Func, val)
					}
				}
			}
			return true
		},
	)
	if cbErr != nil {
		return nil, cbErr
	}
	if scanErr != nil {
		if errors.Is(scanErr, context.DeadlineExceeded) || errors.Is(scanErr, context.Canceled) {
			return nil, fmt.Errorf("%w: %v", store.ErrTimeout, scanErr)
		}
		return nil, scanErr
	}

	results := make([]bson.M, 0, len(groups))
	for _, acc := range groups {
		row := finalizeAccumulatorRow(acc, query.GroupBy, ops)
		okHaving, hErr := evalHavingOnRow(havingEvaluator, row)
		if hErr != nil {
			return nil, hErr
		}
		if okHaving {
			results = append(results, row)
		}
	}
	return applyAggregatedPostProcessing(results, query), nil
}

// =========================================================================
// UNIFIED STREAMING NON-COVERING AGGREGATIONS (PARALLEL & INDEXED)
// =========================================================================

func (h *ConnectionHandler) streamAggregationsParallel(
	budget *queryBudget,
	colStore store.DataStore,
	query *Query,
	filterFn func(bson.Raw) bool,
) ([]bson.M, error) {
	ops, parsedGroupPaths, err := buildAggOps(query)
	if err != nil {
		return nil, err
	}

	memProfile := "balanced"
	if eng := store.GetEngine(); eng != nil {
		memProfile = eng.MemoryProfile()
	}
	maxWorkers := storage.ComputeParallelScanWorkers(memProfile, runtime.GOMAXPROCS(0))

	workerMaps := make([]map[string]*aggAccumulator, maxWorkers)
	workerBufs := make([][]byte, maxWorkers)
	workerRawVals := make([][]bson.RawValue, maxWorkers)
	workerRawFound := make([][]bool, maxWorkers)
	workerScratch := make([][]bson.RawValue, maxWorkers)
	for i := 0; i < maxWorkers; i++ {
		workerMaps[i] = make(map[string]*aggAccumulator, 64)
		workerBufs[i] = make([]byte, 0, 128)
		if len(parsedGroupPaths) > 0 {
			workerRawVals[i] = make([]bson.RawValue, len(parsedGroupPaths))
			workerRawFound[i] = make([]bool, len(parsedGroupPaths))
		}
	}

	var budgetErr atomic.Value
	ctx, cancel := context.WithCancel(budget.ctx)
	defer cancel()

	scanErr := colStore.StreamAllValuesParallelContext(ctx, maxWorkers, func(workerID int, vBytes []byte) bool {
		item := bson.Raw(vBytes)
		if filterFn != nil && !filterFn(item) {
			return true
		}
		keyBuf := workerBufs[workerID][:0]

		if len(parsedGroupPaths) == 0 {
			keyBuf = append(keyBuf, "_no_group_"...)
		} else {
			rawVals := workerRawVals[workerID]
			rawFound := workerRawFound[workerID]
			for i := range parsedGroupPaths {
				gv, lookErr := item.LookupErr(parsedGroupPaths[i]...)
				if lookErr != nil {
					keyBuf = append(keyBuf, byte(catNil))
					rawFound[i] = false
				} else {
					keyBuf = appendCanonicalGroupKeyOnly(keyBuf, gv)
					rawVals[i] = gv
					rawFound[i] = true
				}
			}
		}
		workerBufs[workerID] = keyBuf

		groups := workerMaps[workerID]
		acc, exists := groups[string(keyBuf)]
		if !exists {
			if err := budget.AddMem(int64(len(keyBuf) + 128 + len(ops)*64)); err != nil {
				budgetErr.CompareAndSwap(nil, err)
				cancel()
				return false
			}
			var groupVals []any
			if len(parsedGroupPaths) > 0 {
				groupVals = make([]any, len(parsedGroupPaths))
				rawVals := workerRawVals[workerID]
				rawFound := workerRawFound[workerID]
				for i := range parsedGroupPaths {
					if rawFound[i] {
						groupVals[i] = extractGroupDisplayValue(rawVals[i])
					} else {
						groupVals[i] = nil
					}
				}
			}
			acc = newAggAccumulator(groupVals, len(ops))
			groups[string(keyBuf)] = acc
		}
		workerScratch[workerID] = accumulateDocIntoGroup(acc, item, ops, workerScratch[workerID])
		return true
	})

	if v := budgetErr.Load(); v != nil {
		return nil, v.(error)
	}
	if scanErr != nil {
		if errors.Is(scanErr, context.DeadlineExceeded) || errors.Is(scanErr, context.Canceled) {
			return nil, fmt.Errorf("%w: %v", store.ErrTimeout, scanErr)
		}
		return nil, scanErr
	}

	merged := workerMaps[0]
	for w := 1; w < maxWorkers; w++ {
		for k, srcAcc := range workerMaps[w] {
			if dstAcc, ok := merged[k]; ok {
				mergeAggAccumulator(dstAcc, srcAcc, len(ops))
			} else {
				merged[k] = srcAcc
			}
		}
	}

	var havingEvaluator func(bson.Raw) bool
	if len(query.Having) > 0 {
		havingEvaluator = h.compileFilter(query.Having)
	}

	aggregatedResults := make([]bson.M, 0, len(merged))
	for _, acc := range merged {
		resultRow := finalizeAccumulatorRow(acc, query.GroupBy, ops)
		okHaving, hErr := evalHavingOnRow(havingEvaluator, resultRow)
		if hErr != nil {
			return nil, hErr
		}
		if okHaving {
			aggregatedResults = append(aggregatedResults, resultRow)
		}
	}
	return applyAggregatedPostProcessing(aggregatedResults, query), nil
}

func (h *ConnectionHandler) streamAggregationsIndexed(
	budget *queryBudget,
	colStore store.DataStore,
	query *Query,
	candidateKeys []string,
	filterFn func(bson.Raw) bool,
) ([]bson.M, error) {
	ops, parsedGroupPaths, err := buildAggOps(query)
	if err != nil {
		return nil, err
	}

	if err := budget.AddMem(int64(len(candidateKeys)) * 40); err != nil {
		return nil, err
	}
	uniqueKeys := make(map[string]struct{}, len(candidateKeys))
	dedupedKeys := make([]string, 0, len(candidateKeys))
	for _, k := range candidateKeys {
		if _, exists := uniqueKeys[k]; !exists {
			uniqueKeys[k] = struct{}{}
			dedupedKeys = append(dedupedKeys, k)
		}
	}

	var snap storage.Snapshot
	if eng := store.GetEngine(); eng != nil {
		engStorage, sErr := eng.Storage()
		if sErr != nil {
			return nil, sErr
		}
		s, nErr := engStorage.NewSnapshot(budget.ctx)
		if nErr != nil {
			if errors.Is(nErr, context.DeadlineExceeded) || errors.Is(nErr, context.Canceled) {
				return nil, fmt.Errorf("%w: %v", store.ErrTimeout, nErr)
			}
			return nil, nErr
		}
		snap = s
		defer snap.Close()
	}

	groups := make(map[string]*aggAccumulator, 64)
	keyBuf := make([]byte, 0, 128)
	rawVals := make([]bson.RawValue, len(parsedGroupPaths))
	rawFound := make([]bool, len(parsedGroupPaths))
	var valScratch []bson.RawValue

	const batchChunk = 512
	processed := 0
	for start := 0; start < len(dedupedKeys); start += batchChunk {
		if err := budget.CheckCtx(); err != nil {
			return nil, err
		}
		runtime.Gosched()
		end := min(start+batchChunk, len(dedupedKeys))
		chunk := dedupedKeys[start:end]

		gErr := colStore.GetManyOrdered(budget.ctx, snap, chunk, func(_ string, payloadView []byte) error {
			processed++
			if processed&255 == 0 {
				if cErr := budget.CheckCtx(); cErr != nil {
					return cErr
				}
				runtime.Gosched()
			}
			item := bson.Raw(payloadView)
			if filterFn != nil && !filterFn(item) {
				return nil
			}
			keyBuf = keyBuf[:0]
			if len(parsedGroupPaths) == 0 {
				keyBuf = append(keyBuf, "_no_group_"...)
			} else {
				for i := range parsedGroupPaths {
					gv, lookErr := item.LookupErr(parsedGroupPaths[i]...)
					if lookErr != nil {
						keyBuf = append(keyBuf, byte(catNil))
						rawFound[i] = false
					} else {
						keyBuf = appendCanonicalGroupKeyOnly(keyBuf, gv)
						rawVals[i] = gv
						rawFound[i] = true
					}
				}
			}
			acc, exists := groups[string(keyBuf)]
			if !exists {
				if mErr := budget.AddMem(int64(len(keyBuf) + 128 + len(ops)*64)); mErr != nil {
					return mErr
				}
				var groupVals []any
				if len(parsedGroupPaths) > 0 {
					groupVals = make([]any, len(parsedGroupPaths))
					for i := range parsedGroupPaths {
						if rawFound[i] {
							groupVals[i] = extractGroupDisplayValue(rawVals[i])
						} else {
							groupVals[i] = nil
						}
					}
				}
				acc = newAggAccumulator(groupVals, len(ops))
				groups[string(keyBuf)] = acc
			}
			valScratch = accumulateDocIntoGroup(acc, item, ops, valScratch)
			return nil
		})
		if gErr != nil {
			if errors.Is(gErr, context.DeadlineExceeded) || errors.Is(gErr, context.Canceled) {
				return nil, fmt.Errorf("%w: %v", store.ErrTimeout, gErr)
			}
			return nil, gErr
		}
	}

	var havingEvaluator func(bson.Raw) bool
	if len(query.Having) > 0 {
		havingEvaluator = h.compileFilter(query.Having)
	}

	aggregatedResults := make([]bson.M, 0, len(groups))
	for _, acc := range groups {
		resultRow := finalizeAccumulatorRow(acc, query.GroupBy, ops)
		okHaving, hErr := evalHavingOnRow(havingEvaluator, resultRow)
		if hErr != nil {
			return nil, hErr
		}
		if okHaving {
			aggregatedResults = append(aggregatedResults, resultRow)
		}
	}
	return applyAggregatedPostProcessing(aggregatedResults, query), nil
}

// aggregateRawSlice aggregates an already-scored slice of bson.Raw documents (used by hybrid search post-aggregation)
// through the unified exact-precision accumulator engine.
func (h *ConnectionHandler) aggregateRawSlice(budget *queryBudget, items []bson.Raw, query *Query) ([]bson.M, error) {
	ops, parsedGroupPaths, err := buildAggOps(query)
	if err != nil {
		return nil, err
	}

	groups := make(map[string]*aggAccumulator, 64)
	keyBuf := make([]byte, 0, 128)
	rawVals := make([]bson.RawValue, len(parsedGroupPaths))
	rawFound := make([]bool, len(parsedGroupPaths))
	var valScratch []bson.RawValue

	for i, item := range items {
		if i&255 == 0 {
			if cErr := budget.CheckCtx(); cErr != nil {
				return nil, cErr
			}
			if i > 0 {
				runtime.Gosched()
			}
		}
		keyBuf = keyBuf[:0]
		if len(parsedGroupPaths) == 0 {
			keyBuf = append(keyBuf, "_no_group_"...)
		} else {
			for j := range parsedGroupPaths {
				gv, lookErr := item.LookupErr(parsedGroupPaths[j]...)
				if lookErr != nil {
					keyBuf = append(keyBuf, byte(catNil))
					rawFound[j] = false
				} else {
					keyBuf = appendCanonicalGroupKeyOnly(keyBuf, gv)
					rawVals[j] = gv
					rawFound[j] = true
				}
			}
		}
		acc, exists := groups[string(keyBuf)]
		if !exists {
			if mErr := budget.AddMem(int64(len(keyBuf) + 128 + len(ops)*64)); mErr != nil {
				return nil, mErr
			}
			var groupVals []any
			if len(parsedGroupPaths) > 0 {
				groupVals = make([]any, len(parsedGroupPaths))
				for j := range parsedGroupPaths {
					if rawFound[j] {
						groupVals[j] = extractGroupDisplayValue(rawVals[j])
					} else {
						groupVals[j] = nil
					}
				}
			}
			acc = newAggAccumulator(groupVals, len(ops))
			groups[string(keyBuf)] = acc
		}
		valScratch = accumulateDocIntoGroup(acc, item, ops, valScratch)
	}

	var havingEvaluator func(bson.Raw) bool
	if len(query.Having) > 0 {
		havingEvaluator = h.compileFilter(query.Having)
	}

	aggregatedResults := make([]bson.M, 0, len(groups))
	for _, acc := range groups {
		resultRow := finalizeAccumulatorRow(acc, query.GroupBy, ops)
		okHaving, hErr := evalHavingOnRow(havingEvaluator, resultRow)
		if hErr != nil {
			return nil, hErr
		}
		if okHaving {
			aggregatedResults = append(aggregatedResults, resultRow)
		}
	}
	return aggregatedResults, nil
}
