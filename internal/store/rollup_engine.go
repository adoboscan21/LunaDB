package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/big"
	"runtime"
	"sort"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsontype"

	"lunadb/internal/globalconst"
	"lunadb/internal/storage"
)

// =========================================================================
// NATIVE INCREMENTAL ROLLUPS (NSRollup = 0x08) — SYNCHRONOUS ACID ENGINE
// =========================================================================

const (
	rollupMicroScale       uint64 = 1_000_000
	rollupMaxExactIntFloat int64  = 1 << 53
)

type rollupMetricLane struct {
	nonNull int64
	sumLo   uint64
	sumHi   int64
}

func encodeRollupRowKey(colID, rollupID uint32, encodedGroupTuple []byte) []byte {
	buf := make([]byte, 10+len(encodedGroupTuple))
	buf[0] = storage.NSRollup
	binary.BigEndian.PutUint32(buf[1:5], colID)
	binary.BigEndian.PutUint32(buf[5:9], rollupID)
	buf[9] = 'r'
	copy(buf[10:], encodedGroupTuple)
	return buf
}

func encodeRollupBuildMarkerKey(colID, rollupID uint32, docID string) []byte {
	buf := make([]byte, 10+len(docID))
	buf[0] = storage.NSRollup
	binary.BigEndian.PutUint32(buf[1:5], colID)
	binary.BigEndian.PutUint32(buf[5:9], rollupID)
	buf[9] = 'b'
	copy(buf[10:], docID)
	return buf
}

func rollupRowRange(colID, rollupID uint32) (start, end []byte) {
	start = make([]byte, 10)
	start[0] = storage.NSRollup
	binary.BigEndian.PutUint32(start[1:5], colID)
	binary.BigEndian.PutUint32(start[5:9], rollupID)
	start[9] = 'r'
	return start, storage.PrefixUpperBound(start)
}

func rollupBuildMarkerRange(colID, rollupID uint32) (start, end []byte) {
	start = make([]byte, 10)
	start[0] = storage.NSRollup
	binary.BigEndian.PutUint32(start[1:5], colID)
	binary.BigEndian.PutUint32(start[5:9], rollupID)
	start[9] = 'b'
	return start, storage.PrefixUpperBound(start)
}

func addInt128(aLo uint64, aHi int64, bLo uint64, bHi int64) (uint64, int64) {
	lo, carry := addWithCarry64(aLo, bLo)
	return lo, aHi + bHi + int64(carry)
}

func addWithCarry64(a, b uint64) (uint64, uint64) {
	sum := a + b
	if sum < a {
		return sum, 1
	}
	return sum, 0
}

func negInt128(lo uint64, hi int64) (uint64, int64) {
	nLo, carry := addWithCarry64(^lo, 1)
	return nLo, ^hi + int64(carry)
}

func mulU64Micro(v uint64) (lo uint64, hi uint64) {
	// Split 64x64 multiply without extra import overhead.
	const loMask = 0xffffffff
	aLo, aHi := v&loMask, v>>32
	bLo, bHi := rollupMicroScale&loMask, rollupMicroScale>>32
	p0 := aLo * bLo
	p1 := aLo * bHi
	p2 := aHi * bLo
	p3 := aHi * bHi
	mid := (p0 >> 32) + (p1 & loMask) + (p2 & loMask)
	lo = (p0 & loMask) | (mid << 32)
	hi = p3 + (p1 >> 32) + (p2 >> 32) + (mid >> 32)
	return lo, hi
}

func int64ToMicroInt128(v int64) (uint64, int64) {
	if v == 0 {
		return 0, 0
	}
	neg := v < 0
	var abs uint64
	if v == math.MinInt64 {
		abs = uint64(1) << 63
	} else if neg {
		abs = uint64(-v)
	} else {
		abs = uint64(v)
	}
	lo, hiU := mulU64Micro(abs)
	hi := int64(hiU)
	if neg {
		return negInt128(lo, hi)
	}
	return lo, hi
}

func encodeMicroInt128FromRaw(rv bson.RawValue) (lo uint64, hi int64, ok bool) {
	switch rv.Type {
	case bsontype.Int32:
		lo, hi = int64ToMicroInt128(int64(rv.Int32()))
		return lo, hi, true
	case bsontype.Int64:
		lo, hi = int64ToMicroInt128(rv.Int64())
		return lo, hi, true
	case bsontype.Double:
		f := rv.Double()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, 0, false
		}
		if math.Abs(f) < 9e9 {
			scaled := int64(math.Round(f * 1e6))
			if scaled < 0 {
				return uint64(scaled), -1, true
			}
			return uint64(scaled), 0, true
		}
		bf := new(big.Float).SetPrec(192).SetFloat64(f)
		bf.Mul(bf, new(big.Float).SetPrec(192).SetUint64(rollupMicroScale))
		half := new(big.Float).SetPrec(192).SetFloat64(0.5)
		if bf.Sign() < 0 {
			bf.Sub(bf, half)
		} else {
			bf.Add(bf, half)
		}
		bi, _ := bf.Int(nil)
		neg := bi.Sign() < 0
		if neg {
			bi.Neg(bi)
		}
		words := bi.Bytes()
		var buf [16]byte
		if len(words) > 16 {
			return 0, 0, false
		}
		copy(buf[16-len(words):], words)
		uHi := binary.BigEndian.Uint64(buf[0:8])
		uLo := binary.BigEndian.Uint64(buf[8:16])
		if uHi >= uint64(1)<<63 {
			return 0, 0, false
		}
		if neg {
			uLo, sHi := negInt128(uLo, int64(uHi))
			return uLo, sHi, true
		}
		return uLo, int64(uHi), true
	default:
		return 0, 0, false
	}
}

func divU128ByMicro(hi, lo uint64) (qHi, qLo, rem uint64) {
	// Long division base 2^32.
	d := rollupMicroScale
	parts := [4]uint64{hi >> 32, hi & 0xffffffff, lo >> 32, lo & 0xffffffff}
	var q [4]uint64
	for i := 0; i < 4; i++ {
		cur := (rem << 32) | parts[i]
		q[i] = cur / d
		rem = cur % d
	}
	return (q[0] << 32) | q[1], (q[2] << 32) | q[3], rem
}

func decodeMicroInt128ToSum(lo uint64, hi int64) any {
	neg := hi < 0
	uLo := lo
	uHi := uint64(hi)
	if neg {
		nLo, nHi := negInt128(lo, hi)
		uLo = nLo
		uHi = uint64(nHi)
	}
	qHi, qLo, rem := divU128ByMicro(uHi, uLo)
	if rem == 0 && qHi == 0 {
		if !neg && qLo <= math.MaxInt64 {
			whole := int64(qLo)
			if whole <= rollupMaxExactIntFloat {
				return float64(whole)
			}
			return whole
		}
		if neg && qLo <= uint64(1)<<63 {
			var whole int64
			if qLo == uint64(1)<<63 {
				whole = math.MinInt64
			} else {
				whole = -int64(qLo)
			}
			if whole >= -rollupMaxExactIntFloat {
				return float64(whole)
			}
			return whole
		}
	}
	mag := float64(qHi)*math.Exp2(64) + float64(qLo) + float64(rem)/float64(rollupMicroScale)
	if neg {
		return -mag
	}
	return mag
}

func decodeMicroInt128ToFloat(lo uint64, hi int64) float64 {
	neg := hi < 0
	uLo := lo
	uHi := uint64(hi)
	if neg {
		nLo, nHi := negInt128(lo, hi)
		uLo = nLo
		uHi = uint64(nHi)
	}
	qHi, qLo, rem := divU128ByMicro(uHi, uLo)
	mag := float64(qHi)*math.Exp2(64) + float64(qLo) + float64(rem)/float64(rollupMicroScale)
	if neg {
		return -mag
	}
	return mag
}

func encodeRollupDelta(count int64, lanes []rollupMetricLane) []byte {
	out := make([]byte, 8+len(lanes)*24)
	binary.LittleEndian.PutUint64(out[0:8], uint64(count))
	for i, l := range lanes {
		off := 8 + i*24
		binary.LittleEndian.PutUint64(out[off:off+8], uint64(l.nonNull))
		binary.LittleEndian.PutUint64(out[off+8:off+16], l.sumLo)
		binary.LittleEndian.PutUint64(out[off+16:off+24], uint64(l.sumHi))
	}
	return out
}

func decodeRollupValue(raw []byte) (int64, []rollupMetricLane, bool) {
	if len(raw) < 8 || (len(raw)-8)%24 != 0 {
		return 0, nil, false
	}
	cnt := int64(binary.LittleEndian.Uint64(raw[0:8]))
	n := (len(raw) - 8) / 24
	lanes := make([]rollupMetricLane, n)
	for i := 0; i < n; i++ {
		off := 8 + i*24
		lanes[i] = rollupMetricLane{
			nonNull: int64(binary.LittleEndian.Uint64(raw[off : off+8])),
			sumLo:   binary.LittleEndian.Uint64(raw[off+8 : off+16]),
			sumHi:   int64(binary.LittleEndian.Uint64(raw[off+16 : off+24])),
		}
	}
	return cnt, lanes, true
}

func normalizeRollupSpec(spec RollupSpec) (RollupSpec, error) {
	spec.Name = strings.TrimSpace(spec.Name)
	if spec.Name == "" {
		return RollupSpec{}, fmt.Errorf("%w: rollup name cannot be empty", ErrInvalidIndexField)
	}
	if len(spec.Metrics) == 0 || len(spec.Metrics) > MaxRollupMetrics {
		return RollupSpec{}, fmt.Errorf("%w: rollup requires 1..%d metrics", ErrInvalidIndexField, MaxRollupMetrics)
	}
	seenGrp := make(map[string]struct{}, len(spec.GroupBy))
	cleanGrp := make([]string, 0, len(spec.GroupBy))
	for _, gf := range spec.GroupBy {
		gf = strings.TrimSpace(gf)
		if gf == "" {
			return RollupSpec{}, fmt.Errorf("%w: rollup group_by field cannot be empty", ErrInvalidIndexField)
		}
		if _, dup := seenGrp[gf]; dup {
			return RollupSpec{}, fmt.Errorf("%w: duplicate rollup group_by field '%s'", ErrInvalidIndexField, gf)
		}
		seenGrp[gf] = struct{}{}
		cleanGrp = append(cleanGrp, gf)
	}
	spec.GroupBy = cleanGrp

	seenAlias := make(map[string]struct{}, len(spec.Metrics))
	cleanMetrics := make([]RollupMetricSpec, len(spec.Metrics))
	for i, m := range spec.Metrics {
		m.Alias = strings.TrimSpace(m.Alias)
		m.Func = strings.ToLower(strings.TrimSpace(m.Func))
		m.Field = strings.TrimSpace(m.Field)
		if m.Alias == "" || m.Field == "" {
			return RollupSpec{}, fmt.Errorf("%w: rollup metric requires non-empty alias and field", ErrInvalidIndexField)
		}
		if _, collides := seenGrp[m.Alias]; collides {
			return RollupSpec{}, fmt.Errorf("%w: rollup metric alias '%s' collides with group_by field", ErrInvalidIndexField, m.Alias)
		}
		if _, dup := seenAlias[m.Alias]; dup {
			return RollupSpec{}, fmt.Errorf("%w: duplicate rollup metric alias '%s'", ErrInvalidIndexField, m.Alias)
		}
		seenAlias[m.Alias] = struct{}{}
		switch m.Func {
		case globalconst.AggCount:
		case globalconst.AggSum, globalconst.AggAvg, globalconst.AggMin, globalconst.AggMax:
			if m.Field == "*" {
				return RollupSpec{}, fmt.Errorf("%w: rollup metric '%s' cannot use field '*'", ErrInvalidIndexField, m.Func)
			}
		default:
			return RollupSpec{}, fmt.Errorf("%w: unsupported rollup metric func '%s'", ErrInvalidIndexField, m.Func)
		}
		cleanMetrics[i] = m
	}
	spec.Metrics = cleanMetrics
	return spec, nil
}

func equalRollupShape(a, b RollupSpec) bool {
	if a.Name != b.Name || len(a.GroupBy) != len(b.GroupBy) || len(a.Metrics) != len(b.Metrics) {
		return false
	}
	for i := range a.GroupBy {
		if a.GroupBy[i] != b.GroupBy[i] {
			return false
		}
	}
	for i := range a.Metrics {
		if a.Metrics[i] != b.Metrics[i] {
			return false
		}
	}
	return equalCanonicalFilterMaps(a.PartialFilter, b.PartialFilter)
}

func equalStringSlices(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func canonicalizeFilterValue(v any) any {
	switch tv := v.(type) {
	case map[string]any:
		keys := make([]string, 0, len(tv))
		for k := range tv {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		d := make(bson.D, 0, len(keys))
		for _, k := range keys {
			d = append(d, bson.E{Key: k, Value: canonicalizeFilterValue(tv[k])})
		}
		return d
	case bson.M:
		keys := make([]string, 0, len(tv))
		for k := range tv {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		d := make(bson.D, 0, len(keys))
		for _, k := range keys {
			d = append(d, bson.E{Key: k, Value: canonicalizeFilterValue(tv[k])})
		}
		return d
	case []any:
		out := make(bson.A, len(tv))
		for i, elem := range tv {
			out[i] = canonicalizeFilterValue(elem)
		}
		return out
	case bson.A:
		out := make(bson.A, len(tv))
		for i, elem := range tv {
			out[i] = canonicalizeFilterValue(elem)
		}
		return out
	default:
		return v
	}
}

func equalCanonicalFilterMaps(a, b map[string]any) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}
	if len(a) != len(b) {
		return false
	}
	ab, aErr := bson.Marshal(canonicalizeFilterValue(a))
	bb, bErr := bson.Marshal(canonicalizeFilterValue(b))
	if aErr != nil || bErr != nil {
		return false
	}
	return bytes.Equal(ab, bb)
}

func extractRollupGroupTuple(colID uint32, docID string, rawDoc []byte, groupBy []string) ([]byte, bool) {
	_ = colID
	if len(groupBy) == 0 {
		return nil, true
	}
	raw := bson.Raw(rawDoc)
	vals := make([]any, len(groupBy))
	descFlags := make([]bool, len(groupBy))
	for i, gf := range groupBy {
		fVals, _, err := extractFieldValues(docID, raw, gf, false)
		if err != nil || len(fVals) == 0 {
			return nil, false
		}
		vals[i] = fVals[0]
	}
	tup, _, ok := storage.EncodeCompositeTuple(vals, descFlags)
	return tup, ok
}

func computeRollupLanesForDoc(rawDoc []byte, metrics []RollupMetricSpec, sign int64) []rollupMetricLane {
	lanes := make([]rollupMetricLane, len(metrics))
	raw := bson.Raw(rawDoc)
	for i, m := range metrics {
		if m.Field == "*" {
			if m.Func == globalconst.AggCount {
				lanes[i].nonNull = sign
			}
			continue
		}
		var rv bson.RawValue
		var err error
		if strings.IndexByte(m.Field, '.') < 0 {
			rv, err = raw.LookupErr(m.Field)
		} else {
			rv, err = raw.LookupErr(strings.Split(m.Field, ".")...)
		}
		if err != nil || rv.Type == bsontype.Null || rv.Type == bsontype.Undefined {
			continue
		}
		if m.Func == globalconst.AggCount {
			lanes[i].nonNull = sign
			continue
		}
		if m.Func == globalconst.AggMin || m.Func == globalconst.AggMax {
			lanes[i].nonNull = sign
			continue
		}
		lo, hi, ok := encodeMicroInt128FromRaw(rv)
		if !ok {
			continue
		}
		lanes[i].nonNull = sign
		if sign < 0 {
			lo, hi = negInt128(lo, hi)
		}
		lanes[i].sumLo = lo
		lanes[i].sumHi = hi
	}
	return lanes
}

func isZeroRollupDelta(count int64, lanes []rollupMetricLane) bool {
	if count != 0 {
		return false
	}
	for _, l := range lanes {
		if l.nonNull != 0 || l.sumLo != 0 || l.sumHi != 0 {
			return false
		}
	}
	return true
}

func (s *PebbleStore) appendRollupPlanForDoc(
	ctx context.Context,
	engStorage storage.StorageEngine,
	docID string,
	oldRaw []byte, hadOld bool,
	newRaw []byte, hasNew bool,
	plan *indexMutationPlan,
) error {
	rollups := s.snapshotRollups(true)
	if len(rollups) == 0 {
		return nil
	}
	for _, rSpec := range rollups {
		effHadOld := hadOld
		var bKey []byte
		var markerPresent bool
		if rSpec.State == RollupStateBuilding {
			bKey = encodeRollupBuildMarkerKey(s.colID, rSpec.ID, docID)
			_, found, mErr := engStorage.Get(ctx, bKey)
			if mErr != nil {
				return mErr
			}
			markerPresent = found
			effHadOld = hadOld && markerPresent
		}

		oldMatches := effHadOld && (len(rSpec.PartialFilter) == 0 || MatchesPartialFilter(bson.Raw(oldRaw), rSpec.PartialFilter))
		newMatches := hasNew && (len(rSpec.PartialFilter) == 0 || MatchesPartialFilter(bson.Raw(newRaw), rSpec.PartialFilter))

		var oldTup, newTup []byte
		var oldOK, newOK bool
		if oldMatches {
			oldTup, oldOK = extractRollupGroupTuple(s.colID, docID, oldRaw, rSpec.GroupBy)
		}
		if newMatches {
			newTup, newOK = extractRollupGroupTuple(s.colID, docID, newRaw, rSpec.GroupBy)
		}

		if oldOK && newOK && bytes.Equal(oldTup, newTup) {
			oldLanes := computeRollupLanesForDoc(oldRaw, rSpec.Metrics, -1)
			newLanes := computeRollupLanesForDoc(newRaw, rSpec.Metrics, +1)
			netLanes := make([]rollupMetricLane, len(rSpec.Metrics))
			for i := range netLanes {
				netLanes[i].nonNull = oldLanes[i].nonNull + newLanes[i].nonNull
				netLanes[i].sumLo, netLanes[i].sumHi = addInt128(oldLanes[i].sumLo, oldLanes[i].sumHi, newLanes[i].sumLo, newLanes[i].sumHi)
			}
			if !isZeroRollupDelta(0, netLanes) {
				plan.Merges = append(plan.Merges, indexMergeOp{
					Key:   encodeRollupRowKey(s.colID, rSpec.ID, newTup),
					Value: encodeRollupDelta(0, netLanes),
				})
			}
		} else {
			if oldOK {
				oldLanes := computeRollupLanesForDoc(oldRaw, rSpec.Metrics, -1)
				plan.Merges = append(plan.Merges, indexMergeOp{
					Key:   encodeRollupRowKey(s.colID, rSpec.ID, oldTup),
					Value: encodeRollupDelta(-1, oldLanes),
				})
			}
			if newOK {
				newLanes := computeRollupLanesForDoc(newRaw, rSpec.Metrics, +1)
				plan.Merges = append(plan.Merges, indexMergeOp{
					Key:   encodeRollupRowKey(s.colID, rSpec.ID, newTup),
					Value: encodeRollupDelta(+1, newLanes),
				})
			}
		}

		if len(bKey) > 0 {
			if hasNew && !markerPresent {
				plan.Puts = append(plan.Puts, indexEntry{Key: bKey, Value: []byte{1}})
			} else if !hasNew && markerPresent {
				plan.Deletes = append(plan.Deletes, bKey)
			}
		}
	}
	return nil
}

func (s *PebbleStore) snapshotRollups(includeBuilding bool) []RollupSpec {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	if len(s.rollups) == 0 {
		return nil
	}
	out := make([]RollupSpec, 0, len(s.rollups))
	for _, r := range s.rollups {
		if includeBuilding || r.State == "" || r.State == RollupStateReady {
			out = append(out, r)
		}
	}
	return out
}

func (s *PebbleStore) ListRollups() []RollupSpec {
	return s.snapshotRollups(false)
}

func (s *PebbleStore) GetRollupByName(name string) (RollupSpec, bool) {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	for _, r := range s.rollups {
		if r.Name == name && (r.State == "" || r.State == RollupStateReady) {
			return r, true
		}
	}
	return RollupSpec{}, false
}

func (s *PebbleStore) hasSupportIndexRefLocked(idxID uint32) (string, bool) {
	for _, r := range s.rollups {
		for _, supID := range r.SupportIndexIDs {
			if supID == idxID {
				return r.Name, true
			}
		}
	}
	return "", false
}

func (s *PebbleStore) CreateRollup(ctx context.Context, spec RollupSpec) (RollupSpec, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.engine.CheckWritable(); err != nil {
		return RollupSpec{}, err
	}
	if err := s.engine.CheckQuotaForGrowth(); err != nil {
		return RollupSpec{}, err
	}
	norm, err := normalizeRollupSpec(spec)
	if err != nil {
		return RollupSpec{}, err
	}
	spec = norm

	// Idempotency / conflict check before creating any support indexes.
	s.metaMu.RLock()
	for _, ex := range s.rollups {
		if ex.Name == spec.Name {
			if ex.State == RollupStateReady && equalRollupShape(ex, spec) {
				s.metaMu.RUnlock()
				return ex, nil
			}
			s.metaMu.RUnlock()
			return RollupSpec{}, fmt.Errorf("%w: rollup '%s' already exists on collection '%s'", ErrInvalidIndexField, spec.Name, s.colName)
		}
	}
	s.metaMu.RUnlock()

	engStorage, err := s.engine.Storage()
	if err != nil {
		return RollupSpec{}, err
	}

	// Create auto-coupled B-Tree support indexes for drift-free MIN/MAX BEFORE locking metaMu/stripes!
	supportFields := make([]string, 0)
	seenSup := make(map[string]struct{})
	for _, m := range spec.Metrics {
		if m.Func == globalconst.AggMin || m.Func == globalconst.AggMax {
			if _, dup := seenSup[m.Field]; !dup {
				seenSup[m.Field] = struct{}{}
				supportFields = append(supportFields, m.Field)
			}
		}
	}
	sort.Strings(supportFields)

	if len(supportFields) > 0 {
		spec.SupportIndexIDs = make(map[string]uint32, len(supportFields))
		for _, field := range supportFields {
			supName := fmt.Sprintf("_rollup_%s_%s", spec.Name, strings.ReplaceAll(field, ".", "_"))
			fields := make([]IndexFieldSpec, 0, len(spec.GroupBy)+1)
			for _, gf := range spec.GroupBy {
				fields = append(fields, IndexFieldSpec{Field: gf, Direction: "asc"})
			}
			fields = append(fields, IndexFieldSpec{Field: field, Direction: "asc"})

			existedBefore := false
			if _, okEx := s.GetIndexByName(supName); okEx {
				existedBefore = true
			}
			created, cErr := s.CreateIndexEx(ctx, IndexSpec{
				Name:          supName,
				Type:          IndexTypeBTree,
				Fields:        fields,
				PartialFilter: spec.PartialFilter,
			})
			if cErr != nil {
				for _, own := range spec.OwnedSupportIndexes {
					_ = s.deleteIndexInternal(own, true)
				}
				return RollupSpec{}, cErr
			}
			spec.SupportIndexIDs[field] = created.ID
			if !existedBefore {
				spec.OwnedSupportIndexes = append(spec.OwnedSupportIndexes, created.Name)
			}
		}
	}

	cleanupOwnedIndexes := func() {
		for _, own := range spec.OwnedSupportIndexes {
			s.metaMu.RLock()
			var idxSpec IndexSpec
			ok := false
			for _, candidate := range s.indexes {
				if candidate.Name == own {
					idxSpec = candidate
					ok = true
					break
				}
			}
			inUse := false
			if ok {
				_, inUse = s.hasSupportIndexRefLocked(idxSpec.ID)
			}
			s.metaMu.RUnlock()
			if ok && !inUse {
				_ = s.deleteIndexInternal(own, true)
			}
		}
	}

	// Phase 1: Register BUILDING rollup atomically in catalog & capture Snapshot.
	unlockPhase1 := s.engine.LockAllStripes()
	s.metaMu.Lock()
	if s.dropped.Load() {
		s.metaMu.Unlock()
		unlockPhase1()
		return RollupSpec{}, fmt.Errorf("%w: collection '%s' was dropped", ErrKeyNotFound, s.colName)
	}
	for _, ex := range s.rollups {
		if ex.Name == spec.Name {
			s.metaMu.Unlock()
			unlockPhase1()
			cleanupOwnedIndexes()
			return RollupSpec{}, fmt.Errorf("%w: rollup '%s' already exists on collection '%s'", ErrInvalidIndexField, spec.Name, s.colName)
		}
	}
	// Re-verify all SupportIndexIDs still exist and are READY under metaMu, and claim unreferenced _rollup_<name>_* ownership.
	if len(spec.SupportIndexIDs) > 0 {
		supPrefix := fmt.Sprintf("_rollup_%s_", spec.Name)
		ownedSet := make(map[string]struct{}, len(spec.OwnedSupportIndexes))
		for _, own := range spec.OwnedSupportIndexes {
			ownedSet[own] = struct{}{}
		}
		for field, supID := range spec.SupportIndexIDs {
			var foundIdx *IndexSpec
			for i := range s.indexes {
				if s.indexes[i].ID == supID {
					foundIdx = &s.indexes[i]
					break
				}
			}
			if foundIdx == nil || (foundIdx.State != "" && foundIdx.State != IndexStateReady) {
				s.metaMu.Unlock()
				unlockPhase1()
				cleanupOwnedIndexes()
				return RollupSpec{}, fmt.Errorf("%w: rollup support index for field '%s' (id %d) missing or not ready", ErrInvalidIndexField, field, supID)
			}
			if strings.HasPrefix(foundIdx.Name, supPrefix) {
				if _, alreadyOwned := ownedSet[foundIdx.Name]; !alreadyOwned {
					if _, inUse := s.hasSupportIndexRefLocked(foundIdx.ID); !inUse {
						ownedSet[foundIdx.Name] = struct{}{}
						spec.OwnedSupportIndexes = append(spec.OwnedSupportIndexes, foundIdx.Name)
					}
				}
			}
		}
	}
	if s.nextRollupID == 0 {
		s.nextRollupID = 1
	}
	spec.ID = s.nextRollupID
	s.nextRollupID++
	spec.State = RollupStateBuilding
	spec.CreatedAt = time.Now().UTC()
	s.rollups = append(s.rollups, spec)

	tb1, err := s.engine.NewTrackedBatch(false)
	if err != nil {
		s.rollups = s.rollups[:len(s.rollups)-1]
		s.metaMu.Unlock()
		unlockPhase1()
		cleanupOwnedIndexes()
		return RollupSpec{}, err
	}
	if err := s.persistCatalogLocked(ctx, tb1); err != nil {
		_ = tb1.Close()
		s.rollups = s.rollups[:len(s.rollups)-1]
		s.metaMu.Unlock()
		unlockPhase1()
		cleanupOwnedIndexes()
		return RollupSpec{}, err
	}
	rollbackBuilding := func() {
		unlockRoll := s.engine.LockAllStripes()
		s.metaMu.Lock()
		if s.dropped.Load() {
			s.metaMu.Unlock()
			unlockRoll()
			return
		}
		filtered := make([]RollupSpec, 0, len(s.rollups))
		for _, r := range s.rollups {
			if r.ID != spec.ID {
				filtered = append(filtered, r)
			}
		}
		origRollups := s.rollups
		rolledBack := false
		if tbRoll, rErr := s.engine.NewTrackedBatch(false); rErr == nil {
			rStart, rEnd := storage.IndexRange(storage.NSRollup, s.colID, spec.ID)
			_ = tbRoll.DeleteRange(rStart, rEnd)
			mStart, mEnd := rollupBuildMarkerRange(s.colID, spec.ID)
			_ = tbRoll.DeleteRange(mStart, mEnd)
			s.rollups = filtered
			pErr := s.persistCatalogLocked(context.Background(), tbRoll)
			s.rollups = origRollups
			if pErr == nil {
				cErr := tbRoll.Commit(context.Background())
				if cErr == nil || tbRoll.CommittedLocally() {
					s.rollups = filtered
					rolledBack = true
				}
			}
			_ = tbRoll.Close()
		}
		s.metaMu.Unlock()
		unlockRoll()
		if rolledBack {
			cleanupOwnedIndexes()
		}
	}

	if commitErr := tb1.Commit(ctx); commitErr != nil {
		committed := tb1.CommittedLocally()
		_ = tb1.Close()
		if !committed {
			s.rollups = s.rollups[:len(s.rollups)-1]
		}
		s.metaMu.Unlock()
		unlockPhase1()
		if committed {
			rollbackBuilding()
		} else {
			cleanupOwnedIndexes()
		}
		return RollupSpec{}, commitErr
	}
	_ = tb1.Close()
	snap, snapErr := engStorage.NewSnapshot(ctx)
	s.metaMu.Unlock()
	unlockPhase1()

	if snapErr != nil {
		rollbackBuilding()
		return RollupSpec{}, snapErr
	}

	// Phase 2: Online paginated Snapshot backfill with 'b' marker coordination.
	dStart, dEnd := storage.CollectionDataRange(s.colID)
	it, err := snap.NewIter(ctx, storage.IterOptions{LowerBound: dStart, UpperBound: dEnd})
	if err != nil {
		_ = snap.Close()
		rollbackBuilding()
		return RollupSpec{}, err
	}

	chunkSize := 500
	if storage.IsLowMemoryProfile(s.engine.MemoryProfile()) {
		chunkSize = 200
	}
	chunkDocIDs := make([]string, 0, chunkSize)

	flushChunk := func() error {
		if len(chunkDocIDs) == 0 {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		docKeys := make([][]byte, len(chunkDocIDs))
		for i, id := range chunkDocIDs {
			docKeys[i] = storage.EncodeDocKey(s.colID, id)
		}
		unlock := s.engine.LockKeys(docKeys)
		if s.dropped.Load() {
			unlock()
			return fmt.Errorf("%w: collection '%s' was dropped", ErrKeyNotFound, s.colName)
		}
		tb, bErr := s.engine.NewTrackedBatch(false)
		if bErr != nil {
			unlock()
			return bErr
		}
		for i, id := range chunkDocIDs {
			bKey := encodeRollupBuildMarkerKey(s.colID, spec.ID, id)
			if _, marked, mErr := engStorage.Get(ctx, bKey); mErr != nil {
				_ = tb.Close()
				unlock()
				return mErr
			} else if marked {
				continue
			}
			liveEnv, found, gErr := engStorage.Get(ctx, docKeys[i])
			if gErr != nil {
				_ = tb.Close()
				unlock()
				return gErr
			}
			if !found {
				continue
			}
			payload, _, _, decErr := storage.DecodeRecordEnvelope(liveEnv)
			if decErr != nil {
				continue
			}
			if len(spec.PartialFilter) == 0 || MatchesPartialFilter(bson.Raw(payload), spec.PartialFilter) {
				if tup, okTup := extractRollupGroupTuple(s.colID, id, payload, spec.GroupBy); okTup {
					lanes := computeRollupLanesForDoc(payload, spec.Metrics, +1)
					if err := tb.Merge(encodeRollupRowKey(s.colID, spec.ID, tup), encodeRollupDelta(+1, lanes)); err != nil {
						_ = tb.Close()
						unlock()
						return err
					}
				}
			}
			if err := tb.Set(bKey, []byte{1}); err != nil {
				_ = tb.Close()
				unlock()
				return err
			}
		}
		cErr := tb.Commit(ctx)
		_ = tb.Close()
		unlock()
		chunkDocIDs = chunkDocIDs[:0]
		return cErr
	}

	var iterErr error
	for it.First(); it.Valid(); it.Next() {
		if ctx.Err() != nil {
			iterErr = ctx.Err()
			break
		}
		_, docID, ok := storage.DecodeDocKey(it.Key())
		if !ok {
			continue
		}
		chunkDocIDs = append(chunkDocIDs, docID)
		if len(chunkDocIDs) >= chunkSize {
			if err := flushChunk(); err != nil {
				iterErr = err
				break
			}
			runtime.Gosched()
		}
	}
	if iterErr == nil {
		iterErr = it.Error()
	}
	_ = it.Close()
	_ = snap.Close()
	if iterErr == nil {
		iterErr = flushChunk()
	}
	if iterErr != nil {
		rollbackBuilding()
		return RollupSpec{}, iterErr
	}

	// Phase 3: Remove temporary 'b' markers and mark rollup READY atomically.
	unlockPhase3 := s.engine.LockAllStripes()
	s.metaMu.Lock()
	if s.dropped.Load() {
		s.metaMu.Unlock()
		unlockPhase3()
		return RollupSpec{}, fmt.Errorf("%w: collection '%s' was dropped", ErrKeyNotFound, s.colName)
	}
	targetPos := -1
	for i := range s.rollups {
		if s.rollups[i].ID == spec.ID {
			targetPos = i
			break
		}
	}
	if targetPos < 0 {
		s.metaMu.Unlock()
		unlockPhase3()
		cleanupOwnedIndexes()
		return RollupSpec{}, errors.New("rollup disappeared during Phase 3 activation")
	}
	prevState := s.rollups[targetPos].State
	s.rollups[targetPos].State = RollupStateReady
	spec.State = RollupStateReady

	tb3, err := s.engine.NewTrackedBatch(false)
	if err != nil {
		s.rollups[targetPos].State = prevState
		s.metaMu.Unlock()
		unlockPhase3()
		rollbackBuilding()
		return RollupSpec{}, err
	}
	mStart, mEnd := rollupBuildMarkerRange(s.colID, spec.ID)
	if err := tb3.DeleteRange(mStart, mEnd); err != nil {
		_ = tb3.Close()
		s.rollups[targetPos].State = prevState
		s.metaMu.Unlock()
		unlockPhase3()
		rollbackBuilding()
		return RollupSpec{}, err
	}
	if err := s.persistCatalogLocked(ctx, tb3); err != nil {
		_ = tb3.Close()
		s.rollups[targetPos].State = prevState
		s.metaMu.Unlock()
		unlockPhase3()
		rollbackBuilding()
		return RollupSpec{}, err
	}
	commitErr := tb3.Commit(ctx)
	committedLocally := tb3.CommittedLocally()
	_ = tb3.Close()
	if commitErr != nil && !committedLocally {
		s.rollups[targetPos].State = prevState
		s.metaMu.Unlock()
		unlockPhase3()
		rollbackBuilding()
		return RollupSpec{}, commitErr
	}
	s.metaMu.Unlock()
	unlockPhase3()
	s.engine.RefreshDiskBytes()
	return spec, commitErr
}

func (s *PebbleStore) DeleteRollup(name string) error {
	name = strings.TrimSpace(name)
	if name == "" {
		return ErrInvalidIndexField
	}
	if err := s.engine.CheckWritable(); err != nil {
		return err
	}

	ctx := context.Background()
	unlockStripes := s.engine.LockAllStripes()
	s.metaMu.Lock()
	if s.dropped.Load() {
		s.metaMu.Unlock()
		unlockStripes()
		return fmt.Errorf("%w: collection '%s' was dropped", ErrKeyNotFound, s.colName)
	}

	targetIdx := -1
	for i, r := range s.rollups {
		if r.Name == name {
			targetIdx = i
			break
		}
	}
	if targetIdx < 0 {
		s.metaMu.Unlock()
		unlockStripes()
		return nil
	}
	removed := s.rollups[targetIdx]
	nextRollups := make([]RollupSpec, 0, len(s.rollups)-1)
	nextRollups = append(nextRollups, s.rollups[:targetIdx]...)
	nextRollups = append(nextRollups, s.rollups[targetIdx+1:]...)

	tb, err := s.engine.NewTrackedBatch(false)
	if err != nil {
		s.metaMu.Unlock()
		unlockStripes()
		return err
	}
	rStart, rEnd := storage.IndexRange(storage.NSRollup, s.colID, removed.ID)
	if err := tb.DeleteRange(rStart, rEnd); err != nil {
		_ = tb.Close()
		s.metaMu.Unlock()
		unlockStripes()
		return err
	}
	prevRollups := s.rollups
	prevIndexes := s.indexes
	s.rollups = nextRollups

	// Drop unreferenced auto-created support indexes atomically inside the SAME TrackedBatch
	// under LockAllStripes + metaMu.Lock() so zero crash/race orphans remain.
	var droppedIdxIDs []uint32
	if len(removed.OwnedSupportIndexes) > 0 {
		ownedSet := make(map[string]struct{}, len(removed.OwnedSupportIndexes))
		for _, own := range removed.OwnedSupportIndexes {
			ownedSet[own] = struct{}{}
		}
		keptIndexes := make([]IndexSpec, 0, len(s.indexes))
		for _, idx := range s.indexes {
			if _, isOwned := ownedSet[idx.Name]; isOwned {
				if _, stillReferenced := s.hasSupportIndexRefLocked(idx.ID); !stillReferenced {
					iStart, iEnd := storage.IndexRange(storage.NSIndex, s.colID, idx.ID)
					if err := tb.DeleteRange(iStart, iEnd); err != nil {
						s.rollups = prevRollups
						_ = tb.Close()
						s.metaMu.Unlock()
						unlockStripes()
						return err
					}
					if idx.HasCI {
						ciStart, ciEnd := storage.IndexRange(storage.NSIndexCI, s.colID, idx.ID)
						if err := tb.DeleteRange(ciStart, ciEnd); err != nil {
							s.rollups = prevRollups
							_ = tb.Close()
							s.metaMu.Unlock()
							unlockStripes()
							return err
						}
					}
					if err := tb.Delete(storage.EncodeStatsKey(s.colID, idx.ID)); err != nil {
						s.rollups = prevRollups
						_ = tb.Close()
						s.metaMu.Unlock()
						unlockStripes()
						return err
					}
					droppedIdxIDs = append(droppedIdxIDs, idx.ID)
					continue
				}
			}
			keptIndexes = append(keptIndexes, idx)
		}
		s.indexes = keptIndexes
	}

	if err := s.persistCatalogLocked(ctx, tb); err != nil {
		s.rollups = prevRollups
		s.indexes = prevIndexes
		_ = tb.Close()
		s.metaMu.Unlock()
		unlockStripes()
		return err
	}
	commitErr := tb.Commit(ctx)
	if commitErr != nil && !tb.CommittedLocally() {
		s.rollups = prevRollups
		s.indexes = prevIndexes
		_ = tb.Close()
		s.metaMu.Unlock()
		unlockStripes()
		return commitErr
	}
	for _, id := range droppedIdxIDs {
		delete(s.statsByIdx, id)
	}
	_ = tb.Close()
	s.metaMu.Unlock()
	unlockStripes()

	s.engine.RefreshDiskBytes()
	return commitErr
}

func (s *PebbleStore) QueryRollup(ctx context.Context, name string) ([]bson.M, RollupSpec, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	spec, ok := s.GetRollupByName(name)
	if !ok {
		return nil, RollupSpec{}, fmt.Errorf("%w: rollup '%s' not found on collection '%s'", ErrKeyNotFound, name, s.colName)
	}
	engStorage, err := s.engine.Storage()
	if err != nil {
		return nil, RollupSpec{}, err
	}
	snap, err := engStorage.NewSnapshot(ctx)
	if err != nil {
		return nil, RollupSpec{}, err
	}
	defer snap.Close()

	rStart, rEnd := rollupRowRange(s.colID, spec.ID)
	it, err := snap.NewIter(ctx, storage.IterOptions{LowerBound: rStart, UpperBound: rEnd})
	if err != nil {
		return nil, RollupSpec{}, err
	}
	defer it.Close()

	lookupMinMax := func(supIdxID uint32, rawGroupTuple []byte, wantMax bool) any {
		prefix := append(storage.EncodeIndexPrefixHeader(storage.NSIndex, s.colID, supIdxID), rawGroupTuple...)
		lower := append(append([]byte(nil), prefix...), storage.IdxTypeNumber) // skip IdxTypeNull (0x00)
		upper := storage.PrefixUpperBound(prefix)
		supIt, sErr := snap.NewIter(ctx, storage.IterOptions{LowerBound: lower, UpperBound: upper})
		if sErr != nil {
			return nil
		}
		defer supIt.Close()
		var valid bool
		if wantMax {
			valid = supIt.Last()
		} else {
			valid = supIt.First()
		}
		for ; valid && supIt.Valid(); {
			k := supIt.Key()
			if len(k) > 9+len(rawGroupTuple) {
				tail := k[9+len(rawGroupTuple):]
				if len(tail) > 0 && tail[0] != storage.IdxTypeBool {
					if val, _, okDec := storage.DecodeScalar(tail); okDec {
						switch v := val.(type) {
						case bool:
							// Never let booleans pollute MIN/MAX numeric/string/date aggregates.
						case float64:
							if !math.IsNaN(v) && !math.IsInf(v, 0) {
								return v
							}
						default:
							return v
						}
					}
				}
			}
			if wantMax {
				valid = supIt.Prev()
			} else {
				valid = supIt.Next()
			}
		}
		return nil
	}

	var rows []bson.M
	seen := 0
	for it.First(); it.Valid(); it.Next() {
		seen++
		if seen&255 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, RollupSpec{}, err
			}
			runtime.Gosched()
		}
		count, lanes, okDec := decodeRollupValue(it.Value())
		if !okDec || count <= 0 {
			continue
		}
		k := it.Key()
		if len(k) < 10 {
			continue
		}
		rawTuple := k[10:]
		row := make(bson.M, len(spec.GroupBy)+len(spec.Metrics))
		off := 0
		for _, gf := range spec.GroupBy {
			val, n, okS := storage.DecodeScalar(rawTuple[off:])
			if !okS {
				break
			}
			setNestedMapValue(row, gf, val)
			off += n
		}
		for i, m := range spec.Metrics {
			var lane rollupMetricLane
			if i < len(lanes) {
				lane = lanes[i]
			}
			switch m.Func {
			case globalconst.AggCount:
				if m.Field == "*" {
					row[m.Alias] = int(count)
				} else {
					row[m.Alias] = int(lane.nonNull)
				}
			case globalconst.AggSum:
				if lane.nonNull == 0 {
					row[m.Alias] = nil
				} else {
					row[m.Alias] = decodeMicroInt128ToSum(lane.sumLo, lane.sumHi)
				}
			case globalconst.AggAvg:
				if lane.nonNull == 0 {
					row[m.Alias] = nil
				} else {
					row[m.Alias] = decodeMicroInt128ToFloat(lane.sumLo, lane.sumHi) / float64(lane.nonNull)
				}
			case globalconst.AggMin:
				if supID, okSup := spec.SupportIndexIDs[m.Field]; okSup {
					row[m.Alias] = lookupMinMax(supID, rawTuple, false)
				} else {
					row[m.Alias] = nil
				}
			case globalconst.AggMax:
				if supID, okSup := spec.SupportIndexIDs[m.Field]; okSup {
					row[m.Alias] = lookupMinMax(supID, rawTuple, true)
				} else {
					row[m.Alias] = nil
				}
			}
		}
		rows = append(rows, row)
	}
	if err := it.Error(); err != nil {
		return nil, RollupSpec{}, err
	}
	if rows == nil {
		rows = []bson.M{}
	}
	return rows, spec, nil
}
