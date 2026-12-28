package store

import (
	"encoding/binary"
	"fmt"
	"math"
	"strings"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsontype"
)

const (
	MaxVectorDimensions     = 4096
	DefaultHNSWM            = 16
	MaxHNSWM                = 64
	DefaultHNSWEfConstruct  = 128
	MaxHNSWEfConstruct      = 512
	DefaultHNSWEfSearch     = 64
	MaxHNSWEfSearch         = 512

	VectorMetricCosine = "cosine"
	VectorMetricDot    = "dot"
	VectorMetricL2     = "l2"

	VectorQuantInt8    = "int8"
	VectorQuantFloat16 = "float16"
	VectorQuantFloat32 = "float32"
)

// Static 64K IEEE-754 binary16 -> binary32 table (256 KiB, initialized once at startup for branchless 4x-unrolled kernels).
var fp16ToFp32Table [65536]float32

func init() {
	for u := 0; u < 65536; u++ {
		fp16ToFp32Table[u] = decodeFloat16Slow(uint16(u))
	}
}

func decodeFloat16Slow(h uint16) float32 {
	sign := uint32(h>>15) << 31
	exp := uint32((h >> 10) & 0x1F)
	mant := uint32(h & 0x03FF)
	switch exp {
	case 0:
		if mant == 0 {
			return math.Float32frombits(sign)
		}
		// Subnormal binary16
		for (mant & 0x0400) == 0 {
			mant <<= 1
			exp--
		}
		exp++
		mant &= ^uint32(0x0400)
		return math.Float32frombits(sign | ((exp + (127 - 15)) << 23) | (mant << 13))
	case 31:
		return math.Float32frombits(sign | 0x7F800000 | (mant << 13))
	default:
		return math.Float32frombits(sign | ((exp + (127 - 15)) << 23) | (mant << 13))
	}
}

func encodeFloat32ToFloat16(f float32) uint16 {
	bits := math.Float32bits(f)
	sign := uint16((bits >> 16) & 0x8000)
	exp := int((bits>>23)&0xFF) - 127 + 15
	mant := bits & 0x007FFFFF
	if exp <= 0 {
		if exp < -10 {
			return sign
		}
		mant |= 0x00800000
		shift := uint(14 - exp)
		halfMant := mant >> shift
		if (mant>>(shift-1))&1 != 0 && ((halfMant&1) != 0 || (mant&((1<<(shift-1))-1)) != 0) {
			halfMant++
		}
		return sign | uint16(halfMant)
	}
	if exp >= 31 {
		// Clamp finite overflow to max finite binary16 (65504.0) so quantized vectors remain finite.
		return sign | 0x7BFF
	}
	halfMant := mant >> 13
	if (mant&0x1000) != 0 && ((halfMant&1) != 0 || (mant&0x0FFF) != 0) {
		halfMant++
		if halfMant == 0x0400 {
			halfMant = 0
			exp++
			if exp >= 31 {
				return sign | 0x7BFF
			}
		}
	}
	return sign | uint16(exp<<10) | uint16(halfMant)
}

// validateAndPrepareVector checks finite components, exact dimensions, and unit-normalizes in-place for cosine metric.
func validateAndPrepareVector(vec []float32, dims int, metric, field string) ([]float32, error) {
	if len(vec) != dims {
		return nil, fmt.Errorf("%w: vector on '%s' has length %d, expected %d", ErrInvalidIndexField, field, len(vec), dims)
	}
	out := make([]float32, dims)
	var sumSq float64
	var minV, maxV float32
	for i, v := range vec {
		f64 := float64(v)
		if math.IsNaN(f64) || math.IsInf(f64, 0) {
			return nil, fmt.Errorf("%w: vector on '%s' contains non-finite component at [%d]", ErrInvalidIndexField, field, i)
		}
		if i == 0 {
			minV, maxV = v, v
		} else {
			if v < minV {
				minV = v
			}
			if v > maxV {
				maxV = v
			}
		}
		out[i] = v
		sumSq += f64 * f64
	}
	if math.IsNaN(sumSq) || math.IsInf(sumSq, 0) || math.IsInf(float64(float32(sumSq)), 0) || math.IsInf(float64(maxV-minV), 0) {
		return nil, fmt.Errorf("%w: vector magnitude on '%s' overflows finite float32 distance arithmetic", ErrInvalidIndexField, field)
	}
	if metric == VectorMetricCosine {
		norm := math.Sqrt(sumSq)
		if norm <= 1e-12 || math.IsNaN(norm) || math.IsInf(norm, 0) {
			return nil, fmt.Errorf("%w: zero-norm vector is not allowed for cosine metric on '%s'", ErrInvalidIndexField, field)
		}
		inv := float32(1.0 / norm)
		for i := range out {
			out[i] *= inv
		}
	}
	return out, nil
}

// extractVectorFromBSON extracts a vector field from rawDoc, returning (nil, false, nil) if the field is absent/null.
func extractVectorFromBSON(rawDoc []byte, spec IndexSpec) ([]float32, bool, error) {
	if len(rawDoc) == 0 || spec.Vector == nil || len(spec.Fields) == 0 {
		return nil, false, nil
	}
	if len(spec.PartialFilter) > 0 && !MatchesPartialFilter(bson.Raw(rawDoc), spec.PartialFilter) {
		return nil, false, nil
	}
	field := spec.Fields[0].Field
	raw := bson.Raw(rawDoc)
	var rv bson.RawValue
	var err error
	if strings.IndexByte(field, '.') < 0 {
		rv, err = raw.LookupErr(field)
	} else {
		rv, err = raw.LookupErr(strings.Split(field, ".")...)
	}
	if err != nil || rv.Type == bsontype.Null || rv.Type == bsontype.Undefined {
		return nil, false, nil
	}
	dims := spec.Vector.Dimensions
	switch rv.Type {
	case bsontype.Array:
		elems, aErr := rv.Array().Values()
		if aErr != nil {
			return nil, false, fmt.Errorf("%w: malformed BSON vector array on '%s'", ErrInvalidIndexField, field)
		}
		if len(elems) != dims {
			return nil, false, fmt.Errorf("%w: vector field '%s' has dimension %d, expected %d", ErrInvalidIndexField, field, len(elems), dims)
		}
		tmp := make([]float32, dims)
		for i, el := range elems {
			var f64 float64
			switch el.Type {
			case bsontype.Double:
				f64 = el.Double()
			case bsontype.Int32:
				f64 = float64(el.Int32())
			case bsontype.Int64:
				f64 = float64(el.Int64())
			default:
				return nil, false, fmt.Errorf("%w: vector field '%s'[%d] must be numeric, got %s", ErrInvalidIndexField, field, i, el.Type.String())
			}
			if math.IsNaN(f64) || math.IsInf(f64, 0) {
				return nil, false, fmt.Errorf("%w: vector field '%s'[%d] is non-finite", ErrInvalidIndexField, field, i)
			}
			tmp[i] = float32(f64)
		}
		prep, vErr := validateAndPrepareVector(tmp, dims, spec.Vector.Metric, field)
		if vErr != nil {
			return nil, false, vErr
		}
		return prep, true, nil
	default:
		return nil, false, fmt.Errorf("%w: vector field '%s' must be an array, got %s", ErrInvalidIndexField, field, rv.Type.String())
	}
}

func vectorsEqualExact(a, b []float32) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if math.Float32bits(a[i]) != math.Float32bits(b[i]) {
			return false
		}
	}
	return true
}

func encodeFloat32Bytes(vec []float32) []byte {
	out := make([]byte, len(vec)*4)
	for i, v := range vec {
		binary.LittleEndian.PutUint32(out[i*4:(i+1)*4], math.Float32bits(v))
	}
	return out
}

func encodeFloat16Bytes(vec []float32) []byte {
	out := make([]byte, len(vec)*2)
	for i, v := range vec {
		binary.LittleEndian.PutUint16(out[i*2:(i+1)*2], encodeFloat32ToFloat16(v))
	}
	return out
}

// encodeSQ8Bytes encodes vec into [min float32 LE][scale float32 LE][normSq float32 LE][uint8 codes × D] (12 + D bytes).
func encodeSQ8Bytes(vec []float32) []byte {
	d := len(vec)
	out := make([]byte, 12+d)
	if d == 0 {
		return out
	}
	minV := vec[0]
	maxV := vec[0]
	var normSq float32
	for _, v := range vec {
		if v < minV {
			minV = v
		}
		if v > maxV {
			maxV = v
		}
		normSq += v * v
	}
	span := maxV - minV
	var scale float32
	var invScale float32
	if span > 1e-12 {
		scale = span / 255.0
		invScale = 255.0 / span
	}
	binary.LittleEndian.PutUint32(out[0:4], math.Float32bits(minV))
	binary.LittleEndian.PutUint32(out[4:8], math.Float32bits(scale))
	binary.LittleEndian.PutUint32(out[8:12], math.Float32bits(normSq))
	codes := out[12:]
	if invScale == 0 {
		return out
	}
	for i, v := range vec {
		c := int((v-minV)*invScale + 0.5)
		if c < 0 {
			c = 0
		} else if c > 255 {
			c = 255
		}
		codes[i] = byte(c)
	}
	return out
}

func encodeQuantizedVector(vec []float32, quant string) []byte {
	switch quant {
	case VectorQuantFloat32:
		return encodeFloat32Bytes(vec)
	case VectorQuantFloat16:
		return encodeFloat16Bytes(vec)
	default:
		return encodeSQ8Bytes(vec)
	}
}

func decodeQuantizedInto(dst []float32, raw []byte, quant string) bool {
	d := len(dst)
	switch quant {
	case VectorQuantFloat32:
		if len(raw) < d*4 {
			return false
		}
		for i := 0; i < d; i++ {
			dst[i] = math.Float32frombits(binary.LittleEndian.Uint32(raw[i*4 : (i+1)*4]))
		}
		return true
	case VectorQuantFloat16:
		if len(raw) < d*2 {
			return false
		}
		for i := 0; i < d; i++ {
			dst[i] = fp16ToFp32Table[binary.LittleEndian.Uint16(raw[i*2:(i+1)*2])]
		}
		return true
	default: // SQ8
		if len(raw) < 12+d {
			return false
		}
		minV := math.Float32frombits(binary.LittleEndian.Uint32(raw[0:4]))
		scale := math.Float32frombits(binary.LittleEndian.Uint32(raw[4:8]))
		codes := raw[12 : 12+d]
		for i := 0; i < d; i++ {
			dst[i] = minV + scale*float32(codes[i])
		}
		return true
	}
}

// Precomputed query vector helper (sum(q) and ||q||^2 computed ONCE per query!).
type preparedQueryVec struct {
	q      []float32
	qSum   float32
	qNorm2 float32
}

func newPreparedQueryVec(q []float32) preparedQueryVec {
	var s, n2 float32
	for _, v := range q {
		s += v
		n2 += v * v
	}
	return preparedQueryVec{q: q, qSum: s, qNorm2: n2}
}

// 4x-unrolled algebraic SQ8 dot product: min*sum(q) + scale*sum(q[i]*float32(code[i])). Zero heap allocations!
func dotSQ8(pq preparedQueryVec, raw []byte) float32 {
	d := len(pq.q)
	if len(raw) < 12+d {
		return 0
	}
	minV := math.Float32frombits(binary.LittleEndian.Uint32(raw[0:4]))
	scale := math.Float32frombits(binary.LittleEndian.Uint32(raw[4:8]))
	if scale == 0 {
		return minV * pq.qSum
	}
	codes := raw[12 : 12+d]
	q := pq.q
	var a0, a1, a2, a3 float32
	i := 0
	for ; i+3 < d; i += 4 {
		a0 += q[i] * float32(codes[i])
		a1 += q[i+1] * float32(codes[i+1])
		a2 += q[i+2] * float32(codes[i+2])
		a3 += q[i+3] * float32(codes[i+3])
	}
	sumCodes := (a0 + a1) + (a2 + a3)
	for ; i < d; i++ {
		sumCodes += q[i] * float32(codes[i])
	}
	return minV*pq.qSum + scale*sumCodes
}

func l2SqSQ8(pq preparedQueryVec, raw []byte) float32 {
	if len(raw) < 12+len(pq.q) {
		return math.MaxFloat32
	}
	normSq := math.Float32frombits(binary.LittleEndian.Uint32(raw[8:12]))
	dot := dotSQ8(pq, raw)
	v := pq.qNorm2 + normSq - 2.0*dot
	if math.IsNaN(float64(v)) {
		return math.MaxFloat32
	}
	if v < 0 {
		return 0
	}
	return v
}

func dotFP16(q []float32, raw []byte) float32 {
	d := len(q)
	if len(raw) < d*2 {
		return 0
	}
	var a0, a1, a2, a3 float32
	i := 0
	for ; i+3 < d; i += 4 {
		o := i * 2
		a0 += q[i] * fp16ToFp32Table[binary.LittleEndian.Uint16(raw[o:o+2])]
		a1 += q[i+1] * fp16ToFp32Table[binary.LittleEndian.Uint16(raw[o+2:o+4])]
		a2 += q[i+2] * fp16ToFp32Table[binary.LittleEndian.Uint16(raw[o+4:o+6])]
		a3 += q[i+3] * fp16ToFp32Table[binary.LittleEndian.Uint16(raw[o+6:o+8])]
	}
	acc := (a0 + a1) + (a2 + a3)
	for ; i < d; i++ {
		o := i * 2
		acc += q[i] * fp16ToFp32Table[binary.LittleEndian.Uint16(raw[o:o+2])]
	}
	return acc
}

func l2SqFP16(q []float32, raw []byte) float32 {
	d := len(q)
	if len(raw) < d*2 {
		return math.MaxFloat32
	}
	var a0, a1, a2, a3 float32
	i := 0
	for ; i+3 < d; i += 4 {
		o := i * 2
		d0 := q[i] - fp16ToFp32Table[binary.LittleEndian.Uint16(raw[o:o+2])]
		d1 := q[i+1] - fp16ToFp32Table[binary.LittleEndian.Uint16(raw[o+2:o+4])]
		d2 := q[i+2] - fp16ToFp32Table[binary.LittleEndian.Uint16(raw[o+4:o+6])]
		d3 := q[i+3] - fp16ToFp32Table[binary.LittleEndian.Uint16(raw[o+6:o+8])]
		a0 += d0 * d0
		a1 += d1 * d1
		a2 += d2 * d2
		a3 += d3 * d3
	}
	acc := (a0 + a1) + (a2 + a3)
	for ; i < d; i++ {
		o := i * 2
		df := q[i] - fp16ToFp32Table[binary.LittleEndian.Uint16(raw[o:o+2])]
		acc += df * df
	}
	return acc
}

func dotFP32Bytes(q []float32, raw []byte) float32 {
	d := len(q)
	if len(raw) < d*4 {
		return 0
	}
	var a0, a1, a2, a3 float32
	i := 0
	for ; i+3 < d; i += 4 {
		o := i * 4
		a0 += q[i] * math.Float32frombits(binary.LittleEndian.Uint32(raw[o:o+4]))
		a1 += q[i+1] * math.Float32frombits(binary.LittleEndian.Uint32(raw[o+4:o+8]))
		a2 += q[i+2] * math.Float32frombits(binary.LittleEndian.Uint32(raw[o+8:o+12]))
		a3 += q[i+3] * math.Float32frombits(binary.LittleEndian.Uint32(raw[o+12:o+16]))
	}
	acc := (a0 + a1) + (a2 + a3)
	for ; i < d; i++ {
		o := i * 4
		acc += q[i] * math.Float32frombits(binary.LittleEndian.Uint32(raw[o:o+4]))
	}
	return acc
}

func l2SqFP32Bytes(q []float32, raw []byte) float32 {
	d := len(q)
	if len(raw) < d*4 {
		return math.MaxFloat32
	}
	var a0, a1, a2, a3 float32
	i := 0
	for ; i+3 < d; i += 4 {
		o := i * 4
		d0 := q[i] - math.Float32frombits(binary.LittleEndian.Uint32(raw[o:o+4]))
		d1 := q[i+1] - math.Float32frombits(binary.LittleEndian.Uint32(raw[o+4:o+8]))
		d2 := q[i+2] - math.Float32frombits(binary.LittleEndian.Uint32(raw[o+8:o+12]))
		d3 := q[i+3] - math.Float32frombits(binary.LittleEndian.Uint32(raw[o+12:o+16]))
		a0 += d0 * d0
		a1 += d1 * d1
		a2 += d2 * d2
		a3 += d3 * d3
	}
	acc := (a0 + a1) + (a2 + a3)
	for ; i < d; i++ {
		o := i * 4
		df := q[i] - math.Float32frombits(binary.LittleEndian.Uint32(raw[o:o+4]))
		acc += df * df
	}
	return acc
}

// evalTraversalDist evaluates order-preserving traversal distance (smaller is closer) against a zero-copy quantized slice.
// For L2 we keep squared distance during graph traversal to avoid math.Sqrt per node, applying math.Sqrt only on final hits.
func evalTraversalDist(pq preparedQueryVec, raw []byte, metric, quant string) float32 {
	switch metric {
	case VectorMetricL2:
		switch quant {
		case VectorQuantFloat32:
			return l2SqFP32Bytes(pq.q, raw)
		case VectorQuantFloat16:
			return l2SqFP16(pq.q, raw)
		default:
			return l2SqSQ8(pq, raw)
		}
	case VectorMetricDot:
		var dot float32
		switch quant {
		case VectorQuantFloat32:
			dot = dotFP32Bytes(pq.q, raw)
		case VectorQuantFloat16:
			dot = dotFP16(pq.q, raw)
		default:
			dot = dotSQ8(pq, raw)
		}
		return -dot
	default: // cosine (unit-normalized on write & query)
		var dot float32
		switch quant {
		case VectorQuantFloat32:
			dot = dotFP32Bytes(pq.q, raw)
		case VectorQuantFloat16:
			dot = dotFP16(pq.q, raw)
		default:
			dot = dotSQ8(pq, raw)
		}
		d := 1.0 - dot
		if d < 0 {
			return 0
		}
		return d
	}
}

func evalExactFloat32Dist(a, b []float32, metric string) float32 {
	d := len(a)
	if len(b) < d {
		d = len(b)
	}
	if metric == VectorMetricL2 {
		var a0, a1, a2, a3 float32
		i := 0
		for ; i+3 < d; i += 4 {
			d0 := a[i] - b[i]
			d1 := a[i+1] - b[i+1]
			d2 := a[i+2] - b[i+2]
			d3 := a[i+3] - b[i+3]
			a0 += d0 * d0
			a1 += d1 * d1
			a2 += d2 * d2
			a3 += d3 * d3
		}
		acc := (a0 + a1) + (a2 + a3)
		for ; i < d; i++ {
			df := a[i] - b[i]
			acc += df * df
		}
		return acc
	}
	var a0, a1, a2, a3 float32
	i := 0
	for ; i+3 < d; i += 4 {
		a0 += a[i] * b[i]
		a1 += a[i+1] * b[i+1]
		a2 += a[i+2] * b[i+2]
		a3 += a[i+3] * b[i+3]
	}
	dot := (a0 + a1) + (a2 + a3)
	for ; i < d; i++ {
		dot += a[i] * b[i]
	}
	if metric == VectorMetricDot {
		return -dot
	}
	dist := 1.0 - dot
	if dist < 0 {
		return 0
	}
	return dist
}

func finalizeDistanceAndScore(travDist float32, metric string) (distance float64, score float64) {
	switch metric {
	case VectorMetricL2:
		sq := float64(travDist)
		if sq < 0 {
			sq = 0
		}
		dist := math.Sqrt(sq)
		return dist, 1.0 / (1.0 + dist)
	case VectorMetricDot:
		dot := -float64(travDist)
		return float64(travDist), dot
	default: // cosine
		dist := float64(travDist)
		if dist < 0 {
			dist = 0
		}
		return dist, 1.0 - dist
	}
}
