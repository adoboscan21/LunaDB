package store

import (
	"bytes"
	"encoding/binary"
	"math"
	"strings"
	"time"
	"unicode"

	"go.mongodb.org/mongo-driver/bson/primitive"
)

// Tags de categoría BSON estricta en orden canónico ascendente:
// Null (0) < Number (1) < String (2) < Bool (3) < DateTime (4)
const (
	idxTypeNull     byte = 0 // [0x00][0x00] (2 bytes)
	idxTypeNumber   byte = 1 // [0x01][8-byte float64][8-byte exact delta][0x00] (18 bytes)
	idxTypeString   byte = 2 // [0x02][escaped UTF-8][0x00] (variable)
	idxTypeBool     byte = 3 // [0x03][0x00|0x01][0x00] (3 bytes)
	idxTypeDateTime byte = 4 // [0x04][8-byte int64 UnixMilli biased][0x00] (10 bytes)

	signBitMask uint64 = 0x8000000000000000
	allBitsMask uint64 = 0xFFFFFFFFFFFFFFFF
	twoPow63F64        = 9223372036854775808.0 // +2^63 exacto en IEEE-754 float64
)

// escapeString reemplaza 0x00 por 0x01 0x01, y 0x01 por 0x01 0x02.
// Garantiza que 0x00 NUNCA aparezca en el cuerpo del string y preserva el orden lexicográfico exacto.
func escapeString(b []byte) []byte {
	res := make([]byte, 0, len(b))
	for _, ch := range b {
		switch ch {
		case 0x00:
			res = append(res, 0x01, 0x01)
		case 0x01:
			res = append(res, 0x01, 0x02)
		default:
			res = append(res, ch)
		}
	}
	return res
}

// unescapeString revierte el proceso de escape sin descartar el siguiente byte ante secuencias corruptas.
func unescapeString(b []byte) []byte {
	res := make([]byte, 0, len(b))
	for i := 0; i < len(b); i++ {
		if b[i] == 0x01 && i+1 < len(b) {
			switch b[i+1] {
			case 0x01:
				res = append(res, 0x00)
				i++
			case 0x02:
				res = append(res, 0x01)
				i++
			default:
				// Fallback seguro: no incrementar i para no consumir ni perder b[i+1].
				res = append(res, b[i])
			}
		} else {
			res = append(res, b[i])
		}
	}
	return res
}

// encodeOrderPreservingFloat64 codifica un float64 en uint64 big-endian monotónico:
// NaN (0x0000000000000000) < -Inf < negativos < (-0.0 == +0.0 == 0x8000000000000000) < positivos < +Inf.
func encodeOrderPreservingFloat64(f float64) uint64 {
	if math.IsNaN(f) {
		return 0
	}
	if f == 0 {
		f = 0 // Normaliza -0.0 a +0.0
	}
	bits := math.Float64bits(f)
	if math.Signbit(f) {
		return ^bits
	}
	return bits ^ signBitMask
}

func decodeOrderPreservingFloat64(encoded uint64) float64 {
	if encoded == 0 {
		return math.NaN()
	}
	var bits uint64
	if (encoded & signBitMask) != 0 {
		bits = encoded ^ signBitMask
	} else {
		bits = ^encoded
	}
	return math.Float64frombits(bits)
}

func encodeSignedInt64(v int64) uint64 {
	return uint64(v) ^ signBitMask
}

func decodeSignedInt64(encoded uint64) int64 {
	return int64(encoded ^ signBitMask)
}

// encodeNumberComponents produce la tupla ordenable (floatBits, deltaBits):
//   - int32(5), int64(5) y float64(5.0) generan exactamente los mismos bytes (delta=0).
//   - int64 fuera de [-2^53, 2^53] conserva su precisión exacta mediante el residuo delta = i - approxInt.
func encodeNumberComponents(value any) (uint64, uint64, bool) {
	switch v := value.(type) {
	case int:
		return encodeInt64Components(int64(v))
	case int8:
		return encodeInt64Components(int64(v))
	case int16:
		return encodeInt64Components(int64(v))
	case int32:
		return encodeInt64Components(int64(v))
	case int64:
		return encodeInt64Components(v)
	case uint:
		if uint64(v) <= math.MaxInt64 {
			return encodeInt64Components(int64(v))
		}
		return encodeOrderPreservingFloat64(float64(v)), encodeSignedInt64(0), true
	case uint8:
		return encodeInt64Components(int64(v))
	case uint16:
		return encodeInt64Components(int64(v))
	case uint32:
		return encodeInt64Components(int64(v))
	case uint64:
		if v <= math.MaxInt64 {
			return encodeInt64Components(int64(v))
		}
		return encodeOrderPreservingFloat64(float64(v)), encodeSignedInt64(0), true
	case float32:
		return encodeOrderPreservingFloat64(float64(v)), encodeSignedInt64(0), true
	case float64:
		return encodeOrderPreservingFloat64(v), encodeSignedInt64(0), true
	default:
		// CERO coerción de string, bool o DateTime a número.
		return 0, 0, false
	}
}

func encodeInt64Components(i int64) (uint64, uint64, bool) {
	f := float64(i)
	var delta int64
	if f >= twoPow63F64 {
		// i cercano a math.MaxInt64 redondeó hacia arriba a +2^63: delta negativo exacto respecto a 2^63.
		// i - 2^63 = (i - MaxInt64) - 1, sin overflow.
		delta = (i - math.MaxInt64) - 1
	} else {
		approx := int64(f)
		delta = i - approx
	}
	return encodeOrderPreservingFloat64(f), encodeSignedInt64(delta), true
}

// IndexNull devuelve el marcador tipado para consultar entradas Null/ausentes en un índice secundario.
func IndexNull() any {
	return indexNullValue
}

// CanonicalCaseFold normaliza un string a su representante canónico bajo equivalencia
// unicode.SimpleFold (100% consistente con Go regexp (?i)), con camino rápido sin decodificación UTF-8 para ASCII.
func CanonicalCaseFold(s string) string {
	asciiOnly := true
	needsFold := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 0x80 {
			asciiOnly = false
			break
		}
		if c >= 'A' && c <= 'Z' {
			needsFold = true
		}
	}
	if asciiOnly {
		if !needsFold {
			return s
		}
		buf := make([]byte, len(s))
		for i := 0; i < len(s); i++ {
			c := s[i]
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			buf[i] = c
		}
		return string(buf)
	}

	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		b.WriteRune(canonicalFoldRune(r))
	}
	return b.String()
}

// canonicalFoldRune devuelve un representante determinista único para toda la órbita unicode.SimpleFold de r.
// Para letras ASCII ('A'..'Z', 'a'..'z', 'ſ', 'K') selecciona el carácter ASCII minúsculo ('a'..'z');
// para otras órbitas selecciona el rune mínimo de la órbita (invariante bajo permutación de entrada).
func canonicalFoldRune(r rune) rune {
	if r < 0x80 {
		if r >= 'A' && r <= 'Z' {
			return r + ('a' - 'A')
		}
		return r
	}
	best := r
	var asciiLower rune
	for f := unicode.SimpleFold(r); f != r && f != 0; f = unicode.SimpleFold(f) {
		if f >= 'a' && f <= 'z' {
			asciiLower = f
		}
		if f < best {
			best = f
		}
	}
	if asciiLower != 0 {
		return asciiLower
	}
	return best
}

// encodeStringPrefixRaw codifica un prefijo de string SIN terminador 0x00,
// de modo que bytes.HasPrefix(indexKey, prefix) coincida exactamente con todos los strings
// que comienzan por s (independientemente de su longitud o de si contienen bytes nulos).
func encodeStringPrefixRaw(s string) []byte {
	escaped := escapeString([]byte(s))
	res := make([]byte, 1+len(escaped))
	res[0] = idxTypeString
	copy(res[1:], escaped)
	return res
}

// encodeCIIndexKey codifica la clave del índice auxiliar case-folded únicamente para valores string.
// Valores no-string (números, booleanos, fechas, null) retornan (nil, false) sin ocupar espacio ni I/O.
func encodeCIIndexKey(val any, docID string) ([]byte, bool) {
	strVal, ok := val.(string)
	if !ok {
		return nil, false
	}
	return encodeIndexKey(CanonicalCaseFold(strVal), docID), true
}

// afterIndexPrefix devuelve el menor slice de bytes estrictamente mayor que cualquier clave
// [prefix][docID] para el prefijo exacto dado (que siempre termina en 0x00), permitiendo Seek O(log N)
// sobre límites exclusivos (>) y búsqueda descendente (<=).
func afterIndexPrefix(prefix []byte) []byte {
	if len(prefix) == 0 {
		return nil
	}
	out := make([]byte, len(prefix))
	copy(out, prefix)
	out[len(out)-1] = 0x01
	return out
}

// encodeIndexPrefix genera el prefijo binario tipado y ordenable para un valor escalar BSON.
func encodeIndexPrefix(value any) []byte {
	if _, isNull := value.(indexNullType); isNull {
		return []byte{idxTypeNull, 0x00}
	}

	if fBits, dBits, isNum := encodeNumberComponents(value); isNum {
		valBytes := make([]byte, 18)
		valBytes[0] = idxTypeNumber
		binary.BigEndian.PutUint64(valBytes[1:9], fBits)
		binary.BigEndian.PutUint64(valBytes[9:17], dBits)
		valBytes[17] = 0x00
		return valBytes
	}

	switch v := value.(type) {
	case string:
		escaped := escapeString([]byte(v))
		valBytes := make([]byte, 0, 1+len(escaped)+1)
		valBytes = append(valBytes, idxTypeString)
		valBytes = append(valBytes, escaped...)
		return append(valBytes, 0x00)

	case bool:
		bByte := byte(0x00)
		if v {
			bByte = 0x01
		}
		return []byte{idxTypeBool, bByte, 0x00}

	case time.Time:
		valBytes := make([]byte, 10)
		valBytes[0] = idxTypeDateTime
		binary.BigEndian.PutUint64(valBytes[1:9], encodeSignedInt64(v.UTC().UnixMilli()))
		valBytes[9] = 0x00
		return valBytes

	case primitive.DateTime:
		valBytes := make([]byte, 10)
		valBytes[0] = idxTypeDateTime
		binary.BigEndian.PutUint64(valBytes[1:9], encodeSignedInt64(v.Time().UTC().UnixMilli()))
		valBytes[9] = 0x00
		return valBytes
	}

	return nil
}

// decodeIndexValue extrae el valor original tipado desde el prefijo binario del índice.
func decodeIndexValue(raw []byte) (any, bool) {
	if len(raw) < 2 {
		return nil, false
	}

	switch raw[0] {
	case idxTypeNull:
		return nil, true

	case idxTypeNumber:
		if len(raw) >= 17 {
			fVal := decodeOrderPreservingFloat64(binary.BigEndian.Uint64(raw[1:9]))
			delta := decodeSignedInt64(binary.BigEndian.Uint64(raw[9:17]))
			if delta != 0 && !math.IsNaN(fVal) && !math.IsInf(fVal, 0) {
				if fVal >= twoPow63F64 {
					return (int64(math.MaxInt64) + delta) + 1, true
				}
				return int64(fVal) + delta, true
			}
			return fVal, true
		}
		return nil, false

	case idxTypeString:
		data := raw[1:]
		if len(data) > 0 && data[len(data)-1] == 0x00 {
			data = data[:len(data)-1]
		}
		return string(unescapeString(data)), true

	case idxTypeBool:
		if len(raw) >= 3 {
			return raw[1] != 0x00, true
		}
		return nil, false

	case idxTypeDateTime:
		if len(raw) >= 9 {
			ms := decodeSignedInt64(binary.BigEndian.Uint64(raw[1:9]))
			return time.UnixMilli(ms).UTC(), true
		}
		return nil, false
	}

	return nil, false
}

// extractValueFromIndexKey separa el prefijo del valor codificado (incluyendo su terminador 0x00) del DocID.
func extractValueFromIndexKey(indexKey []byte) []byte {
	if len(indexKey) == 0 {
		return indexKey
	}

	switch indexKey[0] {
	case idxTypeNull:
		if len(indexKey) >= 2 {
			return indexKey[:2]
		}
	case idxTypeNumber:
		if len(indexKey) >= 18 {
			return indexKey[:18]
		}
	case idxTypeString:
		idx := bytes.IndexByte(indexKey[1:], 0x00)
		if idx != -1 {
			return indexKey[:1+idx+1]
		}
	case idxTypeBool:
		if len(indexKey) >= 3 {
			return indexKey[:3]
		}
	case idxTypeDateTime:
		if len(indexKey) >= 10 {
			return indexKey[:10]
		}
	}

	return indexKey
}

// encodeIndexKey genera la llave final para bbolt: [PrefijoTipadoTerminadoEn0x00][DocIDCrudo].
func encodeIndexKey(value any, docID string) []byte {
	prefix := encodeIndexPrefix(value)
	if prefix == nil {
		return nil
	}
	return append(prefix, []byte(docID)...)
}

// decodeDocID extrae el DocID exacto (incluso si el DocID contiene bytes nulos 0x00).
func decodeDocID(indexKey []byte) string {
	if len(indexKey) == 0 {
		return ""
	}

	switch indexKey[0] {
	case idxTypeNull:
		if len(indexKey) > 2 {
			return string(indexKey[2:])
		}
	case idxTypeNumber:
		if len(indexKey) > 18 {
			return string(indexKey[18:])
		}
	case idxTypeString:
		idx := bytes.IndexByte(indexKey[1:], 0x00)
		if idx != -1 && 1+idx+1 < len(indexKey) {
			return string(indexKey[1+idx+1:])
		}
	case idxTypeBool:
		if len(indexKey) > 3 {
			return string(indexKey[3:])
		}
	case idxTypeDateTime:
		if len(indexKey) > 10 {
			return string(indexKey[10:])
		}
	}

	return ""
}
