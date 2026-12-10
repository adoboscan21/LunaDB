package store

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsontype"

	"lunadb/internal/globalconst"
)

// indexNullValue representa explícitamente en los índices secundarios un campo ausente o con valor BSON Null,
// permitiendo que ORDER BY y GROUP BY sobre índices sean 100% consistentes con escaneos completos.
type indexNullType struct{}

var indexNullValue = indexNullType{}

// FormatIndexBucketName genera un nombre de bucket de índice biyectivo y libre de colisiones
// incluso cuando el nombre de la colección o del campo contienen guiones bajos '_'.
// Formato: _idx_<len(col)>:<col>_<field>
func FormatIndexBucketName(collectionName, fieldName string) string {
	return fmt.Sprintf("_idx_%d:%s_%s", len(collectionName), collectionName, fieldName)
}

// FormatCIIndexBucketName genera el nombre del bucket auxiliar case-folded (normalizado para LIKE 'prefijo%')
// correspondiente a un índice secundario.
// Formato: _idx_ci_<len(col)>:<col>_<field>
func FormatCIIndexBucketName(collectionName, fieldName string) string {
	return fmt.Sprintf("_idx_ci_%d:%s_%s", len(collectionName), collectionName, fieldName)
}

// ParseIndexBucketName extrae (collectionName, fieldName, true) si el bucket sigue el formato canónico.
func ParseIndexBucketName(bucketName string) (string, string, bool) {
	if !strings.HasPrefix(bucketName, "_idx_") {
		return "", "", false
	}
	return parseScopedIndexSuffix(bucketName[len("_idx_"):])
}

// ParseCIIndexBucketName extrae (collectionName, fieldName, true) si el bucket sigue el formato canónico
// de índice auxiliar case-insensitive (_idx_ci_<len(col)>:<col>_<field>).
func ParseCIIndexBucketName(bucketName string) (string, string, bool) {
	if !strings.HasPrefix(bucketName, "_idx_ci_") {
		return "", "", false
	}
	return parseScopedIndexSuffix(bucketName[len("_idx_ci_"):])
}

// CIIndexBucketFromCanonical deriva el nombre del bucket auxiliar case-insensitive a partir de un bucket canónico.
func CIIndexBucketFromCanonical(canonicalBucket string) (string, bool) {
	if _, _, ok := ParseIndexBucketName(canonicalBucket); !ok {
		return "", false
	}
	return "_idx_ci_" + canonicalBucket[len("_idx_"):], true
}

func parseScopedIndexSuffix(rest string) (string, string, bool) {
	colonIdx := strings.IndexByte(rest, ':')
	if colonIdx <= 0 {
		return "", "", false
	}
	colLen, err := strconv.Atoi(rest[:colonIdx])
	if err != nil || colLen <= 0 {
		return "", "", false
	}
	afterColon := rest[colonIdx+1:]
	if len(afterColon) < colLen+2 || afterColon[colLen] != '_' {
		return "", "", false
	}
	colName := afterColon[:colLen]
	fieldName := afterColon[colLen+1:]
	return colName, fieldName, true
}

func extractIndexedValues(rawDoc []byte, indexedFields []string) map[string]any {
	return extractIndexedValuesWithID("", rawDoc, indexedFields)
}

// extractIndexedValuesWithID extrae los valores tipados estrictos por categoría BSON para todos los campos indexados.
// CERO coerción de string, bool o DateTime a número. Campos ausentes o Null se marcan con indexNullValue.
func extractIndexedValuesWithID(docID string, rawDoc []byte, indexedFields []string) map[string]any {
	if len(indexedFields) == 0 {
		return nil
	}
	result := make(map[string]any, len(indexedFields))
	var raw bson.Raw
	if len(rawDoc) > 0 {
		raw = bson.Raw(rawDoc)
	}
	for _, field := range indexedFields {
		if len(raw) > 0 {
			var val bson.RawValue
			var err error
			if strings.IndexByte(field, '.') < 0 {
				val, err = raw.LookupErr(field)
			} else {
				val, err = raw.LookupErr(strings.Split(field, ".")...)
			}
			if err == nil && val.Type != bsontype.Null && val.Type != bsontype.Undefined {
				switch val.Type {
				case bsontype.Double:
					result[field] = val.Double()
					continue
				case bsontype.String:
					result[field] = val.StringValue()
					continue
				case bsontype.Int32:
					result[field] = int64(val.Int32())
					continue
				case bsontype.Int64:
					result[field] = val.Int64()
					continue
				case bsontype.Boolean:
					result[field] = val.Boolean()
					continue
				case bsontype.DateTime:
					result[field] = val.Time().UTC()
					continue
				default:
					// Arrays/Subdocumentos u otros tipos BSON no escalares no se indexan como primitivos.
					continue
				}
			}
		}
		if field == globalconst.ID && docID != "" {
			result[field] = docID
		} else {
			result[field] = indexNullValue
		}
	}
	return result
}

// IndexManager mantiene en RAM el mapeo exacto campo -> nombre físico de bucket de índice.
type IndexManager struct {
	mu      sync.RWMutex
	indexes map[string]string // field -> physical bucket name
}

func NewIndexManager() *IndexManager {
	return &IndexManager{
		indexes: make(map[string]string),
	}
}

func (im *IndexManager) SetIndex(field, bucketName string) {
	im.mu.Lock()
	defer im.mu.Unlock()
	im.indexes[field] = bucketName
}

func (im *IndexManager) DeleteIndex(field string) (string, bool) {
	im.mu.Lock()
	defer im.mu.Unlock()
	bucket, ok := im.indexes[field]
	if ok {
		delete(im.indexes, field)
	}
	return bucket, ok
}

func (im *IndexManager) GetBucketName(field string) (string, bool) {
	im.mu.RLock()
	defer im.mu.RUnlock()
	b, ok := im.indexes[field]
	return b, ok
}

func (im *IndexManager) Snapshot() map[string]string {
	im.mu.RLock()
	defer im.mu.RUnlock()
	snap := make(map[string]string, len(im.indexes))
	for k, v := range im.indexes {
		snap[k] = v
	}
	return snap
}

func (im *IndexManager) ListIndexes() []string {
	im.mu.RLock()
	defer im.mu.RUnlock()
	indexedFields := make([]string, 0, len(im.indexes))
	for field := range im.indexes {
		indexedFields = append(indexedFields, field)
	}
	sort.Strings(indexedFields)
	return indexedFields
}

func (im *IndexManager) HasIndex(field string) bool {
	im.mu.RLock()
	defer im.mu.RUnlock()
	_, exists := im.indexes[field]
	return exists
}
