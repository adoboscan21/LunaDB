package store

import (
	"fmt"
	"log/slog"
	"math"
	"strings"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsontype"

	"lunadb/internal/globalconst"
)

// ValidateCollectionSchema validates the schema definition itself before storing it in _catalog.
func ValidateCollectionSchema(schema *CollectionSchema) error {
	if schema == nil {
		return nil
	}
	mode := strings.ToLower(strings.TrimSpace(schema.Mode))
	if mode == "" {
		schema.Mode = "strict"
	} else if mode != "strict" && mode != "warn" {
		return fmt.Errorf("invalid schema mode %q: must be 'strict' or 'warn'", schema.Mode)
	} else {
		schema.Mode = mode
	}

	validTypes := map[string]bool{
		"": true, "any": true, "string": true, "number": true, "int": true, "float": true,
		"bool": true, "datetime": true, "object": true, "array": true, "vector": true, "binary": true,
	}
	for prop, spec := range schema.Properties {
		if strings.TrimSpace(prop) == "" {
			return fmt.Errorf("schema property name cannot be empty")
		}
		t := strings.ToLower(strings.TrimSpace(spec.Type))
		if !validTypes[t] {
			return fmt.Errorf("unsupported schema type %q for property '%s'", spec.Type, prop)
		}
		if spec.Dimensions < 0 || spec.Dimensions > 4096 {
			return fmt.Errorf("invalid schema dimensions %d for property '%s': must be between 0 and 4096", spec.Dimensions, prop)
		}
		if spec.Dimensions > 0 && t != "" && t != "vector" && t != "array" {
			return fmt.Errorf("schema dimensions constraint is only valid on 'vector' or 'array' property '%s'", prop)
		}
		if spec.Min != nil && (math.IsNaN(*spec.Min) || math.IsInf(*spec.Min, 0)) {
			return fmt.Errorf("invalid schema min for property '%s': must be finite", prop)
		}
		if spec.Max != nil && (math.IsNaN(*spec.Max) || math.IsInf(*spec.Max, 0)) {
			return fmt.Errorf("invalid schema max for property '%s': must be finite", prop)
		}
		if spec.Min != nil && spec.Max != nil && *spec.Min > *spec.Max {
			return fmt.Errorf("invalid schema min/max for property '%s': min > max", prop)
		}
	}
	return nil
}

// ValidateDocumentSchema validates a raw BSON document against a collection's optional CollectionSchema.
// In "warn" mode, violations are logged and nil is returned. In "strict" mode, *SchemaViolationError is returned.
func ValidateDocumentSchema(colName string, rawBSON []byte, schema *CollectionSchema) error {
	if schema == nil {
		return nil
	}
	err := checkDocumentAgainstSchema(rawBSON, schema)
	if err == nil {
		return nil
	}
	if strings.EqualFold(schema.Mode, "warn") {
		slog.Warn("Document violated schema (warn mode)", "collection", colName, "violation", err.Error())
		return nil
	}
	return err
}

// ValidateNoDuplicateBSONKeysForSchema checks rawBSON for duplicate keys before bson.M unmarshaling
// could mask them, enforcing strict vs warn schema mode semantics.
func ValidateNoDuplicateBSONKeysForSchema(colName string, rawBSON []byte, schema *CollectionSchema) error {
	if schema == nil {
		return nil
	}
	err := checkNoDuplicateBSONKeys(bson.Raw(rawBSON), "")
	if err == nil {
		return nil
	}
	if strings.EqualFold(schema.Mode, "warn") {
		slog.Warn("Document contained duplicate BSON keys (warn mode)", "collection", colName, "violation", err.Error())
		return nil
	}
	return err
}

const maxBSONCheckDepth = 64

func checkNoDuplicateBSONKeys(raw bson.Raw, prefix string) error {
	return checkNoDuplicateBSONKeysDepth(raw, prefix, 0)
}

func checkNoDuplicateBSONKeysDepth(raw bson.Raw, prefix string, depth int) error {
	if depth > maxBSONCheckDepth {
		return &SchemaViolationError{
			Field:  prefix,
			Rule:   "bson_depth",
			Reason: fmt.Sprintf("BSON nesting depth exceeds limit of %d", maxBSONCheckDepth),
		}
	}
	elements, err := raw.Elements()
	if err != nil {
		return &SchemaViolationError{Field: prefix, Rule: "bson", Reason: "malformed BSON document"}
	}
	seen := make(map[string]struct{}, len(elements))
	for _, el := range elements {
		k := el.Key()
		fullKey := k
		if prefix != "" {
			fullKey = prefix + "." + k
		}
		if _, dup := seen[k]; dup {
			return &SchemaViolationError{
				Field:  fullKey,
				Rule:   "bson_duplicate_key",
				Reason: "duplicate BSON key is not allowed",
			}
		}
		seen[k] = struct{}{}
		v := el.Value()
		if err := checkBSONValueIntegrityDepth(v, fullKey, depth+1); err != nil {
			return err
		}
	}
	return nil
}

// ValidateNoDuplicateBSONKeys recursively verifies that rawBSON contains zero duplicate BSON keys
// (including inside arbitrarily nested arrays) and zero non-finite IEEE-754 floats (NaN / +-Inf).
func ValidateNoDuplicateBSONKeys(rawBSON []byte) error {
	return checkNoDuplicateBSONKeys(bson.Raw(rawBSON), "")
}

func checkBSONValueIntegrityDepth(v bson.RawValue, fullKey string, depth int) error {
	if depth > maxBSONCheckDepth {
		return &SchemaViolationError{
			Field:  fullKey,
			Rule:   "bson_depth",
			Reason: fmt.Sprintf("BSON nesting depth exceeds limit of %d", maxBSONCheckDepth),
		}
	}
	switch v.Type {
	case bsontype.Double:
		f := v.Double()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return &SchemaViolationError{
				Field:  fullKey,
				Rule:   "type",
				Reason: "non-finite float (NaN/Infinity) is not allowed",
			}
		}
	case bsontype.EmbeddedDocument:
		return checkNoDuplicateBSONKeysDepth(v.Document(), fullKey, depth)
	case bsontype.Array:
		arrVals, aErr := v.Array().Values()
		if aErr != nil {
			return &SchemaViolationError{
				Field:  fullKey,
				Rule:   "bson",
				Reason: "malformed BSON array",
			}
		}
		for idx, elem := range arrVals {
			elemPrefix := fmt.Sprintf("%s[%d]", fullKey, idx)
			if err := checkBSONValueIntegrityDepth(elem, elemPrefix, depth+1); err != nil {
				return err
			}
		}
	}
	return nil
}

func checkDocumentAgainstSchema(rawBSON []byte, schema *CollectionSchema) error {
	raw := bson.Raw(rawBSON)
	if err := checkNoDuplicateBSONKeys(raw, ""); err != nil {
		return err
	}
	elements, err := raw.Elements()
	if err != nil {
		return &SchemaViolationError{Field: "", Rule: "bson", Reason: "malformed BSON document"}
	}

	present := make(map[string]bson.RawValue, len(elements))
	for _, el := range elements {
		present[el.Key()] = el.Value()
	}

	// 1. Check required fields (supports dot-notation paths)
	for _, reqField := range schema.Required {
		rv, ok := lookupRawField(raw, present, reqField)
		if !ok || rv.Type == bsontype.Null || rv.Type == bsontype.Undefined {
			return &SchemaViolationError{
				Field:  reqField,
				Rule:   "required",
				Reason: "missing required non-null field",
			}
		}
	}

	// 2. Check additional_properties: false (always allow system fields _id, created_at, updated_at)
	if schema.AdditionalProperties != nil && !*schema.AdditionalProperties {
		for key := range present {
			if key == globalconst.ID || key == globalconst.CREATED_AT || key == globalconst.UPDATED_AT {
				continue
			}
			if _, defined := schema.Properties[key]; !defined {
				return &SchemaViolationError{
					Field:  key,
					Rule:   "additional_properties",
					Reason: "undeclared property not allowed by schema",
				}
			}
		}
	}

	// 3. Check each declared property constraint
	for prop, rule := range schema.Properties {
		rv, ok := lookupRawField(raw, present, prop)
		if !ok || rv.Type == bsontype.Null || rv.Type == bsontype.Undefined {
			continue // Missing/null allowed unless also in Required
		}

		expectedType := strings.ToLower(strings.TrimSpace(rule.Type))
		if expectedType != "" && expectedType != "any" {
			if !matchesStrictBSONType(rv.Type, expectedType) {
				return &SchemaViolationError{
					Field:  prop,
					Rule:   "type",
					Reason: fmt.Sprintf("expected type '%s', got BSON type '%s'", expectedType, rv.Type.String()),
				}
			}
			if (expectedType == "number" || expectedType == "float") && rv.Type == bsontype.Double {
				f := rv.Double()
				if math.IsNaN(f) || math.IsInf(f, 0) {
					return &SchemaViolationError{
						Field:  prop,
						Rule:   "type",
						Reason: "non-finite float (NaN/Infinity) is not allowed",
					}
				}
			}
			if expectedType == "vector" || (expectedType == "array" && rule.Dimensions > 0) {
				if err := checkVectorArrayAgainstSchema(prop, rv, expectedType == "vector", rule.Dimensions); err != nil {
					return err
				}
			}
		}

		if rule.Min != nil || rule.Max != nil {
			if rv.Type == bsontype.Double {
				f := rv.Double()
				if math.IsNaN(f) || math.IsInf(f, 0) {
					ruleName := "min"
					if rule.Min == nil {
						ruleName = "max"
					}
					return &SchemaViolationError{
						Field:  prop,
						Rule:   ruleName,
						Reason: "non-finite float (NaN/Infinity) fails numeric range constraint",
					}
				}
			}
			numVal, isNum := rawNumericValue(rv)
			if isNum {
				if rule.Min != nil && numVal < *rule.Min {
					return &SchemaViolationError{
						Field:  prop,
						Rule:   "min",
						Reason: fmt.Sprintf("value %v is less than minimum %v", numVal, *rule.Min),
					}
				}
				if rule.Max != nil && numVal > *rule.Max {
					return &SchemaViolationError{
						Field:  prop,
						Rule:   "max",
						Reason: fmt.Sprintf("value %v exceeds maximum %v", numVal, *rule.Max),
					}
				}
			} else if rv.Type == bsontype.String {
				sLen := float64(len([]rune(rv.StringValue())))
				if rule.Min != nil && sLen < *rule.Min {
					return &SchemaViolationError{
						Field:  prop,
						Rule:   "min",
						Reason: fmt.Sprintf("string length %v is less than minimum %v", sLen, *rule.Min),
					}
				}
				if rule.Max != nil && sLen > *rule.Max {
					return &SchemaViolationError{
						Field:  prop,
						Rule:   "max",
						Reason: fmt.Sprintf("string length %v exceeds maximum %v", sLen, *rule.Max),
					}
				}
			}
		}

		if len(rule.Enum) > 0 {
			if !matchesSchemaEnum(rv, rule.Enum) {
				return &SchemaViolationError{
					Field:  prop,
					Rule:   "enum",
					Reason: "value is not in allowed enum set",
				}
			}
		}
	}

	return nil
}

func lookupRawField(raw bson.Raw, topLevel map[string]bson.RawValue, path string) (bson.RawValue, bool) {
	if !strings.ContainsRune(path, '.') {
		rv, ok := topLevel[path]
		return rv, ok
	}
	rv, err := raw.LookupErr(strings.Split(path, ".")...)
	if err != nil {
		return bson.RawValue{}, false
	}
	return rv, true
}

func matchesStrictBSONType(t bsontype.Type, expected string) bool {
	switch expected {
	case "string":
		return t == bsontype.String
	case "number":
		return t == bsontype.Int32 || t == bsontype.Int64 || t == bsontype.Double
	case "int":
		return t == bsontype.Int32 || t == bsontype.Int64
	case "float":
		return t == bsontype.Double
	case "bool":
		return t == bsontype.Boolean
	case "datetime":
		return t == bsontype.DateTime
	case "object":
		return t == bsontype.EmbeddedDocument
	case "array", "vector":
		return t == bsontype.Array
	case "binary":
		return t == bsontype.Binary
	default:
		return true
	}
}

func checkVectorArrayAgainstSchema(prop string, rv bson.RawValue, requireFiniteNumbers bool, dims int) error {
	if rv.Type != bsontype.Array {
		return &SchemaViolationError{
			Field:  prop,
			Rule:   "type",
			Reason: fmt.Sprintf("expected BSON array, got '%s'", rv.Type.String()),
		}
	}
	vals, err := rv.Array().Values()
	if err != nil {
		return &SchemaViolationError{
			Field:  prop,
			Rule:   "bson",
			Reason: "malformed BSON array",
		}
	}
	if dims > 0 && len(vals) != dims {
		return &SchemaViolationError{
			Field:  prop,
			Rule:   "dimensions",
			Reason: fmt.Sprintf("vector length %d does not match required dimensions %d", len(vals), dims),
		}
	}
	if requireFiniteNumbers {
		for idx, el := range vals {
			switch el.Type {
			case bsontype.Double:
				f := el.Double()
				if math.IsNaN(f) || math.IsInf(f, 0) {
					return &SchemaViolationError{
						Field:  prop,
						Rule:   "type",
						Reason: fmt.Sprintf("vector element [%d] is non-finite (NaN/Infinity)", idx),
					}
				}
			case bsontype.Int32, bsontype.Int64:
			default:
				return &SchemaViolationError{
					Field:  prop,
					Rule:   "type",
					Reason: fmt.Sprintf("vector element [%d] must be numeric, got '%s'", idx, el.Type.String()),
				}
			}
		}
	}
	return nil
}

func rawNumericValue(rv bson.RawValue) (float64, bool) {
	switch rv.Type {
	case bsontype.Int32:
		return float64(rv.Int32()), true
	case bsontype.Int64:
		return float64(rv.Int64()), true
	case bsontype.Double:
		f := rv.Double()
		if math.IsNaN(f) {
			return 0, false
		}
		return f, true
	default:
		return 0, false
	}
}

func matchesSchemaEnum(rv bson.RawValue, allowed []any) bool {
	var val any
	switch rv.Type {
	case bsontype.String:
		val = rv.StringValue()
	case bsontype.Int32:
		val = int64(rv.Int32())
	case bsontype.Int64:
		val = rv.Int64()
	case bsontype.Double:
		val = rv.Double()
	case bsontype.Boolean:
		val = rv.Boolean()
	default:
		return false
	}
	for _, candidate := range allowed {
		switch c := candidate.(type) {
		case string:
			if s, ok := val.(string); ok && s == c {
				return true
			}
		case bool:
			if b, ok := val.(bool); ok && b == c {
				return true
			}
		case int:
			if equalNum(val, float64(c), int64(c), true) {
				return true
			}
		case int32:
			if equalNum(val, float64(c), int64(c), true) {
				return true
			}
		case int64:
			if equalNum(val, float64(c), c, true) {
				return true
			}
		case float64:
			if equalNum(val, c, 0, false) {
				return true
			}
		}
	}
	return false
}

func equalNum(val any, fCand float64, iCand int64, candIsInt bool) bool {
	switch v := val.(type) {
	case int64:
		if candIsInt {
			return v == iCand
		}
		return float64(v) == fCand
	case float64:
		if candIsInt {
			return v == float64(iCand)
		}
		return v == fCand
	default:
		return false
	}
}
