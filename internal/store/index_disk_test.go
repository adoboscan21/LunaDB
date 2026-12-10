package store

import (
	"bytes"
	"math"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
)

func TestBinaryIndexOrderingNegativeZeroNaNAndLargeInt64(t *testing.T) {
	// 1. -0.0 y +0.0 deben producir exactamente el mismo prefijo binario (P1-02).
	negZero := math.Copysign(0.0, -1.0)
	posZero := 0.0
	pNegZero := encodeIndexPrefix(negZero)
	pPosZero := encodeIndexPrefix(posZero)
	if !bytes.Equal(pNegZero, pPosZero) {
		t.Fatalf("expected -0.0 and +0.0 to encode identically: %x vs %x", pNegZero, pPosZero)
	}

	// 2. int32(5), int64(5) y float64(5.0) deben producir exactamente el mismo prefijo binario.
	pI32 := encodeIndexPrefix(int32(5))
	pI64 := encodeIndexPrefix(int64(5))
	pF64 := encodeIndexPrefix(float64(5.0))
	if !bytes.Equal(pI32, pI64) || !bytes.Equal(pI64, pF64) {
		t.Fatalf("expected int32(5), int64(5), float64(5.0) to encode identically")
	}

	// 3. Enteros > 2^53 deben mantener orden estricto y decodificarse sin pérdida de precisión.
	bigBase := int64(1) << 53 // 9007199254740992
	bigPlus1 := bigBase + 1   // 9007199254740993
	bigPlus2 := bigBase + 2   // 9007199254740994

	orderedValues := []any{
		IndexNull(),
		math.NaN(),
		math.Inf(-1),
		int64(math.MinInt64),
		int64(math.MinInt64 + 1),
		-bigPlus2,
		-bigPlus1,
		-bigBase,
		float64(-100.5),
		int64(-1),
		posZero,
		float64(0.5),
		int64(5),
		float64(5.25),
		bigBase,
		bigPlus1,
		bigPlus2,
		int64(math.MaxInt64 - 1),
		int64(math.MaxInt64),
		math.Inf(1),
		"",
		"00123",
		"10",
		"Nan",
		"a\x00b",
		"a\x01b",
		false,
		true,
		time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2026, 12, 9, 12, 30, 0, 0, time.UTC),
	}

	prev := encodeIndexPrefix(orderedValues[0])
	if prev == nil {
		t.Fatalf("failed to encode element 0")
	}
	for i := 1; i < len(orderedValues); i++ {
		curr := encodeIndexPrefix(orderedValues[i])
		if curr == nil {
			t.Fatalf("failed to encode element %d (%v)", i, orderedValues[i])
		}
		if bytes.Compare(prev, curr) >= 0 {
			t.Fatalf("binary ordering violated between #%d (%v -> %x) and #%d (%v -> %x)",
				i-1, orderedValues[i-1], prev, i, orderedValues[i], curr)
		}
		prev = curr
	}

	// Verificar round-trip exacto de bigPlus1 y math.MaxInt64.
	decBig, ok := decodeIndexValue(encodeIndexPrefix(bigPlus1))
	if !ok || decBig != bigPlus1 {
		t.Fatalf("expected exact int64 %d on decode, got %v (%T)", bigPlus1, decBig, decBig)
	}
	decMax, ok := decodeIndexValue(encodeIndexPrefix(int64(math.MaxInt64)))
	if !ok || decMax != int64(math.MaxInt64) {
		t.Fatalf("expected exact MaxInt64 %d on decode, got %v (%T)", int64(math.MaxInt64), decMax, decMax)
	}
}

func TestNullBytesInDocIDsBoolDateTimeAndStrictMixedTypeRanges(t *testing.T) {
	_, cm := initTestEngine(t, 4)
	col := cm.GetCollection("mixed_idx")
	for _, f := range []string{"val", "active", "created"} {
		if err := col.CreateIndex(f); err != nil {
			t.Fatalf("CreateIndex(%s) failed: %v", f, err)
		}
	}

	t1 := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	idWithNull := "doc\x00with\x00nulls"

	_ = col.Insert("d-num-10", mustBSON(t, bson.M{"_id": "d-num-10", "val": 10, "active": true, "created": t1}))
	_ = col.Insert("d-num-50", mustBSON(t, bson.M{"_id": "d-num-50", "val": 50, "active": false, "created": t2}))
	_ = col.Insert("d-str-0010", mustBSON(t, bson.M{"_id": "d-str-0010", "val": "0010", "active": true, "created": t2}))
	_ = col.Insert("d-str-nan", mustBSON(t, bson.M{"_id": "d-str-nan", "val": "Nan", "active": false, "created": t1}))
	_ = col.Insert(idWithNull, mustBSON(t, bson.M{"_id": idWithNull, "val": "a\x00z", "active": true, "created": t2}))

	// 1. "0010" NO debe colisionar con el número 10 (cero coerción de string a float, P1-02).
	num10Keys, used := col.Lookup("val", 10)
	if !used || len(num10Keys) != 1 || num10Keys[0] != "d-num-10" {
		t.Fatalf("expected only d-num-10 for numeric 10, got %v", num10Keys)
	}
	str0010Keys, used := col.Lookup("val", "0010")
	if !used || len(str0010Keys) != 1 || str0010Keys[0] != "d-str-0010" {
		t.Fatalf("expected only d-str-0010 for string '0010', got %v", str0010Keys)
	}

	// 2. LookupRange numérico (val >= 10) NO debe fugarse hacia strings ("0010", "Nan", "a\x00z") (P1-01).
	numRange, used := col.LookupRange("val", 10, nil, true, false)
	if !used || len(numRange) != 2 {
		t.Fatalf("expected exactly 2 numeric docs for val >= 10, got %v", numRange)
	}

	// 3. LookupRange de string (val <= "z") NO debe fugarse hacia números ni devolver DocID truncado por \x00 (P1-01).
	strRange, used := col.LookupRange("val", nil, "z", false, true)
	if !used || len(strRange) != 3 {
		t.Fatalf("expected exactly 3 string docs for val <= 'z', got %v", strRange)
	}
	foundNullDocID := false
	for _, k := range strRange {
		if k == idWithNull {
			foundNullDocID = true
		}
	}
	if !foundNullDocID {
		t.Fatalf("expected docID with embedded null bytes %q to survive LookupRange intact, got %v", idWithNull, strRange)
	}

	// 4. Índices sobre bool y DateTime deben funcionar en Lookup y LookupRange (P0-15).
	trueKeys, used := col.Lookup("active", true)
	if !used || len(trueKeys) != 3 {
		t.Fatalf("expected 3 active=true docs via bool index, got used=%v keys=%v", used, trueKeys)
	}
	dateKeys, used := col.LookupRange("created", t2, nil, true, false)
	if !used || len(dateKeys) != 3 {
		t.Fatalf("expected 3 docs with created >= t2 via DateTime index, got used=%v keys=%v", used, dateKeys)
	}
}
