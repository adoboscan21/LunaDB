package storage

import (
	"bytes"
	"math"
	"math/rand/v2"
	"sort"
	"testing"
	"time"
)

func TestScalarEncodingOrderingAscAndDesc(t *testing.T) {
	// Strict canonical ascending order across all 5 BSON categories + extreme int64 > 2^53 + embedded nulls.
	orderedAsc := []any{
		IndexNull(),
		math.NaN(),
		math.Inf(-1),
		int64(math.MinInt64),
		int64(-9007199254740995),
		int64(-9007199254740993),
		int64(-9007199254740992),
		float64(-1.5),
		int64(-1),
		float64(-0.0),
		int64(0),
		float64(0.0),
		int64(1),
		float64(1.5),
		int64(9007199254740992),
		int64(9007199254740993),
		int64(9007199254740994),
		int64(math.MaxInt64 - 1),
		int64(math.MaxInt64),
		math.Inf(1),
		"",
		"\x00",
		"\x00\x00",
		"\x00\x01",
		"\x01",
		"a",
		"a\x00",
		"a\x00b",
		"a\x01",
		"ab",
		"abc",
		"b",
		"ñ",
		"🚀",
		false,
		true,
		time.Date(1969, 12, 31, 23, 59, 59, 0, time.UTC),
		time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2026, 12, 10, 15, 0, 0, 0, time.UTC),
	}

	// Verify ASC strict ordering (with -0.0 == 0 == +0.0) and DESC exact reversal.
	ascEnc := make([][]byte, len(orderedAsc))
	descEnc := make([][]byte, len(orderedAsc))
	for i, v := range orderedAsc {
		ascEnc[i] = EncodeScalar(v, false)
		descEnc[i] = EncodeScalar(v, true)
		if len(ascEnc[i]) == 0 || len(descEnc[i]) == 0 {
			t.Fatalf("failed to encode value %#v", v)
		}
		// Verify round-trip DecodeScalar for both ASC and DESC
		if n, ok := ScalarEncodedLen(ascEnc[i]); !ok || n != len(ascEnc[i]) {
			t.Fatalf("ASC ScalarEncodedLen mismatch for %#v: got (%d, %v), want %d", v, n, ok, len(ascEnc[i]))
		}
		if n, ok := ScalarEncodedLen(descEnc[i]); !ok || n != len(descEnc[i]) {
			t.Fatalf("DESC ScalarEncodedLen mismatch for %#v: got (%d, %v), want %d", v, n, ok, len(descEnc[i]))
		}
		if _, consumed, ok := DecodeScalar(ascEnc[i]); !ok || consumed != len(ascEnc[i]) {
			t.Fatalf("ASC DecodeScalar failed for %#v", v)
		}
		if _, consumed, ok := DecodeScalar(descEnc[i]); !ok || consumed != len(descEnc[i]) {
			t.Fatalf("DESC DecodeScalar failed for %#v", v)
		}
	}

	// Check -0.0 == int64(0) == +0.0 exact byte equality
	if !bytes.Equal(ascEnc[9], ascEnc[10]) || !bytes.Equal(ascEnc[10], ascEnc[11]) {
		t.Fatalf("expected -0.0 == 0 == +0.0 in ASC encoding")
	}
	if !bytes.Equal(descEnc[9], descEnc[10]) || !bytes.Equal(descEnc[10], descEnc[11]) {
		t.Fatalf("expected -0.0 == 0 == +0.0 in DESC encoding")
	}

	for i := 0; i < len(orderedAsc)-1; i++ {
		if i == 9 || i == 10 {
			continue // -0.0 == 0 == +0.0
		}
		if bytes.Compare(ascEnc[i], ascEnc[i+1]) >= 0 {
			t.Fatalf("ASC order broken between [%d]=%#v (%x) and [%d]=%#v (%x)", i, orderedAsc[i], ascEnc[i], i+1, orderedAsc[i+1], ascEnc[i+1])
		}
		if bytes.Compare(descEnc[i], descEnc[i+1]) <= 0 {
			t.Fatalf("DESC order broken between [%d]=%#v (%x) and [%d]=%#v (%x)", i, orderedAsc[i], descEnc[i], i+1, orderedAsc[i+1], descEnc[i+1])
		}
	}

	// Verify PrefixUpperBound strictly separates every value from its successor in both ASC and DESC.
	for i := 0; i < len(orderedAsc)-1; i++ {
		if i == 9 || i == 10 {
			continue
		}
		hdr := EncodeIndexPrefixHeader(NSIndex, 1, 1)
		kAsc := append(append([]byte(nil), hdr...), ascEnc[i]...)
		kAscWithTail := append(append([]byte(nil), kAsc...), []byte("doc_zzzz\xff")...)
		kAscNext := append(append([]byte(nil), hdr...), ascEnc[i+1]...)
		upAsc := PrefixUpperBound(kAsc)
		if bytes.Compare(kAscWithTail, upAsc) >= 0 || bytes.Compare(upAsc, kAscNext) > 0 {
			t.Fatalf("ASC PrefixUpperBound failed at %d (%#v): tail=%x upper=%x next=%x", i, orderedAsc[i], kAscWithTail, upAsc, kAscNext)
		}

		// In DESC, orderedAsc[i+1] sorts BEFORE orderedAsc[i].
		kDescLow := append(append([]byte(nil), hdr...), descEnc[i+1]...)
		kDescLowTail := append(append([]byte(nil), kDescLow...), []byte("doc_zzzz\xff")...)
		kDescHigh := append(append([]byte(nil), hdr...), descEnc[i]...)
		upDesc := PrefixUpperBound(kDescLow)
		if bytes.Compare(kDescLowTail, upDesc) >= 0 || bytes.Compare(upDesc, kDescHigh) > 0 {
			t.Fatalf("DESC PrefixUpperBound failed at %d (%#v -> %#v): tail=%x upper=%x next=%x", i, orderedAsc[i+1], orderedAsc[i], kDescLowTail, upDesc, kDescHigh)
		}
	}
}

func TestLunaDBComparerPropertySuite(t *testing.T) {
	cmp := NewLunaDBComparer()
	rng := rand.New(rand.NewPCG(20261210, 42))

	randScalar := func() any {
		switch rng.IntN(7) {
		case 0:
			return IndexNull()
		case 1:
			// Include int64 > 2^53 extremes
			extremes := []int64{math.MinInt64, -9007199254740993, -1, 0, 1, 9007199254740992, 9007199254740993, math.MaxInt64}
			if rng.IntN(2) == 0 {
				return extremes[rng.IntN(len(extremes))]
			}
			return rng.Int64()
		case 2:
			return (rng.Float64() - 0.5) * 1e12
		case 3:
			// Strings with ASCII, embedded 0x00, 0x01, 0xFF, and UTF-8
			n := rng.IntN(12)
			b := make([]byte, n)
			alphabet := []byte{0x00, 0x01, 0x02, 'a', 'b', 'Z', 0x7f, 0xfe, 0xff}
			for i := range b {
				b[i] = alphabet[rng.IntN(len(alphabet))]
			}
			return string(b)
		case 4:
			return rng.IntN(2) == 1
		case 5:
			return time.UnixMilli(rng.Int64N(2_000_000_000_000) - 500_000_000_000).UTC()
		default:
			return "val_" + string([]byte{'a' + byte(rng.IntN(4))})
		}
	}

	const numKeys = 12000
	keys := make([][]byte, 0, numKeys)

	for i := 0; i < numKeys; i++ {
		switch i % 6 {
		case 0: // 0x01 Document key
			colID := uint32(rng.IntN(4) + 1)
			docID := "doc_" + string([]byte{'a' + byte(rng.IntN(26)), byte(rng.IntN(4)), '0' + byte(rng.IntN(10))})
			keys = append(keys, EncodeDocKey(colID, docID))
		case 1: // 0x02 Single-field ASC or DESC non-unique
			colID := uint32(rng.IntN(3) + 1)
			idxID := uint32(rng.IntN(3) + 1)
			desc := rng.IntN(2) == 1
			enc := EncodeScalar(randScalar(), desc)
			k := append(EncodeIndexPrefixHeader(NSIndex, colID, idxID), enc...)
			k = append(k, []byte("doc_"+string([]byte{'0' + byte(rng.IntN(10))}))...)
			keys = append(keys, k)
		case 2: // 0x02 Composite (f0 ASC/DESC, f1 DESC/ASC, f2 ASC) + docID
			colID := uint32(rng.IntN(2) + 1)
			idxID := uint32(10 + rng.IntN(3))
			tuple, _, ok := EncodeCompositeTuple(
				[]any{randScalar(), randScalar(), randScalar()},
				[]bool{rng.IntN(2) == 1, rng.IntN(2) == 1, rng.IntN(2) == 1},
			)
			if !ok {
				t.Fatal("EncodeCompositeTuple failed")
			}
			k := append(EncodeIndexPrefixHeader(NSIndex, colID, idxID), tuple...)
			k = append(k, []byte("id_"+string([]byte{'a' + byte(rng.IntN(8))}))...)
			keys = append(keys, k)
		case 3: // 0x02 UNIQUE prefix-only key (no docID)
			colID := uint32(rng.IntN(2) + 1)
			idxID := uint32(20 + rng.IntN(2))
			enc := EncodeScalar(randScalar(), rng.IntN(2) == 1)
			k := append(EncodeIndexPrefixHeader(NSIndex, colID, idxID), enc...)
			keys = append(keys, k)
		case 4: // 0x03 CI key
			k, ok := EncodeCIKey(1, 2, "Ord-"+string([]byte{'A' + byte(rng.IntN(26))}), "d1")
			if ok {
				keys = append(keys, k)
			}
		case 5: // 0x04 meta or 0x05 repl
			if rng.IntN(2) == 0 {
				keys = append(keys, EncodeMetaKey(MetaCatalog, []byte("col_"+string([]byte{'a' + byte(rng.IntN(10))}))))
			} else {
				keys = append(keys, EncodeReplKey(uint64(rng.IntN(100000))))
			}
		}
	}

	sort.Slice(keys, func(i, j int) bool { return cmp.Compare(keys[i], keys[j]) < 0 })

	// Verify all 5 Pebble v2 Comparer invariants across sorted pairs!
	for i := 0; i < len(keys)-1; i++ {
		a, b := keys[i], keys[i+1]
		if len(a) == 0 || len(b) == 0 {
			continue
		}
		ai := cmp.Split(a)
		bi := cmp.Split(b)
		if ai < 0 || ai > len(a) || bi < 0 || bi > len(b) {
			t.Fatalf("Split out of range: ai=%d len(a)=%d, bi=%d len(b)=%d", ai, len(a), bi, len(b))
		}

		// Invariant 1: prefix(a) < a whenever suffix(a) is non-empty, and Split(prefix(a)) == len(prefix(a))
		pa := a[:ai]
		if ai < len(a) && cmp.Compare(pa, a) >= 0 {
			t.Fatalf("Invariant 1 violated: prefix %x not < key %x", pa, a)
		}
		if cmp.Split(pa) != len(pa) {
			t.Fatalf("Split not idempotent on prefix %x: got %d want %d", pa, cmp.Split(pa), len(pa))
		}

		// Invariant 2: Compare(a, b) <= 0 => Compare(prefix(a), prefix(b)) <= 0
		pb := b[:bi]
		if cmp.Compare(pa, pb) > 0 {
			t.Fatalf("Invariant 2 violated: a=%x <= b=%x but prefix(a)=%x > prefix(b)=%x", a, b, pa, pb)
		}
		if cmp.Compare(pa, pb) < 0 && cmp.Compare(a, b) >= 0 {
			t.Fatalf("Invariant 2b violated: prefix(a) < prefix(b) but a >= b")
		}

		// Invariant 3: AbbreviatedKey monotonicity
		if cmp.AbbreviatedKey(a) > cmp.AbbreviatedKey(b) {
			t.Fatalf("AbbreviatedKey monotonicity violated: a=%x (%x) > b=%x (%x)", a, cmp.AbbreviatedKey(a), b, cmp.AbbreviatedKey(b))
		}

		// Invariant 4: Separator satisfies Compare(a, sep) <= 0 && Compare(sep, b) < 0 when a < b
		if cmp.Compare(a, b) < 0 {
			sep := cmp.Separator(nil, a, b)
			if cmp.Compare(a, sep) > 0 || cmp.Compare(sep, b) >= 0 {
				t.Fatalf("Separator invariant violated: a=%x sep=%x b=%x", a, sep, b)
			}
			// Successor satisfies Compare(a, succ) <= 0
			succ := cmp.Successor(nil, a)
			if cmp.Compare(a, succ) > 0 {
				t.Fatalf("Successor invariant violated: a=%x succ=%x", a, succ)
			}
		}

		// Invariant 5: ImmediateSuccessor on prefix key pa MUST satisfy Split(imm) == len(imm) and Compare(pa, imm) < 0
		imm := cmp.ImmediateSuccessor(nil, pa)
		if cmp.Split(imm) != len(imm) {
			t.Fatalf("ImmediateSuccessor Split invariant violated for prefix %x: imm=%x split=%d len=%d", pa, imm, cmp.Split(imm), len(imm))
		}
		if cmp.Compare(pa, imm) >= 0 {
			t.Fatalf("ImmediateSuccessor order violated: pa=%x imm=%x", pa, imm)
		}
		// If pb > pa (different prefix), verify imm <= pb (no representable prefix strictly between pa and imm!)
		if cmp.Compare(pa, pb) < 0 && cmp.Compare(imm, pb) > 0 {
			t.Fatalf("ImmediateSuccessor skipped representable prefix! pa=%x imm=%x pb=%x", pa, imm, pb)
		}
	}
}
