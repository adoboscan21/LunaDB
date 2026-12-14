package storage

import (
	"bytes"

	"github.com/cockroachdb/pebble/v2"
)

// SplitKey returns the prefix boundary of a LunaDB key for Pebble v2 Prefix Bloom Filters:
//   - NSIndex (0x02): [0x02][colID 4B][idxID 4B][col0_encoded] (O(1) Prefix Bloom Filter on col0!)
//   - NSFullText (0x06): [0x06][colID 4B][idxID 4B]['p'][escapedTerm][0x00] (O(1) Prefix Bloom Filter per BM25 term!)
//   - All other namespaces (0x01, 0x03, 0x04, 0x05, 0x07) or incomplete separators: len(k).
//
// Because every scalar encoding (ASC 0x00..0x04 and DESC 0xFB..0xFF) and escaped term + 0x00 is strictly prefix-free,
// this Split function satisfies all Pebble v2 base.Comparer invariants with bytes.Compare.
func SplitKey(k []byte) int {
	if len(k) > 9 {
		switch k[0] {
		case NSIndex:
			if n, ok := ScalarEncodedLen(k[9:]); ok {
				return 9 + n
			}
		case NSFullText:
			if len(k) > 10 && k[9] == 'p' {
				if idx := bytes.IndexByte(k[10:], 0x00); idx >= 0 {
					return 10 + idx + 1
				}
			}
		}
	}
	return len(k)
}

// NewLunaDBComparer constructs the custom Pebble v2 Comparer ("lunadb.v2") with consistent
// Split, Separator, Successor, and ImmediateSuccessor implementations.
func NewLunaDBComparer() *pebble.Comparer {
	def := pebble.DefaultComparer
	return &pebble.Comparer{
		Name:                 "lunadb.v2",
		Compare:              bytes.Compare,
		Equal:                bytes.Equal,
		ComparePointSuffixes: bytes.Compare,
		CompareRangeSuffixes: bytes.Compare,
		AbbreviatedKey: func(k []byte) uint64 {
			return def.AbbreviatedKey(k[:SplitKey(k)])
		},
		Split:     SplitKey,
		FormatKey: def.FormatKey,
		Separator: func(dst, a, b []byte) []byte {
			ai := SplitKey(a)
			if ai == len(a) {
				// If a itself is a prefix key, attempt standard prefix shortening only if b has a strictly greater prefix.
				bi := SplitKey(b)
				if bytes.Equal(a, b[:bi]) {
					return append(dst, a...)
				}
				n := len(dst)
				dst = def.Separator(dst, a, b[:bi])
				if bytes.Equal(a, dst[n:]) {
					return append(dst[:n], a...)
				}
				return dst
			}
			bi := SplitKey(b)
			if bytes.Equal(a[:ai], b[:bi]) {
				return append(dst, a...)
			}
			n := len(dst)
			dst = def.Separator(dst, a[:ai], b[:bi])
			if bytes.Equal(a[:ai], dst[n:]) {
				return append(dst[:n], a...)
			}
			return dst
		},
		Successor: func(dst, a []byte) []byte {
			ai := SplitKey(a)
			n := len(dst)
			dst = def.Successor(dst, a[:ai])
			if bytes.Equal(a[:ai], dst[n:]) {
				return append(dst[:n], a...)
			}
			return dst
		},
		ImmediateSuccessor: func(dst, a []byte) []byte {
			// Invoked by Pebble only with prefix keys (SplitKey(a) == len(a)).
			// If appending 0x00 remains a prefix key (Split == len), that is the smallest possible key > a.
			// Otherwise (complete NSIndex col0 prefix), PrefixUpperBound(a) is the exact smallest prefix key > a.
			cand := make([]byte, len(a)+1)
			copy(cand, a)
			cand[len(a)] = 0x00
			if SplitKey(cand) == len(cand) {
				return append(dst, cand...)
			}
			upper := PrefixUpperBound(a)
			if upper == nil {
				return append(dst, cand...)
			}
			return append(dst, upper...)
		},
	}
}
