package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"sort"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/globalconst"
	"lunadb/internal/storage"
)

const maxReportedScrubViolations = 64

// ScrubReport summarizes a full point-in-time MVCC bijective integrity scrub across NSData (0x01)
// and all secondary index namespaces: NSIndex (0x02), NSIndexCI (0x03), NSFullText (0x06), and NSVector (0x07).
type ScrubReport struct {
	OK                  bool     `json:"ok"`
	ClusterID           string   `json:"cluster_id"`
	Role                string   `json:"role"`
	Term                uint64   `json:"term"`
	LastLSN             uint64   `json:"last_lsn"`
	Collections         int      `json:"collections"`
	TotalDocuments      int      `json:"total_documents"`
	TotalIndexKeys      int      `json:"total_index_keys"`
	TotalRollupKeys     int      `json:"total_rollup_keys"`
	CanonicalSHA256     string   `json:"canonical_sha256"`
	PhysicalIndexSHA256 string   `json:"physical_index_sha256"`
	Violations          []string `json:"violations,omitempty"`
}

func (r *ScrubReport) addViolation(format string, args ...any) {
	if len(r.Violations) < maxReportedScrubViolations {
		r.Violations = append(r.Violations, fmt.Sprintf(format, args...))
	}
}

type colIdxPair struct {
	colID uint32
	idxID uint32
}

type expectedFTState struct {
	postings     map[string][]byte // physical 0x06 'p' key -> value
	termDF       map[string]int64  // escaped term bytes (key[11:]) -> expected DF
	corpusDocs   int64
	corpusTokens int64
}

type expectedVecState struct {
	spec IndexSpec
	docs map[string][]float32 // docID -> raw float32 vector
}

type expectedRollupRow struct {
	count int64
	lanes []rollupMetricLane
}

type expectedRollupState struct {
	spec RollupSpec
	rows map[string]*expectedRollupRow
}

// ScrubEngineBijectiveIntegrity verifies 1-to-1 bijection between every live document in NSData (0x01)
// and every index entry in NSIndex (0x02), NSIndexCI (0x03), NSFullText (0x06), and NSVector (0x07)
// over an isolated MVCC snapshot, while computing deterministic cryptographic SHA-256 digests for
// Primary <-> Replica convergence verification (Phase F / Invariants 4 & 5).
func ScrubEngineBijectiveIntegrity(ctx context.Context, eng *Engine) (*ScrubReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if eng == nil {
		eng = GetEngine()
	}
	if eng == nil {
		return nil, ErrEngineClosed
	}
	if _, err := eng.Storage(); err != nil {
		return nil, err
	}

	// Capture an atomic snapshot so concurrent OLTP writes cannot create transient false-positive skew.
	snap, _, err := eng.CaptureSnapshotAndStartSeq(ctx)
	if err != nil {
		return nil, err
	}
	defer snap.Close()

	rep := &ScrubReport{
		ClusterID: eng.ClusterID(),
		Role:      string(eng.Role()),
		Term:      eng.Term(),
		LastLSN:   eng.LastLSN(),
	}

	// 1. Load catalog metadata directly from NSMeta (0x04 / 'c') inside the MVCC snapshot.
	catStart, catEnd := storage.MetaSubRange(storage.MetaCatalog)
	catIt, err := snap.NewIter(ctx, storage.IterOptions{LowerBound: catStart, UpperBound: catEnd})
	if err != nil {
		return nil, err
	}
	metasByID := make(map[uint32]CollectionMeta)
	readySpecsByCol := make(map[uint32][]IndexSpec)
	activeIdxStates := make(map[colIdxPair]string)
	idxSpecByPair := make(map[colIdxPair]IndexSpec)
	readyRollupsByCol := make(map[uint32][]RollupSpec)
	activeRollupStates := make(map[colIdxPair]string)

	for catIt.First(); catIt.Valid(); catIt.Next() {
		rawBSON, decErr := storage.DecodeCheckedBytes(catIt.Value())
		if decErr != nil {
			rep.addViolation("corrupted catalog metadata at key %x: %v", catIt.Key(), decErr)
			continue
		}
		var meta CollectionMeta
		if uErr := bson.Unmarshal(rawBSON, &meta); uErr != nil {
			rep.addViolation("unmarshal catalog metadata at key %x: %v", catIt.Key(), uErr)
			continue
		}
		if meta.Name == "" {
			continue
		}
		metasByID[meta.ID] = meta
		for _, idx := range meta.Indexes {
			pair := colIdxPair{colID: meta.ID, idxID: idx.ID}
			state := idx.State
			if state == "" {
				state = IndexStateReady
			}
			activeIdxStates[pair] = state
			idxSpecByPair[pair] = idx
			if state == IndexStateReady {
				readySpecsByCol[meta.ID] = append(readySpecsByCol[meta.ID], idx)
			}
		}
		for _, r := range meta.Rollups {
			pair := colIdxPair{colID: meta.ID, idxID: r.ID}
			state := r.State
			if state == "" {
				state = RollupStateReady
			}
			activeRollupStates[pair] = state
			if state == RollupStateReady {
				readyRollupsByCol[meta.ID] = append(readyRollupsByCol[meta.ID], r)
			}
		}
	}
	if iErr := catIt.Error(); iErr != nil {
		_ = catIt.Close()
		return nil, iErr
	}
	_ = catIt.Close()
	rep.Collections = len(metasByID)

	expected02 := make(map[string][]byte)
	expected03 := make(map[string]struct{})
	expectedFT := make(map[colIdxPair]*expectedFTState)
	expectedVec := make(map[colIdxPair]*expectedVecState)
	expectedRollups := make(map[colIdxPair]*expectedRollupState)
	for colID, rSpecs := range readyRollupsByCol {
		for _, rs := range rSpecs {
			for field, supID := range rs.SupportIndexIDs {
				supPair := colIdxPair{colID: colID, idxID: supID}
				if activeIdxStates[supPair] != IndexStateReady {
					rep.addViolation("rollup %q (colID=%d rollupID=%d) references missing/non-READY support index id=%d for field %q", rs.Name, colID, rs.ID, supID, field)
				}
			}
			expectedRollups[colIdxPair{colID: colID, idxID: rs.ID}] = &expectedRollupState{
				spec: rs,
				rows: make(map[string]*expectedRollupRow),
			}
		}
	}

	for colID, specs := range readySpecsByCol {
		for _, sp := range specs {
			pair := colIdxPair{colID: colID, idxID: sp.ID}
			switch sp.EffectiveType() {
			case IndexTypeFullText:
				expectedFT[pair] = &expectedFTState{
					postings: make(map[string][]byte),
					termDF:   make(map[string]int64),
				}
			case IndexTypeVector:
				expectedVec[pair] = &expectedVecState{
					spec: sp,
					docs: make(map[string][]float32),
				}
			}
		}
	}

	// Canonical data digest over sorted user collections (excluding internal _system collection).
	type userColEntry struct {
		id   uint32
		name string
	}
	var sortedUserCols []userColEntry
	for id, m := range metasByID {
		if m.Name != globalconst.SystemCollectionName {
			sortedUserCols = append(sortedUserCols, userColEntry{id: id, name: m.Name})
		}
	}
	sort.Slice(sortedUserCols, func(i, j int) bool {
		return sortedUserCols[i].name < sortedUserCols[j].name
	})
	docsHashByCol := make(map[uint32][32]byte, len(sortedUserCols))
	colHasher := sha256.New()
	var currentHashedCol uint32
	var hasActiveColHasher bool

	flushColHasher := func() {
		if hasActiveColHasher {
			var sum [32]byte
			copy(sum[:], colHasher.Sum(nil))
			docsHashByCol[currentHashedCol] = sum
			colHasher.Reset()
			hasActiveColHasher = false
		}
	}

	// 2. Scan NSData (0x01) completely: validate CRC32C/BSON, reject orphan colIDs, and build expected index state.
	dataIt, err := snap.NewIter(ctx, storage.IterOptions{
		LowerBound: []byte{storage.NSData},
		UpperBound: []byte{storage.NSData + 1},
	})
	if err != nil {
		return nil, err
	}
	var lenBuf [8]byte
	for dataIt.First(); dataIt.Valid(); dataIt.Next() {
		k := dataIt.Key()
		if len(k) <= 5 || k[0] != storage.NSData {
			rep.addViolation("malformed NSData key %x", k)
			continue
		}
		colID := binary.BigEndian.Uint32(k[1:5])
		docID := string(k[5:])
		meta, exists := metasByID[colID]
		if !exists {
			rep.addViolation("orphan NSData document for dropped colID=%d docID=%q", colID, docID)
			continue
		}
		payload, _, _, decErr := storage.DecodeRecordEnvelope(dataIt.Value())
		if decErr != nil {
			rep.addViolation("corrupted RecordEnvelope in col=%q (%d) docID=%q: %v", meta.Name, colID, docID, decErr)
			continue
		}
		if vErr := bson.Raw(payload).Validate(); vErr != nil {
			rep.addViolation("invalid BSON payload in col=%q (%d) docID=%q: %v", meta.Name, colID, docID, vErr)
			continue
		}
		rep.TotalDocuments++

		if meta.Name != globalconst.SystemCollectionName {
			if !hasActiveColHasher || currentHashedCol != colID {
				flushColHasher()
				currentHashedCol = colID
				hasActiveColHasher = true
			}
			binary.BigEndian.PutUint32(lenBuf[0:4], uint32(len(docID)))
			binary.BigEndian.PutUint32(lenBuf[4:8], uint32(len(payload)))
			_, _ = colHasher.Write(lenBuf[:])
			_, _ = colHasher.Write([]byte(docID))
			_, _ = colHasher.Write(payload)
		}

		for _, sp := range readySpecsByCol[colID] {
			pair := colIdxPair{colID: colID, idxID: sp.ID}
			switch sp.EffectiveType() {
			case IndexTypeBTree:
				entries, bErr := buildEntriesForIndex(colID, docID, payload, sp)
				if bErr != nil {
					rep.addViolation("buildEntriesForIndex failed col=%q idx=%q doc=%q: %v", meta.Name, sp.Name, docID, bErr)
					continue
				}
				for _, e := range entries {
					if len(e.Key) == 0 {
						continue
					}
					switch e.Key[0] {
					case storage.NSIndex:
						valCopy := make([]byte, len(e.Value))
						copy(valCopy, e.Value)
						if prev, collision := expected02[string(e.Key)]; collision && !bytes.Equal(prev, valCopy) {
							rep.addViolation("UNIQUE index key collision in NSData on col=%q idx=%q key=%x", meta.Name, sp.Name, e.Key)
						}
						expected02[string(e.Key)] = valCopy
					case storage.NSIndexCI:
						expected03[string(e.Key)] = struct{}{}
					}
				}

			case IndexTypeFullText:
				ftState := expectedFT[pair]
				analysis := analyzeDocumentFullText(payload, sp)
				if len(analysis.scaledTFByTerm) > 0 {
					ftState.corpusDocs++
					ftState.corpusTokens += int64(analysis.totalTokens)
					for term, scaledTF := range analysis.scaledTFByTerm {
						pKey := encodeFullTextPostingKey(colID, sp.ID, term, docID)
						pVal := encodeFullTextPostingValue(scaledTF, analysis.normByte)
						ftState.postings[string(pKey)] = pVal
						dfKey := encodeFullTextTermDFKey(colID, sp.ID, term)
						ftState.termDF[string(dfKey[11:])]++
					}
				}

			case IndexTypeVector:
				vecState := expectedVec[pair]
				vec, hasVec, vErr := extractVectorFromBSON(payload, sp)
				if vErr != nil {
					rep.addViolation("extractVectorFromBSON failed col=%q idx=%q doc=%q: %v", meta.Name, sp.Name, docID, vErr)
					continue
				}
				if hasVec {
					cp := make([]float32, len(vec))
					copy(cp, vec)
					vecState.docs[docID] = cp
				}
			}
		}

		for _, rs := range readyRollupsByCol[colID] {
			if len(rs.PartialFilter) > 0 && !MatchesPartialFilter(bson.Raw(payload), rs.PartialFilter) {
				continue
			}
			tup, okTup := extractRollupGroupTuple(colID, docID, payload, rs.GroupBy)
			if !okTup {
				continue
			}
			rk := string(encodeRollupRowKey(colID, rs.ID, tup))
			er := expectedRollups[colIdxPair{colID: colID, idxID: rs.ID}]
			row := er.rows[rk]
			if row == nil {
				row = &expectedRollupRow{lanes: make([]rollupMetricLane, len(rs.Metrics))}
				er.rows[rk] = row
			}
			row.count++
			docLanes := computeRollupLanesForDoc(payload, rs.Metrics, +1)
			for i := range docLanes {
				row.lanes[i].nonNull += docLanes[i].nonNull
				row.lanes[i].sumLo, row.lanes[i].sumHi = addInt128(row.lanes[i].sumLo, row.lanes[i].sumHi, docLanes[i].sumLo, docLanes[i].sumHi)
			}
		}
	}
	flushColHasher()
	if iErr := dataIt.Error(); iErr != nil {
		_ = dataIt.Close()
		return nil, iErr
	}
	_ = dataIt.Close()

	canonRoot := sha256.New()
	for _, uc := range sortedUserCols {
		m := metasByID[uc.id]
		_, _ = fmt.Fprintf(canonRoot, "col:%s\x00", uc.name)
		for _, sp := range readySpecsByCol[uc.id] {
			_, _ = fmt.Fprintf(canonRoot, "idx:%s:%s:%v\x00", sp.Name, sp.EffectiveType(), sp.Unique)
		}
		if m.Schema != nil {
			sb, _ := bson.Marshal(m.Schema)
			_, _ = canonRoot.Write(sb)
		}
		sum := docsHashByCol[uc.id]
		_, _ = canonRoot.Write(sum[:])
	}
	rep.CanonicalSHA256 = hex.EncodeToString(canonRoot.Sum(nil))

	physIdxHasher := sha256.New()
	hashIndexKV := func(colID uint32, k, v []byte) {
		if m, ok := metasByID[colID]; ok && m.Name != globalconst.SystemCollectionName {
			binary.BigEndian.PutUint32(lenBuf[0:4], uint32(len(k)))
			binary.BigEndian.PutUint32(lenBuf[4:8], uint32(len(v)))
			_, _ = physIdxHasher.Write(lenBuf[:])
			_, _ = physIdxHasher.Write(k)
			_, _ = physIdxHasher.Write(v)
		}
	}

	// 3. Scrub NSIndex (0x02) for 1-to-1 bijection.
	seen02 := make(map[string]struct{}, len(expected02))
	it02, err := snap.NewIter(ctx, storage.IterOptions{
		LowerBound: []byte{storage.NSIndex},
		UpperBound: []byte{storage.NSIndex + 1},
	})
	if err != nil {
		return nil, err
	}
	for it02.First(); it02.Valid(); it02.Next() {
		k := it02.Key()
		v := it02.Value()
		if len(k) < 9 {
			rep.addViolation("malformed NSIndex (0x02) key %x", k)
			continue
		}
		colID := binary.BigEndian.Uint32(k[1:5])
		idxID := binary.BigEndian.Uint32(k[5:9])
		if _, ok := metasByID[colID]; !ok {
			rep.addViolation("orphan NSIndex (0x02) key for dropped colID=%d idxID=%d", colID, idxID)
			continue
		}
		st, ok := activeIdxStates[colIdxPair{colID: colID, idxID: idxID}]
		if !ok {
			rep.addViolation("orphan NSIndex (0x02) key for dropped idxID=%d on colID=%d", idxID, colID)
			continue
		}
		if st == IndexStateBuilding {
			continue
		}
		rep.TotalIndexKeys++
		hashIndexKV(colID, k, v)
		ks := string(k)
		seen02[ks] = struct{}{}
		expVal, exists := expected02[ks]
		if !exists {
			rep.addViolation("orphan NSIndex (0x02) entry colID=%d idxID=%d key=%x", colID, idxID, k)
		} else if !bytes.Equal(expVal, v) {
			rep.addViolation("mismatched NSIndex (0x02) value colID=%d idxID=%d key=%x got=%x want=%x", colID, idxID, k, v, expVal)
		}
	}
	if iErr := it02.Error(); iErr != nil {
		_ = it02.Close()
		return nil, iErr
	}
	_ = it02.Close()
	for ks := range expected02 {
		if _, ok := seen02[ks]; !ok {
			k := []byte(ks)
			colID := binary.BigEndian.Uint32(k[1:5])
			idxID := binary.BigEndian.Uint32(k[5:9])
			rep.addViolation("missing NSIndex (0x02) entry colID=%d idxID=%d key=%x", colID, idxID, k)
		}
	}

	// 4. Scrub NSIndexCI (0x03) for 1-to-1 bijection.
	seen03 := make(map[string]struct{}, len(expected03))
	it03, err := snap.NewIter(ctx, storage.IterOptions{
		LowerBound: []byte{storage.NSIndexCI},
		UpperBound: []byte{storage.NSIndexCI + 1},
	})
	if err != nil {
		return nil, err
	}
	for it03.First(); it03.Valid(); it03.Next() {
		k := it03.Key()
		v := it03.Value()
		if len(k) < 9 {
			rep.addViolation("malformed NSIndexCI (0x03) key %x", k)
			continue
		}
		colID := binary.BigEndian.Uint32(k[1:5])
		idxID := binary.BigEndian.Uint32(k[5:9])
		if _, ok := metasByID[colID]; !ok {
			rep.addViolation("orphan NSIndexCI (0x03) key for dropped colID=%d idxID=%d", colID, idxID)
			continue
		}
		st, ok := activeIdxStates[colIdxPair{colID: colID, idxID: idxID}]
		if !ok {
			rep.addViolation("orphan NSIndexCI (0x03) key for dropped idxID=%d on colID=%d", idxID, colID)
			continue
		}
		if st == IndexStateBuilding {
			continue
		}
		rep.TotalIndexKeys++
		hashIndexKV(colID, k, v)
		ks := string(k)
		seen03[ks] = struct{}{}
		if _, exists := expected03[ks]; !exists {
			rep.addViolation("orphan NSIndexCI (0x03) entry colID=%d idxID=%d key=%x", colID, idxID, k)
		}
	}
	if iErr := it03.Error(); iErr != nil {
		_ = it03.Close()
		return nil, iErr
	}
	_ = it03.Close()
	for ks := range expected03 {
		if _, ok := seen03[ks]; !ok {
			k := []byte(ks)
			colID := binary.BigEndian.Uint32(k[1:5])
			idxID := binary.BigEndian.Uint32(k[5:9])
			rep.addViolation("missing NSIndexCI (0x03) entry colID=%d idxID=%d key=%x", colID, idxID, k)
		}
	}

	// 5. Scrub NSFullText (0x06) postings ('p'), corpus stats ('s''_'), term DFs ('s''t'), and build markers ('b').
	seenFTPostings := make(map[colIdxPair]map[string]struct{}, len(expectedFT))
	seenFTTermDF := make(map[colIdxPair]map[string]int64, len(expectedFT))
	seenFTCorpus := make(map[colIdxPair][2]int64, len(expectedFT))
	for pair := range expectedFT {
		seenFTPostings[pair] = make(map[string]struct{})
		seenFTTermDF[pair] = make(map[string]int64)
	}

	it06, err := snap.NewIter(ctx, storage.IterOptions{
		LowerBound: []byte{storage.NSFullText},
		UpperBound: []byte{storage.NSFullText + 1},
	})
	if err != nil {
		return nil, err
	}
	for it06.First(); it06.Valid(); it06.Next() {
		k := it06.Key()
		v := it06.Value()
		if len(k) < 10 {
			rep.addViolation("malformed NSFullText (0x06) key %x", k)
			continue
		}
		colID := binary.BigEndian.Uint32(k[1:5])
		idxID := binary.BigEndian.Uint32(k[5:9])
		pair := colIdxPair{colID: colID, idxID: idxID}
		if _, ok := metasByID[colID]; !ok {
			rep.addViolation("orphan NSFullText (0x06) key for dropped colID=%d idxID=%d", colID, idxID)
			continue
		}
		st, ok := activeIdxStates[pair]
		if !ok {
			rep.addViolation("orphan NSFullText (0x06) key for dropped idxID=%d on colID=%d", idxID, colID)
			continue
		}
		if st == IndexStateBuilding {
			continue
		}
		ftExp, ok := expectedFT[pair]
		if !ok {
			rep.addViolation("unexpected NSFullText (0x06) key for non-fulltext index colID=%d idxID=%d", colID, idxID)
			continue
		}
		rep.TotalIndexKeys++

		switch k[9] {
		case 'p':
			hashIndexKV(colID, k, v)
			ks := string(k)
			seenFTPostings[pair][ks] = struct{}{}
			expVal, exists := ftExp.postings[ks]
			if !exists {
				rep.addViolation("orphan BM25 posting colID=%d idxID=%d key=%x", colID, idxID, k)
			} else if !bytes.Equal(expVal, v) {
				rep.addViolation("mismatched BM25 posting value colID=%d idxID=%d key=%x got=%x want=%x", colID, idxID, k, v, expVal)
			}
		case 's':
			if len(k) < 11 {
				rep.addViolation("malformed BM25 stats key %x", k)
				continue
			}
			if k[10] == '_' {
				var dc, tt int64
				if len(v) >= 16 {
					dc = int64(binary.LittleEndian.Uint64(v[0:8]))
					tt = int64(binary.LittleEndian.Uint64(v[8:16]))
				}
				seenFTCorpus[pair] = [2]int64{dc, tt}
				hashIndexKV(colID, k, v)
			} else if k[10] == 't' {
				var df int64
				if len(v) >= 8 {
					df = int64(binary.LittleEndian.Uint64(v[0:8]))
				}
				termEsc := string(k[11:])
				seenFTTermDF[pair][termEsc] = df
				if df != 0 {
					hashIndexKV(colID, k, v)
				}
			}
		case 'b':
			rep.addViolation("leftover BM25 online-build marker on READY index colID=%d idxID=%d key=%x", colID, idxID, k)
		default:
			rep.addViolation("unknown NSFullText subtag %q on key %x", k[9], k)
		}
	}
	if iErr := it06.Error(); iErr != nil {
		_ = it06.Close()
		return nil, iErr
	}
	_ = it06.Close()

	for pair, ftExp := range expectedFT {
		for ks := range ftExp.postings {
			if _, ok := seenFTPostings[pair][ks]; !ok {
				rep.addViolation("missing BM25 posting colID=%d idxID=%d key=%x", pair.colID, pair.idxID, []byte(ks))
			}
		}
		gotCorpus := seenFTCorpus[pair]
		if gotCorpus[0] != ftExp.corpusDocs || gotCorpus[1] != ftExp.corpusTokens {
			rep.addViolation("BM25 corpus stats mismatch colID=%d idxID=%d: got (docs=%d, tokens=%d) want (docs=%d, tokens=%d)",
				pair.colID, pair.idxID, gotCorpus[0], gotCorpus[1], ftExp.corpusDocs, ftExp.corpusTokens)
		}
		for termEsc, wantDF := range ftExp.termDF {
			if gotDF := seenFTTermDF[pair][termEsc]; gotDF != wantDF {
				rep.addViolation("BM25 term DF mismatch colID=%d idxID=%d term=%x: got %d want %d",
					pair.colID, pair.idxID, []byte(termEsc), gotDF, wantDF)
			}
		}
		for termEsc, gotDF := range seenFTTermDF[pair] {
			if gotDF != 0 && ftExp.termDF[termEsc] == 0 {
				rep.addViolation("BM25 non-zero DF (%d) for absent term=%x colID=%d idxID=%d",
					gotDF, []byte(termEsc), pair.colID, pair.idxID)
			}
		}
	}

	// 6. Scrub NSVector (0x07) HNSW metadata ('m'), doc->node ('d'), node->doc ('i'), quantized ('q'), raw ('r'), and graph ('g').
	type vecPhysical struct {
		hasMeta     bool
		meta        vecGraphMeta
		docToNode   map[string]uint64
		docMaxLayer map[string]uint8
		nodeToDoc   map[uint64]string
		hasQuant    map[uint64]bool
		rawFloat32  map[uint64][]byte
		graphLayers map[uint64]map[uint8][]uint64
	}
	seenVec := make(map[colIdxPair]*vecPhysical, len(expectedVec))
	for pair := range expectedVec {
		seenVec[pair] = &vecPhysical{
			docToNode:   make(map[string]uint64),
			docMaxLayer: make(map[string]uint8),
			nodeToDoc:   make(map[uint64]string),
			hasQuant:    make(map[uint64]bool),
			rawFloat32:  make(map[uint64][]byte),
			graphLayers: make(map[uint64]map[uint8][]uint64),
		}
	}

	it07, err := snap.NewIter(ctx, storage.IterOptions{
		LowerBound: []byte{storage.NSVector},
		UpperBound: []byte{storage.NSVector + 1},
	})
	if err != nil {
		return nil, err
	}
	for it07.First(); it07.Valid(); it07.Next() {
		k := it07.Key()
		v := it07.Value()
		if len(k) < 10 {
			rep.addViolation("malformed NSVector (0x07) key %x", k)
			continue
		}
		colID := binary.BigEndian.Uint32(k[1:5])
		idxID := binary.BigEndian.Uint32(k[5:9])
		pair := colIdxPair{colID: colID, idxID: idxID}
		if _, ok := metasByID[colID]; !ok {
			rep.addViolation("orphan NSVector (0x07) key for dropped colID=%d idxID=%d", colID, idxID)
			continue
		}
		st, ok := activeIdxStates[pair]
		if !ok {
			rep.addViolation("orphan NSVector (0x07) key for dropped idxID=%d on colID=%d", idxID, colID)
			continue
		}
		if st == IndexStateBuilding {
			continue
		}
		vp, ok := seenVec[pair]
		if !ok {
			rep.addViolation("unexpected NSVector (0x07) key for non-vector index colID=%d idxID=%d", colID, idxID)
			continue
		}
		rep.TotalIndexKeys++
		hashIndexKV(colID, k, v)

		switch k[9] {
		case 'm':
			m, okM := decodeVecMetaValue(v)
			if !okM {
				rep.addViolation("malformed NSVector meta value colID=%d idxID=%d", colID, idxID)
				continue
			}
			vp.hasMeta = true
			vp.meta = m
		case 'd':
			docID := string(k[10:])
			nodeID, maxL, okD := decodeVecDocMapVal(v)
			if !okD || nodeID == 0 {
				rep.addViolation("malformed NSVector docMap colID=%d idxID=%d doc=%q", colID, idxID, docID)
				continue
			}
			vp.docToNode[docID] = nodeID
			vp.docMaxLayer[docID] = maxL
		case 'i':
			if len(k) != 18 {
				rep.addViolation("malformed NSVector reverse key %x", k)
				continue
			}
			nodeID := binary.BigEndian.Uint64(k[10:18])
			tomb, docID, okI := decodeVecReverseVal(v)
			if !okI || tomb {
				rep.addViolation("invalid or tombstoned NSVector reverse entry colID=%d idxID=%d node=%d", colID, idxID, nodeID)
				continue
			}
			vp.nodeToDoc[nodeID] = docID
		case 'q':
			if len(k) != 18 {
				rep.addViolation("malformed NSVector quantized key %x", k)
				continue
			}
			nodeID := binary.BigEndian.Uint64(k[10:18])
			vp.hasQuant[nodeID] = true
			if expectedVec[pair].spec.Vector != nil && expectedVec[pair].spec.Vector.Quantization == VectorQuantFloat32 {
				cp := make([]byte, len(v))
				copy(cp, v)
				vp.rawFloat32[nodeID] = cp
			}
		case 'r':
			if len(k) != 18 {
				rep.addViolation("malformed NSVector raw key %x", k)
				continue
			}
			nodeID := binary.BigEndian.Uint64(k[10:18])
			cp := make([]byte, len(v))
			copy(cp, v)
			vp.rawFloat32[nodeID] = cp
		case 'g':
			if len(k) != 19 {
				rep.addViolation("malformed NSVector graph key %x", k)
				continue
			}
			layer := k[10]
			nodeID := binary.BigEndian.Uint64(k[11:19])
			nbs := decodeVecNeighborsInto(nil, v)
			if vp.graphLayers[nodeID] == nil {
				vp.graphLayers[nodeID] = make(map[uint8][]uint64)
			}
			vp.graphLayers[nodeID][layer] = nbs
		default:
			rep.addViolation("unknown NSVector subtag %q on key %x", k[9], k)
		}
	}
	if iErr := it07.Error(); iErr != nil {
		_ = it07.Close()
		return nil, iErr
	}
	_ = it07.Close()

	for pair, vecExp := range expectedVec {
		vp := seenVec[pair]
		wantCount := uint64(len(vecExp.docs))
		gotCount := uint64(0)
		if vp.hasMeta {
			gotCount = vp.meta.activeCount
		}
		if gotCount != wantCount {
			rep.addViolation("HNSW activeCount mismatch colID=%d idxID=%d: got %d want %d", pair.colID, pair.idxID, gotCount, wantCount)
		}
		if len(vp.docToNode) != len(vecExp.docs) || len(vp.nodeToDoc) != len(vecExp.docs) || len(vp.hasQuant) != len(vecExp.docs) {
			rep.addViolation("HNSW cardinality bijection mismatch colID=%d idxID=%d: expectedDocs=%d docMap=%d revMap=%d quant=%d",
				pair.colID, pair.idxID, len(vecExp.docs), len(vp.docToNode), len(vp.nodeToDoc), len(vp.hasQuant))
		}
		m := DefaultHNSWM
		quant := VectorQuantInt8
		if vecExp.spec.Vector != nil {
			if vecExp.spec.Vector.M > 0 {
				m = vecExp.spec.Vector.M
			}
			if vecExp.spec.Vector.Quantization != "" {
				quant = vecExp.spec.Vector.Quantization
			}
		}

		for docID, wantVec := range vecExp.docs {
			nodeID, okD := vp.docToNode[docID]
			if !okD {
				rep.addViolation("missing HNSW docMap ('d') entry colID=%d idxID=%d doc=%q", pair.colID, pair.idxID, docID)
				continue
			}
			if revDoc, okI := vp.nodeToDoc[nodeID]; !okI || revDoc != docID {
				rep.addViolation("HNSW reverse ('i') mismatch colID=%d idxID=%d node=%d: got %q want %q", pair.colID, pair.idxID, nodeID, revDoc, docID)
			}
			if !vp.hasQuant[nodeID] {
				rep.addViolation("missing HNSW quantized ('q') vector colID=%d idxID=%d node=%d doc=%q", pair.colID, pair.idxID, nodeID, docID)
			}
			rawBytes, okR := vp.rawFloat32[nodeID]
			if quant != VectorQuantFloat32 {
				if !okR || len(rawBytes) != len(wantVec)*4 {
					rep.addViolation("missing or wrong-length HNSW raw ('r') vector colID=%d idxID=%d node=%d", pair.colID, pair.idxID, nodeID)
				} else {
					for i, fv := range wantVec {
						if binary.LittleEndian.Uint32(rawBytes[i*4:(i+1)*4]) != math.Float32bits(fv) {
							rep.addViolation("HNSW raw ('r') float32 mismatch colID=%d idxID=%d doc=%q dim=%d", pair.colID, pair.idxID, docID, i)
							break
						}
					}
				}
			}
		}
		for nodeID := range vp.nodeToDoc {
			if vp.hasMeta && nodeID >= vp.meta.nextNodeID {
				rep.addViolation("HNSW nodeID %d >= nextNodeID %d colID=%d idxID=%d", nodeID, vp.meta.nextNodeID, pair.colID, pair.idxID)
			}
		}
		if vp.hasMeta {
			if vp.meta.activeCount > 0 {
				if vp.meta.entryNodeID == 0 {
					rep.addViolation("HNSW meta entryNodeID is 0 with activeCount=%d colID=%d idxID=%d", vp.meta.activeCount, pair.colID, pair.idxID)
				} else if _, live := vp.nodeToDoc[vp.meta.entryNodeID]; !live {
					rep.addViolation("HNSW meta entryNodeID=%d is not live in nodeToDoc colID=%d idxID=%d", vp.meta.entryNodeID, pair.colID, pair.idxID)
				}
			} else if vp.meta.entryNodeID != 0 {
				rep.addViolation("HNSW meta entryNodeID=%d must be 0 when activeCount=0 colID=%d idxID=%d", vp.meta.entryNodeID, pair.colID, pair.idxID)
			}
		}
		for nodeID, layers := range vp.graphLayers {
			docID, active := vp.nodeToDoc[nodeID]
			if !active {
				rep.addViolation("orphan HNSW graph ('g') adjacency list for deleted node=%d colID=%d idxID=%d", nodeID, pair.colID, pair.idxID)
				continue
			}
			maxL := vp.docMaxLayer[docID]
			for layer, nbs := range layers {
				if layer > maxL {
					rep.addViolation("HNSW graph layer %d exceeds node maxLayer %d on node=%d", layer, maxL, nodeID)
				}
				maxDeg := m
				if layer == 0 {
					maxDeg = m * 2
				}
				if len(nbs) > maxDeg {
					rep.addViolation("HNSW degree %d exceeds maxDeg %d on layer=%d node=%d", len(nbs), maxDeg, layer, nodeID)
				}
				for _, nb := range nbs {
					if nb == 0 || nb == nodeID || (vp.hasMeta && nb >= vp.meta.nextNodeID) {
						rep.addViolation("invalid HNSW neighbor %d on layer=%d node=%d", nb, layer, nodeID)
						break
					}
				}
			}
		}
	}

	// 7. Scrub NSRollup (0x08) for bijective exact int128 convergence against NSData.
	seenRollups := make(map[colIdxPair]map[string]struct{}, len(expectedRollups))
	for pair := range expectedRollups {
		seenRollups[pair] = make(map[string]struct{})
	}
	it08, err := snap.NewIter(ctx, storage.IterOptions{
		LowerBound: []byte{storage.NSRollup},
		UpperBound: []byte{storage.NSRollup + 1},
	})
	if err != nil {
		return nil, err
	}
	for it08.First(); it08.Valid(); it08.Next() {
		k := it08.Key()
		v := it08.Value()
		if len(k) < 10 {
			rep.addViolation("malformed NSRollup (0x08) key %x", k)
			continue
		}
		colID := binary.BigEndian.Uint32(k[1:5])
		rID := binary.BigEndian.Uint32(k[5:9])
		pair := colIdxPair{colID: colID, idxID: rID}
		if _, ok := metasByID[colID]; !ok {
			rep.addViolation("orphan NSRollup (0x08) key for dropped colID=%d rollupID=%d", colID, rID)
			continue
		}
		st, ok := activeRollupStates[pair]
		if !ok {
			rep.addViolation("orphan NSRollup (0x08) key for dropped rollupID=%d on colID=%d", rID, colID)
			continue
		}
		if st == RollupStateBuilding {
			continue
		}
		switch k[9] {
		case 'b':
			rep.addViolation("orphan NSRollup build marker colID=%d rollupID=%d key=%x", colID, rID, k)
		case 'r':
			cnt, lanes, okDec := decodeRollupValue(v)
			if !okDec {
				rep.addViolation("corrupted NSRollup value colID=%d rollupID=%d key=%x", colID, rID, k)
				continue
			}
			rep.TotalRollupKeys++
			if cnt < 0 {
				rep.addViolation("negative NSRollup count=%d colID=%d rollupID=%d key=%x", cnt, colID, rID, k)
				continue
			}
			if cnt == 0 {
				if !isZeroRollupDelta(0, lanes) {
					rep.addViolation("non-zero NSRollup lanes with count=0 colID=%d rollupID=%d key=%x", colID, rID, k)
				}
				continue
			}
			hashIndexKV(colID, k, v)
			ks := string(k)
			seenRollups[pair][ks] = struct{}{}
			expState := expectedRollups[pair]
			expRow, exists := expState.rows[ks]
			if !exists {
				rep.addViolation("orphan NSRollup row colID=%d rollupID=%d count=%d key=%x", colID, rID, cnt, k)
				continue
			}
			if expRow.count != cnt {
				rep.addViolation("NSRollup count mismatch colID=%d rollupID=%d got=%d want=%d", colID, rID, cnt, expRow.count)
				continue
			}
			for i := range expRow.lanes {
				var got rollupMetricLane
				if i < len(lanes) {
					got = lanes[i]
				}
				if got != expRow.lanes[i] {
					rep.addViolation("NSRollup lane[%d] mismatch colID=%d rollupID=%d got=%+v want=%+v", i, colID, rID, got, expRow.lanes[i])
					break
				}
			}
		default:
			rep.addViolation("unknown NSRollup subtag %q on key %x", k[9], k)
		}
	}
	if iErr := it08.Error(); iErr != nil {
		_ = it08.Close()
		return nil, iErr
	}
	_ = it08.Close()
	for pair, er := range expectedRollups {
		seen := seenRollups[pair]
		for rk, row := range er.rows {
			if row.count > 0 {
				if _, ok := seen[rk]; !ok {
					rep.addViolation("missing NSRollup row colID=%d rollupID=%d expectedCount=%d", pair.colID, pair.idxID, row.count)
				}
			}
		}
	}

	rep.PhysicalIndexSHA256 = hex.EncodeToString(physIdxHasher.Sum(nil))
	rep.OK = len(rep.Violations) == 0
	return rep, nil
}
