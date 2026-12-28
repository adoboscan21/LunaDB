package store

import (
	"bytes"
	"container/heap"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"sort"
	"strings"

	"lunadb/internal/storage"
)

// indexMergeOp represents one associative Pebble Merge write in NSFullText (0x06 / 's').
type indexMergeOp struct {
	Key   []byte
	Value []byte
}

func encodeFullTextPostingPrefix(colID, idxID uint32, term string) []byte {
	esc := storage.EscapeString([]byte(term))
	key := make([]byte, 10+len(esc)+1)
	key[0] = storage.NSFullText
	binary.BigEndian.PutUint32(key[1:5], colID)
	binary.BigEndian.PutUint32(key[5:9], idxID)
	key[9] = 'p'
	copy(key[10:], esc)
	key[10+len(esc)] = 0x00
	return key
}

func encodeFullTextPostingKey(colID, idxID uint32, term, docID string) []byte {
	esc := storage.EscapeString([]byte(term))
	key := make([]byte, 10+len(esc)+1+len(docID))
	key[0] = storage.NSFullText
	binary.BigEndian.PutUint32(key[1:5], colID)
	binary.BigEndian.PutUint32(key[5:9], idxID)
	key[9] = 'p'
	copy(key[10:], esc)
	key[10+len(esc)] = 0x00
	copy(key[10+len(esc)+1:], docID)
	return key
}

func encodeFullTextPostingValue(scaledTF uint64, normByte byte) []byte {
	var buf [binary.MaxVarintLen64 + 1]byte
	n := binary.PutUvarint(buf[:], scaledTF)
	buf[n] = normByte
	out := make([]byte, n+1)
	copy(out, buf[:n+1])
	return out
}

func decodeFullTextPostingValue(val []byte) (scaledTF uint64, normByte byte, ok bool) {
	if len(val) < 2 {
		return 0, 0, false
	}
	tf, n := binary.Uvarint(val)
	if n <= 0 || n+1 > len(val) {
		return 0, 0, false
	}
	return tf, val[n], true
}

func encodeFullTextCorpusStatsKey(colID, idxID uint32) []byte {
	key := make([]byte, 11)
	key[0] = storage.NSFullText
	binary.BigEndian.PutUint32(key[1:5], colID)
	binary.BigEndian.PutUint32(key[5:9], idxID)
	key[9] = 's'
	key[10] = '_'
	return key
}

func encodeFullTextCorpusStatsDelta(deltaDocs, deltaTokens int64) []byte {
	buf := make([]byte, 16)
	binary.LittleEndian.PutUint64(buf[0:8], uint64(deltaDocs))
	binary.LittleEndian.PutUint64(buf[8:16], uint64(deltaTokens))
	return buf
}

func encodeFullTextTermDFKey(colID, idxID uint32, term string) []byte {
	esc := storage.EscapeString([]byte(term))
	key := make([]byte, 11+len(esc))
	key[0] = storage.NSFullText
	binary.BigEndian.PutUint32(key[1:5], colID)
	binary.BigEndian.PutUint32(key[5:9], idxID)
	key[9] = 's'
	key[10] = 't'
	copy(key[11:], esc)
	return key
}

func encodeFullTextTermDFDelta(deltaDF int64) []byte {
	buf := make([]byte, 8)
	binary.LittleEndian.PutUint64(buf[:], uint64(deltaDF))
	return buf
}

func encodeFullTextBuildMarkerPrefix(colID, idxID uint32) []byte {
	key := make([]byte, 10)
	key[0] = storage.NSFullText
	binary.BigEndian.PutUint32(key[1:5], colID)
	binary.BigEndian.PutUint32(key[5:9], idxID)
	key[9] = 'b'
	return key
}

func encodeFullTextBuildMarkerKey(colID, idxID uint32, docID string) []byte {
	key := make([]byte, 10+len(docID))
	key[0] = storage.NSFullText
	binary.BigEndian.PutUint32(key[1:5], colID)
	binary.BigEndian.PutUint32(key[5:9], idxID)
	key[9] = 'b'
	copy(key[10:], docID)
	return key
}

// appendFullTextPlanForIndex appends differential NSFullText (0x06) Deletes, Puts, and associative Merges into plan.
func appendFullTextPlanForIndex(
	colID uint32,
	docID string,
	oldRaw []byte, hadOld bool,
	newRaw []byte, hasNew bool,
	spec IndexSpec,
	plan *indexMutationPlan,
) error {
	var oldA, newA docFullTextAnalysis
	if hadOld {
		oldA = analyzeDocumentFullText(oldRaw, spec)
	}
	if hasNew {
		newA = analyzeDocumentFullText(newRaw, spec)
	}
	oldIndexed := len(oldA.scaledTFByTerm) > 0
	newIndexed := len(newA.scaledTFByTerm) > 0
	if !oldIndexed && !newIndexed {
		return nil
	}

	// Fast path: identical token frequencies and norm -> 0 NSFullText writes or merges!
	if oldIndexed && newIndexed &&
		oldA.totalTokens == newA.totalTokens &&
		oldA.normByte == newA.normByte &&
		len(oldA.scaledTFByTerm) == len(newA.scaledTFByTerm) {
		same := true
		for term, oldTF := range oldA.scaledTFByTerm {
			if newTF, ok := newA.scaledTFByTerm[term]; !ok || newTF != oldTF {
				same = false
				break
			}
		}
		if same {
			return nil
		}
	}

	for term := range oldA.scaledTFByTerm {
		if _, still := newA.scaledTFByTerm[term]; !still {
			pKey := encodeFullTextPostingKey(colID, spec.ID, term, docID)
			plan.Deletes = append(plan.Deletes, pKey)
			plan.Merges = append(plan.Merges, indexMergeOp{
				Key:   encodeFullTextTermDFKey(colID, spec.ID, term),
				Value: encodeFullTextTermDFDelta(-1),
			})
		}
	}

	for term, newTF := range newA.scaledTFByTerm {
		oldTF, existed := oldA.scaledTFByTerm[term]
		if !existed {
			pKey := encodeFullTextPostingKey(colID, spec.ID, term, docID)
			if len(pKey) > MaxKeySize {
				return fmt.Errorf("%w: fulltext posting key exceeds %d bytes", ErrInvalidKey, MaxKeySize)
			}
			plan.Puts = append(plan.Puts, indexEntry{
				Key:   pKey,
				Value: encodeFullTextPostingValue(newTF, newA.normByte),
			})
			plan.Merges = append(plan.Merges, indexMergeOp{
				Key:   encodeFullTextTermDFKey(colID, spec.ID, term),
				Value: encodeFullTextTermDFDelta(+1),
			})
		} else if oldTF != newTF || oldA.normByte != newA.normByte {
			pKey := encodeFullTextPostingKey(colID, spec.ID, term, docID)
			plan.Puts = append(plan.Puts, indexEntry{
				Key:   pKey,
				Value: encodeFullTextPostingValue(newTF, newA.normByte),
			})
		}
	}

	var deltaDocs, deltaTokens int64
	if oldIndexed {
		deltaDocs--
		deltaTokens -= int64(oldA.totalTokens)
	}
	if newIndexed {
		deltaDocs++
		deltaTokens += int64(newA.totalTokens)
	}
	if deltaDocs != 0 || deltaTokens != 0 {
		plan.Merges = append(plan.Merges, indexMergeOp{
			Key:   encodeFullTextCorpusStatsKey(colID, spec.ID),
			Value: encodeFullTextCorpusStatsDelta(deltaDocs, deltaTokens),
		})
	}
	return nil
}

func (s *PebbleStore) FindFullTextIndex(indexName string) (IndexSpec, bool) {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	name := strings.TrimSpace(indexName)
	for _, idx := range s.indexes {
		if idx.State != "" && idx.State != IndexStateReady {
			continue
		}
		if idx.EffectiveType() != IndexTypeFullText {
			continue
		}
		if name == "" || idx.Name == name {
			return idx, true
		}
	}
	return IndexSpec{}, false
}

func readFullTextCorpusStats(ctx context.Context, snap storage.Snapshot, colID, idxID uint32) (docCount int64, totalTokens int64) {
	_, _ = snap.View(ctx, encodeFullTextCorpusStatsKey(colID, idxID), func(val []byte) error {
		if len(val) >= 16 {
			docCount = int64(binary.LittleEndian.Uint64(val[0:8]))
			totalTokens = int64(binary.LittleEndian.Uint64(val[8:16]))
		}
		return nil
	})
	if docCount < 0 {
		docCount = 0
	}
	if totalTokens < 0 {
		totalTokens = 0
	}
	return docCount, totalTokens
}

func readFullTextTermDF(ctx context.Context, snap storage.Snapshot, colID, idxID uint32, term string) int64 {
	var df int64
	_, _ = snap.View(ctx, encodeFullTextTermDFKey(colID, idxID, term), func(val []byte) error {
		if len(val) >= 8 {
			df = int64(binary.LittleEndian.Uint64(val[0:8]))
		}
		return nil
	})
	if df < 0 {
		df = 0
	}
	return df
}

func extractUniqueQueryTerms(spec IndexSpec, query string, phrases []string) ([]string, [][]string) {
	var lang string
	var preserveEnie bool
	if spec.FullText != nil {
		lang = spec.FullText.Language
		preserveEnie = spec.FullText.PreserveEnie
	}
	rawToks := TokenizeText(query, lang, preserveEnie, MaxQueryTerms*4)
	// Prioritize phrase terms before filling remaining MaxQueryTerms slots with free-text query tokens.
	var phraseSeqs [][]string
	seen := make(map[string]struct{}, len(rawToks)+len(phrases)*2)
	terms := make([]string, 0, min(len(rawToks)+len(phrases)*2, MaxQueryTerms))
	for _, ph := range phrases {
		pSeq := TokenizeText(ph, lang, preserveEnie, MaxQueryTerms)
		if len(pSeq) == 0 {
			continue
		}
		phraseSeqs = append(phraseSeqs, pSeq)
		for _, t := range pSeq {
			if _, dup := seen[t]; !dup && len(terms) < MaxQueryTerms {
				seen[t] = struct{}{}
				terms = append(terms, t)
			}
		}
	}
	for _, t := range rawToks {
		if len(terms) >= MaxQueryTerms {
			break
		}
		if _, dup := seen[t]; !dup {
			seen[t] = struct{}{}
			terms = append(terms, t)
		}
	}
	return terms, phraseSeqs
}

// EstimateFullTextPostings returns the unique normalized query terms and sum(df(t)) for cost-based hybrid planning.
func (s *PebbleStore) EstimateFullTextPostings(ctx context.Context, spec IndexSpec, query string) ([]string, uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	engStorage, err := s.engine.Storage()
	if err != nil {
		return nil, 0, err
	}
	snap, err := engStorage.NewSnapshot(ctx)
	if err != nil {
		return nil, 0, err
	}
	defer snap.Close()

	terms, _ := extractUniqueQueryTerms(spec, query, nil)
	var totalDF uint64
	for _, t := range terms {
		df := readFullTextTermDF(ctx, snap, s.colID, spec.ID, t)
		if df > 0 {
			totalDF += uint64(df)
		}
	}
	return terms, totalDF, nil
}

type bm25HitMinHeap []TextSearchHit

func (h bm25HitMinHeap) Len() int { return len(h) }
func (h bm25HitMinHeap) Less(i, j int) bool {
	if h[i].Score != h[j].Score {
		return h[i].Score < h[j].Score
	}
	// Higher DocID is "worse" on score tie so deterministic DocID ASC wins Top-K.
	return h[i].DocID > h[j].DocID
}
func (h bm25HitMinHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *bm25HitMinHeap) Push(x any)   { *h = append(*h, x.(TextSearchHit)) }
func (h *bm25HitMinHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

type wandTermCursor struct {
	term      string
	prefix    []byte
	prefixLen int
	seekBuf   []byte
	it        storage.Iterator
	idf       float64
	upperBnd  float64
	curDocID  string
	curTF     float64
	curDocLen float64
	exhausted bool
}

func (c *wandTermCursor) advanceFromIter() {
	for c.it.Valid() {
		k := c.it.Key()
		if !bytes.HasPrefix(k, c.prefix) {
			c.exhausted = true
			c.curDocID = ""
			return
		}
		docID := string(k[c.prefixLen:])
		if docID == "" {
			c.it.Next()
			continue
		}
		scaledTF, normB, ok := decodeFullTextPostingValue(c.it.Value())
		if !ok {
			c.it.Next()
			continue
		}
		c.curDocID = docID
		c.curTF = float64(scaledTF) / ftTFScale
		c.curDocLen = decodeDocLenNormByte(normB)
		return
	}
	c.exhausted = true
	c.curDocID = ""
}

func (c *wandTermCursor) next() {
	if c.exhausted {
		return
	}
	c.it.Next()
	c.advanceFromIter()
}

func (c *wandTermCursor) seekGE(targetDocID string) {
	if c.exhausted || c.curDocID >= targetDocID {
		return
	}
	// Step up to 16 postings inside the already-decompressed SSTable block before issuing a full LSM SeekGE.
	for step := 0; step < 16; step++ {
		if !c.it.Next() {
			c.exhausted = true
			c.curDocID = ""
			return
		}
		c.advanceFromIter()
		if c.exhausted || c.curDocID >= targetDocID {
			return
		}
	}
	seekKey := append(c.seekBuf[:0], c.prefix...)
	seekKey = append(seekKey, targetDocID...)
	c.seekBuf = seekKey
	if !c.it.SeekGE(seekKey) {
		c.exhausted = true
		c.curDocID = ""
		return
	}
	c.advanceFromIter()
}

// SearchFullText executes Okapi BM25 Top-K scoring using WAND (Weak AND) dynamic pruning over Pebble NSFullText (0x06),
// or O(|CandidateIDs| * |Q|) point-seeks when a highly selective B-Tree filter is supplied.
func (s *PebbleStore) SearchFullText(ctx context.Context, opts TextSearchOptions) ([]TextSearchHit, TextSearchStats, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	spec, ok := s.FindFullTextIndex(opts.IndexName)
	if !ok {
		if strings.TrimSpace(opts.IndexName) != "" {
			return nil, TextSearchStats{}, fmt.Errorf("%w: fulltext index '%s' not found on collection '%s'", ErrInvalidIndexField, opts.IndexName, s.colName)
		}
		return nil, TextSearchStats{}, fmt.Errorf("%w: no fulltext index defined on collection '%s'", ErrInvalidIndexField, s.colName)
	}

	terms, phraseSeqs := extractUniqueQueryTerms(spec, opts.Query, opts.Phrases)
	stats := TextSearchStats{
		IndexName: spec.Name,
		Terms:     terms,
	}
	if len(terms) == 0 {
		return nil, stats, nil
	}
	if opts.CandidateIDs != nil && len(opts.CandidateIDs) == 0 {
		return nil, stats, nil
	}

	k1 := defaultBM25K1
	b := defaultBM25B
	if spec.FullText != nil {
		if spec.FullText.K1 > 0 && !math.IsNaN(spec.FullText.K1) && !math.IsInf(spec.FullText.K1, 0) {
			k1 = spec.FullText.K1
		}
		if spec.FullText.B > 0 && spec.FullText.B <= 1.0 && !math.IsNaN(spec.FullText.B) {
			b = spec.FullText.B
		}
	}
	topK := opts.Limit
	if topK <= 0 {
		topK = 100
	}
	requireAll := strings.EqualFold(strings.TrimSpace(opts.Operator), "and")
	requiredTerms := make(map[string]struct{})
	for _, pSeq := range phraseSeqs {
		for _, pt := range pSeq {
			requiredTerms[pt] = struct{}{}
		}
	}

	engStorage, err := s.engine.Storage()
	if err != nil {
		return nil, stats, err
	}
	snap, err := engStorage.NewSnapshot(ctx)
	if err != nil {
		return nil, stats, err
	}
	defer snap.Close()

	docCountI64, totalTokensI64 := readFullTextCorpusStats(ctx, snap, s.colID, spec.ID)
	if docCountI64 <= 0 {
		return nil, stats, nil
	}
	N := float64(docCountI64)
	avgdl := float64(totalTokensI64) / N
	if avgdl < 1.0 {
		avgdl = 1.0
	}

	if opts.OnMemAlloc != nil {
		termOverhead := int64(len(terms)) * 256
		var memEst int64
		if int64(topK) > (math.MaxInt64-termOverhead)/64 {
			memEst = math.MaxInt64
		} else {
			memEst = int64(topK)*64 + termOverhead
		}
		if err := opts.OnMemAlloc(memEst); err != nil {
			return nil, stats, err
		}
	}

	type termIDF struct {
		term string
		idf  float64
		ub   float64
		df   int64
	}
	activeTerms := make([]termIDF, 0, len(terms))
	for _, t := range terms {
		df := readFullTextTermDF(ctx, snap, s.colID, spec.ID, t)
		if df <= 0 {
			if requireAll {
				return nil, stats, nil
			}
			if _, must := requiredTerms[t]; must {
				return nil, stats, nil
			}
			continue
		}
		idf := math.Log(1.0 + (N-float64(df)+0.5)/(float64(df)+0.5))
		if idf < 1e-9 {
			idf = 1e-9
		}
		activeTerms = append(activeTerms, termIDF{
			term: t,
			idf:  idf,
			ub:   idf * (k1 + 1.0),
			df:   df,
		})
	}
	if len(activeTerms) == 0 {
		return nil, stats, nil
	}

	topHeap := make(bm25HitMinHeap, 0, min(topK, 256))
	heap.Init(&topHeap)

	verifyPhrasesForDoc := func(docID string) (bool, error) {
		if len(phraseSeqs) == 0 {
			return true, nil
		}
		var okPhrase bool
		var decErr error
		found, vErr := snap.View(ctx, storage.EncodeDocKey(s.colID, docID), func(raw []byte) error {
			payload, _, _, err := storage.DecodeRecordEnvelopeView(raw)
			if err != nil {
				decErr = err
				return nil
			}
			okPhrase = documentMatchesFullTextPhrases(payload, spec, phraseSeqs)
			return nil
		})
		if vErr != nil {
			return false, vErr
		}
		if decErr != nil || !found {
			return false, nil
		}
		return okPhrase, nil
	}

	considerHit := func(docID string, score float64) error {
		if score < opts.MinScore {
			return nil
		}
		if len(topHeap) >= topK {
			worst := topHeap[0]
			if score < worst.Score || (score == worst.Score && docID >= worst.DocID) {
				return nil
			}
		}
		if len(phraseSeqs) > 0 {
			okP, pErr := verifyPhrasesForDoc(docID)
			if pErr != nil {
				return pErr
			}
			if !okP {
				return nil
			}
		}
		if len(topHeap) < topK {
			heap.Push(&topHeap, TextSearchHit{DocID: docID, Score: score})
		} else {
			topHeap[0] = TextSearchHit{DocID: docID, Score: score}
			heap.Fix(&topHeap, 0)
		}
		return nil
	}

	// Fast path 1: Highly selective B-Tree pre-filter (CandidateIDs provided) -> direct point lookups in NSFullText!
	if opts.CandidateIDs != nil {
		candIDs := make([]string, 0, len(opts.CandidateIDs))
		for id := range opts.CandidateIDs {
			candIDs = append(candIDs, id)
		}
		sort.Strings(candIDs)
		for idx, docID := range candIDs {
			if idx&127 == 0 && ctx.Err() != nil {
				return nil, stats, ctx.Err()
			}
			var score float64
			matchedTerms := 0
			missingReq := false
			for _, ti := range activeTerms {
				pKey := encodeFullTextPostingKey(s.colID, spec.ID, ti.term, docID)
				stats.ScannedPostings++
				var tf, dl float64
				found, vErr := snap.View(ctx, pKey, func(val []byte) error {
					sTF, normB, okDec := decodeFullTextPostingValue(val)
					if okDec {
						tf = float64(sTF) / ftTFScale
						dl = decodeDocLenNormByte(normB)
					}
					return nil
				})
				if vErr != nil {
					return nil, stats, vErr
				}
				if !found || tf <= 0 {
					if requireAll {
						missingReq = true
						break
					}
					if _, must := requiredTerms[ti.term]; must {
						missingReq = true
						break
					}
					continue
				}
				matchedTerms++
				denom := tf + k1*(1.0-b+b*(dl/avgdl))
				score += ti.idf * ((tf * (k1 + 1.0)) / denom)
			}
			if missingReq || matchedTerms == 0 {
				continue
			}
			if err := considerHit(docID, score); err != nil {
				return nil, stats, err
			}
		}
		return drainBM25HeapDesc(&topHeap), stats, nil
	}

	// Fast path 2: WAND (Weak AND) Top-K iterator execution with Prefix Bloom Filters on NSFullText (0x06)!
	cursors := make([]*wandTermCursor, 0, len(activeTerms))
	defer func() {
		for _, c := range cursors {
			if c.it != nil {
				_ = c.it.Close()
			}
		}
	}()

	for _, ti := range activeTerms {
		prefix := encodeFullTextPostingPrefix(s.colID, spec.ID, ti.term)
		upper := storage.PrefixUpperBound(prefix)
		it, itErr := snap.NewIter(ctx, storage.IterOptions{
			LowerBound:      prefix,
			UpperBound:      upper,
			UsePrefixFilter: true,
		})
		if itErr != nil {
			return nil, stats, itErr
		}
		cur := &wandTermCursor{
			term:      ti.term,
			prefix:    prefix,
			prefixLen: len(prefix),
			it:        it,
			idf:       ti.idf,
			upperBnd:  ti.ub,
		}
		if it.SeekPrefixGE(prefix) {
			cur.advanceFromIter()
		} else {
			cur.exhausted = true
		}
		if cur.exhausted {
			_ = it.Close()
			cur.it = nil
			if requireAll {
				return nil, stats, nil
			}
			if _, must := requiredTerms[ti.term]; must {
				return nil, stats, nil
			}
			continue
		}
		cursors = append(cursors, cur)
	}

	steps := 0
	for len(cursors) > 0 {
		steps++
		if steps&255 == 0 && ctx.Err() != nil {
			return nil, stats, ctx.Err()
		}

		// Sort active cursors by curDocID ascending (len(cursors) <= 32 -> insertion sort, 0 allocations).
		for i := 1; i < len(cursors); i++ {
			keyCur := cursors[i]
			j := i - 1
			for j >= 0 && cursors[j].curDocID > keyCur.curDocID {
				cursors[j+1] = cursors[j]
				j--
			}
			cursors[j+1] = keyCur
		}

		threshold := opts.MinScore
		if len(topHeap) >= topK && topHeap[0].Score > threshold {
			threshold = topHeap[0].Score
		}

		if requireAll {
			// Strict conjunctive AND mode: align all cursors to cursors[len-1].curDocID!
			maxDocID := cursors[len(cursors)-1].curDocID
			if cursors[0].curDocID == maxDocID {
				stats.ScannedPostings += len(cursors)
				var score float64
				for _, c := range cursors {
					denom := c.curTF + k1*(1.0-b+b*(c.curDocLen/avgdl))
					score += c.idf * ((c.curTF * (k1 + 1.0)) / denom)
					c.next()
				}
				if err := considerHit(maxDocID, score); err != nil {
					return nil, stats, err
				}
			} else {
				for _, c := range cursors {
					if c.curDocID < maxDocID {
						c.seekGE(maxDocID)
					}
				}
			}
			for _, c := range cursors {
				if c.exhausted {
					return drainBM25HeapDesc(&topHeap), stats, nil
				}
			}
			continue
		}

		// WAND pivot selection: find smallest pivotIdx where sum_{0..pivotIdx} UB >= threshold.
		var ubSum float64
		pivotIdx := -1
		for i, c := range cursors {
			ubSum += c.upperBnd
			if ubSum >= threshold && threshold > 0 {
				pivotIdx = i
				break
			}
		}
		if threshold <= 0 {
			pivotIdx = 0
		}
		if pivotIdx < 0 {
			// Even summing all remaining upper bounds cannot beat current Top-K threshold -> terminate early!
			break
		}

		pivotDocID := cursors[pivotIdx].curDocID
		if cursors[0].curDocID == pivotDocID {
			// All cursors aligned at pivotDocID -> evaluate exact BM25 score!
			var score float64
			matchedReq := 0
			j := 0
			for j < len(cursors) && cursors[j].curDocID == pivotDocID {
				c := cursors[j]
				stats.ScannedPostings++
				denom := c.curTF + k1*(1.0-b+b*(c.curDocLen/avgdl))
				score += c.idf * ((c.curTF * (k1 + 1.0)) / denom)
				if _, must := requiredTerms[c.term]; must {
					matchedReq++
				}
				c.next()
				j++
			}
			if matchedReq == len(requiredTerms) {
				if err := considerHit(pivotDocID, score); err != nil {
					return nil, stats, err
				}
			}
		} else {
			// Advance preceding cursors directly to pivotDocID (skipping non-competitive postings in O(log N)!).
			for i := 0; i < pivotIdx; i++ {
				if cursors[i].curDocID < pivotDocID {
					cursors[i].seekGE(pivotDocID)
				}
			}
		}

		// Compact exhausted cursors; if any phrase-required term is exhausted, no further doc can match phrases.
		alive := cursors[:0]
		abortRequired := false
		for _, c := range cursors {
			if c.exhausted {
				if c.it != nil {
					_ = c.it.Close()
					c.it = nil
				}
				if _, must := requiredTerms[c.term]; must {
					abortRequired = true
				}
				continue
			}
			alive = append(alive, c)
		}
		cursors = alive
		if abortRequired {
			break
		}
	}

	return drainBM25HeapDesc(&topHeap), stats, nil
}

func drainBM25HeapDesc(h *bm25HitMinHeap) []TextSearchHit {
	n := h.Len()
	if n == 0 {
		return nil
	}
	out := make([]TextSearchHit, n)
	for i := n - 1; i >= 0; i-- {
		out[i] = heap.Pop(h).(TextSearchHit)
	}
	return out
}
