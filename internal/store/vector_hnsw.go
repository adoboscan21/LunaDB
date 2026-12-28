package store

import (
	"bytes"
	"container/heap"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"runtime"
	"sort"
	"strings"

	"lunadb/internal/storage"
)

const maxHNSWLayer = 16

type vecGraphMeta struct {
	entryNodeID uint64
	maxLevel    uint8
	nextNodeID  uint64
	activeCount uint64
}

func encodeVecMetaKey(colID, idxID uint32) []byte {
	k := make([]byte, 10)
	k[0] = storage.NSVector
	binary.BigEndian.PutUint32(k[1:5], colID)
	binary.BigEndian.PutUint32(k[5:9], idxID)
	k[9] = 'm'
	return k
}

func encodeVecMetaValue(m vecGraphMeta) []byte {
	b := make([]byte, 25)
	binary.BigEndian.PutUint64(b[0:8], m.entryNodeID)
	b[8] = m.maxLevel
	binary.BigEndian.PutUint64(b[9:17], m.nextNodeID)
	binary.BigEndian.PutUint64(b[17:25], m.activeCount)
	return b
}

func decodeVecMetaValue(b []byte) (vecGraphMeta, bool) {
	if len(b) < 25 {
		return vecGraphMeta{nextNodeID: 1}, false
	}
	m := vecGraphMeta{
		entryNodeID: binary.BigEndian.Uint64(b[0:8]),
		maxLevel:    b[8],
		nextNodeID:  binary.BigEndian.Uint64(b[9:17]),
		activeCount: binary.BigEndian.Uint64(b[17:25]),
	}
	if m.nextNodeID == 0 {
		m.nextNodeID = 1
	}
	return m, true
}

func encodeVecDocMapKey(colID, idxID uint32, docID string) []byte {
	k := make([]byte, 10+len(docID))
	k[0] = storage.NSVector
	binary.BigEndian.PutUint32(k[1:5], colID)
	binary.BigEndian.PutUint32(k[5:9], idxID)
	k[9] = 'd'
	copy(k[10:], docID)
	return k
}

func encodeVecDocMapKeyInto(buf *[272]byte, colID, idxID uint32, docID string) []byte {
	if 10+len(docID) > len(buf) {
		return encodeVecDocMapKey(colID, idxID, docID)
	}
	buf[0] = storage.NSVector
	binary.BigEndian.PutUint32(buf[1:5], colID)
	binary.BigEndian.PutUint32(buf[5:9], idxID)
	buf[9] = 'd'
	copy(buf[10:], docID)
	return buf[:10+len(docID)]
}

func encodeVecDocMapVal(nodeID uint64, maxLayer uint8) []byte {
	b := make([]byte, 9)
	binary.BigEndian.PutUint64(b[0:8], nodeID)
	b[8] = maxLayer
	return b
}

func decodeVecDocMapVal(b []byte) (nodeID uint64, maxLayer uint8, ok bool) {
	if len(b) < 9 {
		return 0, 0, false
	}
	return binary.BigEndian.Uint64(b[0:8]), b[8], true
}

func encodeVecNodeKeyInto(buf *[18]byte, colID, idxID uint32, tag byte, nodeID uint64) []byte {
	buf[0] = storage.NSVector
	binary.BigEndian.PutUint32(buf[1:5], colID)
	binary.BigEndian.PutUint32(buf[5:9], idxID)
	buf[9] = tag
	binary.BigEndian.PutUint64(buf[10:18], nodeID)
	return buf[:]
}

func encodeVecNodeKeyOwned(colID, idxID uint32, tag byte, nodeID uint64) []byte {
	var buf [18]byte
	encodeVecNodeKeyInto(&buf, colID, idxID, tag, nodeID)
	out := make([]byte, 18)
	copy(out, buf[:])
	return out
}

func encodeVecGraphKeyInto(buf *[19]byte, colID, idxID uint32, layer uint8, nodeID uint64) []byte {
	buf[0] = storage.NSVector
	binary.BigEndian.PutUint32(buf[1:5], colID)
	binary.BigEndian.PutUint32(buf[5:9], idxID)
	buf[9] = 'g'
	buf[10] = layer
	binary.BigEndian.PutUint64(buf[11:19], nodeID)
	return buf[:]
}

func encodeVecGraphKeyOwned(colID, idxID uint32, layer uint8, nodeID uint64) []byte {
	var buf [19]byte
	encodeVecGraphKeyInto(&buf, colID, idxID, layer, nodeID)
	out := make([]byte, 19)
	copy(out, buf[:])
	return out
}

func encodeVecReverseVal(tombstone bool, docID string) []byte {
	out := make([]byte, 1+len(docID))
	if tombstone {
		out[0] = 1
	}
	copy(out[1:], docID)
	return out
}

func decodeVecReverseVal(raw []byte) (tombstone bool, docID string, ok bool) {
	if len(raw) < 2 {
		return false, "", false
	}
	return raw[0] != 0, string(raw[1:]), true
}

func encodeVecNeighbors(neighbors []uint64) []byte {
	out := make([]byte, 2+len(neighbors)*8)
	binary.LittleEndian.PutUint16(out[0:2], uint16(len(neighbors)))
	for i, id := range neighbors {
		binary.LittleEndian.PutUint64(out[2+i*8:2+(i+1)*8], id)
	}
	return out
}

func decodeVecNeighborsInto(dst []uint64, raw []byte) []uint64 {
	dst = dst[:0]
	if len(raw) < 2 {
		return dst
	}
	deg := int(binary.LittleEndian.Uint16(raw[0:2]))
	maxPossible := (len(raw) - 2) / 8
	if deg > maxPossible {
		deg = maxPossible
	}
	for i := 0; i < deg; i++ {
		dst = append(dst, binary.LittleEndian.Uint64(raw[2+i*8:2+(i+1)*8]))
	}
	return dst
}

// deterministicHNSWLevel samples an exponential HNSW node layer using SplitMix64 on (colID, idxID, nodeID).
func deterministicHNSWLevel(colID, idxID uint32, nodeID uint64, m int) uint8 {
	if m < 4 {
		m = DefaultHNSWM
	}
	z := (uint64(colID)<<32 | uint64(idxID)) ^ (nodeID * 0x9E3779B97F4A7C15)
	z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
	z = (z ^ (z >> 27)) * 0x94D049BB133111EB
	z = z ^ (z >> 31)
	u := float64(z>>11) * (1.0 / float64(uint64(1)<<53))
	if u < 1e-9 {
		u = 1e-9
	}
	ml := 1.0 / math.Log(float64(m))
	lvl := int(-math.Log(u) * ml)
	if lvl < 0 {
		lvl = 0
	}
	if lvl > maxHNSWLayer {
		lvl = maxHNSWLayer
	}
	return uint8(lvl)
}

// vecViewSource abstracts zero-copy View reads across either StorageEngine+overlay (writes) or Snapshot (reads).
type vecViewSource interface {
	View(ctx context.Context, key []byte, fn func(val []byte) error) (bool, error)
}

const (
	maxVecOverlayReadCache    = 4096 // < 1.8 MiB bounded hot key cache per write batch
	maxVecOverlayReadValueLen = 512  // caches 'm', 'g' adjacency lists, and SQ8 'q' vectors without caching large 'r' float32 blobs
	maxVecOverlayDecodedCache = 2048 // < 3.1 MiB bounded decoded float32 cache per write batch
)

type vecNodeCacheKey struct {
	idxID  uint32
	nodeID uint64
}

// vecBatchOverlay overlays uncommitted NSVector writes in a single TrackedBatch over committed StorageEngine state.
type vecBatchOverlay struct {
	base     storage.StorageEngine
	tb       *TrackedBatch
	writes   map[string][]byte // nil slice means deleted in this batch
	reads    map[string][]byte // nil slice means confirmed absent in base
	vecCache map[vecNodeCacheKey][]float32
}

func newVecBatchOverlay(base storage.StorageEngine, tb *TrackedBatch) *vecBatchOverlay {
	return &vecBatchOverlay{
		base:     base,
		tb:       tb,
		writes:   make(map[string][]byte, 64),
		reads:    make(map[string][]byte, 256),
		vecCache: make(map[vecNodeCacheKey][]float32, 256),
	}
}

func (o *vecBatchOverlay) View(ctx context.Context, key []byte, fn func(val []byte) error) (bool, error) {
	if val, hit := o.writes[string(key)]; hit {
		if val == nil {
			return false, nil
		}
		return true, fn(val)
	}
	var engCache *vecPageCache
	if o.tb != nil && o.tb.engine != nil {
		engCache = o.tb.engine.vecCache
	}
	if engCache != nil {
		if hit, err := engCache.View(key, ^uint64(0), fn); hit {
			return true, err
		}
	}
	if val, hit := o.reads[string(key)]; hit {
		if val == nil {
			return false, nil
		}
		return true, fn(val)
	}
	cacheable := len(key) <= 24
	engCacheable := false
	var genBefore uint64
	if engCache != nil && isCacheableVecTag(key) && key[9] != 'r' && engCache.InFlightWrites() == 0 {
		engCacheable = true
		genBefore = engCache.ShardGen(key)
	}
	var cachedCopy []byte
	var fnErr error
	found, err := o.base.View(ctx, key, func(val []byte) error {
		maxLen := maxVecOverlayReadValueLen
		if engCacheable {
			if tagMax := maxVecValBytesForTag(key[9]); tagMax > maxLen {
				maxLen = tagMax
			}
		}
		if (cacheable || engCacheable) && len(val) <= maxLen {
			cachedCopy = make([]byte, len(val))
			copy(cachedCopy, val)
		} else {
			cacheable = false
			engCacheable = false
		}
		fnErr = fn(val)
		return nil
	})
	if err != nil {
		return false, err
	}
	if found && engCacheable && cachedCopy != nil && engCache.InFlightWrites() == 0 {
		engCache.PutIfGen(string(key), cachedCopy, o.tb.engine.nextSeq.Load(), genBefore)
	} else if cacheable && len(cachedCopy) <= maxVecOverlayReadValueLen {
		if len(o.reads) >= maxVecOverlayReadCache {
			clear(o.reads)
		}
		if !found {
			o.reads[string(key)] = nil
		} else {
			o.reads[string(key)] = cachedCopy
		}
	}
	if !found {
		return false, nil
	}
	return true, fnErr
}

func (o *vecBatchOverlay) Set(key, val []byte) error {
	valCopy := val
	if valCopy == nil {
		valCopy = []byte{}
	}
	delete(o.reads, string(key))
	o.writes[string(key)] = valCopy
	return o.tb.Set(key, valCopy)
}

func (o *vecBatchOverlay) Delete(key []byte) error {
	delete(o.reads, string(key))
	o.writes[string(key)] = nil
	return o.tb.Delete(key)
}

func (o *vecBatchOverlay) putDecodedVec(idxID uint32, nodeID uint64, vec []float32) {
	if len(o.vecCache) >= maxVecOverlayDecodedCache {
		clear(o.vecCache)
	}
	o.vecCache[vecNodeCacheKey{idxID: idxID, nodeID: nodeID}] = vec
}

func (o *vecBatchOverlay) loadDecodedVec(ctx context.Context, colID, idxID uint32, nodeID uint64, dims int, quant string) ([]float32, bool, error) {
	ck := vecNodeCacheKey{idxID: idxID, nodeID: nodeID}
	if v, ok := o.vecCache[ck]; ok {
		return v, true, nil
	}
	var qKey [18]byte
	buf := make([]float32, dims)
	okDec := false
	found, err := o.View(ctx, encodeVecNodeKeyInto(&qKey, colID, idxID, 'q', nodeID), func(val []byte) error {
		okDec = decodeQuantizedInto(buf, val, quant)
		return nil
	})
	if err != nil || !found || !okDec {
		return nil, false, err
	}
	o.putDecodedVec(idxID, nodeID, buf)
	return buf, true, nil
}

// Heaps for HNSW layer beam search:
//   - candMinHeap: closest unexpanded candidate at root (pop smallest dist first).
//   - resMaxHeap: farthest accepted result at root (evict largest dist when len > ef).
type hnswCand struct {
	nodeID uint64
	dist   float32
}

type hnswCandMinHeap []hnswCand

func (h hnswCandMinHeap) Len() int { return len(h) }
func (h hnswCandMinHeap) Less(i, j int) bool {
	if h[i].dist != h[j].dist {
		return h[i].dist < h[j].dist
	}
	return h[i].nodeID < h[j].nodeID
}
func (h hnswCandMinHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *hnswCandMinHeap) Push(x any)   { *h = append(*h, x.(hnswCand)) }
func (h *hnswCandMinHeap) Pop() any {
	old := *h
	n := len(old)
	v := old[n-1]
	*h = old[:n-1]
	return v
}

type hnswResMaxHeap []hnswCand

func (h hnswResMaxHeap) Len() int { return len(h) }
func (h hnswResMaxHeap) Less(i, j int) bool {
	if h[i].dist != h[j].dist {
		return h[i].dist > h[j].dist
	}
	return h[i].nodeID > h[j].nodeID
}
func (h hnswResMaxHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *hnswResMaxHeap) Push(x any)   { *h = append(*h, x.(hnswCand)) }
func (h *hnswResMaxHeap) Pop() any {
	old := *h
	n := len(old)
	v := old[n-1]
	*h = old[:n-1]
	return v
}

func evalNodeDistView(
	ctx context.Context,
	src vecViewSource,
	colID, idxID uint32,
	nodeID uint64,
	pq preparedQueryVec,
	metric, quant string,
) (float32, bool, error) {
	var qKey [18]byte
	var d float32
	found, err := src.View(ctx, encodeVecNodeKeyInto(&qKey, colID, idxID, 'q', nodeID), func(val []byte) error {
		d = evalTraversalDist(pq, val, metric, quant)
		return nil
	})
	if err != nil || !found {
		return math.MaxFloat32, false, err
	}
	return d, true, nil
}

func readNeighborsView(
	ctx context.Context,
	src vecViewSource,
	colID, idxID uint32,
	layer uint8,
	nodeID uint64,
	dst []uint64,
) ([]uint64, bool, error) {
	var gKey [19]byte
	dst = dst[:0]
	found, err := src.View(ctx, encodeVecGraphKeyInto(&gKey, colID, idxID, layer, nodeID), func(val []byte) error {
		dst = decodeVecNeighborsInto(dst, val)
		return nil
	})
	return dst, found, err
}

// greedySearchUpperLayer descends a single upper layer (ef = 1) to find the closest entry point for the next layer.
func greedySearchUpperLayer(
	ctx context.Context,
	src vecViewSource,
	colID, idxID uint32,
	entryID uint64,
	entryDist float32,
	layer uint8,
	pq preparedQueryVec,
	metric, quant string,
	visited *int,
) (uint64, float32, error) {
	currID := entryID
	currDist := entryDist
	var nbBuf [128]uint64
	neighbors := nbBuf[:0]

	for {
		changed := false
		var err error
		neighbors, _, err = readNeighborsView(ctx, src, colID, idxID, layer, currID, neighbors)
		if err != nil {
			return currID, currDist, err
		}
		for _, nb := range neighbors {
			if visited != nil {
				*visited++
			}
			d, ok, dErr := evalNodeDistView(ctx, src, colID, idxID, nb, pq, metric, quant)
			if dErr != nil {
				return currID, currDist, dErr
			}
			if ok && d < currDist {
				currDist = d
				currID = nb
				changed = true
			}
		}
		if !changed {
			return currID, currDist, nil
		}
	}
}

// searchLayerBeam performs HNSW beam search on `layer` with beam width `ef`, optionally filtering which nodes enter `results`.
func searchLayerBeam(
	ctx context.Context,
	src vecViewSource,
	colID, idxID uint32,
	entryID uint64,
	entryDist float32,
	layer uint8,
	ef int,
	pq preparedQueryVec,
	metric, quant string,
	acceptFn func(nodeID uint64) (bool, error),
	visitedCount *int,
) ([]hnswCand, error) {
	if ef < 1 {
		ef = 1
	}
	visited := make(map[uint64]struct{}, ef*4)
	visited[entryID] = struct{}{}
	if visitedCount != nil {
		*visitedCount++
	}

	cands := make(hnswCandMinHeap, 0, ef*2)
	results := make(hnswResMaxHeap, 0, ef+1)
	navBeam := make(hnswResMaxHeap, 0, ef+1)

	heap.Push(&cands, hnswCand{nodeID: entryID, dist: entryDist})
	heap.Push(&navBeam, hnswCand{nodeID: entryID, dist: entryDist})
	if acceptFn == nil {
		heap.Push(&results, hnswCand{nodeID: entryID, dist: entryDist})
	} else {
		ok, aErr := acceptFn(entryID)
		if aErr != nil {
			return nil, aErr
		}
		if ok {
			heap.Push(&results, hnswCand{nodeID: entryID, dist: entryDist})
		}
	}

	var nbBuf [128]uint64
	neighbors := nbBuf[:0]
	steps := 0

	for len(cands) > 0 {
		steps++
		if steps&127 == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		closest := heap.Pop(&cands).(hnswCand)
		// Termination bound uses navBeam (unfiltered beam) when acceptFn != nil so filtered search does not stop prematurely!
		boundHeap := &results
		if acceptFn != nil {
			boundHeap = &navBeam
		}
		if len(*boundHeap) >= ef && closest.dist > (*boundHeap)[0].dist {
			break
		}

		var err error
		neighbors, _, err = readNeighborsView(ctx, src, colID, idxID, layer, closest.nodeID, neighbors)
		if err != nil {
			return nil, err
		}
		for _, nb := range neighbors {
			if _, seen := visited[nb]; seen {
				continue
			}
			visited[nb] = struct{}{}
			if visitedCount != nil {
				*visitedCount++
			}
			d, okVec, dErr := evalNodeDistView(ctx, src, colID, idxID, nb, pq, metric, quant)
			if dErr != nil {
				return nil, dErr
			}
			if !okVec {
				continue
			}

			explore := len(*boundHeap) < ef || d < (*boundHeap)[0].dist
			if explore {
				heap.Push(&cands, hnswCand{nodeID: nb, dist: d})
				if acceptFn != nil {
					if len(navBeam) < ef {
						heap.Push(&navBeam, hnswCand{nodeID: nb, dist: d})
					} else if d < navBeam[0].dist {
						navBeam[0] = hnswCand{nodeID: nb, dist: d}
						heap.Fix(&navBeam, 0)
					}
				}
			}

			if acceptFn == nil {
				if len(results) < ef {
					heap.Push(&results, hnswCand{nodeID: nb, dist: d})
				} else if d < results[0].dist {
					results[0] = hnswCand{nodeID: nb, dist: d}
					heap.Fix(&results, 0)
				}
			} else if len(results) < ef || d < results[0].dist {
				okAcc, aErr := acceptFn(nb)
				if aErr != nil {
					return nil, aErr
				}
				if okAcc {
					if len(results) < ef {
						heap.Push(&results, hnswCand{nodeID: nb, dist: d})
					} else if d < results[0].dist {
						results[0] = hnswCand{nodeID: nb, dist: d}
						heap.Fix(&results, 0)
					}
				}
			}
		}
	}

	out := make([]hnswCand, len(results))
	for i := len(results) - 1; i >= 0; i-- {
		out[i] = heap.Pop(&results).(hnswCand)
	}
	return out, nil
}

// interVecDiversityDist computes symmetric geometric distance between two decoded vectors for Malkov & Yashunin diversity pruning.
func interVecDiversityDist(a, b []float32, metric string) float32 {
	d := len(a)
	if metric == VectorMetricCosine {
		var dot float32
		for i := 0; i < d; i++ {
			dot += a[i] * b[i]
		}
		v := 1.0 - dot
		if v < 0 {
			return 0
		}
		return v
	}
	// For L2 and Dot Product, squared Euclidean distance provides true triangle-inequality angular/spatial diversity!
	var sumSq float32
	for i := 0; i < d; i++ {
		df := a[i] - b[i]
		sumSq += df * df
	}
	return sumSq
}

// selectNeighborsHeuristic implements Malkov & Yashunin Algorithm 4 (diversity-preserving neighbor selection + pruned backfill).
func selectNeighborsHeuristic(
	ctx context.Context,
	ov *vecBatchOverlay,
	colID, idxID uint32,
	targetVec []float32,
	candidates []hnswCand, // sorted ascending by dist to targetVec
	maxM int,
	dims int,
	metric, quant string,
) ([]uint64, error) {
	if len(candidates) == 0 || maxM <= 0 {
		return nil, nil
	}
	if len(candidates) <= maxM {
		out := make([]uint64, 0, len(candidates))
		seen := make(map[uint64]struct{}, len(candidates))
		for _, c := range candidates {
			if _, dup := seen[c.nodeID]; !dup {
				seen[c.nodeID] = struct{}{}
				out = append(out, c.nodeID)
			}
		}
		return out, nil
	}

	selected := make([]uint64, 0, maxM)
	selectedVecs := make([][]float32, 0, maxM)
	discarded := make([]uint64, 0, len(candidates))
	seen := make(map[uint64]struct{}, len(candidates))

	for _, cand := range candidates {
		if _, dup := seen[cand.nodeID]; dup {
			continue
		}
		seen[cand.nodeID] = struct{}{}
		if len(selected) >= maxM {
			break
		}
		cVec, okV, err := ov.loadDecodedVec(ctx, colID, idxID, cand.nodeID, dims, quant)
		if err != nil {
			return nil, err
		}
		if !okV {
			continue
		}
		distToTarget := cand.dist
		if metric == VectorMetricDot {
			distToTarget = interVecDiversityDist(cVec, targetVec, VectorMetricL2)
		}
		good := true
		for _, sVec := range selectedVecs {
			if interVecDiversityDist(cVec, sVec, metric) < distToTarget {
				good = false
				break
			}
		}
		if good {
			selected = append(selected, cand.nodeID)
			selectedVecs = append(selectedVecs, cVec)
		} else {
			discarded = append(discarded, cand.nodeID)
		}
	}

	// Keep pruned connections up to maxM to guarantee dense local navigability.
	for _, dID := range discarded {
		if len(selected) >= maxM {
			break
		}
		selected = append(selected, dID)
	}
	return selected, nil
}

func readVecGraphMeta(ctx context.Context, src vecViewSource, colID, idxID uint32) (vecGraphMeta, error) {
	meta := vecGraphMeta{nextNodeID: 1}
	_, err := src.View(ctx, encodeVecMetaKey(colID, idxID), func(val []byte) error {
		if m, ok := decodeVecMetaValue(val); ok {
			meta = m
		}
		return nil
	})
	return meta, err
}

// applyVectorDocMutation updates NSVector (0x07) inside ov/tb for a single document mutation on `spec`.
// Caller MUST hold `s.vecMu.Lock()` when `spec` is a vector index and the document's vector actually changed.
func applyVectorDocMutation(
	ctx context.Context,
	ov *vecBatchOverlay,
	colID uint32,
	docID string,
	oldRaw []byte, hadOld bool,
	newRaw []byte, hasNew bool,
	spec IndexSpec,
) error {
	if spec.Vector == nil {
		return nil
	}
	var newVec []float32
	var hasNewVec bool
	if hasNew {
		var err error
		newVec, hasNewVec, err = extractVectorFromBSON(newRaw, spec)
		if err != nil {
			return err
		}
	}

	// Check whether docID currently owns a node in NSVector ('d'[docID]).
	docMapKey := encodeVecDocMapKey(colID, spec.ID, docID)
	var oldNodeID uint64
	var oldMaxLayer uint8
	var hadOldNode bool
	_, err := ov.View(ctx, docMapKey, func(val []byte) error {
		oldNodeID, oldMaxLayer, hadOldNode = decodeVecDocMapVal(val)
		return nil
	})
	if err != nil {
		return err
	}
	_ = oldRaw
	_ = hadOld

	if !hadOldNode && !hasNewVec {
		return nil
	}

	// Fast path: if doc already has a node and newVec is bit-identical to stored raw/float32 vector -> 0 HNSW mutations!
	if hadOldNode && hasNewVec {
		rawTag := byte('r')
		if spec.Vector.Quantization == VectorQuantFloat32 {
			rawTag = 'q'
		}
		var rKey [18]byte
		identical := false
		_, _ = ov.View(ctx, encodeVecNodeKeyInto(&rKey, colID, spec.ID, rawTag, oldNodeID), func(val []byte) error {
			if len(val) == len(newVec)*4 {
				same := true
				for i, fv := range newVec {
					if binary.LittleEndian.Uint32(val[i*4:(i+1)*4]) != math.Float32bits(fv) {
						same = false
						break
					}
				}
				identical = same
			}
			return nil
		})
		if identical {
			return nil
		}
	}

	meta, err := readVecGraphMeta(ctx, ov, colID, spec.ID)
	if err != nil {
		return err
	}

	// 1. Delete oldNodeID with local neighbor repair if present.
	if hadOldNode {
		if err := deleteVectorNodeInOverlay(ctx, ov, colID, spec, docID, oldNodeID, oldMaxLayer, &meta); err != nil {
			return err
		}
	}

	// 2. Insert newVec if present.
	if hasNewVec {
		if err := insertVectorNodeInOverlay(ctx, ov, colID, spec, docID, newVec, &meta); err != nil {
			return err
		}
	}

	return ov.Set(encodeVecMetaKey(colID, spec.ID), encodeVecMetaValue(meta))
}

func deleteVectorNodeInOverlay(
	ctx context.Context,
	ov *vecBatchOverlay,
	colID uint32,
	spec IndexSpec,
	docID string,
	oldNodeID uint64,
	oldMaxLayer uint8,
	meta *vecGraphMeta,
) error {
	vOpts := spec.Vector
	m := vOpts.M
	if m <= 0 {
		m = DefaultHNSWM
	}
	dims := vOpts.Dimensions
	metric := vOpts.Metric
	quant := vOpts.Quantization

	var replacementEntry uint64
	var replacementLevel uint8

	for lc := int(oldMaxLayer); lc >= 0; lc-- {
		layer := uint8(lc)
		maxM := m
		if layer == 0 {
			maxM = m * 2
		}
		neighbors, _, err := readNeighborsView(ctx, ov, colID, spec.ID, layer, oldNodeID, nil)
		if err != nil {
			return err
		}
		if err := ov.Delete(encodeVecGraphKeyOwned(colID, spec.ID, layer, oldNodeID)); err != nil {
			return err
		}

		// Filter neighbors to live vertices ('i' non-tombstoned AND 'g' present at layer) so deleted nodes are never resurrected.
		liveNeighbors := make([]uint64, 0, len(neighbors))
		liveNbLists := make(map[uint64][]uint64, len(neighbors))
		seenLive := make(map[uint64]struct{}, len(neighbors))
		for _, nb := range neighbors {
			if nb == oldNodeID || nb == 0 {
				continue
			}
			if _, dup := seenLive[nb]; dup {
				continue
			}
			if _, liveI, iErr := resolveNodeDocIDOnSnap(ctx, ov, colID, spec.ID, nb); iErr != nil {
				return iErr
			} else if !liveI {
				continue
			}
			nbList, existsG, rErr := readNeighborsView(ctx, ov, colID, spec.ID, layer, nb, nil)
			if rErr != nil {
				return rErr
			}
			if !existsG {
				continue
			}
			seenLive[nb] = struct{}{}
			liveNeighbors = append(liveNeighbors, nb)
			liveNbLists[nb] = nbList
		}

		if replacementEntry == 0 && len(liveNeighbors) > 0 {
			for _, nb := range liveNeighbors {
				if isLiveEntryCandidate(ctx, ov, colID, spec.ID, nb) {
					replacementEntry = nb
					replacementLevel = layer
					break
				}
			}
		}

		// Local neighbor repair: remove oldNodeID from each live neighbor's list and bridge live peers where capacity permits.
		for _, nb := range liveNeighbors {
			nbList := liveNbLists[nb]
			kept := make([]uint64, 0, len(nbList)+len(liveNeighbors))
			present := make(map[uint64]struct{}, len(nbList)+len(liveNeighbors))
			present[nb] = struct{}{}
			present[oldNodeID] = struct{}{}
			for _, x := range nbList {
				if x != oldNodeID && x != nb {
					if _, dup := present[x]; !dup {
						present[x] = struct{}{}
						kept = append(kept, x)
					}
				}
			}
			// Offer former live peers of oldNodeID to bridge across the removed vertex.
			for _, peer := range liveNeighbors {
				if len(kept) >= maxM {
					break
				}
				if _, dup := present[peer]; !dup {
					present[peer] = struct{}{}
					kept = append(kept, peer)
				}
			}
			if len(kept) > maxM {
				// Prune via diversity heuristic if needed
				if nbVec, okNb, _ := ov.loadDecodedVec(ctx, colID, spec.ID, nb, dims, quant); okNb {
					cands := make([]hnswCand, 0, len(kept))
					for _, cid := range kept {
						if cVec, okC, _ := ov.loadDecodedVec(ctx, colID, spec.ID, cid, dims, quant); okC {
							cands = append(cands, hnswCand{nodeID: cid, dist: evalExactFloat32Dist(nbVec, cVec, metric)})
						}
					}
					sort.Slice(cands, func(i, j int) bool { return cands[i].dist < cands[j].dist })
					if sel, sErr := selectNeighborsHeuristic(ctx, ov, colID, spec.ID, nbVec, cands, maxM, dims, metric, quant); sErr == nil {
						kept = sel
					} else {
						kept = kept[:maxM]
					}
				} else {
					kept = kept[:maxM]
				}
			}
			if err := ov.Set(encodeVecGraphKeyOwned(colID, spec.ID, layer, nb), encodeVecNeighbors(kept)); err != nil {
				return err
			}
		}
	}

	delete(ov.vecCache, vecNodeCacheKey{idxID: spec.ID, nodeID: oldNodeID})
	if err := ov.Delete(encodeVecDocMapKey(colID, spec.ID, docID)); err != nil {
		return err
	}
	if err := ov.Delete(encodeVecNodeKeyOwned(colID, spec.ID, 'i', oldNodeID)); err != nil {
		return err
	}
	if err := ov.Delete(encodeVecNodeKeyOwned(colID, spec.ID, 'q', oldNodeID)); err != nil {
		return err
	}
	if quant != VectorQuantFloat32 {
		if err := ov.Delete(encodeVecNodeKeyOwned(colID, spec.ID, 'r', oldNodeID)); err != nil {
			return err
		}
	}

	if meta.activeCount > 0 {
		meta.activeCount--
	}
	if meta.activeCount == 0 {
		meta.entryNodeID = 0
		meta.maxLevel = 0
		return nil
	}
	if meta.entryNodeID == oldNodeID {
		if nodeID, lvl, found := findFallbackEntryNode(ctx, ov, colID, spec.ID, meta.maxLevel, oldNodeID); found {
			meta.entryNodeID = nodeID
			meta.maxLevel = lvl
		} else if replacementEntry != 0 {
			meta.entryNodeID = replacementEntry
			meta.maxLevel = replacementLevel
		} else {
			meta.entryNodeID = 0
			meta.maxLevel = 0
		}
	}
	return nil
}

func isLiveEntryCandidate(ctx context.Context, ov *vecBatchOverlay, colID, idxID uint32, nid uint64) bool {
	if nid == 0 {
		return false
	}
	if _, liveI, iErr := resolveNodeDocIDOnSnap(ctx, ov, colID, idxID, nid); iErr != nil || !liveI {
		return false
	}
	var qKey [18]byte
	foundQ, qErr := ov.View(ctx, encodeVecNodeKeyInto(&qKey, colID, idxID, 'q', nid), func([]byte) error {
		return nil
	})
	return qErr == nil && foundQ
}

func findFallbackEntryNode(
	ctx context.Context,
	ov *vecBatchOverlay,
	colID, idxID uint32,
	fromMaxLevel uint8,
	excludeNodeID uint64,
) (uint64, uint8, bool) {
	// Scan from highest layer down to 0 for the first live graph key '[0x07][colID][idxID][g][lvl][nodeID]'
	// that also has a live 'q' vector and non-tombstoned 'i' reverse entry.
	for lc := int(fromMaxLevel); lc >= 0; lc-- {
		lvl := uint8(lc)
		prefix := make([]byte, 11)
		prefix[0] = storage.NSVector
		binary.BigEndian.PutUint32(prefix[1:5], colID)
		binary.BigEndian.PutUint32(prefix[5:9], idxID)
		prefix[9] = 'g'
		prefix[10] = lvl

		// Check uncommitted overlay writes at this layer first.
		var bestOverlay uint64
		for kStr, val := range ov.writes {
			if val == nil || len(kStr) != 19 {
				continue
			}
			kb := []byte(kStr)
			if bytes.HasPrefix(kb, prefix) {
				nid := binary.BigEndian.Uint64(kb[11:19])
				if nid != 0 && nid != excludeNodeID && (bestOverlay == 0 || nid < bestOverlay) && isLiveEntryCandidate(ctx, ov, colID, idxID, nid) {
					bestOverlay = nid
				}
			}
		}
		if bestOverlay != 0 {
			return bestOverlay, lvl, true
		}

		// Otherwise check committed Pebble keys at this layer via bounded iterator First().
		it, err := ov.base.NewIter(ctx, storage.IterOptions{
			LowerBound: prefix,
			UpperBound: storage.PrefixUpperBound(prefix),
		})
		if err != nil {
			continue
		}
		for ok := it.First(); ok && it.Valid(); ok = it.Next() {
			k := it.Key()
			if len(k) != 19 || !bytes.HasPrefix(k, prefix) {
				break
			}
			if val, overridden := ov.writes[string(k)]; overridden && val == nil {
				continue // Deleted in current batch
			}
			nid := binary.BigEndian.Uint64(k[11:19])
			if nid != 0 && nid != excludeNodeID && isLiveEntryCandidate(ctx, ov, colID, idxID, nid) {
				_ = it.Close()
				return nid, lvl, true
			}
		}
		_ = it.Close()
	}
	return 0, 0, false
}

func insertVectorNodeInOverlay(
	ctx context.Context,
	ov *vecBatchOverlay,
	colID uint32,
	spec IndexSpec,
	docID string,
	newVec []float32,
	meta *vecGraphMeta,
) error {
	vOpts := spec.Vector
	m := vOpts.M
	if m <= 0 {
		m = DefaultHNSWM
	}
	efCons := vOpts.EfConstruction
	if efCons <= 0 {
		efCons = DefaultHNSWEfConstruct
	}
	dims := vOpts.Dimensions
	metric := vOpts.Metric
	quant := vOpts.Quantization

	if meta.nextNodeID == 0 {
		meta.nextNodeID = 1
	}
	newNodeID := meta.nextNodeID
	meta.nextNodeID++
	nodeLevel := deterministicHNSWLevel(colID, spec.ID, newNodeID, m)

	// Persist doc <-> node mappings and quantized + optional raw float32 vectors first so overlay View sees them.
	if err := ov.Set(encodeVecDocMapKey(colID, spec.ID, docID), encodeVecDocMapVal(newNodeID, nodeLevel)); err != nil {
		return err
	}
	if err := ov.Set(encodeVecNodeKeyOwned(colID, spec.ID, 'i', newNodeID), encodeVecReverseVal(false, docID)); err != nil {
		return err
	}
	if err := ov.Set(encodeVecNodeKeyOwned(colID, spec.ID, 'q', newNodeID), encodeQuantizedVector(newVec, quant)); err != nil {
		return err
	}
	if quant != VectorQuantFloat32 {
		if err := ov.Set(encodeVecNodeKeyOwned(colID, spec.ID, 'r', newNodeID), encodeFloat32Bytes(newVec)); err != nil {
			return err
		}
	}

	// First active node in graph -> initialize empty adjacency lists on 0..nodeLevel and set entry point!
	if meta.activeCount == 0 || meta.entryNodeID == 0 {
		for lc := uint8(0); lc <= nodeLevel; lc++ {
			if err := ov.Set(encodeVecGraphKeyOwned(colID, spec.ID, lc, newNodeID), encodeVecNeighbors(nil)); err != nil {
				return err
			}
		}
		meta.entryNodeID = newNodeID
		meta.maxLevel = nodeLevel
		meta.activeCount = 1
		return nil
	}

	pqNew := newPreparedQueryVec(newVec)
	currID := meta.entryNodeID
	currDist, okEntry, err := evalNodeDistView(ctx, ov, colID, spec.ID, currID, pqNew, metric, quant)
	if err != nil {
		return err
	}
	if !okEntry {
		for lc := uint8(0); lc <= nodeLevel; lc++ {
			if sErr := ov.Set(encodeVecGraphKeyOwned(colID, spec.ID, lc, newNodeID), encodeVecNeighbors(nil)); sErr != nil {
				return sErr
			}
		}
		meta.entryNodeID = newNodeID
		meta.maxLevel = nodeLevel
		meta.activeCount++
		return nil
	}

	// Phase 1: Greedy 1-NN descent on layers above nodeLevel (maxLevel .. nodeLevel+1).
	for lc := int(meta.maxLevel); lc > int(nodeLevel); lc-- {
		currID, currDist, err = greedySearchUpperLayer(ctx, ov, colID, spec.ID, currID, currDist, uint8(lc), pqNew, metric, quant, nil)
		if err != nil {
			return err
		}
	}

	// Initialize empty neighbor lists for any new upper layers above current meta.maxLevel.
	for lc := int(nodeLevel); lc > int(meta.maxLevel); lc-- {
		if sErr := ov.Set(encodeVecGraphKeyOwned(colID, spec.ID, uint8(lc), newNodeID), encodeVecNeighbors(nil)); sErr != nil {
			return sErr
		}
	}

	// Phase 2: Beam search + bidirectional diversity-pruned linking on layers min(meta.maxLevel, nodeLevel) .. 0.
	ov.putDecodedVec(spec.ID, newNodeID, newVec)

	topShared := int(meta.maxLevel)
	if int(nodeLevel) < topShared {
		topShared = int(nodeLevel)
	}
	for lc := topShared; lc >= 0; lc-- {
		layer := uint8(lc)
		maxM := m
		if layer == 0 {
			maxM = m * 2
		}
		beamCands, bErr := searchLayerBeam(ctx, ov, colID, spec.ID, currID, currDist, layer, efCons, pqNew, metric, quant, nil, nil)
		if bErr != nil {
			return bErr
		}
		if len(beamCands) > 0 {
			currID = beamCands[0].nodeID
			currDist = beamCands[0].dist
		}
		filtered := beamCands[:0]
		for _, c := range beamCands {
			if c.nodeID != newNodeID {
				filtered = append(filtered, c)
			}
		}
		// Malkov & Yashunin Algorithm 1 line 11: outgoing edges for newly inserted node use M (not M_max0);
		// maxM (2*M at layer 0) is the degree ceiling before an existing node triggers reverse-edge shrinking.
		neighbors, sErr := selectNeighborsHeuristic(ctx, ov, colID, spec.ID, newVec, filtered, m, dims, metric, quant)
		if sErr != nil {
			return sErr
		}
		if err := ov.Set(encodeVecGraphKeyOwned(colID, spec.ID, layer, newNodeID), encodeVecNeighbors(neighbors)); err != nil {
			return err
		}

		// Connect bidirectional reverse edges nb -> newNodeID, shrinking with diversity heuristic if degree exceeds maxM.
		for _, nb := range neighbors {
			nbList, nbExists, rErr := readNeighborsView(ctx, ov, colID, spec.ID, layer, nb, nil)
			if rErr != nil {
				return rErr
			}
			if !nbExists {
				continue
			}
			already := false
			for _, x := range nbList {
				if x == newNodeID {
					already = true
					break
				}
			}
			if already {
				continue
			}
			nbList = append(nbList, newNodeID)
			if len(nbList) > maxM {
				if nbVec, okNb, _ := ov.loadDecodedVec(ctx, colID, spec.ID, nb, dims, quant); okNb {
					nbCands := make([]hnswCand, 0, len(nbList))
					for _, cid := range nbList {
						if cVec, okC, _ := ov.loadDecodedVec(ctx, colID, spec.ID, cid, dims, quant); okC {
							nbCands = append(nbCands, hnswCand{nodeID: cid, dist: evalExactFloat32Dist(nbVec, cVec, metric)})
						}
					}
					sort.Slice(nbCands, func(i, j int) bool { return nbCands[i].dist < nbCands[j].dist })
					if shrunk, hErr := selectNeighborsHeuristic(ctx, ov, colID, spec.ID, nbVec, nbCands, maxM, dims, metric, quant); hErr == nil {
						nbList = shrunk
					} else {
						nbList = nbList[:maxM]
					}
				} else {
					nbList = nbList[:maxM]
				}
			}
			if err := ov.Set(encodeVecGraphKeyOwned(colID, spec.ID, layer, nb), encodeVecNeighbors(nbList)); err != nil {
				return err
			}
		}
	}

	meta.activeCount++
	if nodeLevel > meta.maxLevel {
		meta.entryNodeID = newNodeID
		meta.maxLevel = nodeLevel
	}
	return nil
}

// FindVectorIndex locates a ready vector IndexSpec matching indexName or field.
func (s *PebbleStore) FindVectorIndex(field, indexName string) (IndexSpec, bool) {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	name := strings.TrimSpace(indexName)
	fld := strings.TrimSpace(field)
	for _, idx := range s.indexes {
		if idx.State != "" && idx.State != IndexStateReady {
			continue
		}
		if idx.EffectiveType() != IndexTypeVector || idx.Vector == nil {
			continue
		}
		if name != "" {
			if idx.Name == name {
				return idx, true
			}
			continue
		}
		if fld == "" || (len(idx.Fields) > 0 && idx.Fields[0].Field == fld) {
			return idx, true
		}
	}
	return IndexSpec{}, false
}

func (s *PebbleStore) hasVectorIndex() bool {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	for _, idx := range s.indexes {
		if idx.EffectiveType() == IndexTypeVector {
			return true
		}
	}
	return false
}

type preFilterCand struct {
	nodeID uint64
	docID  string
	dist   float32
}

type preFilterCandMaxHeap []preFilterCand

func (h preFilterCandMaxHeap) Len() int { return len(h) }
func (h preFilterCandMaxHeap) Less(i, j int) bool {
	if h[i].dist != h[j].dist {
		return h[i].dist > h[j].dist
	}
	return h[i].docID > h[j].docID
}
func (h preFilterCandMaxHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *preFilterCandMaxHeap) Push(x any)   { *h = append(*h, x.(preFilterCand)) }
func (h *preFilterCandMaxHeap) Pop() any {
	old := *h
	n := len(old)
	v := old[n-1]
	*h = old[:n-1]
	return v
}

func evalExactNodeDistOnSnap(
	ctx context.Context,
	src vecViewSource,
	colID, idxID uint32,
	nodeID uint64,
	pq preparedQueryVec,
	metric, quant string,
) (float32, bool, error) {
	var rKey [18]byte
	if quant != VectorQuantFloat32 {
		var d float32
		found, err := src.View(ctx, encodeVecNodeKeyInto(&rKey, colID, idxID, 'r', nodeID), func(val []byte) error {
			d = evalTraversalDist(pq, val, metric, VectorQuantFloat32)
			return nil
		})
		if err != nil {
			return math.MaxFloat32, false, err
		}
		if found {
			return d, true, nil
		}
	}
	return evalNodeDistView(ctx, src, colID, idxID, nodeID, pq, metric, quant)
}

func resolveNodeDocIDOnSnap(ctx context.Context, src vecViewSource, colID, idxID uint32, nodeID uint64) (string, bool, error) {
	var iKey [18]byte
	var docID string
	var tomb bool
	var okDec bool
	found, err := src.View(ctx, encodeVecNodeKeyInto(&iKey, colID, idxID, 'i', nodeID), func(val []byte) error {
		tomb, docID, okDec = decodeVecReverseVal(val)
		return nil
	})
	if err != nil || !found || !okDec || tomb || docID == "" {
		return "", false, err
	}
	return docID, true, nil
}

// SearchVector executes adaptive Pebble-paged HNSW nearest-neighbor search (or Exact Pre-Filter Scan)
// with zero-copy Block Cache reads, bounded <256 KiB query RAM, and exact float32 Top-K reranking!
func (s *PebbleStore) SearchVector(ctx context.Context, opts VectorSearchOptions) ([]VectorSearchHit, VectorSearchStats, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	spec, ok := s.FindVectorIndex(opts.Field, opts.IndexName)
	if !ok || spec.Vector == nil {
		target := opts.IndexName
		if target == "" {
			target = opts.Field
		}
		return nil, VectorSearchStats{}, fmt.Errorf("%w: vector index '%s' not found on collection '%s'", ErrInvalidIndexField, target, s.colName)
	}
	vOpts := spec.Vector
	k := opts.K
	if k <= 0 {
		k = 10
	}
	if k > 1000 {
		k = 1000
	}
	efSearch := opts.EfSearch
	if efSearch <= 0 {
		efSearch = DefaultHNSWEfSearch
	}
	if efSearch < k*2 {
		efSearch = k * 2
	}
	if efSearch > MaxHNSWEfSearch {
		efSearch = MaxHNSWEfSearch
	}
	strategy := opts.Strategy
	if strategy == "" {
		strategy = "none"
	}

	prepQ, qErr := validateAndPrepareVector(opts.Vector, vOpts.Dimensions, vOpts.Metric, spec.Fields[0].Field)
	if qErr != nil {
		return nil, VectorSearchStats{}, qErr
	}
	pq := newPreparedQueryVec(prepQ)

	stats := VectorSearchStats{
		IndexName:    spec.Name,
		Metric:       vOpts.Metric,
		Quantization: vOpts.Quantization,
		EfSearch:     efSearch,
		Strategy:     strategy,
	}

	var snap storage.Snapshot
	var readSeq uint64
	var snapGlobalGen uint64
	bypassCache := opts.BypassCache
	if opts.Snapshot != nil {
		// Caller-owned MVCC transaction snapshot strictly bypasses vecPageCache.
		snap = opts.Snapshot
		readSeq = opts.ReadSeq
		bypassCache = true
	} else {
		canCacheSnap := s.engine != nil && s.engine.vecCache != nil && s.engine.vecCache.InFlightWrites() == 0
		if canCacheSnap {
			snapGlobalGen = s.engine.vecCache.GlobalWriteGen()
		} else {
			bypassCache = true
		}
		var err error
		snap, readSeq, err = s.engine.CaptureSnapshotAndStartSeq(ctx)
		if err != nil {
			return nil, stats, err
		}
		defer snap.Close()
	}
	viewSrc := s.newVecSnapView(snap, readSeq, bypassCache, snapGlobalGen)

	// Strategy 1: Exact/Two-Stage Cached Pre-Filtered Scan (high selectivity S <= max(512, 0.05*N))
	if strategy == "pre_filter" || (opts.CandidateIDs != nil && strategy != "beam_filter") {
		stats.Strategy = "pre_filter"
		if len(opts.CandidateIDs) == 0 {
			return nil, stats, nil
		}
		if opts.OnMemAlloc != nil {
			if err := opts.OnMemAlloc(int64(len(opts.CandidateIDs)) * 48); err != nil {
				return nil, stats, err
			}
		}
		// Sort candidate docIDs for ascending LSM block locality on cache misses and deterministic ordering.
		sortedIDs := make([]string, 0, len(opts.CandidateIDs))
		for docID := range opts.CandidateIDs {
			sortedIDs = append(sortedIDs, docID)
		}
		sort.Strings(sortedIDs)

		var dKeyBuf [272]byte
		rerankCap := min(max(k*4, 64), 256)
		if vOpts.Quantization != VectorQuantFloat32 && len(sortedIDs) > rerankCap {
			// Stage 1: Score compact cached 'q' vectors via 'd' lookup and retain top rerankCap candidates.
			candHeap := make(preFilterCandMaxHeap, 0, rerankCap+1)
			for idx, docID := range sortedIDs {
				if idx > 0 && idx&255 == 0 {
					if err := ctx.Err(); err != nil {
						return nil, stats, err
					}
					runtime.Gosched()
				}
				var nodeID uint64
				var okMap bool
				found, vErr := viewSrc.View(ctx, encodeVecDocMapKeyInto(&dKeyBuf, s.colID, spec.ID, docID), func(val []byte) error {
					nodeID, _, okMap = decodeVecDocMapVal(val)
					return nil
				})
				if vErr != nil {
					return nil, stats, vErr
				}
				if !found || !okMap {
					continue
				}
				stats.VisitedNodes++
				qDist, okD, dErr := evalNodeDistView(ctx, viewSrc, s.colID, spec.ID, nodeID, pq, vOpts.Metric, vOpts.Quantization)
				if dErr != nil {
					return nil, stats, dErr
				}
				if !okD {
					continue
				}
				if len(candHeap) < rerankCap {
					heap.Push(&candHeap, preFilterCand{nodeID: nodeID, docID: docID, dist: qDist})
				} else if qDist < candHeap[0].dist || (qDist == candHeap[0].dist && docID < candHeap[0].docID) {
					candHeap[0] = preFilterCand{nodeID: nodeID, docID: docID, dist: qDist}
					heap.Fix(&candHeap, 0)
				}
			}
			// Stage 2: Exact float32 rerank over the top rerankCap candidates (cached 'r' on warm queries).
			hits := make([]VectorSearchHit, 0, len(candHeap))
			for _, cand := range candHeap {
				travDist, okD, dErr := evalExactNodeDistOnSnap(ctx, viewSrc, s.colID, spec.ID, cand.nodeID, pq, vOpts.Metric, vOpts.Quantization)
				if dErr != nil {
					return nil, stats, dErr
				}
				if !okD {
					continue
				}
				dist, score := finalizeDistanceAndScore(travDist, vOpts.Metric)
				if opts.MaxDistance != nil && dist > *opts.MaxDistance {
					continue
				}
				hits = append(hits, VectorSearchHit{DocID: cand.docID, Distance: dist, Score: score})
			}
			sortVectorHits(hits)
			if len(hits) > k {
				hits = hits[:k]
			}
			return hits, stats, nil
		}

		hits := make([]VectorSearchHit, 0, min(len(sortedIDs), k*2))
		for idx, docID := range sortedIDs {
			if idx > 0 && idx&255 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, stats, err
				}
				runtime.Gosched()
			}
			var nodeID uint64
			var okMap bool
			found, vErr := viewSrc.View(ctx, encodeVecDocMapKeyInto(&dKeyBuf, s.colID, spec.ID, docID), func(val []byte) error {
				nodeID, _, okMap = decodeVecDocMapVal(val)
				return nil
			})
			if vErr != nil {
				return nil, stats, vErr
			}
			if !found || !okMap {
				continue
			}
			stats.VisitedNodes++
			travDist, okD, dErr := evalExactNodeDistOnSnap(ctx, viewSrc, s.colID, spec.ID, nodeID, pq, vOpts.Metric, vOpts.Quantization)
			if dErr != nil {
				return nil, stats, dErr
			}
			if !okD {
				continue
			}
			dist, score := finalizeDistanceAndScore(travDist, vOpts.Metric)
			if opts.MaxDistance != nil && dist > *opts.MaxDistance {
				continue
			}
			hits = append(hits, VectorSearchHit{DocID: docID, Distance: dist, Score: score})
		}
		sortVectorHits(hits)
		if len(hits) > k {
			hits = hits[:k]
		}
		return hits, stats, nil
	}

	meta, err := readVecGraphMeta(ctx, viewSrc, s.colID, spec.ID)
	if err != nil || meta.activeCount == 0 || meta.entryNodeID == 0 {
		return nil, stats, err
	}

	effectiveEf := efSearch
	if strategy == "beam_filter" {
		scaled := efSearch * 4
		if scaled < 128 {
			scaled = 128
		}
		if scaled > MaxHNSWEfSearch {
			scaled = MaxHNSWEfSearch
		}
		effectiveEf = scaled
		stats.EfSearch = effectiveEf
	}

	// Account bounded ephemeral HNSW search RAM (< 256 KiB for ef <= 512).
	if opts.OnMemAlloc != nil {
		if err := opts.OnMemAlloc(int64(effectiveEf) * 320); err != nil {
			return nil, stats, err
		}
	}

	currID := meta.entryNodeID
	currDist, okEntry, err := evalNodeDistView(ctx, viewSrc, s.colID, spec.ID, currID, pq, vOpts.Metric, vOpts.Quantization)
	if err != nil || !okEntry {
		return nil, stats, err
	}
	stats.VisitedNodes++

	for lc := int(meta.maxLevel); lc >= 1; lc-- {
		currID, currDist, err = greedySearchUpperLayer(ctx, viewSrc, s.colID, spec.ID, currID, currDist, uint8(lc), pq, vOpts.Metric, vOpts.Quantization, &stats.VisitedNodes)
		if err != nil {
			return nil, stats, err
		}
	}

	docIDCache := make(map[uint64]string, effectiveEf*2)
	var acceptFn func(nodeID uint64) (bool, error)
	if strategy == "beam_filter" {
		acceptFn = func(nodeID uint64) (bool, error) {
			docID, okID, rErr := resolveNodeDocIDOnSnap(ctx, viewSrc, s.colID, spec.ID, nodeID)
			if rErr != nil || !okID {
				return false, rErr
			}
			docIDCache[nodeID] = docID
			if opts.CandidateIDs != nil {
				_, okMatch := opts.CandidateIDs[docID]
				return okMatch, nil
			}
			if opts.FilterFn != nil {
				return opts.FilterFn(docID)
			}
			return true, nil
		}
	}

	beamResults, err := searchLayerBeam(
		ctx, viewSrc, s.colID, spec.ID, currID, currDist, 0, effectiveEf,
		pq, vOpts.Metric, vOpts.Quantization, acceptFn, &stats.VisitedNodes,
	)
	if err != nil {
		return nil, stats, err
	}

	// Rerank top min(max(4*K, 32), 128) candidates against exact float32 vectors on disk!
	rerankCap := k * 4
	if rerankCap < 32 {
		rerankCap = 32
	}
	if rerankCap > 128 {
		rerankCap = 128
	}
	if strategy == "post_filter" && rerankCap < effectiveEf {
		rerankCap = effectiveEf
	}
	if len(beamResults) > rerankCap {
		beamResults = beamResults[:rerankCap]
	}

	seenDocs := make(map[string]struct{}, len(beamResults))
	hits := make([]VectorSearchHit, 0, len(beamResults))
	for _, cand := range beamResults {
		docID, cached := docIDCache[cand.nodeID]
		if !cached {
			var okID bool
			var rErr error
			docID, okID, rErr = resolveNodeDocIDOnSnap(ctx, viewSrc, s.colID, spec.ID, cand.nodeID)
			if rErr != nil {
				return nil, stats, rErr
			}
			if !okID {
				continue
			}
		}
		if _, dup := seenDocs[docID]; dup {
			continue
		}
		seenDocs[docID] = struct{}{}

		exactTrav, okExact, eErr := evalExactNodeDistOnSnap(ctx, viewSrc, s.colID, spec.ID, cand.nodeID, pq, vOpts.Metric, vOpts.Quantization)
		if eErr != nil {
			return nil, stats, eErr
		}
		if !okExact {
			exactTrav = cand.dist
		}
		dist, score := finalizeDistanceAndScore(exactTrav, vOpts.Metric)
		if opts.MaxDistance != nil && dist > *opts.MaxDistance {
			continue
		}
		hits = append(hits, VectorSearchHit{DocID: docID, Distance: dist, Score: score})
	}

	// Safety net for beam_filter with indexed CandidateIDs: if beam returned < K matches and CandidateIDs is bounded,
	// evaluate remaining matching CandidateIDs directly so disconnected clusters never lose recall!
	if strategy == "beam_filter" && len(hits) < k && opts.CandidateIDs != nil && len(opts.CandidateIDs) <= 4096 {
		var dKeyBuf [272]byte
		idx := 0
		for docID := range opts.CandidateIDs {
			if _, already := seenDocs[docID]; already {
				continue
			}
			idx++
			if idx&255 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, stats, err
				}
				runtime.Gosched()
			}
			var nodeID uint64
			var okMap bool
			found, vErr := viewSrc.View(ctx, encodeVecDocMapKeyInto(&dKeyBuf, s.colID, spec.ID, docID), func(val []byte) error {
				nodeID, _, okMap = decodeVecDocMapVal(val)
				return nil
			})
			if vErr != nil {
				return nil, stats, vErr
			}
			if !found || !okMap {
				continue
			}
			stats.VisitedNodes++
			exactTrav, okD, dErr := evalExactNodeDistOnSnap(ctx, viewSrc, s.colID, spec.ID, nodeID, pq, vOpts.Metric, vOpts.Quantization)
			if dErr != nil {
				return nil, stats, dErr
			}
			if !okD {
				continue
			}
			dist, score := finalizeDistanceAndScore(exactTrav, vOpts.Metric)
			if opts.MaxDistance != nil && dist > *opts.MaxDistance {
				continue
			}
			seenDocs[docID] = struct{}{}
			hits = append(hits, VectorSearchHit{DocID: docID, Distance: dist, Score: score})
		}
	}

	sortVectorHits(hits)
	if strategy != "post_filter" && len(hits) > k {
		hits = hits[:k]
	}
	return hits, stats, nil
}

func sortVectorHits(hits []VectorSearchHit) {
	sort.Slice(hits, func(i, j int) bool {
		if hits[i].Distance != hits[j].Distance {
			return hits[i].Distance < hits[j].Distance
		}
		return hits[i].DocID < hits[j].DocID
	})
}
