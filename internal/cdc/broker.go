package cdc

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"lunadb/internal/storage"
	"lunadb/internal/store"
)

// WatchOptions configures a Change Stream subscription over L4 CmdWatch or HTTP/2 /v1/watch.
type WatchOptions struct {
	Collections  []string `bson:"collections,omitempty" json:"collections,omitempty"`
	Operations   []string `bson:"operations,omitempty" json:"operations,omitempty"`
	ResumeAfter  string   `bson:"resume_after,omitempty" json:"resume_after,omitempty"`
	StartAtLSN   uint64   `bson:"start_at_lsn,omitempty" json:"start_at_lsn,omitempty"`
	FullDocument string   `bson:"full_document,omitempty" json:"full_document,omitempty"`
	HeartbeatMs  int64    `bson:"heartbeat_ms,omitempty" json:"heartbeat_ms,omitempty"`
	MaxAwaitMs   int64    `bson:"max_await_ms,omitempty" json:"max_await_ms,omitempty"`
}

type localSegmentInfo struct {
	path     string
	startLSN uint64
	endLSN   uint64
}

// Cursor is a zero-queue demand-driven Change Stream cursor reading seamlessly across
// local .lwal.zst[.enc] archive segments and live Pebble NSRepl (0x05) records.
type Cursor struct {
	eng         *store.Engine
	cm          *store.CollectionManager
	clusterID   string
	fullDocMode string
	colFilter   map[string]struct{}
	opFilter    map[string]struct{}

	nextLSN     uint64
	skipLSN     uint64
	skipUpToIdx int // -1 when disabled; skips events at skipLSN with OpIdx <= skipUpToIdx

	lastTerm  uint64
	lastLSN   uint64
	lastToken string
}

// OpenCursor validates WatchOptions and initializes a demand-driven Change Stream cursor.
func OpenCursor(eng *store.Engine, cm *store.CollectionManager, opts WatchOptions) (*Cursor, error) {
	if eng == nil {
		return nil, store.ErrEngineClosed
	}
	if err := eng.CheckActive(); err != nil {
		return nil, err
	}
	// Ensure NSRepl recording is active on primary nodes as soon as a watcher subscribes.
	if !eng.IsReplica() {
		eng.SetReplicationEnabled(true)
	}

	mode := strings.ToLower(strings.TrimSpace(opts.FullDocument))
	switch mode {
	case "", FullDocDefault:
		mode = FullDocDefault
	case FullDocAlways, FullDocOmit:
	default:
		return nil, fmt.Errorf("%w: invalid full_document mode '%s' (must be 'default', 'always', or 'omit')", store.ErrInvalidUpdateOp, opts.FullDocument)
	}

	var colFilter map[string]struct{}
	if len(opts.Collections) > 0 {
		colFilter = make(map[string]struct{}, len(opts.Collections))
		for _, c := range opts.Collections {
			c = strings.TrimSpace(c)
			if c == "" || strings.HasPrefix(c, "_") {
				return nil, fmt.Errorf("%w: cannot watch internal or empty collection '%s'", store.ErrInvalidCollection, c)
			}
			colFilter[c] = struct{}{}
		}
	}

	var opFilter map[string]struct{}
	if len(opts.Operations) > 0 {
		opFilter = make(map[string]struct{}, len(opts.Operations))
		for _, op := range opts.Operations {
			norm := strings.ToLower(strings.TrimSpace(op))
			switch norm {
			case OpInsert, OpUpdate, OpDelete, OpCollectionDrop:
				opFilter[norm] = struct{}{}
			default:
				return nil, fmt.Errorf("%w: unsupported watch operation filter '%s'", store.ErrInvalidUpdateOp, op)
			}
		}
	}

	clusterID := eng.ClusterID()
	curTerm := eng.Term()
	curLSN := eng.LastLSN()
	tailToken := FormatResumeToken(clusterID, curTerm, curLSN, TailOpIdx)

	c := &Cursor{
		eng:         eng,
		cm:          cm,
		clusterID:   clusterID,
		fullDocMode: mode,
		colFilter:   colFilter,
		opFilter:    opFilter,
		skipUpToIdx: -1,
		lastTerm:    curTerm,
		lastLSN:     curLSN,
		lastToken:   tailToken,
	}

	resumeRaw := strings.TrimSpace(opts.ResumeAfter)
	switch {
	case resumeRaw != "":
		tok, err := ParseResumeToken(resumeRaw)
		if err != nil {
			return nil, &store.ResumeTokenExpiredError{
				Reason:             err.Error(),
				CurrentResumeToken: tailToken,
			}
		}
		if tok.ClusterPrefix != ClusterIDPrefix(clusterID) {
			return nil, &store.ResumeTokenExpiredError{
				Reason:             "resume_token belongs to a different cluster_id",
				CurrentResumeToken: tailToken,
			}
		}
		if tok.Term > curTerm {
			return nil, &store.ResumeTokenExpiredError{
				Reason:             fmt.Sprintf("resume_token term %d exceeds server term %d", tok.Term, curTerm),
				CurrentResumeToken: tailToken,
			}
		}
		if tok.LSN > curLSN {
			return nil, &store.ResumeTokenExpiredError{
				Reason:             fmt.Sprintf("resume_token LSN %d exceeds durable server LSN %d", tok.LSN, curLSN),
				CurrentResumeToken: tailToken,
			}
		}

		c.lastTerm = tok.Term
		c.lastLSN = tok.LSN
		c.lastToken = resumeRaw

		if tok.LSN == 0 || tok.OpIdx == TailOpIdx {
			c.nextLSN = tok.LSN + 1
		} else {
			// Mid-transaction / mid-batch token: inspect tok.LSN first if still available to emit OpIdx > tok.OpIdx.
			c.nextLSN = tok.LSN
			c.skipLSN = tok.LSN
			c.skipUpToIdx = int(tok.OpIdx)
		}

		if c.nextLSN <= curLSN {
			if err := verifyLSNAvailable(eng, c.nextLSN, tailToken); err != nil {
				// Special case: if tok.LSN == curLSN or tok.LSN was pruned ONLY after all ops were consumed, fail closed;
				// we require exact LSN availability whenever c.nextLSN <= curLSN so zero events are ever silently skipped!
				return nil, err
			}
		}

	case opts.StartAtLSN > 0:
		if opts.StartAtLSN > curLSN+1 {
			return nil, &store.ResumeTokenExpiredError{
				Reason:             fmt.Sprintf("start_at_lsn %d exceeds next server LSN %d", opts.StartAtLSN, curLSN+1),
				CurrentResumeToken: tailToken,
			}
		}
		if opts.StartAtLSN <= curLSN {
			if err := verifyLSNAvailable(eng, opts.StartAtLSN, tailToken); err != nil {
				return nil, err
			}
		}
		c.nextLSN = opts.StartAtLSN
		prevLSN := uint64(0)
		if opts.StartAtLSN > 0 {
			prevLSN = opts.StartAtLSN - 1
		}
		prevTerm, tErr := resolveLSNTerm(eng, prevLSN)
		if tErr != nil {
			return nil, tErr
		}
		c.lastTerm = prevTerm
		c.lastLSN = prevLSN
		c.lastToken = FormatResumeToken(clusterID, prevTerm, prevLSN, TailOpIdx)

	default:
		c.nextLSN = curLSN + 1
	}

	return c, nil
}

// ResumeToken returns the cursor's current high-water resume token.
func (c *Cursor) ResumeToken() string { return c.lastToken }

// LastTermAndLSN returns the cursor's latest scanned (term, lsn).
func (c *Cursor) LastTermAndLSN() (uint64, uint64) { return c.lastTerm, c.lastLSN }

// HasPending reports whether durable records at or beyond c.nextLSN remain unscanned.
func (c *Cursor) HasPending() bool {
	if c == nil || c.eng == nil {
		return false
	}
	return c.nextLSN <= c.eng.LastLSN()
}

// ReadBatch scans up to maxEvents matching events starting at c.nextLSN without holding long-lived Pebble snapshots.
func (c *Cursor) ReadBatch(
	ctx context.Context,
	maxEvents int,
	canReadCollection func(col string) bool,
) ([]ChangeEvent, error) {
	if maxEvents <= 0 {
		maxEvents = 64
	}
	if err := c.eng.CheckActive(); err != nil {
		return nil, err
	}
	durableLSN := c.eng.LastLSN()
	if c.nextLSN > durableLSN {
		return nil, nil
	}

	st, err := c.eng.Storage()
	if err != nil {
		return nil, err
	}

	firstHotLSN, hasHot, err := lowestNSReplLSN(ctx, st)
	if err != nil {
		return nil, err
	}

	var events []ChangeEvent
	const maxRecordsScannedPerCall = 512
	recordsScanned := 0

	processRecord := func(rec store.ReplRecord) (bool, error) {
		recordsScanned++
		decoded, decErr := DecodeRecordEvents(c.clusterID, rec, c.cm, c.fullDocMode)
		if decErr != nil {
			return true, decErr
		}
		hitCap := false
		consumedAll := true

		for i := range decoded {
			ev := decoded[i]
			if c.skipUpToIdx >= 0 && rec.LSN == c.skipLSN && int(ev.OpIdx) <= c.skipUpToIdx {
				continue
			}
			if len(c.colFilter) > 0 {
				if _, ok := c.colFilter[ev.Collection]; !ok {
					continue
				}
			}
			if len(c.opFilter) > 0 {
				if _, ok := c.opFilter[ev.OperationType]; !ok {
					continue
				}
			}
			if canReadCollection != nil && !canReadCollection(ev.Collection) {
				continue
			}

			events = append(events, ev)
			c.lastTerm = ev.Term
			c.lastLSN = ev.LSN
			c.lastToken = ev.ID

			if len(events) >= maxEvents {
				if i < len(decoded)-1 {
					// Partial record consumption: resume at this exact LSN skipping <= ev.OpIdx on next ReadBatch!
					c.nextLSN = rec.LSN
					c.skipLSN = rec.LSN
					c.skipUpToIdx = int(ev.OpIdx)
					consumedAll = false
				}
				hitCap = true
				break
			}
		}

		if consumedAll {
			c.lastTerm = rec.Term
			c.lastLSN = rec.LSN
			if len(events) == 0 || events[len(events)-1].LSN < rec.LSN {
				c.lastToken = FormatResumeToken(c.clusterID, rec.Term, rec.LSN, TailOpIdx)
			}
			if c.skipUpToIdx >= 0 && rec.LSN == c.skipLSN {
				c.skipUpToIdx = -1
			}
			c.nextLSN = rec.LSN + 1
		}
		return hitCap || recordsScanned >= maxRecordsScannedPerCall, nil
	}

	// Phase 1: If c.nextLSN was already pruned from hot NSRepl, read seamlessly from local .lwal.zst[.enc] segments!
	if !hasHot || c.nextLSN < firstHotLSN {
		upperNeeded := durableLSN
		if hasHot && firstHotLSN-1 < upperNeeded {
			upperNeeded = firstHotLSN - 1
		}
		segs, sErr := listLocalWALSegments(c.eng.WALArchiveDir())
		if sErr != nil {
			return nil, sErr
		}
		foundCovering := false
		for _, seg := range segs {
			if ctx.Err() != nil {
				return events, ctx.Err()
			}
			if seg.endLSN < c.nextLSN {
				continue
			}
			if seg.startLSN > c.nextLSN {
				break
			}
			foundCovering = true
			rawRecs, rErr := store.ReadWALArchiveSegment(seg.path)
			if rErr != nil {
				return events, rErr
			}
			for _, raw := range rawRecs {
				rec, dErr := store.DecodeReplRecord(raw)
				if dErr != nil {
					return events, dErr
				}
				if rec.LSN < c.nextLSN {
					continue
				}
				if rec.LSN > durableLSN {
					break
				}
				if rec.LSN != c.nextLSN {
					return events, &store.ResumeTokenExpiredError{
						Reason:             fmt.Sprintf("WAL gap in archived segment at LSN %d (got %d)", c.nextLSN, rec.LSN),
						CurrentResumeToken: FormatResumeToken(c.clusterID, c.eng.Term(), durableLSN, TailOpIdx),
					}
				}
				if stop, pErr := processRecord(rec); pErr != nil {
					return events, pErr
				} else if stop {
					return events, nil
				}
				if hasHot && c.nextLSN >= firstHotLSN {
					break
				}
			}
			if c.nextLSN > upperNeeded {
				break
			}
		}
		if !foundCovering && (!hasHot || c.nextLSN < firstHotLSN) {
			return events, &store.ResumeTokenExpiredError{
				Reason:             fmt.Sprintf("WAL LSN %d has been compacted beyond hot window and local archive", c.nextLSN),
				CurrentResumeToken: FormatResumeToken(c.clusterID, c.eng.Term(), durableLSN, TailOpIdx),
			}
		}
	}

	// Phase 2: Read directly from hot Pebble NSRepl (0x05) up to durableLSN.
	if c.nextLSN <= durableLSN {
		it, itErr := st.NewIter(ctx, storage.IterOptions{
			LowerBound: storage.EncodeReplKey(c.nextLSN),
			UpperBound: storage.EncodeReplKey(durableLSN + 1),
		})
		if itErr != nil {
			return events, itErr
		}
		defer it.Close()

		for it.First(); it.Valid(); it.Next() {
			if ctx.Err() != nil {
				return events, ctx.Err()
			}
			lsn, ok := storage.DecodeReplLSN(it.Key())
			if !ok {
				continue
			}
			if lsn != c.nextLSN {
				return events, &store.ResumeTokenExpiredError{
					Reason:             fmt.Sprintf("WAL LSN %d was pruned while streaming (oldest hot LSN is %d)", c.nextLSN, lsn),
					CurrentResumeToken: FormatResumeToken(c.clusterID, c.eng.Term(), durableLSN, TailOpIdx),
				}
			}
			rec, dErr := store.DecodeReplRecord(it.Value())
			if dErr != nil {
				return events, dErr
			}
			if stop, pErr := processRecord(rec); pErr != nil {
				return events, pErr
			} else if stop {
				break
			}
		}
		if err := it.Error(); err != nil {
			return events, err
		}
	}

	return events, nil
}

func lowestNSReplLSN(ctx context.Context, st storage.StorageEngine) (uint64, bool, error) {
	it, err := st.NewIter(ctx, storage.IterOptions{
		LowerBound: storage.EncodeReplKey(1),
		UpperBound: storage.PrefixUpperBound([]byte{storage.NSRepl}),
	})
	if err != nil {
		return 0, false, err
	}
	defer it.Close()
	if !it.First() || !it.Valid() {
		return 0, false, it.Error()
	}
	lsn, ok := storage.DecodeReplLSN(it.Key())
	return lsn, ok, it.Error()
}

func listLocalWALSegments(dir string) ([]localSegmentInfo, error) {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return nil, nil
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	segs := make([]localSegmentInfo, 0, len(entries))
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		startLSN, endLSN, ok := store.ParseWALSegmentLSNBounds(e.Name())
		if !ok {
			continue
		}
		segs = append(segs, localSegmentInfo{
			path:     filepath.Join(dir, e.Name()),
			startLSN: startLSN,
			endLSN:   endLSN,
		})
	}
	sort.Slice(segs, func(i, j int) bool {
		if segs[i].startLSN != segs[j].startLSN {
			return segs[i].startLSN < segs[j].startLSN
		}
		return segs[i].endLSN < segs[j].endLSN
	})
	return segs, nil
}

func verifyLSNAvailable(eng *store.Engine, targetLSN uint64, tailToken string) error {
	st, err := eng.Storage()
	if err != nil {
		return err
	}
	firstHot, hasHot, err := lowestNSReplLSN(context.Background(), st)
	if err != nil {
		return err
	}
	if hasHot && targetLSN >= firstHot {
		return nil
	}
	segs, err := listLocalWALSegments(eng.WALArchiveDir())
	if err != nil {
		return err
	}
	cur := targetLSN
	limit := eng.LastLSN()
	if hasHot && firstHot-1 < limit {
		limit = firstHot - 1
	}
	for _, seg := range segs {
		if seg.endLSN < cur {
			continue
		}
		if seg.startLSN > cur {
			break
		}
		cur = seg.endLSN + 1
		if cur > limit {
			return nil
		}
	}
	if cur <= limit {
		return &store.ResumeTokenExpiredError{
			Reason:             fmt.Sprintf("WAL LSN %d is no longer available in hot window or local archive", targetLSN),
			CurrentResumeToken: tailToken,
		}
	}
	return nil
}

func resolveLSNTerm(eng *store.Engine, lsn uint64) (uint64, error) {
	if lsn == 0 {
		return 1, nil
	}
	st, err := eng.Storage()
	if err != nil {
		return 0, err
	}
	raw, found, gErr := st.Get(context.Background(), storage.EncodeReplKey(lsn))
	if gErr != nil {
		return 0, gErr
	}
	if found {
		rec, dErr := store.DecodeReplRecord(raw)
		if dErr != nil {
			return 0, dErr
		}
		return rec.Term, nil
	}
	segs, sErr := listLocalWALSegments(eng.WALArchiveDir())
	if sErr != nil {
		return 0, sErr
	}
	for _, seg := range segs {
		if seg.endLSN < lsn {
			continue
		}
		if seg.startLSN > lsn {
			break
		}
		rawRecs, rErr := store.ReadWALArchiveSegment(seg.path)
		if rErr != nil {
			return 0, rErr
		}
		for _, rr := range rawRecs {
			rec, dErr := store.DecodeReplRecord(rr)
			if dErr != nil {
				return 0, dErr
			}
			if rec.LSN == lsn {
				return rec.Term, nil
			}
		}
		break
	}
	return 1, nil
}
