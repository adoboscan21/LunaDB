package cdc_test

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/cdc"
	"lunadb/internal/storage"
	"lunadb/internal/store"
)

func TestWave1_CDC_OpIdxOverflowReturnsError(t *testing.T) {
	_, cm, _ := setupCDCEngine(t, filepath.Join(t.TempDir(), "wal"), nil)
	col := cm.GetCollection("bulk")
	colID := col.CollectionID()

	// Build a single ReplRecord with TailOpIdx+1 document sets (> uint16 max-1).
	totalOps := int(cdc.TailOpIdx) + 1
	ops := make([]store.ReplOp, totalOps)
	payload := storage.EncodeRecordEnvelope(mustBSON(t, bson.M{"_id": "x"}), 0, 0)
	for i := 0; i < totalOps; i++ {
		ops[i] = store.ReplOp{
			Kind:  store.ReplOpSet,
			Key:   storage.EncodeDocKey(colID, fmt.Sprintf("k%d", i)),
			Value: payload,
		}
	}
	rec := store.ReplRecord{Term: 1, LSN: 42, Ops: ops}
	events, err := cdc.DecodeRecordEvents("cluster-1", rec, cm, cdc.FullDocOmit)
	if err == nil {
		t.Fatalf("expected explicit error on opIdx overflow (%d ops), got nil (events=%d)", totalOps, len(events))
	}
	if len(events) != int(cdc.TailOpIdx) {
		t.Fatalf("expected %d decoded events before overflow error, got %d", cdc.TailOpIdx, len(events))
	}
}

func TestWave1_CDC_HasPendingAndStartAtLSNTerm(t *testing.T) {
	eng, cm, _ := setupCDCEngine(t, filepath.Join(t.TempDir(), "wal"), nil)
	noise := cm.GetCollection("noise")
	target := cm.GetCollection("target")

	startLSN := eng.LastLSN() + 1
	for i := 0; i < 550; i++ {
		k := fmt.Sprintf("n-%d", i)
		if err := noise.Insert(k, mustBSON(t, bson.M{"_id": k, "v": i})); err != nil {
			t.Fatalf("insert noise %d: %v", i, err)
		}
	}
	if err := target.Insert("t-1", mustBSON(t, bson.M{"_id": "t-1"})); err != nil {
		t.Fatalf("insert target: %v", err)
	}

	cur, err := cdc.OpenCursor(eng, cm, cdc.WatchOptions{
		Collections: []string{"target"},
		StartAtLSN:  startLSN,
	})
	if err != nil {
		t.Fatalf("OpenCursor: %v", err)
	}
	if !cur.HasPending() {
		t.Fatal("expected HasPending() == true before reading")
	}

	// First ReadBatch scans 512 non-matching records and returns 0 events, yet more records remain.
	batch1, err := cur.ReadBatch(context.Background(), 64, nil)
	if err != nil {
		t.Fatalf("ReadBatch 1: %v", err)
	}
	if len(batch1) != 0 {
		t.Fatalf("expected 0 matching events in first 512 records, got %d", len(batch1))
	}
	if !cur.HasPending() {
		t.Fatal("expected HasPending() == true after hitting 512-record scan cap")
	}

	// Second ReadBatch drains the remaining records and emits the target event.
	batch2, err := cur.ReadBatch(context.Background(), 64, nil)
	if err != nil {
		t.Fatalf("ReadBatch 2: %v", err)
	}
	if len(batch2) != 1 || batch2[0].DocumentKey != "t-1" {
		t.Fatalf("expected target event t-1, got %+v", batch2)
	}
	if cur.HasPending() {
		t.Fatal("expected HasPending() == false after draining through LastLSN()")
	}

	// Promote engine to term 7; StartAtLSN=1 (prevLSN=0) must resolve prevTerm=1,
	// and StartAtLSN=LastLSN()+1 (prevLSN written in term 1) must resolve prevTerm=1 (not curTerm=7).
	lastLSN := eng.LastLSN()
	if err := eng.Promote(7, "lease-7", 30*time.Second); err != nil {
		t.Fatalf("Promote: %v", err)
	}
	curFromOne, err := cdc.OpenCursor(eng, cm, cdc.WatchOptions{StartAtLSN: 1})
	if err != nil {
		t.Fatalf("OpenCursor StartAtLSN=1: %v", err)
	}
	term1, lsn1 := curFromOne.LastTermAndLSN()
	if term1 != 1 || lsn1 != 0 {
		t.Fatalf("expected StartAtLSN=1 to resolve prevTerm=1, prevLSN=0; got term=%d lsn=%d", term1, lsn1)
	}
	curFromTail, err := cdc.OpenCursor(eng, cm, cdc.WatchOptions{StartAtLSN: lastLSN + 1})
	if err != nil {
		t.Fatalf("OpenCursor StartAtLSN=lastLSN+1: %v", err)
	}
	termT, lsnT := curFromTail.LastTermAndLSN()
	if termT != 1 || lsnT != lastLSN {
		t.Fatalf("expected StartAtLSN=%d to resolve prevTerm=1 from WAL record at %d; got term=%d lsn=%d", lastLSN+1, lastLSN, termT, lsnT)
	}
}
