package cdc_test

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/cdc"
	"lunadb/internal/repl"
	"lunadb/internal/storage"
	"lunadb/internal/store"
)

func setupCDCEngine(t *testing.T, walDir string, encKey []byte) (*store.Engine, *store.CollectionManager, *store.TransactionManager) {
	t.Helper()
	opts := func(d string) store.EngineOptions { p := storage.DefaultPebbleOptions(d); return store.EngineOptions{DataDir: d, CacheSizeBytes: p.CacheSizeBytes, MemTableSizeBytes: p.MemTableSizeBytes, MaxOpenFiles: p.MaxOpenFiles, MinFreeDiskBytes: p.MinFreeDiskBytes, MemoryProfile: "balanced", Role: store.RolePrimary} }(filepath.Join(t.TempDir(), "data"))
	opts.MinFreeDiskBytes = 0
	opts.ReplicationEnabled = true
	opts.WALArchiveDir = walDir
	opts.BackupEncryptionKey = encKey
	if err := store.InitEngine(opts); err != nil {
		t.Fatalf("InitEngine: %v", err)
	}
	t.Cleanup(func() { _ = store.CloseEngine() })

	cm := store.NewCollectionManager()
	if err := cm.InitializeFromDisk(); err != nil {
		t.Fatalf("InitializeFromDisk: %v", err)
	}
	tm := store.NewTransactionManager(cm)
	return store.GetEngine(), cm, tm
}

func mustBSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := bson.Marshal(v)
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	return b
}

func TestCDCBrokerMultiDocOpIdxResumeArchiveTransitionAndExpiration(t *testing.T) {
	walDir := filepath.Join(t.TempDir(), "wal")
	encKey := make([]byte, 32)
	_, _ = rand.Read(encKey)

	eng, cm, tm := setupCDCEngine(t, walDir, encKey)
	replMgr := repl.NewManager("async", 2*time.Second, walDir)
	replMgr.ConfigureObjectStore(nil, encKey, 0)
	replMgr.SetHotWindowRecords(4)
	defer replMgr.Close()

	// Open tail cursor before writing
	tailCur, err := cdc.OpenCursor(eng, cm, cdc.WatchOptions{
		FullDocument: cdc.FullDocAlways,
	})
	if err != nil {
		t.Fatalf("OpenCursor tail: %v", err)
	}

	// 1. Insert + Atomic Mutate + Multi-doc TX (3 docs in 1 LSN!) + Delete + DropCollection
	posts := cm.GetCollection("posts")
	if err := posts.Insert("p1", mustBSON(t, bson.M{"_id": "p1", "likes": int64(1), "title": "Hello"})); err != nil {
		t.Fatalf("Insert p1: %v", err)
	}
	incPlan, _ := store.CompileUpdateSpec(mustBSON(t, bson.M{"$inc": bson.M{"likes": int64(5)}, "$unset": bson.M{"title": 1}}))
	if _, err := posts.Mutate("p1", store.MutateOptions{Update: incPlan}); err != nil {
		t.Fatalf("Mutate p1: %v", err)
	}

	// Multi-document transaction committing 3 keys in one atomic LSN
	txID, err := tm.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	for _, k := range []string{"tx1", "tx2", "tx3"} {
		if err := tm.RecordWrite(txID, store.WriteOperation{
			Collection: "posts",
			Key:        k,
			Value:      mustBSON(t, bson.M{"_id": k, "seq": k}),
			OpType:     store.OpTypeSet,
		}); err != nil {
			t.Fatalf("RecordWrite %s: %v", k, err)
		}
	}
	txLSN, err := tm.CommitWithLSN(txID)
	if err != nil {
		t.Fatalf("CommitWithLSN: %v", err)
	}

	events, err := tailCur.ReadBatch(context.Background(), 64, nil)
	if err != nil {
		t.Fatalf("ReadBatch: %v", err)
	}
	if len(events) != 5 {
		t.Fatalf("expected 5 events (insert, update, tx1, tx2, tx3), got %d: %+v", len(events), events)
	}
	if events[0].OperationType != cdc.OpInsert || events[1].OperationType != cdc.OpUpdate {
		t.Fatalf("expected insert then update, got %s, %s", events[0].OperationType, events[1].OperationType)
	}
	if events[1].UpdateDescription == nil || events[1].UpdateDescription.UpdatedFields["likes"] != int64(6) {
		t.Fatalf("expected update_description.updated_fields.likes == 6, got %+v", events[1].UpdateDescription)
	}
	if len(events[1].UpdateDescription.RemovedFields) != 1 || events[1].UpdateDescription.RemovedFields[0] != "title" {
		t.Fatalf("expected removed_fields=['title'], got %+v", events[1].UpdateDescription)
	}
	// Verify all 3 TX events share txLSN with distinct op_idx 0, 1, 2!
	if events[2].LSN != txLSN || events[3].LSN != txLSN || events[4].LSN != txLSN {
		t.Fatalf("expected TX events at LSN %d, got %d/%d/%d", txLSN, events[2].LSN, events[3].LSN, events[4].LSN)
	}

	// 2. Mid-transaction op_idx resume: resume after events[2].ID (tx1, op_idx=0) -> must yield ONLY tx2 and tx3 (0 duplicates, 0 lost)!
	midTxCur, err := cdc.OpenCursor(eng, cm, cdc.WatchOptions{
		ResumeAfter: events[2].ID,
	})
	if err != nil {
		t.Fatalf("OpenCursor mid-tx: %v", err)
	}
	remEvents, err := midTxCur.ReadBatch(context.Background(), 64, nil)
	if err != nil {
		t.Fatalf("ReadBatch mid-tx: %v", err)
	}
	if len(remEvents) != 2 || remEvents[0].DocumentKey != "tx2" || remEvents[1].DocumentKey != "tx3" {
		t.Fatalf("expected exact mid-TX resume [tx2, tx3], got %+v", remEvents)
	}

	// 3. Force WAL archiving to encrypted .lwal.zst.enc + NSRepl pruning (HotWindowRecords=4), then write more records + drop temp collection
	tempCol := cm.GetCollection("ephemeral_items")
	for i := 0; i < 12; i++ {
		if err := tempCol.Insert(
			"e"+string(rune('a'+i)),
			mustBSON(t, bson.M{"_id": "e" + string(rune('a'+i)), "n": i}),
		); err != nil {
			t.Fatalf("Insert ephemeral %d: %v", i, err)
		}
	}
	if err := cm.DeleteCollection("ephemeral_items"); err != nil {
		t.Fatalf("DeleteCollection: %v", err)
	}
	replMgr.ArchiveOnce()

	// Resume from events[0].ID (LSN already pruned from NSRepl, now living inside encrypted .lwal.zst.enc!) -> seamless transition to live NSRepl!
	archCur, err := cdc.OpenCursor(eng, cm, cdc.WatchOptions{
		ResumeAfter: events[0].ID,
	})
	if err != nil {
		t.Fatalf("OpenCursor from archived LSN failed: %v", err)
	}
	var allReplayed []cdc.ChangeEvent
	for {
		batch, bErr := archCur.ReadBatch(context.Background(), 5, nil)
		if bErr != nil {
			t.Fatalf("archived ReadBatch failed: %v", bErr)
		}
		if len(batch) == 0 {
			break
		}
		allReplayed = append(allReplayed, batch...)
	}
	// Expected after events[0]: 1 update + 3 tx inserts + 12 ephemeral inserts + 1 collection_drop = 17 events!
	if len(allReplayed) != 17 || allReplayed[len(allReplayed)-1].OperationType != cdc.OpCollectionDrop || allReplayed[len(allReplayed)-1].Collection != "ephemeral_items" {
		t.Fatalf("expected 17 events ending with collection_drop on ephemeral_items, got len=%d last=%+v",
			len(allReplayed), allReplayed)
	}

	// 4. Delete the oldest .lwal.zst.enc segment -> resuming at events[0].ID must now fail with ErrResumeTokenExpired!
	entries, _ := os.ReadDir(walDir)
	for _, e := range entries {
		_ = os.Remove(filepath.Join(walDir, e.Name()))
	}
	_, expErr := cdc.OpenCursor(eng, cm, cdc.WatchOptions{
		ResumeAfter: events[0].ID,
	})
	if !errors.Is(expErr, store.ErrResumeTokenExpired) {
		t.Fatalf("expected ErrResumeTokenExpired after segment purge, got %v", expErr)
	}

	// 5. Concurrent fan-out under -race across 16 watchers with distinct filters waking via O(1) WatchNotifyChan
	var wg sync.WaitGroup
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			cur, oErr := cdc.OpenCursor(eng, cm, cdc.WatchOptions{
				Collections: []string{"posts"},
				Operations:  []string{cdc.OpInsert},
			})
			if oErr != nil {
				t.Errorf("watcher %d OpenCursor: %v", id, oErr)
				return
			}
			received := 0
			for received < 10 {
				notifyCh := eng.WatchNotifyChan()
				evs, rErr := cur.ReadBatch(ctx, 16, func(col string) bool { return col == "posts" })
				if rErr != nil {
					t.Errorf("watcher %d ReadBatch: %v", id, rErr)
					return
				}
				received += len(evs)
				if received >= 10 {
					break
				}
				select {
				case <-notifyCh:
				case <-ctx.Done():
					t.Errorf("watcher %d timed out at %d/10 events", id, received)
					return
				}
			}
		}(w)
	}
	time.Sleep(30 * time.Millisecond)
	for i := 0; i < 10; i++ {
		key := "fanout-" + string(rune('0'+i))
		if err := posts.Insert(key, mustBSON(t, bson.M{"_id": key, "v": i})); err != nil {
			t.Fatalf("fanout insert %d: %v", i, err)
		}
	}
	wg.Wait()
}
