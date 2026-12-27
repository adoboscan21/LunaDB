package handler

import (
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/protocol"
	"lunadb/internal/store"
)

func TestPostStress_RollbackExemptFromRateLimit_ConcurrentSockets(t *testing.T) {
	env := setupHandlerTestEnv(t)

	setupConn, setupClose := env.startSession(t, false)
	negotiateV2AndLogin(t, setupConn, "admin", "adminpass")

	const col = "rl_rollback_col"
	if err := protocol.WriteCollectionCreateCommand(setupConn, col); err != nil {
		t.Fatalf("WriteCollectionCreateCommand: %v", err)
	}
	if st, msg, _, err := protocol.ReadResponse(setupConn); err != nil || st != protocol.StatusOk {
		t.Fatalf("create collection failed: st=%v msg=%s err=%v", st, msg, err)
	}
	seedDoc, _ := bson.Marshal(bson.M{"v": 1})
	if err := protocol.WriteCollectionItemSetCommand(setupConn, col, "existing_key", seedDoc); err != nil {
		t.Fatalf("WriteCollectionItemSetCommand: %v", err)
	}
	if st, msg, _, err := protocol.ReadResponse(setupConn); err != nil || st != protocol.StatusOk {
		t.Fatalf("seed set failed: st=%v msg=%s err=%v", st, msg, err)
	}
	setupClose()

	const workers = 6
	const iterationsPerWorker = 20

	// Pre-authenticate all persistent sockets before tightening MaxOpsPerSec so HELLO/AUTH always succeed
	// and the rate limiter specifically stresses BEGIN -> SET -> ROLLBACK -> BEGIN cycles.
	type workerConn struct {
		conn    interface {
			Read([]byte) (int, error)
			Write([]byte) (int, error)
		}
		closeFn func()
	}
	sessions := make([]workerConn, workers)
	for w := 0; w < workers; w++ {
		c, closeFn := env.startSession(t, false)
		negotiateV2AndLogin(t, c, "admin", "adminpass")
		sessions[w] = workerConn{conn: c, closeFn: closeFn}
	}
	defer func() {
		for _, s := range sessions {
			s.closeFn()
		}
	}()

	// Saturate with a very tight ops/sec rate limit (8 ops/s) while concurrent goroutines execute
	// BEGIN -> SET (duplicate key or rate-limited) -> ROLLBACK -> BEGIN on reused sockets.
	eng := store.GetEngine()
	if eng == nil {
		t.Fatal("engine is nil")
	}
	eng.SetQuota(store.RuntimeQuota{
		MaxOpsPerSec: 8,
	})
	defer eng.SetQuota(store.RuntimeQuota{})

	var (
		rateLimitedHits     atomic.Int64
		rollbackRateLimited atomic.Int64
		rollbackErrors      atomic.Int64
		txAlreadyInProgress atomic.Int64
		beginsSucceeded     atomic.Int64
	)

	startCh := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			conn := sessions[workerID].conn
			<-startCh

			dupDoc, _ := bson.Marshal(bson.M{"worker": workerID})
			for iter := 0; iter < iterationsPerWorker; iter++ {
				if err := protocol.WriteBeginExCommand(conn, nil); err != nil {
					t.Errorf("worker %d iter %d WriteBeginCommand: %v", workerID, iter, err)
					return
				}
				st, msg, data, err := protocol.ReadResponse(conn)
				if err != nil {
					t.Errorf("worker %d iter %d ReadResponse(BEGIN): %v", workerID, iter, err)
					return
				}
				if strings.Contains(msg, "transaction is already in progress") {
					txAlreadyInProgress.Add(1)
					return
				}
				if st != protocol.StatusOk {
					if extractTestErrorCode(data) == protocol.ErrCodeRateLimited {
						rateLimitedHits.Add(1)
					}
					continue
				}
				beginsSucceeded.Add(1)

				// Force a failure inside the transaction (either ERR_RATE_LIMITED or duplicate key).
				if err := protocol.WriteCollectionItemSetCommand(conn, col, "existing_key", dupDoc); err != nil {
					t.Errorf("worker %d iter %d WriteCollectionItemSetCommand: %v", workerID, iter, err)
					return
				}
				setSt, _, setData, err := protocol.ReadResponse(conn)
				if err != nil {
					t.Errorf("worker %d iter %d ReadResponse(SET): %v", workerID, iter, err)
					return
				}
				if setSt != protocol.StatusOk && extractTestErrorCode(setData) == protocol.ErrCodeRateLimited {
					rateLimitedHits.Add(1)
				}

				// Immediately send CmdRollback while the ops/sec bucket is completely drained.
				// CmdRollback MUST ALWAYS succeed and NEVER be rate-limited.
				if err := protocol.WriteRollbackCommand(conn); err != nil {
					t.Errorf("worker %d iter %d WriteRollbackCommand: %v", workerID, iter, err)
					return
				}
				rbSt, rbMsg, rbData, err := protocol.ReadResponse(conn)
				if err != nil {
					t.Errorf("worker %d iter %d ReadResponse(ROLLBACK): %v", workerID, iter, err)
					return
				}
				if rbSt != protocol.StatusOk {
					rollbackErrors.Add(1)
					if extractTestErrorCode(rbData) == protocol.ErrCodeRateLimited {
						rollbackRateLimited.Add(1)
					}
					t.Errorf("worker %d iter %d ROLLBACK failed under rate limit: st=%v msg=%q code=%q",
						workerID, iter, rbSt, rbMsg, extractTestErrorCode(rbData))
					return
				}
			}
		}(w)
	}
	close(startCh)
	wg.Wait()

	if rateLimitedHits.Load() == 0 {
		t.Fatalf("expected rate limiter to actively reject some BEGIN/SET operations under MaxOpsPerSec=8, got 0 hits")
	}
	if beginsSucceeded.Load() == 0 {
		t.Fatalf("expected at least one BEGIN to succeed")
	}
	if rollbackRateLimited.Load() != 0 {
		t.Fatalf("CmdRollback must be exempt from rate limiting, got %d ERR_RATE_LIMITED responses", rollbackRateLimited.Load())
	}
	if rollbackErrors.Load() != 0 {
		t.Fatalf("expected 0 ROLLBACK errors, got %d", rollbackErrors.Load())
	}
	if txAlreadyInProgress.Load() != 0 {
		t.Fatalf("expected 0 'transaction is already in progress' errors, got %d", txAlreadyInProgress.Load())
	}
}

func extractTestErrorCode(data []byte) string {
	if len(data) == 0 {
		return ""
	}
	var env struct {
		Code string `bson:"code"`
	}
	if err := bson.Unmarshal(data, &env); err != nil {
		return ""
	}
	return env.Code
}
