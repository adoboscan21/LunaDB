package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/protocol"
)

func TestCLIWave1_EdgeInsertBatchDocsAndUpsertFormat(t *testing.T) {
	var mu sync.Mutex
	var ops []string
	var payloads []bson.M

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/collections/users/mget" {
			var req struct {
				Keys []string `json:"keys"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			ops = append(ops, "mget")
			mu.Unlock()
			raw, _ := bson.Marshal(bson.M{
				"results": bson.A{bson.M{"_id": "a", "doc": bson.M{"_id": "a", "name": "old", "n": int64(0)}}},
				"missing": bson.A{"b"},
			})
			w.Header().Set("Content-Type", "application/bson")
			_, _ = w.Write(raw)
			return
		}
		if r.URL.Path != "/v1/rpc" {
			http.Error(w, "unexpected path", http.StatusNotFound)
			return
		}
		raw, _ := io.ReadAll(r.Body)
		var m bson.M
		if err := bson.Unmarshal(raw, &m); err != nil {
			http.Error(w, "bad bson: "+err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		ops = append(ops, m["op"].(string))
		payloads = append(payloads, m)
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		switch m["op"] {
		case "set_many":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":      true,
				"message": "OK: 1 items set. 0 duplicates skipped. 0 invalid.",
			})
		case "update_many":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":      true,
				"message": "OK: 1 items updated. 0 failed.",
			})
		default:
			http.Error(w, "unexpected op", http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	cli, err := newEdgeDBClient(srv.URL, "tok", "", "", "", "", false)
	if err != nil {
		t.Fatalf("newEdgeDBClient: %v", err)
	}
	defer cli.Close()

	d1, _ := bson.Marshal(bson.M{"_id": "a", "name": "alpha", "n": int64(1)})
	d2, _ := bson.Marshal(bson.M{"_id": "b", "name": "beta", "n": int64(2)})
	ins, upd, skp, err := cli.InsertBatch(context.Background(), "users", map[string][]byte{"a": d1, "b": d2}, "upsert")
	if err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if ins != 1 || upd != 1 || skp != 0 {
		t.Fatalf("expected parsed counts ins=1 upd=1 skp=0, got ins=%d upd=%d skp=%d", ins, upd, skp)
	}

	mu.Lock()
	defer mu.Unlock()
	if strings.Join(ops, ",") != "mget,set_many,update_many" {
		t.Fatalf("expected op order mget,set_many,update_many, got %v", ops)
	}
	if len(payloads) != 2 {
		t.Fatalf("expected 2 RPC payloads (set_many + update_many), got %d", len(payloads))
	}

	// 1. set_many sends canonical "docs" (NOT "items") containing only new key "b".
	setMany := payloads[0]
	if setMany["op"] != "set_many" {
		t.Fatalf("expected first op set_many, got %v", setMany["op"])
	}
	if _, hasItems := setMany["items"]; hasItems {
		t.Fatalf("set_many must NOT send legacy 'items' key")
	}
	docs, ok := setMany["docs"].(bson.A)
	if !ok || len(docs) != 1 || docs[0].(bson.M)["_id"] != "b" {
		t.Fatalf("expected set_many 'docs' array containing only 'b', got %#v", setMany["docs"])
	}

	// 2. update_many sends {"_id": "a", "patch": {"$set": docWithoutID}} (only existing key "a", no "_id" inside patch).
	updMany := payloads[1]
	if updMany["op"] != "update_many" {
		t.Fatalf("expected second op update_many, got %v", updMany["op"])
	}
	updItems, ok := updMany["items"].(bson.A)
	if !ok || len(updItems) != 1 {
		t.Fatalf("expected update_many 'items' array of len 1, got %#v", updMany["items"])
	}
	el, ok := updItems[0].(bson.M)
	if !ok || el["_id"] != "a" {
		t.Fatalf("expected update_many item for 'a', got %#v", updItems[0])
	}
	patch, ok := el["patch"].(bson.M)
	if !ok {
		t.Fatalf("missing patch map in update_many item: %#v", el)
	}
	if _, hasID := patch["_id"]; hasID {
		t.Fatalf("patch must not contain _id: %#v", patch)
	}
	setMap, ok := patch["$set"].(bson.M)
	if !ok {
		t.Fatalf("expected patch to use $set operator for CompileUpdateSpec compatibility: %#v", patch)
	}
	if _, hasID := setMap["_id"]; hasID {
		t.Fatalf("patch.$set must not contain _id: %#v", setMap)
	}
}

func TestCLIWave1_EdgeRetryWakingOnReadAndNoBlindWriteRetry(t *testing.T) {
	var readCalls atomic.Int32
	var writeCalls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/mget") {
			if readCalls.Add(1) == 1 {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusServiceUnavailable)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"ok":        false,
					"code":      protocol.ErrCodeEndpointWaking,
					"error":     "waking",
					"retryable": true,
				})
				return
			}
			raw, _ := bson.Marshal(bson.M{
				"ok":      true,
				"results": bson.A{bson.M{"_id": "k1", "doc": bson.M{"_id": "k1", "v": 1}}},
				"missing": bson.A{},
			})
			w.Header().Set("Content-Type", "application/bson")
			_, _ = w.Write(raw)
			return
		}
		// Generic 503 retryable=true on write (Mutate) must NOT be retried!
		writeCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":        false,
			"code":      "ERR_UPSTREAM_UNAVAILABLE",
			"error":     "transient upstream error",
			"retryable": true,
		})
	}))
	defer srv.Close()

	cli, err := newEdgeDBClient(srv.URL, "tok", "", "", "", "", false)
	if err != nil {
		t.Fatalf("newEdgeDBClient: %v", err)
	}
	defer cli.Close()

	docs, missing, err := cli.GetMany(context.Background(), "items", []string{"k1"}, "secondaryPreferred", 9)
	if err != nil {
		t.Fatalf("expected GetMany to retry ERR_ENDPOINT_WAKING and succeed, got: %v", err)
	}
	if len(docs) != 1 || len(missing) != 0 || readCalls.Load() != 2 {
		t.Fatalf("unexpected GetMany result: docs=%d missing=%d calls=%d", len(docs), len(missing), readCalls.Load())
	}

	_, err = cli.Mutate(context.Background(), "items", "k1", map[string]any{"update": map[string]any{"$inc": map[string]any{"v": 1}}})
	if err == nil {
		t.Fatal("expected Mutate to return error on generic 503")
	}
	if writeCalls.Load() != 1 {
		t.Fatalf("non-idempotent write Mutate must NOT be retried on generic 503, got %d calls", writeCalls.Load())
	}
}

func TestCLIWave1_MGetParsesCausalFlags(t *testing.T) {
	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/collections/orders/mget" {
			http.Error(w, "unexpected path: "+r.URL.Path, http.StatusNotFound)
			return
		}
		_ = json.NewDecoder(r.Body).Decode(&gotBody)
		raw, _ := bson.Marshal(bson.M{
			"ok":      true,
			"results": bson.A{bson.M{"_id": "o1", "doc": bson.M{"_id": "o1", "total": 99}}},
			"missing": bson.A{"o2"},
		})
		w.Header().Set("Content-Type", "application/bson")
		_, _ = w.Write(raw)
	}))
	defer srv.Close()

	var stdout, stderr bytes.Buffer
	code := runCLI(context.Background(), []string{
		"mget",
		"--edge-url", srv.URL,
		"--token", "tok",
		"--read-preference", "secondaryPreferred",
		"--min-lsn", "123",
		"orders", "o1", "o2",
	}, nil, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("lunadb mget failed with exit %d: %s", code, stderr.String())
	}
	if gotBody["read_preference"] != "secondaryPreferred" {
		t.Fatalf("expected read_preference=secondaryPreferred, got %#v", gotBody["read_preference"])
	}
	if gotBody["min_lsn"] != float64(123) {
		t.Fatalf("expected min_lsn=123, got %#v", gotBody["min_lsn"])
	}
}
