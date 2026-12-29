package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"sort"
	"sync"
	"testing"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/protocol"
)

func mustMarshalBSON(t *testing.T, doc bson.M) []byte {
	t.Helper()
	raw, err := bson.Marshal(doc)
	if err != nil {
		t.Fatalf("bson.Marshal(%v): %v", doc, err)
	}
	return raw
}

func extractIDs(t *testing.T, arr any) []string {
	t.Helper()
	rawArr, ok := arr.(bson.A)
	if !ok {
		t.Fatalf("expected bson.A, got %T (%#v)", arr, arr)
	}
	ids := make([]string, 0, len(rawArr))
	for _, el := range rawArr {
		m, ok := el.(bson.M)
		if !ok {
			t.Fatalf("expected bson.M element, got %T (%#v)", el, el)
		}
		id, _ := m["_id"].(string)
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func TestBlock1_EdgeInsertBatchUpsertMixedIDOnlyAndRace(t *testing.T) {
	t.Run("mixed_no_race", func(t *testing.T) {
		var mu sync.Mutex
		var setIDs, updIDs []string
		mgetCalls := 0

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.URL.Path == "/v1/collections/items/mget":
				mu.Lock()
				mgetCalls++
				mu.Unlock()
				raw, _ := bson.Marshal(bson.M{
					"results": bson.A{
						bson.M{"_id": "e_id", "doc": bson.M{"_id": "e_id", "keep": true}},
						bson.M{"_id": "e_upd", "doc": bson.M{"_id": "e_upd", "v": int64(1)}},
					},
					"missing": bson.A{"n1", "n2"},
				})
				w.Header().Set("Content-Type", "application/bson")
				_, _ = w.Write(raw)
			case r.URL.Path == "/v1/rpc":
				raw, _ := io.ReadAll(r.Body)
				var m bson.M
				if err := bson.Unmarshal(raw, &m); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				switch m["op"] {
				case "set_many":
					ids := extractIDs(t, m["docs"])
					mu.Lock()
					setIDs = append(setIDs, ids...)
					mu.Unlock()
					_ = json.NewEncoder(w).Encode(map[string]any{
						"ok":      true,
						"message": fmt.Sprintf("OK: %d items set. 0 duplicates skipped. 0 invalid.", len(ids)),
					})
				case "update_many":
					ids := extractIDs(t, m["items"])
					mu.Lock()
					updIDs = append(updIDs, ids...)
					mu.Unlock()
					_ = json.NewEncoder(w).Encode(map[string]any{
						"ok":      true,
						"message": fmt.Sprintf("OK: %d items updated. 0 failed.", len(ids)),
					})
				default:
					http.Error(w, "unexpected op", http.StatusBadRequest)
				}
			default:
				http.Error(w, "unexpected path", http.StatusNotFound)
			}
		}))
		defer srv.Close()

		cli, err := newEdgeDBClient(srv.URL, "tok", "", "", "", "", false)
		if err != nil {
			t.Fatalf("newEdgeDBClient: %v", err)
		}
		defer cli.Close()

		items := map[string][]byte{
			"e_upd": mustMarshalBSON(t, bson.M{"_id": "e_upd", "v": int64(2)}),
			"e_id":  mustMarshalBSON(t, bson.M{"_id": "e_id"}),
			"n1":    mustMarshalBSON(t, bson.M{"_id": "n1", "v": int64(10)}),
			"n2":    mustMarshalBSON(t, bson.M{"_id": "n2", "v": int64(20)}),
		}
		ins, upd, skp, err := cli.InsertBatch(context.Background(), "items", items, "upsert")
		if err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		if ins != 2 || upd != 1 || skp != 1 || ins+upd+skp != len(items) {
			t.Fatalf("expected ins=2 upd=1 skp=1 (sum=%d), got ins=%d upd=%d skp=%d", len(items), ins, upd, skp)
		}
		if mgetCalls != 1 {
			t.Fatalf("expected 1 mget call, got %d", mgetCalls)
		}
		if !reflect.DeepEqual(setIDs, []string{"n1", "n2"}) {
			t.Fatalf("expected set_many keys [n1 n2], got %v", setIDs)
		}
		if !reflect.DeepEqual(updIDs, []string{"e_upd"}) {
			t.Fatalf("expected update_many keys [e_upd], got %v", updIDs)
		}
	})

	t.Run("mixed_with_partial_race", func(t *testing.T) {
		var mu sync.Mutex
		var setIDs, updIDs []string
		mgetCalls := 0

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.URL.Path == "/v1/collections/items/mget":
				mu.Lock()
				mgetCalls++
				callNum := mgetCalls
				mu.Unlock()
				var resp bson.M
				if callNum == 1 {
					resp = bson.M{
						"results": bson.A{
							bson.M{"_id": "e_id", "doc": bson.M{"_id": "e_id", "keep": true}},
							bson.M{"_id": "e_upd", "doc": bson.M{"_id": "e_upd", "v": int64(1)}},
						},
						"missing": bson.A{"n_ok", "n_race"},
					}
				} else {
					// n_ok matches our inserted doc; n_race holds a concurrent writer's differing doc.
					resp = bson.M{
						"results": bson.A{
							bson.M{"_id": "n_ok", "doc": bson.M{"_id": "n_ok", "v": int64(10)}},
							bson.M{"_id": "n_race", "doc": bson.M{"_id": "n_race", "v": int64(999)}},
						},
						"missing": bson.A{},
					}
				}
				raw, _ := bson.Marshal(resp)
				w.Header().Set("Content-Type", "application/bson")
				_, _ = w.Write(raw)
			case r.URL.Path == "/v1/rpc":
				raw, _ := io.ReadAll(r.Body)
				var m bson.M
				if err := bson.Unmarshal(raw, &m); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				switch m["op"] {
				case "set_many":
					ids := extractIDs(t, m["docs"])
					mu.Lock()
					setIDs = append(setIDs, ids...)
					mu.Unlock()
					_ = json.NewEncoder(w).Encode(map[string]any{
						"ok":      true,
						"message": "OK: 1 items set. 1 duplicates skipped. 0 invalid.",
					})
				case "update_many":
					ids := extractIDs(t, m["items"])
					mu.Lock()
					updIDs = append(updIDs, ids...)
					mu.Unlock()
					_ = json.NewEncoder(w).Encode(map[string]any{
						"ok":      true,
						"message": fmt.Sprintf("OK: %d items updated. 0 failed.", len(ids)),
					})
				default:
					http.Error(w, "unexpected op", http.StatusBadRequest)
				}
			default:
				http.Error(w, "unexpected path", http.StatusNotFound)
			}
		}))
		defer srv.Close()

		cli, err := newEdgeDBClient(srv.URL, "tok", "", "", "", "", false)
		if err != nil {
			t.Fatalf("newEdgeDBClient: %v", err)
		}
		defer cli.Close()

		items := map[string][]byte{
			"e_upd":  mustMarshalBSON(t, bson.M{"_id": "e_upd", "v": int64(2)}),
			"e_id":   mustMarshalBSON(t, bson.M{"_id": "e_id"}),
			"n_ok":   mustMarshalBSON(t, bson.M{"_id": "n_ok", "v": int64(10)}),
			"n_race": mustMarshalBSON(t, bson.M{"_id": "n_race", "v": int64(20)}),
		}
		ins, upd, skp, err := cli.InsertBatch(context.Background(), "items", items, "upsert")
		if err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		if ins != 1 || upd != 2 || skp != 1 || ins+upd+skp != len(items) {
			t.Fatalf("expected ins=1 upd=2 skp=1 (sum=%d), got ins=%d upd=%d skp=%d", len(items), ins, upd, skp)
		}
		if mgetCalls != 2 {
			t.Fatalf("expected 2 mget calls (initial + race disambiguation), got %d", mgetCalls)
		}
		if !reflect.DeepEqual(setIDs, []string{"n_ok", "n_race"}) {
			t.Fatalf("expected set_many keys [n_ok n_race], got %v", setIDs)
		}
		if !reflect.DeepEqual(updIDs, []string{"e_upd", "n_race"}) {
			t.Fatalf("expected update_many keys [e_upd n_race], got %v", updIDs)
		}
	})

	t.Run("accounts_for_invalid_and_failed", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.URL.Path == "/v1/collections/items/mget":
				raw, _ := bson.Marshal(bson.M{
					"results": bson.A{
						bson.M{"_id": "e_fail", "doc": bson.M{"_id": "e_fail", "v": int64(1)}},
						bson.M{"_id": "e_ok", "doc": bson.M{"_id": "e_ok", "v": int64(1)}},
					},
					"missing": bson.A{"n_bad", "n_ok"},
				})
				w.Header().Set("Content-Type", "application/bson")
				_, _ = w.Write(raw)
			case r.URL.Path == "/v1/rpc":
				raw, _ := io.ReadAll(r.Body)
				var m bson.M
				_ = bson.Unmarshal(raw, &m)
				w.Header().Set("Content-Type", "application/json")
				if m["op"] == "set_many" {
					_ = json.NewEncoder(w).Encode(map[string]any{
						"ok":      true,
						"message": "OK: 1 items set. 0 duplicates skipped. 1 invalid.",
					})
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"ok":      true,
					"message": "OK: 1 items updated. 1 failed.",
				})
			}
		}))
		defer srv.Close()

		cli, err := newEdgeDBClient(srv.URL, "tok", "", "", "", "", false)
		if err != nil {
			t.Fatalf("newEdgeDBClient: %v", err)
		}
		defer cli.Close()

		items := map[string][]byte{
			"e_ok":   mustMarshalBSON(t, bson.M{"_id": "e_ok", "v": int64(2)}),
			"e_fail": mustMarshalBSON(t, bson.M{"_id": "e_fail", "v": int64(2)}),
			"n_ok":   mustMarshalBSON(t, bson.M{"_id": "n_ok", "v": int64(3)}),
			"n_bad":  mustMarshalBSON(t, bson.M{"_id": "n_bad", "v": int64(4)}),
		}
		ins, upd, skp, err := cli.InsertBatch(context.Background(), "items", items, "upsert")
		if err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		// invalid (1) + failed (1) are accounted for in skp so totals balance.
		if ins != 1 || upd != 1 || skp != 2 || ins+upd+skp != len(items) {
			t.Fatalf("expected ins=1 upd=1 skp=2 (sum=%d), got ins=%d upd=%d skp=%d", len(items), ins, upd, skp)
		}
	})

	t.Run("all_existing_id_only_makes_no_writes", func(t *testing.T) {
		writeCalls := 0
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/collections/items/mget" {
				raw, _ := bson.Marshal(bson.M{
					"results": bson.A{bson.M{"_id": "only1", "doc": bson.M{"_id": "only1", "x": int64(1)}}},
					"missing": bson.A{},
				})
				w.Header().Set("Content-Type", "application/bson")
				_, _ = w.Write(raw)
				return
			}
			writeCalls++
			http.Error(w, "unexpected write", http.StatusBadRequest)
		}))
		defer srv.Close()

		cli, err := newEdgeDBClient(srv.URL, "tok", "", "", "", "", false)
		if err != nil {
			t.Fatalf("newEdgeDBClient: %v", err)
		}
		defer cli.Close()

		items := map[string][]byte{
			"only1": mustMarshalBSON(t, bson.M{"_id": "only1"}),
		}
		ins, upd, skp, err := cli.InsertBatch(context.Background(), "items", items, "upsert")
		if err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		if ins != 0 || upd != 0 || skp != 1 || writeCalls != 0 {
			t.Fatalf("expected ins=0 upd=0 skp=1 writeCalls=0, got ins=%d upd=%d skp=%d writeCalls=%d", ins, upd, skp, writeCalls)
		}
	})
}

func startMockL4Server(t *testing.T, handler func(cmd protocol.CommandType, conn net.Conn) error) (uri string, certPath string, closeFn func()) {
	t.Helper()
	dir := t.TempDir()
	certPath = filepath.Join(dir, "server.crt")
	keyPath := filepath.Join(dir, "server.key")
	pair := makeSelfSignedCert(t, certPath, keyPath)

	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{pair}})
	if err != nil {
		t.Fatalf("tls.Listen: %v", err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				for {
					cmd, err := protocol.ReadCommandType(c)
					if err != nil {
						return
					}
					switch cmd {
					case protocol.CmdHello:
						if _, err := protocol.ReadHelloCommand(c); err != nil {
							return
						}
						_ = protocol.WriteResponse(c, protocol.StatusOk, "OK", nil)
					case protocol.CmdAuthToken:
						if _, err := protocol.ReadAuthTokenCommand(c); err != nil {
							return
						}
						_ = protocol.WriteResponse(c, protocol.StatusOk, "OK", nil)
					default:
						if err := handler(cmd, c); err != nil {
							return
						}
					}
				}
			}(conn)
		}
	}()
	return "lunadb://127.0.0.1:" + fmt.Sprintf("%d", ln.Addr().(*net.TCPAddr).Port) + "/default?token=testtok", certPath, func() {
		_ = ln.Close()
		<-done
	}
}

func TestBlock1_L4InsertBatchUpsertMixedIDOnlyAndRace(t *testing.T) {
	var mu sync.Mutex
	var ops []string
	var setIDs, updIDs []string
	mgetCalls := 0

	uri, certPath, stop := startMockL4Server(t, func(cmd protocol.CommandType, conn net.Conn) error {
		switch cmd {
		case protocol.CmdCollectionItemGetMany:
			_, _, err := protocol.ReadCollectionItemGetManyCommand(conn)
			if err != nil {
				return err
			}
			mu.Lock()
			ops = append(ops, "mget")
			mgetCalls++
			callNum := mgetCalls
			mu.Unlock()
			var resp bson.M
			if callNum == 1 {
				resp = bson.M{
					"results": bson.A{
						bson.M{"_id": "e_id", "doc": bson.M{"_id": "e_id", "keep": true}},
						bson.M{"_id": "e_upd", "doc": bson.M{"_id": "e_upd", "v": int64(1)}},
					},
					"missing": bson.A{"n_ok", "n_race"},
				}
			} else {
				resp = bson.M{
					"results": bson.A{
						bson.M{"_id": "n_ok", "doc": bson.M{"_id": "n_ok", "v": int64(10)}},
						bson.M{"_id": "n_race", "doc": bson.M{"_id": "n_race", "v": int64(777)}},
					},
					"missing": bson.A{},
				}
			}
			data, _ := bson.Marshal(resp)
			return protocol.WriteResponse(conn, protocol.StatusOk, "OK", data)

		case protocol.CmdCollectionItemSetMany:
			_, payload, err := protocol.ReadCollectionItemSetManyCommand(conn)
			if err != nil {
				return err
			}
			var wrap struct {
				Array []bson.M `bson:"array"`
			}
			if err := bson.Unmarshal(payload, &wrap); err != nil {
				return err
			}
			var ids []string
			for _, d := range wrap.Array {
				id, _ := d["_id"].(string)
				ids = append(ids, id)
			}
			sort.Strings(ids)
			mu.Lock()
			ops = append(ops, "set_many")
			setIDs = append(setIDs, ids...)
			mu.Unlock()
			return protocol.WriteResponse(conn, protocol.StatusOk, "OK: 1 items set. 1 duplicates skipped. 0 invalid.", nil)

		case protocol.CmdCollectionItemUpdateMany:
			_, payload, err := protocol.ReadCollectionItemUpdateManyCommand(conn)
			if err != nil {
				return err
			}
			var wrap struct {
				Array []bson.M `bson:"array"`
			}
			if err := bson.Unmarshal(payload, &wrap); err != nil {
				return err
			}
			var ids []string
			for _, d := range wrap.Array {
				id, _ := d["_id"].(string)
				ids = append(ids, id)
				patch, ok := d["patch"].(bson.M)
				if !ok {
					t.Errorf("expected patch bson.M, got %#v", d["patch"])
				}
				setMap, ok := patch["$set"].(bson.M)
				if !ok {
					t.Errorf("expected patch.$set bson.M, got %#v", patch)
				}
				if _, hasID := setMap["_id"]; hasID {
					t.Errorf("patch.$set must not contain _id: %#v", setMap)
				}
			}
			sort.Strings(ids)
			mu.Lock()
			ops = append(ops, "update_many")
			updIDs = append(updIDs, ids...)
			mu.Unlock()
			return protocol.WriteResponse(conn, protocol.StatusOk, fmt.Sprintf("OK: %d items updated. 0 failed.", len(ids)), nil)

		default:
			return fmt.Errorf("unexpected cmd %d", cmd)
		}
	})
	defer stop()

	cli, err := dialL4DBClientWithRetry(context.Background(), uri, "", "", "", certPath, "", false)
	if err != nil {
		t.Fatalf("dialL4DBClientWithRetry: %v", err)
	}
	defer cli.Close()

	items := map[string][]byte{
		"e_upd":  mustMarshalBSON(t, bson.M{"_id": "e_upd", "v": int64(2)}),
		"e_id":   mustMarshalBSON(t, bson.M{"_id": "e_id"}),
		"n_ok":   mustMarshalBSON(t, bson.M{"_id": "n_ok", "v": int64(10)}),
		"n_race": mustMarshalBSON(t, bson.M{"_id": "n_race", "v": int64(20)}),
	}
	ins, upd, skp, err := cli.InsertBatch(context.Background(), "items", items, "upsert")
	if err != nil {
		t.Fatalf("L4 InsertBatch: %v", err)
	}
	if ins != 1 || upd != 2 || skp != 1 || ins+upd+skp != len(items) {
		t.Fatalf("expected ins=1 upd=2 skp=1 (sum=%d), got ins=%d upd=%d skp=%d", len(items), ins, upd, skp)
	}
	mu.Lock()
	defer mu.Unlock()
	if !reflect.DeepEqual(ops, []string{"mget", "set_many", "mget", "update_many"}) {
		t.Fatalf("unexpected L4 op sequence: %v", ops)
	}
	if !reflect.DeepEqual(setIDs, []string{"n_ok", "n_race"}) {
		t.Fatalf("expected L4 set_many keys [n_ok n_race], got %v", setIDs)
	}
	if !reflect.DeepEqual(updIDs, []string{"e_upd", "n_race"}) {
		t.Fatalf("expected L4 update_many keys [e_upd n_race], got %v", updIDs)
	}
}

func TestBlock1_EnvPrecedence(t *testing.T) {
	tests := []struct {
		name     string
		opts     dbConnectOptions
		env      map[string]string
		wantOK   bool
		wantEdge bool
	}{
		{
			name:     "branch_create_env_prefers_l4_uri_with_userpass",
			env:      map[string]string{"LUNADB_URI": "lunadb://admin:secret@127.0.0.1:5876/default", "LUNADB_EDGE_URL": "https://127.0.0.1:8443", "LUNADB_AUTH_TOKEN": "tok"},
			wantOK:   true,
			wantEdge: false,
		},
		{
			name:     "uri_with_query_token_prefers_l4",
			env:      map[string]string{"LUNADB_URI": "lunadb://127.0.0.1:5876/default?token=abc", "LUNADB_EDGE_URL": "https://127.0.0.1:8443", "LUNADB_AUTH_TOKEN": "tok"},
			wantOK:   true,
			wantEdge: false,
		},
		{
			name:     "uri_without_creds_plus_edge_auth_token_uses_edge",
			env:      map[string]string{"LUNADB_URI": "lunadb://127.0.0.1:5876/default", "LUNADB_EDGE_URL": "https://127.0.0.1:8443", "LUNADB_AUTH_TOKEN": "tok"},
			wantOK:   true,
			wantEdge: true,
		},
		{
			name:     "uri_without_creds_plus_edge_token_uses_edge",
			env:      map[string]string{"LUNADB_URI": "lunadb://127.0.0.1:5876/default", "LUNADB_EDGE_URL": "https://127.0.0.1:8443", "LUNADB_TOKEN": "tok"},
			wantOK:   true,
			wantEdge: true,
		},
		{
			name:     "uri_without_creds_plus_edge_userpass_uses_edge",
			env:      map[string]string{"LUNADB_URI": "lunadb://127.0.0.1:5876/default", "LUNADB_EDGE_URL": "https://127.0.0.1:8443", "LUNADB_USER": "app", "LUNADB_PASSWORD": "pw"},
			wantOK:   true,
			wantEdge: true,
		},
		{
			name:     "uri_user_only_without_pass_plus_edge_token_uses_edge",
			env:      map[string]string{"LUNADB_URI": "lunadb://app@127.0.0.1:5876/default", "LUNADB_EDGE_URL": "https://127.0.0.1:8443", "LUNADB_AUTH_TOKEN": "tok"},
			wantOK:   true,
			wantEdge: true,
		},
		{
			name:     "uri_without_creds_and_no_edge_creds_keeps_l4",
			env:      map[string]string{"LUNADB_URI": "lunadb://127.0.0.1:5876/default", "LUNADB_EDGE_URL": "https://127.0.0.1:8443"},
			wantOK:   true,
			wantEdge: false,
		},
		{
			name:     "malformed_uri_stays_on_l4_to_surface_error",
			env:      map[string]string{"LUNADB_URI": "http://bad-scheme", "LUNADB_EDGE_URL": "https://127.0.0.1:8443", "LUNADB_AUTH_TOKEN": "tok"},
			wantOK:   true,
			wantEdge: false,
		},
		{
			name:     "explicit_edge_flag_overrides_env_uri",
			opts:     dbConnectOptions{EdgeURL: "https://edge.local:8443"},
			env:      map[string]string{"LUNADB_URI": "lunadb://admin:secret@127.0.0.1:5876/default", "LUNADB_AUTH_TOKEN": "tok"},
			wantOK:   true,
			wantEdge: true,
		},
		{
			name:     "explicit_uri_flag_overrides_env_edge",
			opts:     dbConnectOptions{URI: "lunadb://admin:secret@127.0.0.1:5876/default"},
			env:      map[string]string{"LUNADB_EDGE_URL": "https://127.0.0.1:8443", "LUNADB_AUTH_TOKEN": "tok"},
			wantOK:   true,
			wantEdge: false,
		},
		{
			name:     "only_edge_env_uses_edge",
			env:      map[string]string{"LUNADB_EDGE_URL": "https://127.0.0.1:8443", "LUNADB_AUTH_TOKEN": "tok"},
			wantOK:   true,
			wantEdge: true,
		},
		{
			name:   "no_targets_returns_not_ok",
			env:    map[string]string{},
			wantOK: false,
		},
	}

	envKeys := []string{"LUNADB_URI", "LUNADB_EDGE_URL", "LUNADB_AUTH_TOKEN", "LUNADB_TOKEN", "LUNADB_USER", "LUNADB_PASSWORD"}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			for _, k := range envKeys {
				t.Setenv(k, "")
			}
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			useEdge, _, _, _, _, _, ok := resolveDBTransport(tc.opts)
			if ok != tc.wantOK {
				t.Fatalf("ok=%v, want %v", ok, tc.wantOK)
			}
			if ok && useEdge != tc.wantEdge {
				t.Fatalf("useEdge=%v, want %v", useEdge, tc.wantEdge)
			}
		})
	}
}
