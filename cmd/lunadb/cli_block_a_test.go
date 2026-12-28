package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestEdgeWatchHandlesReadyAndEndControlFrames(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		_, _ = io.WriteString(w, `{"type":"ready","resume_token":"v1:c:1:1:0","term":1,"lsn":1}`+"\n")
		_, _ = io.WriteString(w, `{"operation_type":"insert","collection":"items","document_key":"k1","lsn":2,"term":1}`+"\n")
		_, _ = io.WriteString(w, `{"type":"heartbeat","resume_token":"v1:c:1:2:0","term":1,"lsn":2}`+"\n")
		_, _ = io.WriteString(w, `{"type":"end","code":"","error":""}`+"\n")
	}))
	defer srv.Close()

	cli := &edgeDBClient{
		baseURL:    srv.URL,
		authHeader: "Bearer test",
		streamCli:  srv.Client(),
	}
	var events []map[string]any
	err := cli.Watch(context.Background(), map[string]any{"collections": []string{"items"}}, func(ev map[string]any) error {
		events = append(events, ev)
		return nil
	})
	if err != nil {
		t.Fatalf("Watch returned unexpected error: %v", err)
	}
	if len(events) != 1 || events[0]["document_key"] != "k1" {
		t.Fatalf("expected strictly 1 data event (no ready/heartbeat/end), got %+v", events)
	}

	// End frame with error code returns non-nil error.
	srvErr := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		_, _ = io.WriteString(w, `{"type":"end","code":"ERR_RESUME_TOKEN_EXPIRED","error":"expired"}`+"\n")
	}))
	defer srvErr.Close()
	cliErr := &edgeDBClient{baseURL: srvErr.URL, authHeader: "Bearer test", streamCli: srvErr.Client()}
	if err := cliErr.Watch(context.Background(), map[string]any{}, func(ev map[string]any) error { return nil }); err == nil || !strings.Contains(err.Error(), "ERR_RESUME_TOKEN_EXPIRED") {
		t.Fatalf("expected ERR_RESUME_TOKEN_EXPIRED on error end frame, got %v", err)
	}
}

func TestMGetFlagsAlignedAndMutateAndCausalQuery(t *testing.T) {
	var seenQuery map[string]any
	var seenMutate map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/rpc":
			_ = json.NewDecoder(r.Body).Decode(&seenMutate)
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"ok":true,"matched":true,"modified":true,"key":"k1","commit_lsn":7}`)
		case r.URL.Path == "/v1/query":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			seenQuery, _ = body["query"].(map[string]any)
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = io.WriteString(w, `probe`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	// mget must accept --cert and --user (NOT fail flag parsing).
	var outBuf, errBuf bytes.Buffer
	code := runCLI(context.Background(), []string{"mget", "--user", "app", "--cert", "ca.pem", "--edge-url", srv.URL, "items", "k1"}, strings.NewReader(""), &outBuf, &errBuf)
	if strings.Contains(errBuf.String(), "flag provided but not defined") {
		t.Fatalf("mget rejected aligned --user/--cert flags: %s", errBuf.String())
	}
	_ = code

	// mutate subcommand sends op=mutate cleanly.
	outBuf.Reset()
	errBuf.Reset()
	code = runCLI(context.Background(), []string{"mutate", "--edge-url", srv.URL, "--token", "tok", "--collection", "items", "--key", "k1", "--update", `{"$inc":{"n":1}}`}, strings.NewReader(""), &outBuf, &errBuf)
	if code != 0 {
		t.Fatalf("mutate failed (code %d): %s", code, errBuf.String())
	}
	if seenMutate["op"] != "mutate" || seenMutate["key"] != "k1" {
		t.Fatalf("unexpected mutate RPC payload: %+v", seenMutate)
	}

	// query forwards --read-preference and --min-lsn.
	outBuf.Reset()
	errBuf.Reset()
	_ = runCLI(context.Background(), []string{"query", "--edge-url", srv.URL, "--token", "tok", "--collection", "items", "--read-preference", "secondaryPreferred", "--min-lsn", "42", "--query", `{}`}, strings.NewReader(""), &outBuf, &errBuf)
	if seenQuery["read_preference"] != "secondaryPreferred" || seenQuery["min_lsn"] != float64(42) {
		t.Fatalf("expected causal query fields, got %+v", seenQuery)
	}
}
