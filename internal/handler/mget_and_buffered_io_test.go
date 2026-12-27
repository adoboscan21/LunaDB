package handler

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/protocol"
)

func TestPhase1_MGetCallerOrderDedupTXAndRBAC(t *testing.T) {
	env := setupHandlerTestEnv(t)
	conn, cleanup := env.startSession(t, false)
	defer cleanup()

	if st, msg := authClient(t, conn, "admin", "adminpass"); st != protocol.StatusOk {
		t.Fatalf("admin login failed: %v %s", st, msg)
	}

	// Non-existent collection must return empty results + missing without creating the collection!
	if err := protocol.WriteCollectionItemGetManyCommand(conn, "ghost_mget", []string{"a", "b", "a"}); err != nil {
		t.Fatalf("WriteCollectionItemGetManyCommand: %v", err)
	}
	st, msg, data := readClientResponse(t, conn)
	if st != protocol.StatusOk || msg != "OK" {
		t.Fatalf("ghost mget failed: st=%v msg=%s", st, msg)
	}
	if env.cm.CollectionExists("ghost_mget") {
		t.Fatal("MGET illegally auto-created non-existent collection")
	}
	var ghostOut struct {
		Results []struct {
			ID  string `bson:"_id"`
			Doc bson.M `bson:"doc"`
		} `bson:"results"`
		Missing []string `bson:"missing"`
	}
	if err := bson.Unmarshal(data, &ghostOut); err != nil {
		t.Fatalf("Unmarshal ghostOut: %v", err)
	}
	if len(ghostOut.Results) != 0 || len(ghostOut.Missing) != 2 || ghostOut.Missing[0] != "a" || ghostOut.Missing[1] != "b" {
		t.Fatalf("unexpected ghostOut: %+v", ghostOut)
	}

	// Seed docs
	for _, item := range []struct {
		k string
		v int64
	}{{"k3", 3}, {"k1", 1}, {"k2", 2}} {
		b, _ := bson.Marshal(bson.M{"v": item.v})
		_ = protocol.WriteCollectionItemSetCommand(conn, "mget_col", item.k, b)
		if stS, _, _ := readClientResponse(t, conn); stS != protocol.StatusOk {
			t.Fatalf("seed %s failed: %v", item.k, stS)
		}
	}

	// Caller order preserved & deduplicated (k3, miss1, k1, k3, k2, miss2)
	if err := protocol.WriteCollectionItemGetManyCommand(conn, "mget_col", []string{"k3", "miss1", "k1", "k3", "k2", "miss2"}); err != nil {
		t.Fatalf("WriteCollectionItemGetManyCommand: %v", err)
	}
	st, msg, data = readClientResponse(t, conn)
	if st != protocol.StatusOk || msg != "OK" {
		t.Fatalf("mget failed: st=%v msg=%s", st, msg)
	}
	var out struct {
		Results []struct {
			ID  string `bson:"_id"`
			Doc bson.M `bson:"doc"`
		} `bson:"results"`
		Missing []string `bson:"missing"`
	}
	if err := bson.Unmarshal(data, &out); err != nil {
		t.Fatalf("Unmarshal mget: %v", err)
	}
	if len(out.Results) != 3 || out.Results[0].ID != "k3" || out.Results[1].ID != "k1" || out.Results[2].ID != "k2" {
		t.Fatalf("expected caller order [k3 k1 k2], got %+v", out.Results)
	}
	if len(out.Missing) != 2 || out.Missing[0] != "miss1" || out.Missing[1] != "miss2" {
		t.Fatalf("expected missing [miss1 miss2], got %v", out.Missing)
	}

	// TX RYW: Set k4, Mutate k1, Delete k2 -> MGET inside TX reflects uncommitted state!
	_ = protocol.WriteBeginExCommand(conn, nil)
	if stB, _, _ := readClientResponse(t, conn); stB != protocol.StatusOk {
		t.Fatalf("BEGIN_EX failed: %v", stB)
	}
	k4, _ := bson.Marshal(bson.M{"v": int64(4)})
	_ = protocol.WriteCollectionItemSetCommand(conn, "mget_col", "k4", k4)
	_, _, _ = readClientResponse(t, conn)
	mutK1, _ := bson.Marshal(bson.M{"update": bson.M{"$inc": bson.M{"v": int64(99)}}})
	_ = protocol.WriteCollectionItemMutateCommand(conn, "mget_col", "k1", mutK1)
	_, _, _ = readClientResponse(t, conn)
	_ = protocol.WriteCollectionItemDeleteCommand(conn, "mget_col", "k2")
	_, _, _ = readClientResponse(t, conn)

	_ = protocol.WriteCollectionItemGetManyCommand(conn, "mget_col", []string{"k4", "k1", "k2"})
	stTx, _, dataTx := readClientResponse(t, conn)
	if stTx != protocol.StatusOk {
		t.Fatalf("TX mget failed: %v", stTx)
	}
	var txOut struct {
		Results []struct {
			ID  string `bson:"_id"`
			Doc bson.M `bson:"doc"`
		} `bson:"results"`
		Missing []string `bson:"missing"`
	}
	_ = bson.Unmarshal(dataTx, &txOut)
	if len(txOut.Results) != 2 || txOut.Results[0].ID != "k4" || txOut.Results[1].ID != "k1" || txOut.Results[1].Doc["v"] != int64(100) {
		t.Fatalf("unexpected TX RYW mget results: %+v", txOut)
	}
	if len(txOut.Missing) != 1 || txOut.Missing[0] != "k2" {
		t.Fatalf("expected k2 missing inside TX, got %v", txOut.Missing)
	}
	_ = protocol.WriteRollbackCommand(conn)
	_, _, _ = readClientResponse(t, conn)

	// RBAC check: reader only has "public" read, not "mget_col".
	rConn, rClean := env.startSession(t, false)
	defer rClean()
	if stR, _ := authClient(t, rConn, "reader", "readpass"); stR != protocol.StatusOk {
		t.Fatalf("reader auth failed")
	}
	_ = protocol.WriteCollectionItemGetManyCommand(rConn, "mget_col", []string{"k1"})
	if stUnauth, _, _ := readClientResponse(t, rConn); stUnauth != protocol.StatusUnauthorized {
		t.Fatalf("expected StatusUnauthorized for reader on mget_col, got %v", stUnauth)
	}

	// MaxMGetKeys over-limit frame closes desynced socket cleanly.
	var attack [1 + 4 + 1 + 4]byte
	attack[0] = byte(protocol.CmdCollectionItemGetMany)
	protocol.ByteOrder.PutUint32(attack[1:5], 1)
	attack[5] = 'x'
	binary.LittleEndian.PutUint32(attack[6:10], protocol.MaxMGetKeys+1)
	_, _ = conn.Write(attack[:])
	if stLim, _, _ := readClientResponse(t, conn); stLim != protocol.StatusBadCommand {
		t.Fatalf("expected StatusBadCommand for >MaxMGetKeys, got %v", stLim)
	}
	var probe [1]byte
	if _, err := conn.Read(probe[:]); !errors.Is(err, io.EOF) && err == nil {
		t.Fatal("expected server to close socket after >MaxMGetKeys framing error")
	}
}

func TestPhase1_BufferedIOPipelinedGetMGetSetAndWatchUpgrade(t *testing.T) {
	env := setupHandlerTestEnv(t)
	conn, cleanup := env.startSession(t, false)
	defer cleanup()

	if st, msg := authClient(t, conn, "admin", "adminpass"); st != protocol.StatusOk {
		t.Fatalf("admin login failed: %v %s", st, msg)
	}

	// Pipeline SET + GET + MGET back-to-back into a single write buffer to verify bufio.Reader/Writer framing.
	var pipe []byte
	var tmp []byte
	type writerFn func(io.Writer) error
	docB, _ := bson.Marshal(bson.M{"name": "pipe-1"})
	for _, fn := range []writerFn{
		func(w io.Writer) error { return protocol.WriteCollectionItemSetCommand(w, "pipe_col", "p1", docB) },
		func(w io.Writer) error { return protocol.WriteCollectionItemGetCommand(w, "pipe_col", "p1") },
		func(w io.Writer) error { return protocol.WriteCollectionItemGetManyCommand(w, "pipe_col", []string{"p1", "p2"}) },
	} {
		var wBuf io.ReadWriter = &sliceRW{buf: &tmp}
		if err := fn(wBuf); err != nil {
			t.Fatalf("build pipelined command: %v", err)
		}
		pipe = append(pipe, tmp...)
		tmp = tmp[:0]
	}
	if _, err := conn.Write(pipe); err != nil {
		t.Fatalf("write pipeline: %v", err)
	}

	if st, _, _ := readClientResponse(t, conn); st != protocol.StatusOk {
		t.Fatalf("pipelined SET failed: %v", st)
	}
	if st, msg, data := readClientResponse(t, conn); st != protocol.StatusOk || msg != "OK" || len(data) == 0 {
		t.Fatalf("pipelined GET failed: st=%v msg=%q len=%d", st, msg, len(data))
	}
	if st, msg, _ := readClientResponse(t, conn); st != protocol.StatusOk || msg != "OK" {
		t.Fatalf("pipelined MGET failed: st=%v msg=%q", st, msg)
	}

	// Verify Watch upgrade flushes ACK properly with buffered writer.
	wOpts, _ := bson.Marshal(bson.M{"collections": []string{"pipe_col"}, "heartbeat_ms": int32(200)})
	if err := protocol.WriteWatchCommand(conn, wOpts); err != nil {
		t.Fatalf("WriteWatchCommand: %v", err)
	}
	if stW, _, _ := readClientResponse(t, conn); stW != protocol.StatusOk {
		t.Fatalf("WATCH handshake failed: %v", stW)
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	kind, _, err := protocol.ReadWatchSubFrame(conn)
	if err != nil || (kind != protocol.WatchFrameHeartbeat && kind != protocol.WatchFrameEvent) {
		t.Fatalf("expected watch sub-frame after buffered upgrade, kind=%d err=%v", kind, err)
	}
	_ = context.Background()
}

type sliceRW struct{ buf *[]byte }

func (s *sliceRW) Read(_ []byte) (int, error) { return 0, io.EOF }
func (s *sliceRW) Write(p []byte) (int, error) {
	*s.buf = append(*s.buf, p...)
	return len(p), nil
}

var _ net.Conn
