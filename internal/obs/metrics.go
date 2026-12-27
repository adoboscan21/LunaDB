package obs

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"runtime"
	"sync/atomic"
	"time"
)

// Metrics holds lock-free runtime counters exposed via Prometheus /metrics and /admin/usage.
type Metrics struct {
	ActiveConnections    atomic.Int64
	TotalConnections     atomic.Uint64
	TotalCommands        atomic.Uint64
	TotalErrors          atomic.Uint64
	TotalSlowQueries     atomic.Uint64
	MVCCConflicts        atomic.Uint64
	UniqueViolations     atomic.Uint64
	SchemaViolations     atomic.Uint64
	ReplicaWritesBlocked atomic.Uint64
	AuthSuccesses        atomic.Uint64
	AuthFailures         atomic.Uint64
	AuthCacheHits        atomic.Uint64
	AuthTokenSuccesses   atomic.Uint64
	QueryLatencySumNs    atomic.Uint64
	QueryCount           atomic.Uint64
	ReplRecordsSent      atomic.Uint64
	ReplRecordsApplied   atomic.Uint64

	// v2.1 Open Core resource & traffic metering counters
	ReadOps             atomic.Uint64
	WriteOps            atomic.Uint64
	DocsRead            atomic.Uint64
	DocsWritten         atomic.Uint64
	LogicalBytesWritten atomic.Uint64
	DocCacheHits        atomic.Uint64
	DocCacheMisses      atomic.Uint64
	DocCacheEvictions   atomic.Uint64
	DocCacheBytes       atomic.Int64
	BytesIn             atomic.Uint64
	BytesOut            atomic.Uint64
	QuotaRejections     atomic.Uint64
	RateLimitRejections atomic.Uint64
	SuspendedRejections atomic.Uint64
	FencedRejections    atomic.Uint64
}

// Global is the singleton observability registry for the LunaDB server process.
var Global = &Metrics{}

type countingConn struct {
	net.Conn
}

func (c *countingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		Global.BytesIn.Add(uint64(n))
	}
	return n, err
}

func (c *countingConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if n > 0 {
		Global.BytesOut.Add(uint64(n))
	}
	return n, err
}

func (c *countingConn) Unwrap() net.Conn {
	return c.Conn
}

// WrapCountingConn wraps a net.Conn to meter physical network ingress and egress bytes atomically.
func WrapCountingConn(conn net.Conn) net.Conn {
	if conn == nil {
		return nil
	}
	if _, already := conn.(*countingConn); already {
		return conn
	}
	return &countingConn{Conn: conn}
}

// EngineMetricsSnapshot carries live storage & replication state into /metrics and /readyz.
type EngineMetricsSnapshot struct {
	Ready              bool   `json:"ready"`
	Role               string `json:"role"`
	ClusterID          string `json:"cluster_id"`
	Term               uint64 `json:"term"`
	LastLSN            uint64 `json:"last_lsn"`
	ActiveTransactions int64  `json:"active_transactions"`
	CommitLogEntries   int    `json:"commit_log_entries"`
	DiskUsedBytes      int64  `json:"disk_used_bytes"`
	MemTableBytes      uint64 `json:"memtable_bytes"`
	DiskReadOnly       bool   `json:"disk_read_only"`
	Suspended          bool   `json:"suspended"`
	Fenced             bool   `json:"fenced"`
	FreeDiskBytes      uint64 `json:"free_disk_bytes"`
	ReplicaAppliedLSN  uint64 `json:"replica_applied_lsn"`
	ConnectedReplicas  int    `json:"connected_replicas"`
}

// AdminServer serves /metrics, /healthz, and /readyz on an optional administrative bind address.
type AdminServer struct {
	srv      *http.Server
	listener net.Listener
}

// StartAdminServer binds and starts the Prometheus/health HTTP endpoint.
func StartAdminServer(addr string, snapshotFn func() EngineMetricsSnapshot) (*AdminServer, error) {
	if addr == "" {
		return nil, nil
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("failed to bind admin metrics server on %s: %w", addr, err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":  "ok",
			"version": "3.0.0",
		})
	})

	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		snap := snapshotFn()
		status := http.StatusOK
		if !snap.Ready || snap.DiskReadOnly || snap.Suspended || snap.Fenced {
			status = http.StatusServiceUnavailable
		}
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(snap)
	})

	mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		snap := snapshotFn()
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)

		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		fmt.Fprintf(w, "# HELP lunadb_active_connections Current number of active client connections.\n")
		fmt.Fprintf(w, "# TYPE lunadb_active_connections gauge\n")
		fmt.Fprintf(w, "lunadb_active_connections %d\n", Global.ActiveConnections.Load())

		fmt.Fprintf(w, "# HELP lunadb_connections_total Total accepted client connections.\n")
		fmt.Fprintf(w, "# TYPE lunadb_connections_total counter\n")
		fmt.Fprintf(w, "lunadb_connections_total %d\n", Global.TotalConnections.Load())

		fmt.Fprintf(w, "# HELP lunadb_commands_total Total protocol commands processed.\n")
		fmt.Fprintf(w, "# TYPE lunadb_commands_total counter\n")
		fmt.Fprintf(w, "lunadb_commands_total %d\n", Global.TotalCommands.Load())

		fmt.Fprintf(w, "# HELP lunadb_errors_total Total non-OK command responses.\n")
		fmt.Fprintf(w, "# TYPE lunadb_errors_total counter\n")
		fmt.Fprintf(w, "lunadb_errors_total %d\n", Global.TotalErrors.Load())

		fmt.Fprintf(w, "# HELP lunadb_slow_queries_total Total queries exceeding slow query threshold.\n")
		fmt.Fprintf(w, "# TYPE lunadb_slow_queries_total counter\n")
		fmt.Fprintf(w, "lunadb_slow_queries_total %d\n", Global.TotalSlowQueries.Load())

		fmt.Fprintf(w, "# HELP lunadb_mvcc_conflicts_total Total MVCC write-write conflicts detected.\n")
		fmt.Fprintf(w, "# TYPE lunadb_mvcc_conflicts_total counter\n")
		fmt.Fprintf(w, "lunadb_mvcc_conflicts_total %d\n", Global.MVCCConflicts.Load())

		fmt.Fprintf(w, "# HELP lunadb_unique_violations_total Total UNIQUE constraint violations.\n")
		fmt.Fprintf(w, "# TYPE lunadb_unique_violations_total counter\n")
		fmt.Fprintf(w, "lunadb_unique_violations_total %d\n", Global.UniqueViolations.Load())

		fmt.Fprintf(w, "# HELP lunadb_schema_violations_total Total collection schema violations.\n")
		fmt.Fprintf(w, "# TYPE lunadb_schema_violations_total counter\n")
		fmt.Fprintf(w, "lunadb_schema_violations_total %d\n", Global.SchemaViolations.Load())

		fmt.Fprintf(w, "# HELP lunadb_replica_writes_blocked_total Total write attempts rejected on read-only replicas.\n")
		fmt.Fprintf(w, "# TYPE lunadb_replica_writes_blocked_total counter\n")
		fmt.Fprintf(w, "lunadb_replica_writes_blocked_total %d\n", Global.ReplicaWritesBlocked.Load())

		fmt.Fprintf(w, "# HELP lunadb_auth_successes_total Total successful password authentications.\n")
		fmt.Fprintf(w, "# TYPE lunadb_auth_successes_total counter\n")
		fmt.Fprintf(w, "lunadb_auth_successes_total %d\n", Global.AuthSuccesses.Load())

		fmt.Fprintf(w, "# HELP lunadb_auth_failures_total Total failed authentication attempts.\n")
		fmt.Fprintf(w, "# TYPE lunadb_auth_failures_total counter\n")
		fmt.Fprintf(w, "lunadb_auth_failures_total %d\n", Global.AuthFailures.Load())

		fmt.Fprintf(w, "# HELP lunadb_auth_cache_hits_total Total bcrypt LRU verification cache hits.\n")
		fmt.Fprintf(w, "# TYPE lunadb_auth_cache_hits_total counter\n")
		fmt.Fprintf(w, "lunadb_auth_cache_hits_total %d\n", Global.AuthCacheHits.Load())

		fmt.Fprintf(w, "# HELP lunadb_auth_token_successes_total Total Fast-Auth HMAC token authentications.\n")
		fmt.Fprintf(w, "# TYPE lunadb_auth_token_successes_total counter\n")
		fmt.Fprintf(w, "lunadb_auth_token_successes_total %d\n", Global.AuthTokenSuccesses.Load())

		fmt.Fprintf(w, "# HELP lunadb_queries_total Total collection queries executed.\n")
		fmt.Fprintf(w, "# TYPE lunadb_queries_total counter\n")
		fmt.Fprintf(w, "lunadb_queries_total %d\n", Global.QueryCount.Load())

		fmt.Fprintf(w, "# HELP lunadb_query_latency_nanoseconds_total Cumulative query execution time in nanoseconds.\n")
		fmt.Fprintf(w, "# TYPE lunadb_query_latency_nanoseconds_total counter\n")
		fmt.Fprintf(w, "lunadb_query_latency_nanoseconds_total %d\n", Global.QueryLatencySumNs.Load())

		fmt.Fprintf(w, "# HELP lunadb_repl_records_sent_total Total WAL replication records streamed to replicas.\n")
		fmt.Fprintf(w, "# TYPE lunadb_repl_records_sent_total counter\n")
		fmt.Fprintf(w, "lunadb_repl_records_sent_total %d\n", Global.ReplRecordsSent.Load())

		fmt.Fprintf(w, "# HELP lunadb_repl_records_applied_total Total WAL replication records applied on replica.\n")
		fmt.Fprintf(w, "# TYPE lunadb_repl_records_applied_total counter\n")
		fmt.Fprintf(w, "lunadb_repl_records_applied_total %d\n", Global.ReplRecordsApplied.Load())

		fmt.Fprintf(w, "# HELP lunadb_logical_bytes_written_total Cumulative logical batch bytes committed to storage.\n")
		fmt.Fprintf(w, "# TYPE lunadb_logical_bytes_written_total counter\n")
		fmt.Fprintf(w, "lunadb_logical_bytes_written_total %d\n", Global.LogicalBytesWritten.Load())

		fmt.Fprintf(w, "# HELP lunadb_quota_rejections_total Total operations rejected due to quota enforcement.\n")
		fmt.Fprintf(w, "# TYPE lunadb_quota_rejections_total counter\n")
		fmt.Fprintf(w, "lunadb_quota_rejections_total %d\n", Global.QuotaRejections.Load())

		fmt.Fprintf(w, "# HELP lunadb_rate_limit_rejections_total Total operations rejected by MaxOpsPerSec token bucket.\n")
		fmt.Fprintf(w, "# TYPE lunadb_rate_limit_rejections_total counter\n")
		fmt.Fprintf(w, "lunadb_rate_limit_rejections_total %d\n", Global.RateLimitRejections.Load())

		fmt.Fprintf(w, "# HELP lunadb_suspended_rejections_total Total operations rejected while instance is suspended.\n")
		fmt.Fprintf(w, "# TYPE lunadb_suspended_rejections_total counter\n")
		fmt.Fprintf(w, "lunadb_suspended_rejections_total %d\n", Global.SuspendedRejections.Load())

		fmt.Fprintf(w, "# HELP lunadb_fenced_rejections_total Total writes rejected due to expired or fenced primary lease.\n")
		fmt.Fprintf(w, "# TYPE lunadb_fenced_rejections_total counter\n")
		fmt.Fprintf(w, "lunadb_fenced_rejections_total %d\n", Global.FencedRejections.Load())

		fmt.Fprintf(w, "# HELP lunadb_storage_last_lsn Latest committed replication LSN.\n")
		fmt.Fprintf(w, "# TYPE lunadb_storage_last_lsn gauge\n")
		fmt.Fprintf(w, "lunadb_storage_last_lsn %d\n", snap.LastLSN)

		fmt.Fprintf(w, "# HELP lunadb_storage_active_transactions Current open MVCC transactions.\n")
		fmt.Fprintf(w, "# TYPE lunadb_storage_active_transactions gauge\n")
		fmt.Fprintf(w, "lunadb_storage_active_transactions %d\n", snap.ActiveTransactions)

		fmt.Fprintf(w, "# HELP lunadb_storage_commit_log_entries Current entries in MVCC conflict commitLog.\n")
		fmt.Fprintf(w, "# TYPE lunadb_storage_commit_log_entries gauge\n")
		fmt.Fprintf(w, "lunadb_storage_commit_log_entries %d\n", snap.CommitLogEntries)

		fmt.Fprintf(w, "# HELP lunadb_storage_disk_free_bytes Available bytes on data directory filesystem.\n")
		fmt.Fprintf(w, "# TYPE lunadb_storage_disk_free_bytes gauge\n")
		fmt.Fprintf(w, "lunadb_storage_disk_free_bytes %d\n", snap.FreeDiskBytes)

		fmt.Fprintf(w, "# HELP lunadb_storage_disk_used_bytes Total bytes used by SSTables and active MemTables.\n")
		fmt.Fprintf(w, "# TYPE lunadb_storage_disk_used_bytes gauge\n")
		fmt.Fprintf(w, "lunadb_storage_disk_used_bytes %d\n", snap.DiskUsedBytes)

		fmt.Fprintf(w, "# HELP lunadb_storage_memtable_bytes Current active MemTable size in bytes.\n")
		fmt.Fprintf(w, "# TYPE lunadb_storage_memtable_bytes gauge\n")
		fmt.Fprintf(w, "lunadb_storage_memtable_bytes %d\n", snap.MemTableBytes)

		fmt.Fprintf(w, "# HELP lunadb_storage_term Current replication/failover timeline term.\n")
		fmt.Fprintf(w, "# TYPE lunadb_storage_term gauge\n")
		fmt.Fprintf(w, "lunadb_storage_term %d\n", snap.Term)

		fmt.Fprintf(w, "# HELP lunadb_read_ops_total Total storage read operations.\n")
		fmt.Fprintf(w, "# TYPE lunadb_read_ops_total counter\n")
		fmt.Fprintf(w, "lunadb_read_ops_total %d\n", Global.ReadOps.Load())

		fmt.Fprintf(w, "# HELP lunadb_write_ops_total Total storage write operations.\n")
		fmt.Fprintf(w, "# TYPE lunadb_write_ops_total counter\n")
		fmt.Fprintf(w, "lunadb_write_ops_total %d\n", Global.WriteOps.Load())

		fmt.Fprintf(w, "# HELP lunadb_docs_read_total Total documents read.\n")
		fmt.Fprintf(w, "# TYPE lunadb_docs_read_total counter\n")
		fmt.Fprintf(w, "lunadb_docs_read_total %d\n", Global.DocsRead.Load())

		fmt.Fprintf(w, "# HELP lunadb_docs_written_total Total documents written or deleted.\n")
		fmt.Fprintf(w, "# TYPE lunadb_docs_written_total counter\n")
		fmt.Fprintf(w, "lunadb_docs_written_total %d\n", Global.DocsWritten.Load())

		fmt.Fprintf(w, "# HELP lunadb_doc_cache_hits_total Total hot document cache hits.\n")
		fmt.Fprintf(w, "# TYPE lunadb_doc_cache_hits_total counter\n")
		fmt.Fprintf(w, "lunadb_doc_cache_hits_total %d\n", Global.DocCacheHits.Load())

		fmt.Fprintf(w, "# HELP lunadb_doc_cache_misses_total Total hot document cache misses.\n")
		fmt.Fprintf(w, "# TYPE lunadb_doc_cache_misses_total counter\n")
		fmt.Fprintf(w, "lunadb_doc_cache_misses_total %d\n", Global.DocCacheMisses.Load())

		fmt.Fprintf(w, "# HELP lunadb_doc_cache_evictions_total Total hot document cache evictions.\n")
		fmt.Fprintf(w, "# TYPE lunadb_doc_cache_evictions_total counter\n")
		fmt.Fprintf(w, "lunadb_doc_cache_evictions_total %d\n", Global.DocCacheEvictions.Load())

		fmt.Fprintf(w, "# HELP lunadb_doc_cache_bytes Current memory used by hot document cache.\n")
		fmt.Fprintf(w, "# TYPE lunadb_doc_cache_bytes gauge\n")
		fmt.Fprintf(w, "lunadb_doc_cache_bytes %d\n", Global.DocCacheBytes.Load())

		fmt.Fprintf(w, "# HELP lunadb_network_bytes_in_total Total TCP bytes received from clients.\n")
		fmt.Fprintf(w, "# TYPE lunadb_network_bytes_in_total counter\n")
		fmt.Fprintf(w, "lunadb_network_bytes_in_total %d\n", Global.BytesIn.Load())

		fmt.Fprintf(w, "# HELP lunadb_network_bytes_out_total Total TCP bytes sent to clients.\n")
		fmt.Fprintf(w, "# TYPE lunadb_network_bytes_out_total counter\n")
		fmt.Fprintf(w, "lunadb_network_bytes_out_total %d\n", Global.BytesOut.Load())

		diskRO := 0
		if snap.DiskReadOnly {
			diskRO = 1
		}
		fmt.Fprintf(w, "# HELP lunadb_storage_disk_readonly 1 if anti-ENOSPC read-only mode is active.\n")
		fmt.Fprintf(w, "# TYPE lunadb_storage_disk_readonly gauge\n")
		fmt.Fprintf(w, "lunadb_storage_disk_readonly %d\n", diskRO)

		fmt.Fprintf(w, "# HELP lunadb_repl_connected_replicas Number of active streaming replicas.\n")
		fmt.Fprintf(w, "# TYPE lunadb_repl_connected_replicas gauge\n")
		fmt.Fprintf(w, "lunadb_repl_connected_replicas %d\n", snap.ConnectedReplicas)

		fmt.Fprintf(w, "# HELP lunadb_repl_applied_lsn Last LSN applied by this replica node.\n")
		fmt.Fprintf(w, "# TYPE lunadb_repl_applied_lsn gauge\n")
		fmt.Fprintf(w, "lunadb_repl_applied_lsn %d\n", snap.ReplicaAppliedLSN)

		fmt.Fprintf(w, "# HELP lunadb_process_goroutines Number of Go goroutines.\n")
		fmt.Fprintf(w, "# TYPE lunadb_process_goroutines gauge\n")
		fmt.Fprintf(w, "lunadb_process_goroutines %d\n", runtime.NumGoroutine())

		fmt.Fprintf(w, "# HELP lunadb_process_heap_alloc_bytes Live Go heap allocation in bytes.\n")
		fmt.Fprintf(w, "# TYPE lunadb_process_heap_alloc_bytes gauge\n")
		fmt.Fprintf(w, "lunadb_process_heap_alloc_bytes %d\n", ms.HeapAlloc)
	})

	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      10 * time.Second,
	}

	go func() {
		if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
			slog.Error("Admin metrics HTTP server stopped with error", "error", err)
		}
	}()
	slog.Info("Observability HTTP server listening", "addr", ln.Addr().String())
	return &AdminServer{srv: srv, listener: ln}, nil
}

// Addr returns the bound listener address.
func (a *AdminServer) Addr() string {
	if a == nil || a.listener == nil {
		return ""
	}
	return a.listener.Addr().String()
}

// Close shuts down the admin HTTP server cleanly.
func (a *AdminServer) Close() error {
	if a == nil || a.srv == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return a.srv.Shutdown(ctx)
}
