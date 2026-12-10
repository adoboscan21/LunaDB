# LunaDB v2.0

LunaDB is a high-performance, crash-safe, **ACID-compliant document database** written in pure Go (`CGO_ENABLED=0`) with native BSON storage, **MVCC Snapshot Isolation**, industrial secondary indexing, **Primary-Replica WAL streaming**, **Point-in-Time Recovery (PITR)**, mandatory **TLS 1.2+**, and a clean three-binary architecture:

- **`lunadb-server`** (`.`): Core TCP/TLS 1.2+ binary protocol database server (Pebble v2 LSM + MVCC SI + WAL streaming/PITR + optional Prometheus `/metrics`).
- **`lunadb-client`** (`./cmd/client`): Interactive TLS 1.2+ CLI client ([docs/client.md](docs/client.md)).
- **`lunadb-api`** (`./cmd/api`): Standalone, decoupled HTTP/2 + HTTP/1.1 Edge/Serverless gateway backed by a persistent TCP/TLS upstream connection pool to `lunadb-server` ([docs/api.md](docs/api.md)).

---

## Table of Contents

1. [Overview & Internal Architecture](#1-overview--internal-architecture)
2. [Installation, TLS Certificates & Deployment](#2-installation-tls-certificates--deployment)
3. [Complete Configuration Reference (`.env`)](#3-complete-configuration-reference-env)
4. [First Boot, Authentication, Fast-Auth & RBAC](#4-first-boot-authentication-fast-auth--rbac)
5. [Protocol v2 & Complete Functional Reference (Opcodes 1–37)](#5-protocol-v2--complete-functional-reference-opcodes-137)
   - [Collections, Industrial Indexes v2 & Schema Validation](#collections-industrial-indexes-v2--schema-validation)
   - [Single & Bulk CRUD Operations](#single--bulk-crud-operations)
   - [Query Engine, External Sort, Keyset Cursors & EXPLAIN](#query-engine-external-sort-keyset-cursors--explain)
   - [BSON Type Fidelity & Protocol Limits](#bson-type-fidelity--protocol-limits)
   - [MVCC Snapshot Isolation Transactions](#mvcc-snapshot-isolation-transactions)
   - [High Availability (Primary-Replica), Hot Backups & PITR](#high-availability-primary-replica-hot-backups--pitr)
   - [Day-2 Operations & Observability](#day-2-operations--observability)
   - [Standalone HTTP/2 Edge / Serverless Gateway (`cmd/api`)](#standalone-http2-edge--serverless-gateway-cmdapi)
6. [Interactive CLI Client](#6-interactive-cli-client)
7. [Benchmarks: LunaDB v2.0 vs PostgreSQL](#7-benchmarks-lunadb-v20-vs-postgresql)
8. [Official Connectors](#8-official-connectors)

---

## 1. Overview & Internal Architecture

LunaDB v2.0 is built on a single unified **LSM-Tree + WAL** storage engine powered by **CockroachDB Pebble v2** (`github.com/cockroachdb/pebble/v2`, pure Go, zero CGO):

- **Unified Ordered Keyspace (`NewLunaDBComparer` / `"lunadb.v2"`):** Documents (`0x01`), ordered secondary/composite/unique/covering indexes (`0x02`), case-folded prefix indexes (`0x03`), catalog/schemas/statistics/auth metadata (`0x04`), and monotonic LSN replication records (`0x05`) share a single globally ordered LSM keyspace with custom prefix splitting (`Comparer.Split`) for 10-bit Prefix Bloom filters.
- **100% Real Durability & Crash Safety:** Every durable commit executes `pebble.Sync` (`fsync`) with Pebble's native lock-free WAL Group Commit coalescing concurrent writers into sequential disk appends. Every document envelope carries a 22-byte header with a **CRC32C (`crc32.Castagnoli`)** checksum, metadata and backup renames call portable `SyncParentDir()` (`fsync` on parent directories), and an anti-`ENOSPC` safety watermark (`LUNADB_MIN_FREE_DISK_MB`) cleanly switches the node to read-only (`ERR_DISK_FULL`) before exhausting disk space.
- **Explicit Out-of-Core Caching & Compression:** A configurable Clock-Pro block cache (`LUNADB_CACHE_SIZE_MB`) insulates hot keys from sequential scans, paired with per-level Snappy (L0–L4) and Zstd (L5–L6) SSTable block compression, aggressive tombstone compaction, and `DeleteRange` O(1) collection/index removal.
- **MVCC Snapshot Isolation (SI):** Transactions read from a point-in-time `pebble.Snapshot` tracked by an in-flight commit watermark (`inFlight`), guaranteeing zero dirty reads, zero non-repeatable reads, and zero read tearing. Concurrent write-write conflicts are blocked atomically under ascending striped key locks (`4,096` stripes) using a bounded sharded `commitLog` + live `CommitSeq` check, returning `ERR_MVCC_CONFLICT` (First-Committer-Wins).
- **Industrial Indexes v2 & Online DDL:** Supports `UNIQUE` (simple and composite, with configurable `unique_nulls_distinct`), composite multi-field indexes with mixed `ASC`/`DESC` bit-inverted ordering, **Covering Indexes (`include`)** that satisfy projections with zero document reads, **Multikey** (scalar array elements), **Partial** (`partial_filter`), **TTL** (`ttl_seconds` with incremental background expiry), and an automatic case-folded auxiliary index (`_idx_ci_`) for O(1) `LIKE 'prefix%'` range scans. Index creation runs online in 3 phases (`BUILDING` -> paginated `Snapshot` backfill -> `READY`) without Stop-The-World freezes.
- **Scalable Query Execution Beyond RAM:** Cooperative `context.Context` cancellation and per-query memory budgets (`QueryBudget`, `LUNADB_MAX_QUERY_MEMORY_MB`, `LUNADB_MAX_QUERY_DURATION`), **External K-Way Merge Sort** spilling temporary `.run` files to `data/tmp/` when `allow_disk_use: true`, persistent optimizer statistics (`CmdAnalyze` -> `_stats`), **O(log N) Keyset Cursor Pagination** (`after_cursor` / `next_cursor`), O(1)-RAM streaming `COUNT(*)`, and lock-free parallel `GROUP BY` over sub-key ranges.
- **Zero-Downtime Hot Backups, HA Replication & PITR:** `CmdBackup` creates an ephemeral Pebble `Checkpoint()` hardlink snapshot (sub-millisecond, non-blocking), packages a standalone `.tar.zst` archive with a SHA-256 manifest, syncs the parent directory, and immediately deletes the temporary checkpoint directory. Primary nodes stream sequential CRC32C-protected `ReplRecord`s by monotonic LSN to read-only replicas (`async` or `semi_sync`), and optionally archive compressed `.lwal.zst` WAL segments for **Point-in-Time Recovery (PITR)** up to an exact UTC timestamp or LSN.
- **Defense-in-Depth Security:** Mandatory TLS 1.2+ with zero-downtime certificate hot-reload (`SIGHUP` + portable mtime watcher), `TCP_NODELAY` on both client and server sockets, strict pre-auth barrier disconnecting immediately on wire/framing errors, per-IP exponential rate limiting, `bcrypt` with anti-timing dummy hashing, Fast-Auth HMAC-SHA256 session tokens (`CmdAuthToken` / `CmdTokenIssue`) bound to `globalAuthGeneration`, and complete process isolation between `lunadb-server` and the standalone `cmd/api` HTTP/2 gateway.

---

## 2. Installation, TLS Certificates & Deployment

### Prerequisites

- **Go 1.24+** (verified on Go 1.26.1 with `CGO_ENABLED=0` on both Linux and Windows)
- **OpenSSL** (for local TLS certificate generation)

### Build from Source

```bash
# Build all three static binaries (zero CGO)
CGO_ENABLED=0 go build -o lunadb-server .
CGO_ENABLED=0 go build -o lunadb-client ./cmd/client
CGO_ENABLED=0 go build -o lunadb-api ./cmd/api

# Cross-compile for Windows (amd64)
CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -o lunadb-server.exe .
CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -o lunadb-client.exe ./cmd/client
CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -o lunadb-api.exe ./cmd/api
```

### Generate Local TLS Certificates (with SAN)

LunaDB enforces TLS 1.2+ on the binary protocol port and expects `certificates/server.crt` and `certificates/server.key` relative to its working directory:

```bash
mkdir -p certificates
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
  -keyout certificates/server.key \
  -out certificates/server.crt \
  -days 365 \
  -subj "/CN=localhost" \
  -addext "subjectAltName = DNS:localhost,IP:127.0.0.1,IP:::1"
chmod 600 certificates/server.key
```

> **Production guidance:** Always deploy certificates signed by your organization's internal CA or ACME/Let's Encrypt with matching DNS/IP SAN entries. To rotate certificates without dropping active connections, replace `certificates/server.crt` and `certificates/server.key` atomically and send `SIGHUP` (on Unix) or wait up to 30 seconds for the portable mtime watcher to hot-reload the keypair automatically.

### Run Locally

```bash
cp .example.env .env
# Edit .env and set strong LUNADB_ROOT_PASSWORD and LUNADB_ADMIN_PASSWORD
./lunadb-server
```

### Docker & Docker Compose

`Dockerfile` supports independent multi-stage targets for the database server (`--target server`, default) and the standalone HTTP/2 Edge API (`--target api`):

```bash
# Build separate hardened non-root images (CGO_ENABLED=0)
docker build --target server -t lunadb-server:2.0.0 .
docker build --target api -t lunadb-api:2.0.0 .

# Start the full stack (lunadb on :5876 + lunadb-api on :8443 over internal Docker TLS network)
docker compose up -d

# Or start only the core TCP/TLS database server
docker compose up -d lunadb
```

> **Storage format compatibility:** LunaDB v2.0 uses the unified Pebble v2 storage format (`system_metadata.json` with `"format_version": 2, "engine": "pebble"`). If pointed at an incompatible legacy v1 data directory (`format_version < 2`), the server refuses to start with `ErrIncompatibleFormat` without modifying existing files.

---

## 3. Complete Configuration Reference (`.env`)

LunaDB loads `.env` from the current working directory if present; already-exported process environment variables always take precedence.

| Variable | Default | Description |
|---|---|---|
| `LUNADB_PORT` | `:5876` | Bind address (`host:port` or `:port`) for the TLS 1.2+ binary protocol server. |
| `LUNADB_DATA_DIR` | `data` | Root directory for Pebble LSM storage (`pebble/`), `system_metadata.json`, and `tmp/`. |
| `LUNADB_WORKER_POOL_SIZE` | `100` | Maximum concurrent client connections admitted simultaneously (non-blocking rejection when full). |
| `LUNADB_LOG_LEVEL` | `info` | Structured JSON log level: `debug`, `info`, `warn`, or `error`. |
| `LUNADB_LOG_MAX_SIZE_MB` | `100` | Maximum size in MiB of `logs/lunadb.log` before automatic log rotation. |
| `LUNADB_LOG_MAX_BACKUPS` | `5` | Number of rotated log archives retained in `logs/`. |
| `LUNADB_ROOT_PASSWORD` | `root` | Initial password for `root` on first primary bootstrap (strictly `<= 72` UTF-8 bytes; **must be changed in production**). |
| `LUNADB_ADMIN_PASSWORD` | `admin` | Initial password for `admin` on first primary bootstrap (`<= 72` UTF-8 bytes; **must be changed in production**). |
| `LUNADB_SHUTDOWN_TIMEOUT` | `10s` | Graceful shutdown draining deadline for in-flight requests and background workers. |
| `LUNADB_TLS_HANDSHAKE_TIMEOUT` | `10s` | Maximum time allowed for a client TLS handshake. |
| `LUNADB_READ_TIMEOUT` | `30s` | Per-command socket read deadline. |
| `LUNADB_WRITE_TIMEOUT` | `30s` | Per-response socket write deadline. |
| `LUNADB_IDLE_TIMEOUT` | `5m` | Idle connection disconnect timeout. |
| `LUNADB_CACHE_SIZE_MB` | `256` | Pebble Clock-Pro block cache size in MiB. |
| `LUNADB_MEMTABLE_SIZE_MB` | `64` | Pebble MemTable write buffer size in MiB. |
| `LUNADB_MAX_OPEN_FILES` | `1000` | Maximum open SSTable file descriptors in Pebble. |
| `LUNADB_MIN_FREE_DISK_MB` | `512` | Anti-`ENOSPC` free disk space safety watermark in MiB (`0` disables). Rejects writes with `ERR_DISK_FULL` when breached. |
| `LUNADB_MAX_QUERY_MEMORY_MB` | `64` | In-memory budget per query in MiB before rejecting (`ERR_RESOURCE_EXHAUSTED`) or spilling external sort runs (`allow_disk_use: true`). |
| `LUNADB_MAX_QUERY_DURATION` | `30s` | Server-side cooperative timeout ceiling per query (`ERR_TIMEOUT`). |
| `LUNADB_SLOW_QUERY_THRESHOLD` | `100ms` | Logs a structured slow-query warning whenever query execution exceeds this duration. |
| `LUNADB_METRICS_ADDR` | `""` *(disabled)* | Optional bind address (e.g., `127.0.0.1:9100`) serving Prometheus `/metrics`, `/healthz`, and `/readyz`. |
| `LUNADB_AUTH_CACHE_TTL` | `5m` | TTL for the generation-bound LRU cache of verified `bcrypt` credentials (cleared instantly on any auth/password mutation). |
| `LUNADB_TOKEN_SECRET` | `""` *(random)* | Persistent HMAC-SHA256 signing secret for `CmdAuthToken` and `CmdTokenIssue` session tokens (random 32-byte key per boot if empty). |
| `LUNADB_ROLE` | `primary` | Node replication role: `primary` (read/write) or `replica` (read-only WAL stream consumer). |
| `LUNADB_REPL_ENABLED` | `false` | Persists committed batches to `NSRepl (0x05)` (auto-enabled whenever a replica connects or `LUNADB_WAL_ARCHIVE_DIR` is set). |
| `LUNADB_PRIMARY_ADDR` | `""` | Primary server `host:port` dialed by a `replica` node. |
| `LUNADB_REPL_USER` | `""` | Username used by a replica to authenticate to the primary (`root` or `_system:write`). |
| `LUNADB_REPL_PASSWORD` | `""` | Password for `LUNADB_REPL_USER`. |
| `LUNADB_REPL_SYNC_MODE` | `async` | Primary replication commit mode: `async` or `semi_sync` (waits for at least one replica ACK up to `LUNADB_REPL_SYNC_TIMEOUT`). |
| `LUNADB_REPL_SYNC_TIMEOUT` | `5s` | Maximum wait before `semi_sync` falls back to local commit confirmation with a warning log. |
| `LUNADB_REPL_CERT_PATH` | `certificates/server.crt` | CA/server PEM certificate path used by a replica to verify the primary's TLS identity. |
| `LUNADB_REPL_INSECURE_SKIP_VERIFY` | `false` | Disables TLS certificate verification on replica-to-primary connections (testing only). |
| `LUNADB_WAL_ARCHIVE_DIR` | `""` *(disabled)* | Directory where the background PITR archiver writes compressed `.lwal.zst` WAL segments. |
| `LUNADB_RESTORE_FILE` | `""` *(disabled)* | Optional `.tar.zst` backup path restored automatically on startup and atomically renamed to `<file>.restored`. |
| `LUNADB_RESTORE_TARGET_TIME` | `""` | Optional RFC3339 UTC timestamp ceiling for boot-time PITR WAL replay (requires `LUNADB_WAL_ARCHIVE_DIR`). |
| `LUNADB_RESTORE_TARGET_LSN` | `0` | Optional monotonic LSN ceiling for boot-time PITR WAL replay (`0` disables LSN ceiling). |

---

## 4. First Boot, Authentication, Fast-Auth & RBAC

On first startup of a `primary` node, LunaDB bootstraps two default accounts in the protected `_system` collection:

| Account | Default Permissions | Restrictions |
|---|---|---|
| `root` | Full superuser across all collections, `_system`, backups, restore, compaction, password rotation, and replication streams. | **Strictly restricted to localhost** (`127.0.0.1` / `::1`). Remote logins as `root` are rejected. |
| `admin` | `{"*": "write"}` — read/write access on all user collections. | **Isolated from system collections** (`_*`); cannot create users, rotate passwords, or run root-only server maintenance unless explicitly granted `_system:write`. |

### Granular RBAC Permissions

User permission maps are `map[collectionName]level`:
- `"read"` — allows `Get`, `Query` (including target collections in `lookups`), `IndexList`, `SchemaGet`, and `Analyze`.
- `"write"` — implies `"read"` plus `Set`, `Update`, `Delete`, bulk/where mutations, `CollectionCreate`/`Delete`, `IndexCreate`/`Delete`, `SchemaSet`, and transactions.
- `"*"` — wildcard matching all user collections (never matches system collections prefixed with `_`).
- `"_system": "write"` — allows `UserCreate`, `UserUpdate`, and `UserDelete` on non-root accounts.

### Password Limits, Fast-Auth & Instant Session Revocation

- Passwords are hashed with `bcrypt` and strictly validated to **`<= 72` UTF-8 bytes** across `Authenticate`, `UserCreate`, and `ChangeUserPassword`.
- `ChangeUserPassword` is **strictly `root`-only** (from localhost).
- Any user deletion, permission update, or password rotation atomically increments `globalAuthGeneration`, **instantly revoking** every active TCP session, cached `bcrypt` verification entry, and signed HMAC-SHA256 token on the next command.
- **Fast-Auth (`CmdTokenIssue` / `CmdAuthToken`):** An authenticated client can request a short-lived HMAC-SHA256 session token (default 300s) and reuse it on subsequent connections or serverless invocations without paying `bcrypt` CPU latency.

---

## 5. Protocol v2 & Complete Functional Reference (Opcodes 1–37)

LunaDB speaks a compact Little-Endian binary protocol over TLS 1.2+. Protocol v2 is **100% backward compatible** with v1 clients: legacy clients sending opcodes `1..27` directly work seamlessly, while v2 clients send `CmdHello (28)` before authentication to negotiate structured error payloads and discover server role, version, cluster ID, and capabilities.

### Protocol Command Summary

| Opcode | Command | Required Permission | Description |
|---:|---|---|---|
| `1` | `CmdAuthenticate` | Pre-auth | Authenticate with `username` + `password` (`bcrypt` + generation-bound LRU cache). |
| `2` | `CmdCollectionCreate` | `col:write` | Create a collection in the catalog. |
| `3` | `CmdCollectionDelete` | `col:write` | Delete a collection and reclaim all data/index keys via `DeleteRange`. |
| `4` | `CmdCollectionList` | Any authenticated | List all user collections visible to the caller. |
| `5` | `CmdCollectionItemSet` | `col:write` | Insert a document (`MustNotExist`; auto-generates UUID v4 if key is empty). |
| `6` | `CmdCollectionItemSetMany` | `col:write` | Atomic bulk insert (`MustNotExist` per item, deduplicates existing keys). |
| `7` | `CmdCollectionItemGet` | `col:read` | Point lookup by `_id` (supports Read-Your-Own-Writes inside active `Tx`). |
| `8` | `CmdCollectionItemDelete` | `col:write` | Delete a single document and all of its secondary index entries. |
| `9` | `CmdCollectionItemDeleteMany` | `col:write` | Atomic bulk delete (up to `100,000` keys per request). |
| `10` | `CmdCollectionItemUpdate` | `col:write` | Shallow partial patch (preserves `_id` and `created_at`, refreshes `updated_at`). |
| `11` | `CmdCollectionItemList` | `root` | Stream all documents in a collection. |
| `12` | `CmdCollectionQuery` | `col:read` (+ lookup targets) | Full query engine (`filter`, `order_by`, `limit`, `offset`, `projection`, `count`, `distinct`, `group_by`, `aggregations`, `having`, `lookups`, `explain`, `after_cursor`, `max_time_ms`, `allow_disk_use`). |
| `13` | `CmdCollectionIndexCreate` | `col:write` | Create a single-field ascending index with online 3-phase backfill. |
| `14` | `CmdCollectionIndexDelete` | `col:write` | Delete an index by field or name and remove its key ranges. |
| `15` | `CmdCollectionIndexList` | `col:read` | List ready indexes on a collection. |
| `16` | `CmdBegin` | Any authenticated | Start an MVCC Snapshot Isolation transaction. |
| `17` | `CmdCommit` | Active `Tx` | Atomically validate MVCC write-write conflicts and commit via `pebble.Sync`. |
| `18` | `CmdRollback` | Active `Tx` | Discard staged writes and release the Pebble snapshot. |
| `19` | `CmdChangeUserPassword` | `root` (localhost) | Rotate a user's password and invalidate active sessions. |
| `20` | `CmdUserCreate` | `root` or `_system:write` | Create a new RBAC user. |
| `21` | `CmdUserDelete` | `root` or `_system:write` | Delete a non-root user and revoke active sessions. |
| `22` | `CmdUserUpdate` | `root` or `_system:write` | Replace a non-root user's permissions map and revoke sessions. |
| `23` | `CmdBackup` | `root` | Trigger a non-blocking online `.tar.zst` backup with SHA-256 manifest. |
| `24` | `CmdRestore` | `root` | Verify SHA-256 and atomically restore a `.tar.zst` archive from `backups/`. |
| `25` | `CmdCollectionItemUpdateMany` | `col:write` | Atomic bulk partial update returning partial `failed_keys` if any keys are missing or violate constraints. |
| `26` | `CmdCollectionUpdateWhere` | `col:write` | Query-matched atomic bulk patch. |
| `27` | `CmdCollectionDeleteWhere` | `col:write` | Query-matched atomic bulk delete. |
| `28` | `CmdHello` | Pre-auth | Negotiate Protocol v2 capabilities (`structured_errors`, `index_v2`, `schema`, `tx_options`, `auth_token`, `cursor`, `analyze`, `compact`). |
| `29` | `CmdIndexCreateEx` | `col:write` | Create an industrial v2 index (`UNIQUE`, composite `ASC/DESC`, covering `include`, `multikey`, `partial_filter`, `ttl_seconds`). |
| `30` | `CmdCollectionSchemaSet` | `col:write` | Set or clear (empty payload) optional BSON schema validation on a collection. |
| `31` | `CmdCollectionSchemaGet` | `col:read` | Retrieve the configured BSON schema (`StatusNotFound` if unset). |
| `32` | `CmdBeginEx` | Any authenticated | Start an MVCC transaction with explicit `TxOptions` (`read_only`, `timeout_ms`, `max_write_bytes`). |
| `33` | `CmdAuthToken` | Pre-auth | Fast-Auth using an HMAC-SHA256 signed session token. |
| `34` | `CmdTokenIssue` | Any authenticated | Issue a signed HMAC-SHA256 session token for the current user (`ttlSeconds`). |
| `35` | `CmdAnalyze` | `col:read` | Compute and persist collection/index statistics (`doc_count`, NDV, MCV, histograms) in `_stats`. |
| `36` | `CmdCompact` | `root` | Trigger online Pebble LSM compaction on a collection or the entire database (empty name). |
| `37` | `CmdReplStream` | `root` or `_system:write` | Upgrade connection to Primary-Replica WAL streaming (`Checkpoint()` snapshot + live LSN records + ACKs). |

### Response Statuses & Structured Error Codes

Every command returns a 1-byte `ResponseStatus` (`1 = OK`, `2 = NOT_FOUND`, `3 = ERROR`, `4 = BAD_COMMAND`, `5 = UNAUTHORIZED`, `6 = BAD_REQUEST`). When Protocol v2 `"structured_errors"` is negotiated, non-OK responses include a BSON `StructuredError` payload (`{ code, message, retryable, details }`):

| Structured Code | Wire Status | Retryable | Meaning |
|---|---|---|---|
| `ERR_MVCC_CONFLICT` | `StatusError` | `true` | Concurrent write-write conflict detected at `Commit` (First-Committer-Wins). |
| `ERR_UNIQUE_VIOLATION` | `StatusBadRequest` | `false` | Insert or update violated a `UNIQUE` simple or composite index. |
| `ERR_SCHEMA_VIOLATION` | `StatusBadRequest` | `false` | Document failed collection BSON schema validation (`mode: "strict"`). |
| `ERR_KEY_EXISTS` | `StatusBadRequest` | `false` | `Set` attempted to overwrite an existing `_id` (`MustNotExist`). |
| `ERR_READ_ONLY_TX` | `StatusBadRequest` | `false` | Write attempted inside a `read_only: true` transaction. |
| `ERR_READ_ONLY_REPLICA` | `StatusError` | `false` | Write or DDL attempted on a node running with `LUNADB_ROLE=replica`. |
| `ERR_RESOURCE_EXHAUSTED` | `StatusError` | `false` | Query exceeded `LUNADB_MAX_QUERY_MEMORY_MB` (with `allow_disk_use: false`) or transaction exceeded `max_write_bytes`. |
| `ERR_TIMEOUT` | `StatusError` | `true` | Query exceeded `max_time_ms` / `LUNADB_MAX_QUERY_DURATION` or transaction timed out. |
| `ERR_DISK_FULL` | `StatusError` | `false` | Free disk space fell below `LUNADB_MIN_FREE_DISK_MB`. |
| `ERR_AUTH_INVALID` | `StatusUnauthorized` | `false` | Invalid credentials, expired token, or session invalidated by `globalAuthGeneration`. |

---

### Collections, Industrial Indexes v2 & Schema Validation

#### Industrial Index Specification (`CmdIndexCreateEx`)

```json
{
  "name": "idx_org_score_cov",
  "fields": [
    { "field": "org", "direction": "asc" },
    { "field": "score", "direction": "desc" }
  ],
  "unique": false,
  "unique_nulls_distinct": true,
  "include": ["email", "tier"],
  "multikey": false,
  "partial_filter": { "field": "active", "op": "=", "value": true },
  "ttl_seconds": 0
}
```

- **`unique` & `unique_nulls_distinct`:** Enforced atomically within the same `pebble.Batch` under striped locks. By default (`unique_nulls_distinct: true`), multiple `null` or missing values are permitted (matching SQL/PostgreSQL `UNIQUE`); set `unique_nulls_distinct: false` to allow at most one `null`.
- **Composite `ASC`/`DESC`:** Bitwise-inverted (`^byte`) encoding for `DESC` fields preserves strict cross-type ordering (`Null < Number (18B exact > 2^53) < String (null-escaped) < Bool < DateTime`) with zero terminator collisions.
- **Covering Indexes (`include`):** Stores projected non-key fields inline inside the index entry value so queries projecting only indexed + included fields + `_id` execute with **zero `NSData` lookups**.
- **Multikey (`multikey: true`):** Indexes each scalar element of an array field (e.g., `tags: ["go", "lsm"]`) so equality and `in` filters use the index directly.
- **Partial (`partial_filter`):** Indexes only documents matching the filter AST, minimizing storage and write amplification.
- **TTL (`ttl_seconds > 0`):** Automatically expires documents whose indexed `DateTime` field is older than `ttl_seconds` via a bounded incremental background worker.

#### Optional BSON Schema Validation (`CmdCollectionSchemaSet`)

```json
{
  "mode": "strict",
  "required": ["email", "price"],
  "properties": {
    "email": { "type": "string" },
    "status": { "type": "string", "enum": ["open", "paid", "void"] },
    "price": { "type": "number", "min": 0, "max": 1000000 }
  },
  "additional_properties": false
}
```

Supported BSON types in `properties.<field>.type`: `"string"`, `"number"`, `"int"`, `"int64"`, `"double"`, `"bool"`, `"date"`, `"array"`, `"object"`, `"binary"`, `"null"`. Set `"mode": "warn"` to log violations without rejecting writes, or pass an empty payload to clear the schema.

---

### Single & Bulk CRUD Operations

- **`Set`:** Strict `MustNotExist` semantics (`ERR_KEY_EXISTS` on duplicate key). Passing an empty key auto-generates a UUID v4 `_id`. Automatically injects `created_at` and `updated_at` UTC timestamps.
- **`Get`:** O(1) Bloom-filtered point lookup in Pebble (`~0.02 ms` p50). Inside an active transaction, serves **Read-Your-Own-Writes** from the transaction write buffer overlaid on the transaction's `pebble.Snapshot`.
- **`Update`:** Shallow top-level merge preserving `_id` and `created_at`, updating `updated_at`, re-validating schema and `UNIQUE` constraints, and updating only modified index entries.
- **`SetMany` / `UpdateMany` / `DeleteMany`:** Each executes as a **single atomic `pebble.Batch` + 1 `fsync`**. `UpdateMany` returns `{ "failed_keys": [...] }` when specific keys are missing or violate constraints while committing valid updates.
- **`UpdateWhere` / `DeleteWhere`:** Evaluates a full `Query` and applies mutations atomically.

---

### Query Engine, External Sort, Keyset Cursors & EXPLAIN

#### Complete `Query` Document Structure

```json
{
  "filter": {
    "and": [
      { "field": "status", "op": "=", "value": "paid" },
      { "field": "amount", "op": "between", "value": [100, 5000] },
      { "field": "meta.tier", "op": "in", "value": ["pro", "enterprise"] },
      { "not": { "field": "code", "op": "like", "value": "TEST%" } }
    ]
  },
  "order_by": [{ "field": "amount", "direction": "desc" }],
  "limit": 50,
  "offset": 0,
  "after_cursor": "",
  "projection": ["_id", "customer_id", "amount", "meta.tier"],
  "lookups": [
    { "from": "customers", "localField": "customer_id", "foreignField": "_id", "as": "customer" }
  ],
  "max_time_ms": 5000,
  "allow_disk_use": true,
  "explain": false
}
```

- **All 11 Leaf Operators:** `=`, `!=`, `>`, `>=`, `<`, `<=`, `like` (case-insensitive: `'prefix%'` uses `_idx_ci_` O(1) range scan; `'%mid%'`, `'%suffix'`, `_` use regex), `in`, `between` (`[low, high]` inclusive), `is null`, `is not null`. All field paths support nested dot notation (`"meta.score"`).
- **All 3 Logical Operators:** `and` (array of sub-filters), `or` (array of sub-filters; uses union Index Merge when branches are indexed), `not` (single sub-filter).
- **`limit` Behavior:** Defaults to `1000` when omitted. Explicitly passing `limit: 0` returns an empty array `[]` cleanly.
- **`projection`:** Explicit field list (including dot-notation paths). `_id` is included only if requested. When all projected fields are covered by the selected index + `include` columns, LunaDB executes a zero-`NSData`-read **Covering Index Scan**.
- **`count`, `distinct`, `group_by` + `aggregations` + `having`:**
  - `count: true` streams counts in O(1) RAM and returns `{"results": {"count": N}}`.
  - `distinct: "field"` uses an index-only fast path when indexed and returns `{"results": [...]}` (always `[]` when empty, never `null`).
  - `group_by` + `aggregations` supports all 5 functions (`count`, `sum`, `avg`, `min`, `max`), post-aggregation `having` filters, and lock-free parallel scanning across Pebble key sub-ranges when unfiltered.
- **1-to-N `lookups`:** Supports single and chained joins. The `as` target field is **always an array** (`[]` when no foreign rows match). Enforces RBAC `read` checks on every referenced collection.
- **Keyset Cursor Pagination (`after_cursor` / `next_cursor`):** For ordered indexed queries, LunaDB emits an opaque `next_cursor` string in the response envelope. Passing it back as `after_cursor` seeks directly into Pebble in **O(log N)** without scanning or skipping `OFFSET` rows.
- **External K-Way Merge Sort (`allow_disk_use`):** When an unindexed `ORDER BY` exceeds `LUNADB_MAX_QUERY_MEMORY_MB`, setting `allow_disk_use: true` spills sorted runs into `data/tmp/` and streams a K-way merge; with `allow_disk_use: false` (default), LunaDB rejects the query cleanly with `ERR_RESOURCE_EXHAUSTED` instead of crashing with OOM.
- **`EXPLAIN` Output Fields:** Setting `"explain": true` returns the execution plan without modifying data, including `strategy` (`Index Scan`, `Covering Index Scan`, `Case-Insensitive Index Scan`, `Index Merge (OR)`, `Index-Only Distinct`, `Full Scan`, etc.), `index_used`, `case_insensitive_index`, `covering_index`, `order_by_index_scan`, `index_only_offset_skip`, `stats_available`, `estimated_doc_count`, `scanned_keys`, and `docs_fetched`.

---

### BSON Type Fidelity & Protocol Limits

- **Strict Type Ordering (Zero Implicit Coercion):** `Null < Number < String < Bool < DateTime`. Numbers (`int32`, `int64`, `float64`) use an exact 18-byte index encoding that preserves full precision for **`int64 > 2^53`** (up to `±9,223,372,036,854,775,807`).
- **Native Types Preserved:** `int64` (`> 2^53`), `float64`, UTF-8/Unicode strings, booleans, UTC `DateTime`, `null`, `Binary`, nested documents, and arrays.

| Protocol Limit | Value | Scope |
|---|---|---|
| Max key / auth field length | `1 KiB` (`1,024 B`) | `_id`, collection names, usernames |
| Max `bcrypt` password length | `72 B` | UTF-8 byte length across Auth / UserCreate / ChangePassword |
| Max pre-auth `CmdHello` payload | `64 KiB` | Pre-auth handshake protection |
| Max pre-auth `CmdAuthToken` length | `4 KiB` | Signed HMAC token cap |
| Max single BSON payload | `32 MiB` | Single document / query / response payload |
| Max decompressed envelope | `64 MiB` | Anti-zip-bomb limit |
| Max `DeleteMany` key count | `100,000` | Bulk delete cap per frame |
| Max total wire frame size | `160 MiB` | Aggregate request/response frame limit |

---

### MVCC Snapshot Isolation Transactions

```text
Begin / BeginEx(TxOptions)
  ├── CollectionItemGet       (Read-Your-Own-Writes overlaid on pebble.Snapshot)
  ├── Set / Update / Delete   (buffered in transaction write-set, capped by max_write_bytes)
  ├── SetMany / UpdateMany / DeleteMany / UpdateWhere / DeleteWhere
  └── Commit (MVCC write-write check + atomic pebble.Sync)  OR  Rollback
```

- **Logical Error vs. Transport Error:** A logical server error inside a transaction (e.g., `StatusNotFound`, `ERR_SCHEMA_VIOLATION`, `ERR_KEY_EXISTS`) keeps the transaction open and the socket alive so the caller can explicitly `Rollback()`. Only a transport/framing error, `StatusBadCommand`, or invalidated session closes the socket and aborts the server-side transaction automatically.
- **First-Committer-Wins:** If two concurrent transactions modify the same key, the first to commit succeeds and the second fails deterministically with `ERR_MVCC_CONFLICT` (`retryable: true`). Official connectors provide `RunInTx` / `runInTx` with automatic exponential jittered retry.

---

### High Availability (Primary-Replica), Hot Backups & PITR

#### Online `.tar.zst` Hot Backups

Running `CmdBackup` (`root` only) creates an ephemeral Pebble `Checkpoint()` (instantaneous hardlinks, zero read/write downtime), compresses it into `backups/backup_YYYYMMDD_HHMMSS.tar.zst` with an embedded SHA-256 `manifest.json`, syncs the parent directory, and removes the temporary checkpoint folder immediately. `CmdRestore` verifies every file's SHA-256 hash in an isolated staging directory before atomically swapping the live Pebble directory.

#### Primary-Replica WAL Streaming

1. **Primary node (`.env`):**
   ```env
   LUNADB_ROLE="primary"
   LUNADB_REPL_ENABLED="true"
   LUNADB_REPL_SYNC_MODE="async"        # or "semi_sync"
   LUNADB_WAL_ARCHIVE_DIR="wal_archive" # optional PITR archiving
   ```
2. **Replica node (`.env`):**
   ```env
   LUNADB_ROLE="replica"
   LUNADB_PRIMARY_ADDR="primary.internal:5876"
   LUNADB_REPL_USER="root"
   LUNADB_REPL_PASSWORD="CHANGE_ME_STRONG_ROOT_PASSWORD"
   LUNADB_REPL_CERT_PATH="certificates/primary-ca.crt"
   ```
- On connect, a fresh replica automatically receives a SHA-256-verified `Checkpoint()` base snapshot followed by continuous CRC32C-checked WAL records (`ReplRecord`) and sends monotonic LSN ACKs.
- Replicas serve full read/query traffic locally and reject all write/DDL commands with `StatusError` + `ERR_READ_ONLY_REPLICA`.

#### Point-in-Time Recovery (PITR)

With `LUNADB_WAL_ARCHIVE_DIR` enabled on the primary, committed WAL records are continuously archived into compressed `lsn_<start>_<end>.lwal.zst` segments. To recover to an exact moment before an accidental write or drop:

```env
LUNADB_RESTORE_FILE="backups/backup_20261210_120000.tar.zst"
LUNADB_WAL_ARCHIVE_DIR="wal_archive"
LUNADB_RESTORE_TARGET_TIME="2026-12-10T12:14:55Z"
# Or target an exact LSN:
# LUNADB_RESTORE_TARGET_LSN=48210
```

On startup, LunaDB verifies and restores the base archive, replays archived WAL segments up to `TargetTime` / `TargetLSN`, atomically renames the backup file to `.restored`, and opens for traffic.

---

### Day-2 Operations & Observability

- **Prometheus & Health Probes (`LUNADB_METRICS_ADDR="127.0.0.1:9100"`):**
  - `GET /metrics` — exports connection gauges, command counters/latencies, MVCC commit/conflict counters, Pebble disk/cache/L0/compaction/free-disk gauges, `lunadb_storage_last_lsn`, and replication counters.
  - `GET /healthz` — liveness probe (`200 OK`).
  - `GET /readyz` — readiness probe (`503` if engine closed or disk-constrained).
- **Zero-Downtime TLS Reload:** `tls.Config.GetCertificate` reloads `certificates/server.crt` + `server.key` on `SIGHUP` (Unix) or automatic 30s mtime detection (Linux & Windows).
- **Rotating Structured Logs:** JSON logs rotate automatically at `LUNADB_LOG_MAX_SIZE_MB` keeping `LUNADB_LOG_MAX_BACKUPS` archives.
- **Slow Query Log:** Queries exceeding `LUNADB_SLOW_QUERY_THRESHOLD` emit structured log entries with collection, strategy, duration, and scan counts.

---

### Standalone HTTP/2 Edge / Serverless Gateway (`cmd/api`)

HTTP/2 and serverless traffic is served by the independent **`lunadb-api`** binary (`./cmd/api`), which connects to `lunadb-server` over a persistent TLS 1.2+ binary connection pool with zero coupling to the Pebble storage engine.

| Endpoint | Method | Auth | Purpose |
|---|---|---|---|
| `/v1/health` | `GET` | None | Probes upstream `lunadb-server` via pre-auth `CmdHello`; returns `{ status, version, role, cluster_id }`. |
| `/v1/auth/token` | `POST` | JSON `{ username, password, ttl_seconds }` or Basic Auth | Exchanges credentials for a fast HMAC-SHA256 `Bearer` session token. |
| `/v1/query` | `POST` | `Bearer <token>` or Basic | Executes `CmdCollectionQuery` (`{ collection, query }`), returning `{ ok, results, next_cursor? }`. |
| `/v1/rpc` | `POST` | `Bearer <token>` or Basic | Executes CRUD, bulk, index, schema, and analysis RPC actions over the persistent TLS pool. |

See **[docs/api.md](docs/api.md)** and **[cmd/api/.example.env](cmd/api/.example.env)** for complete configuration, CLI flags, CORS, and deployment details.

---

## 6. Interactive CLI Client

LunaDB ships with a full-featured interactive TLS CLI (`./cmd/client`) with tab autocompletion, command history (automatically excluding sensitive password/token commands), JSON file/inline payloads, `int64 > 2^53` fidelity, transactions, and all v2 commands (`hello`, `login token`, `token issue`, `begin ex`, `collection index create ex`, `collection schema set/get`, `collection analyze`, `collection compact`).

See the complete guide in **[docs/client.md](docs/client.md)**.

---

## 7. Benchmarks: LunaDB v2.0 vs PostgreSQL

Measured end-to-end by the automated parity & benchmark suite (`LunaDB-test`, scale **`large`**: **50,000 orders, 5,000 customers, 32 concurrent workers**, deterministic seed `20261210`, Go `1.26.1` & Node.js `v22.22.3`, **36/36 functional parity PASS** in both Go and Node.js).

### Fairness Conditions

- **LunaDB v2.0:** Mandatory **TLS 1.2+**, real `pebble.Sync` (`fsync`) + `CRC32C` + MVCC Snapshot Isolation + live replication WAL logging & PITR archiving enabled.
- **PostgreSQL 19.0:** Local **unencrypted TCP (`ssl=off`)**, `synchronous_commit=on`, primary comparison on `id TEXT PRIMARY KEY, doc JSONB NOT NULL` with equivalent typed B-Tree expression indexes (`ANALYZE`d), plus native typed relational tables (`PG Rel`) as reference.

### Large-Scale Comparative Results (50,000 Docs, 32 Workers)

| Scenario | LunaDB Go (ops/s) | LunaDB Go (p50 / p95 ms) | PG JSONB Go (ops/s) | LunaDB NodeJS (ops/s) | PG JSONB NodeJS (ops/s) |
|---|---:|---|---:|---:|---:|
| **Get point lookup by `_id` (PK)** | **47,280** | 0.02 / 0.03 | 18,318 | **18,447** | 7,796 |
| **Mixed 70R/30W concurrent (32w)** | **49,824** | 0.17 / 1.72 | 23,766 | **19,545** | 8,279 |
| **Set concurrent (32w Group Commit)** | **15,017** | 2.00 / 3.43 | 17,568 | **11,108** | 8,429 |
| **SetMany batch (500 docs/batch)** | **147** | 6.36 / 8.71 | 106 | **142** | 80 |
| **UpdateMany batch (100 docs/batch)** | **280** | 3.49 / 4.63 | 263 | **309** | 210 |
| **Query equality indexed** | **16,249** | 0.06 / 0.07 | 6,858 | **6,872** | 4,187 |
| **Query range + ORDER BY + LIMIT/OFFSET** | **9,389** | 0.10 / 0.15 | 1,666 | **4,517** | 1,218 |
| **Query LIKE prefix (case-insensitive idx)** | **10,818** | 0.09 / 0.12 | 1,343 | **5,430** | 1,272 |
| **Query LIKE contains (full scan)** | **624** | 1.60 / 1.79 | 887 | **470** | 32 |
| **Lookup 1-to-N (50 customers -> orders)** | **171** | 5.75 / 6.50 | 23 *(Rel: 55)* | **92** | 22 *(Rel: 51)* |
| **GROUP BY + COUNT/SUM/AVG/MIN/MAX** | **17** | 56.02 / 63.53 | 34 *(Rel: 118)* | **20** | 36 *(Rel: 113)* |
| **Set sequential (1-by-1 durable)** | **828** | 1.03 / 1.73 | 1,778 | **959** | 1,517 |
| **Update partial patch (1-by-1)** | **977** | 0.99 / 1.22 | 1,649 | **913** | 1,399 |
| **ACID Tx (Begin + Set + Update + Commit)** | **901** | 1.07 / 1.35 | 1,398 | **882** | 1,152 |

> **Key v2.0 engineering takeaways:** Under real `fsync` durability and mandatory TLS 1.2+, LunaDB v2.0 achieves **2.1x–2.4x higher mixed 70R/30W throughput** than PostgreSQL JSONB (`49,824/s` Go, `19,545/s` NodeJS), **2.6x faster PK point reads** (`47,280/s` at `0.02 ms`), **5.6x faster indexed range + `ORDER BY`**, **8.1x faster case-insensitive `LIKE` prefix scans**, **7.4x faster 1-to-N lookups** (and 3.1x faster than typed PostgreSQL relational joins), and **15,017 durable ops/s** on 32-worker concurrent writes (with `p99 = 3.61 ms` vs `31.77 ms` on PostgreSQL). Single-threaded sequential 1-by-1 writes remain bounded by per-operation disk `fsync` + mandatory TLS framing latency, whereas batching (`SetMany`/`UpdateMany`) and concurrent workloads amortize `fsync` cleanly through Pebble's WAL Group Commit.

---

## 8. Official Connectors

- **Go (`LunaDB-client-go`):** Pooled TLS 1.2+ Go client with `context.Context` support, Protocol v2 auto-negotiation, typed structured sentinel errors (`errors.Is`), `RunInTx` MVCC retry helper, and full 37-opcode support.
- **Node.js / TypeScript & Edge (`LunaDB-Client-NodeJS`):** Zero-CGO ESM/TypeScript client with connection pooling, `AbortSignal`, `runInTx`, `int64 > 2^53` fidelity (`Long` / `useBigInt64`), and the lightweight zero-`node:*` **`lunadb-client/http`** sub-export for Cloudflare Workers, Vercel Edge, Deno, and Bun.

---

## License

See [LICENSE](LICENSE) for details.
