# LunaDB v3.0.0

[![License: BSL 1.1](https://img.shields.io/badge/License-BSL%201.1-blue.svg)](LICENSE) [![CLI License: Apache 2.0](https://img.shields.io/badge/CLI-Apache%202.0-green.svg)](cmd/lunadb/LICENSE)

LunaDB is a high-performance, crash-safe, **ACID-compliant Open Core document, full-text & vector database** written in pure Go (`CGO_ENABLED=0`) with native BSON storage, **MVCC Snapshot Isolation**, **atomic in-place document operators (`$inc`, `$set`, `$unset`, `$push`, `$pull`, `$addToSet`, `$min`, `$max`)**, **Change Streams CDC (`CmdWatch` & HTTP/2 SSE `/v1/watch`)**, **BM25 Full-Text Search + Pebble-paged HNSW Vector Search + Reciprocal Rank Fusion (RRF)**, industrial secondary indexing, **sub-10 ms Scale-to-Zero cold starts**, **Primary-Replica WAL streaming with monotonic HA timelines (`Term`) & causal read-after-write replica routing**, **zero-dependency AWS SigV4 S3/Cloudflare R2 streaming backups & Point-in-Time Recovery (PITR)**, mandatory **TLS 1.2+**, and a clean four-binary architecture:

- **`lunadb-server`** (`.`): Core TCP/TLS 1.2+ binary protocol database server (Pebble v2 LSM + MVCC SI + Atomic Operators + CDC + BM25/HNSW + HA timelines/PITR + optional `0600` Unix Domain Socket `/admin/*` control plane + Prometheus `/metrics`).
- **`lunadb`** (`./cmd/lunadb`, Apache-2.0): Official Cloud, CI/CD, schema migration, streaming NDJSON/Extended-JSON import/export, hybrid query, and Change Stream CLI.
- **`lunadb-client`** (`./cmd/client`): Interactive TLS 1.2+ REPL client supporting `lunadb://` URIs and OS Root CAs ([docs/client.md](docs/client.md)).
- **`lunadb-api`** (`./cmd/api`): Standalone, decoupled HTTP/2 + HTTP/1.1 Edge/Serverless gateway supporting static single-tenant and dynamic multi-tenant resolution with `singleflight` Scale-to-Zero wake-up coalescing, SSE `/v1/watch`, `/v1/mutate`, and causal `X-LunaDB-Read-Preference` replica routing ([docs/api.md](docs/api.md)).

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
   - [High Availability (Timelines & Lease Fencing), S3/R2 Streaming Backups & PITR](#high-availability-timelines--lease-fencing-s3r2-streaming-backups--pitr)
   - [Local Open Core Control Plane (`/admin/*` UDS), Quotas & Branching](#local-open-core-control-plane-admin-uds-quotas--branching)
   - [Day-2 Operations & Observability](#day-2-operations--observability)
   - [Standalone HTTP/2 Edge / Serverless Gateway (`cmd/api`)](#standalone-http2-edge--serverless-gateway-cmdapi)
6. [Interactive CLI Client](#6-interactive-cli-client)
7. [Benchmarks: LunaDB v2.1.0 vs PostgreSQL](#7-benchmarks-lunadb-v210-vs-postgresql)
8. [Official Connectors](#8-official-connectors)

---

## 1. Overview & Internal Architecture

LunaDB v3.0.0 is built on a single unified **LSM-Tree + WAL** storage engine powered by **CockroachDB Pebble v2** (`github.com/cockroachdb/pebble/v2`, pure Go, zero CGO):

- **Unified Ordered Keyspace (`NewLunaDBComparer` / `"lunadb.v2"`):** Documents (`0x01`), ordered secondary/composite/unique/covering indexes (`0x02`), case-folded prefix indexes (`0x03`), catalog/schemas/statistics/auth metadata (`0x04`), monotonic LSN replication & CDC records (`0x05`), BM25 Full-Text postings/frequencies (`0x06`), and Pebble-paged HNSW vector graphs (`0x07`) share a single globally ordered LSM keyspace with custom prefix splitting (`Comparer.Split`) for 10-bit Prefix Bloom filters.
- **100% Real Durability & Crash Safety:** Every durable commit executes `pebble.Sync` (`fsync`) with Pebble's native lock-free WAL Group Commit coalescing concurrent writers into sequential disk appends. Every document envelope carries a 22-byte header with a **CRC32C (`crc32.Castagnoli`)** checksum, metadata and backup renames call portable `SyncParentDir()` (`fsync` on parent directories), and an anti-`ENOSPC` safety watermark (`LUNADB_MIN_FREE_DISK_MB`) cleanly switches the node to read-only (`ERR_DISK_FULL`) before exhausting disk space.
- **Explicit Out-of-Core Caching & Compression:** A configurable Clock-Pro block cache (`LUNADB_CACHE_SIZE_MB`) insulates hot keys from sequential scans, paired with per-level Snappy (L0–L4) and Zstd (L5–L6) SSTable block compression, aggressive tombstone compaction, and `DeleteRange` O(1) collection/index removal.
- **MVCC Snapshot Isolation (SI):** Transactions read from a point-in-time `pebble.Snapshot` tracked by an in-flight commit watermark (`inFlight`), guaranteeing zero dirty reads, zero non-repeatable reads, and zero read tearing. Concurrent write-write conflicts are blocked atomically under ascending striped key locks (`4,096` stripes) using a bounded sharded `commitLog` + live `CommitSeq` check, returning `ERR_MVCC_CONFLICT` (First-Committer-Wins).
- **Industrial Indexes v2 & Online DDL:** Supports `UNIQUE` (simple and composite, with configurable `unique_nulls_distinct`), composite multi-field indexes with mixed `ASC`/`DESC` bit-inverted ordering, **Covering Indexes (`include`)** that satisfy projections with zero document reads, **Multikey** (scalar array elements), **Partial** (`partial_filter`), **TTL** (`ttl_seconds` with incremental background expiry), and an automatic case-folded auxiliary index (`_idx_ci_`) for O(1) `LIKE 'prefix%'` range scans. Index creation runs online in 3 phases (`BUILDING` -> paginated `Snapshot` backfill -> `READY`) without Stop-The-World freezes.
- **Scalable Query Execution & Adaptive LCP Parallel `GROUP BY`:** Cooperative `context.Context` cancellation and per-query memory budgets (`QueryBudget`, `LUNADB_MAX_QUERY_MEMORY_MB`, `LUNADB_MAX_QUERY_DURATION`), **External K-Way Merge Sort** spilling temporary `.run` files to `data/tmp/` when `allow_disk_use: true`, persistent optimizer statistics (`CmdAnalyze` -> `_stats`), **O(log N) Keyset Cursor Pagination** (`after_cursor` / `next_cursor`), O(1)-RAM streaming `COUNT(*)`, and zero-copy **Adaptive BFS LCP + `SeekGE`/`Prev` parallel `GROUP BY`** (`StreamAllValuesParallelContext` + `DecodeRecordEnvelopeView`) that evenly partitions arbitrary key prefixes across CPU cores without per-row heap allocations.
- **Sub-10 ms Cold Starts & Serverless Profiles:** Static precomputed anti-timing `bcrypt` hash, single-iterator `_stats` loading, optional pre-hashed bootstrap credentials (`LUNADB_ROOT_PASSWORD_HASH` / `LUNADB_ADMIN_PASSWORD_HASH`), and `LUNADB_MEMORY_PROFILE=serverless` (`16 MiB` cache / `8 MiB` MemTable) enable populated Pebble databases to reach `/readyz` in **`~7.3 ms` p50**.
- **Zero-Downtime Hot Backups, HA Timelines (`Term`) & Pure-Go S3/R2 PITR:** `CmdBackup` creates an ephemeral Pebble `Checkpoint()` hardlink snapshot (sub-millisecond, non-blocking) and streams it either to a local `.tar.zst[.enc]` archive or **directly over `io.Pipe()` into S3 / Cloudflare R2 / MinIO** via a zero-dependency pure-Go SigV4 5 MiB multipart uploader (`internal/objstore`) with optional chunked 64 KiB **AES-256-GCM (`"LENC"`)** encryption and zero local temporary archive disk usage. Replication WAL records (`ReplRecord v0x02`) carry a monotonic **`Term`** and chained **`PrevCRC32C`** inside Castagnoli `CRC32C`, preventing split-brain after dynamic failover (`/admin/promote` + `/admin/lease`).
- **Defense-in-Depth & Proxy-Aware Security:** Mandatory TLS 1.2+ with zero-downtime certificate hot-reload (`SIGHUP` + portable mtime watcher), binary **`PROXY protocol v2`** pre-TLS client IP decoding (`LUNADB_TRUSTED_PROXY_CIDRS`), optional remote `root` lockdown (`LUNADB_DISABLE_REMOTE_ROOT`), bounded `(realClientIP, username)` auth rate limiting (preventing single-user typos from locking out shared NAT gateways), Fast-Auth HMAC-SHA256 session tokens (`CmdAuthToken` / `CmdTokenIssue`) bound to `globalAuthGeneration`, and complete process isolation between `lunadb-server` and `lunadb-api`.

---

## 2. Installation, TLS Certificates & Deployment

### Prerequisites

- **Go 1.24+** (verified on Go 1.26.1 with `CGO_ENABLED=0` on both Linux and Windows)
- **OpenSSL** (for local TLS certificate generation)

### Build from Source

```bash
# Build all static binaries (zero CGO)
CGO_ENABLED=0 go build -o lunadb-server .
CGO_ENABLED=0 go build -o lunadb ./cmd/lunadb
CGO_ENABLED=0 go build -o lunadb-client ./cmd/client
CGO_ENABLED=0 go build -o lunadb-api ./cmd/api

# Cross-compile for Windows (amd64)
CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -o lunadb-server.exe .
CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -o lunadb.exe ./cmd/lunadb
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

### Turnkey Docker & Docker Compose (`< 1 s` Startup)

`Dockerfile` uses fast **ECDSA P-256** self-signed SAN certificate generation (never overwriting user-mounted certs), built-in sub-5 ms `lunadb-server healthcheck` and `lunadb-api healthcheck` probes, and independent multi-stage targets (`--target server` and `--target api`):

```bash
# Start the default turnkey stack (lunadb on :5876 + lunadb-api on :8443 over verified Docker TLS)
docker compose up -d

# Optional Compose profiles for local HA, S3 PITR (MinIO), and Prometheus observability:
docker compose --profile replica up -d
docker compose --profile s3 up -d
docker compose --profile observability up -d

# Build standalone non-root images manually (CGO_ENABLED=0)
docker build --target server -t lunadb-server:v3.0.0 .
docker build --target api -t lunadb-api:v3.0.0 .
```

> **Storage format compatibility:** LunaDB v3.0.0 opens existing `v2.0` / `v2.1` Pebble directories and `.lwal.zst[.enc]` segments seamlessly. If pointed at an incompatible legacy v1 `bbolt` data directory (`format_version < 2`), the server refuses to start with `ErrIncompatibleFormat` without modifying existing files.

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
| `LUNADB_ROOT_PASSWORD` | `rootpass` | Initial password for `root` on first primary bootstrap (strictly `<= 72` UTF-8 bytes; **must be changed in production**). |
| `LUNADB_ADMIN_PASSWORD` | `adminpass` | Initial password for `admin` on first primary bootstrap (`<= 72` UTF-8 bytes; **must be changed in production**). |
| `LUNADB_ROOT_PASSWORD_HASH` | `""` | Optional precomputed `$2a$`/`$2b$` `bcrypt` hash for `root` (eliminates first-boot `bcrypt` CPU hashing when provisioning at scale). |
| `LUNADB_ADMIN_PASSWORD_HASH` | `""` | Optional precomputed `$2a$`/`$2b$` `bcrypt` hash for `admin`. |
| `LUNADB_MEMORY_PROFILE` | `default` | Memory preset applied before explicit MiB overrides: `default` (`256 MiB` cache / `64 MiB` MemTable) or `serverless` / `low` (`16 MiB` cache / `8 MiB` MemTable / `256` max open files). |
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
| `LUNADB_TRUSTED_PROXY_CIDRS` | `""` *(disabled)* | Comma-separated CIDR allowlist of L4 proxies authorized to prepend binary `PROXY protocol v2` headers before TLS handshake. |
| `LUNADB_DISABLE_REMOTE_ROOT` | `false` | Strictly blocks `root` logins unless the real client IP (after `PROXY protocol v2` unwrap) is loopback (`127.0.0.1` / `::1`). |
| `LUNADB_ADMIN_SOCKET` | `""` *(disabled)* | Optional local `0600` Unix Domain Socket path (e.g. `/run/lunadb/admin.sock`) serving the local `/admin/*` control plane. |
| `LUNADB_CHECKPOINT_BASE_DIR` | `<DataDir>/tmp` | Base directory on the same filesystem used by `POST /admin/checkpoint` for instant hardlink snapshots. |
| `LUNADB_LEASE_REQUIRED` | `false` | Requires an active primary lease (`POST /admin/lease`); self-fences writes with `ERR_FENCED_PRIMARY` if the lease expires. |
| `LUNADB_ROLE` | `primary` | Node replication role: `primary` (read/write) or `replica` (read-only WAL stream consumer). |
| `LUNADB_REPL_ENABLED` | `false` | Persists committed batches to `NSRepl (0x05)` (auto-enabled whenever a replica connects, `LUNADB_WAL_ARCHIVE_DIR` is set, or S3 is configured). |
| `LUNADB_PRIMARY_ADDR` | `""` | Primary server `host:port` dialed by a `replica` node. |
| `LUNADB_REPL_USER` | `""` | Username used by a replica to authenticate to the primary (`root` or `_system:write`). |
| `LUNADB_REPL_PASSWORD` | `""` | Password for `LUNADB_REPL_USER`. |
| `LUNADB_REPL_SYNC_MODE` | `async` | Primary replication commit mode: `async` or `semi_sync` (waits for at least one replica ACK up to `LUNADB_REPL_SYNC_TIMEOUT`). |
| `LUNADB_REPL_SYNC_TIMEOUT` | `5s` | Maximum wait before `semi_sync` falls back to local commit confirmation with a warning log. |
| `LUNADB_REPL_CERT_PATH` | `certificates/server.crt` | CA/server PEM certificate path used by a replica to verify the primary's TLS identity. |
| `LUNADB_REPL_INSECURE_SKIP_VERIFY` | `false` | Disables TLS certificate verification on replica-to-primary connections (testing only). |
| `LUNADB_WAL_ARCHIVE_DIR` | `""` *(disabled)* | Directory where the background PITR archiver writes compressed `.lwal.zst[.enc]` WAL segments. |
| `LUNADB_WAL_RETENTION_HOURS` | `168` *(7 days)* | Prunes archived local/S3 WAL segments older than this threshold **only** when `endLSN <= latestVerifiedBackupBaseLSN` (`0` disables pruning). |
| `LUNADB_S3_ENDPOINT` | `""` *(disabled)* | S3 / Cloudflare R2 / MinIO HTTPS endpoint URL for zero-temp-disk streaming backups and WAL archiving. |
| `LUNADB_S3_REGION` | `auto` | AWS SigV4 signing region (`auto` works seamlessly with Cloudflare R2). |
| `LUNADB_S3_BUCKET` | `""` | Target S3/R2 bucket name. |
| `LUNADB_S3_PREFIX` | `""` | Optional key prefix inside the bucket (e.g. `prod/tenant-a`). |
| `LUNADB_S3_ACCESS_KEY` | `""` | SigV4 Access Key ID (also accepts `LUNADB_S3_ACCESS_KEY_ID`). |
| `LUNADB_S3_SECRET_KEY` | `""` | SigV4 Secret Access Key (also accepts `LUNADB_S3_SECRET_ACCESS_KEY`). |
| `LUNADB_S3_FORCE_PATH_STYLE` | `false` | Uses path-style S3 addressing (`true` for MinIO; `false` for AWS S3 / Cloudflare R2). |
| `LUNADB_BACKUP_ENCRYPTION_KEY` | `""` *(disabled)* | Optional 64-hex-char (or base64) 32-byte key enabling chunked 64 KiB **AES-256-GCM (`"LENC"`)** encryption on backups and WAL segments. |
| `LUNADB_RESTORE_FILE` | `""` *(disabled)* | Optional local `.tar.zst[.enc]` backup path restored automatically on startup and atomically renamed to `<file>.restored`. |
| `LUNADB_RESTORE_S3_KEY` | `""` *(disabled)* | Optional S3 key (`s3://bucket/key` or object key) restored on startup (guarded by `.s3_restore_completed` to prevent reboot loops). |
| `LUNADB_RESTORE_TARGET_TIME` | `""` | Optional RFC3339 UTC timestamp ceiling for boot-time PITR WAL replay (local and/or S3). |
| `LUNADB_RESTORE_TARGET_LSN` | `0` | Optional monotonic LSN ceiling for boot-time PITR WAL replay (`0` replays all available WAL segments). |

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
| `38` | `CmdCollectionItemMutate` | `col:write` | Single-RTT atomic conditional update or upsert (`$inc`, `$set`, `$unset`, `$push`, `$pull`, `$addToSet`, `$min`, `$max`, `condition`, `upsert`, `return_document`). |
| `39` | `CmdWatch` | `col:read` | Demand-driven Change Stream CDC (`insert`, `update`, `delete`, `collection_drop`) with deterministic `v1:<cluster>:<term>:<lsn>:<seq>` resume tokens. |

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
| `ERR_QUOTA_EXCEEDED` | `StatusError` | `false` | Runtime `max_disk_bytes` quota exceeded or admin `read_only` enforced (reads, `Delete*`, and `Compact` remain allowed!). |
| `ERR_RATE_LIMITED` | `StatusError` | `true` | Runtime `max_ops_per_sec` token-bucket rate limit exceeded (framing-safe; pooled sockets remain aligned). |
| `ERR_TENANT_SUSPENDED` | `StatusError` | `false` / `true` | Instance suspended via `/admin/suspend` (`retryable: true` for `scale_to_zero`, `false` for `billing`). |
| `ERR_ENDPOINT_WAKING` | `StatusError` | `true` | Scale-to-Zero endpoint wake-up in progress; official SDKs perform automatic bounded backoff retries. |
| `ERR_FENCED_PRIMARY` | `StatusError` | `true` | Primary HA lease expired (`LUNADB_LEASE_REQUIRED=true`); caller should reconnect to promoted primary. |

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

### High Availability (Timelines & Lease Fencing), S3/R2 Streaming Backups & PITR

#### Online `.tar.zst` & Zero-Temp-Disk S3/R2 Streaming Backups

Running `CmdBackup` (`root` only) creates an ephemeral Pebble `Checkpoint()` (instantaneous hardlinks, zero read/write downtime):
- **Local mode (default):** Writes `backups/lunadb_backup_*.tar.zst[.enc]` with an embedded SHA-256 `manifest.json` (`term`, `base_lsn`, `cluster_id`), syncs the parent directory, and deletes the temporary checkpoint immediately.
- **S3 / Cloudflare R2 / MinIO mode (`LUNADB_S3_BUCKET` set):** Streams `Checkpoint() -> io.Pipe() -> tar.zst -> optional 64 KiB chunked AES-256-GCM ("LENC") -> SigV4 5 MiB Multipart Upload` directly to object storage with **zero temporary archive disk overhead**, and supports online restore via `CmdRestore("s3://bucket/key")` as well as boot-time PITR via `LUNADB_RESTORE_S3_KEY`.

#### Primary-Replica WAL Streaming, Timelines (`Term`) & Dynamic Promotion

- Every `ReplRecord v0x02` carries `(Term, LSN, TimestampNano, PrevCRC32C, Ops)` protected by Castagnoli `CRC32C`.
- On connect, replicas inspect the primary's `Term` via `CmdHello`. If a timeline divergence is detected after failover, the replica automatically requests a fresh `ReplForceSnapshotLSN` base snapshot instead of applying divergent LSNs.
- Replicas can be promoted online without process restart via `POST /admin/promote` (`new_term > current_term`), while old primaries running with `LUNADB_LEASE_REQUIRED=true` self-fence immediately (`ERR_FENCED_PRIMARY`) once their lease TTL expires.

---

### Local Open Core Control Plane (`/admin/*` UDS), Quotas & Branching

When `LUNADB_ADMIN_SOCKET` is set (Unix `0600` socket, disabled by default in self-hosted mode and never exposed over TCP), `lunadb-server` exposes vendor-neutral control endpoints for external orchestrators:

| Endpoint | Method | Purpose |
|---|---|---|
| `/admin/usage` | `GET` | Live `disk_bytes` (SSTables + MemTable), `read_ops`, `write_ops`, `docs_read`, `docs_written`, `bytes_in`, `bytes_out`, `active_conns`, `active_txs`, `term`, `last_lsn`. |
| `/admin/quota` | `POST` | Hot-reloads `{ max_disk_bytes, max_conns, max_ops_per_sec, max_query_memory_mb, read_only }` in memory (`max_disk_bytes` blocks growth writes while preserving reads, `Delete*`, and `Compact`). |
| `/admin/suspend` / `/admin/resume` | `POST` | Drains active client sockets, rolls back open transactions, and gates traffic with `ERR_TENANT_SUSPENDED` (`reason: "scale_to_zero" \| "billing"`). |
| `/admin/flush` / `/admin/checkpoint` | `POST` | Flushes MemTables and creates an instant Pebble hardlink checkpoint for filesystem (ZFS/Btrfs) branching. Dropping a `.reinit_branch` marker file in a cloned data directory automatically rotates `cluster_id`, resets `term=1`, and scrubs inherited replication logs on first boot. |
| `/admin/promote` / `/admin/lease` | `POST` | Online replica-to-primary promotion (`new_term`) and primary fencing lease renewal (`term`, `lease_id`, `ttl_ms`). |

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

## 7. Benchmarks: LunaDB v2.1.0 vs PostgreSQL

Measured end-to-end by the automated parity & benchmark suite (`LunaDB-test`, scale **`large`**: **50,000 orders, 5,000 customers, 32 concurrent workers**, deterministic seed `20261210`, Go `1.26.1` & Node.js `v22.22.3`, **40/40 functional parity PASS** in both Go and Node.js).

### Cold Start & Turnkey Boot Latency (`v2.1.0`)

- **Engine Scale-to-Zero Cold Start (`1,000` docs + secondary indexes + `_stats` -> `/readyz 200 OK`):** **`7.31 ms` p50** (`min 5.98 ms`, `mean 7.54 ms`, `p95 12.66 ms`).
- **Cold Start + Full TLS 1.2+ Handshake + `CmdHello` + Cost-10 `bcrypt` Auth + First Document `Get`:** **`65.03 ms` p50** (`p95 71.99 ms`).
- **Turnkey `docker compose up -d` (`lunadb` container healthy with fresh ECDSA P-256 SAN cert generation):** **`0.7 s`** (`1.45 s` for full `lunadb` + `lunadb-api` stack healthy).

### Fairness Conditions

- **LunaDB v2.1.0:** Mandatory **TLS 1.2+**, real `pebble.Sync` (`fsync`) + `CRC32C` + MVCC Snapshot Isolation + live replication WAL logging (`ReplRecord v0x02`) & PITR archiving enabled.
- **PostgreSQL 19.0:** Local **unencrypted TCP (`ssl=off`)**, `synchronous_commit=on`, primary comparison on `id TEXT PRIMARY KEY, doc JSONB NOT NULL` with equivalent typed B-Tree expression indexes (`ANALYZE`d), plus native typed relational tables (`PG Rel`) as reference.

### Large-Scale Comparative Results (50,000 Docs, 32 Workers)

| Scenario | LunaDB v2.1 Go (ops/s) | LunaDB v2.1 Go (p50 / p95 ms) | PG JSONB Go (ops/s) | LunaDB v2.1 NodeJS (ops/s) | PG JSONB NodeJS (ops/s) |
|---|---:|---|---:|---:|---:|
| **Mixed 70R/30W concurrent (32w)** | **38,202** | 0.15 / 2.55 | 22,017 | **16,692** | 7,201 |
| **Get point lookup by `_id` (PK)** | **35,305** | 0.02 / 0.04 | 18,108 *(Rel: 18,804)* | **13,824** | 4,200 *(Rel: 5,685)* |
| **Query equality indexed** | **15,523** | 0.06 / 0.08 | 6,578 | **5,886** | 3,187 |
| **Set concurrent (32w Group Commit)** | **9,524** | 3.05 / 5.34 | 11,346 | **4,594** | 4,718 |
| **Query LIKE prefix (case-insensitive idx)** | **9,394** | 0.10 / 0.15 | 1,426 | **5,087** | 1,190 |
| **Query range + ORDER BY + LIMIT/OFFSET** | **9,114** | 0.10 / 0.20 | 1,596 *(Rel: 11,523)* | **4,379** | 1,087 *(Rel: 5,560)* |
| **Query LIKE contains (full scan)** | **627** | 1.56 / 1.84 | 810 | **545** | 30 |
| **ACID Tx (Begin + Set + Update + Commit)** | **668** | 1.40 / 2.72 | 1,095 | **593** | 914 |
| **Update partial patch (1-by-1)** | **671** | 1.37 / 2.74 | 1,200 | **312** | 583 |
| **Set sequential (1-by-1 durable)** | **628** | 1.33 / 3.17 | 1,256 | **386** | 536 |
| **UpdateMany batch (100 docs/batch)** | **186** | 4.74 / 8.36 | 216 | **154** | 138 |
| **Lookup 1-to-N (50 customers -> orders)** | **165** | 5.87 / 6.97 | 21 *(Rel: 55)* | **67** | 25 *(Rel: 52)* |
| **SetMany batch (500 docs/batch)** | **151** | 6.24 / 9.38 | 102 | **100** | 48 |
| **GROUP BY + COUNT/SUM/AVG/MIN/MAX** | **54** | 17.46 / 24.05 | 33 *(Rel: 113)* | **32** | 21 *(Rel: 77)* |

> **Key v2.1.0 engineering takeaways:** The new zero-copy Adaptive BFS LCP parallel scanner (`StreamAllValuesParallelContext` + `DecodeRecordEnvelopeView` + zero-alloc group key lookup) boosted **`GROUP BY` by 3.18x over `v2.0`** (`17 -> 54 ops/s`, `p50` cut from `56.02 ms` to **`17.46 ms`**), outperforming PostgreSQL 19.0 JSONB (`33 ops/s`, `28.97 ms` p50) by **1.64x** in Go and **1.52x** in Node.js (`32` vs `21 ops/s`). Across all read, indexed query, 1-to-N lookup, and mixed 70R/30W workloads—even with mandatory TLS 1.2+ and `pebble.Sync` durability vs unencrypted local TCP on PostgreSQL—LunaDB v2.1.0 leads PostgreSQL JSONB by **1.7x–7.9x**, while achieving **`7.31 ms` p50** Scale-to-Zero cold starts.

---

## 8. Official Connectors & CLI

- **Go (`github.com/adoboscan21/lunadb-client-go/v2`, `v3.0.0`, Apache-2.0):** Pooled TLS 1.2+ Go client & `httpclient` Edge client with `lunadb://` URI support, atomic `Update()` / `CollectionItemMutate`, `Watch()` Change Streams, BM25 + HNSW + RRF hybrid queries, causal `ReadSecondaryPreferred` + `SessionLSN()`, and `RunInTx` MVCC retry helper.
- **Node.js / TypeScript & Edge (`lunadb-client@3.0.0`, Apache-2.0):** Zero-CGO ESM/TypeScript L4 TLS client and zero-`node:*` **`lunadb-client/http`** Web/Serverless Edge client with atomic `collectionItemMutate`, Web `ReadableStream` & `AsyncIterable` `watch()`, hybrid BM25 + Vector search, and causal `secondaryPreferred` read routing.
- **Official CLI (`./cmd/lunadb`, `v3.0.0`, Apache-2.0):** Cloud branching (`lunadb branch`), backups/PITR (`lunadb backup`/`restore`), O(1)-RAM streaming `import`/`export`, declarative `schema pull/diff/apply`, `query`/`explain`, and live `watch`.

---

## License

- **Core Engine & HTTP/2 Edge Gateway (`lunadb-server`, `lunadb-api`):** Licensed under the **Business Source License 1.1 ([LICENSE](LICENSE))** (`Copyright (c) 2025-2026 Adonay Boscán`, converting to **Apache-2.0** on `2030-12-14`). Free for development, testing, self-hosted internal production, and commercial SaaS/applications built *on top of* LunaDB; offering LunaDB to third parties as a hosted or managed database service (**DBaaS**) requires a separate commercial license.
- **Official CLI (`cmd/lunadb`):** Licensed permissively under the **Apache License, Version 2.0 ([cmd/lunadb/LICENSE](cmd/lunadb/LICENSE))**.
