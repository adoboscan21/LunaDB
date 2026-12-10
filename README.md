# LunaDB

**LunaDB** is a high-performance, disk-first document and key-value database written from scratch in Go. It combines schema-flexible BSON documents with real ACID durability, sharded on-disk B+Tree secondary indexes, single-shard 1PC / multi-shard 2PC transactions, and a rich server-side query engine over a mandatory TLS 1.2+ binary protocol.

---

## Table of Contents

1. [Overview & Internal Architecture](#1-overview--internal-architecture)
2. [When to Choose LunaDB](#2-when-to-choose-lunadb)
3. [Installation, TLS Certificates & Deployment](#3-installation-tls-certificates--deployment)
4. [Complete Configuration Reference (`.env`)](#4-complete-configuration-reference-env)
5. [First Boot, Login & RBAC Model](#5-first-boot-login--rbac-model)
6. [Complete Functional Reference (All 27 Commands)](#6-complete-functional-reference-all-27-commands)
   - [Protocol Commands & Status Codes](#protocol-commands--status-codes)
   - [Collections & Indexes](#collections--indexes)
   - [Single & Bulk CRUD](#single--bulk-crud)
   - [Query Engine](#query-engine)
   - [BSON Data Types & Protocol Limits](#bson-data-types--protocol-limits)
   - [ACID Transactions (1PC / 2PC)](#acid-transactions-1pc--2pc)
   - [Backup & Restore](#backup--restore)
7. [Interactive CLI Client](#7-interactive-cli-client)
8. [Real Benchmarks (`LunaDB` vs `PostgreSQL 18.3`)](#8-real-benchmarks-lunadb-vs-postgresql-183)
9. [Official Connectors](#9-official-connectors)
10. [Support the Project](#10-support-the-project)

---

## 1. Overview & Internal Architecture

LunaDB is engineered for predictable disk-backed durability without trading away sub-millisecond read latency:

- **Static FNV-1a Sharding & Immutable Topology:** Data is deterministically partitioned across `N` physical `bbolt` database files (`data/luna_0.db` .. `data/luna_{N-1}.db`) using FNV-1a hashing of document keys. On first boot, the shard count is recorded atomically in `data/system_metadata.json` (`num_shards`, `created_at`). Subsequent boots validate `LUNADB_NUM_SHARDS` against this metadata and abort startup on mismatch to prevent key routing corruption.
- **Disk-First ACID Storage (`bbolt` CoW B+Tree):** Every shard uses `bbolt` (`NoFreelistSync: true`, `FreelistType: bbolt.FreelistMapType`). LunaDB never sends an `OK` response for a write until the physical `fsync` completes on disk.
- **Selective `zlib` Compression with Anti-Zip-Bomb Guard:** Payloads larger than `512` bytes are compressed with `zlib` only if the compressed output is strictly smaller than the uncompressed BSON payload. Decompression enforces a `64 MB` hard cap (`DefaultMaxDecompressedSize`) to prevent decompression-bomb OOM attacks.
- **Adaptive `WriteBatcher` (`0 ms` Idle Flush + Group Commit):** Each shard runs a dedicated `WriteBatcher` worker (`maxBatch = 50,000` operations):
  - When a shard is idle (`lastBatchSize <= 1` or more than `2 ms` since the previous flush), incoming writes enter `bbolt.Update` immediately (`0 ms` artificial wait).
  - While an `fsync` is in flight, concurrent writers arriving at the same shard automatically accumulate in the queue and flush together in a single `bbolt.Update` transaction. Under sustained concurrent load, a bounded `400 µs` micro-linger (with early exit as soon as `lastBatchSize` is reached) maximizes `fsync` coalescing without penalizing single-writer latency.
  - Sequential intra-batch validation preserves exact `MustNotExist` insert semantics, atomic patch updates, and secondary index consistency.
- **ACID Transactions (1PC Fast-Path + Multi-Shard 2PC):**
  - **0 shards (empty / read-only TX):** Commits in memory without touching disk.
  - **1 shard (1PC Fast-Path):** Acquires the shard lock and commits all Read-Your-Own-Writes folded mutations and index updates in a single atomic `bbolt.Update` (`1 fsync`), bypassing the coordinator WAL because `bbolt` CoW guarantees single-file atomicity and durability.
  - **2+ shards (Full 2PC):** Acquires `ShardLocks` in ascending shard-ID order, stages mutations in `_2pc_prepared`, persists coordinator WAL transitions (`PREPARED` -> `COMMITTED` -> `DONE`) keyed by a monotonic 8-byte big-endian LSN in `data/luna_tx_wal.db`, replays committed transactions idempotently in LSN order during boot crash recovery, and enables a read-only write fence if Phase-2 persistence fails after `COMMITTED`.
  - Abandoned transactions are garbage-collected automatically (`5m` TTL, swept every `1m`) and rolled back immediately if a client socket disconnects.
- **18-Byte Typed On-Disk B-Tree Secondary Indexes:**
  - Tracked in an explicit `_catalog` bucket inside each shard (supporting arbitrary user collection names containing underscores). Every collection automatically maintains a primary `_id` index.
  - Canonical index bucket names follow `_idx_<len(collection)>:<collection>_<field>`.
  - Indexed values are encoded into order-preserving binary keys with strict type tags: `Null (0) < Number (1) < String (2) < Bool (3) < DateTime (4)`. Numeric keys store an 8-byte order-preserving IEEE-754 `float64` prefix followed by an 8-byte exact `int64` delta, preserving exact ordering and equality for `int64` values beyond `2^53` without type coercion. String keys use null-byte escaping (`0x00 -> 0x00 0x01`, terminated by `0x00 0x00`).
- **Auxiliary Case-Folded Index (`_idx_ci_`) for O(1) Per-Shard `LIKE 'prefix%'`:**
  - String values on indexed fields are also indexed in `_idx_ci_<len(collection)>:<collection>_<field>` using `CanonicalCaseFold` (ASCII fast-path + exact `unicode.SimpleFold` orbit representative).
  - `LIKE 'prefix%'` queries execute a single bounded range scan per shard for prefixes of any length without affecting case-sensitive semantics of `=`, `!=`, `<`, `<=`, `>`, `>=`, `ORDER BY`, `DISTINCT`, or `GROUP BY`.
  - Pre-existing disks and backups missing `_idx_ci_` buckets are automatically migrated on boot and during `Restore`.
- **Zero-Copy Query Execution & Deep Pagination:**
  - `UnmarshalRecordValue` decodes records without reflection, `marshalRawResultsEnvelope` assembles raw BSON envelopes directly when no projection/lookups are requested, and `StreamByIndexRange` provides O(log N) bounded scans with **Index-Only Offset Skipping** (skipping `OFFSET` entries inside the shard K-Way Merge without reading or decompressing skipped documents).
  - Pure aggregations execute via 64-way Lock-Striped parallel streaming.
- **Security Hardening:**
  - Mandatory **TLS 1.2+** on all connections with `TCP_NODELAY` (`SetNoDelay(true)`) enabled before the TLS handshake.
  - Strict **pre-auth barrier**: any command other than `CmdAuthenticate` before login returns `StatusUnauthorized` and closes the socket immediately; any wire/framing error or unknown opcode returns `StatusBadCommand` and terminates the connection immediately.
  - Constant-time `bcrypt` verification (`dummyBcryptHash`) with unified error messages (preventing username enumeration and `root`-account oracles), `<= 72`-byte password limit, per-IP rate limiting (`10` failed attempts within `30s` triggers a `5s` block), and instant session revocation via the atomic `globalAuthGeneration` counter.

---

## 2. When to Choose LunaDB

| Workload / Use Case | LunaDB Fit | When to Prefer PostgreSQL / MongoDB |
|---|---|---|
| **Read-heavy document catalogs & APIs** | **Strong fit.** `mmap`-backed B+Trees, zero-copy BSON envelopes, and typed secondary indexes deliver `48,754 ops/s` (`0.02 ms` p50) on point lookups and `19,961 ops/s` (`0.04 ms` p50) on indexed queries over TLS. | Choose PostgreSQL if you need complex multi-table relational constraints, triggers, views, or SQL window functions. |
| **Edge deployments, embedded services & local POS** | **Strong fit.** Compiles to a single Go binary with zero external database dependencies, starts in under a second, and requires no DBA tuning. | Choose MongoDB or PostgreSQL if you require multi-node HA clusters or distributed horizontal scaling. |
| **Persistent L2 document/KV cache** | **Strong fit.** Survives restarts with full ACID durability and scales beyond RAM via OS page-cache `mmap`. | Choose Redis if you require strictly in-memory sub-microsecond operations and can trade away per-write `fsync` durability. |
| **Write-heavy high-contention OLTP** | **Trade-off.** `bbolt` uses copy-on-write page serialization per shard (unlike PostgreSQL's sequential WAL + row-level MVCC), so bulk writes (`SetMany`/`UpdateMany`) match PostgreSQL, while single-row concurrent write rushes are slower. | Choose PostgreSQL for high-contention row-level OLTP workloads with heavy concurrent mixed writes. |
| **Multi-node HA / Replication** | **Not currently supported.** LunaDB is a single-node sharded engine with hot backup and online restore. | Choose PostgreSQL streaming replication or MongoDB Replica Sets for automatic multi-node failover. |

---

## 3. Installation, TLS Certificates & Deployment

### Prerequisites

- **Go `1.24.4` or higher** (for local builds) or **Docker / Docker Compose**
- **OpenSSL** (for generating local self-signed TLS certificates)

### Option A: Docker Compose (Quick Start)

1. Copy the example environment configuration and set strong passwords:

```bash
cp .example.env .env
```

2. Build and start the container:

```bash
docker compose up -d --build
```

The Docker entrypoint (`Dockerfile` uses multi-stage `golang:1.24.4-alpine3.21` -> `alpine:3.21`):
- Runs as non-root user `lunadb:lunadb` (`1000:1000`) via `su-exec`.
- Automatically generates an atomic per-instance RSA-4096 self-signed TLS certificate with SAN `DNS:localhost,IP:127.0.0.1,IP:::1` inside `./certificates/` if `server.crt` / `server.key` are not mounted.
- Exposes port `5876` and mounts `./certificates`, `./data`, `./backups`, `./logs`, and `./json`.
- Handles `SIGTERM` gracefully using `LUNADB_SHUTDOWN_TIMEOUT`.

### Option B: Local Build & Execution

#### 1. Generate Local TLS Certificates

LunaDB requires `./certificates/server.crt` and `./certificates/server.key` on startup. For local development (including IPv4 and IPv6 loopback SANs):

```bash
mkdir -p certificates
openssl req -x509 -newkey rsa:4096 -nodes \
  -keyout certificates/server.key \
  -out certificates/server.crt \
  -days 3650 \
  -subj "/CN=localhost" \
  -addext "subjectAltName = DNS:localhost,IP:127.0.0.1,IP:::1"
chmod 600 certificates/server.key
```

> **Production TLS Guidance:** Do not rely on self-signed certificates with verification disabled in production. Provision a CA-signed certificate (internal PKI or public CA) whose `subjectAltName` matches the server's DNS hostname or IP address, place the certificate chain in `certificates/server.crt` and private key in `certificates/server.key` (`chmod 600`), and configure every client to verify against your CA certificate (`ServerCertPath`/`ServerCertPEM` in Go, `serverCertPath`/`ca` in Node.js, `-cert` in the CLI).

#### 2. Compile Server and CLI Binaries

```bash
go build -o ./bin/lunadb-server .
go build -o ./bin/lunadb-client ./cmd/client
```

#### 3. Configure `.env` and Start the Server

```bash
cp .example.env .env
# Edit .env to set strong LUNADB_ROOT_PASSWORD and LUNADB_ADMIN_PASSWORD
./bin/lunadb-server
```

Logs are emitted in structured JSON to both `stdout` and `logs/lunadb.log`.

---

## 4. Complete Configuration Reference (`.env`)

LunaDB loads `.env` (if present) and environment variables via `internal/config/config.go`:

| Environment Variable | Default | Type / Units | Description |
|---|---|---|---|
| `LUNADB_PORT` | `":5876"` | `host:port` or `:port` | TCP listen address for the TLS server. |
| `LUNADB_WORKER_POOL_SIZE` | `100` | Integer (`>= 1`) | Maximum concurrent client connections. When saturated, new connections wait up to `5s` for a slot before being rejected. |
| `LUNADB_NUM_SHARDS` | `16` | Integer (`>= 1`) | Number of physical `bbolt` shards (`data/luna_0.db` .. `data/luna_{N-1}.db`). **Immutable once locked** in `data/system_metadata.json` on first boot; changing it requires restoring from a unified backup into a clean `data/` directory. |
| `LUNADB_ROOT_PASSWORD` | `"rootpass"` | String (`<= 72 B`) | Initial password for the auto-bootstrapped `root` user (used only if `root` does not yet exist in `_system`). |
| `LUNADB_ADMIN_PASSWORD` | `"adminpass"` | String (`<= 72 B`) | Initial password for the auto-bootstrapped `admin` user (used only if `admin` does not yet exist in `_system`). |
| `LUNADB_LOG_LEVEL` | `"info"` | `debug`, `info`, `warn`/`warning`, `error` | Minimum log level for JSON output written to `stdout` and `logs/lunadb.log`. |
| `LUNADB_SHUTDOWN_TIMEOUT` | `"10s"` | Go duration | Maximum wait time for active connections to drain on `SIGINT`/`SIGTERM` before force-closing sockets. |
| `LUNADB_TLS_HANDSHAKE_TIMEOUT` | `"10s"` | Go duration | Deadline applied to the initial TLS handshake per incoming TCP connection. |
| `LUNADB_READ_TIMEOUT` | `"30s"` | Go duration | Per-frame payload read deadline once a command opcode has been received. |
| `LUNADB_WRITE_TIMEOUT` | `"30s"` | Go duration | Per-response socket write deadline. |
| `LUNADB_IDLE_TIMEOUT` | `"5m"` | Go duration | Maximum time an authenticated connection may remain idle waiting for the next command opcode before being closed. |
| `LUNADB_RESTORE_FILE` | `""` | File path | Optional path to a unified backup `.db` file to restore at startup before accepting connections. Upon completion, the file is renamed to `<path>.restored` (boot aborts if renaming fails to prevent overwrite loops). |

---

## 5. First Boot, Login & RBAC Model

### Auto-Bootstrapped Users

On first boot, `BootstrapDefaultUsers` creates two users in the internal `_system` collection:

| User | `IsRoot` | Default Permissions | Network Restriction | Capabilities |
|---|---|---|---|---|
| `root` | `true` | Full superuser | **Strictly `localhost` (`127.0.0.1` / `::1`) only** | All operations, including `root`-only commands (`CmdCollectionItemList`, `CmdChangeUserPassword`, `CmdBackup`, `CmdRestore`) and full `_system` user administration. |
| `admin` | `false` | `{"*": "write"}` | Any reachable host over TLS | Read/write access to all user collections. **Does NOT grant access to internal `_*` collections** (`_system`, `_catalog`, `_idx_*`). |

> **Security Warning:** Always change the default bootstrap passwords via `.env` prior to first boot or rotate them immediately using `CmdChangeUserPassword` (`update password` in the CLI) as `root` from `localhost`.

### Granular Permissions & Rules

- **Permission levels:**
  - `"read"` — allows `Get`, `Query` (including `lookups[].from` targets), `CollectionIndexList`, and visibility in `CollectionList`.
  - `"write"` — implies `"read"` plus `Create`/`Delete` collection, index DDL, and all single/bulk/conditional write mutations.
  - `"*"` key — wildcard matching **user collections only**. Internal collections prefixed with `_` (such as `_system`) are never matched by `"*"`.
  - `"_system": "write"` — explicitly delegates `UserCreate`, `UserUpdate`, and `UserDelete` (for non-`root` users) to a non-`root` account.
- **Protected `root` invariants:**
  - Non-`root` users cannot modify or delete `root`.
  - `CmdChangeUserPassword` (`19`), `CmdCollectionItemList` (`11`), `CmdBackup` (`23`), and `CmdRestore` (`24`) are strictly **`root`-only**.
- **Password & Rate-Limit Rules:**
  - Passwords are hashed with `bcrypt` and limited to **`72` UTF-8 bytes** (`MaxBcryptPasswordBytes`).
  - Failed logins are rate-limited per client IP (`10` failures in a `30s` rolling window trigger a `5s` lockout).
- **Instant Session Revocation:**
  - Every `UserCreate`, `UserUpdate`, `UserDelete`, `ChangeUserPassword`, and `Restore` atomically increments `globalAuthGeneration`.
  - On the very next command from any already-connected session, the server detects the generation mismatch, reloads the user's record from `_system`, and either refreshes updated permissions live or immediately closes the socket with `StatusUnauthorized` (`"Session invalidated..."`) if the user was deleted or had their password rotated.

---

## 6. Complete Functional Reference (All 27 Commands)

### Protocol Commands & Status Codes

LunaDB uses a Little-Endian binary protocol over TLS 1.2+. Every request begins with a 1-byte `CommandType` opcode (`1..27`) followed by length-prefixed strings (`uint32` length + UTF-8 bytes) and/or BSON byte payloads (`uint32` length + BSON bytes). Every response returns a 1-byte `ResponseStatus` (`1..6`), a length-prefixed status message, and a length-prefixed data payload.

#### All 27 Opcodes (`internal/protocol/protocol.go`)

| Opcode | Constant | Permission Required | TX-Capable | Behavior |
|---:|---|---|:---:|---|
| `1` | `CmdCollectionCreate` | `write` on collection | No | Creates a user collection (non-`_*`, `<= 255` chars) and registers its automatic `_id` index. |
| `2` | `CmdCollectionDelete` | `write` on collection | No | Drops a collection, its catalog entry, and all associated secondary and case-folded indexes across shards. |
| `3` | `CmdCollectionList` | Authenticated | No | Returns `{"list": [...]}` containing all user collections visible to the user (`read` or `write`). |
| `4` | `CmdCollectionIndexCreate` | `write` on collection | No | Creates a typed B-Tree index (`_idx_*`) and case-folded index (`_idx_ci_*`) with atomic backfill of existing documents. |
| `5` | `CmdCollectionIndexDelete` | `write` on collection | No | Removes an index (and its `_idx_ci_*` companion) from all shards and `_catalog`. `_id` cannot be deleted. |
| `6` | `CmdCollectionIndexList` | `read` on collection | No | Returns `{"list": [...]}` of indexed fields for the collection (`StatusNotFound` if collection does not exist). |
| `7` | `CmdCollectionItemSet` | `write` on collection | Yes | Atomic `MustNotExist` insert. Empty key auto-generates a UUID. Sets `_id`, `created_at`, `updated_at` (UTC) and returns the stored BSON document. |
| `8` | `CmdCollectionItemSetMany` | `write` on collection | Yes | Bulk insert from BSON `{"array": [...]}` with duplicate-key protection and auto-UUIDs for missing `_id`. |
| `9` | `CmdCollectionItemGet` | `read` on collection | Yes (RYW) | Point lookup by key. Returns stored BSON document or `StatusNotFound`. Observes uncommitted writes inside a transaction. |
| `10` | `CmdCollectionItemDelete` | `write` on collection | Yes | Deletes a document by key and removes its index entries (`StatusNotFound` if missing outside a transaction). |
| `11` | `CmdCollectionItemList` | **`root` only** | No | Streams all documents in a collection as `{"results": [...]}`. |
| `12` | `CmdCollectionQuery` | `read` on collection (+ `read` on each `lookups[].from`) | No | Executes structured queries (filter, sort, pagination, projection, `COUNT`, `DISTINCT`, `GROUP BY`/aggregations, `HAVING`, 1-to-N `lookups`, `EXPLAIN`). |
| `13` | `CmdCollectionItemDeleteMany` | `write` on collection | Yes | Deletes up to `100,000` keys in one call. |
| `14` | `CmdCollectionItemUpdate` | `write` on collection | Yes | Shallow patch merge onto an existing document (`StatusNotFound` if missing). Preserves `_id` and `created_at`, refreshes `updated_at`, returns updated BSON doc outside TX. |
| `15` | `CmdCollectionItemUpdateMany` | `write` on collection | Yes | Applies `{"array": [{"_id": "...", "patch": {...}}]}`. Returns `{"failed_keys": [...]}` if any keys failed or were not found. |
| `16` | `CmdCollectionUpdateWhere` | `write` on collection | Yes | Queries matching keys and applies a shallow patch in bounded `10,000`-key chunks. |
| `17` | `CmdCollectionDeleteWhere` | `write` on collection | Yes | Queries matching keys and deletes them in bounded `10,000`-key chunks. |
| `18` | `CmdAuthenticate` | Pre-auth | No | Authenticates a session (`username <= 1024 B`, `password <= 72 B`). |
| `19` | `CmdChangeUserPassword` | **`root` only** | No | Rotates a user's `bcrypt` password (`<= 72 B`) and bumps `globalAuthGeneration`. |
| `20` | `CmdUserCreate` | `root` or `_system:write` | No | Atomically creates a new user (`MustNotExist`, `<= 72 B` password) with a permissions map and bumps `globalAuthGeneration`. |
| `21` | `CmdUserUpdate` | `root` or `_system:write` | No | Replaces a non-`root` user's permissions map and bumps `globalAuthGeneration`. |
| `22` | `CmdUserDelete` | `root` or `_system:write` | No | Deletes a non-`root` user and immediately revokes their active sessions via `globalAuthGeneration`. |
| `23` | `CmdBackup` | **`root` only** | No | Takes an atomic, cross-shard hot unified backup into `backups/lunadb_backup_YYYYMMDD_HHMMSS_<usec>_<seq>.db`. |
| `24` | `CmdRestore` | **`root` only** | No | Pre-validates and restores a backup file from `backups/`, re-shards across current `LUNADB_NUM_SHARDS`, aborts active TXs, reloads catalog, and bumps `globalAuthGeneration`. |
| `25` | `CmdBegin` | Authenticated | Starts TX | Begins an isolated transaction on the connection and returns its TX ID bytes. |
| `26` | `CmdCommit` | Authenticated | Ends TX | Atomically commits buffered writes (0-shard no-op, 1-shard 1PC, or multi-shard 2PC). |
| `27` | `CmdRollback` | Authenticated | Ends TX | Aborts the active transaction and discards its write buffer. |

#### Response Status Codes (`1..6`)

| Code | Constant | Name | Meaning |
|---:|---|---|---|
| `1` | `StatusOk` | `OK` | Command succeeded. |
| `2` | `StatusNotFound` | `NOT_FOUND` | Requested collection, item, user, index, or backup does not exist. |
| `3` | `StatusError` | `ERROR` | Server-side execution error (e.g., duplicate key on `Set`, transaction commit failure, I/O error). |
| `4` | `StatusBadCommand` | `BAD_COMMAND` | Malformed wire frame or unknown opcode. **The server immediately closes the TCP socket.** |
| `5` | `StatusUnauthorized` | `UNAUTHORIZED` | Missing authentication, insufficient RBAC permission, or revoked session (`"Session invalidated..."` closes the socket). |
| `6` | `StatusBadRequest` | `BAD_REQUEST` | Invalid arguments, query syntax, collection name, or limit violation (connection remains open). |

---

### Collections & Indexes

- **Collection names:** Must be non-empty, `<= 255` characters, and cannot start with `_` (reserved for internal system/index buckets). Underscores inside names (e.g., `order_items_2026`) are fully supported.
- **Automatic `_id` index:** Every collection automatically receives an `_id` index upon creation.
- **Secondary index creation (`CmdCollectionIndexCreate`):** Atomically creates both `_idx_<len>:<col>_<field>` and `_idx_ci_<len>:<col>_<field>` and backfills all existing documents across every shard. Dot-notation fields (e.g., `"meta.tier"`) are supported for indexing and querying.

---

### Single & Bulk CRUD

- **`Set` (`CmdCollectionItemSet`):**
  - Strictly enforces **`MustNotExist`**: if the explicit key already exists, the server returns `StatusError` (`"already exists"`). Use `Update` to modify existing documents.
  - Passing an empty key (`""`) instructs the server to generate a unique UUIDv4 as `_id` (retrying up to 5 times on collision).
  - Automatically populates `_id`, `created_at` (UTC), and `updated_at` (UTC) and returns the persisted BSON document.
- **`Get` (`CmdCollectionItemGet`):**
  - Returns the stored BSON document (`StatusOk`) or `StatusNotFound` if the key does not exist.
  - Inside an active transaction, returns uncommitted writes from the transaction buffer (**Read-Your-Own-Writes**), including `StatusNotFound` for keys deleted within the same transaction.
- **`Update` (`CmdCollectionItemUpdate`):**
  - Performs a **shallow merge** of top-level patch fields onto the existing document.
  - Protects `_id` and `created_at` from modification and automatically updates `updated_at` (UTC).
  - Atomically removes stale secondary index entries and inserts updated ones.
  - Outside a transaction, returns the full updated BSON document in the response payload.
- **`Delete` (`CmdCollectionItemDelete`):**
  - Removes the document and all of its secondary/case-folded index entries. Returns `StatusNotFound` if the key does not exist outside a transaction.
- **`SetMany` (`CmdCollectionItemSetMany`):**
  - Accepts a BSON document wrapping an array: `{"array": [doc1, doc2, ...]}`.
  - Assigns UUIDs to items without `_id`, deduplicates keys, and persists batches per shard.
- **`UpdateMany` (`CmdCollectionItemUpdateMany`):**
  - Accepts `{"array": [{"_id": "key1", "patch": {"status": "shipped"}}, ...]}`.
  - If any keys fail or do not exist, the response payload includes `{"failed_keys": ["missing_key", ...]}` while valid keys are updated.
- **`DeleteMany` (`CmdCollectionItemDeleteMany`):**
  - Deletes up to **`100,000` keys** in a single command (`MaxDeleteKeysCount`).
- **`UpdateWhere` & `DeleteWhere` (`CmdCollectionUpdateWhere`, `CmdCollectionDeleteWhere`):**
  - Evaluates a standard `Query` filter and streams matching keys in bounded **`10,000`-key chunks** to avoid OOM spikes on large collections.
- **`CollectionItemList` (`CmdCollectionItemList`):**
  - Strictly **`root`-only**. Streams every document in the collection wrapped in `{"results": [...]}`.

---

### Query Engine

Queries are serialized as BSON documents matching `handler.Query`:

```json
{
  "filter": { ... },
  "order_by": [{ "field": "amount", "direction": "desc" }],
  "limit": 50,
  "offset": 0,
  "projection": ["_id", "customer_id", "amount", "meta.tier"],
  "count": false,
  "distinct": "",
  "group_by": [],
  "aggregations": {},
  "having": {},
  "lookups": [],
  "explain": false
}
```

#### `limit` and Default `order_by` Semantics

- **Document queries** (queries without `count`, `distinct`, `group_by`, or `aggregations`):
  - If `limit` is omitted (`nil`) or exceeds `1000`, the server automatically defaults/caps `limit` to **`1000`**.
  - Passing an explicit **`"limit": 0`** returns an empty result array `[]` (never falls back to `1000`).
  - If `order_by` is omitted, the server defaults to `[{"field": "_id", "direction": "asc"}]` for deterministic pagination across shards.
- **Analytical queries** (`count`, `distinct`, `group_by`, `aggregations`):
  - Never truncated by the `1000`-row cap unless you explicitly supply `limit` (and optional `offset`/`order_by`).

#### All 11 Leaf Filter Operators

Leaf conditions use `{ "field": "<path>", "op": "<operator>", "value": <val> }` (no `$` prefixes). Nested document fields are accessed via dot-notation (e.g. `"meta.score"`).

| Operator | Syntax / `value` Type | Notes |
|---|---|---|
| `"="` | Any BSON scalar (or `null`) | Strict type equality (no string-to-number coercion; exact `int64`/`float64` comparison). Uses secondary index when present. |
| `"!="` | Any BSON scalar | Strict inequality within comparable types. |
| `">"` | Number, String, Bool, DateTime | Strict same-category comparison. Uses B-Tree index range scan. |
| `">="` | Number, String, Bool, DateTime | Inclusive lower bound. Uses B-Tree index range scan. |
| `"<"` | Number, String, Bool, DateTime | Exclusive upper bound. Uses B-Tree index range scan. |
| `"<="` | Number, String, Bool, DateTime | Inclusive upper bound. Uses B-Tree index range scan. |
| `"like"` | String pattern | **Case-insensitive.** `%` is the multi-character wildcard (`"pre%"`, `"%suf"`, `"%mid%"`). **`_` is matched literally** (not a single-character wildcard). Uses the `_idx_ci_` case-folded index for `'prefix%'` patterns of any length in O(1) per shard; falls back to zero-alloc fast matchers or bounded LRU regex cache (512 entries) for `%mid%`/`%suf`. |
| `"in"` | Array `[v1, v2, ...]` | Matches if the field strictly equals any element in the list. |
| `"between"` | 2-element Array `[low, high]` | Inclusive range `low <= field <= high`. Uses B-Tree index range scan. |
| `"is null"` | *(omit `value`)* | Matches documents where the field is missing or explicitly `null`. |
| `"is not null"` | *(omit `value`)* | Matches documents where the field exists and is non-`null`. |

#### All 3 Logical Operators (`and`, `or`, `not`)

Logical operators can be nested arbitrarily (no `$` prefix):

```json
{
  "filter": {
    "and": [
      { "field": "status", "op": "=", "value": "paid" },
      {
        "or": [
          { "field": "meta.tier", "op": "in", "value": ["gold", "platinum"] },
          { "field": "amount", "op": "between", "value": [500, 2000] }
        ]
      },
      {
        "not": { "field": "email", "op": "like", "value": "%@blocked.test" }
      }
    ]
  }
}
```

#### `ORDER BY`, `LIMIT`, `OFFSET` & `projection`

- `order_by`: Array of `{"field": "<path>", "direction": "asc" | "desc"}`. When sorting by a single indexed field whose filter bounds are fully satisfied by that index, LunaDB uses the **B-Tree Order Scan Fast Path** with **Index-Only Offset Skipping** (skipping `offset` keys in the shard merge without reading or decompressing the skipped documents from disk).
- `projection`: Explicit list of field paths to include in returned documents (supports nested dot-notation like `"meta.tier"`). **`_id` is included only if explicitly listed in `projection`.**

#### `COUNT(*)`, `DISTINCT`, `GROUP BY`, Aggregations & `HAVING`

- **`COUNT(*)`:** Set `"count": true` (with optional `"filter"`). Returns `{"results": {"count": 42}}`.
- **`DISTINCT`:** Set `"distinct": "country"` (with optional `"filter"`, `"order_by"`, `"limit"`, `"offset"`). Uses an **Index-Only Distinct Scan** when unfiltered on an indexed field. Returns `{"results": ["AR", "CO", "US"]}` (or `[]` when empty).
- **`GROUP BY` + 5 Aggregations + `HAVING`:**
  - Supported aggregation functions (`func`): `"count"`, `"sum"`, `"avg"`, `"min"`, `"max"`.
  - Unfiltered single-field `GROUP BY` with only `count("*")` runs as an **Index-Only Group-By Scan** when indexed.
  - Pure unfiltered aggregations execute via **64-way Lock-Striped Parallel Streaming**.
  - Empty aggregation results return an empty array `[]`.

```json
{
  "filter": { "field": "status", "op": "!=", "value": "cancelled" },
  "group_by": ["country"],
  "aggregations": {
    "order_count": { "func": "count", "field": "*" },
    "total_sales": { "func": "sum", "field": "amount" },
    "avg_order":   { "func": "avg", "field": "amount" },
    "min_order":   { "func": "min", "field": "amount" },
    "max_order":   { "func": "max", "field": "amount" }
  },
  "having": { "field": "total_sales", "op": ">=", "value": 1000 },
  "order_by": [{ "field": "total_sales", "direction": "desc" }]
}
```

#### 1-to-N `lookups` (Single & Chained Joins)

`lookups` performs server-side left-outer 1-to-N joins. Each stage **always** populates the `as` field with an **array** (`[]` when no foreign documents match). The authenticated user must hold `read` permission on every `from` collection (validated before execution). Chained joins can reference fields populated by earlier stages using dot-notation.

```json
{
  "filter": { "field": "status", "op": "=", "value": "paid" },
  "lookups": [
    {
      "from": "customers",
      "localField": "customer_id",
      "foreignField": "_id",
      "as": "customer_docs"
    },
    {
      "from": "regions",
      "localField": "customer_docs.region_id",
      "foreignField": "_id",
      "as": "region_docs"
    }
  ],
  "limit": 20
}
```

#### Execution Plans (`EXPLAIN`)

Set `"explain": true` on any `Query` to inspect the optimizer's chosen plan without returning document rows:

```json
{
  "filter": { "field": "code", "op": "like", "value": "ORD-004%" },
  "explain": true
}
```

Example response inside `results[0]`:

```json
{
  "collection": "orders",
  "index_only_scan": false,
  "index_only_offset_skip": false,
  "case_insensitive_index": true,
  "scan_type": "Case-Insensitive Index Prefix Scan",
  "index_used": "code",
  "estimated_filter_cost": 100,
  "used_index_merge": false,
  "execution_time": "31.2µs"
}
```

| `EXPLAIN` Field | Type | Description |
|---|---|---|
| `collection` | `string` | Target collection name. |
| `scan_type` | `string` | Selected plan: `"Index-Only Distinct Scan"`, `"Index-Only Group-By Scan"`, `"Streaming Aggregation Scan (Lock-Striped)"`, `"B-Tree Order Scan (Deep Pagination Fast Path)"`, `"Index Merge (OR) Scan"`, `"Case-Insensitive Index Prefix Scan"`, `"Index Lookup Scan"`, `"Full Table Scan (Filtered)"`, or `"Full Table Scan (Sequential)"`. |
| `index_used` | `string` | Indexed field name(s) selected by the optimizer (comma-separated on `OR` Index Merge; empty on full scans). |
| `index_only_scan` | `bool` | `true` when answered solely from secondary index buckets without reading document payloads. |
| `index_only_offset_skip` | `bool` | `true` when `OFFSET` rows are skipped purely inside the indexed K-Way Merge without reading/decompressing skipped documents. |
| `case_insensitive_index` | `bool` | `true` when a `LIKE 'prefix%'` predicate uses the auxiliary `_idx_ci_` case-folded B-Tree index. |
| `used_index_merge` | `bool` | `true` when an `or` query merges multiple secondary indexes. |
| `estimated_filter_cost` | `int` | Estimated index cardinality cost for the filter (`0` if not evaluated). |
| `execution_time` | `string` | Duration taken to plan/estimate the query. |

---

### BSON Data Types & Protocol Limits

#### Supported BSON Types & Strict Comparison Rules

- **Native BSON types:** `int32`, **`int64` (exact precision beyond `2^53`, e.g., Snowflake IDs up to `±9223372036854775807`)**, `float64`, UTF-8 `string`, `bool`, UTC `DateTime`, `null`, `Binary`, nested documents, and arrays.
- **Zero type coercion:** `"42"` never equals `42`, and `true` never equals `1`. Within the numeric category, `int32`, `int64`, and `float64` are compared with exact mathematical precision (`compareInt64WithFloat64` avoids `float64` rounding loss above `2^53`).
- **Canonical cross-category sort order** (matching on-disk index bytes 1:1): `Null < Number < String < Bool < DateTime < Other`.

#### Anti-OOM & Security Protocol Limits

| Limit | Constant | Value | Scope |
|---|---|---:|---|
| Auth field max length | `MaxAuthFieldLen` | `1 KB` (`1,024 B`) | `username` / `password` wire framing |
| Password max length | `MaxBcryptPasswordBytes` | `72 B` | `bcrypt` UTF-8 byte ceiling (enforced on auth, create, rotate) |
| Username max length | `MaxUsernameLen` | `128 B` | Validated on user creation/updates |
| Collection name max length | `MaxCollectionNameLen` | `255 B` | User collection names (no leading `_`) |
| Document key max length | `MaxBboltKeySize` | `32 KB` (`32,768 B`) | `_id` key size limit in `bbolt` |
| String argument max length | `MaxStringLen` | `32 MB` | General protocol string arguments |
| Binary/BSON argument max length | `MaxBytesLen` | `64 MB` | Single BSON payload frame argument |
| Max decompressed record size | `DefaultMaxDecompressedSize` | `64 MB` | Anti-zip-bomb ceiling when reading `zlib`-compressed records |
| Max keys in `DeleteMany` | `MaxDeleteKeysCount` | `100,000` | Key array count limit |
| Max total payload per frame | `MaxTotalPayloadLen` | `160 MB` | Aggregate frame payload limit |

---

### ACID Transactions (1PC / 2PC)

1. **`CmdBegin` (`25`):** Opens a connection-scoped transaction and returns its TX ID. Only one active transaction may exist per connection at a time.
2. **Transactional Operations & Read-Your-Own-Writes:** `Set`, `SetMany`, `Update`, `UpdateMany`, `Delete`, `DeleteMany`, `UpdateWhere`, and `DeleteWhere` buffer mutations in the transaction's write set. Calling `Get` (`CmdCollectionItemGet`) inside the transaction reads the uncommitted write buffer first (RYW), while other concurrent connections continue seeing only previously committed data.
3. **`CmdCommit` (`26`):**
   - **0 shards modified:** Completes in memory.
   - **1 shard modified (1PC Fast-Path):** Commits all folded document writes and index updates in a single atomic `bbolt.Update` (`1 fsync`), skipping coordinator WAL writes.
   - **2+ shards modified (Full 2PC):** Runs Phase 1 (`_2pc_prepared` + WAL `PREPARED`), commits WAL `COMMITTED` with a monotonic LSN, executes Phase 2 across shards in ascending lock order, and finalizes WAL `DONE`.
4. **`CmdRollback` (`27`):** Discards buffered writes and closes the transaction.
5. **Error Handling Contract:**
   - **Logical server errors** (`StatusError`, `StatusNotFound`, `StatusBadRequest`, non-revocation `StatusUnauthorized`) keep the transaction **open** and the TCP connection **alive** so the client can explicitly invoke `Rollback`.
   - **Transport/framing errors, `StatusBadCommand`, or revoked sessions** close the socket, causing the server to automatically roll back the abandoned transaction.

---

### Backup & Restore

- **Online Hot Backup (`CmdBackup`, `root` only):**
  - Acquires an exclusive global barrier, snapshots all shards and metadata consistently into a single unified `bbolt` file in `backups/lunadb_backup_YYYYMMDD_HHMMSS_<usec>_<seq>.db`, and resumes normal traffic immediately.
- **Online Restore (`CmdRestore <filename>`, `root` only):**
  - Strictly validates `<filename>` to stay within `backups/` (rejecting path traversal, slashes, or symlinks outside the directory).
  - Pre-validates the entire backup archive before modifying any live shard.
  - Aborts active transactions, wipes and re-shards all data across the server's configured `LUNADB_NUM_SHARDS`, auto-migrates/rebuilds secondary and case-folded indexes, reloads the collection catalog, and increments `globalAuthGeneration` to invalidate stale sessions.
- **Boot-Time Restore (`LUNADB_RESTORE_FILE`):**
  - Set `LUNADB_RESTORE_FILE=backups/<filename>.db` in `.env` (useful when changing `LUNADB_NUM_SHARDS` on a fresh `data/` directory).
  - Restores and re-shards before opening the TLS listener, then renames the source file to `<filename>.db.restored` so subsequent restarts do not overwrite newer data.

---

## 7. Interactive CLI Client

LunaDB ships with an interactive TLS CLI client (`./bin/lunadb-client`) featuring Tab autocompletion, quoted/inline JSON parsing, `.json` file loading, exact `int64 > 2^53` preservation, masked password prompts, transaction state indicators (`admin[TX]> `), and sensitive-command history filtering.

**Local connection (prompts securely for password):**

```bash
./bin/lunadb-client -u admin
```

**Inside Docker (as `root` over `localhost`):**

```bash
docker exec -it <container-id> lunadb-client -u root
```

For the complete step-by-step CLI manual covering all 30 commands, flags, quoting rules, queries, transactions, and RBAC administration, see **[`docs/client.md`](docs/client.md)**.

---

## 8. Real Benchmarks (`LunaDB` vs `PostgreSQL 18.3`)

The benchmarks below come directly from the automated parity and performance suite ([`LunaDB-test`](../LunaDB-test/README.md), run `20261210_122252`, scale `medium`: **10,000** orders, **1,000** customers, **16** concurrent workers, **4** LunaDB shards).

### Test Conditions & Fairness Disclosures

- **Functional Parity Verified:** **26/26 PASS** in Go and **26/26 PASS** in Node.js (exact result equality against PostgreSQL across CRUD, all query operators, aggregations, 1-to-N chained lookups, `EXPLAIN`, BSON `int64 > 2^53`, ACID transactions, concurrency, RBAC, and backup/restore).
- **Runtimes:** Go `1.26.1` (`LunaDB-client-go` vs `pgx/v5`), Node.js `v22.22.3` (`LunaDB-Client-NodeJS` vs `pg`), PostgreSQL `18.3` (`x86_64-pc-linux-gnu`).
- **Transport:** **LunaDB uses mandatory TLS 1.2+** (`TCP_NODELAY`), whereas PostgreSQL ran over **unencrypted local TCP (`ssl=off`)**.
- **Durability:** Both engines ran with **real ACID `fsync` durability** (`bbolt` `fsync` before ACK in LunaDB vs `synchronous_commit=on` WAL in PostgreSQL).
- **Data Models:** Primary comparison contrasts LunaDB BSON documents + on-disk B-Tree secondary indexes against PostgreSQL `id TEXT PRIMARY KEY, doc JSONB NOT NULL` with equivalent typed B-Tree expression indexes (after `ANALYZE`). Four key read/analytics workloads also include native typed PostgreSQL relational tables (`PG Rel`) as a reference ceiling.

### Throughput (`ops/sec`) & Latency (`p50 / p95 ms`)

| Scenario | Category | LunaDB Go<br>ops/s (`p50 / p95 ms`) | PG JSONB Go<br>ops/s (`p50 / p95 ms`) | PG Rel Go<br>ops/s | LunaDB NodeJS<br>ops/s (`p50 / p95 ms`) | PG JSONB NodeJS<br>ops/s (`p50 / p95 ms`) | PG Rel NodeJS<br>ops/s |
|---|---|---:|---:|---:|---:|---:|---:|
| **Get point lookup by `_id` (PK)** | Reads | **48,754** (`0.02 / 0.03`) | 19,738 (`0.05 / 0.06`) | 24,455 | **20,497** (`0.04 / 0.07`) | 8,395 (`0.11 / 0.17`) | 8,593 |
| **Query equality indexed (`customer_id`)** | Queries | **19,961** (`0.04 / 0.09`) | 7,348 (`0.13 / 0.17`) | — | **9,401** (`0.09 / 0.14`) | 4,459 (`0.21 / 0.27`) | — |
| **Query `LIKE` prefix (`_idx_ci_`)** | Queries | **13,781** (`0.06 / 0.14`) | 4,183 (`0.23 / 0.29`) | — | **6,559** (`0.13 / 0.25`) | 3,167 (`0.30 / 0.38`) | — |
| **Query range + `ORDER BY` + `LIMIT/OFFSET`** | Queries | **5,610** (`0.14 / 0.38`) | 1,650 (`0.61 / 0.74`) | 13,167 | **2,925** (`0.26 / 0.60`) | 1,160 (`0.85 / 1.06`) | 6,420 |
| **Query `LIKE` contains (full scan)** | Queries | **742** (`1.35 / 1.72`) | 165 (`6.07 / 6.52`) | — | **506** (`1.86 / 2.76`) | 102 (`8.87 / 14.88`) | — |
| **Lookup 1-to-N (50 customers -> orders)** | Analytics | **169** (`5.69 / 7.23`) | 32 (`30.88 / 52.26`) | 75 | **102** (`9.66 / 12.25`) | 33 (`30.58 / 50.61`) | 78 |
| **`GROUP BY` + `COUNT/SUM/AVG/MIN/MAX`** | Analytics | **133** (`7.51 / 8.17`) | 112 (`8.91 / 9.21`) | 551 | **142** (`7.02 / 7.62`) | 113 (`8.79 / 9.13`) | 522 |
| **`SetMany` batch (500 docs/batch)** | Writes | 83 (`11.62 / 14.86`) | **97** (`9.57 / 12.19`) | — | **78** (`12.07 / 16.03`) | 74 (`12.59 / 17.91`) | — |
| **`UpdateMany` batch (100 docs/batch)** | Writes | 159 (`5.37 / 11.29`) | **168** (`5.89 / 8.71`) | — | **195** (`5.40 / 5.63`) | 187 (`5.46 / 6.65`) | — |
| **`Set` sequential (1-by-1 durable)** | Writes | 521 (`1.67 / 3.54`) | **1,171** (`0.81 / 1.10`) | — | 452 (`1.92 / 3.98`) | **1,097** (`0.82 / 1.13`) | — |
| **`Update` partial patch (1-by-1)** | Writes | 669 (`1.33 / 2.84`) | **1,231** (`0.79 / 0.96`) | — | 579 (`1.37 / 2.98`) | **1,016** (`0.94 / 1.29`) | — |
| **ACID Tx (`Begin + Set + Update + Commit`)** | Transactions | 522 (`1.66 / 3.16`) | **1,076** (`0.86 / 1.09`) | — | 518 (`1.57 / 3.17`) | **1,069** (`0.81 / 1.29`) | — |
| **`Set` concurrent (16w / Group Commit)** | Writes | 2,424 (`6.55 / 10.49`) | **9,213** (`1.45 / 2.74`) | — | 2,112 (`6.80 / 11.60`) | **8,321** (`1.60 / 3.25`) | — |
| **Mixed 70R/30W concurrent (16w)** | Concurrency | 7,215 (`0.08 / 9.22`) | **23,706** (`0.29 / 2.08`) | — | 6,812 (`0.15 / 9.60`) | **14,051** (`0.86 / 2.32`) | — |

### Architectural Takeaways

- **Reads, Indexes, `LIKE` & Joins:** Even while paying full TLS 1.2+ encryption overhead, LunaDB outperforms PostgreSQL JSONB by **2.4x–5.3x** across point lookups (`48,754 ops/s`), indexed equality (`19,961 ops/s`), case-insensitive prefix `LIKE` (`13,781 ops/s`), range + `ORDER BY` + `LIMIT/OFFSET` (`5,610 ops/s`), full-scan `LIKE` contains (`742 ops/s`), and 1-to-N lookups (`169 ops/s`, also **2.25x faster than PostgreSQL typed relational joins**).
- **Durable Single-Row Writes (`bbolt` CoW vs PostgreSQL WAL):** Because `bbolt` rewrites copy-on-write B+Tree pages + meta pages on each physical `fsync`, individual durable commits (`Set`/`Update`/1PC Tx) take `~1.3–1.9 ms` compared to PostgreSQL's sequential append-only WAL (`~0.8–0.9 ms`), and concurrent write bursts serialize per shard. For write-intensive ingestion in LunaDB, prefer **`SetMany`** and **`UpdateMany`** (where LunaDB matches or slightly leads PostgreSQL JSONB at `78–83` and `159–195` batches/sec).

---

## 9. Official Connectors

- **Go SDK (`LunaDB-client-go`):** Thread-safe, context-aware, connection-pooled Go client (`github.com/adoboscan21/lunadb-client-go`) — see [`LunaDB-client-go/README.md`](../LunaDB-client-go/README.md).
- **Node.js / TypeScript SDK (`LunaDB-Client-NodeJS`):** Async ESM/TypeScript client (`lunadb-client`, `Node >= 20.19.0`) with `AbortSignal`, per-call timeouts, and `int64 > 2^53` support (`Long` / opt-in `BigInt`) — see [`LunaDB-Client-NodeJS/README.md`](../LunaDB-Client-NodeJS/README.md).
- **Parity & Benchmark Suite (`LunaDB-test`):** Automated end-to-end functional parity and performance harness comparing LunaDB vs PostgreSQL — see [`LunaDB-test/README.md`](../LunaDB-test/README.md).

---

## 10. Support the Project

LunaDB is an open-source database engine built from scratch in Go. If LunaDB has helped you build, learn, or scale your applications, consider supporting its development:

- **Donate via PayPal:** [paypal.me/AdonayB](https://paypal.me/AdonayB)
- **Star the repository** and share it with your engineering team.
- **Report issues or submit pull requests** to help improve the engine and its official connectors.
