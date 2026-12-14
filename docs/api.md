# LunaDB Standalone HTTP/2 Edge API Gateway (`cmd/api` — `v3.0.0`)

**`lunadb-api`** (`cmd/api`) is a standalone, stateless **HTTP/2 + HTTP/1.1 Edge & Serverless API gateway** decoupled completely from the core `lunadb-server` database engine. It has **zero dependencies** on `internal/store`, `internal/storage`, `internal/handler`, or Pebble — communicating exclusively with `lunadb-server` over **persistent, `TCP_NODELAY` TLS 1.2+ binary connection pools** with automatic Protocol v2.1 negotiation (`CmdHello`) and Fast-Auth session tokens (`CmdAuthToken`).

In **`v3.0.0`**, `lunadb-api` supports **two clean operating modes**:
1. **Static Single-Tenant Mode (default self-hosted):** Routes all requests directly to one configured upstream `lunadb-server` (`LUNADB_API_UPSTREAM_HOST` / `LUNADB_API_UPSTREAM_PORT`).
2. **Dynamic Multi-Tenant Mode (`LUNADB_API_RESOLVER_URL`):** Resolves incoming `Host` / `X-LunaDB-Endpoint` headers dynamically against an external HTTP control-plane resolver with an in-memory **LRU route cache**, **`singleflight` Scale-to-Zero wake-up coalescing**, a bounded **`TenantPoolRegistry`** with idle pool eviction, instant route invalidation (`POST /internal/invalidate`), and per-endpoint Prometheus egress metering (`GET /metrics`).

```text
Cloudflare Workers / Vercel Edge / Deno / Browsers / HTTP Clients
        │  HTTPS (HTTP/2 + TLS 1.2+, JSON or application/bson)
        ▼
┌────────────────────────────────────────────────────────┐
│  lunadb-api (cmd/api) — Stateless Edge Gateway         │
│  • Per-identity persistent TLS 1.2+ connection pool    │
│  • Hot-reloadable TLS (SIGHUP / mtime watcher)         │
│  • Anti-slowloris timeouts, 32 MiB cap, CORS allowlist │
└───────────────────────────┬────────────────────────────┘
                            │  TCP/TLS 1.2+ Binary Protocol (CmdHello + CmdAuthToken)
                            ▼
┌────────────────────────────────────────────────────────┐
│  lunadb-server — Core ACID Pebble LSM + MVCC Engine    │
└────────────────────────────────────────────────────────┘
```

---

## 1. Building & Running `lunadb-api`

```bash
# Build static binary (zero CGO)
CGO_ENABLED=0 go build -o lunadb-api ./cmd/api

# Cross-compile for Windows (amd64)
CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -o lunadb-api.exe ./cmd/api

# Run against a local lunadb-server
./lunadb-api \
  -listen :8443 \
  -tls-cert certificates/server.crt \
  -tls-key certificates/server.key \
  -upstream-host 127.0.0.1 \
  -upstream-port 5876 \
  -upstream-ca certificates/server.crt \
  -pool-size 32

# Built-in fast container healthcheck probe (< 5 ms, exits 0 when /v1/health is OK)
./lunadb-api healthcheck
```

---

## 2. Configuration Reference (CLI Flags & Environment Variables)

Precedence: **CLI flags > Environment variables > `.env` > Defaults**. See [cmd/api/.example.env](../cmd/api/.example.env) for a ready-to-copy template.

| Environment Variable | CLI Flag | Default | Description |
|---|---|---|---|
| `LUNADB_API_LISTEN_ADDR` | `-listen` | `:8443` | HTTP/2 + HTTP/1.1 listener bind address (`host:port` or `:port`). |
| `LUNADB_API_TLS_CERT` | `-tls-cert` | `certificates/server.crt` | TLS 1.2+ server certificate path (hot-reloaded via `SIGHUP` or 5s mtime watcher). |
| `LUNADB_API_TLS_KEY` | `-tls-key` | `certificates/server.key` | TLS 1.2+ private key path. |
| `LUNADB_API_TLS_DISABLED` | `-tls-disabled` | `false` | Disables TLS on the API listener (use **only** behind an external TLS terminator). |
| `LUNADB_API_UPSTREAM_HOST` | `-upstream-host` | `127.0.0.1` | Upstream `lunadb-server` hostname, IPv4, or IPv6 address. |
| `LUNADB_API_UPSTREAM_PORT` | `-upstream-port` | `5876` | Upstream `lunadb-server` TCP/TLS binary protocol port. |
| `LUNADB_API_UPSTREAM_CA` | `-upstream-ca` | `certificates/server.crt` | PEM CA/server certificate used to verify the upstream `lunadb-server`. |
| `LUNADB_API_UPSTREAM_SERVER_NAME` | `-upstream-server-name` | `""` *(host)* | Optional TLS SNI / hostname override for upstream certificate validation. |
| `LUNADB_API_UPSTREAM_INSECURE` | `-upstream-insecure` | `false` | Skips upstream TLS verification (development/testing only). |
| `LUNADB_API_POOL_SIZE` | `-pool-size` | `32` | Maximum persistent authenticated TLS connections to `lunadb-server` (LRU evicted per caller identity). |
| `LUNADB_API_DIAL_TIMEOUT` | `-dial-timeout` | `10s` | Upstream TCP dial + TLS handshake + `HELLO`/`AUTH` timeout. |
| `LUNADB_API_REQUEST_TIMEOUT` | `-request-timeout` | `30s` | Per-request upstream round-trip timeout (`504 ERR_TIMEOUT` when exceeded). |
| `LUNADB_API_ACQUIRE_TIMEOUT` | `-acquire-timeout` | `10s` | Maximum wait for a free upstream connection slot when all `pool-size` sockets are busy. |
| `LUNADB_API_SHUTDOWN_TIMEOUT` | `-shutdown-timeout` | `10s` | Graceful HTTP draining timeout on `SIGINT` / `SIGTERM`. |
| `LUNADB_API_CORS_ORIGINS` | `-cors-origins` | `""` *(disabled)* | Comma-separated allowed CORS origins (e.g., `https://app.example.com`) or `*`. Handles `OPTIONS` preflight cleanly. |
| `LUNADB_API_LOG_LEVEL` | `-log-level` | `info` | Structured JSON log level (`debug`, `info`, `warn`, `error`). |
| `LUNADB_API_LOG_FILE` | `-log-file` | `""` *(stdout)* | Optional size-rotating JSON log file path. |
| `LUNADB_API_LOG_MAX_SIZE_MB` | — | `100` | Maximum log file size in MiB before rotation (when `LUNADB_API_LOG_FILE` is set). |
| `LUNADB_API_LOG_MAX_BACKUPS` | — | `5` | Maximum number of rotated log files retained. |
| `LUNADB_API_RESOLVER_URL` | `-resolver-url` | `""` *(static mode)* | Enables dynamic multi-tenant routing by querying `<url>?host=<host>` via HTTP `GET`. |
| `LUNADB_API_RESOLVER_TOKEN` | `-resolver-token` | `""` | Bearer token sent to the resolver AND required on `POST /internal/invalidate`. |
| `LUNADB_API_RESOLVER_CACHE_TTL` | `-resolver-cache-ttl` | `30s` | Positive TTL for cached `ready` endpoint routes in the local LRU resolver cache. |
| `LUNADB_API_WAKE_TIMEOUT` | `-wake-timeout` | `5s` | Maximum `singleflight` wait budget while polling a `202` / `503` `status: "waking"` Scale-to-Zero endpoint. |
| `LUNADB_API_MAX_TENANT_POOLS` | `-max-tenant-pools` | `512` | Maximum active per-tenant upstream TLS pools retained simultaneously before LRU eviction. |
| `LUNADB_API_TENANT_IDLE_TTL` | `-tenant-idle-ttl` | `5m` | Idle duration after which an unused tenant upstream TLS pool is closed and evicted. |
| `LUNADB_API_ADMIN_ADDR` | `-admin-addr` | `""` *(disabled)* | Optional internal HTTP bind address (e.g., `127.0.0.1:8444`) dedicated to `POST /internal/invalidate` and `GET /metrics`. |
| `LUNADB_API_TRUST_ENDPOINT_HEADER` | `-trust-endpoint-header` | `false` | Trusts `X-LunaDB-Endpoint` header when running behind a trusted reverse proxy. |

---

## 3. HTTP/2 API Contract (JSON & BSON)

All `POST` endpoints accept **`Content-Type: application/json`** (decoding exact `int64 > 2^53` integers without float64 loss) or **`Content-Type: application/bson`**, enforce a **32 MiB** body limit (`413 ERR_PAYLOAD_TOO_LARGE`), and honor **`Accept: application/bson`** or JSON responses.

### Endpoints

| Endpoint | Method | Auth | Description |
|---|---|---|---|
| `/v1/health` | `GET` | None | Probes `lunadb-server` via pre-auth `CmdHello`; returns `{ status: "ok", version, role, cluster_id, term }` or `503 ERR_UPSTREAM_UNAVAILABLE`. |
| `/v1/auth/token` | `POST` | JSON `{ username, password, ttl_seconds }` or `Authorization: Basic` | Exchanges credentials for a fast HMAC-SHA256 `Bearer` session token (`{ ok, token, username, expires_at }`). |
| `/v1/query` | `POST` | `Bearer <token>` or `Basic` | Executes a full LunaDB v2.1 `Query` (`{ collection, query }`), returning `{ ok: true, results, next_cursor? }`. |
| `/v1/rpc` | `POST` | `Bearer <token>` or `Basic` | Executes CRUD, bulk, index, schema, and maintenance RPC operations (`{ op, ... }`). |
| `/internal/invalidate` | `POST` | `Bearer <LUNADB_API_RESOLVER_TOKEN>` | *(Dynamic mode only)* Evicts a cached route (`{ "endpoint_id": "..." }` or `{ "host": "..." }`) and drains its upstream TLS pool immediately. |
| `/metrics` | `GET` | `Bearer <LUNADB_API_RESOLVER_TOKEN>` *(when set)* | Exports Prometheus per-endpoint request and egress byte counters (`lunadb_api_requests_total`, `lunadb_api_bytes_in_total`, `lunadb_api_bytes_out_total`, `lunadb_api_active_tenant_pools`). |

### Supported `/v1/rpc` Operations

- **Collections:** `collection_list`, `collection_create`, `collection_delete`
- **Single CRUD:** `get` (returns HTTP 200 `{ ok: true, found: false }` on miss), `set`, `update`, `delete`
- **Bulk & Conditional CRUD:** `set_many`, `update_many`, `delete_many`, `update_where`, `delete_where`
- **Queries:** `query` (equivalent to `/v1/query`)
- **Indexes, Schemas & Stats:** `index_create`, `index_create_ex`, `index_list`, `index_delete`, `schema_set`, `schema_get`, `analyze`

### Structured Error HTTP Status Mapping

| Protocol v2 Code | HTTP Status | Retryable |
|---|---|---|
| `ERR_MVCC_CONFLICT` | `409 Conflict` | `true` |
| `ERR_UNIQUE_VIOLATION` / `ERR_KEY_EXISTS` | `409 Conflict` | `false` |
| `ERR_SCHEMA_VIOLATION` / `ERR_READ_ONLY_TX` / `ERR_BAD_REQUEST` | `400 Bad Request` | `false` |
| `ERR_AUTH_INVALID` | `401 Unauthorized` | `false` |
| `ERR_QUOTA_EXCEEDED` | `402 Payment Required` *(or `507 Insufficient Storage` when `details.resource == "disk"`)* | `false` |
| `ERR_UNAUTHORIZED` (RBAC denied) | `403 Forbidden` | `false` |
| `ERR_NOT_FOUND` / `ERR_ENDPOINT_NOT_FOUND` | `404 Not Found` | `false` |
| `ERR_PAYLOAD_TOO_LARGE` | `413 Payload Too Large` | `false` |
| `ERR_RESOURCE_EXHAUSTED` | `422 Unprocessable Entity` | `false` |
| `ERR_RATE_LIMITED` | `429 Too Many Requests` (`Retry-After: 1`) | `true` |
| `ERR_TENANT_SUSPENDED` | `503 Service Unavailable` | `false` *(billing)* / `true` *(scale-to-zero)* |
| `ERR_ENDPOINT_WAKING` | `503 Service Unavailable` (`Retry-After: 1`) | `true` |
| `ERR_FENCED_PRIMARY` | `503 Service Unavailable` | `true` |
| `ERR_READ_ONLY_REPLICA` / `ERR_UPSTREAM_UNAVAILABLE` | `503 Service Unavailable` | `false` / `true` |
| `ERR_TIMEOUT` | `504 Gateway Timeout` | `true` |
| `ERR_DISK_FULL` | `507 Insufficient Storage` | `false` |

---

## 4. Docker & Docker Compose Deployment

`Dockerfile` provides a dedicated minimal **`--target api`** image containing only `lunadb-api`, non-root user `lunadb:lunadb` (`1000:1000`), and an HTTPS healthcheck:

```bash
# Build standalone images
docker build --target server -t lunadb-server:v3.0.0 .
docker build --target api -t lunadb-api:v3.0.0 .

# Run full stack (lunadb + lunadb-api over internal Docker TLS network)
docker compose up -d

# Or run only the core TCP/TLS database server
docker compose up -d lunadb
```

Use the official zero-dependency **`lunadb-client/http`** sub-export in Cloudflare Workers, Vercel Edge, Deno Deploy, Bun, or Node.js to consume `lunadb-api`.
