# LunaDB Interactive CLI Client (`lunadb-cli` — `v2.1.0`)

The official interactive command-line client for **LunaDB v2.1.0** connects strictly over **TLS 1.2+** (`MinVersion: TLS 1.2`), supports `lunadb://` connection URIs, OS Root CA verification out of the box, automatic Protocol v2.1 capability negotiation (`CmdHello`), Fast-Auth tokens, tab autocompletion, quoted arguments, inline or file-backed JSON payloads, exact `int64 > 2^53` numeric preservation, and automatic history filtering for sensitive authentication commands.

---

## 1. Building & Starting the CLI

```bash
# Build the CLI binary (zero CGO)
CGO_ENABLED=0 go build -o lunadb-cli ./cmd/client
```

### Command-Line Flags & Environment Variables

```bash
./lunadb-cli [flags] [host:port | [ipv6]:port]
```

| Flag / Env Var | Default | Description |
|---|---|---|
| `-url <lunadb://...>` | `""` | Connection URI (`lunadb://` or `lunadbs://`, including userinfo, `/database`, `?token=`, `?ca=`, `?servername=`, `?insecure=true`). Also configurable via `LUNADB_URL`. |
| `-u <username>` | `""` | Username for automatic login at startup. If `-p` and `LUNADB_PASSWORD` are omitted, the CLI securely prompts for the password without echoing characters. |
| `-p <password>` | `""` | Password for automatic login (avoid on shared hosts; prefer interactive prompt or `LUNADB_PASSWORD`). |
| `-cert <path>` | *(optional)* | Path to a custom PEM CA/server certificate (or `LUNADB_CERT`). When omitted, auto-uses local `certificates/server.crt` if present, otherwise uses the **operating system Root CA store** so public TLS / managed endpoints work with zero flags. |
| `-insecure` | `false` | Skips TLS certificate verification (development/testing only; prints an explicit warning). |
| `LUNADB_PASSWORD` | `""` | Fallback password used when `-u` is provided without `-p`. |
| Positional `[addr]` | `localhost:5876` | Server address in `host:port`, `[ipv6]:port`, or `lunadb://...` URI format. |

### Examples

```bash
# Connect to a public TLS or managed LunaDB endpoint using OS Root CAs
./lunadb-cli -url 'lunadb://admin@ep-abc123.us-east-1.lunadb.cloud:5876/default'

# Connect via Fast-Auth token in URI
./lunadb-cli -url 'lunadb://localhost:5876/default?token=v2.eyJ...&ca=certificates/server.crt'

# Connect to localhost (auto-discovers local certificates/server.crt if present)
./lunadb-cli -u root localhost:5876

# Connect to an IPv6 server using LUNADB_CERT
LUNADB_CERT=/etc/lunadb/ca.crt ./lunadb-cli -u admin '[::1]:5876'
```

### Security & History Behavior

- **Private History File:** Command history is persisted under your user configuration directory (`<UserConfigDir>/lunadb/cli_history`) with `0600` file permissions rather than world-readable `/tmp`.
- **Sensitive Command Filtering:** Commands containing secrets (`login`, `login token`, `user create`, `update password`) are **never** written to `cli_history`.
- **Graceful Exit During Active Transactions:** Pressing `Ctrl+C` or `Ctrl+D` (`EOF`) while inside an open transaction automatically sends `rollback` before exiting.
- **Exact `int64 > 2^53` Parsing:** Inline and file JSON payloads are decoded with `json.Decoder.UseNumber()`, preserving full 64-bit signed integer precision when converting JSON arguments to BSON.

---

## 2. Argument Quoting & JSON File Payloads

Any argument containing spaces or JSON braces should be enclosed in single quotes `'...'` or double quotes `"..."`. Every command accepting `<*_json|path>` also accepts a path to a local `.json` file on disk:

```text
admin> collection item set orders ord-1 '{"customer_id":"c1","amount":1250.5,"big_id":9007199254740995}'
admin> collection query orders ./queries/top_customers.json
```

---

## 3. Complete Command Reference

### Authentication & Protocol v2 Session

| Command | Syntax | Notes |
|---|---|---|
| `hello` | `hello` | Negotiates Protocol v2 (`CmdHello`) and prints server version, node role (`primary`/`replica`), cluster ID, and advertised capabilities. Allowed pre-auth. |
| `login` | `login <username> [<password>]` | Authenticates via `CmdAuthenticate`. Omit `<password>` to enter it securely via masked prompt. |
| `token issue` | `token issue [<ttl_seconds>]` | Issues a signed HMAC-SHA256 Fast-Auth session token for the current user (default TTL: `300` seconds). |
| `login token` | `login token <session_token>` | Authenticates immediately via `CmdAuthToken` without invoking `bcrypt`. |
| `help` | `help` | Displays all grouped commands and usage hints. |
| `clear` | `clear` | Clears the terminal screen. |
| `exit` | `exit` | Rolls back any open transaction and closes the CLI. |

```text
> hello
> login admin
Password for 'admin': ********
admin> token issue 600
```

---

### Collection, Index v2, Schema & Maintenance Commands

| Command | Syntax | Required Permission |
|---|---|---|
| `collection create` | `collection create <name>` | `col:write` |
| `collection list` | `collection list` | Any authenticated |
| `collection delete` | `collection delete <name>` | `col:write` |
| `collection index create` | `collection index create <coll> <field>` | `col:write` |
| `collection index create ex` | `collection index create ex <coll> <spec_json\|path>` | `col:write` |
| `collection index list` | `collection index list <coll>` | `col:read` |
| `collection index delete` | `collection index delete <coll> <field\|name>` | `col:write` |
| `collection schema set` | `collection schema set <coll> <schema_json\|path\|clear>` | `col:write` |
| `collection schema get` | `collection schema get <coll>` | `col:read` |
| `collection analyze` | `collection analyze <coll>` | `col:read` |
| `collection compact` | `collection compact [<coll>]` | `root` |

#### Examples

```text
admin> collection create orders
admin> collection index create orders customer_id

# Create a composite UNIQUE + covering index (org ASC, score DESC, INCLUDE email)
admin> collection index create ex orders '{"name":"idx_org_score","fields":[{"field":"org","direction":"asc"},{"field":"score","direction":"desc"}],"unique":true,"include":["email"]}'

# Create a partial index and a TTL index (expire after 24 hours)
admin> collection index create ex orders '{"name":"idx_active_amt","fields":[{"field":"amount","direction":"asc"}],"partial_filter":{"field":"active","op":"=","value":true}}'
admin> collection index create ex sessions '{"name":"idx_ttl","fields":[{"field":"expires_at","direction":"asc"}],"ttl_seconds":86400}'

# Enforce strict BSON schema validation (or pass "clear" to remove it)
admin> collection schema set orders '{"mode":"strict","required":["customer_id","amount"],"properties":{"amount":{"type":"number","min":0}},"additional_properties":false}'
admin> collection schema get orders
admin> collection schema set orders clear

# Persist optimizer statistics (_stats) and trigger manual compaction (root)
admin> collection analyze orders
root> collection compact orders
root> collection compact
```

---

### Document CRUD (Single, Bulk & Conditional)

| Command | Syntax | Required Permission |
|---|---|---|
| `collection item set` | `collection item set <coll> [<key>] <value_json\|path>` | `col:write` |
| `collection item get` | `collection item get <coll> <key>` | `col:read` |
| `collection item update` | `collection item update <coll> <key> <patch_json\|path>` | `col:write` |
| `collection item delete` | `collection item delete <coll> <key>` | `col:write` |
| `collection item set many` | `collection item set many <coll> <json_array\|path>` | `col:write` |
| `collection item update many` | `collection item update many <coll> <patch_json_array\|path>` | `col:write` |
| `collection item delete many` | `collection item delete many <coll> <keys_json_array\|path>` | `col:write` |
| `collection update where` | `collection update where <coll> <query_json\|path> <patch_json\|path>` | `col:write` |
| `collection delete where` | `collection delete where <coll> <query_json\|path>` | `col:write` |
| `collection item list` | `collection item list <coll>` | `root` |

#### Examples

```text
# Insert with explicit key (fails with ERR_KEY_EXISTS if key already exists)
admin> collection item set orders ord-100 '{"customer_id":"cust-1","status":"paid","amount":199.95}'

# Insert with auto-generated UUID v4 key
admin> collection item set orders '{"customer_id":"cust-2","status":"pending","amount":45.0}'

# Read, partial patch, and delete
admin> collection item get orders ord-100
admin> collection item update orders ord-100 '{"status":"shipped"}'
admin> collection item delete orders ord-100

# Bulk SetMany, UpdateMany, and DeleteMany
admin> collection item set many orders '[{"_id":"ord-1","amount":10},{"_id":"ord-2","amount":20}]'
admin> collection item update many orders '[{"_id":"ord-1","patch":{"status":"paid"}},{"_id":"ord-2","patch":{"status":"paid"}}]'
admin> collection item delete many orders '["ord-1","ord-2"]'

# Conditional UpdateWhere & DeleteWhere
admin> collection update where orders '{"filter":{"field":"status","op":"=","value":"pending"}}' '{"status":"archived"}'
admin> collection delete where orders '{"filter":{"field":"status","op":"=","value":"archived"}}'
```

---

### Queries, Aggregations, Lookups, Cursors & EXPLAIN

```text
collection query <coll> <query_json|path>
```

```text
# Indexed range query with ORDER BY, projection, and keyset cursor support
admin> collection query orders '{"filter":{"and":[{"field":"status","op":"=","value":"paid"},{"field":"amount","op":">=","value":100}]},"order_by":[{"field":"amount","direction":"desc"}],"limit":25,"projection":["_id","customer_id","amount"]}'

# Next page using the returned next_cursor (O(log N) keyset pagination)
admin> collection query orders '{"filter":{"field":"status","op":"=","value":"paid"},"order_by":[{"field":"amount","direction":"desc"}],"limit":25,"after_cursor":"<cursor_from_previous_page>"}'

# GROUP BY + aggregations + HAVING
admin> collection query orders '{"group_by":["status"],"aggregations":{"total":{"func":"sum","field":"amount"},"cnt":{"func":"count","field":"*"}},"having":{"field":"cnt","op":">","value":5}}'

# 1-to-N Lookup (customers -> orders, always returns an array)
admin> collection query customers '{"limit":10,"lookups":[{"from":"orders","localField":"_id","foreignField":"customer_id","as":"orders"}]}'

# Query execution plan inspection (EXPLAIN)
admin> collection query orders '{"filter":{"field":"code","op":"like","value":"ORD-%"},"explain":true}'

# External disk-backed sort for large unindexed ORDER BY
admin> collection query orders '{"order_by":[{"field":"notes","direction":"asc"}],"allow_disk_use":true,"max_time_ms":10000}'
```

---

### MVCC Snapshot Isolation Transactions

| Command | Syntax | Description |
|---|---|---|
| `begin` | `begin` | Starts an MVCC Snapshot Isolation transaction (prompt changes to `<user>[TX]> `). |
| `begin ex` | `begin ex <opts_json>` | Starts a transaction with options (`read_only`, `timeout_ms`, `max_write_bytes`). |
| `commit` | `commit` | Validates MVCC write-write conflicts (First-Committer-Wins) and commits durably via `pebble.Sync`. |
| `rollback` | `rollback` | Discards all staged writes and closes the Pebble snapshot. |

```text
admin> begin ex '{"timeout_ms":15000,"max_write_bytes":8388608}'
admin[TX]> collection item set ledger tx-1 '{"balance":500}'
admin[TX]> collection item get ledger tx-1
admin[TX]> collection item update ledger tx-1 '{"balance":450}'
admin[TX]> commit
```

---

### User Management & Server Operations (RBAC)

| Command | Syntax | Required Permission |
|---|---|---|
| `user create` | `user create <user> <pass> <perms_json\|path>` | `root` or `_system:write` |
| `user update` | `user update <user> <perms_json\|path>` | `root` or `_system:write` |
| `user delete` | `user delete <username>` | `root` or `_system:write` |
| `update password` | `update password <user> [<new_pass>]` | **`root` only (strictly from `localhost`)** |
| `backup` | `backup` | **`root` only** |
| `restore` | `restore <backup_name>` | **`root` only** |

```text
root> user create app_reader 'StrongPass#2026' '{"orders":"read","customers":"read"}'
root> user update app_reader '{"orders":"write","customers":"read"}'
root> update password app_reader
New password for 'app_reader': ********
root> user delete app_reader

# Online non-blocking .tar.zst backup (local or direct S3/R2 streaming) & SHA-256 verified restore
root> backup
root> restore lunadb_backup_20261211_120000_000001_1.tar.zst
# Or restore directly from S3/R2 when S3 object storage is configured on the server:
root> restore s3://my-lunadb-backups/backups/cluster-id/backup_term00000001_lsn0000000000000042_20261211_120000.tar.zst.enc
```

> **Note on session revocation:** Deleting a user, modifying permissions, or rotating a password immediately increments `globalAuthGeneration`, invalidating all active sessions and issued tokens for that user.
