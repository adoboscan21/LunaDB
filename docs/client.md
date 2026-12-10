# LunaDB Interactive CLI Client Guide

The LunaDB CLI (`lunadb-client`) is an interactive, TLS-encrypted terminal client for managing collections, indexes, BSON documents, queries, ACID transactions, RBAC users, and server backups/restores.

---

## Table of Contents

1. [Building & Launching the CLI](#1-building--launching-the-cli)
2. [TLS Connection, Flags & Environment Variables](#2-tls-connection-flags--environment-variables)
3. [Shell Features (Autocompletion, Quoting, JSON Files, History & `int64`)](#3-shell-features-autocompletion-quoting-json-files-history--int64)
4. [Authentication & Session Commands](#4-authentication--session-commands)
5. [Collection Management](#5-collection-management)
6. [Index Management](#6-index-management)
7. [Single & Bulk Document Operations](#7-single--bulk-document-operations)
8. [Querying & `EXPLAIN`](#8-querying--explain)
9. [ACID Transactions](#9-acid-transactions)
10. [User Management (RBAC)](#10-user-management-rbac)
11. [Server Backup & Restore (`root` Only)](#11-server-backup--restore-root-only)

---

## 1. Building & Launching the CLI

Build the CLI binary from the `LunaDB` repository root:

```bash
go build -o ./bin/lunadb-client ./cmd/client
```

Connect to a local server (prompts securely for your password without echoing it to the terminal or exposing it in `ps`):

```bash
./bin/lunadb-client -u admin
```

Connect to a running Docker container as `root` (over container `localhost`):

```bash
docker exec -it <container-id> lunadb-client -u root
```

Connect to a remote host or IPv6 loopback:

```bash
./bin/lunadb-client -u admin -cert /path/to/ca.crt db.example.com:5876
./bin/lunadb-client -u root '[::1]:5876'
```

---

## 2. TLS Connection, Flags & Environment Variables

```text
Usage: lunadb-client [flags] [host:port]
```

| Flag / Argument | Environment Variable | Default | Description |
|---|---|---|---|
| `-u <username>` | — | `""` | Username for automatic login at startup. If omitted, connect first and run `login <username>` inside the shell. |
| `-p <password>` | `LUNADB_PASSWORD` | `""` | Password for automatic login. Prefer omitting `-p` to use the masked interactive prompt or passing `LUNADB_PASSWORD` in non-shared automation scripts. |
| `-cert <path>` | `LUNADB_CERT` | `certificates/server.crt` | CA or server certificate file used to verify the server's TLS 1.2+ certificate. |
| `[host:port]` | — | `localhost:5876` | Target server address. Supports hostnames, IPv4 (`127.0.0.1:5876`), and bracketed IPv6 (`[::1]:5876`). |

### Certificate Path Resolution Order

1. If `-cert` is passed explicitly on the command line, that exact path is used (fail-closed; no fallback search).
2. Otherwise, if `LUNADB_CERT` is set, that exact path is used.
3. Otherwise, the CLI searches for `certificates/server.crt` in:
   - the current working directory,
   - the repository root (walking up to 5 parent directories looking for `go.mod`),
   - the directory containing the `lunadb-client` binary (and its parent directory if placed inside `bin/`).

---

## 3. Shell Features (Autocompletion, Quoting, JSON Files, History & `int64`)

- **Dynamic Prompt:** Displays `<username>> ` once authenticated, and `<username>[TX]> ` while a transaction is active.
- **Tab Autocompletion:** Press `Tab` to autocomplete all multi-word commands and cached collection names (automatically refreshed after `login`, `collection create`, `collection delete`, and `restore`).
- **Argument Quoting & Inline JSON:**
  - Inline JSON objects (`{...}`) and arrays (`[...]`) may contain arbitrary spaces without outer shell quoting:
    ```text
    admin> collection item set users u1 {"name": "Alice Smith", "age": 30}
    ```
  - Passwords or keys containing spaces can be wrapped in single or double quotes (`"my secret pass"` or `'my key'`).
- **Loading JSON from Files:**
  - Any `<..._json|path>` argument ending in `.json` is loaded from disk.
  - If a bare filename is given (e.g., `query.json`), the CLI first checks the current directory and then automatically looks inside the `json/` directory (resolved from CWD, repository root, or binary directory).
- **Exact `int64 > 2^53` Precision:**
  - The CLI decodes JSON numbers with `encoding/json.Decoder.UseNumber()`, converting integer literals directly to BSON `int64` without routing through IEEE-754 `float64`. Large 64-bit identifiers (e.g., `9007199254740993`) are transmitted and displayed with full precision.
- **Private Command History & Credential Filtering:**
  - Command history is persisted privately per user at `<os.UserConfigDir()>/lunadb/cli_history` (fallback: `~/lunadb/cli_history`) with `0700` directory and `0600` file permissions.
  - Sensitive commands (**`login`**, **`user create`**, and **`update password`**) are **never** written to the history file.
- **Safe Transaction Exit:**
  - Pressing `Ctrl+C` or `Ctrl+D` (`EOF`) while a transaction is open automatically issues a `rollback` before exiting.

---

## 4. Authentication & Session Commands

| Command | Syntax | Description |
|---|---|---|
| `login` | `login <username> [<password>]` | Authenticates the session. Omit `<password>` for a masked prompt. |
| `help` | `help` | Prints all available commands grouped by category. |
| `clear` | `clear` | Clears the terminal screen. |
| `exit` | `exit` | Closes the CLI session (rolls back any active transaction). |

```text
> login admin
Password: ********
√ Login successful. Welcome, admin!
admin> help
```

---

## 5. Collection Management

| Command | Syntax | Required Permission | Description |
|---|---|---|---|
| `collection create` | `collection create <name>` | `write` on `<name>` | Creates a user collection (cannot start with `_`, max 255 chars). |
| `collection list` | `collection list` | Authenticated | Lists all user collections accessible to the current user. |
| `collection delete` | `collection delete <name>` | `write` on `<name>` | Prompts `(y/N)` confirmation and drops the collection and all its indexes. |

```text
admin> collection create customers
admin> collection create orders
admin> collection list
admin> collection delete temp_staging
Are you sure you want to delete collection? (y/N): y
```

---

## 6. Index Management

| Command | Syntax | Required Permission | Description |
|---|---|---|---|
| `collection index create` | `collection index create <coll> <field>` | `write` on `<coll>` | Creates a typed B-Tree index (`_idx_*`) and case-folded index (`_idx_ci_*`) with atomic backfill. |
| `collection index list` | `collection index list <coll>` | `read` on `<coll>` | Lists all indexed fields on `<coll>` (always includes `_id`). |
| `collection index delete` | `collection index delete <coll> <field>` | `write` on `<coll>` | Drops a secondary index (`_id` cannot be deleted). |

```text
admin> collection index create orders customer_id
admin> collection index create orders amount
admin> collection index create orders code
admin> collection index create orders meta.tier
admin> collection index list orders
admin> collection index delete orders meta.tier
```

---

## 7. Single & Bulk Document Operations

| Command | Syntax | Required Permission | Description |
|---|---|---|---|
| `collection item set` | `collection item set <coll> [<key>] <value_json\|path>` | `write` | Atomic `MustNotExist` insert. Omit `<key>` to auto-generate a UUIDv4. |
| `collection item get` | `collection item get <coll> <key>` | `read` | Retrieves a document by key (supports Read-Your-Own-Writes inside a transaction). |
| `collection item update` | `collection item update <coll> <key> <patch_json\|path>` | `write` | Shallow-merges top-level patch fields; preserves `_id`/`created_at`, refreshes `updated_at`. |
| `collection item delete` | `collection item delete <coll> <key>` | `write` | Deletes a single document by key. |
| `collection item list` | `collection item list <coll>` | **`root` only** | Lists every document in `<coll>`. |
| `collection item set many` | `collection item set many <coll> <json_array\|path>` | `write` | Bulk inserts a JSON array of documents. |
| `collection item update many` | `collection item update many <coll> <patch_json_array\|path>` | `write` | Bulk updates an array of `{"_id": "...", "patch": {...}}` entries; reports `failed_keys` if any fail. |
| `collection item delete many` | `collection item delete many <coll> <keys_json_array\|path>` | `write` | Deletes up to `100,000` keys given as a JSON array of strings. |
| `collection update where` | `collection update where <coll> <query_json\|path> <patch_json\|path>` | `write` | Patches all documents matching `<query_json>` in bounded 10k-key chunks. |
| `collection delete where` | `collection delete where <coll> <query_json\|path>` | `write` | Deletes all documents matching `<query_json>` in bounded 10k-key chunks. |

### Examples

```text
# Insert with explicit key (preserving int64 > 2^53)
admin> collection item set customers cust_1 {"name": "Elena", "region": "EU", "snowflake_id": 9007199254740993}

# Insert with auto-generated UUID key
admin> collection item set customers {"name": "Marco", "region": "US"}

# Retrieve by key
admin> collection item get customers cust_1

# Partial update (shallow merge)
admin> collection item update customers cust_1 {"tier": "gold"}

# Bulk insert from inline array or ./json/orders.json
admin> collection item set many orders [{"_id": "ord_1", "customer_id": "cust_1", "code": "ORD-001", "amount": 250.5, "status": "paid"}, {"_id": "ord_2", "customer_id": "cust_1", "code": "ORD-002", "amount": 95.0, "status": "pending"}]
admin> collection item set many orders orders.json

# Bulk update
admin> collection item update many orders [{"_id": "ord_1", "patch": {"status": "shipped"}}, {"_id": "ord_2", "patch": {"status": "paid"}}]

# Conditional update and delete
admin> collection update where orders {"filter": {"field": "status", "op": "=", "value": "pending"}} {"status": "expired"}
admin> collection delete where orders {"filter": {"field": "status", "op": "=", "value": "expired"}}

# Bulk delete by key array
admin> collection item delete many orders ["ord_1", "ord_2"]

# Delete single document
admin> collection item delete customers cust_1

# Full collection dump (root from localhost only)
root> collection item list customers
```

---

## 8. Querying & `EXPLAIN`

```text
collection query <coll> <query_json|path>
```

### Filter Operators & Logical Composition

- **Leaf operators (11):** `=`, `!=`, `>`, `>=`, `<`, `<=`, `like`, `in`, `between`, `is null`, `is not null` (no `$` prefix; supports nested dot-notation like `"meta.tier"`).
- **Logical operators (3):** `and`, `or`, `not` (no `$` prefix).
- **`like` behavior:** Case-insensitive. `%` matches any sequence of characters (`"ord-%"`, `"%vip"`, `"%rush%"`); **`_` is matched literally**, not as a single-character wildcard.
- **Defaults:** Document queries without `limit` default to (and cap at) `1000` rows; explicit `"limit": 0` returns `[]`. Document queries without `order_by` sort by `_id asc`.

```text
# Compound filter with and / or / not, between, in, and case-insensitive LIKE prefix
admin> collection query orders {"filter": {"and": [{"field": "code", "op": "like", "value": "ord-%"}, {"field": "amount", "op": "between", "value": [100, 1000]}, {"or": [{"field": "status", "op": "in", "value": ["paid", "shipped"]}, {"field": "priority", "op": "is not null"}]}]}, "order_by": [{"field": "amount", "direction": "desc"}], "limit": 10, "offset": 0, "projection": ["_id", "code", "amount", "status"]}
```

### `COUNT(*)`, `DISTINCT`, `GROUP BY`, Aggregations & `HAVING`

```text
# COUNT(*)
admin> collection query orders {"filter": {"field": "status", "op": "=", "value": "paid"}, "count": true}

# DISTINCT (Index-Only when unfiltered on an indexed field)
admin> collection query orders {"distinct": "status", "order_by": [{"field": "status", "direction": "asc"}]}

# GROUP BY + all 5 aggregations (count, sum, avg, min, max) + HAVING
admin> collection query orders {"group_by": ["status"], "aggregations": {"n": {"func": "count", "field": "*"}, "total": {"func": "sum", "field": "amount"}, "avg_amt": {"func": "avg", "field": "amount"}, "min_amt": {"func": "min", "field": "amount"}, "max_amt": {"func": "max", "field": "amount"}}, "having": {"field": "total", "op": ">", "value": 100}}
```

### 1-to-N `lookups` (Single & Chained)

Every lookup populates `as` with an **array** (`[]` if no matches exist). Read permission is required on every `from` collection.

```text
admin> collection query customers {"filter": {"field": "region", "op": "=", "value": "EU"}, "lookups": [{"from": "orders", "localField": "_id", "foreignField": "customer_id", "as": "orders"}], "limit": 20}
```

### Query Plan Inspection (`EXPLAIN`)

```text
admin> collection query orders {"filter": {"field": "code", "op": "like", "value": "ORD-00%"}, "explain": true}
```

Returned fields: `collection`, `scan_type`, `index_used`, `index_only_scan`, `index_only_offset_skip`, `case_insensitive_index`, `used_index_merge`, `estimated_filter_cost`, and `execution_time`.

---

## 9. ACID Transactions

| Command | Syntax | Description |
|---|---|---|
| `begin` | `begin` | Starts a transaction on the current connection (prompt changes to `<user>[TX]> `). |
| `commit` | `commit` | Atomically commits all buffered mutations (1PC fast-path for single shard; 2PC with WAL for multiple shards). |
| `rollback` | `rollback` | Discards buffered writes and ends the transaction. |

Inside a transaction, `collection item get` observes uncommitted mutations (**Read-Your-Own-Writes**), while other sessions remain isolated until `commit`:

```text
admin> begin
√ Transaction started.
admin[TX]> collection item set orders ord_tx1 {"customer_id": "cust_1", "amount": 500, "status": "pending"}
admin[TX]> collection item get orders ord_tx1
admin[TX]> collection item update orders ord_tx1 {"status": "paid"}
admin[TX]> commit
√ Transaction committed successfully.
admin>
```

If an operation inside a transaction encounters a logical error (for example, `NOT_FOUND` on update), the transaction stays open (`admin[TX]> `) so you can inspect or execute `rollback` explicitly.

---

## 10. User Management (RBAC)

| Command | Syntax | Required Permission | Description |
|---|---|---|---|
| `user create` | `user create <user> <pass> <perms_json\|path>` | `root` or `_system:write` | Creates a new user (`pass <= 72` UTF-8 bytes) with granular collection permissions. Not saved to CLI history. |
| `user update` | `user update <user> <perms_json\|path>` | `root` or `_system:write` | Replaces a non-`root` user's permissions map; live sessions refresh immediately. |
| `user delete` | `user delete <username>` | `root` or `_system:write` | Deletes a non-`root` user and immediately invalidates their active sessions. |
| `update password` | `update password <user> [<new_pass>]` | **`root` only** | Rotates any user's password (`<= 72` UTF-8 bytes) and invalidates existing sessions. Omit `<new_pass>` for a masked prompt. Not saved to CLI history. |

> **Important RBAC Rules:**
> - `root` may only log in from **`localhost` (`127.0.0.1` / `::1`)**.
> - **`update password` is strictly `root`-only** (the `admin` account cannot rotate passwords).
> - `"*": "write"` applies only to user collections and never grants access to internal `_*` collections like `_system`.

```text
# Connected as root from localhost
root> user create analyst "StrongPass!2026" {"orders": "read", "customers": "read"}
root> user create ops_user "OpsPass!2026" {"orders": "write", "_system": "write"}
root> user update analyst {"orders": "read", "customers": "read", "regions": "read"}
root> update password analyst
New password for 'analyst': ********
root> user delete analyst
```

---

## 11. Server Backup & Restore (`root` Only)

| Command | Syntax | Required Permission | Description |
|---|---|---|---|
| `backup` | `backup` | **`root` only** | Creates a consistent cross-shard hot backup inside `backups/lunadb_backup_YYYYMMDD_HHMMSS_<usec>_<seq>.db`. |
| `restore` | `restore <backup_name>` | **`root` only** | Restores a backup filename inside `backups/`, re-shards to current `LUNADB_NUM_SHARDS`, aborts active TXs, rebuilds/migrates indexes, and invalidates sessions. |

```text
root> backup
[OK] OK: Unified backup completed successfully. Saved as 'lunadb_backup_20261210_120000_123456_1.db'.

root> restore lunadb_backup_20261210_120000_123456_1.db
[OK] OK: Restore from file 'lunadb_backup_20261210_120000_123456_1.db' completed successfully. All shards re-balanced and ready.
```

> **Note:** `restore` accepts only a bare filename located inside the server's `backups/` directory (directory separators and path traversal are rejected). To change `LUNADB_NUM_SHARDS` while restoring, place the backup in `backups/`, clear `data/`, update `LUNADB_NUM_SHARDS`, and set `LUNADB_RESTORE_FILE=backups/<filename>.db` before starting `lunadb-server`.
