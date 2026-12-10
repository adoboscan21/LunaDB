# 🚀 LunaDB CLI Client Documentation 🚀

The `lunadb-client` is an interactive command-line interface (CLI) for direct, secure interaction with `lunadb-server` via its custom TLS-encrypted (TLS 1.2+) binary TCP protocol. Designed for speed, safety, and developer ergonomics, it seamlessly converts JSON to binary BSON while preserving exact 64-bit integer precision (`int64`).

## ▶️ How to Run

Start the client by providing the server address (`host:port` or `[ipv6]:port`, defaulting to `localhost:5876`) and optional username flag `-u`. Omitting `-p` prompts interactively for the password without exposing credentials in `ps` or shell history (or reads `LUNADB_PASSWORD` if set).

**Locally:**

> `./bin/lunadb-client`
>
> `./bin/lunadb-client -u admin localhost:5876`

**Docker 🐳:**

> `docker exec -it <containerId> lunadb-client -u root localhost:5876`

*💡 Pro-Tip for Payloads: You can pass inline JSON containing spaces directly on the command line (e.g. `{"status": "Pending Review"}`), quote arguments containing spaces (`"my secret password"`), or place `.json` files inside `./json/` (e.g. `payload.json`) for automatic resolution and tab-autocompletion.*

---

## 👥 User and Permission Management (`root` Only)

Authentication is required before executing any database command. Internal collections prefixed with `_` (`_system`, `_catalog`, `_idx_*`) are strictly isolated from direct CRUD, DDL, Query, and Lookup operations; user accounts are managed exclusively through these dedicated commands (which also trigger immediate session revocation on changes):

- 🔐 **`login <username> [<password>]`**: Authenticates the connection with the server. Omit `<password>` for a hidden interactive prompt, or wrap passwords containing spaces in quotes (`"..."`). Sensitive commands are never written to the CLI history file.

- ➕ **`user create <username> <password> <permissions_json|path>`**: Creates a new user with `"read"` or `"write"` collection permissions. Example: `user create salesuser "Strong Pass!" {"sales": "write", "products": "read"}`

- 🔄 **`user update <username> <permissions_json|path>`**: Replaces an existing non-root user's permissions and refreshes active sessions. Example: `user update salesuser {"*": "read"}` *(Note: `"*"` applies only to user collections, never internal `_*` collections).*

- 🗑️ **`user delete <username>`**: Permanently deletes a non-root user and immediately invalidates any active sessions for that user.

- 🔑 **`update password <target_username> [<new_password>]`**: Updates a user's password (prompts interactively if `<new_password>` is omitted). Users can rotate their own password; `root` can rotate any user's password.

---

## 🛡️ Admin & Maintenance (`root` Only)

Low-level administrative operations restricted to `root` connected from `localhost`.

- 📦 **`backup`**: Triggers an atomic, cross-shard consistent **Hot Backup** into the `backups/` directory without overwriting previous backup files.

- 🔙 **`restore <backup_filename>`**: **Destructive Action!** Pre-validates the entire backup archive for structural and BSON/zlib integrity before acquiring a global write barrier, aborting active transactions, restoring all shards (including empty collections and `_catalog` metadata), and reloading all on-disk B-Tree index definitions.

---

## 📦 Stateful Multi-Shard ACID Transactions

LunaDB supports strict multi-shard ACID transactions backed by an on-disk **2PC Coordinator WAL** (`PREPARED` → `COMMITTED` → `DONE`) with automatic crash recovery at boot and *read-your-own-writes* support.

- **`begin`**: Starts a new transaction block (`[TX]` prompt). Within a transaction, `collection item get`, `set`, `update`, `delete`, bulk mutations, and `update where` / `delete where` fold and observe uncommitted changes in the transaction's `WriteSet` (*read-your-own-writes*). *(Full-collection `list` and `query` commands require committing or rolling back first).*

- **`commit`**: Executes the Two-Phase Commit protocol across all participating shards in deterministic shard lock order, validating MVCC document versions and existence constraints atomically before persisting via the 2PC WAL.

- **`rollback`**: Discards all queued transaction operations and releases the transaction state safely. Exiting the CLI (`exit`, `Ctrl+C`, `EOF`) automatically rolls back any active transaction.

---

## 🗂️ Collection Commands

### Collection Management

- ✨ **`collection create <collection_name>`**: Initializes a new user collection across all shards and registers it in `_catalog` (names starting with `_` are reserved).

- 🔥 **`collection delete <collection_name>`**: Prompts for `(y/N)` confirmation and atomically drops the collection, its `_catalog` entry, and its exact on-disk secondary index buckets without affecting other collections that share prefixes with underscores.

- 📜 **`collection list`**: Lists all user collections you have `read` or `write` access to.

### 📄 Collection Item Operations

*The `<value_json>` or `<patch_json>` can be inline JSON (spaces supported) or a `.json` file path / filename inside `json/`.*

- ✅ **`collection item set <collection> [<key>] <value_json|path>`**: Inserts a new document atomically (`MustNotExist`). Omitting `<key>` uses the string `_id` field from the JSON or auto-generates a UUID. Example: `collection item set products laptop-01 {"name": "Pro", "serial": 9007199254740993}`

- 📤 **`collection item get <collection> <key>`**: Retrieves an item by its key (reflecting uncommitted changes if inside `[TX]`).

- ✍️ **`collection item update <collection> <key> <patch_json|path>`**: Atomically patches an existing document on disk, preserving `created_at`, incrementing its MVCC version, and updating all affected on-disk secondary indexes in the same shard transaction.

- 🗑️ **`collection item delete <collection> <key>`**: Atomically deletes an item and removes its entries from all on-disk secondary indexes.

- 📋 **`collection item list <collection>`**: **(`root` only)** Streams all items in the specified collection.

### ⚡ Batch & Conditional Operations (High-Throughput)

Powered by LunaDB's `WriteBatcher` and bounded batch streaming, these commands execute server-side with strict error and count reporting after physical `fsync`:

- **`collection item set many <collection> <json_array|path>`**: Atomically inserts multiple documents, enforcing `_id` consistency and reporting exact inserted, duplicate, and invalid counts. Example: `collection item set many products batch_insert.json`

- **`collection item update many <collection> <patch_json_array|path>`**: Applies atomic patches to multiple items (`[{"_id": "...", "patch": {...}}]`).

- **`collection item delete many <collection> <keys_json_array|path>`**: Mass deletes multiple items using a JSON array of string keys (up to 100,000 keys per frame).

- 🎯 **`collection update where <collection> <query_json|path> <patch_json|path>`**: Streams matching keys in bounded chunks and patches all matching documents server-side. Inline JSON with spaces is fully supported:
  `collection update where orders {"filter": {"field": "status", "op": "=", "value": "Pending"}} {"status": "Shipped"}`

- 🧨 **`collection delete where <collection> <query_json|path>`**: Streams matching keys in bounded chunks and deletes all matching documents cleanly along with their index entries:
  `collection delete where orders {"filter": {"field": "status", "op": "=", "value": "Cancelled"}}`

---

## 🔍 Index Commands

Secondary indexes are persisted as order-preserving B-Tree buckets on disk inside `bbolt` and tracked in `_catalog`.

- 📈 **`collection index create <collection> <field_name>`**: Creates an on-disk B-Tree secondary index for `<field_name>` across all shards and performs a transactional backfill of all existing documents before exposing the index to the query planner.

- 📜 **`collection index list <collection>`**: Lists all active on-disk secondary indexes registered on the collection.

- 🔥 **`collection index delete <collection> <field_name>`**: Drops the secondary index from `_catalog` and removes its physical B-Tree buckets across all shards.

---

## ❓ Collection Query Command

Execute complex queries with strict BSON category comparisons, index range scans, 1-to-N joins, and streaming aggregations.

- **`collection query <collection> <query_json|path>`**: Executes a query and renders tabular results (including scalar `count` summaries and 1-to-N `lookups` arrays). Example: `collection query products query1.json`

### Query JSON Structure

| **Key** | **Type** | **Description** |
| :--- | :--- | :--- |
| `filter` | object | Conditions to select items (`WHERE` clause). Leverages on-disk B-Tree indexes. |
| `order_by` | array | Sorts results deterministically (`[{"field": "price", "direction": "desc"}]`). |
| `limit` | number | Non-negative result limit (defaults to `1000` for document queries; never truncates `count`, `distinct`, or `aggregations`). |
| `offset` | number | Non-negative row skip count (applied across normal queries, `distinct`, and `aggregations`). |
| `count` | boolean | Returns exact total matching count `{"count": N}` rendered directly in the CLI table. |
| `distinct` | string | Returns unique values for a field across the full matching dataset. |
| `group_by` | array | Groups results by top-level or nested (`a.b`) fields with numeric equivalence (`int32`/`int64`/`float64`). |
| `aggregations` | object | Mathematical functions (`sum`, `avg`, `min`, `max`, `count`), ignoring non-numeric values in `sum`/`avg` and returning `null` when no numeric values exist. |
| `having` | object | Filters grouped rows *after* aggregations are calculated. |
| `projection` | array | Selects which top-level or nested fields (including fields inside 1-to-N `lookups` arrays) to return. |
| `lookups` | array | Performs RBAC-checked **1-to-N joins** with other user collections, placing an array of matched documents in `as`. |
| `explain` | boolean | Returns the query execution plan without mutating data. |

### Supported Filter Operators

| **Operator** | **Syntax** | **Description** |
| :--- | :--- | :--- |
| **Comparisons** | `=`, `!=`, `>`, `>=`, `<`, `<=` | Strict BSON category comparisons (numeric equivalence among `int32`/`int64`/`float64` with exact `> 2^53` precision; zero string-to-number coercion). |
| **Pattern** | `like` | Case-insensitive SQL pattern matching (`%` wildcard; `_` is treated as a literal character), accelerated safely on string indexes and backed by a bounded LRU regex cache. |
| **Inclusion** | `in`, `between` | Set membership and inclusive range checks across numbers, strings, and timestamps. |
| **Nullity** | `is null`, `is not null` | Checks for null or missing fields. |
| **Logical** | `and`, `or`, `not` | Arbitrary recursive boolean combinations. |

### 🧠 Deep Query Examples

- **Complex Nested Filtering (`AND` / `OR` / `NOT`)**:

> `collection query sales {"filter": {"and": [{"field": "region", "op": "=", "value": "North"}, {"not": {"field": "cancelled", "op": "=", "value": true}}, {"or": [{"field": "status", "op": "=", "value": "pending"}, {"field": "amount", "op": ">", "value": 1000}]}]}}`

- **Pattern Matching & Range Testing**:

> `collection query users {"filter": {"and": [{"field": "email", "op": "like", "value": "%@gmail.com"}, {"field": "age", "op": "between", "value": [25, 40]}]}}`

- **Multi-Aggregation Query**:

> `collection query sales {"aggregations": {"total_sold": {"func": "sum", "field": "amount"}, "average_sale": {"func": "avg", "field": "amount"}, "deal_count": {"func": "count", "field": "_id"}}, "group_by": ["salesperson"]}`

- **Chained 1-to-N Lookups & Nested Projections**: Joins `inventory_status` → `products` → `suppliers` (where each `as` field holds an array of matched foreign documents and chained `localField` / `projection` paths traverse into the joined arrays automatically):

> `collection query inventory_status {"lookups": [{"from": "products", "localField": "productId", "foreignField": "_id", "as": "product"}, {"from": "suppliers", "localField": "product.supplierId", "foreignField": "_id", "as": "supplier"}], "projection": ["product.name", "stock", "supplier.name"]}`

---

## 💻 Client-Side Commands

- ℹ️ **`help`**: Displays the built-in local CLI command reference grouped by category.

- 💨 **`clear`**: Clears the terminal screen.

- 🚪 **`exit`**: Closes the TLS connection and exits the client safely (automatically rolling back any active transaction).
