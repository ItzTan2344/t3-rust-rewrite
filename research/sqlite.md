# Research: porting T3 Code persistence (node:sqlite + effect/sql) to rusqlite

Status: research note, 2026-12-07. Source pinned to tag `v0.1.14` (ADR-001 in `rust/DECISIONS.md`).
Decision already taken: rusqlite. This note says what the Rust side must reproduce so it can open
an existing `statev2.sqlite` unchanged.

Citation keys used below:

- `[S]` `apps/server/src/persistence/Sqlite.ts`
- `[M]` `apps/server/src/persistence/Migrations.ts`
- `[NSC]` `packages/shared/src/nodeSqliteClient.ts` (T3's own SqlClient driver; **not** `@effect/sql-sqlite-node`)
- `[EM]` `.repos/effect/packages/effect/src/sql/Migrator.ts`, `[EC]` `.../sql/SqlClient.ts`, `[ES]` `.../sql/Statement.ts`, `[ESS]` `.../sql/SqlSchema.ts`
- `[NODE]` https://nodejs.org/api/sqlite.html (page served as v26.14.0 docs)
- `[RQ]` rusqlite repo `master` (https://github.com/rusqlite/rusqlite), `[RQD]` https://docs.rs/rusqlite/latest
- `[PRAGMA]` https://www.sqlite.org/pragma.html, `[FTS5]` https://www.sqlite.org/fts5.html
- `[PROBE]` I ran these checks with the local Node v24.16.0 on `:memory:` only. No file database was opened.

**Version caveat.** The workspace catalog pins `effect: 4.2.0` (`pnpm-workspace.yaml:77`), with
`patches/effect@4.2.0.patch`. That patch touches only `ai/Mcp*` files: none of its `diff --git` headers
is under `sql/`. The vendored copy at `.repos/effect` is **4.1.6** (`.repos/effect/packages/effect/package.json:4`).
`node_modules` is not installed, so I could not diff 4.1.6 against 4.2.0. The `[E*]` citations are to 4.1.6.
Before relying on a detail of `Migrator`, transactions or the compiler, check it against 4.2.0.

---

## 1. Opening the database

**Path.** `<baseDir>/userdata/statev2.sqlite`. When a dev URL is set and no base dir was given,
the path is `<baseDir>/dev/statev2.sqlite` (`apps/server/src/config.ts:150-154`). The parent directory
is created recursively (`[S]:107`). Before the database opens, `initializeV2Database` runs
(`[S]:148`). If `statev2.sqlite` does not exist and a legacy `state.sqlite` sits beside it, it does this:

- It runs `PRAGMA auto_vacuum = INCREMENTAL; VACUUM INTO ?` from a read-only handle into
  `.v2-import-<pid>-XXXXXX/snapshot.sqlite`. A worker thread does this.
- It then hard-links the snapshot to `statev2.sqlite`, so the file is published atomically and an existing file is never replaced.
- At start it removes abandoned `.v2-import-*` directories whose PID is dead.

Sources: `persistence/initializeV2Database.ts:31-41,44-58,61-105`. The legacy `state.sqlite` stays the
source for a lazy transcript import, so the Rust port must keep reading it.

**Pragmas run at layer setup, in this order** (`[S]:69-100`). They run on the writer connection only.

| Pragma | Value | Note |
|---|---|---|
| `busy_timeout` | 5000 | The CLI and the server write from separate processes (`[S]:71-72`) |
| `foreign_keys` | ON | `[S]:73`. Node's own default is already ON: `enableForeignKeyConstraints` defaults to `true` `[NODE]`, and `[PROBE]` read `foreign_keys = 1` |
| `auto_vacuum` | INCREMENTAL **only if `sqlite_schema` has 0 tables** | `[S]:76-78`. A mode change on an existing database needs VACUUM `[PRAGMA]`. That is the offline `t3 doctor` path (`persistence/DatabaseMaintenance.ts:249-251`) |
| `journal_mode` | WAL | `[S]:79` |
| `synchronous` | NORMAL | `[S]:82`. In WAL mode, NORMAL can lose the last commits on power loss but never corrupts `[PRAGMA]` |
| `checkpoint_fullfsync` | ON | `[S]:84`. Only macOS honours it `[PRAGMA]` |
| `temp_store` | MEMORY | `[S]:87` |
| `journal_size_limit` | 134217728 (128 MiB) | `[S]:16,89` |
| then | migrations | `[S]:90`, see §2 |
| then | if `sqlite_stat1` exists: `DELETE FROM sqlite_stat1; ANALYZE sqlite_schema;` | `[S]:91-97`. Stale statistics are dropped on purpose, and the planner then uses its default index heuristics |

A damaged file is reported by its primary error code: `errcode & 0xff` ∈ {11 SQLITE_CORRUPT, 26 SQLITE_NOTADB}
(`[S]:27-42`). In rusqlite, read `Error::SqliteFailure(e, _)` and check `e.code` (`ErrorCode::DatabaseCorrupt` /
`NotADatabase`), or check `e.extended_code & 0xff`.

**Driver open options** (`[NSC]:794-799`): `readOnly: options.readonly ?? false` and `allowExtension: false`.
The other options keep Node's defaults `[NODE]`:

- `defensive: true`. This has been the default since Node v24.14 / v25.5.
- `enableDoubleQuotedStringLiterals: false`. `[PROBE]` confirmed that `SELECT "x"` fails with *no such column*.
- `timeout: 0`. The 5000 ms comes from the PRAGMA above.

**CLI vs server ownership.** Before a CLI process runs any pending migration, it takes the server
ownership lock. If it cannot, it fails with `ServerOwnsDatabaseError` (`[S]:53-66,155-158`).
`t3 doctor` detects a running server this way: `busy_timeout = 0`, `locking_mode = EXCLUSIVE`,
`BEGIN EXCLUSIVE` (`DatabaseMaintenance.ts:155-171`).

### Rust equivalent (sketch)

```rust
let conn = Connection::open(&db_path)?; // READ_WRITE|CREATE|URI|NO_MUTEX [RQD Connection::open]
conn.set_db_config(DbConfig::SQLITE_DBCONFIG_DEFENSIVE, true)?;   // match Node default [NODE]
conn.set_db_config(DbConfig::SQLITE_DBCONFIG_DQS_DML, false)?;    // match Node default [NODE]
conn.set_db_config(DbConfig::SQLITE_DBCONFIG_DQS_DDL, false)?;
conn.busy_timeout(Duration::from_millis(5000))?; // rusqlite default is also 5000 ms "subject to change" [RQD]
conn.execute_batch("PRAGMA foreign_keys=ON;")?;
// auto_vacuum only if SELECT COUNT(*) FROM sqlite_schema WHERE type='table' == 0
conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA checkpoint_fullfsync=ON;
                    PRAGMA temp_store=MEMORY; PRAGMA journal_size_limit=134217728;")?;
```

`DbConfig::SQLITE_DBCONFIG_DEFENSIVE`, `SQLITE_DBCONFIG_DQS_DML` and `SQLITE_DBCONFIG_DQS_DDL` exist in
`[RQ] src/config.rs:38,46,49`. `journal_mode` returns a row, so use `pragma_update_and_check` or
`query_row` for it, not `execute`. The docs note that some pragmas return the new value, which
`pragma_update` cannot read `[RQD]`.

---

## 2. Migrations and how their state is stored

**Ledger table.** It is Effect's default, `effect_sql_migrations` (`[EM]:129`). Its SQLite DDL is:

```sql
CREATE TABLE IF NOT EXISTS "effect_sql_migrations" (
  migration_id integer PRIMARY KEY NOT NULL,
  created_at datetime NOT NULL DEFAULT current_timestamp,
  name VARCHAR(255) NOT NULL
)
```

Source: `[EM]:167-172`. Identifiers are quoted with `"` (`[ES]:1190-1200,1702`). `created_at` holds
TEXT of the form `YYYY-MM-DD HH:MM:SS` in UTC; `[PROBE]` read `'2026-12-07 05:04:43'`, `typeof = text`.
Nothing in T3 reads `created_at`.

**Manifest.** There are 130 entries, `[id, name, effect]`, from `1_OrchestrationEvents` to `130_CleanMessageSearchIndex`
(`[M]:145-277`). The row name is the part after `<id>_`, so the key `"55_OrchestrationV2"` stores
`name = 'OrchestrationV2'` (`[EM]:438-450`).

**Algorithm, as T3 drives it** (`[M]:360-437`):

1. `hasPendingMigrations` returns true in either case (`[M]:338-352`):
   - the ledger is missing or `MAX(migration_id) < 130`;
   - a V2-preview row exists: `name='OrchestrationV2' AND migration_id IN (53,54)`.
2. If migrations are pending and V2 is included, `reconcileV2PreviewMigration` runs in its own transaction
   (`persistence/reconcileV2PreviewMigration.ts:45-82`):
   - It replays migrations 53 and 54.
   - It renumbers ledger rows: 55→56 for `RemoveRedundantProjectionIndexes`, then preview→55 for `OrchestrationV2`.
   - It inserts rows 53 and 54.
   - A history that does not fit raises `BadState`.
3. `assertV2MigrationsCanRun` checks every manifest id from 55 up to the highest recorded id (`[M]:292-333`).
   The recorded name must equal the manifest name, or the check raises `MigrationError{kind:"BadState"}`.
4. `pending` = manifest ids greater than `MAX(migration_id)` (`[M]:378-388`). These ids are **not** looked up
   one by one. Effect skips every id `<= latest` whatever its name (`[EM]:285-289`).
5. Each pending id gets **its own** `Migrator.make({})({ loader: entries ≤ id })` run (`[M]:354,392-408`).
   That makes one transaction per migration, so a crash resumes after the last migration that finished (`[M]:389-390`).
   Inside each run (`[EM]:268-351`):
   - `CREATE TABLE IF NOT EXISTS` runs **outside** the transaction (`[EM]:343`).
   - `sql.withTransaction` issues `BEGIN IMMEDIATE`, because T3's driver sets `beginTransaction` (`[NSC]:1120-1122`).
   - It reads the latest row with `SELECT ... ORDER BY migration_id DESC`.
   - It **inserts the ledger row first** (`[EM]:298-311`), then runs the migration body (`[EM]:313-324`).
   - Then it commits.
   - A unique-constraint conflict on that insert is treated as `Locked` ("already running").
     It is logged at debug level and swallowed, and the run returns `[]` (`[EM]:302-309,347-351`).
6. After the runs, ledger rows that are unknown or renamed are logged as a warning only (`[M]:417-435`).

**For Rust:** keep the table name, the column names and the `(id, name)` strings byte for byte.
Port the 130 migration bodies as ordered SQL/Rust functions. Run each one in `BEGIN IMMEDIATE`, with
`INSERT INTO effect_sql_migrations (migration_id, name) VALUES (?, ?)` before the body. Keep steps 2–3.
A Rust server that finds `MAX(migration_id) = 130` and names matching the manifest runs nothing,
because "with nothing pending, runMigrations only validates" (`[S]:54`). That is what "open unchanged" means.

Do **not** use `rusqlite_migration` or `refinery`. They keep their state in `PRAGMA user_version` or in their
own tables, which would not be compatible.

The read-only helper `recordedMigrations` opens the database with `readOnly: true` and reads the ledger.
It returns `[]` when the file is missing and `null` when the file is unreadable
(`persistence/databaseMigrationHead.ts:11-40`). Port it with `OpenFlags::SQLITE_OPEN_READ_ONLY`.

Some migrations probe the schema with `PRAGMA table_info(...)`, for example `017`, `021`, `022`, `027`, `028`, `032`.
Migration `069` creates the FTS5 table **conditionally**. If `CREATE VIRTUAL TABLE ... fts5(... trigram remove_diacritics 1, contentless_delete=1)`
fails with `errcode === 1` (SQLITE_ERROR), the migration logs a warning, still records success, and search falls back to scanning
(`Migrations/069_ThreadMessageSearch.ts:17-41`). An existing database may therefore lack
`orchestration_v2_message_search`. The Rust code must handle both states.

**Tables Effect creates outside the migrator.** When workflows are registered, the server runs
`ClusterWorkflowEngine` with `SingleRunner.layer({ runnerStorage: "sql" })` on the same `SqlClient`
(`workflows/WorkflowEngine.ts:1604-1612`). Effect then creates and migrates its own tables:

- `cluster_messages`, `cluster_replies` and the ledger `cluster_migrations` (`.repos/effect/packages/effect/src/cluster/SqlMessageStorage.ts:129-130,1065-1076,1434-1436`);
- `cluster_runners`, `cluster_locks` and the ledger `cluster_runner_migrations` (`.../cluster/SqlRunnerStorage.ts:214-217,791,908`).

A database written by such a server holds these tables. Rust must either port that storage or leave
the tables alone.

---

## 3. Transactions

- **Top level:** `BEGIN IMMEDIATE` on the writer. A read-only client uses `BEGIN`. The reason given:
  "BEGIN IMMEDIATE avoids read-then-write SQLITE_BUSY_SNAPSHOT, which busy_timeout cannot resolve" (`[NSC]:1120-1122`).
- **On reader connections**, a `BEGIN` of any kind is rewritten to a plain deferred `BEGIN` (`[NSC]:509-511`).
- **Nesting** uses `SAVEPOINT effect_sql_<n>`, where n is depth: 0 is BEGIN and 1, 2, … are savepoints.
  A failure runs `ROLLBACK TO SAVEPOINT effect_sql_<n>`. Success runs **no RELEASE**, because T3 passes no
  `releaseSavepoint` (`[EC]:337-366,729-790`). The savepoints end with the outer COMMIT.
- **Worker optimisation.** Nested `SAVEPOINT` statements are queued and sent in the same message as the next
  real statement. A rollback of a savepoint that was never sent is a no-op (`[NSC]:377-378,511-525`).
  This changes no semantics.
- **Interruption.** A posted write is uninterruptible. A reader-side transaction end succeeds even after the
  worker has died (`[NSC]:351-352,449-491`).
- **Usage:** 68 `withTransaction` call sites outside tests. Two use `NodeSqliteClient.readOnly`:
  `issue/IssueService.ts:441` and `workspace/TaskFolderStore.ts:117`. No code sets `BeginTransaction`.

**Rust mapping.**

- `conn.transaction_with_behavior(TransactionBehavior::Immediate)`. `TransactionBehavior` has `Deferred`, `Immediate` and
  `Exclusive` (`[RQ] src/transaction.rs:9-19`).
- Nested work: `tx.savepoint()`.
- Plain `conn.transaction()` is DEFERRED (`[RQD]`). Do not use it for writes.
- rusqlite's `Transaction` and `Savepoint` roll back on drop unless committed (`[RQD]`). That matches Effect's
  rollback-on-failure. Effect never releases savepoints, while rusqlite's `Savepoint::commit` issues `RELEASE`.
  Observable behaviour is the same, because everything commits or rolls back with the outer transaction.

---

## 4. Value mapping

Rule: T3 passes values through `sql\`...\`` templates. Before binding, the compiler turns `undefined` into `null` (`[ES]:1676-1699`).
`SqlSchema.findAll`, `findOne`, `void` and the rest only run `Schema.encode` on the request and `Schema.decodeUnknown` on the rows (`[ESS]:35-147`).
So the database sees exactly what each Schema encodes to.

| JS side | Stored as | Evidence | Rust |
|---|---|---|---|
| `number` (even integral) | **REAL** as bound. An INTEGER/NUMERIC-affinity column converts it to INTEGER on storage. A TEXT column stores **`'3.0'`**. A column with no type keeps REAL 3.0. `json_set(…, ?)` writes `3.0` | `[NODE]` "A `<number>` is always written as REAL"; `[PROBE]`: TEXT col → `'3.0'`, untyped → `real`, `json_set` → `{"x":3.0}` | Bind `i64` for integer columns. Where existing rows may hold REAL, read with `ValueRef` and accept both kinds (see traps) |
| `bigint` | INTEGER; above i64 it throws `ERR_INVALID_ARG_VALUE` | `[NODE]` | `i64` |
| reading an INTEGER above 2^53 | **throws `ERR_OUT_OF_RANGE`** unless `setReadBigInts(true)` is in effect | `[NODE]`; `[PROBE]` reproduced it | `i64` handles it natively |
| `SqlClient.SafeIntegers` | sets `setReadBigInts` per statement (`[NSC]:853`, workers `:459`). Default `false` (`[EC]:885-887`). Set to `true` only for the workflow engine, whose Snowflake ids are 64-bit (`workflows/WorkflowEngine.ts:194,201,1612`; `cluster/Snowflake.ts:51,179-181`) | | `i64` everywhere; this toggle goes away |
| `run()` result | read as BigInt for non-raw statements, so that `lastInsertRowid > 2^53` cannot throw after a write has already happened (`[NSC]:858-866`) | | not needed |
| `boolean` | Node ≥ **26.8** binds it as INTEGER 1/0. Older Node throws `ERR_INVALID_ARG_TYPE` | `[NODE]` (v26.8.0 history); `[PROBE]` on v24.16 threw | T3 never binds booleans: 41 `? 1 : 0` sites; `excludeStopped` picks a SQL fragment instead (`persistence/ProviderSessionRuntime.ts:305-321`). rusqlite `bool` ToSql binds an integer, and FromSql is `i64 != 0` (`[RQ] src/types/from_sql.rs:194-198`) |
| `null` / `undefined` | NULL. Node itself binds `undefined` only from v26.10; Effect converts it to `null` first | `[NODE]`; `[ES]:1686-1687` | `Option<T>` |
| Dates | `Schema.DateTimeUtcFromString` → `Date#toISOString()`, e.g. `2025-11-02T05:30:00.000Z`. Always milliseconds and `Z` | `.repos/effect/.../Schema.ts:11539-11555`, `.../internal/dateTime.ts:1377` | Store a `String`, formatted `%Y-%m-%dT%H:%M:%S%.3fZ`. **Do not** use rusqlite's `time`/`jiff` ToSql: its format is "RFC 3339-style", and the exact text differs (`[RQD] types`). Range queries compare the strings lexically |
| `julianday()`, `datetime()` in SQL | 30 + 3 sites read those ISO strings | grep in `apps/server/src` | the same SQL works |
| JSON columns (`*_json`, `payload_json`, …) | TEXT from `JSON.stringify`, via `Schema.fromJsonString` (e.g. `persistence/AuthSessions.ts:150`). 703 SQL JSON-function sites (`json_extract`, `json_each` ×117, `json_set`, `json_valid`, `json_group_array`) | grep | Bind `String` from `serde_json::to_string`. **Do not** bind `serde_json::Value` directly: rusqlite stores a JSON number as INT/REAL and a bool as the text `'true'` (`[RQ] src/types/serde_json.rs:7-29`) |
| BLOB | `Uint8Array` | `[NODE]` | `Vec<u8>` |

A large-bind exception: statements with more than 64 KiB of string/blob parameters skip the cache.
SQLite keeps bindings until the next rebind or finalize, and node:sqlite cannot clear them (`[NSC]:158-194,842`).
rusqlite clears bindings when it returns a statement to its cache (`[RQ] src/cache.rs`, `stmt.clear_bindings()`),
so Rust needs no such exception.

---

## 5. Statement caching

- In-process connection: a `Cache` of `db.prepare(sql)` keyed by SQL text. Capacity 200, TTL 10 min.
  A failed prepare is not cached (`[NSC]:835-839`).
- Worker connections: their own LRU of 200 (`[NSC]:228-240,390`). A statement whose iterator threw is
  evicted, because "A failed iterator can report its previous SQLite error when the statement is reused" (`[NSC]:299-300`).
- Transaction-control and `executeUnprepared` statements are not cached (`[NSC]:503-532`).
- Effect also caches the *compiled* SQL string per template fragment (`[ES]:940-950`).

**Rust:** `conn.prepare_cached(sql)`. The default capacity is **16** (`[RQ] src/lib.rs:163`
`STATEMENT_CACHE_DEFAULT_CAPACITY`), and the `cache` feature is on by default (`[RQ] Cargo.toml`).
Raise it with `set_prepared_statement_cache_capacity(200)` on each connection (`[RQD]`). The cache is per connection.

---

## 6. Concurrency model

T3's `layerFromPath` turns on `readerWorker: true` and `writerWorker: true` (`[S]:110-119`). The
in-memory layer uses one in-process connection (`[S]:133-136`; `[NSC]:790,930`).

- **One writer connection** on a `worker_threads` worker. All writes and all non-`readOnly` reads are
  serialized by `Semaphore(1)` (`[NSC]:929-940,975-979`). If the writer dies, it is **not**
  restarted. The reason: "A replacement writer would lose the pragmas callers set on it" (`[NSC]:379-380,565-567`).
- **Four reader workers.** `READER_POOL_SIZE = 4` (`[NSC]:354-358`). Each is opened `readOnly`, gets
  `busy_timeout = 5000`, and must find `journal_mode = wal` or it refuses (`ERR_SQLITE_NOT_WAL`, `[NSC]:210-224`).
  Only work wrapped in `readOnly(...)` is routed to a reader. If readers are unavailable, the work falls back to the writer.
  Readers are retried with backoff from 1 s up to 1 min (`[NSC]:615-667,983-1022`).
- **A checkpoint worker** on its own connection. After writes it runs `PRAGMA wal_checkpoint(NOOP)` to count
  frames. At 1000 or more un-checkpointed frames, or when idle for 100 ms, it runs `PASSIVE`. The writer's
  `wal_autocheckpoint` becomes 10000 as a backstop (`[NSC]:669-783,943-952`).
  It is turned off on SQLite < 3.51, where NOOP behaved as PASSIVE (`[NSC]:733-738`). NOOP was added in 3.51.0
  (https://www.sqlite.org/releaselog/3_51_0.html item 7).
- The writer is closed via a `close` message so that SQLite checkpoints and removes the WAL on exit (`[NSC]:243-248,543-557`).
- Other processes: the CLI (§1) and `t3 doctor`.

**Rust:** `Connection` is `Send` but `!Sync` (`[RQD]`), so give each connection to one thread.

- **Writer:** one dedicated thread, or `Mutex<Connection>` used through `spawn_blocking`, that owns all
  write transactions. Do not use a pool for writes.
- **Readers:** N = 4 connections opened `SQLITE_OPEN_READ_ONLY`, each checking WAL.
- **Checkpoints:** an optional connection running `PRAGMA wal_checkpoint(NOOP)` and `wal_checkpoint(PASSIVE)`. The
  `wal` feature exposes `sqlite3_wal_checkpoint_v2` if you want the API (`[RQ] Cargo.toml` features).

I would not add a pool crate: the topology is fixed at 1 writer + 4 readers.

---

## 7. Matching the SQLite build

| | SQLite version | Source |
|---|---|---|
| Node pinned by repo root `engines.node = 26.13.1` (`package.json:74-76`) | **3.54.1** | `nodejs/node@v26.13.1 deps/sqlite/sqlite3.h` |
| Node v24.16.0, the local machine | 3.53.0 | `[PROBE]`, and `nodejs/node@v24.16.0 deps/sqlite/sqlite3.h` |
| Server's minimum (`apps/server/package.json:107-109`, `[NSC]:129-144`) | Node ≥ 22.16 / 23.11 / 24.10: whatever those bundle | — |
| rusqlite 0.43.0 (2026-11-15) + libsqlite3-sys 0.40.0, `bundled` | **3.54.1** | docs.rs README; `[RQ] libsqlite3-sys/sqlite3/sqlite3.h` |

Compile options compared:

- Node 26.13.1 builds with `ENABLE_COLUMN_METADATA, DBSTAT_VTAB, FTS3, FTS3_PARENTHESIS, FTS5, GEOPOLY, MATH_FUNCTIONS,
  PERCENTILE, PREUPDATE_HOOK, RBU, RTREE, SESSION`, `DEFAULT_MEMSTATUS=0`, and more
  (`nodejs/node@v26.13.1 deps/sqlite/sqlite.gyp`).
- rusqlite `bundled` always builds with `DEFAULT_FOREIGN_KEYS=1, ENABLE_API_ARMOR, COLUMN_METADATA, DBSTAT_VTAB,
  FTS3, FTS3_PARENTHESIS, FTS5, JSON1, LOAD_EXTENSION=1, RTREE, STAT4, SOUNDEX, THREADSAFE=1, USE_URI`.
  `PREUPDATE_HOOK` and `SESSION` depend on cargo features. **No `MATH_FUNCTIONS`, `PERCENTILE`, `GEOPOLY` or `DQS`**
  (`[RQ] libsqlite3-sys/build.rs`).

What the server needs:

- **JSON functions.** They are built in (JSON1 is a no-op since 3.38). `[PROBE]`: `json_extract`/`jsonb` work.
  No code uses `jsonb`/`->>` (grep).
- **FTS5** with the `trigram` tokenizer and `remove_diacritics 1`, plus `contentless_delete=1`.
  `contentless_delete` needs ≥ 3.43.0 `[FTS5]`. For `remove_diacritics` on trigram, I could not find a
  release-log entry; GRDB reports it from 3.45 (third party, unverified). Both 3.53 and 3.54.1 have it.
- **Math/percentile functions.** None are used in server SQL. A grep for `floor(`, `ceil(`, `pow(`, `log2(`, `percentile(` outside
  `Math.` found only JS code. If one is ever needed, build with `LIBSQLITE3_FLAGS="SQLITE_ENABLE_MATH_FUNCTIONS"`,
  which build.rs forwards (`[RQ] build.rs`).
- **`ATTACH DATABASE 'file:...?mode=ro'`** (`DatabaseMaintenance.ts:189-190`) needs URI handling.
  rusqlite has `SQLITE_USE_URI`, and `open` passes `SQLITE_OPEN_URI` (`[RQD]`).

**Recommended features:** `rusqlite = { version = "0.43", features = ["bundled", "wal"] }`. Add `"hooks"` only
if commit hooks become necessary. `bundled` pins 3.54.1, the same version Node 26.13.1 ships, so it is not
left to the OS library.

---

## 8. Traps

1. **Integer-valued numbers were stored as REAL** where no INTEGER affinity applies. Existing rows can hold
   `'3.0'` in TEXT columns, REAL 3.0 in untyped columns or expressions, and `3.0` inside JSON written via
   `json_set(..., ?)` (`[NODE]`, `[PROBE]`). rusqlite's `i64` FromSql **rejects REAL** with `InvalidColumnType`
   (`[RQD] types`). Read such columns via `ValueRef`, or `CAST(x AS INTEGER)` in SQL. Writing `i64` from Rust stores
   `'3'` where Node stored `'3.0'`, so string comparisons against old rows can differ.
2. **Values above 2^53.** The TS server crashes reading them unless SafeIntegers is on, so outside the `cluster_*` tables real data
   should never hold them. Rust will read them happily. Do not "fix" data by assuming such values cannot exist.
3. **Ledger semantics.** Effect skips by `MAX(id)`, not by name. Ledger rows are inserted *before* the body,
   in the same `BEGIN IMMEDIATE`. The table is created outside the transaction. The V2-preview renumbering
   (53/54 → 55) must be ported, or preview databases break.
4. **Migration 069 may have created nothing.** It still recorded success. Search code must check that
   `orchestration_v2_message_search` exists. The FTS index is contentless and keyed by `rowid`, and VACUUM can
   renumber rowids, so doctor rebuilds it after VACUUM (`069_ThreadMessageSearch.ts:11-14`; `DatabaseMaintenance.ts:252-253`).
5. **`auto_vacuum` only on an empty database.** Setting it on an existing database does nothing until VACUUM `[PRAGMA]`. Do not VACUUM while the server runs.
6. **`foreign_keys` is a no-op inside a transaction** `[PRAGMA]`. Set it right after open. Node and rusqlite
   `bundled` both default it ON (`[NODE]`; `DEFAULT_FOREIGN_KEYS=1` in `[RQ] build.rs`). Set it explicitly anyway.
7. **Different defaults from Node.** Turn on `SQLITE_DBCONFIG_DEFENSIVE` and turn off DQS (DML and DDL) to match Node's
   `defensive: true` / `enableDoubleQuotedStringLiterals: false`. Otherwise Rust accepts SQL that the TS build rejects.
8. **`BEGIN IMMEDIATE`, not rusqlite's default DEFERRED.** Otherwise a read-then-write transaction gets
   `SQLITE_BUSY_SNAPSHOT`, which `busy_timeout` does not retry (`[NSC]:1120-1122`).
9. **STAT4.** rusqlite builds with `SQLITE_ENABLE_STAT4` and Node 26.13.1 does not, so a full `ANALYZE` from Rust can create
   `sqlite_stat4`, which changes query plans. T3 deliberately deletes `sqlite_stat1` and runs only `ANALYZE sqlite_schema` (`[S]:91-97`).
   Do the same, and never run a plain `ANALYZE` or `PRAGMA optimize` without checking plans first.
10. **Statement cache size** is 16 by default, against T3's 200. Raise it, or hot paths will reprepare.
11. **Dates are strings with exactly 3 fractional digits and `Z`.** Ordering and range queries are lexical, so do not
    switch to RFC 3339 with offset or nanoseconds.
12. **JSON columns are TEXT.** Bind `String`, not `serde_json::Value`: Value binds numbers as numbers and bools as
    `'true'`/`'false'` text, which breaks `json_valid` and `json_extract` on those columns (`[RQ] src/types/serde_json.rs`).
13. **The writer dies for good** in TS, never respawned, to keep its pragmas (`[NSC]:379-380`). If Rust reopens a writer, it must re-run §1.
14. **Readers require WAL** and must open read-only, so writes on them fail loudly. Route only explicit read-only work there.
15. **Error classification.** T3 reads `errcode` (extended) and masks it with `& 0xff`. Migration 069 compares `errcode === 1`.
    Use `ffi::Error.extended_code & 0xff` / `ErrorCode` in Rust.
16. **The Effect version gap.** The vendored source is 4.1.6; the app runs 4.2.0. Check the Migrator and SqlClient
    transaction code in 4.2.0 before freezing the port.
17. **Never test against a real `~/.t3/userdata/statev2.sqlite`.** Copy it, or build fixtures by running the TS migrations on a temp file.
