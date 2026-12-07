# Research: porting the T3 Code server off Effect

Scope: `apps/server` at tag v0.1.14, going from Effect v4 to plain Rust on tokio. Already decided, not reopened here: Effect is not ported. Services become structs or traits with async methods, typed errors become `thiserror` enums, and the stack is axum, rusqlite and serde_json.

## Sources and abbreviations

- **[E]** is `D:\t3_rust\t3code\.repos\effect\packages\effect`, the vendored Effect source (read-only). Its `package.json` and `CHANGELOG.md` say **4.1.6**. The server runs **effect 4.2.0** (`pnpm-workspace.yaml` lines 77 and 199), patched by `patches/effect@4.2.0.patch`. That patch touches only `dist/ai/Mcp*` and the MCP internals. Every claim below about non-MCP behavior is read from 4.1.6. Re-check it against 4.2.0 before relying on an exact edge case. There is no `node_modules/effect` in the repo.
- **[LLMS]** is `.repos/effect/LLMS.md`.
- **[SVC]** is `docs/internals/02_effect-services.md` (the repo's own service rules).
- **[CR]** is the local cargo registry `C:\Users\<user>\.cargo\registry\src\index.crates.io-1949cf8c6b5b557f\`. Each crate fact is also cited by its docs.rs URL. The versions read were tokio 1.54.1, tokio-util 0.7.18, serde 1.0.229 (serde_core 1.0.229), serde_json 1.0.157, serde_with 3.24.0, rusqlite 0.32.1 and tracing 0.1.44.
- Paths without a prefix are relative to `D:\t3_rust\t3code`.

## 1. What the server actually uses

How the counts were made: `grep -rE -o` over `apps/server/src/**/*.ts`, **excluding `*.test.ts`**. That covers 1,074 non-test files out of 1,597 `.ts` files (523 are tests), and 760 of them import from `effect`. "occ" means regex hits and "files" means files with at least one hit. Test files roughly double most counts; for example `Layer.*` has 6,910 hits with tests and 1,366 without. The counts are approximate, since a regex can hit comments.

### 1a. Modules by number of importing files (non-test)

| Module | Files | Module | Files |
|---|---|---|---|
| effect/Effect | 686 | effect/Exit | 76 |
| effect/Schema | 354 | effect/Ref | 75 |
| effect/Layer | 317 | effect/Scope | 73 |
| effect/Option | 279 | effect/http (+ subpaths) | 68 + 43 |
| effect/Context | 262 | effect/Deferred | 53 |
| effect/FileSystem | 199 | effect/Schedule | 49 |
| effect/sql/SqlClient | 198 | effect/Fiber | 42 |
| effect/Path | 167 | effect/process/* | 78 |
| effect/DateTime | 156 | effect/Queue | 34 |
| effect/Stream | 143 | effect/PubSub | 32 |
| effect/Duration | 124 | effect/cli | 29 |
| effect/Cause | 86 | effect/ai (MCP) | 22 |
| effect/Clock | 84 | effect/Config | 21 |
| effect/Semaphore | 81 | effect/Cache | 20 |
| effect/crypto/SecureRandom | 77 | SubscriptionRef / SynchronizedRef / FiberSet / FiberMap | 9 / 8 / 6 / 6 |

Other `@effect/*` imports: `@effect/platform-node/NodeServices` (18 files), NodeCrypto (11), NodeStream (6), NodeHttpServer (2), NodeSocketServer (1), NodeRuntime (1), and `@effect/platform-node-shared/NodeChildProcessSpawner` (2). Tests use `@effect/vitest` (120 files).

### 1b. The features the task asked about (non-test)

| Feature | Count | Notes |
|---|---|---|
| `Context.Service<` (service tags) | 245 occ / 243 files | about one service per module, per the [SVC] "Shape of a service module" rule. `Context.Tag/Reference`: 38 occ |
| `Layer.*` | 1,366 occ | `Layer.effect` 274, `Layer.succeed` 64, `Layer.scoped/effectDiscard` 41, `Layer.provide(Merge)` 626, `Layer.merge(All)` 161 |
| `Effect.fn(` | 2,829 occ / 526 files | 2,496 are **named** (`Effect.fn("Svc.op")`), so they open a span; 24 are unnamed. Also `Effect.fnUntraced` 518 and `Effect.gen` 1,674 |
| Schema decode | 367 occ | `decodeUnknown*` 318, `decode(Unknown)Effect/Exit/Option` 337, `decode*Sync` 25 |
| Schema encode | 135 occ | `encode*Sync` 37 |
| Other Schema | | `Schema.Struct` 733, `Schema.optional` 733, `Schema.optionalKey` 141, `Schema.NullOr` 220, `Schema.Literals` 247, `Schema.Union` 103, `Schema.TaggedError` 555, `Schema.Defect` 246, `Schema.fromJsonString` 276, `Schema.is` 195 |
| `Stream.*` | 1,090 occ / 143 files | most used: `runForEach` 95, `filter` 64, `unwrap` 57, `map` 49, `concat` 42, `mapEffect` 41, `merge` 31, `fromSubscription` 30, `decodeText` 24 |
| `Queue.*` | 212 occ | `offer` 52, `take` 21, `unbounded` 16, `sliding` 9, `dropping` 6, `end/fail/shutdown` |
| `PubSub.*` | 161 occ | `publish` 65, `subscribe` 33, `unbounded` 22, `sliding` 15 |
| Fork / Fiber | | `forkScoped` 114, `forkIn` 124, `forkDetach` 32, `forkChild`/`fork` 10; `Fiber.interrupt` 45, `Fiber.join` 27, `Fiber.await` 18; FiberSet 51 occ, FiberMap 9 `run`s |
| Scope / resources | | `Scope.make/close/fork/provide/addFinalizer` 85, `acquireRelease` 66, `addFinalizer` 83, `Effect.ensuring` 168, `Effect.onExit` 33 |
| Schedule / retry | 76 / 67 occ | `Schedule.spaced` 37, `exponential` 15, `modifyDelay` 12, `jittered` 2; `Effect.retry`/`repeat` 67 |
| Ref family | | `Ref.*` about 1,100 (`get` 562, `update` 269, `make` 227, `set` 122, `modify` 105), `SynchronizedRef.*` 58, `SubscriptionRef.*` 100 (`changes` 13) |
| `Deferred.*` | 522 occ | `await` 136, `succeed` 106, `make` 93 |
| `Semaphore.make` | 115 | |
| Timeouts | `Effect.timeout*` 256 occ / 117 files | |
| Interruption | `Effect.interrupt/interruptible/uninterruptible*/onInterrupt` 172; `Fiber.interrupt` 45 | |
| Concurrency | `Effect.all` 216, `concurrency:` options 253, `Effect.race*` 49 | |
| `Config.*` | 131 occ / 21 files | `Config.String` 57, `Boolean` 10, `Int` 5, `Port` 2, `LogLevel` 2, `Redacted` 1, `option` 57, `withDefault` 27; `ConfigProvider.fromEnv` 2 |
| Errors | | `Effect.mapError` 1,640, `Effect.catch` 363, `catchCause` 221, `catchTags` 216, `orDie` 200, `die` 49, `catchDefect` 13; `Cause.*` 228 |
| SQL | 1,013 `` sql` `` templates in 175 files | `withTransaction` 26 (`sql.withTransaction`), `sql.in` 32, `sql.literal` 29, `SqlSchema.findAll` 28, `findOneOption` 9, `void` 9 |
| Logging / tracing | `Effect.log*` 752, `withSpan/annotateCurrentSpan` 176, `annotateLogs` 24, `Metric.*` 62 | |
| Time | `DateTime.*` 1,050 (`now` 421, `toEpochMillis` 208, `formatIso` 183), `Duration.*` 504, `Clock.*` 236 | |
| Runtime edges | `ManagedRuntime`/`runPromise`/`runFork` 108 occ in 28 files | [SVC] "Runtime boundaries" limits these to adapters |
| RPC | `RpcSerialization.layerJson` (`apps/server/src/ws.ts:4164`); contracts define 274 `Rpc.make` | |

The schemas live mostly in `packages/contracts/src`, which the server imports (all counts there are also non-test). It has `Schema.optional` 1,812, `optionalKey` 909, `NullOr` 786, `Literals` 1,222, `withDecodingDefault*` 275, `.brand(` 16, `decodeTo/SchemaTransformation` 57, `Schema.DateTimeUtc` 136, `DateTimeUtcFromString` 109, `Schema.Int` 198, `Schema.Number` 334, `Schema.Finite` 50, and checks (`Schema.check`/`is*`) 576.

**Takeaway.** The server uses Effect for five big things: DI (Context and Layer), the error channel, structured concurrency (fork into scopes, interruption), Schema as the wire codec, and the SQL client. Stream, PubSub and Queue run the event plumbing. Schedule, Config and Metric are small.

## 2. Mapping: Effect construct to Rust

| Effect | Rust (crate + pattern) | Source / note |
|---|---|---|
| `Context.Service<Foo, {...}>()("t3/area/Foo")` | `pub struct Foo { deps: Arc<..> }` with `impl Foo { pub async fn op(&self, ..) -> Result<T, FooError> }`. Add a `trait` only where tests swap the implementation (the [SVC] rule says test layers are only for external dependencies, so that means FS, process, clock and network). Share it as `Arc<Foo>`. | [SVC] "Shape of a service module"; [LLMS] "Context.Service" |
| `Layer.effect(Foo, make)` / `Layer.provide` / `mergeAll` | A plain `async fn Foo::new(deps..) -> Result<Self, InitError>`, called in dependency order from one `build_app()` in `main`. There is no memo map, so build each shared dependency once and clone the `Arc`. | Layers are memoized through a `MemoMap` ([E] `src/Layer.ts` lines 6 and 194); `Arc` sharing reproduces that |
| `Layer.scoped` / `acquireRelease` in a layer | The constructor returns the service plus whatever owns its background tasks. Shutdown is an explicit `async fn shutdown(self)`, called in **reverse** construction order (see trap 4.2). | [E] `src/Scope.ts` lines 10-11 and 488-494 |
| `Effect.fn("Svc.op")` | `#[tracing::instrument(name = "Svc.op", skip_all, err)] async fn op(..)` | [SVC] "Effect functions and tracing"; tracing span docs <https://docs.rs/tracing/latest/tracing/span/index.html> |
| `Effect.fnUntraced` | A plain `async fn` | |
| `Schema.TaggedError("X", {...})` | A `thiserror::Error` enum variant. Where it crosses RPC, also derive `Serialize` with `#[serde(tag = "_tag")]` (see 3.7). | [E] `SCHEMA.md` "TaggedError" (line 4635) |
| `Effect.catchTags({...})` / `mapError` | `match err { FooError::A{..} => .., }` / `.map_err(..)` / `From` impls | |
| `Effect.die` / `orDie` / defect | `panic!`, `unreachable!`, or an `anyhow::Error`-style "internal" variant. See 4.4: panics in tokio tasks are caught, not fatal. | [E] `src/Effect.ts` `die` (line 1757), `orDie` (line 3982) |
| `Option` | `Option<T>` | |
| `Ref` | `std::sync::Mutex<T>` or `parking_lot` (no await while holding it); atomics for counters | |
| `SynchronizedRef.modifyEffect` | `tokio::sync::Mutex<T>` (it may be held across `.await`) | <https://docs.rs/tokio/latest/tokio/sync/struct.Mutex.html> |
| `SubscriptionRef` + `.changes` | `tokio::sync::watch` (latest value only, like `changes`) | <https://docs.rs/tokio/latest/tokio/sync/watch/index.html> |
| `Deferred` (many awaiters) | `tokio::sync::watch<Option<T>>` or `tokio::sync::OnceCell` plus `Notify`; `oneshot` only when there is exactly one waiter | <https://docs.rs/tokio/latest/tokio/sync/oneshot/index.html> |
| `Queue.unbounded` / `bounded` | `tokio::sync::mpsc::unbounded_channel` / `channel(n)` | |
| `Queue.sliding` / `dropping` | No direct equivalent. Use `Mutex<VecDeque>` + `Notify` with an evict-oldest (sliding) or reject-newest (dropping) rule, or `try_send` and drop on `Full` for dropping. | tokio mpsc has only bounded backpressure or unbounded |
| `Queue.end` / `fail` / `shutdown` | Drop every sender (gives `recv() -> None`). A failure must be sent in-band as `Result<T, E>` items. | |
| `PubSub.unbounded/sliding` + `subscribe` | `tokio::sync::broadcast` (bounded ring). A slow receiver gets `RecvError::Lagged(n)` and is **not** disconnected, which is close to "sliding" per subscriber. There is no unbounded broadcast: either size it generously and treat `Lagged` explicitly, or keep one mpsc per subscriber. | [CR] `tokio-1.54.1/src/sync/broadcast.rs` lines 44-49; <https://docs.rs/tokio/latest/tokio/sync/broadcast/index.html> |
| `Stream` | `futures::Stream` / `tokio_stream` + `async-stream` (`stream!`); `StreamExt::{map, filter, then, merge}`; `runForEach` becomes `while let Some(x) = s.next().await` | <https://docs.rs/tokio-stream>, <https://docs.rs/async-stream> |
| `Stream.fromQueue` / `fromPubSub` / `fromSubscription` | `tokio_stream::wrappers::{ReceiverStream, BroadcastStream, WatchStream}` | <https://docs.rs/tokio-stream/latest/tokio_stream/wrappers/index.html> |
| `Effect.forkScoped` / `forkIn(scope)` / `FiberSet` / `FiberMap` | `tokio_util::task::TaskTracker` or `tokio::task::JoinSet` owned by the service, plus a `CancellationToken` (child tokens for sub-scopes). `FiberMap` becomes `HashMap<K, (AbortHandle or CancellationToken, JoinHandle)>` or `tokio_util::task::JoinMap`. | `JoinSet` aborts its tasks when dropped: [CR] `tokio-1.54.1/src/task/join_set.rs` line 25. tokio-util `task/{task_tracker,join_map}.rs`; <https://docs.rs/tokio-util/latest/tokio_util/sync/struct.CancellationToken.html> |
| `Effect.forkDetach` | `tokio::spawn` with the `JoinHandle` dropped. Dropping it **detaches** the task. | [CR] `tokio-1.54.1/src/runtime/task/join.rs` line 18 |
| `Effect.forkChild` (child dies with parent) | Nothing built in. Use a `JoinSet` local to the parent, or a `tokio_util::task::AbortOnDropHandle`. | [E] `src/Effect.ts` `forkChild` doc (line 9289); [CR] `tokio-util-0.7.18/src/task/abort_on_drop.rs` |
| `Fiber.interrupt` (waits for the fiber to end) | `token.cancel(); handle.await` (or `abort()` then `.await`). `abort()` alone does not wait. | [E] `src/Fiber.ts` `interrupt`: "completes only after the interrupted fiber has completed"; [CR] `tokio-1.54.1/src/runtime/task/abort.rs` |
| `Effect.all({concurrency})` / `forEach` | `futures::future::try_join_all`, `futures::stream::iter(..).buffer_unordered(n)`, or `JoinSet` | |
| `Effect.race` | `tokio::select!` (the losing branch is dropped) | [CR] `tokio-1.54.1/src/macros/select.rs` lines 4 and 90-98, "Cancellation safety" |
| `Effect.timeout` / `timeoutOption` | `tokio::time::timeout(d, fut)` returns `Err(Elapsed)` and the future is **dropped**. Map that to the domain error. | [CR] `tokio-1.54.1/src/time/timeout.rs` lines 18-42 |
| `Schedule.spaced` / `exponential` / `jittered` / `retry` | `backon` (`ExponentialBuilder::default().with_jitter()`) or a hand-written loop with `tokio::time::sleep`. `spaced` repeats become `tokio::time::interval` with `MissedTickBehavior::Delay`. | <https://docs.rs/backon>, <https://docs.rs/tokio/latest/tokio/time/struct.Interval.html> |
| `Semaphore.make(n)` / `withPermits` | `tokio::sync::Semaphore` + `acquire_owned()` (FIFO-fair) | <https://docs.rs/tokio/latest/tokio/sync/struct.Semaphore.html> |
| `Cache.makeWith` | `moka::future::Cache` (TTL, `get_with` coalesces concurrent loads) | <https://docs.rs/moka> |
| `Config.String/Boolean/Int/Port` + `ConfigProvider.fromEnv` | `std::env::var` + small parse functions, or `envy`/`figment` into a serde struct. Copy Effect's boolean spellings exactly (see traps). | [E] `CONFIG.md` "Config Constructors" (line 78) |
| `Clock` / `DateTime` / `Duration` | `std::time::{SystemTime, Instant, Duration}`; `jiff::Timestamp` or `chrono::DateTime<Utc>` for ISO strings. Put the clock behind a trait if tests need a test clock. | |
| `sql\`...\`` / `SqlSchema.findAll` | `rusqlite` `prepare_cached` + `params!` + `query_map` into serde/row structs. `sql.in` needs a generated `?,?,?` list. Effect runs SQLite through an async client over `node:sqlite` workers, so run rusqlite in `spawn_blocking` or on a dedicated writer thread fed by a channel, plus reader connections. | `packages/shared/src/nodeSqliteClient.ts` |
| `sql.withTransaction` | `conn.transaction_with_behavior(TransactionBehavior::Immediate)` for writes (T3 uses `BEGIN IMMEDIATE`) and `Deferred` for read-only; nested calls use `Savepoint`. Dropping either rolls back. | T3: `packages/shared/src/nodeSqliteClient.ts` lines 1120-1121. Effect nests as `SAVEPOINT effect_sql_N` ([E] `src/sql/SqlClient.ts` lines 337-342 and 738-739). rusqlite: [CR] `rusqlite-0.32.1/src/transaction.rs` lines 71 and 127 |
| `Effect.log*` / `annotateLogs` / `withSpan` / `Metric` | `tracing` events + spans, `tracing-subscriber` (pretty/JSON), `tracing-opentelemetry` + `opentelemetry-otlp` for the OTLP export the server has (`apps/server/src/serverLogger.ts`, `observability/Observability.ts`) | <https://docs.rs/tracing-opentelemetry> |
| `NodeRuntime.runMain` (SIGINT/SIGTERM interrupts main) | `tokio::signal::ctrl_c()` + `#[cfg(unix)] signal(SignalKind::terminate())` sets the root `CancellationToken`; then shut down in reverse order | [E-platform] `.repos/effect/packages/platform/node/src/NodeRuntime.ts` header comment |
| `HttpRouter` / RPC over WebSocket (`RpcSerialization.layerJson`) | axum `Router` + `axum::extract::ws`. Reimplement the RPC envelope in serde (3.8). | `apps/server/src/ws.ts:4164`; [E] `src/rpc/RpcMessage.ts` |
| `Redacted` | `secrecy::SecretString`, or a newtype with a hand-written `Debug` | |

## 3. Effect Schema compared with serde

Defaults that matter. Decoding stops at the **first** error and **ignores (strips) unknown keys**, and both are parse options, not schema properties ([E] `src/SchemaAST.ts` lines 488-491). Object property order is unspecified ([E] `src/SchemaAST.ts` line 500). The server sets `onExcessProperty: "error"` in only 4 places (`cli/managedChatGptToken.ts`, `orchestration-v2/runOutput.ts`, `provider/CodexManagedTokenBroker.ts`, `workflows/workflow.ts`), plus `packages/shared/src/managedPolicyFile.ts`.

### 3.1 Unknown keys
serde also ignores unknown fields by default, so the defaults match. Add `#[serde(deny_unknown_fields)]` only for the five `onExcessProperty: "error"` call sites. Two differences: Effect strips the keys, while serde never had them. And `deny_unknown_fields` does not work together with `#[serde(flatten)]` (serde docs <https://serde.rs/container-attrs.html#deny_unknown_fields>).

### 3.2 Optional, undefined and null (the biggest source of drift)
Effect has four shapes ([E] `SCHEMA.md` "Optional Fields", line 529):

| Effect | Encoded type | serde equivalent |
|---|---|---|
| `optionalKey(X)` | `a?: X` (key may be absent; `undefined` rejected) | `#[serde(default, skip_serializing_if = "Option::is_none")] a: Option<X>`, **plus** rejecting an explicit `null` (see below) |
| `optional(X)` | `a?: X \| undefined` | Same as above. JSON has no `undefined`, so on the wire it is identical to `optionalKey` (`JSON.stringify` drops undefined-valued keys). |
| `NullOr(X)` (required key) | `a: X \| null` | `a: Option<X>` with **no** `default`, and a custom deserializer to make the key required (see below). Serialize `None` as `null`, which is serde's default. |
| `optionalKey(NullOr(X))` | `a?: X \| null` | `Option<Option<X>>` with `serde_with::rust::double_option` if absent and null mean different things, else `Option<X>` + `default` |

Where serde will **not** match by default:
- serde treats a **missing** `Option<T>` field as `None` even without `#[serde(default)]`: `MissingFieldDeserializer::deserialize_option` calls `visit_none` ([CR] `serde-1.0.229/src/private/de.rs` lines 29-49). So `NullOr(X)` with a required key becomes optional in Rust. Effect fails with a missing-key error.
- serde accepts `null` for every `Option<T>`. Effect's `optional(X)` / `optionalKey(X)` **reject** `null`. Rust becomes more lenient. Clients that send null today get an error from TS; Rust would accept it.
- On encode, serde writes `"a": null` for `None` unless you add `skip_serializing_if`, while Effect omits the key. Old clients that check `"a" in obj` behave differently. One contract helper depends on exactly this: `OmittedWhenNull` "null encodes as absent for older clients requiring a literal" (`packages/contracts/src/baseSchemas.ts` lines 139-157).
- The contracts' forward-compatibility helpers turn invalid values into absent or null instead of failing. These are `ForwardCompatibleOptional` and `ForwardCompatibleNullable` (`baseSchemas.ts` lines 107-137), `ForwardCompatibleArray`, which drops undecodable elements (lines 163-202), and `ForwardCompatibleUnion`, which maps unknown tags to an `UnknownUnionMember` and refuses to encode them (lines 205-243). serde has no "decode or drop" mode. Each one needs a custom `Deserialize`, via `serde_json::Value` first and then `T::deserialize(value).ok()`. Note: with `#[serde(tag = ...)]` serde cannot fall back to an "unknown" variant that keeps the tag string. `#[serde(other)]` only works on a unit variant (<https://serde.rs/variant-attrs.html#other>).

### 3.3 Decoding defaults
`withDecodingDefault(Effect.succeed(v))` fills the value when the key is **absent or `undefined`**. The `...Key` variant fills only when the key is absent. The `...Type` variants give the default as a decoded value ([E] `SCHEMA.md` "Decoding Defaults", lines 627-640). Contracts use it 275 times, for example `agentTools.ts` lines 51-64 (`""`, `false`, `[]`).
- serde: `#[serde(default)]` or `#[serde(default = "path")]`. A **present `null`** is a difference. Effect's default does not fire on null (null is not undefined), so a non-nullable inner schema then fails. serde's `default` does not fire on null either, and `String`/`Vec` reject null, so the two agree. Do not "fix" this with `deserialize_with` that maps null to the default.
- Effect encodes the decoded value back out. It does not drop values equal to the default, and neither does serde. Equivalent.

### 3.4 Branded types
`Schema.brand` is **type-only**: "It does not add runtime validation or metadata to the schema AST" ([E] `SCHEMA.md` "Branding", line 2832). The runtime checks come from the base schema. For example, every entity id is `TrimmedNonEmptyString.pipe(Schema.brand(...))` (`baseSchemas.ts` lines 287-289 onward, 13 ids). `RpcClientId` is `NonNegativeInt` plus a brand (line 343).
- Rust: `#[derive(Serialize, Deserialize)] #[serde(try_from = "String", into = "String")] pub struct ThreadId(String);`. Put trim plus non-blank in `TryFrom`. A `#[serde(transparent)]` newtype would **skip** the validation.

### 3.5 Transformations and checks
- `TrimmedString` trims on **both** decode and encode. `TrimmedNonEmptyString` adds `isNonBlank` (`baseSchemas.ts` lines 14-29). `GitRefName` trims only ASCII whitespace and keeps U+00A0 (lines 58-89). `CliArgsString` keeps a trailing escaped space (lines 36-55). In serde these become `try_from` newtypes. Rust's `str::trim` uses Unicode `White_Space`, while JS `String.prototype.trim` also strips U+FEFF. Port the exact JS set, or write a test against JS output for U+FEFF, U+00A0 and U+3000.
- Decoding through serde never changes a value on the way **out**. Effect's encode re-runs `trim`. If Rust code builds an id from untrimmed input without going through the constructor, Effect would have trimmed it on encode and Rust will not. Make the newtype constructor the only way in.
- Effect's checks are named filters with `expected` messages (`Schema.makeFilter(..., { expected: "a non-blank string" })`). `garde`/`validator` can do the same, but hand-written `TryFrom` is less code here.

### 3.6 Numbers and dates on the wire
- `Schema.Number` admits NaN and ±Infinity. Its JSON codec writes them as the **strings** `"NaN"`, `"Infinity"` and `"-Infinity"` ([E] `src/Schema.ts` lines 3186-3200). serde_json writes non-finite `f64` as **`null`** ([CR] `serde_json-1.0.157/src/ser.rs` lines 155-175). Any `Schema.Number` field (334 uses) that can be non-finite needs a `serialize_with`/`deserialize_with` pair. `Schema.Finite` (50 uses) does not.
- `Schema.Int` is `Number.check(isInt())`, and `isInt` is `Number.isSafeInteger` ([E] `src/Schema.ts` lines 7989-7993 and 8027). So the integer range is ±(2^53−1), not i64, and JSON `1.0` decodes as the integer 1. serde's `i64` visitor has **no float arm** ([CR] `serde_core-1.0.229/src/de/impls.rs` lines 399-404), so `1.0` is rejected. Use a deserializer that accepts an integral `f64` in the safe range, or show that no client ever sends `1.0`.
- Float formatting. JS prints `1` for the float 1, while serde_json's float formatter prints `1.0`, and exponent spellings differ too (JS writes `1e+21`). Model integral values as integers, or accept that the bytes differ (JSON is equivalent).
- Large integers. `JSON.parse` rounds anything above 2^53. serde_json `u64`/`i64` are exact. node:sqlite returns JS numbers unless `setReadBigInts` is set (`packages/shared/src/nodeSqliteClient.ts` lines 260 and 853), and rusqlite gives exact `i64`. So Rust is more precise and may emit values that TS could never have produced.
- `Schema.DateTimeUtc` (136) and `DateTimeUtcFromString` (109) encode with `DateTime.formatIso`, which is `Date.prototype.toISOString()` ([E] `src/internal/dateTime.ts` line 1377 and `src/SchemaTransformation.ts` lines 2122-2140). That always gives **millisecond precision with a `Z` suffix**, `YYYY-MM-DDTHH:mm:ss.sssZ`. Rust: `chrono` `to_rfc3339_opts(SecondsFormat::Millis, true)` or `jiff` with an explicit `%.3f`, and truncate sub-millisecond precision. The default chrono/jiff `Display` does **not** match.
- Decoding with `DateTime.make(string)` uses the lenient JS `Date` parser and appends `Z` when the string has no zone ([E] `src/internal/dateTime.ts` lines 259-262). A strict RFC 3339 parser rejects inputs that JS accepts. Contracts mostly use `IsoDateTime = Schema.String` (`baseSchemas.ts` line 104), a plain string that needs no parsing. Keep it a `String` in Rust.

### 3.7 Errors on the wire
- `Schema.TaggedError` encodes as `{ "_tag": "X", ...fields }` ([E] `SCHEMA.md` lines 4635-4690). A `message` **getter**, which [SVC] "Errors" recommends, is not a field, so it is not encoded. Rust: `#[derive(Serialize)] #[serde(tag = "_tag")] enum FooError { X { path: String, cause: Defect } }`, with `thiserror`'s `#[error("...")]` for the getter text.
- `Schema.Defect()` fields (246 uses) encode an `Error` as `{ name, message, cause? }` (stack only with `includeStack`), and other values as JSON ([E] `src/Schema.ts` lines 9330-9375). Rust needs a `Defect` struct `{ name: String, message: String, cause: Option<Box<Defect>> }` built from `std::error::Error` + `source()`.
- Schema decode error **text**. The default is stop at the first issue, with messages like `Expected string, got 1` ([E] `SCHEMA.md` lines 6547-6563) and paths like `at ["b"]` (line 1033). serde_json's errors read differently (`invalid type: integer \`1\`, expected a string at line 1 column 7`). The server constructs `SchemaError` in 52 places. If any of that text reaches a client or a test snapshot, it is behavior and needs its own formatter. That is cheaper than matching it ad hoc.

### 3.8 The RPC envelope (serde has no equivalent)
The WebSocket RPC uses `RpcSerialization.json`: one `JSON.stringify` per message, decode accepts a single message or an array ([E] `src/rpc/RpcSerialization.ts` lines 147-158), and payloads go through `Schema.toCodecJson` (line 41). Messages: `Request{id, tag, payload, headers:[[k,v]], traceId?, spanId?, sampled?}`, `Ack`, `Interrupt{requestId, interruptors}`, `Eof`, `Ping`/`Pong`, `Chunk{requestId, values}`, `Exit{requestId, exit}`, where `exit` is `{_tag:"Success", value}` or `{_tag:"Failure", cause:[{_tag:"Fail",error}|{_tag:"Die",defect}|{_tag:"Interrupt",fiberId}]}`. There are also `Defect` and `ClientProtocolError` ([E] `src/rpc/RpcMessage.ts` lines 76-88, 117-200 and 255-420). Port this as serde enums with `#[serde(tag = "_tag")]`. A client `Interrupt` must cancel the handler task (`CancellationToken` per request id). Streaming RPCs send `Chunk`s and expect `Ack`s for flow control.

## 4. Semantic traps

### 4.1 Interruption compared with tokio cancellation
- Effect interruption is **cooperative and observable**. A request stays pending inside `uninterruptible` regions ([E] `src/Effect.ts` `uninterruptible`, line 8018). Finalizers (`ensuring`, `onExit`, `acquireRelease` release) **run as effects and can await** ([E] `src/Effect.ts` `ensuring`, line 7374). `acquireRelease`'s acquire is uninterruptible by default (line 7139 doc). `Fiber.interrupt` waits for the fiber's cleanup ([E] `src/Fiber.ts`).
- tokio cancellation is **drop**. `timeout` and `select!` drop the losing future at its current `.await` with "no additional cleanup" ([CR] `tokio-1.54.1/src/time/timeout.rs` line 41). `Drop` cannot be async. `abort()` does not wait. Consequences:
  - Any `ensuring` or `acquireRelease` that does async cleanup (kill a child process, write a DB row, send a final WS frame) **will not run** on cancellation unless you restructure it. Options: run the work as a spawned task that observes a `CancellationToken` and does its own cleanup after `select!`; or keep the cleanup sync in `Drop`; or spawn the cleanup from `Drop` (a detached task, so it is not awaited).
  - "Uninterruptible" sections, for example the commit/rollback in `sql.withTransaction` ([E] `src/sql/SqlClient.ts` lines 646-651), have no tokio equivalent. Make them non-cancellable by running them in a `spawn`ed or `spawn_blocking` task and awaiting its handle. Dropping the handle does not cancel the task.
  - `Effect.timeout` reports `TimeoutError` **after the source finishes its cleanup** ([E] `src/Effect.ts` `timeout` doc, line 4939). `tokio::time::timeout` returns at once. Code that relied on "the process is dead once timeout returns" now has a race.
- Cancellation safety. Every `select!` branch and timeout must be audited, because a `recv`/`read` dropped midway can lose data ([CR] `tokio-1.54.1/src/macros/select.rs` lines 90-98).

### 4.2 Scope and finalizer ordering
- Closing a scope runs finalizers **sequentially in reverse registration order** by default. Parallel is opt-in. Each finalizer gets the closing `Exit`, so cleanup can branch on success, failure or interrupt. **All** finalizers run even if one fails, and their failures are combined ([E] `src/Scope.ts` lines 10-11 and 488-494; `src/internal/effect.ts` lines 4010-4032). Closing is uninterruptible (`scopeClose` enters uninterruptible mode, line 3968). Child scopes close as one finalizer of their parent (`scopeForkUnsafe`, lines 4040-4048).
- Rust `Drop` runs in reverse **declaration** order for locals but in **declaration** order for struct fields, with no exit value and no async. Service shutdown therefore has to be an explicit `async fn shutdown(&self, outcome)` called in reverse construction order from `main`. Don't rely on drop order across `Arc`s.
- The Layer graph is torn down in the same reverse-acquisition order when the root scope closes (`Layer.scoped`/`acquireRelease` inside layers: 41 + 66 sites). Rust needs one hand-written shutdown sequence.

### 4.3 Structured concurrency
- `forkChild` fibers die with their parent ([E] `src/Effect.ts` line 9289ff). `forkScoped`/`forkIn` fibers die when the scope closes, and the closer waits for them, finalizers included (lines 9360 and 9431). `forkDetach` is the only "fire and forget" ([E] line 9489). The server uses mostly scoped forks (238) and a few detached ones (32).
- `tokio::spawn` is detach-by-default ([CR] `tokio-1.54.1/src/runtime/task/join.rs` line 18). Port each `forkScoped`/`forkIn` into a service-owned `TaskTracker`/`JoinSet` + `CancellationToken`. `JoinSet` aborts on drop ([CR] `task/join_set.rs` line 25), but abort is the drop-style cancellation of 4.1. Port `forkDetach` as a bare `spawn`. Reviewers should treat a bare `tokio::spawn` as a `forkDetach` and require a one-line reason, the same way [SVC] does.
- `Effect.all({concurrency})` interrupts the siblings when one fails. `try_join_all` drops them (4.1 again).

### 4.4 Defects compared with failures
- `Cause` keeps `Fail` (typed), `Die` (defect) and `Interrupt` as separate reasons, and can combine several ([E] `src/Cause.ts` lines 79-151). Handlers can tell them apart: `catch` sees only `Fail`, while `catchCause`/`catchDefect` see everything (221 + 13 sites). `orDie` (200) turns typed errors into defects.
- Rust: typed error means `Result<_, ThisErrorEnum>`. A defect is a `panic` or an `Internal(anyhow::Error)` variant. A panic inside a `tokio::spawn`ed task is **caught** and comes back as `JoinError::is_panic()` (<https://docs.rs/tokio/latest/tokio/task/struct.JoinError.html>). It does not crash the server, which matches Effect's "Die ends the fiber, not the process". A panic in the task that drives a WS connection kills only that connection, so the RPC layer must still send `Exit{Failure:[Die]}`. Wrap handlers with `FutureExt::catch_unwind` (futures) to reproduce that.
- Interrupt as an exit reason: RPC sends `{_tag:"Interrupt"}` causes. A dropped future produces nothing, so the RPC task has to synthesize that message itself when its token is cancelled.
- Combined causes. A failure plus a finalizer failure surfaces as one `Cause` with both (`combineFinalizerCause`, [E] `src/internal/effect.ts` lines 4002-4008). Rust `Result` holds one error, so pick one (usually the original) and log the other.

### 4.5 JSON, numbers and dates
Covered in 3.6. In short: NaN/Infinity are strings in Effect and `null` in serde_json. `Int` means a JS safe integer that also accepts `1.0`. ISO dates have exactly 3 fractional digits and `Z`. serde_json `Value` maps are **sorted** (`BTreeMap`) unless the `preserve_order` feature is on ([CR] `serde_json-1.0.157/src/map.rs` lines 3-4). Typed structs keep declaration order, but passthrough `serde_json::Value` payloads (tool args, provider events) will reorder keys without it. Enable `preserve_order`.

### 4.6 Logging spans
- Every named `Effect.fn` (2,496) opens a span. Log calls inside it carry span and annotation context. `Effect.annotateLogs` and `annotateCurrentSpan` add fields. The server's logger is `Logger.consolePretty` plus OTLP or a tracer logger, redacting credentials in causes (`apps/server/src/serverLogger.ts` lines 15-76). The minimum level is set via `References.MinimumLogLevel`.
- `tracing`: `#[instrument]` on `async fn` is correct. A manual `span.enter()` guard held across `.await` is a bug, as tracing's own docs warn ([CR] `tracing-0.1.44/src/span.rs` lines 79-81). Use `.instrument(span)` instead. Spawned tasks do **not** inherit the span. Effect fibers inherit their context (`forkDetach` doc: "inherits the forking fiber's context", [E] `src/Effect.ts` line 9489ff), so pass `.instrument(Span::current())` to every spawn.
- Port the credential redaction in the logger (`SharedObservability.redactCauseCredentials`) as a `tracing-subscriber` layer or field formatter. The [SVC] "Safe values" rules (no raw payloads, URLs with query strings, or credentials in attributes) carry over to `tracing` fields.

### 4.7 Config
`Config.Boolean` accepts `true/false`, `yes/no`, `on/off`, `1/0` and `y/n` ([E] `CONFIG.md` line 89). Rust's `bool::from_str` accepts only `true`/`false`. `withDefault`/`option` apply only when a value is **absent**. An invalid present value is an error, not a fallback (lines 263-280). Keep both rules, or env vars that work today will break.

## Traps (short list)

1. A missing `Option<T>` field silently becomes `None` in serde, and `null` is accepted for `optional`/`optionalKey` fields. Effect rejects both. Make `NullOr` keys required and reject `null` where Effect does.
2. `None` serializes as `"a": null` unless you add `skip_serializing_if`. Effect omits the key, and some old clients depend on the key being absent.
3. The `ForwardCompatible*` decoders drop or neutralize bad data instead of failing. Each needs a hand-written `Deserialize`.
4. NaN/±Infinity: Effect writes `"NaN"`/`"Infinity"` strings, serde_json writes `null`.
5. `Schema.Int` is a JS safe integer that accepts `1.0`. serde `i64` rejects `1.0` and allows values above 2^53.
6. Dates must be `toISOString()` exact, with 3 fractional digits and `Z`. JS date parsing is lenient, so keep `IsoDateTime` as a `String`.
7. Brands are type-only, and validation lives in the base schema. Use `try_from` newtypes, never `transparent` ones.
8. `trim` differs between JS and Rust at the edges (U+FEFF), and Effect re-trims on encode.
9. Dropping a future runs no async cleanup. `ensuring`, `acquireRelease` and `onExit` with async release must become explicit, token-driven cleanup.
10. `tokio::time::timeout` returns before the inner work has cleaned up. `Effect.timeout` waits for the cleanup.
11. There are no uninterruptible regions in tokio. Run commit/rollback and similar critical sections in a spawned task you await.
12. `tokio::spawn` detaches. Each `forkScoped`/`forkIn` needs an owning `TaskTracker`/`JoinSet` + `CancellationToken`, and `Fiber.interrupt` means cancel **and then await**.
13. Scope finalizers run in reverse order, get the exit value, all run even if one fails, and cannot be interrupted. Rust needs an explicit ordered `shutdown()`; `Drop` order is not a substitute.
14. Panics in spawned tasks are caught (`JoinError`), so defects must still become RPC `Die` exits. Combined causes collapse to a single error.
15. `broadcast` has no unbounded mode and lags instead of blocking. mpsc has no sliding or dropping mode. Choose each `PubSub`/`Queue` strategy deliberately.
16. serde_json `Value` sorts keys unless `preserve_order` is on.
17. A tracing span guard held across `.await` is wrong, and spawned tasks lose the span unless you `.instrument()` them.
18. `Config.Boolean` spellings and the absent-versus-invalid default rule.
19. The RPC envelope (`Request/Chunk/Ack/Exit/Interrupt`, `Exit` with `Fail/Die/Interrupt` causes) is a protocol in its own right, and the web and desktop clients depend on it.
20. Version skew: the vendored Effect is 4.1.6 and the runtime is 4.2.0. Diff anything edge-case-sensitive (Schema parser, RPC) against 4.2.0.
