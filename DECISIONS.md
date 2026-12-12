# Port decisions

## ADR-001: Port the server and the shared code it uses; UIs stay in TypeScript
Status: accepted (2026-12-07)
Context: `analyze --whole-app` at v0.1.14 lists 1.47M lines in 59 packages. The `t3` server (apps/server, 333k lines, 129 units) has no keep units; the web, mobile and marketing apps are mostly keep (UI). The server imports `@t3tools/shared` in 519 files and `@t3tools/client-runtime` in none.
Decision: Port `apps/server` and the workspace packages it imports to Rust. The web, mobile, marketing and desktop (Electron) apps stay in TypeScript and keep talking to the server over its existing HTTP and WebSocket protocol. Source is pinned to tag `v0.1.14` on branch `port`, matching the installed T3 Code 0.1.14 used as reference.
Consequences: `client-runtime` and UI packages are out of scope. Effect, used by 582 units, needs a replacement decision before any server unit that uses it is ported.

## ADR-002: Axum front door proxies HTTP and WebSocket
Status: accepted (2026-12-07)
Context: `t3` is an HTTP + WebSocket server (apps/server/src/server.ts).
Decision: `rust/app` is an axum server that owns the entry point and proxies every route and WebSocket not yet ported to the original server. The desktop app launches the Rust binary in place of the bundled server.
Consequences: Units are wired by route; the fallback rate is measured per recorded request.

## ADR-003: Equivalence bar
Status: accepted (2026-12-07)
Decision: Equal JSON values, key order ignored; ids and timestamps are wildcards. HTTP status and WebSocket message order must match exactly.

## ADR-004: Compatibility
Status: accepted (2026-12-07)
Decision: Keep unchanged: the wire protocol (`packages/contracts`), the `statev2.sqlite` schema, `settings.json`, `secrets`, CLI flags and environment variables.
Consequences: Web, desktop and mobile clients run against the Rust server unchanged. Recording and replay never use the live `~/.t3/userdata`; they run against a copied or empty state folder.

## ADR-005: Runtime stack
Status: accepted (2026-12-07)
Decision: tokio, axum (HTTP + WebSocket), rusqlite (synchronous, like `node:sqlite`), serde_json, thiserror.

## ADR-006: Effect is translated, not ported
Status: accepted (2026-12-07)
Decision: Each Effect service becomes a plain Rust struct or trait with async methods; typed errors become enums. Details follow `research/effect.md`.

## ADR-007: Research before dependent units
Status: accepted (2026-12-07)
Decision: Background research notes in `rust/research/` for effect, sqlite, claude-agent-sdk and node-pty. Units that use a topic wait for its note; independent helpers proceed.

## ADR-008: Targets
Status: accepted (2026-12-07)
Decision: Windows x64 first; macOS and Linux before cut-over.

## ADR-009: Checkpoints
Status: accepted (2026-12-07)
Decision: Stop for the user's go-ahead after the first unit, then after each wave.

## ADR-010: Blocked units stay behind the front door
Status: accepted (2026-12-07)
Decision: `apps/server/src/workflows/` and `apps/server/src/speech/` stay in the original until late. `apps/server/src/bin.ts` is not ported: the Rust binary is the entry point.

## ADR-011: Shadow before cut-over
Status: accepted (2026-12-07)
Decision: Run the Rust server in front of the original on the real workload, logging mismatches, before it replaces the server in the desktop app.

## ADR-012: Port artifacts live on the private `port` branch (superseded by ADR-020)
Status: accepted (2026-12-07)
Context: Upstream AGENTS.md says not to commit plans or research notes.
Decision: `rust/` (MAP, ADRs, research, crates) is committed only on the user's `port` branch, never proposed upstream.

## ADR-013: Background outbound calls are not part of HTTP cases
Status: accepted (2026-12-07)
Context: At startup the original connects to chatgpt.com, github.com and api.anthropic.com (provider and update probes). Recorded as HTTP effects, they land in whichever request is in flight, so 16 of 330 cases differed between runs of the original.
Decision: HTTP cases are recorded without outbound effects. Startup outbound calls get their own cases later: start the server with no requests and log what it connects to.
Consequences: Recording runs reach the real hosts as a normal start does. A port that drops or adds a startup probe is caught by the startup cases, not by route cases.

## ADR-014: Logged-in cases run in desktop mode from a minted session fixture
Status: accepted (2026-12-07)
Context: The recorder sends fixed requests; its flow bindings reach URL paths only, never headers or cookies. A web-mode server prints a random pairing URL at startup, so no fixed request can log in. `T3CODE_DEV_AUTH_TOKEN` works only with `--dev-url`, which changes how pages are served.
Decision: Logged-in cases are a second case set, `rust/authed/rust/app-cases/` (repo root `rust/authed`), recorded in desktop mode as the Electron app starts the server: `scripts/serve-original-desktop.mjs` passes a bootstrap line on a file descriptor with a fixed `desktopBootstrapToken`. `scripts/mint-auth-fixture.mjs` logs in once and saves the state folder (`rust/authed/fixture-home`, signing key and session row) and the cookie; every start copies that folder fresh. Cases send the saved cookie. The 330 web-mode cases stay as they are.
Consequences: The cookie name carries the port (`t3_session_<port>`), so this set always runs on port 47831. The session expires 30 days after minting (current: 2027-01-06); before then, re-run the mint script and re-record this set. The fixture holds throwaway keys only, never data from `~/.t3`. The front door cannot replay this set until it can start the original in desktop mode (MAP Next 4).

## ADR-015: Scope cut for a local, self-hosted server
Status: accepted (2026-12-07). Supersedes ADR-010 for `workflows/` and `speech/`; narrows ADR-001.
Context: The user runs T3 Code locally / self-hosted and does not need every feature.
Decision: The Rust server leaves out, with no port and no proxy to the original:
- Cloud & remote links: `cloud/`, `relay/`, `peer/`, `guest/` (T3 Connect, tunnels, peer and guest links).
- Devices & previews: `device/`, `preview/`, `htmlRender/`, `mcpApps/`.
- Extras: `workflows/`, `speech/` (voice, with its pieces elsewhere: `generateTranscriptionPostProcessing` in `textGeneration/` and the cloud speech secrets in `settingsSecrets.ts`; the user types, 2026-12-11), `scheduledTasks/`, `triage/`, `issue/` (GitHub issues restored by ADR-033), `desktopUpdate/`.
- Providers other than Claude Code, Codex, OpenCode and Antigravity.
Kept: everything else, including observability. Telemetry and feedback were cut later (ADR-030).
Consequences: A dropped route answers as an unknown route does. Recorded cases that exercise dropped features are removed or waived (`obligations waive`), not ported. Wire contracts for kept features stay exact (ADR-004).

## ADR-016: Desktop is a thin Tauri shell later; Electron is out of scope
Status: accepted (2026-12-07). Narrows ADR-001 and ADR-002.
Context: Keeping Electron keeps Chromium and a Node runtime in the app after the server is Rust. Its shell (`apps/desktop`, ~51k lines) mostly serves features dropped in ADR-015. The web UI calls `window.desktopBridge` almost always as `desktopBridge?.…`, so it already runs with no bridge, as it does in a browser.
Decision: Until the Rust server runs without the original, the client is the web UI in a browser. After that, a thin Tauri shell starts the Rust server and loads the web UI with no bridge; bridge methods (likely `pickFolder`, `openExternal`, context menu, notifications) are added one at a time when missed.
Consequences: The Electron desktop app is not a target. Desktop-mode launch details (bootstrap fd, ADR-014) only need to match what the Tauri shell sends. Serving the built web UI from the Rust server is in scope.

## ADR-017: Auth routes unit: local set, proven on desktop-mode cases
Status: accepted (2026-12-07)
Context: The auth group has 11 routes. Two (connect-devices approve/revoke) serve T3 Connect, dropped in ADR-015. `/oauth/token` (DPoP exchange) serves mobile and remote clients. Desktop-mode session cookies are named after the listening port (`t3_session_<port>`), and the original listens on a port of its own behind the front door.
Decision: The unit ports `GET /api/auth/session`, `POST /api/auth/browser-session`, `/api/auth/websocket-ticket` (and `/:use`), `/pairing-token`, `/pairing-links/revoke`, `/clients/revoke`, `/clients/revoke-others`. Connect-device routes are dropped; `/oauth/token` and MCP OAuth stay in the original for now. The Rust code shares the original's state folder (SQLite `auth_*` tables, the signing secret) so either side accepts the other's sessions. Front door: `--desktop <state folder>` starts the original in desktop mode, `--port <n>` sets its own port, and the session cookie is renamed between the two ports in `Cookie`/`Set-Cookie` (and in the `/api/auth/session` body until that route is Rust). The rename goes at the lift.
Consequences: The logged-in set replays through the front door: `app replay rust/authed --build "<t3> --desktop <abs fixture-home> --port 47831" --port 47831`. It records success paths (login, tickets, pairing, self-revoke) with tokens, ids, trace ids and cookie expiry as wildcards. Because those are wildcards, the read path was also checked live: tickets Rust signs open the original's `/ws`, and the web-mode cookie name (port + sha256 of the state folder) matches the original's. Until the error paths are ported, Rust answers only a request it reproduces exactly (no credential, or a live browser-session cookie with no Authorization or Origin header) and sends the rest to the original.

## ADR-018: Auth write routes move with the session store and `/ws`
Status: accepted (2026-12-07). Narrows ADR-017.
Context: The original keeps auth state in memory: seeded bootstrap grants (PairingGrantStore), connected sessions, and change PubSubs (SessionStore). A revoke publishes `clientRemoved`, which closes that session's live `/ws` sockets (`awaitInvalidation`). A Rust write to the shared SQLite file would skip that, so a revoked client would stay connected until its session expired.
Decision: `browser-session`, `pairing-token`, `pairing-links/revoke`, `clients/revoke` and `clients/revoke-others` stay in the original. They move to Rust together with SessionStore, PairingGrantStore and the `/ws` server, once WebSocket RPC is recorded (MAP Next 2).
Consequences: The auth unit stays at "read path done" until then. The next work is the WS recorder.

## ADR-019: WebSocket cases: isolated provider home, accepted cookie-name difference
Status: accepted (2026-12-07)
Context: Config RPCs report provider status. The original read the user's real Codex sign-in (Codex finds the profile folder through Windows, not `USERPROFILE`), so cases held an account email and live usage numbers, and changed between runs. The raw `/ws` tunnel passes `auth.sessionCookieName` through with the original's own port.
Decision: The desktop launcher sets `HOME`, `USERPROFILE`, `CODEX_HOME` and `CLAUDE_CONFIG_DIR` to an empty folder inside the run's state folder. The front door uses the same launcher. The cookie-name difference is accepted by the user (no client reads it) and listed per case in `authed/ws/known-diffs.jsonl`; replay reports it as a weaker pass and fails once it no longer differs.
Consequences: Cases record a machine with no provider sign-ins; signed-in provider behavior needs its own fake fixture later. The known differences go at the lift, when Rust listens on its own port. Paths to installed provider CLIs (e.g. `~/.local/bin/claude.exe`) still appear in cases: machine detail, not account data.

## ADR-020: The port lives in its own public repository
Status: accepted (2026-12-07). Supersedes ADR-012.
Decision: `rust/` is its own git repository, pushed to https://github.com/ItzTan2344/t3-rust-rewrite and cloned into a T3 Code checkout at `rust/`. Nothing goes upstream. The login fixture (`authed/fixture-home/`, `authed/session-cookie.txt`) stays on each machine and is gitignored. Files are stored byte for byte (`.gitattributes`), since the gate hashes recorded cases.
Consequences: The T3 Code checkout ignores `rust/` (`.git/info/exclude`). A fresh clone mints its own fixture and re-records the logged-in sets before replaying them.

## ADR-021: Share JS compatibility and Effect Schema codecs

Status: accepted (2026-12-07).

Wave-1 crates share JS coercion, whitespace and bridge markers via `codec-rs::js`. The binary and JSON bridges use the same marker encoders. JS scalar coercion to Rust text replaces unpaired surrogates with U+FFFD, while marker encoding preserves the original UTF-16 units.

The contracts port uses `codec-rs::schema` for field presence, forward compatibility, numbers, text transformations, UTC dates and defects. Use serde field defaults and unknown-key stripping, validated newtypes for branded values, and tagged enums for tagged errors. Keep `IsoDateTime` as a string. The Effect number strings belong to the contracts JSON wire and the `$num` marker belongs to the bridge.

UTC dates encode as ISO strings with millisecond precision and decode ISO, common numeric and named-month formats. V8's other legacy date forms are outside the codec's verified coverage. Contract-specific error text and the RPC envelope still need verification with their callers.
## ADR-022: Rust holds `/ws` and routes RPC frames
Status: accepted (2026-12-07). Supersedes the raw `/ws` tunnel and the known differences of ADR-019.
Context: Auth write routes need Rust to own the WebSocket (ADR-018), and the ported RPC methods need somewhere to answer. A raw byte tunnel cannot do either.
Decision: `app/src/rpc.rs` takes the client's `/ws` upgrade only after the original has accepted the same handshake on a WebSocket Rust opens to it, so the original still decides who connects and its refusals (426, 401) pass through unchanged. Each message is read as `RpcSerialization.json` frames: requests for ported methods are answered in Rust, the rest go to the original, and the original's frames come back with the session cookie name renamed. Ported so far: `server.probe`, `preview.reportProfiles` (a dropped feature, ADR-015, ignored as the original does) and `subscribeDeviceState` (also dropped: by the user's choice, one empty, disabled snapshot with no hosts and no support flags, then nothing until the client interrupts; listed in `authed/ws/known-diffs.jsonl`). Since 2026-12-07 also `orchestration.getThreadTitles` and `orchestration.getWorktreeThreadIds` (ids only: the original also decodes each matching row into a thread shell, which Rust skips until the shell is ported). Methods that need a scope are answered only on a socket opened with a `wsTicket` Rust can read: Rust verifies the ticket's signature and takes the scopes from its `auth_sessions` row, as the original does at the upgrade; sockets opened by cookie, bearer or DPoP send those methods to the original. A payload Rust would have to decode (padded or blank ids, wrong types) also goes to the original, so its decode errors stay its own. Kill switch: `RUST_ANYTHING_UNIT_WS=original`. WebSocket cases carry no machine user or host name and no workspace path: the recorder maps them to `<user>`, `<host>`, `<workspace>`.
Consequences: The cookie-name known differences are gone; the device snapshot is the one accepted difference. Rust can now close a client's socket itself, which the session store and revocation port needs. Stream methods (shell, thread, server config) still come from the original; porting them needs the projection store read in Rust.

## ADR-023: Port repository identity, one unit per forge
Status: accepted (2026-12-07).
Context: `orchestration.getArchivedShellSnapshot` fills each project's `repositoryIdentity` from an in-memory cache that a background git lookup fills (`RepositoryIdentityResolver`), so Rust cannot read it from SQLite. The registry calls the resolver makes are methods on a registry object, and gate counts only the files of the bridged unit's own package, so one unit over the registry could not show where the forge rules come from.
Decision: Rust resolves the identity itself, running git and `ssh -G` on every archived read, with no cache, as an original whose cache is already warm would answer. Remotes whose forge is `unknown` go to the original, because its `refine` step reads self-hosted forge settings and may run a host CLI. Each forge's remote rules are their own unit (`forge-<host>-rs`, through a scaffold `src/shared/remoteEntry.ts` in the forge's package), and the registry composition is `remoteidentity-rs` (through `packages/source-control-definitions/src/remoteIdentityEntry.ts`); delete the entry files at cut-over. The logic lives in the plain library `remote-url` (URL helpers, `parseGitRemoteHost`, `forge::*`), which the unit crates re-export, since one napi crate cannot link another.
Consequences: Rust can answer the archived snapshot for projects with no repository or with a recognised forge. An original read on a cold cache answers `null` where Rust answers the identity.

## ADR-024: Interpret the orchestration payload schemas from their AST
Status: accepted (2026-12-08). Narrows ADR-021 for orchestration V2 records.
Context: `orchestration.getThreadProjection` decodes and re-encodes sixteen record types (about 1,300 schema nodes), with trims, defaults, catches, legacy shapes and forward-compatible unions. Hand-written serde structs per ADR-021 would be a second copy that drifts from the contracts.
Decision: `scripts/gen-schemas.mjs` walks the contracts' own Effect Schema ASTs and writes `app/schemas/orchestration_v2.json`; `app/src/schema.rs` interprets it (decode, encode, union order, unknown-key stripping, checks, named transforms). What the description cannot name exactly is `opaque`: a refinement it cannot read becomes an opaque check, reached only once the structure has decoded, and anything opaque sends the request to the original. Proof: `scripts/check-schemas.mjs` (Arbitrary samples, mutations and legacy shapes) and `scripts/check-thread-projection.mjs` (the original's `getThreadSnapshotWindow` → wire → bounded projection on a copy of the live database, plus a copy with request cards pending). Regenerate the description when the contracts change.
Consequences: Contract changes reach Rust by rerunning the generator, not by editing structs. Records with HTML render or MCP app output (ADR-015), the refinements the description cannot read, and stored message ties that need `localeCompare` still go to the original.

## ADR-025: Rust owns auth access state, starting with subscribeAuthAccess
Status: accepted (2026-12-08). Carries out ADR-018 in two slices; the user chose to move all of the auth state together.
Context: subscribeAuthAccess's first snapshot reads SQLite, but its `connected` flags and live events come from the original's memory (SessionStore's connected map and change PubSubs, PairingGrantStore's PubSub), and those fire only on writes the original makes.
Decision: Slice 1 (done): Rust counts connected sessions from the sockets it holds. It identifies each accepted socket by the signature of its ticket or session token (the original has already done the other checks). Rust serves subscribeAuthAccess on ticket sockets with `access:read`. A socket opening or closing, and any non-GET request through the front door to `/api/auth/*` or `/oauth/*`, reads the state right then, before that response goes back. Each Rust stream diffs the state against what it last sent and sends the original's events: `clientUpserted` and `clientRemoved` for socket changes whatever changed, upserts and removals for writes, nothing for rows that only expired, and a full snapshot when trusted devices change. Slice 2a (done): Rust answers `pairing-links/revoke` and `clients/revoke` on their success path (a browser session cookie with `access:write` and a plain JSON body). It writes SQLite, publishes the change, and closes the revoked session's sockets with 1000, as `awaitInvalidation` does. Errors, other credentials and T3 Connect device keys stay the original's. Slice 2b (done, amended 2026-12-08 by the user's choice): Rust answers `clients/revoke-others` on the same success path (unspent links, other T3 Connect devices, then every other session; sockets closed). The original holds a lock and a counter in memory so that a sign-in already in flight cannot outlive "revoke all others". Issuance stays the original's, because desktop bootstrap tokens and seeded grants live only in its memory. Instead Rust proxies every `browser-session` and `/oauth/token` request while holding one lock that revoke-others also takes, so a revoke waits for a sign-in in flight and then revokes its session too. The one difference comes only in that race: the original answers such a sign-in 401, and through Rust it gets a 200 with a token that is revoked at once.
Consequences: The diff covers writes the original keeps (MCP OAuth, startup pairing before any client). Two writes from different clients that land between reads merge into one diff. A socket whose credential Rust cannot read (encoded value, legacy or dev cookie) sends new subscriptions to the original until restart. Proof: `auth-access-live`, a scripted WS case that subscribes, opens and closes sockets, creates and revokes links, signs in, revokes clients and revokes the others. It matches the original event for event and is proven by mutation.

## ADR-026: Rust serves subscribeShell, polling the event log for its live tail
Status: accepted (2026-12-08). Both choices made by the user.
Context: subscribeShell's snapshot reads SQLite, but its live tail comes from the original's in-memory PubSub of committed events, and project repository identities come from its in-memory enrichment cache, which can be cold.
Decision: Slice 1 (done): Rust answers a fresh subscription (no `afterSequence`, only boolean options) on ticket sockets with `orchestration:read` (`app/src/shell_stream.rs`). It reads every active shell, the projects and the remote-task parents in one transaction and applies the `omitIdleSubagents` and `omitOlderSettled` trims. Then it sends the snapshot and the marked identity snapshot, the `synchronized` marker after the first Ack, and then live deltas. For the live tail, Rust polls `orchestration_events` after its cursor every 50 ms, the original's batching window. It filters subagent transcript events as the original does, coalesces per aggregate, rebuilds each shell, skips unchanged shells for 5 s, and sends one chunk per Ack. Rust resolves every repository identity before the first snapshot and lists every root as resolved, so no enrichment refresh follows. Resumes (`afterSequence`, `httpSnapshotFallback`, `knownProjectIdentities`) stay the original's.
Consequences: `repo-shell` differs where the original's cache was cold: Rust sends the identity in the first snapshot (3 lines in `authed/ws/known-diffs.jsonl`). Live items can reach the client up to 50 ms later than from the original. A batch Rust cannot read is skipped instead of ending the stream with an error. Unknown event types cause a shell refetch instead of a decode failure. `shell-live` (scenario case) matches the original item for item and is proven by mutation. Its sequence numbers are checked only by kind, because the original numbers other events in the same log and their count varies between runs.

## ADR-028: Rust serves fresh subscribeThread with the bounded snapshot
Status: accepted (2026-12-10). Extends ADR-027 (slice 2), as MAP Next ordered it.
Context: A subscribe without a cursor, or with one the original would not replay, gets a snapshot first. With `acceptBoundedSnapshot` (every client that can load history, and the web client always sends `acceptDeferredWork`, `acceptCompactTurnItems`, `acceptCompactIds` and `acceptDedupedBodies` with it) that is getThreadSnapshotWindow with the user-turn limit and work deferral, buildBoundedThreadStreamSnapshot, then the RPC's JSON codec. Without it the original reads the whole thread.
Decision: `app/src/thread_window.rs` holds retainedWindowRows as the original writes it (turn anchors, the deferred tail, folded work groups with their `deferredWork` cursor, the inherited row count of a filled fork page); `thread_projection.rs` adds the fork paths for the user-turn limit, the history cursor fields, dedupeSnapshotBodies, omitLocalVisibleTurnItems (its object-identity check is a thread-and-item-id check, since the wire projection and dedupe keep one object per id) and the id table. The live tail starts at the snapshot sequence with a deduper that has seen the snapshot's records. A whole-thread snapshot still goes to the original. The RPC encodes with `Schema.toCodecJson`, which sends an `optional` key set to `undefined` as `null`: the wire projection's subagent `progress` and a folded todo list's `explanation`. Rust now sends those nulls, in getThreadProjection and replayed events too; the oracle encodes as the RPC does.
Consequences: Proof: `check-thread-projection.mjs` compares getThreadProjection and two snapshot variants (the web client's flags, and bounded alone) on every thread of a live-database copy and a pending-cards copy, byte for byte: 1668/1668. Turning deferral off fails 12, a user-turn boundary off by one fails 24. `thread-fresh` (scenario case: a source with two replay turns, a run fork with ten, fresh subscribes with and without the client's flags, a stale cursor, a whole-thread snapshot, a missing thread, and a live rename) matches the original; an inherited row count off by one fails it, so Rust answers through the filled-fork-page path. History cursors in cases are decoded so their snapshot sequence can be a wildcard. Unproven: a work group of exactly 150 or 151 rows (no such group in the data), and the fork page that ends before any user turn (77+ local rows with none); both follow the original's code line for line.

## ADR-027: Rust serves subscribeThread resumes; viewed-first batching is lost for them
Status: accepted (2026-12-10). Both choices made by the user.
Context: The web client mostly subscribes to a thread with `afterSequence` (after its HTTP snapshot). The original then replays the thread's events after the cursor, sends the marker and follows live events from its in-memory PubSub. While a subscription is open, ThreadViewers counts the thread as viewed, and ProviderCommitBatch commits a viewed thread's provider writes first when several provider streams are queued. A fresh subscription needs the bounded snapshot window (`userTurnLimit`, `deferWork`), which Rust has not ported.
Decision: Slice 1: Rust answers a subscribe that has `afterSequence` when the original would replay (`app/src/thread_stream.rs`). From one transaction it checks the cursor against the thread's high-water and the prune point, the replay limits (128 events, 1 MiB stored and encoded), a pending V1 import, and a recreated thread whose shell exists. It replays from the last deletion, coalesces as the original does, applies `acceptDedupedBodies`, sends the marker and then a live tail polled every 50 ms (as ADR-026). Every other subscribe goes to the original, decided before Rust answers. Events decode through the stored-event schema (new `domainEvent` root, 14,868/14,868 in `check-schemas.mjs`). The deduped-body markers, which only the wire schema has, are put back where it puts them. The original's thread viewer count does not see Rust's subscribers.
Consequences: Under concurrent provider streams, a thread open only through Rust is no longer committed first. A live row Rust cannot decode ends the stream with the original's error type, without its cause; the client resumes from its cursor, and that resume goes to the original. Live items can arrive up to 50 ms later, and live coalescing is per poll, not per 50 ms window. Which chunks of a streamed message get committed is timing even on the original, so `thread-resume` (scenario case) leaves `streaming: true` updates out. It matches the original and is proven by three mutations (dedupe, deletion slice, live tail).

## ADR-029: Rust rebuilds the lifecycle events of a desktop-mode original
Status: accepted (2026-12-11). Direction chosen by the user (of the three streams left: lifecycle, project clones, server config).
Context: subscribeServerLifecycle replays the events the original's startup published into an in-memory snapshot: `welcome` (environment descriptor, cwd, project name, auto-bootstrap targets), `ready` (time, descriptor, update outcome) and, when V1 threads wait for import, `legacyThreadMigration` (`running`, later `complete` from a forked import). The other two streams need services moved first: the clone tracker's finished clone writes the original's enrichment cache and git status, and server config reads the provider registry, settings and keybindings watchers.
Decision: `app/src/lifecycle.rs` rebuilds `welcome` and `ready` once, when the front door's readiness probe answers. The original holds every HTTP request, `/ws` included, behind `awaitCommandReady` and publishes `ready` right after it, so both events are out by then; `ready.at` is the time Rust saw the probe answer. The descriptor is ServerEnvironment.make's: environment id from its file, label (override, macOS/Linux friendly name, hostname with WSL suffix, cwd), platform and machine kind, the highest recorded migration (the build head once startup migrated), the capability set, and `agentActivityPublishing` from the secret files. It encodes through the contract (new `serverLifecycleEvent` root in `gen-schemas.mjs`; `platform.machine` goes back in by hand, since ForwardCompatibleOptional is opaque to the description). Rust answers only for `--desktop` with no extra flags and no `T3CODE_MODE`, `T3CODE_AUTO_BOOTSTRAP_PROJECT_FROM_CWD` or `VITE_DEV_SERVER_URL`: there self-update is `desktop-managed`, there is no installation, update outcome or bootstrap target. A startup that had V1 imports pending (rows still pending or written since the original was spawned, or V1 threads with no V2 creation) stays with the original, as do sockets without `orchestration:read` on a readable ticket.
Consequences: `ready.at` is a few milliseconds later than the original's. Web-mode starts (auto-bootstrap, `serverInstallation`) stay with the original until the CLI and startup move. `serverVersion` is a constant checked against `apps/server/package.json` by a test. The same descriptor will serve `/.well-known/t3/environment` and `/api/environment` once `agentActivityPublishing` is read per request there. Proof: `connect-server-lifecycle` matches the original; a ready sequence off by one fails it.

## ADR-030: Product analytics and feedback uploads are dropped
Status: accepted (2026-12-11). Extends ADR-015.
Context: The user does not want themselves or others tracked; cut a feature unless another feature needs it. The original sends product analytics to `ingest.t3.codes` by default (off only on CI, with `DO_NOT_TRACK`, or `T3CODE_TELEMETRY_ENABLED=false`), and the port's launchers set none of these, so port runs were reporting.
Decision: Dropped as in ADR-015 (no port, no proxy): `telemetry/` product analytics (AnalyticsService and every event it records), `agent.feedback` and `agentFeedback.*` (FeedbackService, sent to T3), and `provider.uploadFeedback` (Codex feedback to OpenAI). Nothing else reads them. OTLP tracing and host pressure were kept here, then dropped by ADR-031. Every launch of the original (`serve-original*.mjs`, the front door's spawn) sets `DO_NOT_TRACK=1`.
Consequences: Analytics calls in ported code become nothing. The descriptor still reports `agentFeedback: true` while it matches the original (as it does for other ADR-015 features); when the Rust server stops running the original, dropped-feature capabilities go false so clients hide them.

## ADR-031: Managed policy, milestones, MCP gateway, observability and resource telemetry are dropped
Status: accepted (2026-12-11). Extends ADR-015 and ADR-030.
Context: Reviewed what is left for one person running T3 locally; the user chose to cut these five, and wants to discuss more cuts.
Decision: Dropped as in ADR-015 (no port, no proxy):
- `policy/` managed policy: the Rust server behaves as a machine with no policy file (nothing managed, nothing denied).
- `milestones/` and its MCP event types: a feed for outside MCP clients and webhooks; the web client does not read it.
- The MCP gateway (Labs: `McpGateway*`, `/mcp/up/<name>`). The MCP server agents use for T3's own tools stays.
- `observability/` beyond plain logging: OTLP export, `/api/traces` and `server.checkOtlpEndpoint`, browser trace collection, heap snapshots, event-loop and defect monitors.
- `resourceTelemetry/` (host pressure, per-agent resource history, the native monitor binary, the desktop receiver).
Consequences: Fields of kept responses that describe these (config, settings, capability flags such as `hostPressure`, `otlpEndpointCheck`) stay as the original sends them while the original runs behind the front door (ADR-004); when it stops, they answer as no policy, no endpoint, and capability false. Recorded cases that exercise only these (`traces-unauth`, the `/api/traces` traps) are waived then, not ported.

## ADR-032: Source control is Git and GitHub only
Status: accepted (2026-12-11). Extends ADR-015.
Context: The user uses only Git and GitHub. `vcs/` already has only the Git driver; issue trackers were dropped by ADR-015 (GitHub issues restored by ADR-033).
Decision: The forge drivers other than GitHub are dropped as in ADR-015 (no port, no proxy): `source-control-gitlab`, `-azure-devops`, `-forgejo`, `-bitbucket`, `-tanstack-source`, `-gitcafe`, `-cursor-origin` (CLIs, sign-in, pull request providers, issue trackers; about 37,600 lines). `source-control-core`, `source-control-github` and the Git driver stay. The remote recognition already ported for those hosts (`remote-url/src/forge/*`, the `forge-*-rs` units) stays as it is, frozen: it is small, gated, and removing it would only mean re-recording the remote and repository identity gates.
Consequences: A non-GitHub remote still gets its provider label in repository identity, but no sign-in, pull requests or issue features. Settings and sign-in lists offer GitHub only once the original no longer runs behind the front door.

## ADR-033: GitHub issues are kept
Status: accepted (2026-12-11). Amends ADR-015 and ADR-032.
Context: The user uses GitHub issues (the issues tab). ADR-015 had dropped all of `issue/`.
Decision: In scope again: `apps/server/src/issue/` (IssueService, IssueTrackerConnections, IssueTrackerHostLive, IssueTrackerRegistry, linkedThreads, `persistence/IssueTrackerBindings.ts`) with only the GitHub tracker (`source-control-github` `GitHubIssueTracker.ts`, `gitHubIssueJson.ts`, `gitHubIssueTemplates.ts`, `issues.graphql`). Still dropped: `issue-tracker-jira`, `issue-tracker-linear`, and every other forge's issue tracker (ADR-032).
Consequences: The registry has GitHub as its only tracker. Issue RPCs, issue-linked threads and the `issues`, `issueLinkedThreads` and `issueTrackerAccounts` capabilities are ported like any kept feature.

## ADR-034: Thread snooze is dropped; auto-settle stays
Status: accepted (2026-12-11). Extends ADR-015.
Context: The user does not snooze threads. Auto-settle (threads idle `sidebarAutoSettleAfterDays`, default 7, leave the active sidebar; settle on merge) is on by default; told so, the user kept it.
Decision: Dropped (no port, no proxy): the snooze and unsnooze commands, the thread MCP toolkit's snooze tool, and usage-limit recovery's `snooze` option (UsageLimitRecoveryWorker). Kept: manual settle, auto-settle and its settings (ThreadSettlementService, settle on merge, keep pull requests, the per-thread opt-out). The read path stays: `snoozed_until`/`snoozed_at` columns, `thread.snoozed`/`thread.unsnoozed` events in stored history, `snoozedUntil` on the wire, and the time-based checks already ported (`shell_stream.rs`), so threads snoozed before the switch reappear when their time passes.
Consequences: A thread that hits a usage limit stays in place with its limit card instead of hiding until the reset. `threadSnooze` goes false once the original no longer runs behind the front door.

## ADR-035: A work-view history page with a missing entry answers 400 after cut-over
Status: accepted (2026-12-12).
Context: `GET /api/orchestration/threads/:id/history?view=work` without a `throughEntryId`, or with one not in the thread before the cursor, answers 500 `orchestration_thread_history_failed` on the original. `selectDeferredWorkPage` throws `InvalidThreadHistoryCursorError`, but inside the `Effect.try` in ProjectionStore's history read, so it reaches `http.ts` wrapped in `ProjectionStoreReadError` and misses the 400 `invalid_history_cursor` mapping. Clients always send the entry with the work view, so only a stale or bad entry id hits it.
Decision: The original stays unpatched: it is the pinned oracle (`v0.1.14`) every case is recorded from. While it runs behind the front door, Rust answers this request exactly as the original does (500). At cut-over Rust answers 400 `invalid_history_cursor`, the answer every other bad cursor already gets, so clients handle it.
Consequences: `authed-claude-history-work` records the 500 until cut-over, then it and any other case that sends a work view with a missing entry are waived. Reporting the bug upstream is the user's call.

## ADR-036: `--host`, `--lan` and the auth policy move with the cut-over
Status: accepted (2026-12-12).
Context: The original's `--host` and `--lan` set more than the bind address: `isRemoteReachableHost` picks the environment auth policy (`auth/EnvironmentAuthPolicy.ts`) and `DirectEndpoints.ts` builds the advertised endpoints from the host (`--lan` means `0.0.0.0`). Binding only the front door would leave the original on its loopback policy. Passing the flags to the original would bind a public interface on its internal port and bypass the front door.
Decision: The original stays unpatched and on loopback behind the front door, so the front door does not take `--host` or `--lan` yet. At cut-over Rust binds the requested host and owns the policy and endpoint rules, and the cases for both are recorded against the original then (a non-loopback start, run by hand, with the policy and descriptor compared).
Consequences: Until cut-over the front door is loopback only (MAP Next 4). `--base-dir` and `--bootstrap-fd` are not affected by this ADR.

## ADR-037: `--base-dir` is refused behind the front door
Status: accepted (2026-12-12).
Context: The front door runs the original on a fresh temporary state folder (ADR-002, ADR-004) shared with Rust units. A real `--base-dir` would put a live database under the original and the shared Rust reads, and replays depend on a reproducible folder.
Decision: The front door exits with status 2 and an explanatory message on `--base-dir` (either spelling). `--desktop <fixture folder>` starts from a copy instead. Real state folders are used only after cut-over, when Rust owns the database.
Consequences: MAP Next 4 lists `--base-dir` as refused, not pending.

## ADR-038: `--bootstrap-fd` is refused behind the front door
Status: accepted (2026-12-12). Same shape as ADR-037.
Context: A real bootstrap envelope carries the desktop token, `t3Home`, `host` and Tailscale settings. Forwarding it would put a real secret on disk or a pipe, conflict with ADR-002 (temp state folder) and ADR-036 (loopback only), and need Rust auth to use the real token, which still lives in the original (ADR-018). Recordings depend on the launcher's fixed throwaway token.
Decision: The front door exits with status 2 and a message on `--bootstrap-fd` (either spelling). `--desktop <fixture folder>` stays the way to start in desktop mode. The real envelope is read at cut-over, when Rust owns auth.
Consequences: MAP Next 4 lists `--bootstrap-fd` as refused. `PairingGrantStore` seeding and `DesktopLocalEnvironmentAuth` (Next 6) still move with auth.

## ADR-039: Project clones and server config stay with the original until command dispatch and providers move
Status: accepted (2026-12-12).
Context: `ProjectCloneTracker` is small, but its hooks dispatch `project.create` and `project.update` through `projectService` (event-sourced writes to `statev2.sqlite`), invalidate the original's in-memory `projectEnrichment` cache, and are read by `ThreadLaunchService.rejectCommandsDuringClone`, `ProjectMutation.discard` and the MCP project toolkit. Rust has no command dispatch, so a Rust tracker would diverge from the original's. `subscribeServerConfig` merges the provider registry, usage limits, settings and keybindings watchers, editors and direct endpoints (ADR-036).
Decision: `subscribeProjectClones`, `projectClone*` and `subscribeServerConfig` stay with the original behind the front door. Clones move after the orchestration command path; config moves after the provider registry and settings services.
Consequences: Both are cut-over work, not pending slices.

## ADR-040: The original is the only orchestration writer until cut-over
Status: accepted (2026-12-12). Extends ADR-018 and ADR-039.
Context: Event sequence numbers come from SQLite inside the commit transaction, so a second writer would not collide on numbering. But after commit `EventSink` publishes to in-memory PubSubs (live events, per-type hubs, run outcomes) behind a publish lane, and the reactors and workers (pull request sync, delegated tasks, provider recovery, effect outbox) run in the original and learn of events only that way. An event committed by Rust would be seen by Rust's polling streams and missed by the original's own subscribers. A lock (as in ADR-025) does not fix missed notifications.
Decision: No dual writers. Commands, project commands, the auth write routes beyond ADR-025 and clone tracking go to the original. Rust may decode and validate a command with the `command` schema root, but the original executes and commits it. The whole orchestration write path (commands, reactors, workers, provider sessions, checkpoints) moves together at cut-over.
Consequences: Port work before cut-over is read-side RPCs and services with no shared write state (settings, keybindings; the provider registry once ADR-019's sign-in isolation allows it). MAP no longer lists project commands as a next slice.

## ADR-041: `server.getSettings` waits for the provider registry and the config stream
Status: accepted (2026-12-12). Extends ADR-039.
Context: The original rewrites `settings.json` at startup (migrations, normalization, idle compaction), so behind it the file is always canonical. A sound Rust read must still decode the file as `decodeSettingsFile` does (lenient JSON, the persisted schema, MCP snippet and `binaryPath` rewrites, managed-policy defaults, legacy provider, source-control and project-settings migrations that read SQLite and move secrets), then apply `normalizeProviderInstances`, `migrateProviderDisplayNames`, idle compaction, the text-generation provider fallback and client-dependent redaction. That is a large port for one request per client connect, and `subscribeServerConfig` stays with the original regardless.
Decision: `server.getSettings` stays with the original and is ported with `subscribeServerConfig`, the provider registry and the keybindings service. The `serverSettings` schema root (and the generator and interpreter work behind it) stays as groundwork.
Consequences: MAP lists the cut-over plan as the next work, since the ports left behind the front door are mostly done (ADR-039, ADR-040, this ADR).

## ADR-042: The Rust database layer starts from the pinned head schema, not the 130 migrations
Status: accepted (2026-12-12). Phase 1 of the cut-over plan.
Context: `persistence/Migrations` holds 130 applied migrations (143 files with helpers), many of them one-off repairs of data older builds wrote. A fresh database needs only the head schema, and an existing database at the pinned head needs nothing. Replaying history in Rust would be a second copy of code whose only job is to reach a state a snapshot already names.
Decision: `scripts/dump-schema.mjs` writes `app/schemas/statev2_head.json` (every schema object, the migration table and its 130 rows) from a database the original created. `app/src/persistence.rs` `open_writer` runs the original's pragmas in its order (`Sqlite.ts`, `research/sqlite.md` section 1), applies the snapshot to an empty file, and refuses (`NotAtHead`) a database whose newest migration is not 130. A database older than the pinned head is opened once by T3 v0.1.14 first. Proof: `scripts/check-persistence.mjs` compares a Rust-built database with two original-made ones (schema text of every object, migration ids and names, `auto_vacuum`, `user_version`, `application_id`) and proves the FTS5 trigram index usable; removing one index from the snapshot fails it.
Consequences: A migration added to the pinned source means regenerating the snapshot. The legacy `state.sqlite` import (`initializeV2Database`) and the stats cleanup are not ported yet; the stats cleanup is, the import is not.

## ADR-043: The Rust event log appends through the same schema root as the original
Status: accepted (2026-12-12). Phase 2 of the cut-over plan (`orchestration-v2` event store).
Context: `OrchestrationEventStore.appendAgentEvents` encodes a domain event with `OrchestrationV2DomainEventJson`, stores the payload and a metadata object, numbers `stream_version` per thread, derives the actor kind, and replaces a repeated subagent prompt by a reference to an earlier full-prompt row (`promptSequence`, a 4096-entry hint map).
Decision: `app/src/event_store.rs` ports `appendAgentEvents` on the `domainEvent` schema root (ADR-024): encode, then one INSERT per event in a transaction, with the prompt anchors and the hint map. Proof: `scripts/check-event-store.mjs` samples domain events (the subagent ones repeated under new ids), appends the same ones with the original and Rust to fresh databases, and compares every column of every row (the JSON columns as values, since Rust writes keys sorted and JS in insertion order); 218/218 rows match with 33 prompt anchors, and disabling the hint lookup fails it. Events the schema description cannot decode (2 of 220) are left out of both sides.
Slice 2 (same day): `appendProjectEvent` (the `projectEvent` root; the stored payload is the typed one, and `StoredProjectIcon` encodes as the identity, so that step cannot be told apart by a mutation), the application and thread reads with `restoredPayloadJson`, `latestAgentSequence`, `latestApplicationSequence`, `prunedThroughSequence`, `getAgentReplayStats` and `getReplayStats`. The same script now appends 263 events (45 project, 33 prompt anchors) and runs 21 queries on both: all match; an inclusive `after` bound fails it. The original's `INDEXED BY` planner hints are left out (speed, not results).
Consequences: The JSON text of `payload_json` differs in key order from the original's; readers parse it, so it does not matter, and it is the shortcut to revisit if a reader ever compares text. Pruning and live streams (`streamApplicationEvents`, `publishCommitted`) are not ported yet.
Slice 3 (same day): the command receipt repository (`insertIfAbsent`, `upsert`, `getByCommandId` on `orchestration_command_receipts`; the thread/project split in `CommandReceiptStore` is a filter on `aggregateKind` and waits for its caller). The same script runs 9 receipt operations (new, repeated, upserted over another kind, project, rejected with an error, miss) on both and compares the answers and the rows; making `insertIfAbsent` overwrite fails it. Left out: the original's schema validation of the receipt (callers pass typed values; `shortcut:` comment in the code). Pruning (`ProjectionMaintenance.pruneEventStore`) is not an event-store unit: it reads `thread-projections`, thread purge and legacy-import state, so it waits for the projection writers.

## ADR-044: The Rust projection writer applies domain events one family at a time
Status: accepted (2026-12-12). Phase 2 of the cut-over plan, after the event log (ADR-043).
Context: `ProjectionStore.apply` (10,753-line file) turns each committed domain event into upserts on 16 `orchestration_v2_projection_*` tables, with side effects (timeline cache, deferred thread touches, `pending_settle_scripts`). The event-log pruning and every read the Rust server still delegates depend on these rows.
Decision: `app/src/projection_writer.rs` ports `apply` by event family, each proven against the original. Slice 1 is the `thread.*` upserts (all types but `thread.pull-request-link-updated` and `thread.visit-recorded`, which first rewrite the stored thread): the row upsert from the encoded payload, the settle-script queue with its already-settled guard, and the fork-run id list. Anything else returns `Unsupported`, so the caller leaves it to the original. Proof: `scripts/check-projection-writer.mjs` (scaffold `projectionWriterOracle.ts`) applies sampled `thread.*` events with the original `ProjectionStore.apply` and with Rust, and compares the thread and settle tables after every event (121 events, 699 rows). Forced inputs: settlements with a worktree, forks of a run, and a settlement whose `settledAt` the row already shows while the queue holds another; dropping the guard or the fork update fails it.
Consequences: Rust decodes 121 of 314 sampled thread events (the rest hit schema nodes it cannot decode yet), so most arbitrary events never reach the writer; coverage grows with the schema port. The timeline-index cache and the deferred thread-touch batch are original-process state and are not ported: they matter only when Rust serves reads from its own writes. Next slices: runs, nodes, messages, turn items, then the rest.

Slice 2 (same day): the four `run.*` events. `run.created`/`run.updated` upsert the run row; its payload keeps, from the stored row, the recorded `output` and any of `delegatedCompletion`, `restartCancelledBackgroundWork`, `explicitQueue` the new payload lacks (a lifecycle write must not erase what another event recorded). `run.output-submitted` and `run.background-work-cancelled` change one payload field of the run of that thread only (a run id aimed at another thread changes nothing). Every event outside the `thread.*` family also sets the thread row's `updated_at` and payload `updatedAt` to the event's `occurredAt` (the original's per-event thread touch; its batch deferral is not ported). Proof: the same script, now over `thread.*` and `run.*` (635 events, 6,282 rows compared after each event); forced inputs: runs carrying the three optional fields followed by bare lifecycle writes, and field writes aimed at the wrong thread. Dropping any of the three keep paths, the output keep, the thread filter or the touch fails it.

Slice 3 (same day): `run-attempt.created`/`.updated` and `node.updated`, each a whole-row upsert (the attempt takes its thread from the event, the node from its payload). The original's provider-batch cache of node payloads (`nodeReads`) is process state and is not ported. The check now also compares the attempt and node tables (935 events, 23,048 rows); its support probe no longer hides a Rust write failure (an event Rust decodes but cannot write now fails the run if the original accepts it), which is what exposed the first surviving mutation (attempt thread taken from the payload). Dropping a column from either upsert, swapping the node's parent and root, or taking the attempt's thread from its payload fails it.
