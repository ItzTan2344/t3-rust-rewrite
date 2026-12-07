# Port map: T3 Code server to Rust

Goal: a standalone Rust `t3` server (HTTP + WebSocket) that the unchanged web, desktop and mobile clients use. Source pinned at `v0.1.14` (branch `port`).

Decisions: [DECISIONS.md](DECISIONS.md) — scope ADR-001, front door ADR-002, equivalence ADR-003, compatibility ADR-004, stack ADR-005, Effect ADR-006, checkpoints ADR-009.
Rules: [RULES.md](RULES.md). Measured state: `rust-anything map --write` -> `PORT_MAP.md`.

## Research (ADR-007)
| Topic | File | State |
|---|---|---|
| effect | research/effect.md | done: plain structs + tokio; serde needs custom codecs for Schema traps (NaN, Int, dates, optional keys) |
| sqlite | research/sqlite.md | done: rusqlite 0.43 bundled (SQLite 3.54.1 = Node 26.13.1); 1 writer + 4 readers, BEGIN IMMEDIATE; numbers bound as REAL |
| claude-agent-sdk | research/claude-agent-sdk.md | done: own tokio::process driver over stream-JSON; fixtures need a fake CLI |
| node-pty | research/node-pty.md | done: portable-pty 0.9; check ConPTY inherit-cursor hang on Windows first |

## Units
| Unit | Crate | State | Gate | Notes |
|---|---|---|---|---|
| packages/shared/src/imageDimensions.ts | imagedimensions-rs | done 2026-12-07 | pass, 296/296, 100% lines | scaffold; 0.08x speed across the napi bridge, so not enabled in TS; called natively once AssetAccess moves |
| packages/shared/src/semver.ts | semver-rs | done 2026-12-07 | pass, 1816/1816, 94% lines | localeCompare fallback via icu_collator en-US (matches Node's default collator) |
| packages/shared/src/AgentScope.ts | agentscope-rs | done 2026-12-07 | pass, 492/492, 95% lines | pure helpers only; Effect context refs move with callers (ADR-006). Linux/systemd launch, unused on Windows |
| packages/shared/src/gitPatchPath.ts | gitpatchpath-rs | done 2026-12-07 | pass, 504/504, 100% lines | |
| packages/shared/src/oauthScope.ts | oauthscope-rs | done 2026-12-07 | pass, 918/918, 100% lines | `OAuthScopeEncodingError` class stays TS until auth moves |
| packages/shared/src/cliArgs.ts | cliargs-rs | done 2026-12-07 | pass, 594/594, 100% lines | flags keep JS key order (index keys first, no `__proto__`) |
| packages/shared/src/changedFileKind.ts | changedfilekind-rs | done 2026-12-07 | pass, 662/662, 100% lines | classify/summarize declared by hand (bridge skipped the contracts type) |
| packages/shared/src/git.ts | gitremote-rs | done 2026-12-07 | pass, 1144/1144 | ADR-023; logic in the plain lib `remote-url` |
| packages/shared/src/cloneUrl.ts | cloneurl-rs | done 2026-12-07 | pass, 336/336 | ADR-023 |
| packages/shared/src/sourceControl.ts | sourcecontrolurl-rs | done 2026-12-07 | pass, 672/672 | ADR-023 |
| packages/source-control-definitions (registry, scaffold entry) | remoteidentity-rs | done 2026-12-07 | pass, 1727/1727 | ADR-023; recognition and repository keys across all forges |
| packages/source-control-<forge> (8 forges, scaffold entries) | forge-<forge>-rs | done 2026-12-07 | pass, 386 to 628 each | ADR-023; one unit per forge (literal cap) |
| apps/server/src/project/RepositoryIdentityResolver.ts | repoidentity-rs | done 2026-12-07 | pass, 384/384 | ADR-023; no cache; 155 scripted git/ssh worlds (`scripts/gen-repoidentity-worlds.mjs`) checked by identity and every command run |
| apps/server/src/auth (routes, ADR-017) | app/src/auth.rs | claimed 2026-12-07: read path done | replay 38/38 + 298/298; `cargo test` 2 | Rust answers session (no cookie / valid cookie) and websocket-ticket (+ /rpc, /media); errors, bearer, DPoP, Origin fall back. Write routes blocked: they share in-memory state with the original (ADR-018) |
| apps/server/src/ws.ts (`/ws`, ADR-022) | app/src/rpc.rs | claimed 2026-12-07: Rust holds the socket | WS 47/47 (1 accepted), HTTP 38/38 + 298/298; `cargo test` 17 | Rust answers `server.probe`, `preview.reportProfiles`, `subscribeDeviceState` (empty snapshot, 1 accepted difference), `orchestration.getThreadTitles`, `orchestration.getWorktreeThreadIds` (`app/src/projection.rs`), `orchestration.getArchivedShellSnapshot` (`app/src/project_shell.rs`, `app/src/repository_identity.rs`: identities resolved live by git, ADR-023; identities the original's `refine` may change go to the original), `orchestration.getThreadFamily` (`app/src/shell.rs`: the original's shell SQL, including inherited fork counts, archived sources and pending runtime request summaries; pending secret and link cards, provider and turn-item background work, thread waits, and explicit pull request watches use the original shell rules; open stats, title regeneration, limit recovery and tool overrides decode as the original does; implicit legacy pull request links and the dropped-feature fields `linkOrigin`, `delegatedFrom`, `workflowRun`, `handoff`, `issues` and `guestShare` (ADR-015) still go to the original) (ticket sockets with `orchestration:read`, from `statev2.sqlite`; plain reads proven by mutation; the archived-source fork and pending provider approval were verified on the native route); every other frame goes to the original over its own socket |
| packages/shared/src/String.ts | string-rs | done 2026-12-07 | pass, 901/901, 100% lines | Unicode tables generated from V8 (`scripts/gen-tables.mjs`, Unicode 17); regenerate when Node's Unicode changes |
| Shared JS and Effect Schema codecs (ADR-021) | codec-rs | done 2026-12-07 | pass, 5,887/5,887 across seven dependent gates; 4 codec tests | Rust library with JS bridge helpers and serde adapters for the contracts port |

Everything else in `analyze --whole-app` within ADR-001 scope: open.

## Front door (ADR-002) — 2026-12-07
- Original runs under Node 26.13.1 (Vite+ runtime, called by path) via `scripts/serve-original.mjs`: fresh temp base dir per start, never `~/.t3`.
- `app-cases/http/`: 330 cases (30 hand-written in `app-inputs/http.jsonl`, 300 traps), no outbound effects (ADR-013). Original replays 330/330.
- `app/`: axum front door, replays 330/330 at fallback rate 100%. Additions over the scaffold: WebSocket/Upgrade tunnel (`src/upgrade.rs`), loopback-only bind, Windows kill-on-close job so a killed front door never orphans the original.
- `authed/rust/app-cases/http/`: 38 logged-in cases (auth success paths added, ADR-017) (ADR-014), desktop mode, port 47831, from `authed/inputs.template.jsonl`. Original replays 38/38; front door 38/38 (fallback 86.8%) with `--desktop <abs fixture-home> --port 47831`. Session fixture expires 2027-01-06: re-run `scripts/mint-auth-fixture.mjs`, then re-record.
- Desktop launcher runs the original with an empty user home (`HOME`, `USERPROFILE`, `CODEX_HOME`, `CLAUDE_CONFIG_DIR` inside the state folder), so provider checks never read the user's real sign-ins (ADR-019).
- Run manually with `scripts/ws-probe.mjs`: unauthenticated `/ws` is refused identically direct and through the front door. Accepted 101 tested 2026-12-07: `/ws?orchestrationProtocol=2&wsTicket=<ticket>` opens through the tunnel with a Rust-signed ticket; a media ticket is refused on `/ws`.
- The front door makes the original's state folder (`%TEMP%/t3-front-<pid>-<port>`, passed as `T3_PORT_HOME`) and reads it for auth. It deletes the folder on a clean stop. A front door that is killed (as `app replay` does) leaves its folder until the next start, which removes folders whose `.front-door.lock` no longer has a live owner.

## Next
0. Auth write routes move with SessionStore, PairingGrantStore and `/ws` (ADR-018). So: Next 2 first.
1. Logged-in cases still missing valid inputs: `/api/orchestration/shell` and thread routes answer 400 to the bare requests (need their query parameters and real thread ids); POST `/api/connect/relay-config`.
2. WebSocket RPC: recorder `scripts/ws-record.mjs`, cases in `authed/ws/` (47). Run from the repo root: `node rust/scripts/ws-record.mjs record|replay rust/authed/ws -- <server command>`. It waits for provider checks to settle, Acks stream chunks, interrupts after N, drops chunks in flight after the interrupt, and drops the online-lookup fields `versionAdvisory`/`latestVersionStatus` (ADR-013). Covers what the web client sends on connect (captured from the real UI, 2026-12-07): subscribeServerConfig, orchestration.subscribeShell, subscribeServerLifecycle, subscribeProjectClones, subscribeAuthAccess, server.reportClientActivity, plus subscribeDeviceState and preview.reportProfiles (dropped features, ADR-015: Rust answers both, ADR-022). `server.refreshProviders` is left out: it probes live provider accounts. Orchestration cases (11) create a project in a fresh `{{WORKSPACE}}` folder and a thread, then read them (shell, projection, titles, family, archived, worktree ids, search, subscribeThread). Original 27/27 stable; front door 27/27 with 1 accepted difference, the empty device snapshot (ADR-022). Run cases (10, `run-*`): the recorder copies T3's free dev ACP agent (`apps/server/scripts/dev-replay-agent.ts`, showcase transcript) beside the workspace, registers it as provider `replay-ws`, and plays one real turn (thoughts, plan, tool calls, permission, messages) before reading it every way and archiving it. Step durations and, after the turn, event sequence numbers are timing, so those cases record them as `<duration>`/`<seq>` (`any_sequence`): Rust's sequence numbers there are checked only by kind. Stable across four recordings. Shell schema port started in `app/src/orchestration_schema.rs`: plain stored thread fields decode through the shared Effect Schema adapters, presented runs use the original run-status rules, and failed error items supply terminal and blocking usage-limit summaries. Two additional cases fork the archived replay thread and read its family. The active fork has 10 visible items (9 inherited and the fork marker), and the archived source stays out of the response. Three cases start a replay thread in approval-required mode and read its family while an edit waits for approval. Rust returns the same blocking file-change request as the original. Next (order chosen by the user, 2026-12-07): waiting secret and link cards are implemented, with three seeded WebSocket responses matching the original. Provider tasks, turn-item background work, thread waits and explicit pull request watches are implemented. Five seeded WebSocket responses match the original, including settled and rolled-back runs. The remaining in-scope nested fields are implemented, checked against the contracts in Node (23 cases, pinned in `shell.rs`). getArchivedShellSnapshot is answered by Rust (proven by mutation on its three cases); `repo-*` cases add a fresh GitHub checkout (`{{REPO}}`) whose identity the original reads from a warm cache. Next: searchThreads and getThreadProjection against the `run-*` cases. Finally, move subscribeAuthAccess with the session store (unblocks Next 0).
3. Startup outbound-call cases (ADR-013).
4. Front door: `--desktop`/`--port` done (ADR-017). Still to pass: `--host`, `--lan`, `--base-dir`, `--bootstrap-fd`.
5. Port `packages/contracts` using the shared Schema adapters in `codec-rs` (ADR-021).
6. `desktopBootstrapToken.ts`: Effect functions, ported with auth (needed by the Tauri shell, ADR-016).

## Out of scope
UI apps (web, mobile, mobile-nitro, marketing), desktop Electron shell (replaced later by a thin Tauri shell, ADR-016), `client-runtime` (ADR-001). Dropped (ADR-015): cloud/relay/peer/guest, device/preview/htmlRender/mcpApps, workflows/speech/scheduledTasks/triage/issue/desktopUpdate, and providers other than Claude Code, Codex, OpenCode, Antigravity.
