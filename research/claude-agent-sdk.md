# Research: porting T3's use of `@anthropic-ai/claude-agent-sdk` to Rust

Status: research note for ADR-007. Written 2026-12-07 against T3 tag `v0.1.14`.

Citation keys used throughout:

- **[T3 path:line]**: a file under `D:\t3_rust\t3code\apps\server` (or the repo root, where stated).
- **[SDK file]**: the npm tarball `@anthropic-ai/claude-agent-sdk@0.3.321` (the version pinned in `apps/server/package.json:37` and `pnpm-lock.yaml:3109`), downloaded from `https://registry.npmjs.org/@anthropic-ai/claude-agent-sdk/-/claude-agent-sdk-0.3.321.tgz`. The SDK is **not** installed under the repo's `node_modules`, so every SDK claim here comes from that tarball: `sdk.mjs` (a 1.38 MB minified bundle, quoted by its literal strings), `sdk.d.ts`, `README.md`, `manifest.json` and `package.json`.
- **[Doc: name]**: Anthropic documentation, fetched 2026-12-07:
  - [Doc: CLI ref] https://code.claude.com/docs/en/cli-reference
  - [Doc: SDK overview] https://code.claude.com/docs/en/agent-sdk/overview (`platform.claude.com/docs/en/agent-sdk/overview` redirects to it with a 307)
- **[crates.io X]**: `https://crates.io/api/v1/crates/X` and `/owners`, fetched 2026-12-07. **[GH repo]**: the GitHub API or raw files of the crate's repository.

---

## 1. Which units import the SDK, and what they use

Seven production files under `apps/server/src` import the SDK. Only **four** use runtime values; the other three import types only. Nothing under `packages/` imports it [grep over `packages/`, no matches].

| Unit | Runtime SDK values | Type-only imports |
|---|---|---|
| `src/orchestration-v2/Adapters/ClaudeAdapterV2.ts` (16,767 lines) | `query`, `forkSession`, `getSessionMessages`, `getSubagentMessages`, `resolveSettings` | `CanUseTool`, `ElicitationRequest/Result`, `EffortLevel`, `ForkSession*`, `HookCallback`, `McpServerStatus`, `Options`, `PermissionMode/Result/Update`, `Query`, `Settings`, `SpawnOptions`, `SpawnedProcess`, `SDK*Message`, `SDKRateLimitInfo`, plus `AskUserQuestionInput` and `WebSearchOutput` from `/sdk-tools` [T3 ClaudeAdapterV2.ts:43-75] |
| `src/provider/ClaudeProvider.ts` | `query` (the capabilities probe) | `ModelInfo`, `Options`, `SlashCommand`, `SDKControlGetUsageResponse`, `SDKUserMessage`, `SettingSource`, `SpawnOptions` [T3 ClaudeProvider.ts:25-34] |
| `src/provider/ClaudeCodeModelRoutes.ts` | `resolveSettings` | `ModelInfo`, `SettingSource`, `Settings` [T3 ClaudeCodeModelRoutes.ts:1-6] |
| `src/claudeHistoryWorker.ts` | `forkSession`, `getSessionMessages` [T3 claudeHistoryWorker.ts:1] | none |
| `src/provider/ClaudeModelCatalog.ts` | none | `ModelInfo` [T3 ClaudeModelCatalog.ts:9] |
| `src/provider/ClaudeTurnTokenUsage.ts` | none | `SDKResultMessage` [T3 ClaudeTurnTokenUsage.ts:1] |
| `src/provider/claudeUsageLimits.ts` | none | `SDKControlGetUsageResponse`, `SDKRateLimitInfo` [T3 claudeUsageLimits.ts:1] |

Scripts and tests also import it: `scripts/record-claude-agent-sdk-replay-fixture.ts`, `scripts/probe-claude-fork-local-rollback-replay.ts`, `ClaudeAdapterV2.testkit.ts`, and several `*.test.ts` files that `vi.mock` it [grep output].

For the port, the type-only imports are just serde structs: they describe JSON shapes. The four runtime units are the real work.

### 1.1 `query()`: two different uses

**A. The capabilities probe** [T3 ClaudeProvider.ts:258-295, 514-560]
- It passes an async-generator `prompt` that never yields, so no prompt reaches the API [T3 ClaudeProvider.ts:516-519].
- It awaits `q.initializationResult()` to get the models, slash commands and account [T3 ClaudeProvider.ts:528].
- It then calls `q.usage_EXPERIMENTAL_MAY_CHANGE_DO_NOT_RELY_ON_THIS_API_YET({ skipBehaviors: true })` and `getSettings` (taken from the Query with an untyped cast) [T3 ClaudeProvider.ts:540-562].
- Options [T3 ClaudeProvider.ts:258-295]:
  - `persistSession: false`, `settingSources: ["user","project","local"]`, `settings: { disableAllHooks: true }`, `allowedTools: []`, `mcpServers: {}`.
  - `strictMcpConfig` unless a managed MCP config exists.
  - An env that sets `ENABLE_CLAUDEAI_MCP_SERVERS=false`, `CLAUDE_CODE_AUTO_CONNECT_IDE=0` and `CLAUDE_CODE_IDE_SKIP_AUTO_INSTALL=1`, and unsets `FORCE_CODE_TERMINAL`.
  - `pathToClaudeCodeExecutable`.
  - A custom `spawnClaudeCodeProcess`: a launcher thread on Windows, the server's process launcher on Linux [T3 ClaudeProvider.ts:243-256, 538-543].
- Timeouts: 25 s for the probe and 20 s for the version check [T3 ClaudeProvider.ts:228-230].

**B. The agent session runner** (`layerQueryRunner`) [T3 ClaudeAdapterV2.ts:1697-2380]
- **Prompt input.** `prompt` is an AsyncIterable fed from an unbounded queue of `SDKUserMessage`. `offer` pushes into that queue [T3 ClaudeAdapterV2.ts:1844-1850, 2154].
- **MCP servers.** `mcpServers` is stripped from the options. After `initializationResult()` it is sent with `queryRuntime.setMcpServers(...)`, with the comment *"Send MCP credentials over stdin to keep them out of SDK argv"* [T3 ClaudeAdapterV2.ts:1851-1852, 2016-2041].
  - Deadlines: `CLAUDE_BOOT_TIMEOUT = "5 minutes"` and `CLAUDE_MCP_REGISTRATION_TIMEOUT = "90 seconds"` [T3 ClaudeAdapterV2.ts:398-399].
- **Resume.** Before a resume it reads the history with `getSessionMessages` (through the worker) and computes `resumeSessionAt`. It then sets `CLAUDE_CODE_RESUME_INTERRUPTED_TURN=1` and `CLAUDE_CODE_RESUME_REASON=user_resume`, unless the history ends on a failed request [T3 ClaudeAdapterV2.ts:1856-1897].
- **Other env.** It sets `CLAUDE_CODE_TASK_LIST_ID` and an agent-thread env var for port discovery [T3 ClaudeAdapterV2.ts:1889-1895].
- **Process spawning.** It supplies its own `spawnClaudeCodeProcess` in every case:
  - POSIX: a process group with a marker env var and descendant tracking.
  - Windows: `SpawnWorker.spawnPiped`.
  - Optional `agentScope.wrap` prepends a scope wrapper through `executableArgs` [T3 ClaudeAdapterV2.ts:1898-1990].
- **Warning suppression.** It hides the SDK's `CLAUDE_SDK_CAN_USE_TOOL_SHADOWED` process warning [T3 ClaudeAdapterV2.ts:1676-1695].
- **Options.** They are built by `makeClaudeQueryOptions` [T3 ClaudeAdapterV2.ts:2685-2878]:
  - `model`, `title`, `tools`, `permissionMode`, `includePartialMessages: true`, `promptSuggestions`, `effort`.
  - Either `sessionId` (new thread) or `resume` (existing thread), plus `resumeSessionAt`.
  - `allowedTools`/`disallowedTools`, `canUseTool`, `allowDangerouslySkipPermissions`.
  - `thinking: {type:"adaptive", display:"summarized"}` and `settings` (an object or a file path).
  - `onUserDialog`, `onElicitation`, `supportedDialogKinds`, `pathToClaudeCodeExecutable`, `env`, `mcpServers`.
  - `systemPrompt: {type:"preset", preset:"claude_code", append}`.
  - `hooks` (`SubagentStart`, `Stop`), `plugins` (local dirs), `extraArgs` (the user's leftover launch args), `additionalDirectories`, `cwd`.
- **Control methods** the runner exposes [T3 ClaudeAdapterV2.ts:2154-2360]:
  - Typed Query methods: `setModel`, `applyFlagSettings`, `setPermissionMode`, `stopTask`, `backgroundTasks`, `mcpServerStatus`, `readMcpResource`, `reconnectMcpServer`, `interrupt`, `close`.
  - Raw control requests sent through the private `request` method via `Reflect.get(queryRuntime, "request")` [T3 ClaudeAdapterV2.ts:1109-1128]: `rename_session`, `mcp_authenticate`, `mcp_oauth_callback_url`, `mcp_call`, `list_permission_rules`.
  - The T3 comment pins this workaround to SDK 0.3.316. 0.3.321 now has `listPermissionRules()` and `mcpAuthenticate()` as methods [SDK sdk.mjs: `async listPermissionRules(){return(await this.request({subtype:"list_permission_rules"}))`]. A Rust port sends them all the same way anyway, so this does not matter.
- **Callbacks.**
  - `canUseTool`: decides by the thread's runtime policy or asks the user. It returns `{behavior:"allow", updatedInput, updatedPermissions?, toolUseID}` or `{behavior:"deny", message, interrupt?, toolUseID}` [T3 ClaudeAdapterV2.ts:5177-5215, 13833-14100].
  - `onElicitation`: MCP elicitation [T3 ClaudeAdapterV2.ts:14102-14262].
  - `onUserDialog`: handles only `dialogKind === "resume_return"` (idle compaction); every other kind returns `cancelled` [T3 ClaudeAdapterV2.ts:14264-14290].
- **Messages handled.** The adapter branches on `system` (with subtypes `init`, `status`, `task_started`, `task_notification`, `task_progress`, `compact_boundary`, `api_retry`, `informational`, `model_refusal_fallback`), `assistant`, `user`, `result`, `stream_event` (`message_start`, `content_block_start/delta/stop`, `message_delta`) and `rate_limit_event` [T3 ClaudeAdapterV2.ts, counted with grep of `type ===` / `subtype ===`].

### 1.2 Session-file helpers (no CLI involved)

- **`forkSession(sessionId, {dir, upToMessageId, title})`** [T3 ClaudeAdapterV2.ts:2390-2450].
  - It runs in-process when the target `CLAUDE_CONFIG_DIR` is the host's own. Otherwise it runs in the `__claude-history` worker child (`ELECTRON_RUN_AS_NODE=1`, 30 s timeout) [T3 ClaudeAdapterV2.ts:1620-1675; T3 claudeHistoryWorker.ts:15-36; T3 src/cli/claudeHistory.ts:5].
  - After a fork it reads `getSessionMessages(...).at(-1).uuid` to capture the inherited head, "because the SDK remaps copied UUIDs" [T3 ClaudeAdapterV2.ts:2436-2450].
- **`getSubagentMessages(sessionId, agentId, {dir, limit})`**: finds a subagent's `parent_tool_use_id` and its last `model` [T3 ClaudeAdapterV2.ts:2452-2510].
- **`resolveSettings({cwd, settingSources, serverManagedSettings})`**: merged settings without spawning the CLI. Used for model routing keys [T3 ClaudeCodeModelRoutes.ts:47-73] and for bypass-mode checks [T3 ClaudeAdapterV2.ts:4236-4250, 6573].

The SDK documents all of these as pure JSONL file operations:
- `getSessionMessages` "Reads a session's conversation messages from its JSONL transcript file … builds the conversation chain via parentUuid links" [SDK sdk.d.ts:930-941].
- `forkSession` "Copies transcript messages from the source session into a new session file, remapping every message UUID and preserving the parentUuid chain … Forked sessions start without undo history" [SDK sdk.d.ts:864-877].
- `resolveSettings` works "using the same merge engine as the CLI, without spawning the Claude CLI", including MDM/registry policy, but not `policyHelper` [SDK sdk.d.ts:3420-3444].
- The transcript directory is `<config>/projects/<cwd with every non-alphanumeric char replaced by '-'>`, cut at 200 chars plus a hash suffix [SDK sdk.mjs: `function gl(e){return e.replace(/[^a-zA-Z0-9]/g,"-")}function rd(e){let t=gl(e);if(t.length<=$o)return t;return`${t.slice(0,$o)}-${xTe(e)}`}`, `$o=200`; `function Et(){return Mr(Ut(),"projects")}`].

---

## 2. What the SDK does underneath

### 2.1 It spawns the native Claude Code binary

- The SDK's optional dependencies are per-platform packages, one per OS/arch [npm view `optionalDependencies`]. `manifest.json` lists a `claude`/`claude.exe` binary of about 330 MB for each, with `"version": "2.1.321"` [SDK manifest.json].
- The README says to pass `pathToClaudeCodeExecutable` when the binary cannot be resolved [SDK README.md, "Compiled binaries"].
- **T3 removes all eight platform packages** ("The SDK always receives the user's Claude executable, so its bundled binaries are unused") [repo pnpm-workspace.yaml:160-168]. T3 resolves the user's install itself. On Windows it de-shims `.cmd` launchers, because "the SDK skips shell and PATH/PATHEXT lookup" [T3 src/provider/Drivers/ClaudeExecutable.ts:66-100].
- A path that ends in `.js/.mjs/.ts/.tsx/.jsx` runs through `node`/`bun`. Any other path is executed directly [SDK sdk.mjs: `function VXe(e){return![".js",".mjs",".tsx",".ts",".jsx"].some(...)}`, `getDefaultExecutable(){return Xa()?"bun":"node"}`].
- The default spawn is `spawn(command, args, {cwd, stdio:["pipe","pipe","pipe"], signal, env, windowsHide:true})` [SDK sdk.mjs `spawnLocalProcess`].
- Env handling: the SDK sets `CLAUDE_CODE_ENTRYPOINT=sdk-ts` if it is unset. It deletes `NODE_OPTIONS`. It deletes `DEBUG` unless `DEBUG_CLAUDE_AGENT_SDK` is set [SDK sdk.mjs: `if(!c.CLAUDE_CODE_ENTRYPOINT)c.CLAUDE_CODE_ENTRYPOINT="sdk-ts";if(delete c.NODE_OPTIONS,...)`]. It also sets `process.env.CLAUDE_AGENT_SDK_VERSION="0.3.321"` [SDK sdk.mjs `function Kk`].

### 2.2 argv: the CLI flags the SDK sends (0.3.321)

It always sends `--output-format stream-json --verbose --input-format stream-json` [SDK sdk.mjs: `let B=["--output-format","stream-json","--verbose","--input-format","stream-json"]`]. The options T3 sets map to flags as follows [same function, `initialize()` of the ProcessTransport]:

| Option T3 sets | argv |
|---|---|
| `thinking {adaptive, display}` | `--thinking=adaptive --thinking-display=summarized` |
| `effort` | `--effort=<v>` |
| `model` | `--model=<v>` |
| `canUseTool` present | `--permission-prompt-tool=stdio` (an error if `permissionPromptToolName` is also set) |
| `resume` | `--resume=<id>` |
| `allowedTools` / `disallowedTools` | `--allowedTools=a,b` / `--disallowedTools=a,b` |
| `tools` preset / array | `--tools=default` / `--tools=a,b` |
| `mcpServers` (non-empty) | `--mcp-config <JSON {"mcpServers":…}>`, **inline in argv** (`iS()` returns `[flag, value]`). This is why T3 sends MCP servers later over stdin instead. |
| `settingSources` | `--setting-sources=user,project,local` |
| `strictMcpConfig` | `--strict-mcp-config` |
| `permissionMode` | `--permission-mode=<m>` |
| `allowDangerouslySkipPermissions` | `--allow-dangerously-skip-permissions` |
| `includePartialMessages` | `--include-partial-messages` |
| `additionalDirectories` | `--add-dir=<d>` repeated |
| `plugins` (argv delivery) | `--plugin-dir=<p>` |
| `resumeSessionAt` | `--resume-session-at=<uuid>` |
| `sessionId` | `--session-id=<uuid>` |
| `persistSession:false` | `--no-session-persistence` |
| `forkSession` | `--fork-session` (T3 does not use it; it forks with the file helper) |
| `settings` + `extraArgs` | `--settings <json-or-path>`, then each `extraArgs` key as `--key value`, or a bare `--key` when the value is `null` |

Things that are **not** in argv go into the stdin `initialize` request (see 2.3): `systemPrompt`/`appendSystemPrompt`, `hooks`, `agents`, `title`, `promptSuggestions`, `supportedDialogKinds` and others [SDK sdk.mjs `buildInitializeRequest`; `function Kk` maps `systemPrompt.type==="preset"` → `appendSystemPrompt = systemPrompt.append`].

Anthropic documents the public flags: `--input-format` (`text`, `stream-json`), `--output-format` (`text`, `json`, `stream-json`), `--include-partial-messages` ("Requires `--print` and `--output-format stream-json`"), `--session-id` ("must be a valid UUID"), `--resume`, `--fork-session`, `--mcp-config` ("JSON files or strings"), `--strict-mcp-config`, `--setting-sources`, `--permission-prompt-tool` [Doc: CLI ref]. Flags such as `--resume-session-at`, `--permission-prompt-tool=stdio` and `--thinking-display` do **not** appear in that reference [grep of the fetched page]. They are internal SDK↔CLI contract.

### 2.3 The stdio protocol: newline-delimited JSON both ways

**Line formats**
- Every frame is one JSON object followed by `\n` [SDK sdk.mjs: `n=ce(o)+"\n"` for every write].
- stdout lines are dispatched by `type` [SDK sdk.mjs `readMessages()`]:
  - `control_response`: matched to a pending outgoing request by `response.request_id`.
  - `control_request`: an incoming CLI→host request (see below).
  - `control_cancel_request`: aborts an in-flight incoming request by `request_id`.
  - `keep_alive`: swallowed.
  - `transcript_mirror`: swallowed unless a session store is configured.
  - Everything else is an `SDKMessage` and is passed to the host (`system`, `assistant`, `user`, `result`, `stream_event`, `rate_limit_event`, …) [SDK sdk.d.ts:5672 `export declare type SDKMessage = …`, about 40 variants].
- **User turns** (host→CLI) are `SDKUserMessage` lines: `{"type":"user","message":{"role":"user","content":…},"parent_tool_use_id":null, "priority"?, "uuid"?}` [SDK sdk.d.ts:6694-6730]. The recorded `prompt.offer` frames show exactly this payload [T3 src/orchestration-v2/testkit/fixtures/simple/claude_transcript.ndjson line 3].

**Host→CLI control request envelope**
`{"type":"control_request","request_id":<random base36>,"request":{"subtype":…, …}}`. The answer is `{"type":"control_response","response":{"subtype":"success"|"error","request_id":…,"response"?:…, "error"?:…}}`. If the host aborts, it writes `{"type":"control_cancel_request","request_id":…}` [SDK sdk.mjs `request(e,t){… let o={request_id:r,type:"control_request",request:e} …`].

The subtypes T3 relies on (all from the same bundle):

| T3 use | `request.subtype` and fields |
|---|---|
| init (sent once, first) | `initialize` with `hooks: {Event: [{matcher, hookCallbackIds:["hook_N"], timeout}]}`, `systemPrompt`, `appendSystemPrompt`, `agents`, `title`, `promptSuggestions`, `supportedDialogKinds`, `sdkMcpServers`, `plugins`, … The reply is `SDKControlInitializeResponse`: `{commands, agents, output_style, available_output_styles, models, account, hooks_applied?, claude_code_version?, …}` [SDK sdk.d.ts:4817-4860] |
| interrupt | `interrupt` (optional `cancel_queued`). The reply may carry `still_queued`/`cancelled` |
| set mode / model / flags | `set_permission_mode {mode}`, `set_model {model}`, `apply_flag_settings {settings}` |
| MCP config at runtime | `mcp_set_servers {servers}`, `mcp_status`, `mcp_reconnect {serverName}`, `mcp_read_resource {serverName, uri}`, `mcp_authenticate {serverName, redirectUri?}`, raw `mcp_call`, raw `mcp_oauth_callback_url` |
| tasks | `stop_task {task_id}`, `background_tasks {tool_use_id}` (the reply is `backgrounded`) |
| probe | `get_usage {skip_behaviors?}`, `get_settings` |
| misc | `rename_session {title, source:"host", session_id?}`, `list_permission_rules` |

**CLI→host control requests** (the host must answer with a `control_response` carrying the same `request_id`) [SDK sdk.mjs `processControlRequest`]:

- **`can_use_tool`**: the permission prompt. Fields: `tool_name`, `input`, `permission_suggestions`, `blocked_path`, `decision_reason`, `tool_use_id`, `agent_id`, `mcp_server`, `title`, `display_name`, `description`, … The success `response` is the `PermissionResult` plus `toolUseID` [SDK sdk.d.ts:2622-2635]. **A callback that returns `null` means "stay silent"**: the SDK then writes no response at all (`if(r===null)return fu`).
- **`hook_callback`** `{callback_id, input, tool_use_id}` runs the hook registered as `hook_N` in `initialize`. T3 uses this for `SubagentStart` and `Stop`.
- **`elicitation`** `{mcp_server_name, message, mode, url, elicitation_id, requested_schema, …}`. The response is an `ElicitationResult`. With no handler the SDK answers `{action:"decline"}`.
- **`request_user_dialog`** `{dialog_kind, payload, tool_use_id}`. The response is `{behavior:"completed"|"cancelled", …}`. **With no handler the SDK deliberately does not reply**.
- **`mcp_message`** is only for in-process SDK MCP servers. T3 registers none (its MCP server is `type:"http"` [T3 ClaudeAdapterV2.ts:3040-3050]), so a Rust host can answer it with an error.
- Also seen: `oauth_token_refresh`, `host_auth_token_refresh`, `remote_control_work_secret`. T3 sets none of their callbacks.

**Session resume** is argv plus env, not a protocol message: `--resume <id>`, optionally `--resume-session-at <uuid>`, and T3's two `CLAUDE_CODE_RESUME_*` variables (2.2, 1.1B). A missing conversation shows up as a stderr text and a `result` message that T3 classifies [T3 ClaudeAdapterV2.ts:2096-2120].

**Shutdown.** The SDK tracks every child it spawned and kills it when the host process exits. On Windows it does this by **ending stdin**, elsewhere with `SIGTERM` [SDK sdk.mjs `class wJ … killAll(){… if(process.platform==="win32")try{e.stdin.end()}catch{} else e.kill("SIGTERM")}`]. T3 also SIGKILLs and awaits the exit before a retry [T3 ClaudeAdapterV2.ts:2058-2079].

**Is the protocol public?** Anthropic documents only the TypeScript and Python SDKs, and tells other languages to "run the CLI as a subprocess with the `-p` flag and `--output-format json`" [Doc: SDK overview]. The control-request layer is not described in the CLI reference [Doc: CLI ref]. Treat it as an undocumented contract that is versioned together with the binary (traps T1, T2).

---

## 3. Rust options

### 3.1 Is there a maintained or official crate?

There is **no official Rust Agent SDK**:
- Anthropic's docs list only Python and TypeScript [Doc: SDK overview].
- The crate named `claude-agent-sdk` points its `repository` at `github.com/anthropics/claude-agent-sdk-rust`, but that repo returns **404**. The crate's only owner is `dhuseby`. It has 2 versions, both from 2025-09-30 [crates.io claude-agent-sdk; GitHub API `repos/anthropics/claude-agent-sdk-rust` → 404]. Do not mistake it for an official crate.

Community crates (all third-party):

| Crate | Latest | Last release | Downloads (all / 90d) | License | Notes |
|---|---|---|---|---|---|
| `claude-codes` (meawoppl/rust-code-agent-sdks) | 2.1.339 | 2026-12-05 | 37.9k / 30.1k | Apache-2.0 | 111 releases. Versions track the CLI: "tested against Claude CLI 2.1.337" [GH repo README]. Features `types` (serde only), `async-client` (tokio), `RawAsyncClient` (newline framing only, "Neither method decodes JSON") [GH repo claude-codes/README.md]. Its `ControlRequestPayload` enum covers only `can_use_tool`, `hook_callback`, `mcp_message`, `initialize` (with **only** `hooks`), `interrupt` and `apply_flag_settings` [GH repo claude-codes/src/io/control.rs:249-266, 960-965] |
| `claude-agent-sdk-rs` (tyrchen) | 0.6.4 | 2026-02-09 | 38.9k / 13.7k | MIT | "bidirectional streaming, hooks, custom tools, and plugin". No release for 10 months [crates.io] |
| `anthropic-agent-sdk` (bartolli) | 0.2.75 | 2025-12-23 | 88.5k / 72.1k | MIT | No release for about 1 year [crates.io] |
| `claude-code-sdk-rust` (PandelisZ) | 0.5.1 | 2026-11-27 | 7.2k / 6.2k | MIT | 1 GitHub star [GH API] |
| `claude-code-agent-sdk` (soddygo) | 0.1.39 | 2026-02-13 | 11.3k / 1.8k | MIT | [crates.io] |

**How well they fit T3.** None of them covers T3's surface. T3 needs:
- the full `initialize` payload (`appendSystemPrompt`, `title`, `supportedDialogKinds`, `promptSuggestions`, hook callback ids);
- `request_user_dialog` and `elicitation`;
- runtime `mcp_set_servers`, `stop_task`, `background_tasks`, `rename_session`, `get_usage`, `get_settings`, `mcp_*`;
- a custom spawner (process groups, a scope wrapper, Windows launcher-thread spawning).

None of them ports `forkSession`/`getSessionMessages`/`resolveSettings` either. `claude-codes` is the only one that is clearly maintained, and its versioning discipline is worth borrowing. Its `types` feature could serve as a typed message model, but T3's message handling already works on loosely typed JSON. Adopting the crate would mean following its release cadence for little gain.

### 3.2 Driving `claude` directly with `tokio::process`

The SDK's transport is small: one `spawn`, line-framed JSON, and a request-id map. A direct Rust driver needs:

1. `tokio::process::Command::new(binary).args(argv).env_clear().envs(env).current_dir(cwd).stdin/stdout/stderr(piped).kill_on_drop(true)`. On Windows add `CREATE_NO_WINDOW`, to match `windowsHide:true`.
2. A writer task with one `mpsc<String>` of frames into stdin, each ending in `\n`.
3. A reader task: `BufReader::lines()` on stdout, `serde_json::from_str::<Value>`, then dispatch by `type` as in 2.3.
4. `HashMap<String, oneshot::Sender<Result<Value>>>` for outgoing control requests, and a per-request `CancellationToken` for incoming ones (`control_cancel_request`).
5. Handlers for `can_use_tool` / `hook_callback` / `elicitation` / `request_user_dialog` that return `Option<Value>` (`None` means do not answer).
6. A bounded stderr tail (T3 keeps one, `CLAUDE_STDERR_TAIL_LENGTH` [T3 ClaudeAdapterV2.ts:1923-1927]).

This also removes T3's workarounds:
- the `Reflect.get(..., "request")` hack;
- the `process.emitWarning` patch;
- the off-thread Windows spawn that exists because Node runs `CreateProcess` on the calling thread [T3 ClaudeProvider.ts:251-256];
- the MCP-credentials-in-argv concern: send `mcp_set_servers` after `initialize`, exactly as T3 already does.

### 3.3 The file helpers

`getSessionMessages`, `getSubagentMessages`, `forkSession` and `resolveSettings` live inside the 1.38 MB minified bundle. They are not part of the CLI. There are two choices:
- **(a)** Port them to Rust. That means JSONL parsing, the parentUuid chain walk, UUID remapping on fork, the project-dir encoding with its 200-char hash, and, for `resolveSettings`, the full settings cascade including managed/MDM/registry policy.
- **(b)** Keep T3's existing **`__claude-history` worker** as a Node sidecar. T3 already runs it out of process with a JSON-on-stdout contract [T3 claudeHistoryWorker.ts; T3 ClaudeAdapterV2.ts:1620-1675]. Add `resolveSettings` and `getSubagentMessages` as two more methods.

---

## 4. Recorded replay fixtures (`record:claude-replay`)

- **Recorder.** `apps/server/package.json:27` → `bun scripts/record-claude-agent-sdk-replay-fixture.ts`. It drives a **live** Claude through `makeClaudeQueryOptions` + `query()` and writes `fixtures/<scenario>/claude_transcript.ndjson` [T3 scripts/record-claude-agent-sdk-replay-fixture.ts:81-200, 520-560]. Recording spends API tokens; do not run it as part of the port.
- **Query modes:** `streaming | restart | resume_at_cursor | fork_session | fork_session_prior_turn | fork_session_merge_back_siblings | active_steering | interrupt | interrupt_restart` [T3 scripts/claudeReplayRecordingConfig.ts:1-10].
- **Inventory.** There are 42 `claude_transcript.ndjson` files under `src/orchestration-v2/testkit/fixtures/`, with 2,670 lines and about 1.27 MB in total. 15 of them have a `claude_output.ts` assertion module next to them (for example `simple`, `multi_turn`, `turn_interrupt*`, `tool_call_*`, `web_search`, `usage_limit`, `thread_rollback`, `subagent`, `message_steering`) [directory listing; `wc`].
- **Recorder SDK versions** (from each `transcript_start.version`): 0.2.111 (36 files) and 0.3.276 (4 files). **None was recorded with 0.3.321** [scan of `transcript_start`].
- **Format** (protocol `claude-agent-sdk.query` [T3 ClaudeAdapterV2.testkit.ts:50]):
  - `transcript_start {scenario, version, metadata{prompts, model, nativeSessionId, queryMode, tools, permissionMode}}`;
  - `expect_outbound` frames: `query.open` (the logged options), `prompt.offer` (an `SDKUserMessage`), `permission.response` (a `PermissionResult`), `query.interrupt`, `session.fork`, `subagent.lookup`;
  - `emit_inbound` frames: raw `SDKMessage` objects, plus synthetic `permission.request`, `session.forked`, `subagent.found`;
  - `runtime_exit {status}`.
- **Frame counts** over all fixtures:

  | Frame | Count |
  |---|---|
  | `stream_event/content_block_delta` | 961 |
  | `system/thinking_tokens` | 271 |
  | `assistant` | 214 |
  | `system/init` | 87 |
  | `result/success` | 85 |
  | `prompt.offer` | 76 |
  | `system/status` | 73 |
  | `user` | 66 |
  | `query.open` | 55 |
  | `command_lifecycle` | 41 |
  | `system/background_tasks_changed` | 39 |
  | `rate_limit_event` | 33 |
  | `system/hook_started` / `system/hook_response` | 33 each |
  | `system/task_started` / `system/task_notification` | 29 each |
  | `system/api_retry` | 10 |
  | `permission.request` / `permission.response` | 4 each |
  | `query.interrupt` | 4 |
  | `system/compact_boundary` | 2 |
  | `result/error_during_execution` | 1 |

  All 55 `runtime_exit` frames are `success` [scan].
- **Consumers:** `ClaudeReplayFixtures.integration.test.ts`, `OrchestratorReplayRecovery…`, `ThreadFork…`, `ThreadMergeBack…`, `OrchestratorReplayRestartBackgroundNote…` [grep].

**How they serve a Rust port.** The fixtures were recorded at the **`ClaudeAgentSdkQueryRunner` seam** (the SDK's `query()` API), **not** at the CLI's stdio:
- The inbound `SDKMessage` frames are the same JSON objects the CLI writes on stdout (the SDK passes them through, 2.3). They can be replayed byte-for-byte through a fake stdout.
- The outbound frames are T3's synthetic labels. A fake CLI that replays these transcripts must translate them:
  - `prompt.offer` → expect a `{"type":"user",…}` stdin line;
  - `permission.request` → emit `control_request{subtype:"can_use_tool"}`, and expect a `control_response` whose body equals the `permission.response` frame;
  - `query.interrupt` → expect `control_request{subtype:"interrupt"}`;
  - `query.open` → assert on the argv/initialize built from it.
- `initialize`, `mcp_set_servers` and the other control round-trips were **not recorded**. The fake must answer them with canned replies.

That translation is a few dozen lines, and it turns the 42 transcripts into a stdio-level conformance suite. The Rust driver (`rust/` crate, behind a `ClaudeTransport` trait) and the existing TS runner can both be run against it. Gaps: no fixture covers `elicitation`, `request_user_dialog`, `hook_callback`, MCP OAuth, `rename_session` or `get_usage`. Those need hand-written transcripts, or a stdio-level recording mode (trap T8).

---

## 5. Recommendation

1. **Do not adopt a community crate as the runtime.** Write a small first-party driver: `tokio::process` with JSONL framing, a control-request multiplexer, and serde types kept loose (`serde_json::Value` with typed views only where T3 branches). It reproduces the argv/env/initialize mapping in 2.2/2.3 for the options in 1.1. This is a few hundred lines, against a crate whose surface is a strict subset of what T3 uses (3.1). If typed message structs are wanted later, `claude-codes` with `default-features=false, features=["types"]` is the one candidate that is maintained and tracks the CLI version. Evaluate it then, not now.
2. **Pin the contract to the CLI version, not the SDK version.** The argv and control subtypes in this note are those of SDK 0.3.321, which bundles CLI 2.1.321 [SDK manifest.json]. T3 runs the **user's** `claude` [pnpm-workspace.yaml:160]. Read `claude_code_version` from the `initialize` reply [SDK sdk.d.ts:4855-4860] (or `claude --version`) and log or warn on drift.
3. **Keep the session-file helpers in Node for the first wave.** Extend the existing `__claude-history` worker with `resolveSettings` and `getSubagentMessages`. Port them to Rust only after the driver is stable, and diff them against the worker on real `~/.claude/projects` copies (never the live `~/.t3`, ADR-004).
4. **Make the replay fixtures the gate.** Build the stdio fake from 4. Run the existing TS runner and the Rust driver against the same 42 transcripts. Equivalence is the `expect_outbound` sequence plus the emitted `SDKMessage` stream, per ADR-003. Add hand-written transcripts for the uncovered control paths.
5. **Port order:**
   - probe (`ClaudeProvider` query: initialize + get_usage + get_settings, no prompt, the smallest surface);
   - then `ClaudeCodeModelRoutes` (through the worker's `resolveSettings`);
   - then the session runner;
   - then fork/history.
   The type-only units (`ClaudeModelCatalog`, `ClaudeTurnTokenUsage`, `claudeUsageLimits`) become serde structs with no SDK dependency and can go first.

## 6. Traps

- **T1. Undocumented contract.** `--permission-prompt-tool=stdio`, `--resume-session-at`, `--thinking-display` and the whole `control_request` layer are absent from the public CLI reference [Doc: CLI ref]. Only the TS/Python SDKs are supported [Doc: SDK overview]. Expect breakage on CLI updates; a newer CLI may rename fields.
- **T2. SDK ≠ CLI version.** T3 strips the bundled binaries and runs whatever `claude` the user has [pnpm-workspace.yaml:160-168]. The fixtures were recorded with SDK 0.2.111/0.3.276, the code runs 0.3.321, and the user's CLI can be anything.
- **T3. MCP secrets in argv.** `mcpServers` becomes `--mcp-config <inline JSON>` [SDK sdk.mjs `iS`]. Send the servers with `mcp_set_servers` after `initialize`, as T3 does [T3 ClaudeAdapterV2.ts:1851, 2030]. Keep the 5 min boot and 90 s registration deadlines [T3 ClaudeAdapterV2.ts:398-399].
- **T4. `null` means silence.** For `can_use_tool`, `elicitation` and `request_user_dialog`, a handler may decline to answer, and the SDK then writes nothing. With no handler, `request_user_dialog` is also left unanswered, and `elicitation` gets `decline` [SDK sdk.mjs `processControlRequest`]. A Rust driver that always replies changes behaviour.
- **T5. `initialize` must go first.** User messages and SDK MCP traffic wait for it (`afterInitialize`, `initializeWritten`) [SDK sdk.mjs]. Hooks are registered as ids `hook_N` and come back as `hook_callback{callback_id}`. If `hook_on_failure_supported`/`hooks_applied` are missing, the SDK refuses "block" hooks.
- **T6. Windows process control.** The SDK does no PATH/PATHEXT lookup, so `.cmd` shims fail [T3 ClaudeExecutable.ts:66]. Its exit-time cleanup ends stdin instead of signalling [SDK sdk.mjs `killAll`]. T3 spawns off-thread because of `CreateProcess` latency [T3 ClaudeProvider.ts:251]. In Rust, resolve the `.exe` yourself, pass `CREATE_NO_WINDOW`, and use a Job Object for the tree. On POSIX, use a process group, as T3 does with `spawnClaudeProcessGroup` [T3 ClaudeAdapterV2.ts:1933].
- **T7. Env hygiene.** The SDK sets `CLAUDE_CODE_ENTRYPOINT=sdk-ts` and strips `NODE_OPTIONS`/`DEBUG` [SDK sdk.mjs]. T3 adds `CLAUDE_CODE_RESUME_INTERRUPTED_TURN`, `CLAUDE_CODE_RESUME_REASON`, `CLAUDE_CODE_TASK_LIST_ID`, the agent-thread var, and the probe's IDE/MCP switches [T3 ClaudeAdapterV2.ts:1879-1895; ClaudeProvider.ts:282-290]. Missing any of these silently changes CLI behaviour (re-run of a failed request, empty task lists, IDE auto-connect).
- **T8. The fixtures are not stdio captures.** They were recorded at the SDK API seam with synthetic outbound labels, and omit `initialize`, `mcp_set_servers` and all non-permission control traffic (section 4). A replay harness must translate. Consider adding a stdio-tee recording mode to the Rust driver for future fixtures.
- **T9. The stderr tail is part of error classification.** Root refusal, "conversation not found" and startup-exit guidance are derived from stderr text and need the stderr drain to finish before classification [T3 ClaudeAdapterV2.ts:2088-2120]. The SDK's own local spawn delays `exit` until stderr closes; custom spawners do not [SDK sdk.d.ts:10037-10070].
- **T10. Fork remaps UUIDs.** After `forkSession`, `resumeSessionAt`/head ids must be re-read from the new transcript [T3 ClaudeAdapterV2.ts:2436]. The project-dir encoding cuts at 200 chars plus a JS-specific hash [SDK sdk.mjs `rd`]. A Rust port of the file helpers must match that hash exactly, or it will miss long-path sessions.
- **T11. `resolveSettings` reads OS policy.** It reads MDM (`plutil` on macOS, `reg.exe` on Windows), skips `policyHelper`, and reports `defaultMode` without the CLI's trust filter [SDK sdk.d.ts:3420-3444]. Re-implementing it in Rust is a security-relevant surface. This is why section 5 keeps it in the worker.
- **T12. Usage API is experimental.** `usage_EXPERIMENTAL_MAY_CHANGE_DO_NOT_RELY_ON_THIS_API_YET` / `get_usage` is labelled as unstable by name [SDK sdk.mjs]. T3 already treats its failure as optional [T3 ClaudeProvider.ts:540-570]. Keep it that way.
- **T13. Do not trust the crate name.** `claude-agent-sdk` on crates.io looks official but is not: its repo link 404s and its owner is an individual [crates.io; GitHub API].
- **T14. Terms of use.** Anthropic does not allow third-party products to offer claude.ai login or rate limits unless previously approved [Doc: SDK overview, note]. T3 uses the user's own CLI login. That is unchanged by a Rust port, but worth recording.
