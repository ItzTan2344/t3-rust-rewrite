# node-pty -> Rust: terminal/PTY handling in the T3 Code server

Research date: 2026-12-07. Local claims cite repo paths; external claims cite the numbered primary sources at the end. Where something is my inference rather than a documented fact, it says **(inference)**.

## 1. Why `analyze` sees no importer

`node-pty` is declared in `apps/server/package.json:70` (`^1.2.0-beta.15`, pinned to `1.2.0-beta.15` with a local patch in `pnpm-workspace.yaml:134,271`). No module uses `import ... from "node-pty"`. The only runtime load is in `apps/server/src/terminal/NodePtyAdapter.ts:39-42`:

```ts
const requireForNodePty = NodeModule.createRequire(import.meta.url);
const loadNodePty = () => Promise.resolve().then(() => requireForNodePty("node-pty"));
```

The comment there says the native addon "stays external; single-executables need require to resolve disk modules and spawn helpers". Every other reference is `typeof import("node-pty")`, which is type-only. `scripts/lib/cli-external-packages.ts:8` keeps it out of the bundle.

## 2. How T3 actually spawns terminals

**Layering:**

| Layer | File | Role |
|---|---|---|
| Port (interface) | `packages/shared/src/PtyAdapter.ts` | `PtyAdapter.spawn({shell, args, cwd, cols, rows, env}) -> PtyProcess` with `pid`, `device?`, `write(string \| Buffer)`, `resize`, `kill(signal?)`, `onData(string)`, `onExit({exitCode, signal: number \| null})`. Also `ptyInput()`: binary client input is passed as a `latin1` Buffer, one byte per code unit. |
| Adapter | `apps/server/src/terminal/NodePtyAdapter.ts` | The only implementation. Wraps `nodePty.spawn(shell, args, {cwd, cols, rows, env, name: "xterm-256color"})`. |
| Manager | `apps/server/src/terminal/Manager.ts` (4,601 lines) | Shell selection, env, retries, history, kill escalation, resize, subprocess inspection. |
| Wire | `apps/server/src/terminal/OutputProtocol.ts` | Windowed output stream to clients: at most 8 chunks or 64 KiB pending (`MAX_PENDING_CHUNKS`, `MAX_PENDING_BYTES`). |
| Second consumer | `packages/provider-acp-registry/src/server/auth.ts:93,222,265` | ACP "terminal" auth methods spawn through the same `PtyAdapter`, and are offered only when the service exists. |
| Packaging | `scripts/build-desktop-artifact.ts:1010-1060,3569`, `apps/desktop/src/wsl/DesktopWslEnvironment.ts:450-511` | Strips the wrong-platform prebuilds and `third_party/conpty`. The WSL path checks that a Linux `pty.node` loads inside the distro. |

**What the adapter does beyond a plain `spawn`:**

- **POSIX `spawn-helper` gets chmod 0755** once (lines 51-85), because packaging can lose the exec bit.
- **Windows waits for a PID.** It listens on node-pty's private `_socket` for `ready_datapipe` (lines 87-136), because node-pty defers pipe creation (node-pty PR #885 [6]). If startup fails, the adapter cancels through the private `_agent.kill()` (lines 138-161).
- **Windows `TERM` is forced to `xterm-256color`** when unset, because "ConPTY ignores node-pty's name option for TERM" (lines 342-346).
- **Windows rewrites the first `CSI 2 J` to `CSI 22 J`** (lines 167-231), because ConPTY starts every PTY with an erase that wipes restored history in the viewport.
- **`kill(signal)` drops the signal on Windows** (lines 274-277), because node-pty throws if a signal is passed there [5].

**The pinned node-pty is patched** (`patches/node-pty@1.2.0-beta.15.patch`):

- `FLUSH_DATA_INTERVAL` goes from 1000 ms to 100 ms. Without this, every Windows exit was reported 1 s late. Upstream is still 1000 [4].
- Cleanup is deferred one `setImmediate`, so buffered output is not dropped after an event-loop stall.
- `conpty_console_list_agent` gets `windowsHide`, a cleaned env and `error`/`close` fallbacks.
- The worker env is stripped of `WATCH_REPORT_DEPENDENCIES`.

## 3. Features T3 uses, and how each maps to Rust

### Resize
T3 calls `process.resize(cols, rows)` (`Manager.ts:297-313`), with one PTY shared by all viewers and sized to the smallest of them (`Manager.ts:205`). node-pty throws on non-positive, NaN or infinite sizes [3][5]. On Unix it calls `pty.resize(fd, cols, rows, px, py)` [3]; on Windows it ends up in ConPTY's `ResizePseudoConsole`, which resizes the pseudoconsole's internal buffers [10].

**Rust:** `MasterPty::resize(PtySize{rows, cols, pixel_width, pixel_height})` [13]. `PtySize` is `u16` [17], so clamp and validate first. Unix uses `ioctl(TIOCSWINSZ)` [20].

### Env
`createTerminalSpawnEnv` (`Manager.ts:1774-1825`) builds the **complete** child env:

- It filters out excluded keys and runtime unsets. Key matching ignores case on Windows.
- It sets `TERM_PROGRAM=t3code` and `TERM_PROGRAM_VERSION`.
- It overlays runtime env with `~` expansion, sets the agent thread id, and defaults `COLORTERM=truecolor`.
- It adds `fish_features=no-query-term`.
- It strips the AppImage env.

**Rust:** `CommandBuilder` copies the server's own env into a base env by default, and on Windows it also merges the registry machine and user env and `PATH` [21]. That is **not** what T3 wants. Call `env_clear()` and then `env(k, v)` for each key [15]. Windows keys are compared case-insensitively, keeping the preferred casing (`map_key` lowercases only on Windows) [21], which matches T3's Windows logic.

### Cwd
T3 passes `session.cwd` directly to node-pty.

**Rust:** `CommandBuilder::cwd`. It falls back **silently** if the directory does not exist: to `USERPROFILE` on Windows and `HOME`, the passwd entry or `/` on Unix [21]. A deleted worktree would therefore open a shell in the wrong directory, not fail. Check that the directory exists before spawning.

### Shell selection
`resolveShellCandidates` (`Manager.ts:726-762`) builds an ordered candidate list:

- **Windows:** configured shell, then the resolver's choice (default `pwsh.exe`), `pwsh.exe`, `%SystemRoot%\System32\WindowsPowerShell\v1.0\powershell.exe`, `powershell.exe`, `%ComSpec%` and `cmd.exe`.
- **POSIX:** configured shell, then `$SHELL`, `/bin/zsh`, `/bin/bash`, `/bin/sh`, then bare names.

Per-shell arguments (`Manager.ts:638-660`):

- PowerShell: `-NoLogo -NoExit -Command [Console]::OutputEncoding = $OutputEncoding = [System.Text.UTF8Encoding]::new()`, because PowerShell otherwise decodes native output with the OEM code page.
- Windows bash: `--login -i`.
- zsh: `-o nopromptsp`.
- macOS bash: `-l`.

`trySpawn` (`Manager.ts:3047-3166`) works through the list. On POSIX it first probes executability with `/bin/sh -c '[ -f ] && [ -x ]'`, because "POSIX node-pty can return a PTY before exec fails". Lookup uses `PATH` resolved against the child's cwd. A failed attempt moves to the next candidate only if it is retryable.

**Rust:** keep this logic as it is. Do not use `CommandBuilder::new_default_prog`/`get_shell`, which uses `$SHELL` or passwd on Unix and `ComSpec` or `cmd.exe` on Windows [15][21]. portable-pty's own `PATH` search behaves differently: Windows tries `PATHEXT` and ignores cwd, while Unix searches cwd only for `./` and `../` [21]. Pass an absolute path that T3 has already resolved.

### Exit codes
Node gives T3 `{exitCode, signal?}` [2] and T3 stores `exitCode` and `exitSignal` as `Int | null` (`packages/contracts/src/terminal.ts:360-361`, `Manager.ts:2962-2966`).

- **Unix node-pty:** exit arrives through the native `onexit(code, signal)`. It is emitted after the socket closes, or after a 200 ms destroy timeout [3].
- **Windows node-pty:** `exitCode` comes from the agent and there is no signal [4][5].

**Rust:** `Child::wait`/`try_wait` return `ExitStatus` [14].

- On Unix a signal becomes a **name string** from `strsignal`, and `exit_code()` is then `1` [17]. The numeric signal is lost, and `strsignal` text can be localised **(inference)**.
- On Windows the exit code comes from `GetExitCodeProcess`, and `try_wait` treats `STILL_ACTIVE` as "still running" [19].

So `exitSignal: Int` cannot be filled from `portable_pty::ExitStatus`. Either downcast the `Box<dyn Child>` (it implements `Downcast` [14]) to the underlying `std::process::Child` and use `ExitStatusExt::signal()`, or reap with `waitpid` yourself. That the Unix child is `std::process::Child` is **(inference)** from `impl ChildKiller for std::process::Child` [17]. Verify it before relying on it. Windows exit codes are `u32`, and NTSTATUS-style values above `i32::MAX` need a defined mapping to the `Int` contract.

### Output encoding, and UTF-8 split across chunks
T3's `onData` receives **strings**:

- **Unix:** node-pty defaults `encoding` to `'utf8'` and calls `socket.setEncoding` [3]. Node's readable streams then "properly handle multi-byte characters delivered through the stream that would otherwise become improperly decoded if simply pulled from the stream as Buffer objects" [7].
- **Windows:** the out-socket uses `setEncoding('utf8')` [4], and setting a custom encoding only produces a warning [5].
- ConPTY's input and output streams are "encoded as UTF-8" and interleaved with VT sequences [8].

So T3 never sees split code points.

**Rust:** `try_clone_reader()` yields raw `Box<dyn Read + Send>` bytes [13]. You must carry incomplete UTF-8 across reads:

- Decode with `std::str::from_utf8`.
- On `Err(e)` with `e.error_len() == None`, keep `buf[e.valid_up_to()..]` (1-3 bytes) for the next chunk. The std docs describe exactly this case: "a valid `char` whose UTF-8 byte sequence is spanning multiple chunks" [28].
- On `Some(len)`, insert U+FFFD and skip `len` bytes [28].

Do **not** call `String::from_utf8_lossy` per chunk. It replaces a truncated sequence with U+FFFD [28] and corrupts box-drawing characters and emoji at chunk edges. History byte limits (`DEFAULT_HISTORY_BYTE_LIMIT`, 8 MiB) and `OutputProtocol` byte budgets count UTF-8 bytes (`Buffer.byteLength`), so the Rust side should count `str::len()` to match.

### Input
`write(string | Buffer)`, where binary client data is passed as `latin1` bytes (`PtyAdapter.ptyInput`).

**Rust:** `take_writer()` returns one `Write + Send`. Taking it twice is invalid, and dropping it sends EOF [13]. Keep it in one owner task.

### Kill semantics
`runKillEscalation` (`Manager.ts:2471-2549`):

1. Subscribe to exit first.
2. On POSIX, send `SIGHUP`. Interactive shells pass it to their jobs.
3. Send `SIGTERM`.
4. Wait `DEFAULT_PROCESS_KILL_GRACE_MS = 1000` (`Manager.ts:130`).
5. Send `SIGKILL`.

On Windows, `NodePtyProcess.kill` drops the signal.

node-pty behaves like this:

- **Unix:** `process.kill(pid, signal || 'SIGHUP')`, with errors swallowed [3].
- **Windows:** `kill()` throws if given a signal [2][5]. Otherwise it collects the console's process list through the `conpty_console_list_agent` fork, `process.kill`s every PID, then kills the pty [4]. This is a **whole-tree** kill.

**Rust:**

- `ChildKiller::kill` on Unix sends `SIGHUP`, polls `try_wait` 5 times 50 ms apart, then calls `std::process::Child::kill` [17].
- On Windows it is `TerminateProcess(handle, 1)` on the **shell only**, with errors ignored [19].
- `clone_killer()` lets you kill from another thread while `wait` blocks [17].

To keep T3's escalation:

- **Unix:** send signals yourself with `libc::kill(pid, SIGHUP/SIGTERM/SIGKILL)` on `process_id()` [14]. Don't use `ChildKiller::kill`, whose ~250 ms grace does not match T3's 1 s.
- **Windows:** drop the `MasterPty`, which runs `ClosePseudoConsole` in `Drop` [18]. Microsoft documents that closing the session terminates every attached client, and "any related attached processes in the tree will also be terminated" [11]. Closing sends `CTRL_CLOSE_EVENT` to each client [9]. Call `TerminateProcess` as the backstop. A Job Object is a stronger option that I did not research here.

### Windows: ConPTY vs winpty
- node-pty upstream: "Support for the `winpty` library has been removed. Windows 10 version 1809 (build 18309) or later is now required" [1]. `windowsTerminal.ts` has no winpty references [5], and `useConpty` is "deprecated ... ignored" [2].
- T3 never sets `useConptyDll`, so it uses the **in-box** kernel32 ConPTY. The bundled `conpty.dll` is "(EXPERIMENTAL)" [2], and the agent's `_useConptyDll` defaults to `false` [4].
- T3's packaging still ships `third_party/conpty` for the target architecture (`build-desktop-artifact.ts:1056`).
- The ConPTY APIs require Windows 10 1809 or Windows Server 2019 [8][9][10].

**Conclusion:** winpty is irrelevant. Target ConPTY only.

### Also used, and easy to miss
- **`device` (ptsName).** Used for `stty -f/-F <dev> -a` to detect canonical input mode (`Manager.ts:2072-2095`). Rust: `MasterPty::tty_name()` (`ttyname_r`) [13][20] or `get_termios()` [13]. `get_termios` would remove the `stty` subprocess.
- **Foreground job / "is something running".** Uses `ps`/`tpgid` queries on POSIX and PowerShell `Get-CimInstance Win32_Process` on Windows (`Manager.ts:990-1030`). Rust: `MasterPty::process_group_leader()` (`tcgetpgrp`) [13][20] covers the POSIX side. Windows still needs a process-table walk.

## 4. Crate choice

| Crate | Win x64 | macOS/Linux | Async | Fit |
|---|---|---|---|---|
| **portable-pty 0.9.0** (wezterm) [12][22] | ConPTY (`NativePtySystem = win::conpty::ConPtySystem`) [17] | openpty + `setsid`/`TIOCSCTTY`, signal-disposition reset, fd closing [20] | None in the API. Blocking `Read`/`Write` [13]. On Windows `WinChild` implements `Future`, spawning a thread per pending poll [19]. | **Best fit**: one API for all three OSes, env/cwd/resize/kill/`tty_name`/`tcgetpgrp`, and used in production by WezTerm. |
| pty-process 0.5.4 [23][24] | No: depends on `rustix` `pty`/`termios` [24]. Unix-only **(inference)** | Yes | Optional `async` feature built on tokio. `Pty` is `AsyncRead`/`AsyncWrite`, and the child is a `tokio::process::Child` [23] | Neat on Unix but cannot cover Windows. docs.rs failed to build 0.5.4 [23]. |
| winpty-rs 1.0.8 [25] | ConPTY + WinPTY | No | Not documented [25] | Windows-only. Would need a second Unix crate. |
| alacritty_terminal 0.26 `tty` [26] | ConPTY via `windows-sys`/`miow`/`piper` | `rustix-openpty`, `signal-hook` | `polling`-based event loop, not tokio [26] | Comes with a whole terminal emulator and Alacritty's event loop. Too heavy for a server. |

**Recommendation: `portable-pty`.** Use it behind a thin `PtyAdapter`-shaped trait, matching `packages/shared/src/PtyAdapter.ts`, so a fake works in tests the way it does in `Manager.test.ts` today. Windows x64 is the first target: ConPTY in kernel32 is what T3 uses now. macOS and Linux follow, using the same code path.

## 5. Tokio integration (pattern)

ConPTY pipes are synchronous only: hInput and hOutput are "currently restricted to synchronous I/O" [8]. Microsoft "highly recommend[s] that each of the communication channels is serviced on a separate thread" to avoid deadlocks [11]. portable-pty exposes blocking `Read`/`Write` [13]. So, per terminal:

1. **Reader:** a dedicated `std::thread` running `read()` into an 8-64 KiB buffer, with the UTF-8 carry from §3 producing `String`s, then `tokio::sync::mpsc::Sender::blocking_send`. Use a **bounded** channel. When the consumer falls behind, the reader blocks, and the PTY then applies backpressure to the shell. This is something node-pty does not do by default: its `handleFlowControl` is "(EXPERIMENTAL) ... false by default" [2]. Do not use `spawn_blocking` for this loop. Tokio says such tasks "cannot be aborted" and to "use dedicated threads for long-lived or persistent blocking workloads" [27].
2. **Writer:** an owner task holding `Box<dyn Write + Send>`, fed by an `mpsc` of `Vec<u8>`. Do the actual `write_all` in a dedicated thread or `spawn_blocking`, because a full input pipe blocks.
3. **Waiter:** a dedicated thread running `child.wait()`, which sends the exit through a `oneshot`. Keep a `clone_killer()` [17] or the pid for signals. On Unix, treat reader `EIO` as EOF, which portable-pty already does [20].
4. **Exit ordering:** emit `exit` only after **both** the waiter reports and the reader hits EOF. On Windows, also drop the master (`ClosePseudoConsole`) after the child exits, so the pipe closes. ConPTY "never closes the output pipe on its own" (T3 patch comment), and that is why node-pty needs its flush timer [4]. Drop the master **on a thread other than the reader**: before Windows 11 24H2, `ClosePseudoConsole` "will wait indefinitely" unless the output is drained, and must not run "on the same thread that you're reading the output pipe from" [9]. A short (~100 ms, matching T3's patch) drain-after-exit timer reproduces today's behaviour without the old 1 s delay.

## 6. Traps

1. **`PSEUDOCONSOLE_INHERIT_CURSOR` is hard-coded in portable-pty.** It passes `INHERIT_CURSOR | RESIZE_QUIRK | WIN32_INPUT_MODE` [18]. With that flag, the host "should be prepared to respond to the request for the cursor state ... Failure to do so may cause the calling application to hang" [8], and closing without answering can deadlock [11]. node-pty only sets the flag when `conptyInheritCursor` is requested [2], and T3 does not request it. A headless server with no attached client may never answer the `CSI 6 n`. Either answer DSR on the server until a client attaches, or vendor or patch portable-pty to pass `0`. Test this first on Windows x64. `RESIZE_QUIRK` and `WIN32_INPUT_MODE` are not listed on Microsoft's documented flag table [8], so their effect on xterm.js clients is **unverified**.
2. **Sideloaded `conpty.dll`.** portable-pty prefers `conpty.dll` "deployed alongside the application", via `Path::new("conpty.dll")`, over kernel32 [18]. If T3 ships node-pty's `third_party/conpty` files next to the Rust binary, behaviour silently changes. Keep the in-box ConPTY unless you choose otherwise on purpose. A relative-path DLL load is also a DLL-planting surface **(inference)**.
3. **The initial `CSI 2 J` from ConPTY** still needs T3's rewrite to `CSI 22 J`. This comes from ConPTY, not node-pty, so carry over `createWindowsInitialClearRewriter` and its tests.
4. **`TERM` on Windows.** portable-pty has no `name` option. Set `TERM=xterm-256color` in the env, as T3 already does.
5. **Env inheritance.** `CommandBuilder`'s base env includes the server's env and, on Windows, the registry env [21]. Without `env_clear()`, values T3 strips (AppImage vars, excluded keys) leak back in.
6. **Silent cwd fallback** to home [21]. Validate first.
7. **Exit signal number lost** [17]. See §3.
8. **Windows kill covers only the shell** (`TerminateProcess`) [19], while node-pty kills the whole console process list [4]. Close the pseudoconsole to take the tree down [11].
9. **Startup cancellation.** Closing a pseudoconsole while the client is still starting shows the client error dialog `0xc0000142` [11]. If a spawn is cancelled during startup, which T3 handles with `killStartingWindowsPty`, prefer `TerminateProcess` on the child first, then close.
10. **POSIX exec failure after fork.** T3 probes executability first because node-pty can return a PTY before `exec` fails (`Manager.ts:3075`). Keep the probe. Also check portable-pty's `spawn_command` error path on a bad shell before removing it **(not verified)**.
11. **`take_writer` is single-use, and dropping it sends EOF** [13]. Never drop it early on restart or reattach.
12. **`PtySize` is `u16`** [17]. Clamp client cols/rows. node-pty rejects ≤0, NaN and Infinity [3][5], so reject those first.
13. **Threading cost.** Each terminal uses 2-3 OS threads (reader, writer, waiter), and portable-pty's `WinChild` `Future` spawns a thread per pending poll [19]. Use a blocking `wait()` on one thread, not `.await` on the child, on Windows.
14. **Security.** As with node-pty, children run with the server's privileges [1]. Nothing changes here, but there is still no sandbox.
15. **Packaging wins.** A Rust PTY removes the `spawn-helper` chmod hack, the prebuild pruning, the asar-unpacked `.node`/`.dll` rules and the WSL "packaged Linux node-pty binary" failure mode (`DesktopWslEnvironment.ts:450`, `build-desktop-artifact.ts:1010-1060`).

## Sources

1. node-pty README: https://github.com/microsoft/node-pty
2. node-pty typings: https://github.com/microsoft/node-pty/blob/main/typings/node-pty.d.ts
3. node-pty `unixTerminal.ts`: https://github.com/microsoft/node-pty/blob/main/src/unixTerminal.ts
4. node-pty `windowsPtyAgent.ts`: https://github.com/microsoft/node-pty/blob/main/src/windowsPtyAgent.ts
5. node-pty `windowsTerminal.ts`: https://github.com/microsoft/node-pty/blob/main/src/windowsTerminal.ts
6. node-pty releases (PR #885 deferred connect, #898 conpty update, #943 conout deadlock): https://github.com/microsoft/node-pty/releases
7. Node.js streams, `readable.setEncoding`: https://nodejs.org/api/stream.html#readablesetencodingencoding
8. Microsoft, CreatePseudoConsole: https://learn.microsoft.com/en-us/windows/console/createpseudoconsole
9. Microsoft, ClosePseudoConsole: https://learn.microsoft.com/en-us/windows/console/closepseudoconsole
10. Microsoft, ResizePseudoConsole: https://learn.microsoft.com/en-us/windows/console/resizepseudoconsole
11. Microsoft, Creating a Pseudoconsole session: https://learn.microsoft.com/en-us/windows/console/creating-a-pseudoconsole-session
12. portable-pty docs.rs: https://docs.rs/portable-pty/latest/portable_pty/
13. `MasterPty`: https://docs.rs/portable-pty/latest/portable_pty/trait.MasterPty.html
14. `Child`: https://docs.rs/portable-pty/latest/portable_pty/trait.Child.html
15. `CommandBuilder`: https://docs.rs/portable-pty/latest/portable_pty/cmdbuilder/struct.CommandBuilder.html
16. `ExitStatus`: https://docs.rs/portable-pty/latest/portable_pty/struct.ExitStatus.html
17. wezterm `pty/src/lib.rs`: https://github.com/wezterm/wezterm/blob/main/pty/src/lib.rs
18. wezterm `pty/src/win/pseudocon.rs`: https://github.com/wezterm/wezterm/blob/main/pty/src/win/pseudocon.rs
19. wezterm `pty/src/win/mod.rs`: https://github.com/wezterm/wezterm/blob/main/pty/src/win/mod.rs
20. wezterm `pty/src/unix.rs`: https://github.com/wezterm/wezterm/blob/main/pty/src/unix.rs
21. wezterm `pty/src/cmdbuilder.rs`: https://github.com/wezterm/wezterm/blob/main/pty/src/cmdbuilder.rs
22. portable-pty `Cargo.toml`: https://github.com/wezterm/wezterm/blob/main/pty/Cargo.toml
23. pty-process docs.rs: https://docs.rs/pty-process/latest/pty_process/
24. pty-process `Cargo.toml` (GitHub mirror of git.tozt.net): https://github.com/doy/pty-process/blob/main/Cargo.toml
25. winpty-rs docs.rs: https://docs.rs/winpty-rs/latest/winptyrs/
26. alacritty_terminal `tty`: https://docs.rs/alacritty_terminal/latest/alacritty_terminal/tty/index.html and `Cargo.toml`: https://github.com/alacritty/alacritty/blob/master/alacritty_terminal/Cargo.toml
27. tokio `spawn_blocking`: https://docs.rs/tokio/latest/tokio/task/fn.spawn_blocking.html
28. std `Utf8Error` / `String::from_utf8_lossy`: https://doc.rust-lang.org/std/str/struct.Utf8Error.html, https://doc.rust-lang.org/std/string/struct.String.html#method.from_utf8_lossy
