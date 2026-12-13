# Setup for agents

Read this before you touch the repository. It gets a fresh machine from nothing to a passing check. For where the port stands and why it was built this way, read [MAP.md](MAP.md) and [DECISIONS.md](DECISIONS.md) next.

## What this repository is

This repository holds a Rust port of the [T3 Code](https://github.com/pingdotgg/t3code) server, checked piece by piece against the original. It does not stand alone. It is the `rust/` folder inside a T3 Code checkout, and its scripts import the original's TypeScript through `../../apps/...` and `../../packages/...`. If you clone it anywhere else, nothing runs.

Scope is local, self-hosted use only. Features dropped from the port are listed in DECISIONS.md (ADR-015, ADR-030 to ADR-034). Do not port them back.

## Prerequisites

- Git, and a POSIX shell (Git Bash on Windows) for the commands below.
- A Rust toolchain through rustup (stable) with `cargo` and `clippy`.
- [Vite+](https://viteplus.dev) (`vp`), which installs T3 Code's dependencies and provides Node 26.13.1. Run the original and the check scripts on that Node, not a system Node: the SQLite version and the recordings depend on it.
- Optional: the [rust-anything](https://crates.io/crates/rust-anything) CLI or MCP server, which the per-unit `*-rs/` crates were built with.
- Optional: a signed-in Claude Code CLI. You need it only to seed the logged-in HTTP fixture (see below).

## Clone

```sh
git clone https://github.com/pingdotgg/t3code
cd t3code
git checkout -b port c0eed7328d   # v0.1.14: every recording was made from this commit. Do not move it.
git clone https://github.com/ItzTan2344/t3-rust-rewrite rust
vp i                              # T3 Code's dependencies
cp -r rust/scripts/oracle-src/apps rust/scripts/oracle-src/packages .
```

The last line copies the entry and oracle files that the check scripts import into the original's tree. Copy only `apps` and `packages`: copying all of `oracle-src/.` would overwrite T3 Code's `README.md`. These copies stay untracked in the outer checkout. Never commit or push them to `pingdotgg/t3code`. If you change one, change it in `rust/scripts/oracle-src/` and commit it here.

Link Node 26 into `rust/.node26`. The link is gitignored, so no user path gets committed. On Windows, in `cmd` from `rust/`:

```bat
mklink /J .node26 "%LOCALAPPDATA%\vite-plus\data\js_runtime\node\26.13.1"
```

On macOS or Linux, symlink `.node26` to the folder that holds the same Node binary under Vite+'s data directory. Scripts call `rust/.node26/node.exe`, so on those systems you may need to adjust that path.

## Verify the setup

Run these from the `t3code` root unless noted:

```sh
(cd rust/app && cargo test && cargo clippy --all-targets)
rust/.node26/node.exe rust/scripts/check-dispatch.mjs
```

Every `scripts/check-*.mjs` is a differential check: it runs the original and Rust on the same input and fails on any difference. The usage comment at the top of each script gives its exact command. Each unit crate (`*-rs/`) has its own `cargo test` and a recorded `cases.jsonl`.

The HTTP and WebSocket replays are described in MAP.md under "Front door". For example:

```sh
node rust/scripts/ws-record.mjs replay rust/authed/ws -- <server command>
```

## Logged-in fixtures (per machine)

The logged-in cases need a throwaway login that is never committed (ADR-014). The README has the full steps. In short:

1. Run `node rust/scripts/mint-auth-fixture.mjs`, which writes `authed/fixture-home/` and `authed/session-cookie.txt`.
2. Run `T3_SEED_CLAUDE=1 node rust/scripts/seed-http-fixture.mjs`, which writes `authed/fixture-home-http/` and uses your own Claude sign-in. Then update the history cursor in `authed/inputs.template.jsonl`.
3. Set up the `session-cookie` git filter from the README, inside `rust/`. Commits hold `{{SESSION_COOKIE}}`, never a real cookie.
4. Run `git checkout -- authed/rust/app-cases/http`, or record again.

Cases that record the installed Claude Code version break when the CLI updates. MAP.md gives the command to record them again.

## Rules for contributing

- Port one unit at a time. A unit counts as done only after its differential check passes and a deliberate mutation of the Rust code makes that check fail.
- The original is the reference. Never edit T3 Code's own sources to make a check pass.
- Record every decision as an ADR in DECISIONS.md, and update MAP.md when a unit's state changes.
- Before every push, scan the diff for secrets, session cookies and personal emails. Commit with a GitHub no-reply address.
- Work on a branch, merge it into `main`, and push `main` to `origin` (`ItzTan2344/t3-rust-rewrite`). Push nothing to `pingdotgg/t3code`.
