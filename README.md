# t3-rust-rewrite

A port of the [T3 Code](https://github.com/pingdotgg/t3code) server to Rust, for local, self-hosted use. It is built one verified piece at a time with [rust-anything](https://crates.io/crates/rust-anything): each unit is checked against recorded behavior of the original before it counts as done.

Where things stand and what is next: [MAP.md](MAP.md). Decisions and their reasons: [DECISIONS.md](DECISIONS.md).

## Layout

This repository is the `rust/` folder of a T3 Code checkout. Scripts and crates reach into the original's source, so clone it beside T3 Code at the pinned commit:

```sh
git clone https://github.com/pingdotgg/t3code
cd t3code
git checkout -b port c0eed7328d   # v0.1.14, the commit every recording was made from
git clone https://github.com/ItzTan2344/t3-rust-rewrite rust
vp i                              # T3 Code's dependencies (Node 26)
cp -r rust/scaffold/packages .    # entry files some units are recorded through (delete at cut-over)
cp -r rust/scaffold/apps .
```

The original runs under Vite+'s Node 26, reached through a junction so no user profile path is committed. In `cmd`, from `rust/`:

```bat
mklink /J .node26 "%LOCALAPPDATA%\vite-plus\data\js_runtime\node\26.13.1"
```

- `app/`: the Rust front door (axum). It answers the routes ported so far and passes the rest to the original.
- `*-rs/`: ported units, each with its recorded `cases.jsonl`. `remote-url/`, `palette-search/` and `codec-rs/` are plain libraries the units share.
- `scaffold/`: entry files placed in the original's packages so registry and forge rules (ADR-023) and the palette search calls can be recorded.
- `app-cases/`, `app-inputs/`: logged-out HTTP cases.
- `authed/`: logged-in HTTP cases (`rust/app-cases/http/`) and WebSocket RPC cases (`ws/`).
- `scripts/`: launchers for the original, the fixture minting script, the WebSocket recorder.
- `research/`: notes on Effect, SQLite, the Claude agent SDK and node-pty.

## Logged-in cases need a local fixture

`authed/fixture-home/` and `authed/session-cookie.txt` are not in the repository: they are a throwaway login made on each machine (ADR-014). Make them with `node rust/scripts/mint-auth-fixture.mjs`, then `T3_SEED_CLAUDE=1 node rust/scripts/seed-http-fixture.mjs` (the HTTP set's copy, `authed/fixture-home-http/`: one empty thread and one with 11 Claude Code turns on your own sign-in; update the history cursor in `authed/inputs.template.jsonl` afterwards), then record the logged-in sets again.

The recorded cases send that session cookie, but commits hold `{{SESSION_COOKIE}}` in its place. A git filter swaps it in and out; set it up once, from `rust/`:

```sh
git config filter.session-cookie.clean "sed -E 's/t3_session_[0-9]+=eyJ[A-Za-z0-9_.-]+/{{SESSION_COOKIE}}/g'"
git config filter.session-cookie.smudge "sh -c 'c=\$(cat authed/session-cookie.txt 2>/dev/null); if [ -n \"\$c\" ]; then sed \"s|{{SESSION_COOKIE}}|\$c|g\"; else cat; fi'"
```

After minting, run `git checkout -- authed/rust/app-cases/http` (or record again) so the cases carry the new cookie.

## License

T3 Code is MIT licensed (source code only, not its trademarks or branding). This port follows the same license.
