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
```

- `app/`: the Rust front door (axum). It answers the routes ported so far and passes the rest to the original.
- `*-rs/`: ported units from `packages/shared`, each with its recorded `cases.jsonl`.
- `app-cases/`, `app-inputs/`: logged-out HTTP cases.
- `authed/`: logged-in HTTP cases (`rust/app-cases/http/`) and WebSocket RPC cases (`ws/`).
- `scripts/`: launchers for the original, the fixture minting script, the WebSocket recorder.
- `research/`: notes on Effect, SQLite, the Claude agent SDK and node-pty.

## Logged-in cases need a local fixture

`authed/fixture-home/` and `authed/session-cookie.txt` are not in the repository: they are a throwaway login made on each machine (ADR-014). Make them with `node rust/scripts/mint-auth-fixture.mjs`, then record the logged-in sets again. The recorded cases still carry the session token of the fixture they were made with. That token only works with that fixture's signing key, which never leaves the machine that made it.

## License

T3 Code is MIT licensed (source code only, not its trademarks or branding). This port follows the same license.
