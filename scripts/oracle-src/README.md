# Oracle sources

Entry and oracle files the port scripts import from inside the t3code checkout.
They live here so they are versioned; each path mirrors its place in t3code.
Before running a check script, copy them back: `cp -r scripts/oracle-src/. ../` (from `rust/`).

`threadSearchOracle.ts` is temporary: delete it at the search cut-over.
