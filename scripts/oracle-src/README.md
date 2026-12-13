# Oracle sources

Entry and oracle files the port scripts import from inside the t3code checkout.
They live here so they are versioned; each path mirrors its place in t3code.
Before running a check script, copy them back: `cp -r scripts/oracle-src/apps scripts/oracle-src/packages ../` (from `rust/`; copying `.` would overwrite t3code's README).
This is the only copy: an older `rust/scaffold` held newer files and was merged in (2026-12-13).

`threadSearchOracle.ts` is temporary: delete it at the search cut-over.
