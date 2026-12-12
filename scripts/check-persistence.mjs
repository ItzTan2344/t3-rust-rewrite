// Differential check of app/src/persistence.rs: a database Rust builds from nothing must match
// databases the original created (schema text, shadow tables, migration rows, pragmas).
// Usage, from the repo root, with Node 26: rust/.node26/node.exe rust/scripts/check-persistence.mjs [original.sqlite ...]
import { execFileSync } from "node:child_process";
import { copyFileSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { isDeepStrictEqual } from "node:util";
import { DatabaseSync } from "node:sqlite";

const root = resolve(import.meta.dirname, "..");
const originals = process.argv.length > 2
  ? process.argv.slice(2)
  : ["authed/fixture-home", "authed/fixture-home-http"].map((d) => join(root, d, "userdata/statev2.sqlite"));
const dir = mkdtempSync(join(tmpdir(), "t3-persistence-check-"));
const built = join(dir, "rust.sqlite");
const describe = (file) => {
  // A copy, so the original's WAL and the file itself are never touched.
  const copy = join(dir, `${Math.random().toString(36).slice(2)}.sqlite`);
  copyFileSync(file, copy);
  const db = new DatabaseSync(copy);
  db.exec("PRAGMA wal_checkpoint(TRUNCATE)");
  const schema = db.prepare("SELECT type, name, tbl_name, sql FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name").all().map((r) => ({ ...r }));
  const migrations = db.prepare("SELECT migration_id, name FROM effect_sql_migrations ORDER BY migration_id").all().map((r) => ({ ...r }));
  const pragma = (p) => Object.values(db.prepare(`PRAGMA ${p}`).get())[0];
  const pragmas = Object.fromEntries(["auto_vacuum", "user_version", "application_id", "journal_mode", "foreign_keys"].map((p) => [p, pragma(p)]));
  // FTS5 is usable: the trigram index accepts and finds a row.
  db.exec("INSERT INTO orchestration_v2_message_search(rowid, text) VALUES (1, 'hello world')");
  const found = db.prepare("SELECT rowid FROM orchestration_v2_message_search WHERE orchestration_v2_message_search MATCH '\"hello\"'").all().length;
  db.close();
  return { schema, migrations, pragmas, found };
};
try {
  execFileSync("cargo", ["test", "--release", "--quiet", "--manifest-path", join(root, "app/Cargo.toml"), "build_database_for_comparison", "--", "--ignored"], {
    stdio: "inherit",
    env: { ...process.env, T3_PERSISTENCE_OUT: built },
  });
  const rust = describe(built);
  if (rust.found !== 1) { console.log(`FAIL the FTS5 index found ${rust.found} rows, not 1`); process.exitCode = 1; }
  let failed = 0;
  for (const file of originals) {
    const original = describe(file);
    for (const key of ["schema", "migrations"]) {
      if (!isDeepStrictEqual(rust[key], original[key])) {
        failed++;
        const a = JSON.stringify(rust[key]), b = JSON.stringify(original[key]);
        let i = 0;
        while (a[i] === b[i]) i++;
        console.log(`FAIL ${file}: ${key} differs near ${a.slice(Math.max(0, i - 60), i + 80)} | ${b.slice(Math.max(0, i - 60), i + 80)}`);
      }
    }
    // The `foreign_keys` pragma is per connection, so only the file-level ones compare.
    for (const p of ["auto_vacuum", "user_version", "application_id"])
      if (rust.pragmas[p] !== original.pragmas[p]) { failed++; console.log(`FAIL ${file}: pragma ${p} ${rust.pragmas[p]} vs ${original.pragmas[p]}`); }
  }
  console.log(`${rust.schema.length} objects, ${rust.migrations.length} migrations; ${originals.length - Math.min(failed, originals.length)}/${originals.length} originals match`);
  process.exitCode = failed ? 1 : 0;
} finally {
  rmSync(dir, { recursive: true, force: true });
}
