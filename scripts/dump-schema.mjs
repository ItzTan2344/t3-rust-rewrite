// Writes app/schemas/statev2_head.json from a database the original created at the pinned head
// (app/src/persistence.rs applies it to an empty database instead of replaying 130 migrations).
// Usage, from the repo root, with Node 26: rust/.node26/node.exe rust/scripts/dump-schema.mjs <statev2.sqlite>
import { copyFileSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { DatabaseSync } from "node:sqlite";

const source = process.argv[2];
if (!source) throw new Error("usage: dump-schema.mjs <statev2.sqlite>");
// A copy, so a database in use is never opened read-write (it may hold a WAL).
const copy = join(mkdtempSync(join(tmpdir(), "t3-schema-dump-")), "head.sqlite");
copyFileSync(source, copy);
const db = new DatabaseSync(copy);
db.exec("PRAGMA wal_checkpoint(TRUNCATE)");
const rows = db.prepare("SELECT type, name, tbl_name AS tbl, sql FROM sqlite_schema ORDER BY rowid").all();
// FTS5 makes its shadow tables itself; SQLite owns `sqlite_*` tables.
const virtual = rows.filter((r) => /^CREATE VIRTUAL TABLE/i.test(r.sql ?? "")).map((r) => r.name);
const objects = rows
  .filter((r) => r.sql !== null && !r.name.startsWith("sqlite_") && !(r.type === "table" && virtual.some((v) => r.name.startsWith(`${v}_`))))
  .map(({ type, name, tbl, sql }) => ({ type, name, tbl, sql }));
const migrations = db.prepare("SELECT migration_id AS id, name FROM effect_sql_migrations ORDER BY migration_id").all().map((m) => ({ id: m.id, name: m.name }));
const table = db.prepare("SELECT sql FROM sqlite_schema WHERE name = 'effect_sql_migrations'").get().sql;
const out = resolve(import.meta.dirname, "../app/schemas/statev2_head.json");
writeFileSync(out, `${JSON.stringify({ migrationsTable: table, migrations, objects }, null, 1)}\n`);
console.log(`${objects.length} objects, ${migrations.length} migrations (head ${migrations.at(-1).id}) -> ${out}`);
