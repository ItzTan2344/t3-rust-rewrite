// Starts the original t3 server on PORT with a fresh, throwaway data dir (never ~/.t3, ADR-004).
// Runs the CLI in this process (as bin.ts does), so killing this process kills the server too.
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { pathToFileURL } from "node:url";

const port = process.env.PORT;
if (!port) throw new Error("PORT is required");
// T3_PORT_HOME: an empty folder to use in place of a fresh temp one (the front door sets it, ADR-017).
const baseDir = process.env.T3_PORT_HOME ?? mkdtempSync(join(tmpdir(), "t3-port-record-"));
const bin = resolve(import.meta.dirname, "../../apps/server/src/bin.ts");
process.env.T3CODE_HOME = baseDir;
// No product analytics to ingest.t3.codes from port runs (also turns off relay tracing).
process.env.DO_NOT_TRACK = "1";
process.argv = [process.argv[0], bin, "serve", "--port", port, "--host", "127.0.0.1", "--no-browser", "--base-dir", baseDir];
const { runCliCommand } = await import(pathToFileURL(resolve(import.meta.dirname, "../../apps/server/src/binMain.ts")).href);
await runCliCommand();
