// Starts the original t3 server in desktop mode on PORT, the way the Electron app does (ADR-014):
// a bootstrap line on a file descriptor with a fixed desktopBootstrapToken. Never uses ~/.t3 (ADR-004).
// Usage: serve-original-desktop.mjs [fixture-dir]: a state folder (relative to cwd) copied into a
// fresh temp folder per start; an empty folder when omitted.
// T3_KEEP_HOME: use this folder in place, no copy (only mint-auth-fixture.mjs sets it).
// T3_PORT_HOME: an empty folder to use in place of a fresh temp one (the front door sets it, ADR-017).
import { cpSync, mkdirSync, mkdtempSync, openSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { pathToFileURL } from "node:url";

// Same value in mint-auth-fixture.mjs. Throwaway: it only opens fixture state folders.
const BOOTSTRAP_TOKEN = "rust-anything-recording-bootstrap-token-v1";

const port = process.env.PORT;
if (!port) throw new Error("PORT is required");
const home = process.env.T3_KEEP_HOME ?? process.env.T3_PORT_HOME ?? mkdtempSync(join(tmpdir(), "t3-port-record-desktop-"));
const fixture = process.argv[2];
if (fixture && !process.env.T3_KEEP_HOME) cpSync(resolve(fixture), home, { recursive: true });
const bootstrapFile = join(mkdtempSync(join(tmpdir(), "t3-port-bootstrap-")), "bootstrap.json");
writeFileSync(
  bootstrapFile,
  JSON.stringify({
    mode: "desktop",
    noBrowser: true,
    port: Number(port),
    t3Home: home,
    host: "127.0.0.1",
    desktopBootstrapToken: BOOTSTRAP_TOKEN,
    tailscaleServeEnabled: false,
    tailscaleServePort: 443,
  }) + "\n",
);
const fd = openSync(bootstrapFile, "r");
// T3CODE_HOME outranks the bootstrap's t3Home; pin it so an inherited value can't point at ~/.t3.
process.env.T3CODE_HOME = home;
// No product analytics to ingest.t3.codes from port runs (also turns off relay tracing).
process.env.DO_NOT_TRACK = "1";
// Provider probes read sign-ins under the user's home (~/.claude, ~/.codex): live, personal and
// different per run. An empty home makes them answer as a machine with no sign-ins.
const userHome = join(home, "user-home");
mkdirSync(userHome, { recursive: true });
process.env.HOME = userHome;
process.env.USERPROFILE = userHome;
// Codex finds the profile folder through Windows, not USERPROFILE, so pin its homes too.
process.env.CODEX_HOME = join(userHome, ".codex");
process.env.CLAUDE_CONFIG_DIR = join(userHome, ".claude");
const bin = resolve(import.meta.dirname, "../../apps/server/src/bin.ts");
process.argv = [process.argv[0], bin, "--bootstrap-fd", String(fd)];
const { runCliCommand } = await import(pathToFileURL(resolve(import.meta.dirname, "../../apps/server/src/binMain.ts")).href);
await runCliCommand();
