//! subscribeServerLifecycle (ws.ts) for a desktop-mode original: the `welcome` and `ready` events
//! its startup published (serverRuntimeStartup.ts), rebuilt in Rust (ADR-029).
//!
//! The original holds every HTTP request, the `/ws` upgrade included, until commands are ready,
//! and publishes `ready` right after that, so once the front door's readiness probe answers both
//! events are out. `ready.at` is the moment Rust saw the probe answer. Nothing is published after
//! `ready` except the legacy V1 migration's `complete`; a startup that had legacy imports pending
//! is left to the original.

use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use codec_rs::js::js_trim;
use serde_json::{Map, Value, json};

/// ws.ts streams `rpcInitialItems(snapshot.events)`: one chunk, sorted by sequence.
static EVENTS: OnceLock<Value> = OnceLock::new();

/// `PROVIDER_SEND_TURN_MAX_FILE_BYTES` (packages/contracts/src/chatAttachment.ts).
const MAX_UPLOAD_BYTES: u64 = 50 * 1024 * 1024;
/// `ORCHESTRATION_PROTOCOL_VERSION`.
const PROTOCOL_VERSION: u64 = 2;
/// apps/server/package.json `version`, the original this front door runs.
const SERVER_VERSION: &str = "0.1.13";
const MACHINE_KINDS: [&str; 7] = [
    "server",
    "cloud",
    "linux",
    "desktop",
    "laptop",
    "mac-mini",
    "mac-studio",
];

pub fn events() -> Option<&'static Value> {
    EVENTS.get()
}

/// GET `/.well-known/t3/environment` (http.ts `metadata.descriptor`): ServerEnvironment.getDescriptor
/// is the startup descriptor with `agentActivityPublishing` read again per request.
// shortcut: reads the secret files inline, without the original's 1 s timeout falling back to the
// last value; add one if these reads can stall (network home folders).
pub async fn descriptor_route(
    axum::extract::State(original): axum::extract::State<crate::original::Original>,
    req: axum::extract::Request,
) -> axum::response::Response {
    let environment = events().and_then(|e| e.pointer("/0/payload/environment"));
    let (Some(environment), true) = (environment, req.method() == axum::http::Method::GET) else {
        return crate::original::proxy(axum::extract::State(original), req).await;
    };
    let mut environment = environment.clone();
    let secrets = crate::auth::state_dir(&original.home).join("secrets");
    environment["capabilities"]["agentActivityPublishing"] =
        json!(agent_activity_publishing(&secrets));
    crate::auth::json(&environment, false)
}

/// Called once the original answers. `started` is an ISO time taken before it was spawned.
pub fn capture(home: &Path, cwd: &Path, started: &str) {
    match build(home, cwd, started) {
        Some(events) => {
            let _ = EVENTS.set(events);
        }
        None => eprintln!(
            "subscribeServerLifecycle stays with the original: its events could not be rebuilt"
        ),
    }
}

fn build(home: &Path, cwd: &Path, started: &str) -> Option<Value> {
    let state = crate::auth::state_dir(home);
    let db = rusqlite::Connection::open_with_flags(
        state.join("statev2.sqlite"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .ok()?;
    if legacy_import_this_start(&db, started)? {
        return None;
    }
    let cwd = process_cwd(cwd)?;
    let environment = descriptor(&state, &db, &cwd)?;
    let project_name = cwd
        .split(['/', '\\'])
        .rfind(|s| !s.is_empty())
        .unwrap_or("project")
        .to_string();
    let at = crate::schema::iso(chrono::Utc::now().timestamp_millis())?;
    let welcome = json!({
        "version": 1, "sequence": 1, "type": "welcome",
        "payload": { "environment": environment, "cwd": cwd, "projectName": project_name },
    });
    let ready = json!({
        "version": 1, "sequence": 2, "type": "ready",
        "payload": { "at": at, "environment": environment },
    });
    Some(Value::Array(vec![encode(welcome)?, encode(ready)?]))
}

/// Encodes through the contract's schema for its key order; `platform.machine` is a
/// ForwardCompatibleOptional the description cannot carry, so it goes back in after `arch`.
fn encode(mut event: Value) -> Option<Value> {
    let platform = event
        .pointer_mut("/payload/environment/platform")?
        .as_object_mut()?;
    let machine = platform.remove("machine");
    let mut out = crate::schema::schemas()
        .encode("serverLifecycleEvent", &event)
        .ok()?;
    if let Some(machine) = machine {
        out.pointer_mut("/payload/environment/platform")?
            .as_object_mut()?
            .insert("machine".into(), machine);
    }
    Some(out)
}

/// LegacyV1ThreadImporter.pendingThreadCount, as the original's startup saw it: rows still
/// pending, or imported since `started` (only startup reconciliation creates them).
fn legacy_import_this_start(db: &rusqlite::Connection, started: &str) -> Option<bool> {
    db.query_row(
        "SELECT EXISTS (
           SELECT 1 FROM projection_threads AS thread
           WHERE NOT EXISTS (
             SELECT 1
             FROM orchestration_events AS event INDEXED BY orchestration_events_v2_created_threads_idx
             WHERE event.application_event_version = 2
               AND event.aggregate_kind = 'thread'
               AND event.stream_id = thread.thread_id
               AND event.event_type = 'thread.created'
           )
         ) OR EXISTS (
           SELECT 1 FROM orchestration_v2_legacy_imports
           WHERE transcript_imported_at IS NULL
              OR transcript_imported_at >= ?1
              OR shell_imported_at >= ?1
         )",
        [started],
        |row| row.get(0),
    )
    .ok()
}

/// `path.resolve(process.cwd())` of an original started in `cwd`.
fn process_cwd(cwd: &Path) -> Option<String> {
    // getcwd(3) answers the physical path; Windows keeps the spelling it was given, made absolute.
    #[cfg(windows)]
    let path = std::path::absolute(cwd).ok()?;
    #[cfg(not(windows))]
    let path = std::fs::canonicalize(cwd).ok()?;
    let text = path.to_str()?;
    let trimmed = text.trim_end_matches(['/', '\\']);
    // A root keeps its separator, as libuv's uv_cwd does.
    Some(if trimmed.is_empty() || trimmed.ends_with(':') {
        text.to_string()
    } else {
        trimmed.to_string()
    })
}

/// ServerEnvironment.make for `mode: "desktop"` with no desktop control fd (the front door's
/// bootstrap has none): `serverSelfUpdate` is "desktop-managed" and there is no installation.
fn descriptor(state: &Path, db: &rusqlite::Connection, cwd: &str) -> Option<Value> {
    let environment_id = std::fs::read_to_string(state.join("environment-id")).ok()?;
    let environment_id = js_trim(&environment_id);
    if environment_id.is_empty() {
        return None;
    }
    // databaseMigrationHead: the build's head is recorded once startup migrated.
    let migration: Option<i64> = db
        .query_row(
            "SELECT MAX(migration_id) FROM effect_sql_migrations",
            [],
            |row| row.get(0),
        )
        .ok()?;
    let (os, arch) = platform();
    let mut platform = json!({ "os": os, "arch": arch });
    if let Some(machine) = machine_kind() {
        platform["machine"] = json!(machine);
    }
    let cwd_base = cwd.rsplit(['/', '\\']).next().unwrap_or("");
    let mut out = json!({
        "environmentId": environment_id,
        "label": label(js_trim(cwd_base)),
        "platform": platform,
        "serverVersion": SERVER_VERSION,
        "orchestrationProtocolVersion": PROTOCOL_VERSION,
        "capabilities": capabilities(os, arch, &state.join("secrets")),
    });
    out["databaseMigration"] = json!(migration?);
    Some(out)
}

fn platform() -> (&'static str, &'static str) {
    let os = match std::env::consts::OS {
        "macos" => "darwin",
        "linux" => "linux",
        "windows" => "windows",
        _ => "unknown",
    };
    let arch = match std::env::consts::ARCH {
        "aarch64" => "arm64",
        "x86_64" => "x64",
        _ => "other",
    };
    (os, arch)
}

fn capabilities(os: &str, arch: &str, secrets: &Path) -> Value {
    let mut caps = Map::new();
    for key in [
        "repositoryIdentity",
        "connectionProbe",
        "attachmentUploads",
        "accessTokenRenewal",
        "questionAttachments",
        "pullRequests",
        "pullRequestChecks",
        "issues",
        "linkedThreadRefreshes",
        "issueLinkedThreads",
        "issueTrackerAccounts",
        "sideChats",
        "vcsBranchStatus",
        "inlineMessageContext",
        "requiredWorktreeBootstrap",
        "threadSettlement",
        "threadAutoSettlement",
        "storageCleanup",
        "storageCleanupRun",
        "databaseStorage",
        "otlpEndpointCheck",
        "secretSourceCheck",
        "projectWorktreeCleanup",
        "settledWorktreeCleanup",
        "worktreesDirectory",
        "threadAutoSettlementScope",
        "threadRestartContinuation",
        "projectSettingsOverrides",
        "projectProviderInstanceOverrides",
        "threadSnooze",
        "threadForceStop",
        "hostPressure",
        "environmentThemes",
        "usageLimitSources",
        "providerWorkspaceSnapshotsOnDemand",
        "modelCatalogRefresh",
        "usagePriceOverrides",
        "usageModelAliases",
        "threadPinning",
        "threadPinReorder",
        "threadActiveReorder",
        "threadAutoSettleOptOut",
        "threadProjectFromScratch",
        "threadTitleRegeneration",
        "commandOutputStreaming",
        "threadVisitedTracking",
        "threadPullRequests",
        "threadPullRequestWatch",
        "pullRequestStackActions",
        "threadPullRequestLinking",
        "serverResolvedCommandContext",
        "threadStop",
        "threadWorkspaceMoves",
        "previewTunnelSetting",
        "environmentIcon",
        "projectCloneTracking",
        "projectOrganization",
        "ignoredFileListing",
        "ignoredFileSearch",
        "triage",
        "oneTimeSchedules",
        "freshContext",
        "scheduledTaskThreadModes",
        "npmReleaseLookup",
        "cloudVoiceTranscription",
        "serverBrowser",
        "peerLinks",
        "mcpModeLimitHeader",
        "linkFence",
        "linkThreadStream",
        "linkClientPairing",
        "linkPairingForLink",
        "threadImport",
        "mcpApprovalCodes",
        "peerLinkPairingCodes",
        "mcpHostedApproval",
        "shellThreadFamilies",
        "shellOlderSettled",
        "htmlPreviewTheme",
        "agentFeedback",
    ] {
        caps.insert(key.into(), Value::Bool(true));
    }
    caps.insert(
        "fileAttachments".into(),
        json!({ "maxUploadBytes": MAX_UPLOAD_BYTES }),
    );
    if os == "darwin" {
        caps.insert("fastWorktreeCheckout".into(), Value::Bool(true));
    }
    if os != "windows" {
        caps.insert("localServerStop".into(), Value::Bool(true));
    }
    caps.insert(
        "voiceTranscription".into(),
        Value::Bool(speech_supported(os, arch)),
    );
    caps.insert("serverSelfUpdate".into(), json!("desktop-managed"));
    caps.insert(
        "agentActivityPublishing".into(),
        Value::Bool(agent_activity_publishing(secrets)),
    );
    Value::Object(caps)
}

/// speech/platform.ts isSpeechPlatformSupported.
fn speech_supported(os: &str, arch: &str) -> bool {
    let supported = matches!(
        (os, arch),
        ("darwin", "arm64")
            | ("darwin", "x64")
            | ("windows", "x64")
            | ("linux", "x64")
            | ("linux", "arm64")
    );
    // HostProcess.LinuxLibc reads glibc from Node's process report; a musl Node has none.
    supported && (os != "linux" || !cfg!(target_env = "musl"))
}

/// cloud/config.ts readAgentActivityPublishingActive, from ServerSecretStore's files.
fn agent_activity_publishing(secrets: &Path) -> bool {
    let read = |name: &str| {
        std::fs::read(secrets.join(format!("{name}.bin")))
            .ok()
            .map(|b| String::from_utf8_lossy(&b).into_owned())
    };
    read("cloud-publish-agent-activity").as_deref() == Some("true")
        && read("cloud-relay-url").is_some_and(|s| !s.is_empty())
        && read("cloud-relay-environment-credential").is_some_and(|s| !s.is_empty())
}

fn normalize(value: &str) -> Option<String> {
    let trimmed = js_trim(value);
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

/// ServerEnvironmentLabel.ts resolveServerEnvironmentLabel.
fn label(cwd_base: &str) -> String {
    if let Some(label) = std::env::var("T3CODE_ENVIRONMENT_LABEL")
        .ok()
        .as_deref()
        .and_then(normalize)
    {
        return label;
    }
    if let Some(label) = friendly_host_label() {
        return label;
    }
    if let Some(host) = hostname().as_deref().and_then(normalize) {
        if is_wsl() {
            return match std::env::var("WSL_DISTRO_NAME")
                .ok()
                .as_deref()
                .and_then(normalize)
            {
                Some(distro) => format!("{host} WSL ({distro})"),
                None => format!("{host} WSL"),
            };
        }
        return host;
    }
    normalize(cwd_base).unwrap_or_else(|| "T3 environment".into())
}

fn friendly_host_label() -> Option<String> {
    match std::env::consts::OS {
        "macos" => probe("scutil", &["--get", "ComputerName"]),
        "linux" => {
            let from_file = std::fs::read_to_string("/etc/machine-info")
                .ok()
                .as_deref()
                .and_then(normalize)
                .and_then(|info| machine_info_value(&info, "PRETTY_HOSTNAME"));
            from_file.or_else(|| probe("hostnamectl", &["--pretty"]))
        }
        _ => None,
    }
}

fn machine_info_value(raw: &str, key: &str) -> Option<String> {
    let prefix = format!("{key}=");
    let line = raw
        .lines()
        .map(js_trim)
        .find(|l| !l.starts_with('#') && l.starts_with(&prefix))?;
    let value = js_trim(&line[prefix.len()..]);
    let quoted = value.len() >= 2
        && ((value.starts_with('"') && value.ends_with('"'))
            || (value.starts_with('\'') && value.ends_with('\'')));
    normalize(if quoted {
        &value[1..value.len() - 1]
    } else {
        value
    })
}

/// os.hostname() (gethostname).
fn hostname() -> Option<String> {
    if cfg!(target_os = "linux") {
        return std::fs::read_to_string("/proc/sys/kernel/hostname").ok();
    }
    probe("hostname", &[])
}

fn is_wsl() -> bool {
    cfg!(target_os = "linux")
        && std::fs::read_to_string("/proc/sys/kernel/osrelease")
            .is_ok_and(|r| r.to_lowercase().contains("microsoft"))
}

/// ServerEnvironmentMachine.ts detectServerEnvironmentMachineKind.
fn machine_kind() -> Option<String> {
    if let Ok(kind) = std::env::var("T3CODE_ENVIRONMENT_MACHINE_KIND")
        && MACHINE_KINDS.contains(&kind.as_str())
    {
        return Some(kind);
    }
    match std::env::consts::OS {
        "macos" => {
            let ioreg = probe("ioreg", &["-rd1", "-n", "product"]);
            let product = ioreg.as_deref().and_then(|out| {
                regex::Regex::new(r#""product-name"\s*=\s*<"([^"]+)">"#)
                    .ok()?
                    .captures(out)
                    .map(|c| c[1].to_string())
            });
            product
                .as_deref()
                .and_then(apple_kind)
                .or_else(|| apple_kind(&probe("sysctl", &["-n", "hw.model"])?))
                .map(str::to_string)
        }
        "linux" => {
            let read = |p: &str| {
                std::fs::read_to_string(p)
                    .ok()
                    .as_deref()
                    .and_then(normalize)
            };
            if read("/proc/sys/kernel/osrelease")
                .is_some_and(|r| r.to_lowercase().contains("microsoft"))
            {
                return Some("linux".into());
            }
            dmi_kind(
                read("/sys/class/dmi/id/chassis_type").as_deref(),
                read("/sys/class/dmi/id/sys_vendor").as_deref(),
                read("/sys/class/dmi/id/product_name").as_deref(),
            )
            .map(str::to_string)
        }
        _ => None,
    }
}

fn apple_kind(name: &str) -> Option<&'static str> {
    let n: String = js_trim(name).to_lowercase().split_whitespace().collect();
    if n.starts_with("macmini") {
        Some("mac-mini")
    } else if n.starts_with("macstudio") {
        Some("mac-studio")
    } else if n.starts_with("macbook") {
        Some("laptop")
    } else if n.starts_with("imac") || n.starts_with("macpro") {
        Some("desktop")
    } else {
        None
    }
}

fn dmi_kind(
    chassis: Option<&str>,
    vendor: Option<&str>,
    product: Option<&str>,
) -> Option<&'static str> {
    const VIRTUAL: [&str; 18] = [
        "qemu",
        "kvm",
        "bochs",
        "vmware",
        "virtualbox",
        "innotek",
        "xen",
        "parallels",
        "amazon ec2",
        "google compute engine",
        "digitalocean",
        "hetzner",
        "linode",
        "vultr",
        "scaleway",
        "openstack",
        "cloud",
        "virtual machine",
    ];
    let product = product.unwrap_or("");
    let both = format!("{} {product}", vendor.unwrap_or("")).to_lowercase();
    if VIRTUAL.iter().any(|m| both.contains(m)) {
        return Some("cloud");
    }
    if let Some(kind) = apple_kind(product) {
        return Some(kind);
    }
    match chassis? {
        "3" | "4" | "5" | "6" | "7" | "13" | "15" | "16" | "35" => Some("desktop"),
        "8" | "9" | "10" | "14" | "31" | "32" => Some("laptop"),
        "17" | "18" | "19" | "20" | "21" | "22" | "23" | "24" | "28" => Some("server"),
        _ => None,
    }
}

/// ProcessRunner with a 5 s timeout: trimmed stdout of a zero exit, else None.
fn probe(command: &str, args: &[&str]) -> Option<String> {
    let mut child = Command::new(command)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    let mut stdout = child.stdout.take()?;
    let reader = std::thread::spawn(move || {
        let mut out = Vec::new();
        std::io::Read::read_to_end(&mut stdout, &mut out).map(|_| out)
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    let status = loop {
        if let Some(status) = child.try_wait().ok()? {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return None;
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    let out = reader.join().ok()?.ok()?;
    if !status.success() {
        return None;
    }
    normalize(&String::from_utf8_lossy(&out))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constants_match_the_original() {
        let root = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");
        let pkg: Value = serde_json::from_str(
            &std::fs::read_to_string(format!("{root}/apps/server/package.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(pkg["version"], SERVER_VERSION);
        let chat =
            std::fs::read_to_string(format!("{root}/packages/contracts/src/chatAttachment.ts"))
                .unwrap();
        assert!(chat.contains("PROVIDER_SEND_TURN_MAX_FILE_BYTES = 50 * 1024 * 1024;"));
    }

    #[test]
    fn machine_info_and_kinds() {
        let info = "# c\nPRETTY_HOSTNAME=\"Tan's box\"\nX=1";
        assert_eq!(
            machine_info_value(info, "PRETTY_HOSTNAME").as_deref(),
            Some("Tan's box")
        );
        assert_eq!(
            machine_info_value("PRETTY_HOSTNAME=''", "PRETTY_HOSTNAME"),
            None
        );
        assert_eq!(apple_kind("Mac mini (M2)"), Some("mac-mini"));
        assert_eq!(
            dmi_kind(Some("10"), Some("LENOVO"), Some("ThinkPad")),
            Some("laptop")
        );
        assert_eq!(dmi_kind(Some("3"), Some("QEMU"), None), Some("cloud"));
        assert_eq!(dmi_kind(Some("99"), None, None), None);
    }

    #[test]
    fn legacy_imports_of_this_start_go_to_the_original() {
        let db = rusqlite::Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE projection_threads (thread_id TEXT);
             CREATE TABLE orchestration_events (application_event_version, aggregate_kind,
               stream_id, event_type);
             CREATE INDEX orchestration_events_v2_created_threads_idx
               ON orchestration_events (stream_id, event_type);
             CREATE TABLE orchestration_v2_legacy_imports (thread_id, shell_imported_at,
               transcript_imported_at);
             INSERT INTO orchestration_v2_legacy_imports VALUES
               ('old', '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:01.000Z');",
        )
        .unwrap();
        let start = "2026-12-11T00:00:00.000Z";
        assert_eq!(legacy_import_this_start(&db, start), Some(false));
        db.execute("INSERT INTO projection_threads VALUES ('v1')", [])
            .unwrap();
        assert_eq!(legacy_import_this_start(&db, start), Some(true));
        db.execute(
            "INSERT INTO orchestration_events VALUES (2, 'thread', 'v1', 'thread.created')",
            [],
        )
        .unwrap();
        assert_eq!(legacy_import_this_start(&db, start), Some(false));
        db.execute(
            "INSERT INTO orchestration_v2_legacy_imports VALUES ('v1', ?1, ?1)",
            ["2026-12-11T00:00:02.000Z"],
        )
        .unwrap();
        assert_eq!(legacy_import_this_start(&db, start), Some(true));
        db.execute("UPDATE orchestration_v2_legacy_imports SET shell_imported_at = '2026-01-02T00:00:00.000Z', transcript_imported_at = NULL WHERE thread_id = 'v1'", []).unwrap();
        assert_eq!(legacy_import_this_start(&db, start), Some(true));
        db.execute_batch("DROP INDEX orchestration_events_v2_created_threads_idx")
            .unwrap();
        assert_eq!(legacy_import_this_start(&db, start), None);
    }

    #[test]
    fn encodes_in_contract_order_with_machine() {
        let event = json!({
            "type": "ready", "version": 1, "sequence": 2,
            "payload": { "environment": {
                "label": " box ", "environmentId": "e",
                "platform": { "arch": "x64", "os": "linux", "machine": "laptop" },
                "serverVersion": "1", "capabilities": { "threadStop": true, "repositoryIdentity": true },
            }, "at": "2026-12-11T00:00:00.000Z" },
        });
        let out = encode(event).unwrap();
        assert_eq!(
            out.to_string(),
            r#"{"version":1,"sequence":2,"type":"ready","payload":{"at":"2026-12-11T00:00:00.000Z","environment":{"environmentId":"e","label":"box","platform":{"os":"linux","arch":"x64","machine":"laptop"},"serverVersion":"1","capabilities":{"repositoryIdentity":true,"threadStop":true}}}}"#
        );
    }
}
