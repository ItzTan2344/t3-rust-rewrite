//! A project's repository identity, resolved by running git and `ssh -G` as the original's
//! `RepositoryIdentityResolver` does (ADR-023), without its caches.

use std::io::Read;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use remote_url::resolver::{Output, World, resolve};
use serde_json::Value;

/// `processRunner.ts` defaults: 60 seconds and 8 MiB, past which the run counts as failed.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);
const DEFAULT_MAX_OUTPUT_BYTES: usize = 8 * 1024 * 1024;
const SSH_TIMEOUT: Duration = Duration::from_secs(5);
const SSH_MAX_OUTPUT_BYTES: usize = 64_000;

const REPOSITORY_SELECTORS: [&str; 6] = [
    "GIT_DIR",
    "GIT_WORK_TREE",
    "GIT_COMMON_DIR",
    "GIT_INDEX_FILE",
    "GIT_OBJECT_DIRECTORY",
    "GIT_ALTERNATE_OBJECT_DIRECTORIES",
];

fn same_name(a: &str, b: &str) -> bool {
    if cfg!(windows) {
        a.eq_ignore_ascii_case(b)
    } else {
        a == b
    }
}

/// `unsetInheritedRepositoryEnv` and `explicitBareRepositoryEnv` from `vcs/VcsProcess.ts`.
fn git_env(command: &mut Command) {
    let inherited: Vec<(String, String)> = std::env::vars().collect();
    for (name, _) in &inherited {
        if REPOSITORY_SELECTORS
            .iter()
            .any(|selector| same_name(name, selector))
        {
            command.env_remove(name);
        }
    }
    let count_keys: Vec<&(String, String)> = inherited
        .iter()
        .filter(|(name, _)| same_name(name, "GIT_CONFIG_COUNT"))
        .collect();
    let count = match count_keys.last().map(|(_, value)| value.as_str()) {
        None | Some("") => 0,
        // Git's strtoul syntax: leave an invalid count alone so git reports it.
        Some(value) => match parse_git_count(value) {
            Some(count) => count,
            None => return,
        },
    };
    for (name, _) in &count_keys {
        command.env(name, (count + 1).to_string());
    }
    command.env("GIT_CONFIG_COUNT", (count + 1).to_string());
    command.env(format!("GIT_CONFIG_KEY_{count}"), "safe.bareRepository");
    command.env(format!("GIT_CONFIG_VALUE_{count}"), "explicit");
}

/// `/^[ \t\r\n\v\f]*(?:\+?\d+|-0+)/` must match the whole value; then `parseInt`.
fn parse_git_count(value: &str) -> Option<u64> {
    let rest = value.trim_start_matches([' ', '\t', '\r', '\n', '\u{b}', '\u{c}']);
    if let Some(zeros) = rest.strip_prefix('-') {
        return (!zeros.is_empty() && zeros.bytes().all(|b| b == b'0')).then_some(0);
    }
    let digits = rest.strip_prefix('+').unwrap_or(rest);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    // shortcut: counts past u64 saturate where JS would lose precision; no real env holds one.
    Some(digits.parse().unwrap_or(u64::MAX - 1))
}

/// Runs a command with the runner's timeout and output cap; `None` where the runner fails.
fn run_capped(
    mut command: Command,
    timeout: Duration,
    max_bytes: usize,
    truncate: bool,
) -> Option<Output> {
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let mut child = command.spawn().ok()?;
    let mut stdout = child.stdout.take()?;
    let reader = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        let _ = stdout.read_to_end(&mut bytes);
        bytes
    });
    let deadline = Instant::now() + timeout;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(5)),
            Ok(None) => {
                let _ = child.kill();
                let _ = child.wait();
                return Some(Output {
                    code: None,
                    stdout: String::new(),
                    timed_out: true,
                });
            }
            Err(_) => return None,
        }
    };
    let mut bytes = reader.join().ok()?;
    if bytes.len() > max_bytes {
        if !truncate {
            return None;
        }
        bytes.truncate(max_bytes);
    }
    Some(Output {
        code: status.code().map(i64::from),
        stdout: String::from_utf8_lossy(&bytes).into_owned(),
        timed_out: false,
    })
}

struct Host;

impl World for Host {
    fn is_folder(&self, cwd: &str) -> bool {
        match std::fs::metadata(cwd) {
            Ok(metadata) => metadata.is_dir(),
            Err(error) => error.kind() != std::io::ErrorKind::NotFound,
        }
    }

    fn has_entry(&self, cwd: &str, entry: &str) -> bool {
        let path = Path::new(cwd).join(entry);
        match path.try_exists() {
            Ok(true) | Err(_) => true,
            // A symlink counts even when its target is missing.
            Ok(false) => std::fs::read_link(&path).is_ok(),
        }
    }

    fn run(&self, program: &str, args: &[String]) -> Option<Output> {
        let mut command = Command::new(program);
        command.args(args);
        if program == "git" {
            git_env(&mut command);
            run_capped(command, DEFAULT_TIMEOUT, DEFAULT_MAX_OUTPUT_BYTES, false)
        } else {
            run_capped(command, SSH_TIMEOUT, SSH_MAX_OUTPUT_BYTES, true)
        }
    }
}

/// The identity of the repository at `workspace_root`, or `None` when it has none. `Err` where
/// the original's remote parsing would throw.
pub fn resolve_identity(workspace_root: &str) -> Result<Option<Value>, String> {
    resolve(&Host, workspace_root)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_git_config_counts_as_git_does() {
        assert_eq!(parse_git_count(" +2"), Some(2));
        assert_eq!(parse_git_count("-00"), Some(0));
        assert_eq!(parse_git_count("-1"), None);
        assert_eq!(parse_git_count("2x"), None);
    }

    #[test]
    fn resolves_a_real_checkout() {
        let dir = std::env::temp_dir().join(format!("t3-identity-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let git = |args: &[&str]| {
            Command::new("git")
                .arg("-C")
                .arg(&dir)
                .args(args)
                .output()
                .unwrap()
        };
        git(&["init", "-q"]);
        git(&[
            "remote",
            "add",
            "origin",
            "git@github.com:T3Tools/t3code.git",
        ]);
        let identity = resolve_identity(dir.to_str().unwrap()).unwrap().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
        assert_eq!(identity["canonicalKey"], "github.com/t3tools/t3code");
        assert_eq!(identity["provider"], "github");
        let missing = dir.join("missing");
        assert_eq!(resolve_identity(missing.to_str().unwrap()).unwrap(), None);
    }
}
