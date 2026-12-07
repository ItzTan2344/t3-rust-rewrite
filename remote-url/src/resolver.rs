//! `apps/server/src/project/RepositoryIdentityResolver.ts`: a project's repository
//! identity from its git remotes, without the original's caches (ADR-023).

use std::sync::LazyLock;

use codec_rs::js::js_trim;
use icu_collator::options::CollatorOptions;
use icu_collator::{Collator, CollatorBorrowed};
use icu_locale::locale;
use indexmap::IndexMap;
use regex::Regex;
use serde_json::{Map, Value, json};

use crate::clone::strip as without_remote_url_credentials;
use crate::git::{canonical_path, normalize};
use crate::host::remote_host;
use crate::registry::{public_host, recognize, repository_key, repository_path};
use crate::scp::is_ssh_remote;

/// What a process run answered; `None` from [`World::run`] is a run that failed to start.
pub struct Output {
    pub code: Option<i64>,
    pub stdout: String,
    pub timed_out: bool,
}

/// The file system and processes the resolver reads.
pub trait World {
    /// `stat` says it is a directory; a missing path is not, any other failure counts as one.
    fn is_folder(&self, cwd: &str) -> bool;
    /// `cwd/entry` exists, or is a link (even to nothing); a failed check counts as present.
    fn has_entry(&self, cwd: &str, entry: &str) -> bool;
    fn run(&self, command: &str, args: &[String]) -> Option<Output>;
}

struct CacheKey {
    root_path: String,
    is_bare: bool,
}

fn args(parts: &[&str]) -> Vec<String> {
    parts.iter().map(|part| (*part).to_string()).collect()
}

fn cache_key(world: &impl World, cwd: &str) -> Option<CacheKey> {
    // `git -C` cannot enter a missing folder or a file, so every probe below would fail.
    if !world.is_folder(cwd) {
        return None;
    }
    let top = world.run("git", &args(&["-C", cwd, "rev-parse", "--show-toplevel"]))?;
    if top.timed_out {
        return None;
    }
    if top.code == Some(0) {
        // Git appends LF on every platform; a preceding CR belongs to the path.
        let root = top.stdout.strip_suffix('\n').unwrap_or(&top.stdout);
        return (!root.is_empty()).then(|| CacheKey {
            root_path: root.to_string(),
            is_bare: false,
        });
    }
    for (git_dir, entry) in [(".", "HEAD"), (".git", ".git")] {
        if !world.has_entry(cwd, entry) {
            continue;
        }
        let dir = format!("--git-dir={git_dir}");
        let bare = world.run(
            "git",
            &args(&[
                "-C",
                cwd,
                &dir,
                "rev-parse",
                "--is-bare-repository",
                "--absolute-git-dir",
            ]),
        )?;
        if bare.timed_out {
            return None;
        }
        if bare.code != Some(0) {
            continue;
        }
        let (is_bare, rest) = bare.stdout.split_once('\n').unwrap_or((&bare.stdout, ""));
        let root = rest.strip_suffix('\n').unwrap_or(rest);
        // A checkout's .git directory contains remotes but is not a project root.
        return (is_bare == "true" && !root.is_empty()).then(|| CacheKey {
            root_path: root.to_string(),
            is_bare: true,
        });
    }
    None
}

fn is_recognized(url: &str) -> Result<bool, String> {
    Ok(recognize(url)?.is_some_and(|provider| provider.kind != "unknown"))
}

static SCHEME: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Za-z][A-Za-z0-9+.\-]*://").unwrap());
static DRIVE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^[A-Za-z]:[\\/]").unwrap());

// Local paths such as GitButler's gb-local=. would give unrelated repos the same identity.
fn is_local_remote(url: &str) -> bool {
    if url
        .get(..5)
        .is_some_and(|scheme| scheme.eq_ignore_ascii_case("file:"))
    {
        return true;
    }
    if SCHEME.is_match(url) {
        return false;
    }
    if DRIVE.is_match(url) {
        return true;
    }
    let colon = url.find(':');
    let slash = url.find(['/', '\\']);
    colon.is_none() || slash.is_some_and(|slash| colon.is_some_and(|colon| slash < colon))
}

// `github:owner/repo` reads as scp syntax with a dotless host; an explicit `https://gitlab/` does not.
fn is_instead_of_shorthand(url: &str) -> bool {
    !SCHEME.is_match(url) && remote_host(url).is_some_and(|remote| !remote.hostname.contains('.'))
}

static CONFIGURED_URL: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^remote\.([^ ]+)\.url ([^\n\r\x{2028}\x{2029}]+)$").unwrap());

fn configured_remote_urls(config: &str) -> IndexMap<String, String> {
    let mut urls = IndexMap::new();
    for line in config.split('\n') {
        // Git fetches from the first of several configured URLs.
        if let Some(m) = CONFIGURED_URL.captures(line) {
            urls.entry(m[1].to_string())
                .or_insert_with(|| m[2].to_string());
        }
    }
    urls
}

static FETCH_LINE: LazyLock<Regex> = LazyLock::new(|| {
    let dot = r"[^\n\r\x{2028}\x{2029}]";
    let s = r"[\t\n\x0B\x0C\r \x{a0}\x{1680}\x{2000}-\x{200a}\x{2028}\x{2029}\x{202f}\x{205f}\x{3000}\x{feff}]";
    Regex::new(&format!(
        r"^([^\t]+)\t({dot}+) \((fetch|push)\)(?:{s}+\[[^\]]+\])?$"
    ))
    .unwrap()
});

fn remote_fetch_urls(
    stdout: &str,
    configured: &IndexMap<String, String>,
) -> Result<IndexMap<String, String>, String> {
    let mut remotes = IndexMap::new();
    for line in stdout
        .split('\n')
        .map(|line| line.strip_suffix('\r').unwrap_or(line))
    {
        // Git uses a tab before the URL and one space before the direction; both can occur in URLs.
        let Some(m) = FETCH_LINE.captures(line) else {
            continue;
        };
        let (name, fetch_url, direction) = (&m[1], &m[2], &m[3]);
        let remote_url = match configured.get(name) {
            Some(url)
                if is_recognized(url)?
                    && !(is_instead_of_shorthand(url) && is_recognized(fetch_url)?) =>
            {
                url.as_str()
            }
            _ => fetch_url,
        };
        if direction != "fetch" || remote_url.is_empty() || is_local_remote(remote_url) {
            continue;
        }
        // The identity names the remote, not the login used to reach it.
        remotes.insert(name.to_string(), without_remote_url_credentials(remote_url));
    }
    Ok(remotes)
}

static MARK: LazyLock<Regex> = LazyLock::new(|| {
    let s = r"\t\n\x0B\x0C\r \x{a0}\x{1680}\x{2000}-\x{200a}\x{2028}\x{2029}\x{202f}\x{205f}\x{3000}\x{feff}";
    Regex::new(&format!(
        r"^remote\.([^\n\r\x{{2028}}\x{{2029}}]+)\.gh-resolved[{s}]+([^{s}]+)$"
    ))
    .unwrap()
});

type Remote = (String, String);

// `gh repo set-default` marks one remote with `base`, or with OWNER/REPO for a parent repository.
fn marked_remote(remotes: &IndexMap<String, String>, resolved: &str) -> Option<Remote> {
    let marks: Vec<(String, String, String)> = resolved
        .split('\n')
        .filter_map(|line| {
            let m = MARK.captures(js_trim(line))?;
            let url = remotes.get(&m[1])?;
            Some((m[1].to_string(), url.clone(), m[2].to_string()))
        })
        .collect();
    // gh's choice is ambiguous with several marks.
    let [(name, url, value)] = marks.as_slice() else {
        return None;
    };
    if value == "base" {
        return Some((name.clone(), url.clone()));
    }
    // Compare hosts with HTTP ports kept: one hostname can serve separate forges on two ports.
    let host = remote_host(url).map(|remote| remote.host);
    let marked_path = value.to_lowercase();
    remotes
        .iter()
        .find(|(_, candidate)| {
            remote_host(candidate).map(|remote| remote.host) == host
                && normalize(candidate)
                    .split_once('/')
                    .map_or("", |(_, path)| path)
                    == marked_path
        })
        .filter(|(name, url)| !name.is_empty() && !url.is_empty())
        .map(|(name, url)| (name.clone(), url.clone()))
}

static COLLATOR: LazyLock<CollatorBorrowed<'static>> = LazyLock::new(|| {
    // Node's default `localeCompare`: en-US, tertiary strength.
    Collator::try_new(locale!("en-US").into(), CollatorOptions::default())
        .expect("compiled collation data includes en-US")
});

fn primary_remote(remotes: &IndexMap<String, String>, resolved: &str) -> Option<Remote> {
    if let Some(marked) = marked_remote(remotes, resolved) {
        return Some(marked);
    }
    for preferred in ["upstream", "origin"] {
        if let Some(url) = remotes.get(preferred).filter(|url| !url.is_empty()) {
            return Some((preferred.to_string(), url.clone()));
        }
    }
    let mut sorted: Vec<_> = remotes.iter().collect();
    sorted.sort_by(|(left, _), (right, _)| COLLATOR.compare(left, right));
    let (name, url) = sorted.first()?;
    (!name.is_empty() && !url.is_empty()).then(|| ((*name).clone(), (*url).clone()))
}

fn repository_path_of(canonical_key: &str, remote_url: &str) -> String {
    let canonical = canonical_key
        .split_once('/')
        .map_or("", |(_, path)| path)
        .to_string();
    let Some(display) = repository_path(Some(remote_url)) else {
        return canonical;
    };
    // A host that names repositories literally keeps the `.git` the display path drops.
    let target = canonical_path(&canonical);
    [display.clone(), format!("{display}.git")]
        .into_iter()
        .find(|path| canonical_path(path) == target)
        .unwrap_or(canonical)
}

// A leading `-` on the user or host would be read by ssh as an option.
static SSH_REMOTE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^((?:ssh://)?)((?:[^\-@/:][^@/:]*@)?)([A-Za-z0-9][A-Za-z0-9._\-]*)([:/](?s:.*))$")
        .unwrap()
});
static SSH_HOST_NAME: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[a-z0-9][a-z0-9.\-]*$").unwrap());
static IPV4: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^[0-9.]+$").unwrap());

/// Keys an SSH remote by the host its ssh config alias points at (`ssh -G` opens no connection).
fn ssh_resolved_remote_url(world: &impl World, remote_url: &str) -> String {
    let caps = if is_ssh_remote(remote_url) {
        SSH_REMOTE.captures(js_trim(remote_url))
    } else {
        None
    };
    let Some(m) = caps else {
        return remote_url.to_string();
    };
    let (scheme, user, host, rest) = (&m[1], &m[2], &m[3], &m[4]);
    if public_host(host).is_some() {
        return remote_url.to_string();
    }
    let Some(result) = world.run("ssh", &args(&["-G", &format!("{user}{host}")])) else {
        return remote_url.to_string();
    };
    if result.code != Some(0) {
        return remote_url.to_string();
    }
    let host_name = result
        .stdout
        .split('\n')
        .find_map(|line| line.strip_prefix("hostname "))
        .map(|name| js_trim(name).to_lowercase());
    match host_name {
        Some(name)
            if SSH_HOST_NAME.is_match(&name)
                && !IPV4.is_match(&name)
                && name != host.to_lowercase()
                && !(host.contains('.') && public_host(&name).is_none()) =>
        {
            format!("{scheme}{user}{name}{rest}")
        }
        _ => remote_url.to_string(),
    }
}

fn origin_of(origin_url: Option<&str>, origin_key_url: &str, canonical_key: &str) -> Option<Value> {
    let origin_url = origin_url.filter(|url| !url.is_empty())?;
    let origin_key = repository_key(origin_key_url);
    if origin_key == canonical_key {
        return None;
    }
    let display = repository_path_of(&origin_key, origin_url);
    let mut origin = Map::new();
    origin.insert("canonicalKey".into(), json!(origin_key));
    origin.insert("remoteUrl".into(), json!(origin_url));
    if !display.is_empty() {
        origin.insert("displayName".into(), json!(display));
    }
    Some(Value::Object(origin))
}

/// The identity of the repository at `cwd`, as the original's `resolve(cwd)` answers on a cold
/// cache, or `None`. `Err` where the original's remote parsing throws.
pub fn resolve(world: &impl World, cwd: &str) -> Result<Option<Value>, String> {
    let Some(key) = cache_key(world, cwd) else {
        return Ok(None);
    };
    let git = |rest: &[&str]| {
        let mut all = vec!["-C", key.root_path.as_str()];
        if key.is_bare {
            all.push("--git-dir=.");
        }
        all.extend_from_slice(rest);
        world.run("git", &args(&all))
    };
    let remote_v = git(&["remote", "-v"]);
    let config = git(&["config", "--get-regexp", r"^remote\..*\.(url|gh-resolved)$"]);
    let Some(remote_v) = remote_v.filter(|out| out.code == Some(0)) else {
        return Ok(None);
    };
    // Exits 1 when no key matches.
    let resolved = config
        .filter(|out| out.code == Some(0))
        .map_or(String::new(), |out| out.stdout);
    let remotes = remote_fetch_urls(&remote_v.stdout, &configured_remote_urls(&resolved))?;
    let Some((remote_name, remote_url)) = primary_remote(&remotes, &resolved) else {
        return Ok(None);
    };
    let origin_url = remotes.get("origin").map(String::as_str);
    let key_url = ssh_resolved_remote_url(world, &remote_url);
    let origin_key_url = match origin_url {
        Some(url) if url != remote_url => ssh_resolved_remote_url(world, url),
        _ => key_url.clone(),
    };
    let canonical_key = repository_key(&key_url);
    let provider = recognize(&remote_url)?;
    let path = repository_path_of(&canonical_key, &remote_url);
    let segments: Vec<&str> = path
        .split('/')
        .filter(|segment| !segment.is_empty())
        .collect();
    let mut identity = Map::new();
    identity.insert("canonicalKey".into(), json!(canonical_key));
    identity.insert(
        "locator".into(),
        json!({"source": "git-remote", "remoteName": remote_name, "remoteUrl": remote_url}),
    );
    identity.insert("rootPath".into(), json!(key.root_path));
    if !path.is_empty() {
        identity.insert("displayName".into(), json!(path));
    }
    if let Some(provider) = provider {
        identity.insert("provider".into(), json!(provider.kind));
    }
    if let Some(owner) = segments.first() {
        identity.insert("owner".into(), json!(owner));
    }
    if let Some(name) = segments.last() {
        identity.insert("name".into(), json!(name));
    }
    if let Some(origin) = origin_of(origin_url, &origin_key_url, &canonical_key) {
        identity.insert("origin".into(), origin);
    }
    Ok(Some(Value::Object(identity)))
}
