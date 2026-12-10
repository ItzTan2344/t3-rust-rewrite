//! Orchestration reads Rust answers from the original's projection tables (`statev2.sqlite`,
//! ProjectionStore.ts). Each returns `None` when the original must answer instead: a payload that
//! decoding would change or reject, or a read that fails, so the original's errors stay its own.

use codec_rs::js::js_trim;
use rusqlite::types::Value as Sql;
use serde_json::{Value, json};
use std::path::Path;

/// TrimmedNonEmptyString (ThreadId and friends) in its decoded form: decoding would change nothing.
pub(crate) fn trimmed(value: &Value) -> Option<&str> {
    let text = value.as_str()?;
    (!text.is_empty() && js_trim(text) == text).then_some(text)
}

// shortcut: a read-only connection per call, as auth.rs does; keep one open once reads are many.
pub(crate) fn read<T>(
    home: &Path,
    f: impl FnOnce(&rusqlite::Connection) -> Option<T>,
) -> Option<T> {
    tokio::task::block_in_place(|| {
        let db = rusqlite::Connection::open_with_flags(
            crate::auth::state_dir(home).join("statev2.sqlite"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .ok()?;
        db.busy_timeout(std::time::Duration::from_secs(5)).ok()?;
        f(&db)
    })
}

/// ProjectionStore.getThreadTitles: titles of live threads (archived included) by id.
pub fn thread_titles(home: &Path, payload: &Value) -> Option<Value> {
    let ids = payload
        .get("threadIds")?
        .as_array()?
        .iter()
        .map(trimmed)
        .collect::<Option<Vec<_>>>()?;
    // shortcut: one bound parameter per id, so long lists go to the original; batch if clients send more.
    if ids.len() > 999 {
        return None;
    }
    if ids.is_empty() {
        return Some(json!({}));
    }
    let sql = format!(
        "SELECT thread_id, title FROM orchestration_v2_projection_threads \
         WHERE deleted_at IS NULL AND thread_id IN ({})",
        vec!["?"; ids.len()].join(",")
    );
    read(home, |db| {
        let mut statement = db.prepare(&sql).ok()?;
        let rows = statement
            .query_map(rusqlite::params_from_iter(&ids), |row| {
                Ok((row.get::<_, String>(0)?, Value::String(row.get(1)?)))
            })
            .ok()?
            .collect::<Result<serde_json::Map<_, _>, _>>()
            .ok()?;
        Some(Value::Object(rows))
    })
}

/// ws.ts getWorktreeThreadIds: readShellSnapshotRows({ worktreePath }) and its ids, active threads
/// first, then archived, each in the store's `updated_at, thread_id` order.
// shortcut: the original also decodes each row into a thread shell and fails the call if one does
// not decode; Rust reads only the ids. Rows are written by the original, so they decode; revisit
// when the shell decode is ported.
pub fn worktree_thread_ids(home: &Path, payload: &Value) -> Option<Value> {
    let path = trimmed(payload.get("worktreePath")?)?;
    let key = path_key(path);
    read(home, |db| {
        // The original's index-backed prefilter (ASCII-only lower), then its exact comparison.
        let mut statement = db
            .prepare(
                r"SELECT thread_id, json_extract(payload_json, '$.worktreePath'),
                    json_extract(payload_json, '$.archivedAt') IS NOT NULL
                  FROM orchestration_v2_projection_threads t
                  WHERE t.deleted_at IS NULL AND CASE WHEN json_valid(t.payload_json)
                    THEN lower(rtrim(replace(trim(json_extract(t.payload_json, '$.worktreePath')), '\', '/'), '/'))
                  END = lower(rtrim(replace(trim(?1), '\', '/'), '/'))
                  ORDER BY t.updated_at ASC, t.thread_id ASC",
            )
            .ok()?;
        let rows = statement
            .query_map([path], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Sql>(1)?,
                    row.get::<_, bool>(2)?,
                ))
            })
            .ok()?
            .collect::<Result<Vec<_>, _>>()
            .ok()?;
        let mut active = Vec::new();
        let mut archived = Vec::new();
        for (id, worktree, is_archived) in rows {
            // A non-text worktreePath would fail the original's decode: its answer.
            let Sql::Text(worktree) = worktree else {
                return None;
            };
            if path_key(&worktree) == key {
                if is_archived {
                    &mut archived
                } else {
                    &mut active
                }
                .push(Value::String(id));
            }
        }
        active.extend(archived);
        Some(json!({ "threadIds": active }))
    })
}

/// ws.ts getThreadFamily: the live (unarchived) threads sharing the given thread's root.
pub fn thread_family(home: &Path, payload: &Value) -> Option<Value> {
    let thread_id = trimmed(payload.get("threadId")?)?;
    read(home, |db| crate::shell::thread_family(db, thread_id))
}

/// ws.ts getThreadProjection: the bounded snapshot window of one thread (thread_projection.rs).
pub fn thread_projection(home: &Path, payload: &Value) -> Option<Value> {
    let thread_id = trimmed(payload.get("threadId")?)?;
    read(home, |db| {
        crate::thread_projection::thread_projection(db, thread_id)
    })
}

/// ws.ts searchThreads (ThreadSearch.searchThreadsWithOlderSettledRows): message hits, or none
/// with `olderSettledBefore` the rows of the best older settled matches.
pub fn search_threads(home: &Path, payload: &Value) -> Option<Value> {
    let request = crate::thread_search::decode_request(payload)?;
    let now = chrono::Utc::now().timestamp_millis() as f64;
    read(home, |db| {
        crate::thread_search::search_threads(db, &request, now)
    })
}

/// ws.ts getOrchestrationV2ArchivedShellSnapshot: archived thread shells and every live project
/// with its repository identity (ADR-023). Identities the original's `refine` step may change
/// (no or an unknown provider, forgejo, cursor-origin) leave the call to the original.
pub fn archived_shell_snapshot(home: &Path) -> Option<Value> {
    let mut snapshot = read(home, crate::shell::archived_snapshot)?;
    enrich(snapshot.get_mut("projects")?.as_array_mut()?)?;
    Some(snapshot)
}

/// ws.ts enrichProjectShells with every identity resolved now: sets each project's
/// `repositoryIdentity`. `None`: an identity Rust cannot answer or a failed resolve (the original's).
pub fn enrich(projects: &mut [Value]) -> Option<()> {
    let identities = tokio::task::block_in_place(|| {
        std::thread::scope(|scope| {
            let handles: Vec<_> = projects
                .iter()
                .map(|project| {
                    let root = project["workspaceRoot"]
                        .as_str()
                        .unwrap_or_default()
                        .to_owned();
                    scope.spawn(move || crate::repository_identity::resolve_identity(&root))
                })
                .collect();
            handles
                .into_iter()
                .map(|h| h.join().ok()?.ok())
                .collect::<Option<Vec<_>>>()
        })
    })?;
    for (project, identity) in projects.iter_mut().zip(identities) {
        if let Some(identity) = &identity
            && !answerable(identity)
        {
            return None;
        }
        project["repositoryIdentity"] = identity.unwrap_or(Value::Null);
    }
    Some(())
}

fn answerable(identity: &Value) -> bool {
    match identity.get("provider").and_then(Value::as_str) {
        Some("unknown" | "forgejo" | "cursor-origin") => false,
        Some(_) => true,
        None => identity["locator"]["remoteUrl"]
            .as_str()
            .is_none_or(|url| remote_url::host::remote_host(url).is_none()),
    }
}

/// packages/shared/src/path.ts normalizeProjectPathForComparison.
fn path_key(value: &str) -> String {
    let normalized = trim_trailing_separators(js_trim(value));
    let bytes = normalized.as_bytes();
    let drive = bytes.len() >= 2
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && matches!(bytes.get(2), None | Some(b'/' | b'\\'));
    if drive || normalized.starts_with(r"\\") {
        // JS toLowerCase and Rust to_lowercase are both Unicode's default full case mapping.
        normalized.replace('/', "\\").to_lowercase()
    } else {
        normalized.to_string()
    }
}

/// path.ts trimTrailingPathSeparators.
fn trim_trailing_separators(value: &str) -> std::borrow::Cow<'_, str> {
    let bytes = value.as_bytes();
    let drive_root = bytes.len() == 3
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && matches!(bytes[2], b'/' | b'\\');
    if value.is_empty() || value == "/" || value == "\\" || drive_root {
        return value.into();
    }
    let trimmed = if value.starts_with('/') {
        value.trim_end_matches('/')
    } else {
        value.trim_end_matches(['/', '\\'])
    };
    if trimmed.is_empty() {
        return value.into();
    }
    let t = trimmed.as_bytes();
    if t.len() == 2 && t[0].is_ascii_alphabetic() && t[1] == b':' {
        return format!("{trimmed}\\").into();
    }
    trimmed.into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn home(name: &str) -> std::path::PathBuf {
        let home =
            std::env::temp_dir().join(format!("t3-projection-{name}-{}", std::process::id()));
        std::fs::create_dir_all(crate::auth::state_dir(&home)).unwrap();
        let db = rusqlite::Connection::open(crate::auth::state_dir(&home).join("statev2.sqlite"))
            .unwrap();
        db.execute_batch(
            r#"CREATE TABLE orchestration_v2_projection_threads (thread_id TEXT PRIMARY KEY, title TEXT,
                 payload_json TEXT, updated_at TEXT, deleted_at TEXT);
               INSERT INTO orchestration_v2_projection_threads VALUES
                 ('a', 'A', '{"worktreePath":"C:\\Work\\Tree"}', '3', NULL),
                 ('b', 'B', '{"worktreePath":"c:/work/tree/","archivedAt":"2026"}', '1', NULL),
                 ('c', 'C', '{"worktreePath":"C:\\Work\\Tree"}', '2', NULL),
                 ('d', 'D', '{"worktreePath":"C:\\Work\\Tree"}', '0', 'gone'),
                 ('e', 'E', '{"worktreePath":"C:\\Work\\Other"}', '0', NULL),
                 ('f', 'F', '{"worktreePath":null}', '0', NULL);"#,
        )
        .unwrap();
        home
    }

    #[test]
    fn thread_titles_read_live_threads() {
        let home = home("titles");
        let titles = |payload: Value| thread_titles(&home, &payload);
        assert_eq!(
            titles(json!({ "threadIds": ["a", "d", "zz", "a"] })),
            Some(json!({ "a": "A" })) // deleted and unknown ids are absent
        );
        assert_eq!(titles(json!({ "threadIds": [] })), Some(json!({})));
        // Decoding would trim, reject or fail: the original answers.
        for bad in [json!([" a"]), json!(["a\u{feff}"]), json!([""]), json!([1])] {
            assert_eq!(titles(json!({ "threadIds": bad })), None);
        }
        assert_eq!(titles(json!({})), None);
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn worktree_thread_ids_match_paths_as_the_original_compares_them() {
        let home = home("worktree");
        let ids = |path: &str| worktree_thread_ids(&home, &json!({ "worktreePath": path }));
        // Active first (c before a by updated_at), then archived; deleted and other paths left out.
        assert_eq!(
            ids(r"C:\Work\Tree"),
            Some(json!({ "threadIds": ["c", "a", "b"] }))
        );
        assert_eq!(
            ids("c:/WORK/tree//"),
            Some(json!({ "threadIds": ["c", "a", "b"] }))
        );
        assert_eq!(ids(r"D:\Nowhere"), Some(json!({ "threadIds": [] })));
        assert_eq!(ids(" C:\\Work\\Tree"), None);
        assert_eq!(ids(""), None);
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn path_keys_follow_path_ts() {
        assert_eq!(path_key(r"C:\A\"), r"c:\a");
        assert_eq!(path_key("C:/"), r"c:\");
        assert_eq!(path_key("C:"), r"c:\");
        assert_eq!(path_key("C://"), r"c:\");
        assert_eq!(path_key(r"\\Host\Share\"), r"\\host\share");
        assert_eq!(path_key("/Users/A//"), "/Users/A");
        assert_eq!(path_key("/"), "/");
        assert_eq!(path_key("rel/A\\"), "rel/A");
    }
}
