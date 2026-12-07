//! Project shells as ProjectStore.listShells builds them and OrchestrationProjectShell encodes
//! them. A row whose decode or encode the original would change or reject gives `None`, so the
//! original answers the whole call.

use std::sync::LazyLock;

use codec_rs::js::js_trim;
use rusqlite::{Connection, Row};
use serde_json::{Map, Value, json};

use crate::orchestration_schema::model_selection_json;

const PROJECT_ROWS_SQL: &str = r#"SELECT project_id, title, has_custom_title, workspace_root,
    default_model_selection_json, default_thread_env_mode, auto_pull, favicon_path,
    project_icon_json, scripts_json, tracked_folders_json, pinned_at, archived_at,
    created_at, updated_at
  FROM projection_projects
  WHERE deleted_at IS NULL
  ORDER BY created_at ASC, project_id ASC"#;

/// TrimmedNonEmptyString encodes by trimming and then requires a non-blank value.
fn text(value: &str) -> Option<Value> {
    let trimmed = js_trim(value);
    (!trimmed.is_empty()).then(|| json!(trimmed))
}

fn text_max(value: &Value, max: usize) -> Option<Value> {
    let out = text(value.as_str()?)?;
    (out.as_str()?.encode_utf16().count() <= max).then_some(out)
}

fn bit(value: i64) -> Option<bool> {
    match value {
        0 => Some(false),
        1 => Some(true),
        _ => None,
    }
}

fn json_column(column: Option<String>) -> Option<Option<Value>> {
    match column {
        None => Some(None),
        Some(text) => Some(Some(serde_json::from_str(&text).ok()?)),
    }
}

const ICON_COLORS: [&str; 18] = [
    "gray", "red", "orange", "amber", "yellow", "lime", "green", "emerald", "teal", "cyan", "sky",
    "blue", "indigo", "violet", "purple", "fuchsia", "pink", "rose",
];

static LUCIDE_NAME: LazyLock<regex::Regex> =
    LazyLock::new(|| regex::Regex::new(r"^[a-z0-9]+(?:-[a-z0-9]+)*$").unwrap());
static MONOGRAM: LazyLock<regex::Regex> = LazyLock::new(|| {
    regex::Regex::new(r"^[\p{L}\p{N}][\p{L}\p{N}\p{M}\x{200c}\x{200d}]*$").unwrap()
});

fn color(icon: &Value) -> Option<Value> {
    let color = icon.get("color")?.as_str()?;
    ICON_COLORS.contains(&color).then(|| json!(color))
}

fn monogram_text(value: &Value) -> Option<Value> {
    let text = text_max(value, 32)?;
    MONOGRAM.is_match(text.as_str()?).then_some(text)
}

/// StoredProjectIcon: the union's first matching member, legacy lucide monograms converted.
fn project_icon(icon: &Value) -> Option<Value> {
    let lucide = || {
        let name = text_max(icon.get("name")?, 64)?;
        if !LUCIDE_NAME.is_match(name.as_str()?) {
            return None;
        }
        let color = color(icon)?;
        let legacy = |key| match icon.get(key) {
            None => Some(None),
            Some(value) => monogram_text(value).map(Some),
        };
        let (text, monogram) = (legacy("monogramText")?, legacy("monogram")?);
        Some(match text.or(monogram) {
            Some(text) => json!({ "kind": "monogram", "text": text, "color": color }),
            None => json!({ "kind": "lucide", "name": name, "color": color }),
        })
    };
    match icon.get("kind")?.as_str()? {
        "lucide" => lucide(),
        "emoji" => Some(json!({ "kind": "emoji", "emoji": text_max(icon.get("emoji")?, 32)? })),
        "monogram" => {
            let text = monogram_text(icon.get("text")?)?;
            Some(json!({ "kind": "monogram", "text": text, "color": color(icon)? }))
        }
        _ => None,
    }
}

const SCRIPT_ICONS: [&str; 6] = ["play", "test", "lint", "configure", "build", "debug"];

/// ProjectScript in schema key order; optional keys stay absent.
fn script(script: &Value) -> Option<Value> {
    let mut out = Map::new();
    for key in ["id", "name", "command"] {
        out.insert(key.into(), text(script.get(key)?.as_str()?)?);
    }
    let icon = script.get("icon")?.as_str()?;
    out.insert(
        "icon".into(),
        SCRIPT_ICONS.contains(&icon).then(|| json!(icon))?,
    );
    out.insert(
        "runOnWorktreeCreate".into(),
        json!(script.get("runOnWorktreeCreate")?.as_bool()?),
    );
    for key in [
        "runOnSettle",
        "stopOnSettle",
        "async",
        "previewUrl",
        "autoOpenPreview",
    ] {
        if let Some(value) = script.get(key) {
            let value = if key == "previewUrl" {
                text(value.as_str()?)?
            } else {
                json!(value.as_bool()?)
            };
            out.insert(key.into(), value);
        }
    }
    Some(Value::Object(out))
}

fn tracked_folder(folder: &Value) -> Option<Value> {
    let path = folder.get("path")?.as_str()?;
    if js_trim(path).is_empty() {
        return None;
    }
    let mut out = Map::new();
    out.insert("path".into(), json!(path));
    out.insert("name".into(), text_max(folder.get("name")?, 128)?);
    if let Some(discovered) = folder.get("discovered") {
        out.insert("discovered".into(), json!(discovered.as_bool()?));
    }
    Some(Value::Object(out))
}

fn array(value: &Value, max: Option<usize>, item: fn(&Value) -> Option<Value>) -> Option<Value> {
    let items = value.as_array()?;
    if max.is_some_and(|max| items.len() > max) {
        return None;
    }
    items
        .iter()
        .map(item)
        .collect::<Option<Vec<_>>>()
        .map(Value::Array)
}

fn shell(row: &Row) -> rusqlite::Result<Option<Value>> {
    let column = |i| row.get::<_, Option<String>>(i);
    let (id, title, root) = (
        row.get::<_, String>(0)?,
        row.get::<_, String>(1)?,
        row.get::<_, String>(3)?,
    );
    let (custom, auto_pull) = (row.get::<_, i64>(2)?, row.get::<_, i64>(6)?);
    let (selection, env_mode, favicon, icon) = (column(4)?, column(5)?, column(7)?, column(8)?);
    let (scripts, folders) = (row.get::<_, String>(9)?, row.get::<_, String>(10)?);
    let (pinned, archived) = (column(11)?, column(12)?);
    let (created, updated) = (row.get::<_, String>(13)?, row.get::<_, String>(14)?);
    Ok((|| {
        let env_mode = match env_mode.as_deref() {
            None => Value::Null,
            Some(mode @ ("local" | "worktree")) => json!(mode),
            Some(_) => return None,
        };
        let favicon = match favicon {
            None => Value::Null,
            Some(path) => text(&path)?,
        };
        let selection = match json_column(selection)? {
            None => Value::Null,
            Some(selection) => model_selection_json(&selection)?,
        };
        let icon = match json_column(icon)? {
            None => Value::Null,
            Some(icon) => project_icon(&icon)?,
        };
        Some(json!({
            "id": text(&id)?,
            "title": text(&title)?,
            "hasCustomTitle": bit(custom)?,
            "workspaceRoot": text(&root)?,
            "repositoryIdentity": null,
            "defaultModelSelection": selection,
            "defaultThreadEnvMode": env_mode,
            "autoPull": bit(auto_pull)?,
            "faviconPath": favicon,
            "projectIcon": icon,
            "scripts": array(&serde_json::from_str(&scripts).ok()?, None, script)?,
            "trackedFolders": array(&serde_json::from_str(&folders).ok()?, Some(128), tracked_folder)?,
            "pinnedAt": pinned,
            "archivedAt": archived,
            "createdAt": created,
            "updatedAt": updated,
        }))
    })())
}

/// ProjectStore.listShells(): live projects, oldest first, with no repository identity yet.
pub fn list_shells(db: &Connection) -> Option<Vec<Value>> {
    db.prepare(PROJECT_ROWS_SQL)
        .ok()?
        .query_map([], shell)
        .ok()?
        .collect::<rusqlite::Result<Option<Vec<_>>>>()
        .ok()?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts_legacy_lucide_monograms() {
        let icon = json!({ "kind": "lucide", "name": "box", "color": "red", "monogram": " AB " });
        assert_eq!(
            project_icon(&icon),
            Some(json!({ "kind": "monogram", "text": "AB", "color": "red" }))
        );
        let bad = json!({ "kind": "lucide", "name": "Box", "color": "red" });
        assert_eq!(project_icon(&bad), None);
    }

    #[test]
    fn keeps_script_key_order_and_rejects_blank_text() {
        let s = json!({ "async": true, "icon": "play", "runOnWorktreeCreate": false,
            "command": " npm t ", "name": "Test", "id": "s" });
        assert_eq!(
            script(&s).unwrap().to_string(),
            r#"{"id":"s","name":"Test","command":"npm t","icon":"play","runOnWorktreeCreate":false,"async":true}"#
        );
        assert_eq!(
            script(
                &json!({ "id": " ", "name": "n", "command": "c", "icon": "play",
            "runOnWorktreeCreate": true })
            ),
            None
        );
    }

    #[test]
    fn lists_live_projects_in_order() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE projection_projects (project_id TEXT, title TEXT, has_custom_title INT,
              workspace_root TEXT, default_model_selection_json TEXT, default_thread_env_mode TEXT,
              auto_pull INT, favicon_path TEXT, project_icon_json TEXT, scripts_json TEXT,
              tracked_folders_json TEXT, pinned_at TEXT, archived_at TEXT, created_at TEXT,
              updated_at TEXT, deleted_at TEXT);
             INSERT INTO projection_projects VALUES
              ('b', 'B', 0, '/b', NULL, 'local', 1, NULL, NULL, '[]', '[]', NULL, NULL, '2', '2', NULL),
              ('a', 'A', 1, '/a', NULL, NULL, 0, NULL, NULL, '[]', '[]', NULL, NULL, '1', '1', NULL),
              ('c', 'C', 0, '/c', NULL, NULL, 0, NULL, NULL, '[]', '[]', NULL, NULL, '0', '0', 'x');",
        )
        .unwrap();
        let shells = list_shells(&db).unwrap();
        assert_eq!(shells.len(), 2);
        assert_eq!(shells[0]["id"], "a");
        assert_eq!(shells[1]["defaultThreadEnvMode"], "local");
        assert_eq!(shells[1]["autoPull"], true);
    }
}
