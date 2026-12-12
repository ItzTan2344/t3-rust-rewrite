//! `ProjectCommands.planProjectCommand`: the pure half of the project commands. It turns a decoded
//! command and the state read under the project lock into the event to commit, or a rejection.
//! The original executes and commits commands until cut-over (ADR-040); this is proven off-line by
//! `scripts/check-project-commands.mjs`.
#![allow(dead_code)] // no caller until the dispatch loop exists (ADR-046)

use std::collections::HashSet;
use std::sync::LazyLock;

use icu_segmenter::GraphemeClusterSegmenter;
use serde_json::{Map, Value, json};

const MAX_SCRIPT_ID_LENGTH: usize = 24;

/// `Schema.TaggedError` JSON of the three rejections, as `encodeProjectCommandRejection` writes it.
pub type Rejection = Value;

// Tai Tham stacks count as one grapheme on every runtime (`countProjectMonogramGraphemes`).
static TAI_THAM_STACK: LazyLock<regex::Regex> = LazyLock::new(|| {
    let (consonant, extend) = ("[\u{1A20}-\u{1A54}]", "[\u{1A56}\u{1A58}-\u{1A5E}\u{1A62}\u{1A65}-\u{1A6C}\u{1A73}-\u{1A7C}\u{1A7F}\u{200D}]");
    regex::Regex::new(&format!("({consonant})(?:{extend}*\u{1A60}{extend}*{consonant})+")).unwrap()
});
static SCRIPT_ID: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"^[a-z0-9][a-z0-9-]*$").unwrap());

fn monogram_graphemes(text: &str) -> usize {
    let text = TAI_THAM_STACK.replace_all(text, "$1");
    GraphemeClusterSegmenter::new().segment_str(&text).count().saturating_sub(1)
}

/// `isScriptRunCommand("script.<id>.run")`: 1 to 24 characters, lowercase letters, digits, hyphens.
fn valid_script_id(id: &str) -> bool {
    let units = id.encode_utf16().count();
    (1..=MAX_SCRIPT_ID_LENGTH).contains(&units) && SCRIPT_ID.is_match(id)
}

fn field<'a>(command: &'a Value, key: &str) -> Option<&'a Value> {
    command.get(key)
}

fn rejection(tag: &str, fields: Value) -> Rejection {
    let mut out = Map::new();
    out.insert("_tag".into(), tag.into());
    out.extend(fields.as_object().cloned().unwrap_or_default());
    Value::Object(out)
}

/// `state.project` and `state.workspaceOwner` are `ProjectRow`s (or null); `now_millis` is the clock.
pub fn plan_project_command(command: &Value, project: Option<&Value>, workspace_owner: Option<&Value>, event_id: &str, now_millis: i64) -> Result<Value, Rejection> {
    let kind = command["type"].as_str().unwrap_or_default();
    let project_id = command["projectId"].clone();
    let invariant = |detail: String| rejection("ProjectCommandInvariantError", json!({ "commandType": kind, "detail": detail }));
    let missing = || rejection("ProjectCommandMissingProjectError", json!({ "commandType": kind, "projectId": project_id }));
    let active = project.filter(|p| p["deletedAt"].is_null());
    let workspace_available = |root: &str| match workspace_owner {
        Some(owner) if owner["projectId"] != project_id => Err(rejection("ProjectWorkspaceConflictError", json!({ "workspaceRoot": root, "conflictingProjectId": owner["projectId"] }))),
        _ => Ok(()),
    };
    let invalid_script = |scripts: Option<&Value>, existing: &HashSet<&str>| -> Result<(), Rejection> {
        for script in scripts.and_then(Value::as_array).into_iter().flatten() {
            let id = script["id"].as_str().unwrap_or_default();
            if !existing.contains(id) && !valid_script_id(id) {
                return Err(invariant(format!(
                    "Script IDs must be 1-{MAX_SCRIPT_ID_LENGTH} lowercase letters, digits or hyphens, starting with a letter or digit (got {} characters).",
                    id.encode_utf16().count()
                )));
            }
        }
        Ok(())
    };
    let occurred_at = crate::schema::iso(now_millis).unwrap_or_default();
    let base = |event_type: &str, payload: Value| {
        json!({
            "eventId": event_id, "aggregateKind": "project", "aggregateId": project_id, "occurredAt": occurred_at,
            "commandId": command["commandId"], "causationEventId": null, "correlationId": command["commandId"],
            "metadata": {}, "type": event_type, "payload": payload,
        })
    };

    match kind {
        "project.create" => {
            if project.is_some() {
                return Err(invariant(format!("Project '{}' already exists and cannot be created twice.", project_id.as_str().unwrap_or_default())));
            }
            invalid_script(field(command, "scripts"), &HashSet::new())?;
            workspace_available(command["workspaceRoot"].as_str().unwrap_or_default())?;
            let mut payload = json!({
                "projectId": project_id, "title": command["title"], "workspaceRoot": command["workspaceRoot"],
                "defaultModelSelection": field(command, "defaultModelSelection").cloned().unwrap_or(Value::Null),
                "faviconPath": null, "projectIcon": null,
                "scripts": field(command, "scripts").cloned().unwrap_or_else(|| json!([])),
                "createdAt": occurred_at, "updatedAt": occurred_at,
            });
            if let Some(folders) = field(command, "trackedFolders").filter(|f| f.as_array().is_some_and(|a| !a.is_empty())) {
                payload["trackedFolders"] = folders.clone();
            }
            Ok(base("project.created", payload))
        }
        "project.meta.update" => {
            let project = active.ok_or_else(missing)?;
            if let Some(icon) = field(command, "projectIcon").filter(|i| i["kind"] == "monogram")
                && monogram_graphemes(icon["text"].as_str().unwrap_or_default()) > 2
            {
                return Err(invariant("Project monograms must contain at most two characters.".into()));
            }
            if let Some(scripts) = field(command, "scripts") {
                // Persisted invalid ids may be edited or removed; only new invalid ids are rejected.
                let existing: HashSet<&str> = project["scripts"].as_array().into_iter().flatten().filter_map(|s| s["id"].as_str()).collect();
                invalid_script(Some(scripts), &existing)?;
            }
            if let Some(root) = field(command, "workspaceRoot") {
                workspace_available(root.as_str().unwrap_or_default())?;
            }
            let mut payload = Map::new();
            payload.insert("projectId".into(), project_id.clone());
            for key in ["title", "workspaceRoot", "defaultModelSelection", "defaultThreadEnvMode", "autoPull", "faviconPath", "projectIcon", "scripts", "trackedFolders"] {
                if let Some(value) = field(command, key) {
                    payload.insert(key.into(), value.clone());
                }
            }
            // Repeating a pin or archive keeps the original time.
            for (flag, column, at) in [("pinned", "pinnedAt", "pinnedAt"), ("archived", "archivedAt", "archivedAt")] {
                if let Some(on) = field(command, flag) {
                    let kept = project[column].clone();
                    let value = if on.as_bool().unwrap_or(false) { if kept.is_null() { json!(occurred_at) } else { kept } } else { Value::Null };
                    payload.insert(at.into(), value);
                }
            }
            payload.insert("updatedAt".into(), json!(occurred_at));
            Ok(base("project.meta-updated", Value::Object(payload)))
        }
        "project.delete" => {
            active.ok_or_else(missing)?;
            Ok(base("project.deleted", json!({ "projectId": project_id, "deletedAt": occurred_at })))
        }
        _ => Err(invariant(format!("Unsupported command type {kind}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Runs every case of `T3_PROJECT_CMD_ORACLE` (written by `scripts/check-project-commands.mjs`
    /// from the original `planProjectCommand`) and requires the same event or rejection.
    #[test]
    #[ignore = "driven by scripts/check-project-commands.mjs"]
    fn project_commands_match_original() {
        let Ok(path) = std::env::var("T3_PROJECT_CMD_ORACLE") else { return };
        let cases: Vec<Value> = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        let mut bad = Vec::new();
        for (i, case) in cases.iter().enumerate() {
            let state = |key: &str| case[key].as_object().map(|_| &case[key]);
            let got = plan_project_command(&case["command"], state("project"), state("owner"), case["eventId"].as_str().unwrap(), case["now"].as_i64().unwrap());
            let want = if case["result"].get("ok").is_some() { Ok(case["result"]["ok"].clone()) } else { Err(case["result"]["err"].clone()) };
            if got != want {
                bad.push(format!("case {i} {}: got {got:?}\n  want {want:?}", case["command"]));
            }
        }
        assert!(bad.is_empty(), "{} of {} differ:\n{}", bad.len(), cases.len(), bad.iter().take(5).cloned().collect::<Vec<_>>().join("\n"));
        println!("project commands: {} cases match", cases.len());
    }
}
