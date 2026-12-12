//! The project command path of `ProjectService.commit` and `EventSink.commitProjectCommand` /
//! `commitRejectedProjectCommand`, on `projection_projects` (`ProjectStore.apply`): read the row,
//! plan with `project_commands`, then in one transaction reserve the receipt, append the event,
//! project it and finish the receipt (ADR-040, ADR-046). Not called by the server yet; locks, the
//! publish lane and the refine/onCommitted hooks wait for the live dispatch loop.
//! Proof: `scripts/check-project-commit.mjs`.
#![allow(dead_code)] // no caller until the dispatch loop exists (ADR-046)

use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

use crate::event_store::{AppendError, EventStore, latest_application_sequence, receipt_get, receipt_insert_if_absent, receipt_upsert};
use crate::project_commands::plan_project_command;
use crate::schema::{iso, schemas};

#[derive(Debug)]
pub enum CommitError {
    Sqlite(rusqlite::Error),
    Append(AppendError),
    /// The command id belongs to a thread command (the original fails the commit with this text).
    UsedByThreadCommand(String),
    /// The planned event does not decode for the log.
    Event(String),
    /// A case the original handles and this port does not (Windows path spellings).
    Unported(&'static str),
}

impl From<rusqlite::Error> for CommitError {
    fn from(e: rusqlite::Error) -> Self {
        Self::Sqlite(e)
    }
}

const COLUMNS: &str = "project_id, title, has_custom_title, workspace_root, default_model_selection_json, default_thread_env_mode, \
    auto_pull, favicon_path, project_icon_json, scripts_json, tracked_folders_json, pinned_at, archived_at, created_at, updated_at, deleted_at";

fn json_column(text: Option<String>) -> Value {
    text.map_or(Value::Null, |t| serde_json::from_str(&t).unwrap_or(Value::Null))
}

fn row_to_project(r: &rusqlite::Row) -> rusqlite::Result<Value> {
    Ok(json!({
        "projectId": r.get::<_, String>(0)?, "title": r.get::<_, String>(1)?, "hasCustomTitle": r.get::<_, i64>(2)? != 0,
        "workspaceRoot": r.get::<_, String>(3)?, "defaultModelSelection": json_column(r.get(4)?),
        "defaultThreadEnvMode": r.get::<_, Option<String>>(5)?, "autoPull": r.get::<_, i64>(6)? != 0,
        "faviconPath": r.get::<_, Option<String>>(7)?, "projectIcon": json_column(r.get(8)?),
        "scripts": json_column(r.get(9)?), "trackedFolders": json_column(r.get(10)?),
        "pinnedAt": r.get::<_, Option<String>>(11)?, "archivedAt": r.get::<_, Option<String>>(12)?,
        "createdAt": r.get::<_, String>(13)?, "updatedAt": r.get::<_, String>(14)?, "deletedAt": r.get::<_, Option<String>>(15)?,
    }))
}

/// `ProjectStoreV2.get`.
pub fn get_project(db: &Connection, project_id: &str, include_deleted: bool) -> rusqlite::Result<Option<Value>> {
    let filter = if include_deleted { "" } else { " AND deleted_at IS NULL" };
    db.query_row(
        &format!("SELECT {COLUMNS} FROM projection_projects WHERE project_id = ?1{filter} ORDER BY created_at ASC, project_id ASC"),
        [project_id],
        row_to_project,
    )
    .optional()
}

/// `ProjectStoreV2.findActiveByWorkspaceRoot`: exact match. A Windows path with no exact match is
/// compared by its normalized spelling in the original; that is not ported.
pub fn find_active_by_workspace_root(db: &Connection, root: &str) -> Result<Option<Value>, CommitError> {
    let found = db
        .query_row(
            &format!("SELECT {COLUMNS} FROM projection_projects WHERE deleted_at IS NULL AND workspace_root = ?1 ORDER BY created_at ASC, project_id ASC"),
            [root],
            row_to_project,
        )
        .optional()?;
    let bytes = root.as_bytes();
    let drive = bytes.len() >= 3 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' && (bytes[2] == b'\\' || bytes[2] == b'/');
    if found.is_none() && drive {
        return Err(CommitError::Unported("windows workspace root comparison"));
    }
    Ok(found)
}

fn upsert(db: &Connection, row: &Value) -> rusqlite::Result<()> {
    let text = |k: &str| row[k].as_str().map(str::to_owned);
    let json = |k: &str| (!row[k].is_null()).then(|| row[k].to_string());
    db.execute(
        &format!(
            "INSERT INTO projection_projects ({COLUMNS}) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16) \
             ON CONFLICT (project_id) DO UPDATE SET \
             title = CASE WHEN projection_projects.has_custom_title = 1 AND excluded.has_custom_title = 0 THEN projection_projects.title ELSE excluded.title END, \
             has_custom_title = MAX(projection_projects.has_custom_title, excluded.has_custom_title), workspace_root = excluded.workspace_root, \
             default_model_selection_json = excluded.default_model_selection_json, default_thread_env_mode = excluded.default_thread_env_mode, \
             auto_pull = excluded.auto_pull, favicon_path = excluded.favicon_path, project_icon_json = excluded.project_icon_json, \
             scripts_json = excluded.scripts_json, tracked_folders_json = excluded.tracked_folders_json, pinned_at = excluded.pinned_at, \
             archived_at = excluded.archived_at, created_at = excluded.created_at, updated_at = excluded.updated_at, deleted_at = excluded.deleted_at"
        ),
        params![
            text("projectId"), text("title"), row["hasCustomTitle"].as_bool().unwrap_or(false) as i64, text("workspaceRoot"),
            json("defaultModelSelection"), text("defaultThreadEnvMode"), row["autoPull"].as_bool().unwrap_or(false) as i64,
            text("faviconPath"), json("projectIcon"), row["scripts"].to_string(), row["trackedFolders"].to_string(),
            text("pinnedAt"), text("archivedAt"), text("createdAt"), text("updatedAt"), text("deletedAt"),
        ],
    )?;
    Ok(())
}

/// `ProjectStoreV2.apply`: call inside the commit transaction.
pub fn apply_project_event(db: &Connection, event: &Value) -> rusqlite::Result<()> {
    let payload = &event["payload"];
    let id = payload["projectId"].as_str().unwrap_or_default();
    if event["type"] == "project.created" {
        return upsert(
            db,
            &json!({
                "projectId": id, "title": payload["title"], "hasCustomTitle": false, "workspaceRoot": payload["workspaceRoot"],
                "defaultModelSelection": payload["defaultModelSelection"], "defaultThreadEnvMode": payload.get("defaultThreadEnvMode").cloned().unwrap_or(Value::Null),
                "autoPull": false, "faviconPath": payload.get("faviconPath").cloned().unwrap_or(Value::Null),
                "projectIcon": payload.get("projectIcon").cloned().unwrap_or(Value::Null), "scripts": payload["scripts"],
                "trackedFolders": payload.get("trackedFolders").cloned().unwrap_or_else(|| json!([])),
                "pinnedAt": null, "archivedAt": null, "createdAt": payload["createdAt"], "updatedAt": payload["updatedAt"], "deletedAt": null,
            }),
        );
    }
    let Some(mut row) = get_project(db, id, true)? else { return Ok(()) };
    if event["type"] == "project.deleted" {
        row["deletedAt"] = payload["deletedAt"].clone();
        row["updatedAt"] = payload["deletedAt"].clone();
        return upsert(db, &row);
    }
    for key in ["workspaceRoot", "defaultModelSelection", "defaultThreadEnvMode", "autoPull", "faviconPath", "projectIcon", "scripts", "trackedFolders", "pinnedAt", "archivedAt"] {
        if let Some(value) = payload.get(key) {
            row[key] = value.clone();
        }
    }
    if let Some(title) = payload.get("title") {
        row["title"] = title.clone();
        row["hasCustomTitle"] = json!(true);
    }
    row["updatedAt"] = payload["updatedAt"].clone();
    upsert(db, &row)
}

fn existing_project_receipt(db: &Connection, command_id: &str) -> Result<Value, CommitError> {
    match receipt_get(db, command_id)? {
        Some(r) if r["aggregateKind"] == "project" => Ok(r),
        _ => Err(CommitError::UsedByThreadCommand(format!("Command {command_id} was already used by a thread command."))),
    }
}

/// `commitProjectCommand`: `(receipt, committed)`.
pub fn commit_project_command(db: &Connection, store: &EventStore, command: &Value, event: &Value, accepted_at: &str) -> Result<(Value, bool), CommitError> {
    let tx = crate::persistence::Scope::new(db)?;
    let command_id = command["commandId"].as_str().unwrap_or_default();
    let reserved = json!({
        "commandId": command_id, "aggregateKind": "project", "aggregateId": command["projectId"], "commandType": command["type"],
        "acceptedAt": accepted_at, "resultSequence": 0, "status": "accepted", "error": null,
    });
    let out = if !receipt_insert_if_absent(&tx, &reserved)? {
        (existing_project_receipt(&tx, command_id)?, false)
    } else {
        let mut sequenced = event.clone();
        sequenced["sequence"] = json!(0); // the root is the stored event; the append ignores it
        let typed = schemas().decode("projectEvent", &sequenced).map_err(|e| CommitError::Event(format!("{e:?}")))?;
        let sequence = store.append_project_event(&tx, &typed).map_err(CommitError::Append)?;
        apply_project_event(&tx, event)?;
        let mut receipt = reserved;
        receipt["resultSequence"] = json!(sequence);
        receipt_upsert(&tx, &receipt)?;
        (receipt, true)
    };
    tx.commit()?;
    Ok(out)
}

/// `commitRejectedProjectCommand`: the receipt that stands (an earlier one wins).
pub fn commit_rejected_project_command(db: &Connection, command: &Value, rejected_at: &str, error: &str) -> Result<Value, CommitError> {
    let tx = crate::persistence::Scope::new(db)?;
    let command_id = command["commandId"].as_str().unwrap_or_default();
    let receipt = json!({
        "commandId": command_id, "aggregateKind": "project", "aggregateId": command["projectId"], "commandType": command["type"],
        "acceptedAt": rejected_at, "resultSequence": latest_application_sequence(&tx)?, "status": "rejected", "error": error,
    });
    let out = if receipt_insert_if_absent(&tx, &receipt)? { receipt } else { existing_project_receipt(&tx, command_id)? };
    tx.commit()?;
    Ok(out)
}

/// `ProjectService.commit` without its locks, `refine` and `onCommitted`: read, plan, commit.
pub fn dispatch_project_command(db: &Connection, store: &EventStore, command: &Value, event_id: &str, now_millis: i64) -> Result<Value, CommitError> {
    let project_id = command["projectId"].as_str().unwrap_or_default();
    let project = get_project(db, project_id, true)?;
    let owner = match command.get("workspaceRoot").and_then(Value::as_str).filter(|_| command["type"] != "project.delete") {
        Some(root) => find_active_by_workspace_root(db, root)?,
        None => None,
    };
    let now = iso(now_millis).unwrap_or_default();
    match plan_project_command(command, project.as_ref(), owner.as_ref(), event_id, now_millis) {
        Ok(event) => Ok(commit_project_command(db, store, command, &event, &now)?.0),
        Err(rejection) => commit_rejected_project_command(db, command, &now, &rejection_text(&rejection)),
    }
}

/// `encodeProjectCommandRejection`: JSON text with the error class's own field order.
fn rejection_text(r: &Value) -> String {
    let order: &[&str] = if r["_tag"] == "ProjectWorkspaceConflictError" { &["workspaceRoot", "conflictingProjectId"] } else if r["_tag"] == "ProjectCommandMissingProjectError" { &["commandType", "projectId"] } else { &["commandType", "detail"] };
    let mut text = format!("{{\"_tag\":{}", r["_tag"]);
    for key in order {
        text.push_str(&format!(",\"{key}\":{}", r[*key]));
    }
    text.push('}');
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Runs `T3_PROJECT_COMMIT_STEPS` (a JSON array of `{command, eventId, now}`) on the copy of a
    /// migrated database at `T3_PROJECT_COMMIT_DB` and writes the receipts to `T3_PROJECT_COMMIT_OUT`.
    #[test]
    #[ignore = "driven by scripts/check-project-commit.mjs"]
    fn project_commit_steps() {
        let (Ok(db), Ok(steps), Ok(out)) = (std::env::var("T3_PROJECT_COMMIT_DB"), std::env::var("T3_PROJECT_COMMIT_STEPS"), std::env::var("T3_PROJECT_COMMIT_OUT")) else { return };
        let db = Connection::open(db).unwrap();
        let steps: Vec<Value> = serde_json::from_str(&std::fs::read_to_string(steps).unwrap()).unwrap();
        let store = EventStore::default();
        let receipts: Vec<Value> = steps
            .iter()
            .map(|s| if s.get("threadReceipt").is_some() {
                let t = &s["threadReceipt"];
                crate::commit_command::commit_rejected_command(&db, t["commandId"].as_str().unwrap(), t["threadId"].as_str().unwrap(), t["commandType"].as_str().unwrap(), &crate::schema::iso(s["now"].as_i64().unwrap()).unwrap(), "x").unwrap();
                json!({ "setup": true })
            } else { match dispatch_project_command(&db, &store, &s["command"], s["eventId"].as_str().unwrap(), s["now"].as_i64().unwrap()) {
                Ok(r) => json!({ "commandId": r["commandId"], "projectId": r["aggregateId"], "commandType": r["commandType"], "acceptedAt": r["acceptedAt"], "resultSequence": r["resultSequence"], "status": r["status"], "error": r["error"] }),
                Err(e) => json!({ "error": format!("{e:?}") }),
            } })
            .collect();
        std::fs::write(out, Value::Array(receipts).to_string()).unwrap();
    }
}
