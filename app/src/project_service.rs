//! `ProjectService.update` and `ProjectService.delete`, for the inputs that need no file system,
//! git, settings file or thread cascade: the row check, the command, `commit`'s outcome mapping
//! (receipt to `ProjectNotFound`/`ProjectConflict`/`ProjectInvalid`/operation error) on top of
//! `project_commit` (ADR-040, ADR-046). Anything else is declined to the original: a workspace root
//! or tracked folders (path normalization, git), the fields that save project settings (scripts,
//! model, env mode, auto pull), project icons (the event schema cannot encode them yet), and a
//! delete with live threads. `create` always needs the file system, so it is declined too.
//! Proof: `scripts/check-project-service.mjs`.
#![allow(dead_code)] // no caller until the dispatch loop exists (ADR-046)

use rusqlite::Connection;
use serde_json::{Value, json};

use crate::event_store::EventStore;
use crate::project_commit::{CommitError, dispatch_project_command, get_project};

#[derive(Debug, PartialEq)]
pub enum ProjectError {
    NotFound { project_id: String },
    Conflict { project_id: String, workspace_root: String, conflicting_project_id: String },
    Invalid { project_id: String, detail: String },
    /// `ProjectOperationError` from a receipt that cannot be read as one of the above.
    Operation { project_id: String, cause: String },
    /// The original handles this and the port does not.
    Declined(&'static str),
}

#[derive(Debug, PartialEq)]
pub struct Done {
    /// A first delete also clears the project's overrides in the settings file, which stays with the original.
    pub clear_settings_overrides: bool,
}

fn commit(db: &Connection, store: &EventStore, command: &Value, event_id: &str, now_millis: i64) -> Result<(), ProjectError> {
    let project_id = command["projectId"].as_str().unwrap_or_default().to_owned();
    let receipt = match dispatch_project_command(db, store, command, event_id, now_millis) {
        Ok(receipt) => receipt,
        Err(CommitError::Unported(why)) => return Err(ProjectError::Declined(why)),
        Err(_) => return Err(ProjectError::Declined("commit")),
    };
    if receipt["aggregateId"] != command["projectId"] || receipt["commandType"] != command["type"] {
        return Err(ProjectError::Operation {
            project_id,
            cause: format!(
                "Command {} was already used by {} for {}.",
                command["commandId"].as_str().unwrap_or_default(),
                receipt["commandType"].as_str().unwrap_or_default(),
                receipt["aggregateId"].as_str().unwrap_or_default()
            ),
        });
    }
    if receipt["status"] == "accepted" {
        return Ok(());
    }
    let error = receipt["error"].as_str();
    let rejection: Option<Value> = error.and_then(|e| serde_json::from_str(e).ok());
    let text = |v: &Value, key: &str| v[key].as_str().unwrap_or_default().to_owned();
    Err(match rejection.as_ref().and_then(|r| r["_tag"].as_str()) {
        Some("ProjectWorkspaceConflictError") => {
            let r = rejection.as_ref().unwrap();
            ProjectError::Conflict { project_id, workspace_root: text(r, "workspaceRoot"), conflicting_project_id: text(r, "conflictingProjectId") }
        }
        Some("ProjectCommandMissingProjectError") => ProjectError::NotFound { project_id },
        Some("ProjectCommandInvariantError") => ProjectError::Invalid { project_id, detail: text(rejection.as_ref().unwrap(), "detail") },
        _ => ProjectError::Operation { project_id, cause: error.unwrap_or("The command was previously rejected.").to_owned() },
    })
}

fn read(db: &Connection, project_id: &str, include_deleted: bool) -> Result<Option<Value>, ProjectError> {
    get_project(db, project_id, include_deleted).map_err(|_| ProjectError::Declined("read project"))
}

/// `ProjectService.update` for `title`, `faviconPath`, `pinned` and `archived`.
pub fn update_project(db: &Connection, store: &EventStore, input: &Value, event_id: &str, now_millis: i64) -> Result<Done, ProjectError> {
    let project_id = input["projectId"].as_str().unwrap_or_default();
    const DECLINED: [&str; 11] = [
        "workspaceRoot", "expectedMissingWorkspaceRoot", "trackFolders", "untrackFolders", "trackedFolders", "scripts", "defaultModelSelection",
        "defaultThreadEnvMode", "autoPull", "projectIcon", "environmentIcon",
    ];
    if DECLINED.iter().any(|k| input.get(*k).is_some()) {
        return Err(ProjectError::Declined("input needs the file system, settings or the icon schema"));
    }
    if read(db, project_id, false)?.is_none() {
        return Err(ProjectError::NotFound { project_id: project_id.to_owned() });
    }
    let mut command = json!({ "type": "project.meta.update", "commandId": input["commandId"], "projectId": input["projectId"] });
    for key in ["title", "faviconPath", "pinned", "archived"] {
        if let Some(value) = input.get(key) {
            command[key] = value.clone();
        }
    }
    commit(db, store, &command, event_id, now_millis)?;
    Ok(Done { clear_settings_overrides: false })
}

/// `ProjectService.delete` for a project with no live threads.
pub fn delete_project(db: &Connection, store: &EventStore, input: &Value, event_id: &str, now_millis: i64) -> Result<Done, ProjectError> {
    let project_id = input["projectId"].as_str().unwrap_or_default();
    // Read deleted rows so retries replay receipts and other command ids fail as not found.
    let Some(existing) = read(db, project_id, true)? else {
        return Err(ProjectError::NotFound { project_id: project_id.to_owned() });
    };
    let first = existing["deletedAt"].is_null();
    if first {
        let live: i64 = db
            .query_row("SELECT COUNT(*) FROM orchestration_v2_projection_threads WHERE project_id = ?1 AND deleted_at IS NULL", [project_id], |r| r.get(0))
            .map_err(|_| ProjectError::Declined("count threads"))?;
        if live > 0 {
            return Err(ProjectError::Declined("the project has threads to delete first"));
        }
    }
    let command = json!({ "type": "project.delete", "commandId": input["commandId"], "projectId": input["projectId"] });
    commit(db, store, &command, event_id, now_millis)?;
    Ok(Done { clear_settings_overrides: first })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Runs `T3_PROJECT_SVC_STEPS` (`{op, input, eventId, now}`) on the database copy
    /// `T3_PROJECT_SVC_DB` and writes one answer per step to `T3_PROJECT_SVC_OUT`.
    #[test]
    #[ignore = "driven by scripts/check-project-service.mjs"]
    fn project_service_steps() {
        let (Ok(db), Ok(steps), Ok(out)) = (std::env::var("T3_PROJECT_SVC_DB"), std::env::var("T3_PROJECT_SVC_STEPS"), std::env::var("T3_PROJECT_SVC_OUT")) else { return };
        let db = Connection::open(db).unwrap();
        let steps: Vec<Value> = serde_json::from_str(&std::fs::read_to_string(steps).unwrap()).unwrap();
        let store = EventStore::default();
        let results: Vec<Value> = steps
            .iter()
            .map(|s| {
                let (id, now) = (s["eventId"].as_str().unwrap(), s["now"].as_i64().unwrap());
                let done = if s["op"] == "update" { update_project(&db, &store, &s["input"], id, now) } else { delete_project(&db, &store, &s["input"], id, now) };
                match done {
                    Ok(d) => json!({ "ok": { "clearOverrides": d.clear_settings_overrides } }),
                    Err(ProjectError::NotFound { project_id }) => json!({ "err": "ProjectNotFoundError", "projectId": project_id }),
                    Err(ProjectError::Conflict { project_id, workspace_root, conflicting_project_id }) => json!({ "err": "ProjectConflictError", "projectId": project_id, "workspaceRoot": workspace_root, "conflictingProjectId": conflicting_project_id }),
                    Err(ProjectError::Invalid { project_id, detail }) => json!({ "err": "ProjectInvalidError", "projectId": project_id, "detail": detail }),
                    Err(ProjectError::Operation { project_id, .. }) => json!({ "err": "ProjectOperationError", "projectId": project_id }),
                    Err(ProjectError::Declined(why)) => json!({ "declined": why }),
                }
            })
            .collect();
        std::fs::write(out, Value::Array(results).to_string()).unwrap();
    }
}
