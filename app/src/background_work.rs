use std::collections::{HashMap, HashSet};

use codec_rs::js::{is_js_space, js_trim};
use serde_json::json;

use super::{
    Deserialize, NonNegativeInt, PositiveInt, ProviderId, Serialize, Text, TurnItemBase,
    TurnItemStatus, Value, optional, required_nullable,
};

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "snake_case")]
enum TaskKind {
    Subagent,
    Command,
    Monitor,
    BackgroundTask,
}

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct TaskDetails {
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    command: Option<String>,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    item_id: Option<Text>,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    source_thread_id: Option<Text>,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    description: Option<Text>,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    parent_task_id: Option<Text>,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    native_item_id: Option<Text>,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    run_id: Option<Text>,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    awaited: Option<bool>,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Task {
    task_id: Text,
    kind: TaskKind,
    #[serde(flatten)]
    details: TaskDetails,
    #[serde(skip_serializing_if = "Option::is_none")]
    provider_instance_id: Option<ProviderId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    child_thread_id: Option<Text>,
}

impl Task {
    pub(super) fn pull_request_watch(id: String, description: String, awaited: bool) -> Self {
        Self {
            task_id: Text(id),
            kind: TaskKind::Monitor,
            details: TaskDetails {
                description: Some(Text(description)),
                awaited: awaited.then_some(true),
                ..TaskDetails::default()
            },
            provider_instance_id: None,
            child_thread_id: None,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredTask {
    task_id: Text,
    #[serde(default, deserialize_with = "optional")]
    kind: Option<String>,
    #[serde(flatten)]
    details: TaskDetails,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredSubagentTask {
    #[serde(default, deserialize_with = "optional", rename = "providerInstanceId")]
    _provider_instance_id: Option<ProviderId>,
    #[serde(default, deserialize_with = "optional")]
    child_thread_id: Option<Text>,
}

pub fn provider_tasks(value: Option<&Value>) -> Option<Vec<Task>> {
    let Some(value) = value else {
        return Some(Vec::new());
    };
    value
        .as_array()?
        .iter()
        .map(|value| {
            let StoredTask {
                task_id,
                kind,
                mut details,
            } = StoredTask::deserialize(value).ok()?;
            if details.awaited == Some(false) {
                return None;
            }
            let mut child_thread_id = None;
            let kind = match kind.as_deref() {
                Some("subagent") => {
                    child_thread_id = StoredSubagentTask::deserialize(value).ok()?.child_thread_id;
                    TaskKind::Subagent
                }
                Some("command") => TaskKind::Command,
                Some("monitor") => TaskKind::Monitor,
                Some("background_task") => TaskKind::BackgroundTask,
                _ => {
                    details = TaskDetails {
                        description: details.description,
                        parent_task_id: details.parent_task_id,
                        ..TaskDetails::default()
                    };
                    TaskKind::BackgroundTask
                }
            };
            Some(Task {
                task_id,
                kind,
                details,
                provider_instance_id: None,
                child_thread_id,
            })
        })
        .collect()
}

#[derive(Deserialize)]
pub struct WorkItem {
    #[serde(flatten)]
    base: TurnItemBase,
    #[serde(flatten)]
    work: Work,
    #[serde(skip)]
    owning_provider_instance_id: Option<ProviderId>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[allow(dead_code)]
enum Work {
    CommandExecution(Command),
    DynamicTool(DynamicTool),
    Subagent(Subagent),
    FileChange(FileChange),
    FileSearch(FileSearch),
    WebSearch(WebSearch),
    Compaction(Compaction),
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
struct FileChange {
    file_name: Text,
    #[serde(default, deserialize_with = "optional")]
    additions: Option<NonNegativeInt>,
    #[serde(default, deserialize_with = "optional")]
    deletions: Option<NonNegativeInt>,
    #[serde(default, deserialize_with = "optional")]
    diff_str: Option<String>,
    #[serde(default, deserialize_with = "optional")]
    old_str: Option<String>,
    #[serde(default, deserialize_with = "optional")]
    new_str: Option<String>,
    #[serde(default, deserialize_with = "optional")]
    changes: Option<Vec<FileChangeDetail>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
struct FileChangeDetail {
    operation: Text,
    path: Text,
    #[serde(default, deserialize_with = "optional")]
    old_path: Option<Text>,
    #[serde(default, deserialize_with = "optional")]
    file_type: Option<Text>,
    #[serde(default, deserialize_with = "optional")]
    mime_type: Option<Text>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
struct FileSearch {
    #[serde(default, deserialize_with = "optional")]
    pattern: Option<String>,
    #[serde(default, deserialize_with = "optional")]
    results: Option<Vec<FileSearchResult>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
struct FileSearchResult {
    #[serde(deserialize_with = "nonempty_string")]
    file_name: String,
    #[serde(default, deserialize_with = "optional")]
    line: Option<PositiveInt>,
    #[serde(default, deserialize_with = "optional")]
    column: Option<PositiveInt>,
    #[serde(default, deserialize_with = "optional")]
    preview: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
struct WebSearch {
    #[serde(default, deserialize_with = "optional")]
    patterns: Option<Vec<String>>,
    #[serde(default, deserialize_with = "optional")]
    results: Option<Vec<WebSearchResult>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
struct WebSearchResult {
    #[serde(default, deserialize_with = "optional")]
    title: Option<String>,
    #[serde(default, deserialize_with = "optional")]
    url: Option<Text>,
    #[serde(default, deserialize_with = "optional")]
    snippet: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
struct Compaction {
    #[serde(deserialize_with = "required_nullable")]
    driver: Option<ProviderId>,
    #[serde(default, deserialize_with = "optional")]
    summary: Option<String>,
    #[serde(default, deserialize_with = "optional")]
    before_token_count: Option<NonNegativeInt>,
    #[serde(default, deserialize_with = "optional")]
    after_token_count: Option<NonNegativeInt>,
}

fn nonempty_string<'de, D: serde::Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    let value = String::deserialize(d)?;
    if value.is_empty() {
        return Err(serde::de::Error::custom("Expected a nonempty string"));
    }
    Ok(value)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)] // Stored fields are checked even when the shell uses only the description.
struct Command {
    input: String,
    #[serde(default, deserialize_with = "optional")]
    output: Option<String>,
    #[serde(default, deserialize_with = "optional")]
    output_omitted: Option<bool>,
    #[serde(default, deserialize_with = "optional")]
    output_indicates_failure: Option<bool>,
    #[serde(default, deserialize_with = "optional")]
    exit_code: Option<super::SchemaInt>,
    #[serde(default, deserialize_with = "optional")]
    monitor: Option<bool>,
    #[serde(default, deserialize_with = "optional")]
    completion_wake: Option<CompletionWake>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum CompletionWake {
    Always,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
struct DynamicTool {
    #[serde(deserialize_with = "required_nullable")]
    tool_name: Option<Text>,
    #[serde(default, deserialize_with = "optional")]
    viewed_image_path: Option<Text>,
    input: Value,
    output: Option<Value>,
    #[serde(default, deserialize_with = "optional")]
    output_omitted: Option<bool>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum SubagentOrigin {
    ProviderNative,
    AppOwned,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
struct Subagent {
    subagent_id: Text,
    origin: SubagentOrigin,
    driver: ProviderId,
    provider_instance_id: ProviderId,
    #[serde(deserialize_with = "required_nullable")]
    child_thread_id: Option<Text>,
    #[serde(default, deserialize_with = "optional")]
    remote_child: Option<RemoteChild>,
    prompt: String,
    #[serde(default, deserialize_with = "optional")]
    progress: Option<String>,
    #[serde(deserialize_with = "required_nullable")]
    result: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
struct RemoteChild {
    environment_id: Text,
    thread_id: Text,
    label: String,
    #[serde(default, deserialize_with = "optional")]
    title: Option<String>,
    #[serde(default, deserialize_with = "optional")]
    run_id: Option<Text>,
    #[serde(default, deserialize_with = "optional")]
    stopped_there: Option<bool>,
    #[serde(default, deserialize_with = "optional")]
    stop_count: Option<NonNegativeInt>,
}

impl WorkItem {
    pub fn decode(payload: &str, owning_provider_instance_id: Option<String>) -> Option<Self> {
        let mut item: Self = serde_json::from_str(payload).ok()?;
        item.owning_provider_instance_id = owning_provider_instance_id
            .map(|id| ProviderId::deserialize(Value::String(id)))
            .transpose()
            .ok()?;
        Some(item)
    }

    fn pending_task(&self) -> Option<Task> {
        if !matches!(
            self.base.status,
            TurnItemStatus::Pending | TurnItemStatus::Running | TurnItemStatus::Waiting
        ) || matches!(&self.work, Work::DynamicTool(tool) if tool.input.get("persistent").and_then(Value::as_bool) == Some(true))
        {
            return None;
        }
        let native_id = self
            .base
            .native_item_ref
            .as_ref()
            .and_then(|reference| reference.native_id.as_ref())
            .unwrap_or(&self.base.id);
        let (task_id, kind, label, child_thread_id) = match &self.work {
            Work::CommandExecution(command) => (
                native_id,
                if command.monitor == Some(true) {
                    TaskKind::Monitor
                } else {
                    TaskKind::Command
                },
                Some(command.input.as_str()),
                None,
            ),
            Work::DynamicTool(tool) => (
                native_id,
                TaskKind::BackgroundTask,
                tool.tool_name.as_ref().map(|name| name.0.as_str()),
                None,
            ),
            Work::Subagent(agent) => (
                if matches!(agent.origin, SubagentOrigin::AppOwned) {
                    &agent.subagent_id
                } else {
                    native_id
                },
                TaskKind::Subagent,
                Some(agent.prompt.as_str()),
                agent.child_thread_id.clone(),
            ),
            Work::FileChange(_)
            | Work::FileSearch(_)
            | Work::WebSearch(_)
            | Work::Compaction(_) => return None,
        };
        let description = self
            .base
            .title
            .as_deref()
            .into_iter()
            .chain(label)
            .map(js_trim)
            .find(|text| !text.is_empty())
            .map(|text| Text(text.into()));
        Some(Task {
            task_id: task_id.clone(),
            kind,
            details: TaskDetails {
                description,
                native_item_id: (task_id.0 != native_id.0).then(|| self.base.id.clone()),
                ..TaskDetails::default()
            },
            provider_instance_id: (kind == TaskKind::Subagent)
                .then(|| self.owning_provider_instance_id.clone())
                .flatten(),
            child_thread_id,
        })
    }
}

/// The shell's two MCP tools that can block a thread on another thread.
fn wait_tool(name: &str) -> Option<&str> {
    let name = js_trim(name);
    let name = match name.rsplit_once(is_js_space) {
        Some((prefix, suffix))
            if suffix.eq_ignore_ascii_case("complete")
                || suffix.eq_ignore_ascii_case("completed") =>
        {
            js_trim(prefix)
        }
        _ => name,
    };
    let lower = name.to_ascii_lowercase();
    let aliases = [
        "t3-code-direct",
        "t3_code_direct",
        "t3-code",
        "t3_code",
        "t3code",
    ];
    let is_wait = |candidate: &str| matches!(candidate, "t3_thread_wait" | "delegate_task");
    if let Some(rest) = lower.strip_prefix("mcp__")
        && let Some((server, _)) = rest.split_once("__")
    {
        let tool = &name["mcp__".len() + server.len() + 2..];
        if !server.is_empty() && !tool.is_empty() {
            return (aliases.contains(&server) && is_wait(tool)).then_some(tool);
        }
    }
    for server in [
        "t3-code-direct",
        "t3_code_direct",
        "t3-code_direct",
        "t3_code-direct",
        "t3-code",
        "t3_code",
        "t3code",
    ] {
        if lower.starts_with(server) {
            let rest = &name[server.len()..];
            let tool = rest.strip_prefix(['.', ':', '/']).or_else(|| {
                rest.trim_start_matches(is_js_space)
                    .strip_prefix('·')
                    .map(|tool| tool.trim_start_matches(is_js_space))
            });
            if let Some(tool) = tool.filter(|tool| !tool.is_empty()) {
                return is_wait(tool).then_some(tool);
            }
        }
    }
    let prefix = ["mcp__", "mcp--", "mcp-_", "mcp_-", "mcp_", "mcp-"]
        .into_iter()
        .find(|prefix| lower.starts_with(prefix))
        .unwrap_or("");
    for server in ["t3-code", "t3_code", "t3 code", "t3code"] {
        if lower[prefix.len()..].starts_with(server) {
            let rest = &name[prefix.len() + server.len()..];
            if let Some(tool) = rest
                .strip_prefix("__")
                .filter(|tool| !tool.is_empty())
                .or_else(|| rest.strip_prefix(['-', '_', '.', ':', '/', ' ']))
                && is_wait(tool)
            {
                return Some(tool);
            }
        }
    }
    if is_wait(name) {
        return Some(name);
    }
    if lower.starts_with("t3-code-") {
        return ["t3_thread_wait", "delegate_task"]
            .into_iter()
            .find(|tool| {
                name.strip_suffix(tool)
                    .is_some_and(|prefix| prefix.ends_with('_'))
            });
    }
    None
}

pub fn blocked_on_thread_wait(active_running_id: Option<&str>, items: &[WorkItem]) -> bool {
    let Some(run_id) = active_running_id else {
        return false;
    };
    let mut has_wait = false;
    for item in items {
        if !matches!(
            item.base.status,
            TurnItemStatus::Running | TurnItemStatus::Waiting
        ) || item.base.run_id.as_ref().is_none_or(|id| id.0 != run_id)
            || matches!(&item.work, Work::Subagent(agent) if matches!(agent.origin, SubagentOrigin::AppOwned))
        {
            continue;
        }
        let Work::DynamicTool(tool) = &item.work else {
            return false;
        };
        match tool.tool_name.as_ref().and_then(|name| wait_tool(&name.0)) {
            Some("t3_thread_wait") => {}
            Some("delegate_task")
                if tool.input.get("mode").and_then(Value::as_str) == Some("wait") => {}
            _ => return false,
        }
        has_wait = true;
    }
    has_wait
}

pub fn pending_tasks<'a>(
    has_active_run: bool,
    latest_run: Option<&str>,
    providers: impl Iterator<Item = (&'a str, &'a [Task])>,
    items: &[WorkItem],
    watches: Vec<Task>,
) -> Value {
    if has_active_run {
        return json!([]);
    }
    match latest_run {
        None | Some("idle" | "rolled_back") => return json!(watches),
        Some("cancelled" | "completed" | "failed" | "interrupted" | "waiting") => {}
        _ => return json!([]),
    }
    let mut indices = HashMap::new();
    let mut tasks = Vec::new();
    let mut add = |task: Task, replace: bool| {
        let next = tasks.len();
        let index = *indices.entry(task.task_id.0.clone()).or_insert(next);
        if index == next {
            tasks.push(task);
        } else if replace {
            tasks[index] = task;
        }
    };
    for (instance_id, provider_tasks) in providers {
        for task in provider_tasks {
            let mut task = task.clone();
            if task.kind == TaskKind::Subagent {
                task.provider_instance_id = Some(ProviderId(instance_id.into()));
            }
            add(task, false);
        }
    }
    for task in items.iter().filter_map(WorkItem::pending_task) {
        add(task, false);
    }
    for task in watches {
        add(task, true);
    }
    let mut children = HashSet::new();
    tasks.retain(|task| {
        task.child_thread_id
            .as_ref()
            .is_none_or(|id| children.insert(id.0.clone()))
    });
    json!(tasks)
}
