//! Stored orchestration contracts used by the shell read path.

use codec_rs::schema::{self, date_time_utc, git_ref_name, optional, required_nullable};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value, json};

#[derive(Deserialize, Serialize)]
struct Text(#[serde(with = "schema::trimmed_non_blank")] String);

#[derive(Deserialize, Serialize)]
struct GitRef(#[serde(with = "git_ref_name")] String);

#[derive(Deserialize, Serialize)]
struct UtcDate(#[serde(with = "date_time_utc")] i64);

#[derive(Deserialize, Serialize)]
#[serde(try_from = "Text")]
struct ProviderId(String);

impl TryFrom<Text> for ProviderId {
    type Error = &'static str;

    fn try_from(Text(id): Text) -> Result<Self, Self::Error> {
        let mut bytes = id.bytes();
        if id.len() <= 64
            && bytes.next().is_some_and(|b| b.is_ascii_alphabetic())
            && bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        {
            Ok(Self(id))
        } else {
            Err("Expected a provider instance ID")
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Actor {
    User,
    Agent,
    System,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum CreationSource {
    Web,
    Mobile,
    Mcp,
    Provider,
    Server,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
enum RuntimeMode {
    ApprovalRequired,
    AutoAcceptEdits,
    Auto,
    FullAccess,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum InteractionMode {
    Default,
    Plan,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum HistoryOrigin {
    Native,
    V1Import,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum SettledOverride {
    Settled,
    Active,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum ParentRelationship {
    Fork,
    Subagent,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Lineage {
    #[serde(deserialize_with = "required_nullable")]
    parent_thread_id: Option<Text>,
    #[serde(deserialize_with = "required_nullable")]
    relationship_to_parent: Option<ParentRelationship>,
    root_thread_id: Text,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    side_chat: Option<bool>,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    workflow_step: Option<bool>,
}

#[derive(Deserialize, Serialize)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
enum ForkSource {
    Run {
        thread_id: Text,
        run_id: Text,
    },
    Node {
        node_id: Text,
    },
    ProviderThread {
        provider_thread_id: Text,
        #[serde(
            default,
            deserialize_with = "optional",
            skip_serializing_if = "Option::is_none"
        )]
        provider_turn_id: Option<Text>,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(untagged)]
enum ModelOptionValue {
    Text(Text),
    Bool(bool),
}

#[derive(Deserialize, Serialize)]
struct ModelOption {
    id: Text,
    value: ModelOptionValue,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct ModelSelection {
    instance_id: ProviderId,
    model: Text,
    #[serde(skip_serializing_if = "Option::is_none")]
    options: Option<Vec<ModelOption>>,
}

fn model_selection<'de, D: Deserializer<'de>>(d: D) -> Result<ModelSelection, D::Error> {
    let mut fields = Map::<String, Value>::deserialize(d)?;
    if !fields.contains_key("instanceId")
        && let Some(provider) = fields.remove("provider")
    {
        fields.insert("instanceId".into(), provider);
    }
    // shortcut: stored option arrays are supported here, port legacy option maps with model options.
    ModelSelection::deserialize(Value::Object(fields)).map_err(serde::de::Error::custom)
}

fn stored_tags<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<String>, D::Error> {
    Ok(Vec::deserialize(Value::deserialize(d)?).unwrap_or_default())
}

/// The fields shared by a stored AppThread and the shell Rust can currently build.
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct ShellThread {
    created_by: Actor,
    creation_source: CreationSource,
    id: Text,
    project_id: Text,
    title: Text,
    provider_instance_id: ProviderId,
    #[serde(deserialize_with = "model_selection")]
    model_selection: ModelSelection,
    runtime_mode: RuntimeMode,
    interaction_mode: InteractionMode,
    #[serde(deserialize_with = "required_nullable")]
    branch: Option<GitRef>,
    #[serde(deserialize_with = "required_nullable")]
    worktree_path: Option<Text>,
    #[serde(deserialize_with = "required_nullable")]
    active_provider_thread_id: Option<Text>,
    lineage: Lineage,
    #[serde(deserialize_with = "required_nullable")]
    forked_from: Option<ForkSource>,
    created_at: UtcDate,
    updated_at: UtcDate,
    #[serde(deserialize_with = "required_nullable")]
    archived_at: Option<UtcDate>,
    settled_at: Option<UtcDate>,
    settled_override: Option<SettledOverride>,
    unsettled_at: Option<UtcDate>,
    snoozed_until: Option<UtcDate>,
    snoozed_at: Option<UtcDate>,
    pinned_at: Option<UtcDate>,
    auto_settle_disabled_at: Option<UtcDate>,
    pin_order_key: Option<Text>,
    #[serde(
        default,
        deserialize_with = "schema::optional_nullable",
        skip_serializing_if = "Option::is_none"
    )]
    active_order_key: Option<Option<Text>>,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    history_origin: Option<HistoryOrigin>,
    last_visited_at: Option<UtcDate>,
    #[serde(
        default,
        deserialize_with = "stored_tags",
        skip_serializing_if = "Vec::is_empty"
    )]
    tags: Vec<String>,
    #[serde(deserialize_with = "required_nullable")]
    deleted_at: Option<UtcDate>,
}

pub fn shell_thread(payload: &str) -> Option<Map<String, Value>> {
    let data: Value = serde_json::from_str(payload).ok()?;
    let fields = data.as_object()?;
    // shortcut: defer nested thread records until their contracts are ported.
    let mut shell = Map::new();
    for key in [
        "opens",
        "titleRegeneration",
        "lastTitleRegeneration",
        "limitRecovery",
    ] {
        if fields.get(key).is_some_and(|value| !value.is_null()) {
            return None;
        }
        shell.insert(key.into(), Value::Null);
    }
    for key in ["linkedPullRequest", "branchPullRequest"] {
        if let Some(value) = fields.get(key) {
            if !value.is_null() {
                return None;
            }
            shell.insert(key.into(), Value::Null);
        }
    }
    for key in [
        "linkOrigin",
        "delegatedFrom",
        "workflowRun",
        "handoff",
        "toolOverrides",
    ] {
        if fields.contains_key(key) {
            return None;
        }
    }
    for key in ["pullRequests", "issues"] {
        if let Some(value) = fields.get(key) {
            if !value.as_array()?.is_empty() {
                return None;
            }
            shell.insert(key.into(), value.clone());
        }
    }
    if fields
        .get("guestShare")
        .is_some_and(|value| !value.is_null())
    {
        return None;
    }
    shell.insert("pullRequests".into(), Value::Array(Vec::new()));
    let thread = ShellThread::deserialize(data).ok()?;
    shell.extend(serde_json::to_value(thread).ok()?.as_object()?.clone());
    Some(shell)
}

pub fn fork_run_ids(payload: &str) -> Option<std::collections::HashSet<String>> {
    let ids: Vec<Text> = serde_json::from_str(payload).ok()?;
    Some(ids.into_iter().map(|Text(id)| id).collect())
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum RuntimeRequestKind {
    Command,
    #[serde(rename = "file-read")]
    FileRead,
    #[serde(rename = "file-change")]
    FileChange,
    #[serde(rename = "mcp-elicitation")]
    McpElicitation,
    Permission,
    DynamicToolCall,
    UserInput,
    AuthRefresh,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum PendingRequestStatus {
    Pending,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum NativeRefStrength {
    Strong,
    Weak,
    None,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)] // The full reference is validated before returning a summary.
struct ProviderRef {
    driver: ProviderId,
    #[serde(deserialize_with = "required_nullable")]
    native_id: Option<Text>,
    strength: NativeRefStrength,
    #[serde(default, deserialize_with = "optional")]
    fingerprint: Option<Text>,
    #[serde(default, deserialize_with = "optional")]
    ordinal: Option<NonNegativeInt>,
}

#[derive(Deserialize)]
#[serde(try_from = "SchemaInt")]
struct NonNegativeInt;

#[derive(Deserialize)]
struct SchemaInt(#[serde(with = "schema::int")] i64);

impl TryFrom<SchemaInt> for NonNegativeInt {
    type Error = &'static str;

    fn try_from(SchemaInt(value): SchemaInt) -> Result<Self, Self::Error> {
        if value < 0 {
            return Err("Expected a nonnegative integer");
        }
        Ok(Self)
    }
}

#[derive(Deserialize)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
#[allow(dead_code)]
enum ResponseCapability {
    Live {
        provider_session_id: Text,
        #[serde(default, deserialize_with = "optional")]
        supports_feedback: Option<bool>,
    },
    Message,
    NotResumable {
        reason: String,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
enum ApprovalDecision {
    Accept,
    AcceptForSession,
    AcceptAlways,
    Decline,
    Cancel,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)] // Stored fields are validated even if the summary does not use them.
struct PendingRuntimeRequest {
    id: Text,
    node_id: Text,
    #[serde(deserialize_with = "required_nullable")]
    provider_turn_id: Option<Text>,
    #[serde(deserialize_with = "required_nullable")]
    native_request_ref: Option<ProviderRef>,
    kind: RuntimeRequestKind,
    status: PendingRequestStatus,
    response_capability: ResponseCapability,
    created_at: UtcDate,
    #[serde(deserialize_with = "required_nullable")]
    resolved_at: Option<UtcDate>,
    #[serde(default, deserialize_with = "optional")]
    decision: Option<ApprovalDecision>,
    #[serde(default, deserialize_with = "optional")]
    feedback: Option<String>,
    #[serde(default, deserialize_with = "optional")]
    answers: Option<Map<String, Value>>,
}

pub fn pending_runtime_request(payload: &str) -> Option<Value> {
    let request: PendingRuntimeRequest = serde_json::from_str(payload).ok()?;
    Some(json!({
        "id": request.id,
        "kind": request.kind,
        "createdAt": serde_json::to_value(request.created_at).ok()?,
        "blocking": !matches!(request.response_capability, ResponseCapability::Message),
    }))
}

/// ProjectionStore's stored run status includes a fallback for unrecognized values.
pub fn shell_run_status(status: Option<&str>) -> &str {
    match status {
        None => "idle",
        Some(
            s @ ("preparing" | "queued" | "starting" | "running" | "waiting" | "completed"
            | "interrupted" | "failed" | "cancelled" | "rolled_back"),
        ) => s,
        Some(_) => "failed",
    }
}

#[derive(Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum FailureClass {
    UsageLimit,
    ProviderError,
    TransportError,
    PermissionError,
    ValidationError,
    Unknown,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderFailure {
    pub class: FailureClass,
    #[serde(deserialize_with = "schema::trimmed_non_blank::deserialize")]
    pub message: String,
    #[serde(deserialize_with = "required_nullable")]
    code: Option<Text>,
    #[serde(rename = "retryable", deserialize_with = "required_nullable")]
    _retryable: Option<bool>,
    pub reset_at: Option<String>,
}

impl ProviderFailure {
    pub fn code(&self) -> Option<&str> {
        self.code.as_ref().map(|code| code.0.as_str())
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum ErrorItemTag {
    Error,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum FailedItemStatus {
    Failed,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)] // Base fields are validated even when the shell only needs the failure.
struct FailedTurnItem {
    #[serde(rename = "type")]
    tag: ErrorItemTag,
    id: Text,
    thread_id: Text,
    #[serde(deserialize_with = "required_nullable")]
    run_id: Option<Text>,
    #[serde(deserialize_with = "required_nullable")]
    node_id: Option<Text>,
    #[serde(deserialize_with = "required_nullable")]
    provider_thread_id: Option<Text>,
    #[serde(deserialize_with = "required_nullable")]
    provider_turn_id: Option<Text>,
    #[serde(deserialize_with = "required_nullable")]
    native_item_ref: Option<()>,
    #[serde(deserialize_with = "required_nullable")]
    parent_item_id: Option<Text>,
    #[serde(deserialize_with = "schema::int::deserialize")]
    ordinal: i64,
    status: FailedItemStatus,
    #[serde(deserialize_with = "required_nullable")]
    title: Option<String>,
    #[serde(deserialize_with = "required_nullable")]
    started_at: Option<UtcDate>,
    #[serde(deserialize_with = "required_nullable")]
    completed_at: Option<UtcDate>,
    updated_at: UtcDate,
    failure: ProviderFailure,
}

pub fn turn_item_failure(payload: &str) -> Option<ProviderFailure> {
    let value: Value = serde_json::from_str(payload).ok()?;
    // shortcut: defer failures with extra provider metadata until those contracts are ported.
    if [
        "retry",
        "deferredWork",
        "toolNonExecutionKind",
        "toolSurface",
        "toolIcon",
        "toolSource",
    ]
    .iter()
    .any(|key| value.get(key).is_some())
        || value.get("failure")?.get("verificationUrl").is_some()
    {
        return None;
    }
    let item = FailedTurnItem::deserialize(value).ok()?;
    let failure = item.failure;
    (item.ordinal >= 0
        && failure.message.encode_utf16().count() <= 4096
        && failure
            .code()
            .is_none_or(|code| code.encode_utf16().count() <= 128))
    .then_some(failure)
}
