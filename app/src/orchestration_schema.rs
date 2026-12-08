//! Stored orchestration contracts used by the shell read path.

use codec_rs::schema::{self, date_time_utc, git_ref_name, optional, required_nullable};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};

#[path = "background_work.rs"]
pub mod background_work;
#[path = "pull_request_schema.rs"]
mod pull_request_schema;

use background_work::Task;
use pull_request_schema::{LinkedPullRequest, PullRequest};

#[derive(Clone, Deserialize, Serialize)]
struct Text(#[serde(with = "schema::trimmed_non_blank")] String);

#[derive(Deserialize, Serialize)]
struct GitRef(#[serde(with = "git_ref_name")] String);

#[derive(Deserialize, Serialize)]
struct UtcDate(#[serde(with = "date_time_utc")] i64);

#[derive(Clone, Deserialize, Serialize)]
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

pub fn provider_instance_id(value: &Value) -> Option<String> {
    Some(ProviderId::deserialize(value).ok()?.0)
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

/// A stored ModelSelection in its encoded wire form, or `None` where decoding fails.
pub fn model_selection_json(value: &Value) -> Option<Value> {
    serde_json::to_value(model_selection(value).ok()?).ok()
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

/// Schema.optional(Schema.NullOr(record)), presented as `record ?? null`.
fn nullable_record<T: serde::de::DeserializeOwned + Serialize>(
    value: Option<&Value>,
) -> Option<Value> {
    let record = match value {
        Some(value) => Option::<T>::deserialize(value).ok()?,
        None => None,
    };
    serde_json::to_value(record).ok()
}

/// Schema.Finite, written the way JSON.stringify writes a number.
#[derive(Deserialize)]
struct Finite(#[serde(with = "schema::finite")] f64);

impl Serialize for Finite {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if self.0.fract() == 0.0 && self.0.abs() < 9_007_199_254_740_992.0 {
            serializer.serialize_i64(self.0 as i64)
        } else {
            serializer.serialize_f64(self.0)
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(try_from = "String")]
struct PickQuery(String);

impl TryFrom<String> for PickQuery {
    type Error = &'static str;

    fn try_from(query: String) -> Result<Self, Self::Error> {
        // isMaxLength counts UTF-16 code units, as JavaScript string length does.
        if query.encode_utf16().count() <= 32 {
            Ok(Self(query))
        } else {
            Err("Expected at most 32 characters")
        }
    }
}

#[derive(Deserialize, Serialize)]
struct OpenPick {
    query: PickQuery,
    at: Finite,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct ThreadOpens {
    opened_at: Finite,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    scored_at: Option<Finite>,
    #[serde(deserialize_with = "non_negative")]
    score: Finite,
    #[serde(deserialize_with = "at_most_three")]
    picks: Vec<OpenPick>,
}

fn non_negative<'de, D: Deserializer<'de>>(d: D) -> Result<Finite, D::Error> {
    let score = Finite::deserialize(d)?;
    if score.0 >= 0.0 {
        Ok(score)
    } else {
        Err(serde::de::Error::custom(
            "Expected a value greater than or equal to 0",
        ))
    }
}

fn at_most_three<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<OpenPick>, D::Error> {
    let picks = Vec::<OpenPick>::deserialize(d)?;
    if picks.len() <= 3 {
        Ok(picks)
    } else {
        Err(serde::de::Error::custom("Expected at most 3 items"))
    }
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct TitleRegeneration {
    request_id: Text,
    started_at: UtcDate,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum TitleRegenerationStatus {
    Renamed,
    Unchanged,
    Failed,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct LastTitleRegeneration {
    status: TitleRegenerationStatus,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    message: Option<String>,
    request_id: Text,
    completed_at: UtcDate,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct LimitRecovery {
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    request_id: Option<Text>,
    run_id: Text,
    reset_at: String,
    auto_resume: bool,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    snooze: Option<bool>,
}

/// ThreadToolOverrides: optionalKey records keyed by TrimmedNonEmptyString.
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct ToolOverrides {
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    mcp_servers: Option<Switches>,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    skills: Option<Switches>,
}

#[derive(Serialize)]
struct Switches(Map<String, Value>);

impl<'de> Deserialize<'de> for Switches {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let mut switches = Map::new();
        for (name, on) in Map::<String, Value>::deserialize(d)? {
            let Text(name) =
                Text::deserialize(Value::String(name)).map_err(serde::de::Error::custom)?;
            let on = on
                .as_bool()
                .ok_or_else(|| serde::de::Error::custom("Expected a boolean"))?;
            switches.insert(name, Value::Bool(on));
        }
        Ok(Self(switches))
    }
}

/// A `ThreadPullRequestLink[]` JSON column as the contracts decode it, encoded again.
pub fn pull_request_links(text: &str) -> Option<Value> {
    serde_json::to_value(serde_json::from_str::<Vec<PullRequest>>(text).ok()?).ok()
}

/// A `ThreadLinkedPullRequest` JSON column as the contracts decode it, encoded again.
pub fn linked_pull_request(text: &str) -> Option<Value> {
    serde_json::to_value(serde_json::from_str::<LinkedPullRequest>(text).ok()?).ok()
}

pub fn shell_thread(payload: &str) -> Option<(Map<String, Value>, Vec<Task>)> {
    let data: Value = serde_json::from_str(payload).ok()?;
    let fields = data.as_object()?;
    let mut shell = Map::new();
    // LenientThreadOpens: a shape this build cannot read becomes null instead of failing.
    let opens = fields
        .get("opens")
        .and_then(|value| Option::<ThreadOpens>::deserialize(value).ok().flatten());
    shell.insert("opens".into(), serde_json::to_value(opens).ok()?);
    shell.insert(
        "titleRegeneration".into(),
        nullable_record::<TitleRegeneration>(fields.get("titleRegeneration"))?,
    );
    shell.insert(
        "lastTitleRegeneration".into(),
        nullable_record::<LastTitleRegeneration>(fields.get("lastTitleRegeneration"))?,
    );
    shell.insert(
        "limitRecovery".into(),
        nullable_record::<LimitRecovery>(fields.get("limitRecovery"))?,
    );
    if let Some(value) = fields.get("toolOverrides") {
        shell.insert(
            "toolOverrides".into(),
            serde_json::to_value(ToolOverrides::deserialize(value).ok()?).ok()?,
        );
    }
    let pull_requests = match fields.get("pullRequests") {
        Some(value) => Vec::<PullRequest>::deserialize(value).ok()?,
        // shortcut: an implicit legacy link needs the source-control URL parsers.
        None if fields
            .get("linkedPullRequest")
            .is_some_and(|value| !value.is_null()) =>
        {
            return None;
        }
        None => Vec::new(),
    };
    let watches = pull_requests
        .iter()
        .filter_map(PullRequest::watch_task)
        .collect();
    shell.insert(
        "pullRequests".into(),
        serde_json::to_value(pull_requests).ok()?,
    );
    for key in ["linkedPullRequest", "branchPullRequest"] {
        if let Some(value) = fields.get(key) {
            let link = Option::<LinkedPullRequest>::deserialize(value).ok()?;
            shell.insert(key.into(), serde_json::to_value(link).ok()?);
        }
    }
    for key in ["linkOrigin", "delegatedFrom", "workflowRun", "handoff"] {
        if fields.contains_key(key) {
            return None;
        }
    }
    if let Some(value) = fields.get("issues") {
        if !value.as_array()?.is_empty() {
            return None;
        }
        shell.insert("issues".into(), value.clone());
    }
    if fields
        .get("guestShare")
        .is_some_and(|value| !value.is_null())
    {
        return None;
    }
    let thread = ShellThread::deserialize(data).ok()?;
    shell.extend(serde_json::to_value(thread).ok()?.as_object()?.clone());
    Some((shell, watches))
}

pub fn fork_run_ids(payload: &str) -> Option<std::collections::HashSet<String>> {
    let ids: Vec<Text> = serde_json::from_str(payload).ok()?;
    Some(ids.into_iter().map(|Text(id)| id).collect())
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeRequestKind {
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

type NonNegativeInt = BoundedInt<0>;
type PositiveInt = BoundedInt<1>;

#[derive(Deserialize, Serialize)]
#[serde(try_from = "SchemaInt")]
struct BoundedInt<const MIN: i64>(i64);

#[derive(Deserialize)]
struct SchemaInt(#[serde(with = "schema::int")] i64);

impl<const MIN: i64> TryFrom<SchemaInt> for BoundedInt<MIN> {
    type Error = &'static str;

    fn try_from(SchemaInt(value): SchemaInt) -> Result<Self, Self::Error> {
        if value < MIN {
            return Err("Integer is below its schema minimum");
        }
        Ok(Self(value))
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

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingRequestSummary {
    id: Text,
    pub kind: RuntimeRequestKind,
    #[serde(with = "date_time_utc")]
    pub created_at: i64,
    blocking: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    user_only: Option<bool>,
}

pub fn pending_runtime_request(payload: &str) -> Option<PendingRequestSummary> {
    let request: PendingRuntimeRequest = serde_json::from_str(payload).ok()?;
    Some(PendingRequestSummary {
        id: request.id,
        kind: request.kind,
        created_at: request.created_at.0,
        blocking: !matches!(request.response_capability, ResponseCapability::Message),
        user_only: None,
    })
}

#[derive(Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
enum TurnItemStatus {
    Idle,
    Pending,
    Running,
    Waiting,
    Completed,
    Failed,
    Cancelled,
    Interrupted,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)] // Stored fields are validated before summarizing an item.
struct TurnItemBase {
    #[serde(default, deserialize_with = "optional")]
    deferred_work: Option<DeferredWork>,
    #[serde(default, deserialize_with = "optional")]
    tool_non_execution_kind: Option<String>,
    #[serde(default, deserialize_with = "optional")]
    tool_surface: Option<ToolSurface>,
    #[serde(default, deserialize_with = "optional")]
    tool_icon: Option<ToolIcon>,
    #[serde(default, deserialize_with = "optional")]
    tool_source: Option<ToolSource>,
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
    native_item_ref: Option<ProviderRef>,
    #[serde(deserialize_with = "required_nullable")]
    parent_item_id: Option<Text>,
    ordinal: NonNegativeInt,
    status: TurnItemStatus,
    #[serde(deserialize_with = "required_nullable")]
    title: Option<String>,
    #[serde(deserialize_with = "required_nullable")]
    started_at: Option<UtcDate>,
    #[serde(deserialize_with = "required_nullable")]
    completed_at: Option<UtcDate>,
    updated_at: UtcDate,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
struct DeferredWork {
    cursor: Text,
    item_count: PositiveInt,
    last_ordinal: NonNegativeInt,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum ToolSurface {
    Browser,
    Computer,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum ToolSourceKind {
    Browser,
    Computer,
    Integration,
}

#[derive(Deserialize)]
#[allow(dead_code)]
struct ToolSource {
    key: LimitedText<512>,
    name: LimitedText<160>,
    kind: ToolSourceKind,
    #[serde(default, deserialize_with = "optional")]
    icon: Option<ToolIcon>,
}

#[derive(Deserialize)]
#[serde(
    tag = "_tag",
    rename_all = "kebab-case",
    rename_all_fields = "camelCase"
)]
#[allow(dead_code)]
enum ToolIcon {
    Website {
        page_url: LimitedText<4096>,
        #[serde(default, deserialize_with = "optional")]
        favicon_url: Option<LimitedText<4096>>,
        #[serde(default, deserialize_with = "optional")]
        favicon_url_dark: Option<LimitedText<4096>>,
    },
    NativeApp {
        app: ToolApp,
    },
    ThemedLogo {
        logo_url: LimitedText<4096>,
        #[serde(default, deserialize_with = "optional")]
        logo_url_dark: Option<LimitedText<4096>>,
    },
}

#[derive(Deserialize)]
#[serde(
    tag = "_tag",
    rename_all = "kebab-case",
    rename_all_fields = "camelCase"
)]
#[allow(dead_code)]
enum ToolApp {
    AppId { app_id: ToolAppId },
    DisplayName { display_name: LimitedText<160> },
}

#[derive(Deserialize)]
#[serde(try_from = "Text")]
struct LimitedText<const MAX: usize>;

impl<const MAX: usize> TryFrom<Text> for LimitedText<MAX> {
    type Error = &'static str;

    fn try_from(Text(value): Text) -> Result<Self, Self::Error> {
        (value.encode_utf16().count() <= MAX)
            .then_some(Self)
            .ok_or("Text exceeds its schema limit")
    }
}

#[derive(Deserialize)]
#[serde(try_from = "Text")]
struct ToolAppId;

impl TryFrom<Text> for ToolAppId {
    type Error = &'static str;

    fn try_from(Text(value): Text) -> Result<Self, Self::Error> {
        (value.len() <= 512
            && value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-')))
        .then_some(Self)
        .ok_or("Invalid application ID")
    }
}

#[derive(Deserialize)]
pub struct WaitingCard {
    #[serde(flatten)]
    item: TurnItemBase,
    #[serde(flatten)]
    card: CardFields,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[allow(dead_code)]
enum CardFields {
    SecretRequest(SecretRequestFields),
    LinkRequest(LinkRequestFields),
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
struct SecretRequestFields {
    label: Text,
    reason: String,
    #[serde(default, deserialize_with = "optional")]
    url: Option<String>,
    #[serde(default, deserialize_with = "optional")]
    placeholder: Option<String>,
    #[serde(default, deserialize_with = "optional")]
    delivery: Option<SecretDelivery>,
    #[serde(default, deserialize_with = "optional")]
    fields: Option<Vec<SecretField>>,
    secret_status: SecretStatus,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum SecretDelivery {
    File,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum SecretStatus {
    Pending,
    Saved,
    Declined,
    Cancelled,
}

#[derive(Deserialize)]
#[allow(dead_code)]
struct SecretField {
    name: Text,
    label: Text,
    #[serde(default, deserialize_with = "optional")]
    placeholder: Option<String>,
    #[serde(default, deserialize_with = "optional")]
    secret: Option<bool>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
struct LinkRequestFields {
    #[serde(default, deserialize_with = "optional")]
    url: Option<Text>,
    reason: String,
    #[serde(default, deserialize_with = "optional")]
    environment_id: Option<Text>,
    #[serde(default, deserialize_with = "optional")]
    label: Option<String>,
    #[serde(default, deserialize_with = "optional")]
    hint: Option<String>,
    #[serde(default, deserialize_with = "optional")]
    requested_access: Option<McpAccess>,
    link_status: LinkStatus,
    #[serde(default, deserialize_with = "optional")]
    linked_environment_id: Option<Text>,
    #[serde(default, deserialize_with = "optional")]
    linked_label: Option<String>,
    #[serde(default, deserialize_with = "optional")]
    linked_access: Option<McpAccess>,
    #[serde(default, deserialize_with = "optional")]
    failure: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
enum McpAccess {
    ReadOnly,
    ApprovalRequired,
    AutoAcceptEdits,
    Auto,
    FullAccess,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum LinkStatus {
    Pending,
    Linked,
    Declined,
    Cancelled,
    Failed,
}

impl WaitingCard {
    pub fn decode(payload: &str) -> Option<Self> {
        serde_json::from_str(payload).ok()
    }

    pub fn updated_at(&self) -> i64 {
        self.item.updated_at.0
    }

    fn created_at(&self) -> i64 {
        self.item
            .started_at
            .as_ref()
            .unwrap_or(&self.item.updated_at)
            .0
    }

    pub fn still_asks(&self, last_user_message_at: Option<i64>) -> bool {
        !matches!(self.card, CardFields::LinkRequest(_))
            || last_user_message_at.is_none_or(|at| at <= self.created_at())
    }

    pub fn into_summary(self) -> Option<PendingRequestSummary> {
        let created_at = self.created_at();
        self.item.node_id?;
        Some(PendingRequestSummary {
            id: self.item.id,
            kind: RuntimeRequestKind::UserInput,
            created_at,
            blocking: true,
            user_only: Some(true),
        })
    }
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

// shortcut: defer extra turn-item metadata until those contracts are ported.
fn has_extra_turn_item_metadata(value: &Value) -> bool {
    [
        "deferredWork",
        "toolNonExecutionKind",
        "toolSurface",
        "toolIcon",
        "toolSource",
    ]
    .iter()
    .any(|key| value.get(key).is_some())
}

pub fn turn_item_failure(payload: &str) -> Option<ProviderFailure> {
    let value: Value = serde_json::from_str(payload).ok()?;
    if has_extra_turn_item_metadata(&value)
        || value.get("retry").is_some()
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
