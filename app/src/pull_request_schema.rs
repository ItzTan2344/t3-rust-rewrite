//! Stored pull request links used by the thread shell.

use super::background_work::Task;
use super::{Deserialize, GitRef, NonNegativeInt, PositiveInt, Serialize, Text};
use codec_rs::schema::{optional, optional_nullable, required_nullable};

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct LinkedPullRequest {
    project_id: Text,
    repository: Text,
    number: PositiveInt,
    url: Text,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct PullRequest {
    host: Text,
    repository: Text,
    number: PositiveInt,
    url: Text,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    repository_web_url: Option<Text>,
    source: Source,
    linked_at: String,
    #[serde(deserialize_with = "required_nullable")]
    snapshot: Option<Snapshot>,
    #[serde(deserialize_with = "required_nullable")]
    stack: Option<Stack>,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    watch: Option<Watch>,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    ended_watch: Option<Watch>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Snapshot {
    state: State,
    title: Text,
    head_branch: GitRef,
    base_branch: GitRef,
    is_draft: bool,
    #[serde(deserialize_with = "required_nullable")]
    updated_at: Option<String>,
    synced_at: String,
    #[serde(
        default,
        deserialize_with = "optional_nullable",
        skip_serializing_if = "Option::is_none"
    )]
    closed_at: Option<Option<String>>,
    #[serde(
        default,
        deserialize_with = "optional_nullable",
        skip_serializing_if = "Option::is_none"
    )]
    merged_at: Option<Option<String>>,
    #[serde(
        default,
        deserialize_with = "optional_nullable",
        skip_serializing_if = "Option::is_none"
    )]
    author: Option<Option<Actor>>,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    additions: Option<NonNegativeInt>,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    deletions: Option<NonNegativeInt>,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    changed_files: Option<NonNegativeInt>,
    #[serde(
        default,
        deserialize_with = "optional_nullable",
        skip_serializing_if = "Option::is_none"
    )]
    review_decision: Option<Option<ReviewDecision>>,
    #[serde(
        default,
        deserialize_with = "optional_nullable",
        skip_serializing_if = "Option::is_none"
    )]
    checks_state: Option<Option<ChecksState>>,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    mergeability: Option<Mergeability>,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    rebase_required: Option<bool>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Actor {
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    is_bot: Option<bool>,
    login: Text,
    #[serde(deserialize_with = "required_nullable")]
    name: Option<String>,
    #[serde(deserialize_with = "required_nullable")]
    avatar_url: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Stack {
    kind: StackKind,
    id: Text,
    number: PositiveInt,
    url: Text,
    base: GitRef,
    layers: Vec<StackLayer>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct StackLayer {
    number: PositiveInt,
    head_branch: GitRef,
    state: State,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Watch {
    started_at: String,
    #[serde(deserialize_with = "required_nullable")]
    head_sha: Option<Text>,
    failed_checks: Vec<Text>,
    passed: bool,
    #[serde(default)]
    passed_checks: Vec<Text>,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    owed_checks: Option<Vec<Text>>,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    awaiting_approval: Option<Vec<Text>>,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    approval_announced: Option<bool>,
    remarks_through: String,
    remark_ids: Vec<Text>,
    conflicting: bool,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    rebase_required: Option<bool>,
    #[serde(
        default,
        deserialize_with = "optional_nullable",
        skip_serializing_if = "Option::is_none"
    )]
    merge_queue_removal_id: Option<Option<Text>>,
    wakes: NonNegativeInt,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    awaiting_baseline: Option<AwaitingBaseline>,
    #[serde(
        default,
        deserialize_with = "optional_nullable",
        skip_serializing_if = "Option::is_none"
    )]
    checks_awaited_since: Option<Option<String>>,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    checks_pending: Option<bool>,
    #[serde(
        default,
        deserialize_with = "optional",
        skip_serializing_if = "Option::is_none"
    )]
    until: Option<WatchUntil>,
}

#[derive(Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "kebab-case")]
enum Source {
    Manual,
    Created,
    Agent,
    Stack,
    StackDismissed,
}

#[derive(Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "kebab-case")]
enum State {
    Open,
    Closed,
    Merged,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
enum ReviewDecision {
    Approved,
    ChangesRequested,
    ReviewRequired,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
enum ChecksState {
    Passing,
    Failing,
    Pending,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
enum Mergeability {
    Mergeable,
    Conflicting,
    Unknown,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
enum StackKind {
    Native,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
enum AwaitingBaseline {
    All,
    Checks,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
enum WatchUntil {
    Merged,
}

impl PullRequest {
    pub(super) fn watch_task(&self) -> Option<Task> {
        let watch = self.watch.as_ref()?;
        if self.source == Source::StackDismissed {
            return None;
        }
        let number = self.number.0;
        Some(Task::pull_request_watch(
            format!(
                "pull-request-watch:{}/{}#{number}",
                self.host.0.to_lowercase(),
                self.repository.0.to_lowercase()
            ),
            format!("Watching pull request #{number}"),
            watch.checks_pending != Some(false)
                || watch.until.is_some()
                || self
                    .snapshot
                    .as_ref()
                    .is_some_and(|snapshot| snapshot.state == State::Merged),
        ))
    }
}
