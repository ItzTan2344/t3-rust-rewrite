//! The thread-flag half of `Orchestrator.dispatch`: for the commands that only rewrite the thread
//! row (archive, settle, pin, tags, modes and the like), the event type and the updated thread
//! payload the original builds in its `updatedThread` and `eventType` switches (ADR-046).
//! `scripts/check-thread-updates.mjs` runs those very source lines against this port.
//! Left to the original: snooze (ADR-034), pull request links and watches, metadata update with
//! `limitRecovery` or `linkedPullRequest`,
//! workspace move, title regeneration, and every command that needs projection reads first.
#![allow(dead_code)] // no caller until the dispatch loop exists (ADR-046)

use codec_rs::js::js_trim;
use codec_rs::schema::date_time_utc::date_parse;
use serde_json::{Map, Value, json};

/// What the original reads before its reducer for the two commands that need more than the thread.
#[derive(Default)]
pub struct Context {
    /// `thread.unsettle`'s `restoreUnsettledAt`: `None` is undefined, `Some(None)` is null.
    pub restored_unsettled_at: Option<Option<String>>,
    /// `thread.mark-unread`: the visit time, the latest completed run minus one millisecond.
    pub mark_unread_visited_at: Option<String>,
}

/// `DateTime.subtract(latestRunCompletedAt, { milliseconds: 1 })`, as an ISO string.
pub fn minus_one_millisecond(iso: &str) -> Option<String> {
    let millis = date_parse(iso);
    millis.is_finite().then(|| crate::schema::iso(millis as i64 - 1)).flatten()
}

fn set(thread: &mut Map<String, Value>, key: &str, value: Option<Value>) {
    match value {
        Some(value) => thread.insert(key.into(), value),
        None => thread.remove(key), // an `undefined` property is dropped when encoded
    };
}

fn present<'a>(thread: &'a Map<String, Value>, key: &str) -> Option<&'a Value> {
    thread.get(key)
}

/// `value != null`
fn some(thread: &Map<String, Value>, key: &str) -> bool {
    present(thread, key).is_some_and(|v| !v.is_null())
}

/// `link => withPullRequestWatch(link, undefined)`: a live watch becomes the ended one.
fn without_watch(link: &Value) -> Value {
    let mut rest = link.as_object().cloned().unwrap_or_default();
    let (previous, ended) = (rest.remove("watch"), rest.remove("endedWatch"));
    if let Some(watch) = previous.or(ended) {
        rest.insert("endedWatch".into(), watch);
    }
    Value::Object(rest)
}

fn unwatch_pull_requests(thread: &mut Map<String, Value>) {
    let mapped = thread.get("pullRequests").and_then(Value::as_array).map(|links| links.iter().map(without_watch).collect::<Vec<_>>());
    set(thread, "pullRequests", mapped.map(Value::Array));
}

/// A JavaScript number as `JSON.stringify` writes it: integers without a fraction.
fn js_number(n: f64) -> Value {
    if n.fract() == 0.0 && n.abs() < 9_007_199_254_740_992.0 { Value::from(n as i64) } else { Value::from(n) }
}

/// `LenientThreadOpens`: the stored open stats as the thread schema decodes them (unknown keys
/// dropped), or `None` where a value it cannot read becomes null.
pub fn decoded_opens(stored: Option<&Value>) -> Option<Value> {
    let o = stored?.as_object()?;
    let finite = |v: Option<&Value>| v.and_then(Value::as_f64).filter(|n| n.is_finite());
    let opened_at = finite(o.get("openedAt"))?;
    let scored_at = match o.get("scoredAt") {
        None => None,
        Some(v) => Some(finite(Some(v))?),
    };
    let score = finite(o.get("score")).filter(|s| *s >= 0.0)?;
    let picks = o.get("picks")?.as_array().filter(|p| p.len() <= 3)?;
    let picks = picks
        .iter()
        .map(|p| {
            let query = p.get("query")?.as_str().filter(|q| q.encode_utf16().count() <= 32)?;
            Some(json!({ "query": query, "at": js_number(finite(p.get("at"))?) }))
        })
        .collect::<Option<Vec<_>>>()?;
    let mut out = Map::new();
    out.insert("openedAt".into(), js_number(opened_at));
    if let Some(at) = scored_at {
        out.insert("scoredAt".into(), js_number(at));
    }
    out.insert("score".into(), js_number(score));
    out.insert("picks".into(), Value::Array(picks));
    Some(Value::Object(out))
}

/// `recordThreadOpen`: the open stats after an open at `at`, picked by `query` when opened from search.
#[allow(clippy::float_cmp)] // the original compares with !==
pub fn record_thread_open(previous: Option<&Value>, at: f64, query: &str) -> Value {
    use palette_search::score::{PICK_WINDOW_MS, THREAD_OPEN_DEDUPE_MS, THREAD_SEARCH_PICK_LIMIT, decay, picked_query};
    let pick = palette_search::text::string(&picked_query(&palette_search::text::js(query)));
    let num = |v: &Value, key: &str| v.get(key).and_then(Value::as_f64);
    let earlier: Vec<Value> = previous.and_then(|p| p["picks"].as_array()).into_iter().flatten().filter(|e| at - num(e, "at").unwrap_or(f64::NAN) <= PICK_WINDOW_MS).cloned().collect();
    let picks = if pick.is_empty() {
        earlier
    } else {
        let mut picks = vec![json!({ "query": pick, "at": js_number(at) })];
        picks.extend(earlier.into_iter().filter(|e| e["query"] != pick.as_str()));
        picks.truncate(THREAD_SEARCH_PICK_LIMIT);
        picks
    };
    let opened_at = previous.and_then(|p| num(p, "openedAt")).map_or(at, |o| o.max(at));
    let last_scored_at = previous.and_then(|p| num(p, "scoredAt").or_else(|| num(p, "openedAt")));
    if let (Some(previous), Some(last)) = (previous, last_scored_at)
        && at - last < THREAD_OPEN_DEDUPE_MS
    {
        let mut out = previous.as_object().cloned().unwrap_or_default();
        out.insert("openedAt".into(), js_number(opened_at));
        if last != opened_at {
            out.insert("scoredAt".into(), js_number(last));
        }
        out.insert("picks".into(), Value::Array(picks));
        return Value::Object(out);
    }
    let score = match (previous, last_scored_at) {
        (Some(previous), Some(last)) => num(previous, "score").unwrap_or(f64::NAN) * decay(at - last) + 1.0,
        _ => 1.0,
    };
    let mut out = Map::new();
    out.insert("openedAt".into(), js_number(opened_at));
    if at != opened_at {
        out.insert("scoredAt".into(), js_number(at));
    }
    out.insert("score".into(), js_number(score));
    out.insert("picks".into(), Value::Array(picks));
    Value::Object(out)
}

/// `foldDuplicatesInto`: links naming the existing one's pull request fold into one, in its place:
/// a visible one if any is, keeping a watch any of them holds. Returns the survivor's index too.
fn fold_duplicates_into(existing: usize, links: &[Value]) -> (usize, Vec<Value>) {
    use crate::projection_writer::pull_request_key;
    let key = pull_request_key(&links[existing]);
    let duplicates: Vec<usize> = (0..links.len()).filter(|&i| i != existing && pull_request_key(&links[i]) == key).collect();
    if duplicates.is_empty() {
        return (existing, links.to_vec());
    }
    let group: Vec<&Value> = std::iter::once(existing).chain(duplicates.iter().copied()).map(|i| &links[i]).collect();
    let kept = group.iter().find(|l| l["source"] != "stack-dismissed").copied().unwrap_or(&links[existing]);
    let watch = kept.get("watch").or_else(|| group.iter().find_map(|l| l.get("watch")));
    let survivor = match watch {
        Some(watch) if kept.get("watch") != Some(watch) => {
            let mut rest = kept.as_object().cloned().unwrap_or_default();
            rest.remove("endedWatch");
            rest.insert("watch".into(), watch.clone());
            Value::Object(rest)
        }
        _ => kept.clone(),
    };
    let mut out = Vec::new();
    let mut at = existing;
    for (i, link) in links.iter().enumerate() {
        if i == existing {
            at = out.len();
            out.push(survivor.clone());
        } else if !duplicates.contains(&i) {
            out.push(link.clone());
        }
    }
    (at, out)
}

/// `threadIssueKeyOf`.
fn issue_key(key: &Value) -> Option<String> {
    let part = |k: &str| key[k].as_str().map(js_trim);
    Some(format!("{}\0{}\0{}\0{}", key["tracker"].as_str()?, part("host")?.to_lowercase(), part("scope")?.to_lowercase(), part("key")?))
}

/// `None`: not a command this port handles. `Some((eventType, updatedThread))` otherwise.
pub fn plan_thread_update(command: &Value, thread: &Value, now_millis: i64, ctx: &Context) -> Option<(&'static str, Value)> {
    let now = Value::String(crate::schema::iso(now_millis)?);
    let mut t = thread.as_object()?.clone();
    let command_str = |key: &str| command.get(key).cloned();
    let event_type = match command["type"].as_str()? {
        "thread.archive" => {
            t.insert("archivedAt".into(), now.clone());
            t.insert("titleRegeneration".into(), Value::Null);
            t.insert("guestShare".into(), Value::Null);
            unwatch_pull_requests(&mut t);
            t.insert("updatedAt".into(), now);
            "thread.archived"
        }
        "thread.unarchive" => {
            t.insert("archivedAt".into(), Value::Null);
            t.insert("updatedAt".into(), now);
            "thread.unarchived"
        }
        "thread.settle" => {
            let was_pinned = some(&t, "pinnedAt");
            let already = t.get("settledOverride") == Some(&json!("settled")) && present(&t, "settledAt").is_some_and(|v| !v.is_null()) && !was_pinned;
            let settled_at = if already { t.get("settledAt").cloned() } else { Some(command_str("settledAt").filter(|v| !v.is_null()).unwrap_or_else(|| now.clone())) };
            let unchanged_updated_at = already && !some(&t, "snoozedUntil") && !some(&t, "snoozedAt");
            t.insert("settledOverride".into(), json!("settled"));
            set(&mut t, "settledAt", settled_at);
            if let Some(recovery) = t.get("limitRecovery").filter(|v| v.as_object().is_some()).cloned() {
                let mut recovery = recovery;
                recovery["autoResume"] = json!(false);
                recovery["snooze"] = json!(false);
                t.insert("limitRecovery".into(), recovery);
            }
            unwatch_pull_requests(&mut t);
            for key in ["unsettledAt", "pinnedAt", "pinOrderKey", "activeOrderKey", "snoozedUntil", "snoozedAt"] {
                t.insert(key.into(), Value::Null);
            }
            if !unchanged_updated_at {
                t.insert("updatedAt".into(), now);
            }
            "thread.settled"
        }
        "thread.unsettle" => {
            let already_active = t.get("settledOverride") == Some(&json!("active"));
            t.insert("settledOverride".into(), json!("active"));
            t.insert("settledAt".into(), Value::Null);
            let unsettled_at = if already_active {
                t.get("unsettledAt").cloned().filter(|v| !v.is_null()).unwrap_or(Value::Null)
            } else {
                match &ctx.restored_unsettled_at {
                    None => now.clone(),
                    Some(restored) => restored.clone().map_or(Value::Null, Value::String),
                }
            };
            t.insert("unsettledAt".into(), unsettled_at);
            if !already_active {
                t.insert("updatedAt".into(), now);
            }
            "thread.unsettled"
        }
        "thread.auto-settle.set" => {
            let enabled = command["enabled"].as_bool()?;
            let unchanged = enabled == !some(&t, "autoSettleDisabledAt");
            let disabled_at = if enabled { Value::Null } else { t.get("autoSettleDisabledAt").filter(|v| !v.is_null()).cloned().unwrap_or_else(|| now.clone()) };
            t.insert("autoSettleDisabledAt".into(), disabled_at);
            if !unchanged {
                t.insert("updatedAt".into(), now);
            }
            "thread.auto-settle-set"
        }
        "thread.pin" => {
            let already = some(&t, "pinnedAt");
            let settled = t.get("settledOverride") == Some(&json!("settled"));
            let promotes = settled || some(&t, "snoozedUntil");
            let wake = if some(&t, "snoozedUntil") { Some(now.clone()) } else { t.get("lastSnoozeWakeAt").cloned() };
            if !already {
                t.insert("pinnedAt".into(), now.clone());
                if let Some(key) = command.get("orderKey") {
                    t.insert("pinOrderKey".into(), key.clone());
                }
            }
            if settled {
                t.insert("settledOverride".into(), json!("active"));
                t.insert("settledAt".into(), Value::Null);
                t.insert("unsettledAt".into(), now.clone());
            }
            t.insert("snoozedUntil".into(), Value::Null);
            t.insert("snoozedAt".into(), Value::Null);
            set(&mut t, "lastSnoozeWakeAt", wake);
            if !(already && !promotes) {
                t.insert("updatedAt".into(), now);
            }
            "thread.pinned"
        }
        "thread.unpin" => {
            let was_unpinned = !some(&t, "pinnedAt");
            t.insert("pinnedAt".into(), Value::Null);
            t.insert("pinOrderKey".into(), Value::Null);
            if !was_unpinned {
                t.insert("updatedAt".into(), now);
            }
            "thread.unpinned"
        }
        "thread.pin.reorder" => {
            let unchanged = t.get("pinOrderKey") == command.get("orderKey");
            set(&mut t, "pinOrderKey", command_str("orderKey"));
            if !unchanged {
                t.insert("updatedAt".into(), now);
            }
            "thread.pin-reordered"
        }
        "thread.active.reorder" => {
            set(&mut t, "activeOrderKey", command_str("orderKey"));
            "thread.active-reordered"
        }
        "thread.tool-overrides.set" => {
            set(&mut t, "toolOverrides", command_str("toolOverrides"));
            "thread.tool-overrides-updated"
        }
        "thread.tag.set" => {
            let mut tags = t.get("tags").and_then(Value::as_array).cloned().unwrap_or_default();
            let tag = &command["tag"];
            if command["tagged"].as_bool()? {
                if !tags.contains(tag) {
                    tags.push(tag.clone());
                }
            } else {
                tags.retain(|t| t != tag);
            }
            t.insert("tags".into(), Value::Array(tags));
            "thread.tags-updated"
        }
        "thread.mark-unread" => {
            // Retire the wake before rewinding the visit, preserving its settlement timer.
            let expired = some(&t, "snoozedUntil") && present(&t, "snoozedUntil").and_then(Value::as_str).map_or(f64::NAN, date_parse) <= now_millis as f64;
            let wake = t.get("snoozedUntil").cloned();
            t.insert("lastVisitedAt".into(), Value::String(ctx.mark_unread_visited_at.clone()?));
            if expired {
                t.insert("snoozedUntil".into(), Value::Null);
                t.insert("snoozedAt".into(), Value::Null);
                set(&mut t, "lastSnoozeWakeAt", wake);
            }
            "thread.marked-unread"
        }
        "thread.runtime-mode.set" => {
            set(&mut t, "runtimeMode", command_str("runtimeMode"));
            t.insert("updatedAt".into(), now);
            "thread.runtime-mode-updated"
        }
        "thread.interaction-mode.set" => {
            set(&mut t, "interactionMode", command_str("interactionMode"));
            t.insert("updatedAt".into(), now);
            "thread.interaction-mode-updated"
        }
        // Without `limitRecovery` and `linkedPullRequest`, which dispatch leaves to the original.
        "thread.metadata.update" if command.get("limitRecovery").is_none() && command.get("linkedPullRequest").is_none() => {
            if let Some(title) = command_str("title") {
                t.insert("title".into(), title);
                t.insert("titleRenamed".into(), Value::Bool(true));
            }
            for key in ["branch", "worktreePath"] {
                if let Some(value) = command_str(key) {
                    t.insert(key.into(), value);
                }
            }
            if command["regenerateTitle"] == true {
                t.insert("titleRegeneration".into(), json!({ "requestId": command["commandId"], "startedAt": now }));
            } else if command["regenerateTitle"] == false || command.get("title").is_some() {
                t.insert("titleRegeneration".into(), Value::Null);
            }
            t.insert("updatedAt".into(), now);
            "thread.metadata-updated"
        }
        // Dispatch declines legacy single links, branch pull requests and other hosts' URLs first.
        kind @ ("thread.pull-request.link" | "thread.pull-request.unlink") => {
            use crate::projection_writer::{pull_request_key, pull_request_repository};
            let links = t.get("pullRequests").and_then(Value::as_array).cloned().unwrap_or_default();
            let (host, repository) = pull_request_repository(command)?;
            let key = pull_request_key(command)?;
            let same = |link: &Value| pull_request_key(link).as_deref() == Some(key.as_str());
            let existing = links.iter().position(same);
            let unchanged = Some(("thread.pull-request-synced", Value::Object(t.clone())));
            let pull_requests = if kind == "thread.pull-request.link" {
                let source = &command["source"];
                let undismisses = existing.is_some_and(|i| links[i]["source"] == "stack-dismissed") && source != "stack" && source != "stack-dismissed";
                let url = &command["url"];
                if existing.is_some() && !undismisses || existing.is_none() && links.iter().any(|l| l["source"] != "stack-dismissed" && l["url"] == *url) {
                    return unchanged;
                }
                let mut link = match existing {
                    Some(i) => links[i].as_object().cloned().unwrap_or_default(),
                    None => json!({ "host": host, "repository": repository, "number": command["number"] }).as_object().cloned().unwrap_or_default(),
                };
                link.insert("url".into(), url.clone());
                if let Some(web) = command.get("repositoryWebUrl") {
                    link.insert("repositoryWebUrl".into(), web.clone());
                }
                link.insert("source".into(), source.clone());
                if existing.is_none() {
                    for (k, v) in [("linkedAt", now.clone()), ("snapshot", Value::Null), ("stack", Value::Null)] {
                        link.insert(k.into(), v);
                    }
                }
                let mut next: Vec<Value> = links.iter().filter(|l| !same(l)).cloned().collect();
                next.push(Value::Object(link));
                next
            } else {
                let Some(index) = existing else { return unchanged };
                let found = &links[index];
                let number = command["number"].as_f64();
                let keeps_tombstone = found["source"] == "stack"
                    || !found["stack"].is_null()
                    || links.iter().any(|l| l["source"] == "stack-dismissed" && same(l))
                    || links.iter().any(|l| {
                        pull_request_repository(l).is_some_and(|(h, r)| h == host && r == repository)
                            && l["stack"]["layers"].as_array().is_some_and(|layers| layers.iter().any(|layer| layer["number"].as_f64() == number))
                    });
                let (survivor, folded) = fold_duplicates_into(index, &links);
                folded
                    .into_iter()
                    .enumerate()
                    .filter_map(|(i, link)| match i == survivor {
                        false => Some(link),
                        true if keeps_tombstone => {
                            let mut tomb = without_watch(&link);
                            tomb["source"] = json!("stack-dismissed");
                            Some(tomb)
                        }
                        true => None,
                    })
                    .collect()
            };
            t.insert("pullRequests".into(), Value::Array(pull_requests));
            t.insert("linkedPullRequest".into(), Value::Null);
            t.insert("updatedAt".into(), now);
            "thread.pull-request-synced"
        }
        kind @ ("thread.issue.link" | "thread.issue.unlink") => {
            let mut links = t.get("issues").and_then(Value::as_array).cloned().unwrap_or_default();
            let target = issue_key(command)?;
            let existing = links.iter().position(|link| issue_key(link).as_deref() == Some(target.as_str()));
            let field = |key: &str| js_trim(command[key].as_str().unwrap_or_default()).to_owned();
            match (kind, existing) {
                ("thread.issue.unlink", Some(index)) => {
                    links.remove(index);
                }
                ("thread.issue.link", None) => links.push(json!({
                    "tracker": command["tracker"], "host": field("host").to_lowercase(), "scope": field("scope"), "key": field("key"),
                    "projectId": command["projectId"], "url": command["url"], "displayKey": command["displayKey"], "title": command["title"],
                    "source": command["source"], "linkedAt": now,
                })),
                // Already linked, or not linked: the thread as it was.
                _ => return Some(("thread.issue-synced", Value::Object(t))),
            }
            t.insert("issues".into(), Value::Array(links));
            t.insert("updatedAt".into(), now);
            "thread.issue-synced"
        }
        kind @ ("thread.model-selection.set" | "provider.switch") => {
            let selection = command.get("modelSelection")?.clone();
            let switched = kind == "provider.switch" || t.get("providerInstanceId") != Some(&selection["instanceId"]);
            set(&mut t, "providerInstanceId", Some(selection["instanceId"].clone()).filter(|v| !v.is_null()));
            t.insert("modelSelection".into(), selection);
            t.insert("updatedAt".into(), now);
            if switched { "thread.provider-switched" } else { "thread.model-selection-updated" }
        }
        _ => return None,
    };
    Some((event_type, Value::Object(t)))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Runs every case of `T3_THREAD_UPDATE_ORACLE` (written by `scripts/check-thread-updates.mjs`
    /// from the original's own reducer lines) and requires the same event type and thread.
    #[test]
    #[ignore = "driven by scripts/check-thread-updates.mjs"]
    fn thread_updates_match_original() {
        let Ok(path) = std::env::var("T3_THREAD_UPDATE_ORACLE") else { return };
        let cases: Vec<Value> = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        let mut bad = Vec::new();
        for (i, case) in cases.iter().enumerate() {
            let ctx = Context {
                restored_unsettled_at: case.get("restored").map(|r| r.as_str().map(String::from)),
                mark_unread_visited_at: case["visitedAt"].as_str().map(String::from),
            };
            let got = plan_thread_update(&case["command"], &case["thread"], case["now"].as_i64().unwrap(), &ctx).map(|(t, v)| json!({ "eventType": t, "thread": v }));
            let want = Some(case["result"].clone());
            if got != want {
                bad.push(format!("case {i} {} on {}:\n  got  {got:?}\n  want {want:?}", case["command"], case["thread"]));
            }
        }
        assert!(bad.is_empty(), "{} of {} differ:\n{}", bad.len(), cases.len(), bad.iter().take(4).cloned().collect::<Vec<_>>().join("\n"));
        println!("thread updates: {} cases match", cases.len());
    }
}
