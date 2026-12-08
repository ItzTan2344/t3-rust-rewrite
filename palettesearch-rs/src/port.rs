//! The Rust port of `packages/shared/src/paletteSearchEntry.ts`: the palette search calls the
//! server makes, as data. The logic is the plain library `palette-search`; this file reads the
//! bridge's values as the original reads its arguments (`undefined` numbers are NaN, `??`
//! defaults, a `TypeError` where it reads a property of `null`).

#![forbid(unsafe_code)]

use palette_search::score::{
    self as ps, MessageHit, Opens, Pick, PullRequest, Subject, ThreadMatch,
};
use palette_search::text::{Js, js, js_max, string};
use palette_search::{MessageMatcher, Range};
use serde_json::{Map, Value, json};

use crate::js::number;

fn type_error(message: &str) -> String {
    format!("TypeError: {message}")
}

/// `value[key]`; `None` is `undefined`. Only objects carry the keys read here.
fn prop<'a>(value: &'a Value, key: &str) -> Option<&'a Value> {
    value
        .as_object()?
        .get(key)
        .filter(|v| !crate::js::is_undefined(v))
}

/// A JS number; `undefined` and anything else that is not a number reads as NaN.
fn num(value: Option<&Value>) -> f64 {
    value.and_then(crate::js::as_number).unwrap_or(f64::NAN)
}

/// `value ?? fallback` for numbers: `None` when both are `null` or `undefined`.
fn num_or(value: Option<&Value>, fallback: Option<&Value>) -> Option<f64> {
    match value {
        Some(v) if !v.is_null() => Some(num(Some(v))),
        _ => match fallback {
            Some(Value::Null) => None,
            other => Some(num(other)),
        },
    }
}

/// `value ?? fallback`.
fn num_default(value: Option<&Value>, fallback: f64) -> f64 {
    match value {
        None | Some(Value::Null) => fallback,
        some => num(some),
    }
}

fn text(value: Option<&Value>) -> Option<Js> {
    value.and_then(Value::as_str).map(js)
}

fn decode_pick(value: &Value) -> Option<Pick> {
    value.is_object().then(|| Pick {
        query: text(prop(value, "query")).unwrap_or_default(),
        at: num(prop(value, "at")),
    })
}

fn decode_subject(value: &Value) -> Result<Subject, String> {
    if !value.is_object() && !value.is_array() {
        return Err(type_error("Invalid value used as weak map key"));
    }
    let opens = prop(value, "opens")
        .filter(|o| o.is_object())
        .map(|o| Opens {
            opened_at: num(prop(o, "openedAt")),
            scored_at: prop(o, "scoredAt")
                .filter(|v| !v.is_null())
                .map(|v| num(Some(v))),
            score: num(prop(o, "score")),
            picks: prop(o, "picks")
                .and_then(Value::as_array)
                .map(|picks| picks.iter().map(decode_pick).collect())
                .unwrap_or_default(),
        });
    let pull_requests = prop(value, "pullRequests")
        .and_then(Value::as_array)
        .map(|prs| {
            prs.iter()
                .map(|pr| {
                    pr.is_object().then(|| PullRequest {
                        number: js(&match prop(pr, "number") {
                            Some(n) => match crate::js::as_number(n) {
                                Some(n) => crate::js::number_to_string(n),
                                None => codec_rs::js::js_string(n),
                            },
                            None => "undefined".to_owned(),
                        }),
                        title: text(prop(pr, "title")).filter(|t| !t.is_empty()),
                        references: prop(pr, "references")
                            .and_then(Value::as_array)
                            .map(|refs| refs.iter().filter_map(|r| text(Some(r))).collect())
                            .unwrap_or_default(),
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    let flag = |key| prop(value, key) == Some(&Value::Bool(true));
    Ok(Subject {
        id: text(prop(value, "id")),
        title: text(prop(value, "title")),
        branch: text(prop(value, "branch")),
        project_title: text(prop(value, "projectTitle")),
        environment_label: text(prop(value, "environmentLabel")),
        pull_requests,
        activity_at: match prop(value, "activityAt") {
            Some(Value::Null) => None,
            other => Some(num(other)),
        },
        opens,
        untouched_automated: flag("untouchedAutomated"),
        settled: flag("settled"),
        pinned: flag("pinned"),
    })
}

fn ranges(ranges: &[Range]) -> Value {
    Value::Array(
        ranges
            .iter()
            .map(|r| json!({"start": r.start, "end": r.end}))
            .collect(),
    )
}

fn strings(list: &[Js]) -> Value {
    Value::Array(list.iter().map(|s| Value::String(string(s))).collect())
}

fn thread_match(m: &ThreadMatch) -> Value {
    let mut out = Map::new();
    out.insert("score".into(), number(m.score));
    out.insert("quality".into(), number(m.quality));
    out.insert("wholeWords".into(), Value::Bool(m.whole_words));
    out.insert("groupQuality".into(), number(m.group_quality));
    out.insert("strong".into(), Value::Bool(m.strong));
    out.insert("ranges".into(), ranges(&m.ranges));
    if let Some(at) = m.picked_at {
        out.insert("pickedAt".into(), number(at));
    }
    if m.picked_exactly {
        out.insert("pickedExactly".into(), Value::Bool(true));
    }
    if let Some(hint) = &m.hint {
        out.insert(
            "hint".into(),
            hint.as_ref().map_or(Value::Null, |h| {
                json!({"field": h.field, "label": h.label, "text": string(&h.text), "ranges": ranges(&h.ranges)})
            }),
        );
    }
    Value::Object(out)
}

/// `name.map(...)` on an argument that should be an array.
fn list<'a>(value: &'a Value, name: &str) -> Result<&'a Vec<Value>, String> {
    match value {
        Value::Array(items) => Ok(items),
        Value::Null => Err(type_error("Cannot read properties of null (reading 'map')")),
        _ => Err(type_error(&format!("{name}.map is not a function"))),
    }
}

fn type_errors(error: ps::TypeError) -> String {
    type_error(&error.0)
}

/// Port of `foldSearchQuery` (`packages/shared/src/paletteSearchEntry.ts:91`).
pub fn fold_search_query(query: String) -> Result<String, String> {
    Ok(string(&palette_search::fold_search_query(&js(&query))))
}

/// Port of `messageSearchTokens` (`packages/shared/src/paletteSearchEntry.ts:95`).
pub fn message_search_tokens(query: String) -> Result<serde_json::Value, String> {
    let tokens = palette_search::message_search_tokens(&js(&query));
    Ok(json!({
        "long": strings(&tokens.long),
        "short": strings(&tokens.short),
        "words": strings(&tokens.words),
        "exact": tokens.exact,
    }))
}

/// Port of `pickedQuery` (`packages/shared/src/paletteSearchEntry.ts:99`).
pub fn picked_query(query: String) -> Result<String, String> {
    Ok(string(&ps::picked_query(&js(&query))))
}

/// Port of `messageMatch` (`packages/shared/src/paletteSearchEntry.ts:104`).
pub fn message_match(query: String, text: String) -> Result<Option<serde_json::Value>, String> {
    Ok(MessageMatcher::new(&js(&query))
        .matches(&js(&text))
        .map(|m| json!({"quality": number(m.quality), "offset": m.offset})))
}

/// Port of `scoreThreadSearch` (`packages/shared/src/paletteSearchEntry.ts:108`).
pub fn score_thread_search(
    normalized_query: String,
    thread: serde_json::Value,
    now: f64,
    typos: bool,
    picks: bool,
) -> Result<Option<serde_json::Value>, String> {
    let subject = decode_subject(&thread)?;
    Ok(
        ps::score_thread_search(&js(&normalized_query), &subject, now, typos, picks)
            .map_err(type_errors)?
            .as_ref()
            .map(thread_match),
    )
}

/// Port of `rankThreads` (`packages/shared/src/paletteSearchEntry.ts:120`).
pub fn rank_threads(
    normalized_query: String,
    threads: serde_json::Value,
    now: f64,
    picks: bool,
) -> Result<Vec<serde_json::Value>, String> {
    let subjects = list(&threads, "threads")?
        .iter()
        .map(decode_subject)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(
        ps::rank_threads(&js(&normalized_query), &subjects, now, picks)
            .map_err(type_errors)?
            .iter()
            .map(|(index, m)| json!({"index": index, "match": thread_match(m)}))
            .collect(),
    )
}

/// Port of `rankMessageMatches` (`packages/shared/src/paletteSearchEntry.ts:133`).
pub fn rank_message_matches(
    matches: serde_json::Value,
    normalized_query: String,
    now: f64,
    picks: bool,
    without_title_matches: bool,
) -> Result<Vec<f64>, String> {
    let hits = list(&matches, "matches")?
        .iter()
        .map(|hit| {
            let subject = prop(hit, "subject")
                .filter(|s| s.is_object() || s.is_array())
                .map(decode_subject)
                .transpose()?;
            Ok(MessageHit {
                subject,
                user: prop(hit, "source").and_then(Value::as_str) == Some("user"),
                quality: num_default(prop(hit, "quality"), 1.0),
                hits: num_default(prop(hit, "hits"), 1.0),
                message_created_at: text(prop(hit, "messageCreatedAt")).unwrap_or_default(),
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    Ok(ps::rank_message_matches(
        &hits,
        &js(&normalized_query),
        now,
        picks,
        without_title_matches,
    )
    .map_err(type_errors)?
    .into_iter()
    .map(|index| index as f64)
    .collect())
}

/// Port of `recordThreadOpen` (`packages/shared/src/paletteSearchEntry.ts:150`).
pub fn record_thread_open(
    previous: Option<serde_json::Value>,
    at: f64,
    query: Option<String>,
) -> Result<serde_json::Value, String> {
    let previous = previous.filter(|p| !p.is_null() && !crate::js::is_undefined(p));
    let pick = ps::picked_query(&js(query.as_deref().unwrap_or("")));
    let pick_value = Value::String(string(&pick));
    let mut earlier = Vec::new();
    if let Some(picks) = previous
        .as_ref()
        .and_then(|p| prop(p, "picks"))
        .filter(|p| !p.is_null())
    {
        let Some(picks) = picks.as_array() else {
            return Err(type_error("picks.filter is not a function"));
        };
        for entry in picks {
            if entry.is_null() {
                return Err(type_error("Cannot read properties of null (reading 'at')"));
            }
            if at - num(prop(entry, "at")) <= ps::PICK_WINDOW_MS {
                earlier.push(entry.clone());
            }
        }
    }
    let picks = if pick.is_empty() {
        earlier
    } else {
        let mut picks = vec![json!({"query": pick_value.clone(), "at": number(at)})];
        picks.extend(
            earlier
                .into_iter()
                .filter(|e| prop(e, "query") != Some(&pick_value)),
        );
        picks.truncate(ps::THREAD_SEARCH_PICK_LIMIT);
        picks
    };
    let opened_at = previous
        .as_ref()
        .map_or(at, |p| js_max(num(prop(p, "openedAt")), at));
    let last_scored_at = previous
        .as_ref()
        .and_then(|p| num_or(prop(p, "scoredAt"), prop(p, "openedAt")));
    if let Some(previous) = &previous
        && let Some(last) = last_scored_at
        && at - last < ps::THREAD_OPEN_DEDUPE_MS
    {
        let mut out = previous.as_object().cloned().unwrap_or_default();
        out.insert("openedAt".into(), number(opened_at));
        #[expect(clippy::float_cmp, reason = "the original compares with !==")]
        if last != opened_at {
            out.insert("scoredAt".into(), number(last));
        }
        out.insert("picks".into(), Value::Array(picks));
        return Ok(Value::Object(out));
    }
    let score = match (&previous, last_scored_at) {
        (Some(previous), Some(last)) => num(prop(previous, "score")) * ps::decay(at - last) + 1.0,
        _ => 1.0,
    };
    let mut out = Map::new();
    out.insert("openedAt".into(), number(opened_at));
    #[expect(clippy::float_cmp, reason = "the original compares with !==")]
    if at != opened_at {
        out.insert("scoredAt".into(), number(at));
    }
    out.insert("score".into(), number(score));
    out.insert("picks".into(), Value::Array(picks));
    Ok(Value::Object(out))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn matched(query: &str, text: &str) -> Option<(f64, usize)> {
        message_match(query.into(), text.into()).unwrap().map(|m| {
            (
                m["quality"].as_f64().unwrap(),
                m["offset"].as_u64().unwrap() as usize,
            )
        })
    }

    #[test]
    fn phrases_skip_non_word_hits_and_dropped_accents() {
        // "xfix sidebar" is not the phrase; the second one is.
        assert_eq!(
            matched("fix sidebar", "xfix sidebar then fix sidebar"),
            Some((1.25, 18))
        );
        // An exact phrase allows up to 16 spaces between its words, no more.
        assert_eq!(
            matched("\"fix sidebar\"", &format!("fix{}sidebar", " ".repeat(16))),
            Some((1.25, 0))
        );
        assert_eq!(
            matched("\"fix sidebar\"", &format!("fix{}sidebar", " ".repeat(17))),
            None
        );
        // A decomposed accent the index drops still reads as its letter.
        assert_eq!(
            matched("resume", "re\u{301}sume\u{301}.pdf"),
            Some((1.0, 0))
        );
        // Seven or more hex characters with a digit: a hit inside is not a word.
        assert_eq!(matched("cafe", "commit 7cafe52bb8"), None);
    }

    #[test]
    fn open_at_nan_keeps_scored_at() {
        let open = record_thread_open(None, f64::NAN, None).unwrap();
        assert!(open.get("scoredAt").is_some());
        let open = record_thread_open(None, 5.0, Some("Rust".into())).unwrap();
        assert_eq!(
            open,
            json!({"openedAt": 5, "score": 1, "picks": [{"query": "rust", "at": 5}]})
        );
    }

    #[test]
    fn a_field_equal_to_the_title_is_primary() {
        // The project shares the title's cached field, so its joined-word match counts as the title's.
        let thread = json!({"title": "VS Code", "projectTitle": "VS Code", "activityAt": null});
        let m = score_thread_search("vscode".into(), thread, 0.0, false, false)
            .unwrap()
            .unwrap();
        assert_eq!(
            m["ranges"],
            json!([{"start": 0, "end": 2}, {"start": 3, "end": 7}])
        );
    }

    #[test]
    fn missing_title_throws_only_when_fields_are_scanned() {
        let thread = json!({"activityAt": null});
        assert!(
            score_thread_search(String::new(), thread.clone(), 0.0, false, false)
                .unwrap()
                .is_none()
        );
        assert!(score_thread_search("rust".into(), thread, 0.0, false, false).is_err());
    }
}
