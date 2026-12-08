//! Thread scoring and ranking: `paletteSearch.ts` lines 1112 to 1643.

use crate::fields::*;
use crate::messages::MESSAGE_PREFIX;
use crate::text::*;
use crate::timsort::sort;

const DAY_MS: f64 = 86_400_000.0;
pub const SEARCH_RECENCY_HALF_LIFE_MS: f64 = 14.0 * DAY_MS;
pub const THREAD_OPEN_DEDUPE_MS: f64 = 600_000.0;
pub const THREAD_SEARCH_PICK_LIMIT: usize = 3;
const THREAD_SEARCH_PICK_MAX_LENGTH: usize = 32;
pub const PICK_WINDOW_MS: f64 = 21.0 * DAY_MS;
pub const PICK_PREFIX_MIN_LENGTH: usize = 3;
const USE_BOOST_LIMIT: f64 = 2.5;
const UNTOUCHED_AUTOMATED_BOOST: f64 = 0.65;
const PINNED_BOOST: f64 = 0.15;
const SETTLED_PENALTY: f64 = 0.15;
const REFERENCE_PREFIX_MIN: usize = 8;
const USER_MESSAGE_SOURCE_BOOST: f64 = 1.35;

/// The `TypeError` the original throws reading a property of `null` or `undefined`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TypeError(pub String);

/// `pickedQuery`.
pub fn picked_query(query: &[u16]) -> Js {
    let words = fold_query_words(query);
    let mut cut = &words[..words.len().min(THREAD_SEARCH_PICK_MAX_LENGTH)];
    if cut.last().is_some_and(|&u| (0xd800..0xdc00).contains(&u)) {
        cut = &cut[..cut.len() - 1];
    }
    trim(cut).to_vec()
}

/// `decay`.
pub fn decay(age_ms: f64) -> f64 {
    2f64.powf(-js_max(0.0, age_ms) / SEARCH_RECENCY_HALF_LIFE_MS)
}

/// One of `opens.picks`; `None` where the original holds `null`.
#[derive(Clone, Debug)]
pub struct Pick {
    pub query: Js,
    pub at: f64,
}

/// `ThreadOpenStats`. Numbers the original reads as `undefined` are NaN.
#[derive(Clone, Debug)]
pub struct Opens {
    pub opened_at: f64,
    pub scored_at: Option<f64>,
    pub score: f64,
    pub picks: Vec<Option<Pick>>,
}

#[derive(Clone, Debug)]
pub struct PullRequest {
    /// `String(number)`.
    pub number: Js,
    /// Present when truthy.
    pub title: Option<Js>,
    pub references: Vec<Js>,
}

/// `ThreadSearchSubject`. `title` is `None` when the original's is `undefined`; `activity_at`
/// is `None` for `null` and NaN for `undefined`; a `None` pull request is a `null` entry.
#[derive(Clone, Debug, Default)]
pub struct Subject {
    pub id: Option<Js>,
    pub title: Option<Js>,
    pub branch: Option<Js>,
    pub project_title: Option<Js>,
    pub environment_label: Option<Js>,
    pub pull_requests: Vec<Option<PullRequest>>,
    pub activity_at: Option<f64>,
    pub opens: Option<Opens>,
    pub untouched_automated: bool,
    pub settled: bool,
    pub pinned: bool,
}

fn truthy(text: &Option<Js>) -> Option<&Js> {
    text.as_ref().filter(|t| !t.is_empty())
}

/// `threadUsageBoost`.
pub fn thread_usage_boost(thread: &Subject, now: f64) -> f64 {
    if thread.untouched_automated {
        return UNTOUCHED_AUTOMATED_BOOST;
    }
    let recency = thread.activity_at.map_or(0.0, |at| decay(now - at));
    let opens = thread.opens.as_ref().map_or(0.0, |o| {
        o.score * decay(now - o.scored_at.unwrap_or(o.opened_at))
    });
    let lifecycle = (if thread.pinned { PINNED_BOOST } else { 0.0 })
        - (if thread.settled { SETTLED_PENALTY } else { 0.0 });
    js_min(
        USE_BOOST_LIMIT,
        1.0 + recency + 0.5 * (1.0 + opens).log2() + lifecycle,
    )
}

fn not_cut(text: &[u16], end: usize) -> bool {
    !text.get(end).is_some_and(|&u| digit(u32::from(u)))
}

/// `matchReference`.
fn match_reference(normalized_query: &[u16], thread: &Subject) -> Option<FieldsMatch> {
    if normalized_query.len() < REFERENCE_PREFIX_MIN {
        return None;
    }
    let anywhere = any_code_point(normalized_query, digit);
    let matches = |reference: &Js| {
        let folded = to_lower(reference);
        let at = index_of(&folded, normalized_query, 0);
        if anywhere {
            at.is_some_and(|at| not_cut(&folded, at + normalized_query.len()))
                || (normalized_query.starts_with(&folded)
                    && not_cut(normalized_query, folded.len()))
        } else {
            at == Some(0)
        }
    };
    let by_id = truthy(&thread.id).is_some_and(matches);
    let by_pull_request = || {
        thread
            .pull_requests
            .iter()
            .flatten()
            .any(|pr| pr.references.iter().any(matches))
    };
    (by_id || by_pull_request()).then(|| FieldsMatch {
        quality: 0.6,
        whole_words: false,
        strong: true,
        primary_ranges: Vec::new(),
    })
}

/// `activePick`.
fn active_pick(
    thread: &Subject,
    normalized_query: &[u16],
    now: f64,
) -> Result<Option<Pick>, TypeError> {
    let query = picked_query(normalized_query);
    let prefix = query.len() >= PICK_PREFIX_MIN_LENGTH;
    let mut exact: Option<&Pick> = None;
    let mut latest: Option<&Pick> = None;
    for pick in thread.opens.iter().flat_map(|o| &o.picks) {
        let Some(pick) = pick else {
            return Err(TypeError(
                "Cannot read properties of null (reading 'at')".into(),
            ));
        };
        if now - pick.at > PICK_WINDOW_MS {
            continue;
        }
        if pick.query == query && exact.is_none_or(|e| pick.at > e.at) {
            exact = Some(pick);
        }
        let matches = pick.query == query || (prefix && pick.query.starts_with(&query));
        if matches && latest.is_none_or(|l| pick.at > l.at) {
            latest = Some(pick);
        }
    }
    Ok(exact.or(latest).cloned())
}

/// `SearchMatchHint`.
#[derive(Clone, Debug)]
pub struct Hint {
    pub field: &'static str,
    pub label: &'static str,
    pub text: Js,
    pub ranges: Vec<Range>,
}

fn starts_with_ascii(text: &[u16], prefix: &str) -> bool {
    text.len() >= prefix.len() && prefix.encode_utf16().zip(text).all(|(a, &b)| a == b)
}

fn is_lower_hex(u: u16) -> bool {
    matches!(u, 0x30..=0x39 | 0x61..=0x66)
}

/// `text.replace(WORKTREE_BRANCH_PREFIX_PATTERN, "")`.
fn strip_worktree_prefix(text: &[u16]) -> &[u16] {
    for prefix in ["t3/", "t3code/"] {
        if starts_with_ascii(text, prefix)
            && text
                .get(prefix.len())
                .is_some_and(|&u| !space(u32::from(u)))
        {
            return &text[prefix.len()..];
        }
    }
    if starts_with_ascii(text, "t3-")
        && text.len() == 11
        && text[3..].iter().all(|&u| is_lower_hex(u))
    {
        return &text[3..];
    }
    text
}

/// `searchableBranch`.
fn searchable_branch(branch: &Option<Js>) -> Option<Js> {
    truthy(branch).map(|b| strip_worktree_prefix(b).to_vec())
}

/// `threadFieldQuery`.
fn thread_field_query(normalized_query: &[u16]) -> Js {
    let phrase = exact_phrase(normalized_query);
    let mut stripped: &[u16] = phrase.unwrap_or(normalized_query);
    for alternative in ["pr", "pull request", "pull"] {
        if !starts_with_ascii(stripped, alternative) {
            continue;
        }
        let mut at = alternative.len();
        while stripped.get(at).is_some_and(|&u| space(u32::from(u))) {
            at += 1;
        }
        let is_digit = |i: usize| stripped.get(i).is_some_and(|u| (0x30..=0x39).contains(u));
        if is_digit(at) || (stripped.get(at) == Some(&0x23) && is_digit(at + 1)) {
            stripped = &stripped[at..];
            break;
        }
    }
    if stripped.first() == Some(&0x23) {
        let mut at = 1;
        while stripped.get(at).is_some_and(|&u| space(u32::from(u))) {
            at += 1;
        }
        stripped = &stripped[at..];
    }
    let stripped = strip_worktree_prefix(stripped);
    // `.replace(FLAT_BRANCH_QUERY_PREFIX_PATTERN, "$1")`: "t3-" before 1 to 8 hex at a word.
    let mut out = Js::with_capacity(stripped.len());
    let mut i = 0;
    let flat_at = |p: usize| {
        if !starts_with_ascii(&stripped[p..], "t3-") {
            return false;
        }
        let run = stripped[p + 3..]
            .iter()
            .take_while(|&&u| is_lower_hex(u))
            .count();
        (1..=8).contains(&run) && stripped.get(p + 3 + run).is_none_or(|&u| u == 0x20)
    };
    while i < stripped.len() {
        if i == 0 && flat_at(0) {
            i = 3;
            continue;
        }
        if stripped[i] == 0x20 && flat_at(i + 1) {
            out.push(0x20);
            i += 4;
            continue;
        }
        out.push(stripped[i]);
        i += 1;
    }
    if phrase.is_none() || out.is_empty() {
        out
    } else {
        let mut quoted = vec![0x22];
        quoted.extend(out);
        quoted.push(0x22);
        quoted
    }
}

fn pull_request_label(pr: &PullRequest, with_title: bool) -> Js {
    let mut text = vec![0x23];
    text.extend(&pr.number);
    if with_title && let Some(title) = &pr.title {
        text.push(0x20);
        text.extend(title);
    }
    text
}

/// `threadSearchFields`.
fn thread_search_fields(thread: &Subject) -> Result<Vec<Weighted>, TypeError> {
    let mut fields = vec![Weighted {
        value: thread.title.clone().unwrap_or_default(),
        weight: 1.0,
        mid_word: true,
        ..Weighted::default()
    }];
    for pr in &thread.pull_requests {
        let Some(pr) = pr else {
            return Err(TypeError(
                "Cannot read properties of null (reading 'number')".into(),
            ));
        };
        fields.push(Weighted {
            value: pull_request_label(pr, false),
            weight: 1.0,
            ..Weighted::default()
        });
        if let Some(title) = &pr.title {
            fields.push(Weighted {
                value: title.clone(),
                weight: 0.5,
                ..Weighted::default()
            });
        }
    }
    if let Some(branch) = searchable_branch(&thread.branch).filter(|b| !b.is_empty()) {
        fields.push(Weighted {
            value: branch,
            weight: 0.6,
            ..Weighted::default()
        });
    }
    for label in [&thread.project_title, &thread.environment_label] {
        if let Some(value) = truthy(label) {
            fields.push(Weighted {
                value: value.clone(),
                weight: 0.25,
                context: true,
                ..Weighted::default()
            });
        }
    }
    Ok(fields)
}

fn holds(text: &[u16], query: &[u16], typos: bool) -> Option<Vec<Range>> {
    let field = [Weighted {
        value: text.to_vec(),
        weight: 1.0,
        ..Weighted::default()
    }];
    match_search_fields(query, &prepare(&field), typos).map(|m| m.primary_ranges)
}

/// `matchHint`.
fn match_hint(normalized_query: &[u16], thread: &Subject, typos: bool) -> Option<Hint> {
    let mut candidates: Vec<(&'static str, &'static str, Option<Js>)> = thread
        .pull_requests
        .iter()
        .flatten()
        .map(|pr| ("pull-request", "PR", Some(pull_request_label(pr, true))))
        .collect();
    candidates.push(("branch", "Branch", searchable_branch(&thread.branch)));
    candidates.push(("project", "Project", thread.project_title.clone()));
    candidates.push((
        "environment",
        "Environment",
        thread.environment_label.clone(),
    ));
    let hint_for = |query: &[u16]| {
        candidates.iter().find_map(|(field, label, text)| {
            let text = truthy(text)?;
            let ranges = holds(text, query, typos)?;
            Some(Hint {
                field,
                label,
                text: text.clone(),
                ranges,
            })
        })
    };
    if let Some(whole) = hint_for(normalized_query) {
        return Some(whole);
    }
    let (tokens, filler_optional) = query_tokens(normalized_query);
    let mut project_ranges = Vec::new();
    let mut rest: Vec<Js> = Vec::new();
    let mut words = 0;
    for token in tokens {
        if filler_optional && is_filler(&token) {
            continue;
        }
        words += 1;
        let in_project = truthy(&thread.project_title).and_then(|p| holds(p, &token, typos));
        if let Some(ranges) = in_project {
            project_ranges.extend(ranges);
        } else if truthy(&thread.environment_label)
            .is_none_or(|e| holds(e, &token, typos).is_none())
        {
            rest.push(token);
        }
    }
    if rest.len() == words {
        return None;
    }
    if !rest.is_empty() {
        return hint_for(&join(&rest, b' '));
    }
    let project = truthy(&thread.project_title)?;
    if project_ranges.is_empty() {
        return None;
    }
    Some(Hint {
        field: "project",
        label: "Project",
        text: project.clone(),
        ranges: merge_ranges(&project_ranges),
    })
}

/// `ThreadSearchMatch`, with `explain()` evaluated into `hint`.
#[derive(Clone, Debug)]
pub struct ThreadMatch {
    pub score: f64,
    pub quality: f64,
    pub whole_words: bool,
    pub group_quality: f64,
    pub strong: bool,
    pub ranges: Vec<Range>,
    /// `Some` when the original has `explain`; its result may be `None` (`undefined`).
    pub hint: Option<Option<Hint>>,
    pub picked_at: Option<f64>,
    pub picked_exactly: bool,
}

/// `scoreThreadSearch`.
pub fn score_thread_search(
    normalized_query: &[u16],
    thread: &Subject,
    now: f64,
    typos: bool,
    picks: bool,
) -> Result<Option<ThreadMatch>, TypeError> {
    let fields = thread_search_fields(thread)?;
    let field_query = thread_field_query(normalized_query);
    if thread.title.is_none() {
        // The original reads `undefined.length` once it scans the fields for a word.
        let reaches_fields = match exact_phrase(&field_query) {
            Some(phrase) => phrase.iter().any(|&u| u != 0x20),
            None => field_query.iter().any(|&u| u != 0x20),
        };
        if reaches_fields {
            return Err(TypeError(
                "Cannot read properties of undefined (reading 'length')".into(),
            ));
        }
    }
    let field_match = match_search_fields(&field_query, &prepare(&fields), typos);
    let reference_match = if field_match.is_some() {
        None
    } else {
        match_reference(
            exact_phrase(normalized_query).unwrap_or(normalized_query),
            thread,
        )
    };
    let is_reference = reference_match.is_some();
    let Some(m) = field_match.or(reference_match) else {
        return Ok(None);
    };
    let title_shows_match = !m.primary_ranges.is_empty();
    let check_hint = !title_shows_match && !is_reference && field_query.contains(&0x20);
    let checked_hint = if check_hint {
        match_hint(&field_query, thread, typos)
    } else {
        None
    };
    if check_hint && checked_hint.is_none() {
        return Ok(None);
    }
    let hint = (!title_shows_match).then(|| {
        if is_reference {
            Some(Hint {
                field: "reference",
                label: "ID or link",
                text: normalized_query.to_vec(),
                ranges: Vec::new(),
            })
        } else {
            checked_hint.or_else(|| match_hint(&field_query, thread, typos))
        }
    });
    let pick = if picks {
        active_pick(thread, normalized_query, now)?
    } else {
        None
    };
    let picked_exactly = pick
        .as_ref()
        .is_some_and(|p| p.query == picked_query(normalized_query));
    Ok(Some(ThreadMatch {
        score: m.quality * thread_usage_boost(thread, now),
        quality: m.quality,
        whole_words: m.whole_words,
        group_quality: js_min(m.quality, WHOLE_NAME - 0.01),
        strong: m.strong,
        ranges: m.primary_ranges,
        hint,
        picked_at: pick.map(|p| p.at),
        picked_exactly,
    }))
}

/// `matchClass`.
fn match_class(quality: f64) -> f64 {
    if quality >= WHOLE_NAME {
        3.0
    } else if quality >= 0.7 {
        2.0
    } else if quality >= 0.4 {
        1.0
    } else {
        0.0
    }
}

/// `a || b || …` over comparator terms: the first that is neither 0 nor NaN.
fn first_nonzero(terms: impl IntoIterator<Item = f64>) -> f64 {
    let mut last = 0.0;
    for term in terms {
        last = term;
        if term != 0.0 && !term.is_nan() {
            return term;
        }
    }
    last
}

/// `rankSearchItems` over threads scored by `scoreThreadSearch`: indexes and matches, best first.
pub fn rank_threads(
    normalized_query: &[u16],
    threads: &[Subject],
    now: f64,
    picks: bool,
) -> Result<Vec<(usize, ThreadMatch)>, TypeError> {
    let rank = |typos: bool| -> Result<Vec<(usize, ThreadMatch)>, TypeError> {
        let mut ranked = Vec::new();
        for (index, thread) in threads.iter().enumerate() {
            if let Some(m) = score_thread_search(normalized_query, thread, now, typos, picks)? {
                ranked.push((index, m));
            }
        }
        Ok(ranked)
    };
    let mut ranked = rank(false)?;
    if !ranked.iter().any(|(_, m)| m.strong) {
        ranked = rank(true)?;
    }
    let word_match = |m: &ThreadMatch| js_min(match_class(m.quality), 2.0);
    let exact_pick_at = |m: &ThreadMatch| {
        if m.picked_exactly {
            m.picked_at.unwrap_or(0.0)
        } else {
            0.0
        }
    };
    let whole_word = |m: &ThreadMatch| f64::from(u8::from(m.whole_words));
    sort(&mut ranked, |(_, left), (_, right)| {
        first_nonzero([
            word_match(right) - word_match(left),
            exact_pick_at(right) - exact_pick_at(left),
            match_class(right.quality) - match_class(left.quality),
            right.picked_at.unwrap_or(0.0) - left.picked_at.unwrap_or(0.0),
            whole_word(right) - whole_word(left),
            right.score - left.score,
        ])
    });
    Ok(ranked)
}

/// A message hit as `rankMessageMatches` reads it.
#[derive(Clone, Debug)]
pub struct MessageHit {
    pub subject: Option<Subject>,
    pub user: bool,
    /// `match.quality ?? 1`.
    pub quality: f64,
    /// `match.hits ?? 1`.
    pub hits: f64,
    /// `match.messageCreatedAt ?? ""`.
    pub message_created_at: Js,
}

/// `rankMessageMatches`: hit indexes in rank order.
pub fn rank_message_matches(
    matches: &[MessageHit],
    normalized_query: &[u16],
    now: f64,
    picks: bool,
    without_title_matches: bool,
) -> Result<Vec<usize>, TypeError> {
    #[derive(Clone)]
    struct Ranked {
        index: usize,
        quality: f64,
        picked_at: f64,
        score: f64,
    }
    let mut ranked = Vec::new();
    for (index, hit) in matches.iter().enumerate() {
        let Some(subject) = &hit.subject else {
            continue;
        };
        if without_title_matches
            && score_thread_search(normalized_query, subject, now, false, false)?.is_some()
        {
            continue;
        }
        let source_boost = if hit.user {
            USER_MESSAGE_SOURCE_BOOST
        } else {
            1.0
        };
        let picked_at = if picks {
            active_pick(subject, normalized_query, now)?.map_or(0.0, |p| p.at)
        } else {
            0.0
        };
        let weight = 1.0 + (1.0 + hit.hits).log2();
        ranked.push(Ranked {
            index,
            quality: hit.quality,
            picked_at,
            score: weight * thread_usage_boost(subject, now) * source_boost,
        });
    }
    let word = |r: &Ranked| f64::from(u8::from(r.quality >= MESSAGE_PREFIX));
    sort(&mut ranked, |left, right| {
        first_nonzero([
            word(right) - word(left),
            right.picked_at - left.picked_at,
            right.quality - left.quality,
            right.score - left.score,
            locale_compare(
                &matches[right.index].message_created_at,
                &matches[left.index].message_created_at,
            ),
        ])
    });
    Ok(ranked.into_iter().map(|r| r.index).collect())
}
