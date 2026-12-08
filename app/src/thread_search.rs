//! ThreadSearch.search (`apps/server/src/orchestration-v2/ThreadSearch.ts`, `messageSearchIndex.ts`):
//! the message hits `orchestration.searchThreads` answers. The SQL is the original's; matching,
//! ranking and snippets are `palette-search`. Anything the original would decode differently or
//! reject returns `None`, so its answer and its errors stay its own.

use std::collections::HashMap;
use std::sync::LazyLock;

use codec_rs::js::{encode_utf16, js_trim, number};
use codec_rs::schema::date_time_utc::date_parse;
use icu_normalizer::DecomposingNormalizerBorrowed;
use icu_properties::CodePointMapData;
use icu_properties::props::{GeneralCategory, GeneralCategoryGroup};
use palette_search::messages::{EXACT_PHRASE_GAP, PHRASE_WORD_ACCENTS};
use palette_search::text::{INDEX_DROPPED_ACCENTS, Js, code_points, js, locale_compare, non_ascii};
use palette_search::{
    MessageHit, MessageMatcher, Opens, Pick, PullRequest, Subject, fold_search_query,
    message_search_tokens, rank_message_matches, rank_threads,
};
use regex::Regex;
use rusqlite::types::Value as Sql;
use rusqlite::{Connection, named_params};
use serde_json::{Value, json};

const MESSAGE_HIT_LIMIT: f64 = 2000.0;
const MESSAGE_CANDIDATE_LIMIT: f64 = 10_000.0;
const MESSAGE_SCAN_LIMIT: f64 = 20_000.0;
const QUERY_MAX_LENGTH: usize = 200;

/// The decoded `OrchestrationV2SearchThreadsInput`.
#[derive(Debug, PartialEq)]
pub struct Request {
    pub query: String,
    pub limit: usize,
    pub project_ids: Option<Vec<String>>,
    pub titles_only: bool,
    pub older_settled_before: Option<String>,
    pub environment_label: Option<String>,
}

/// A ThreadId, ProjectId or MessageId as it decodes: trimmed, not blank.
fn entity(value: &str) -> Option<String> {
    let trimmed = js_trim(value);
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

pub fn decode_request(payload: &Value) -> Option<Request> {
    let fields = payload.as_object()?;
    const KEYS: [&str; 6] = [
        "query",
        "limit",
        "projectIds",
        "environmentLabel",
        "titlesOnly",
        "olderSettledBefore",
    ];
    if fields.keys().any(|key| !KEYS.contains(&key.as_str())) {
        return None;
    }
    let query = js_trim(fields.get("query")?.as_str()?);
    let length = query.encode_utf16().count();
    if !(2..=QUERY_MAX_LENGTH).contains(&length) {
        return None;
    }
    let limit = match fields.get("limit") {
        None => 50,
        Some(limit) => {
            let limit = limit.as_f64()?;
            if limit.fract() != 0.0 || !(1.0..=50.0).contains(&limit) {
                return None;
            }
            limit as usize
        }
    };
    let project_ids = match fields.get("projectIds") {
        None => None,
        Some(ids) => Some(
            ids.as_array()?
                .iter()
                .map(|id| entity(id.as_str()?))
                .collect::<Option<Vec<_>>>()?,
        ),
    };
    let text = |key: &str| match fields.get(key) {
        None => Some(None),
        Some(value) => Some(Some(value.as_str()?.to_owned())),
    };
    let environment_label = text("environmentLabel")?;
    let older_settled_before = text("olderSettledBefore")?;
    let titles_only = match fields.get("titlesOnly") {
        None => false,
        Some(flag) => flag.as_bool()?,
    };
    Some(Request {
        query: query.to_owned(),
        limit,
        project_ids,
        titles_only,
        older_settled_before,
        environment_label,
    })
}

// --- messageSearchIndex.ts ---

/// `BOOTSTRAP_PREFIX_WHITESPACE`: what `\s` matches, for SQLite's ltrim.
const BOOTSTRAP_PREFIX_WHITESPACE: &str = "\t\n\u{b}\u{c}\r \u{a0}\u{1680}\u{2000}\u{2001}\u{2002}\u{2003}\u{2004}\u{2005}\u{2006}\u{2007}\u{2008}\u{2009}\u{200a}\u{2028}\u{2029}\u{202f}\u{205f}\u{3000}\u{feff}";
const ATTACHMENT_ONLY_BOOTSTRAP_PROMPT: &str = "[User attached one or more files without additional text. Respond using the conversation context and the attached files.]";

fn non_placeholder_message_condition(row: &str) -> String {
    format!(
        "CASE
    WHEN NOT json_valid({row}.payload_json) THEN NULL
    WHEN substr(json_extract({row}.payload_json, '$.text'), 1, 11) = 'Ultrathink:' COLLATE NOCASE
      THEN ltrim(substr(json_extract({row}.payload_json, '$.text'), 12), '{BOOTSTRAP_PREFIX_WHITESPACE}')
    ELSE json_extract({row}.payload_json, '$.text')
  END COLLATE BINARY <> '{}'",
        ATTACHMENT_ONLY_BOOTSTRAP_PROMPT.replace('\'', "''")
    )
}

fn excluded_thread(alias: &str) -> String {
    format!(
        "{alias}.deleted_at IS NOT NULL
  OR {alias}.archived_at IS NOT NULL
  OR (
    json_valid({alias}.payload_json) IS 1
    AND (
      json_extract({alias}.payload_json, '$.lineage.relationshipToParent') IS 'subagent'
      OR json_extract({alias}.payload_json, '$.lineage.sideChat') IS 1
      OR json_extract({alias}.payload_json, '$.lineage.workflowStep') IS 1
      OR json_type({alias}.payload_json, '$.delegatedFrom') IS 'object'
      OR json_extract({alias}.payload_json, '$.handoff.state') IS 'departed'
    )
  )"
    )
}

fn searchable_thread(alias: &str) -> String {
    format!("NOT ({})", excluded_thread(alias))
}

fn indexed_message_condition(row: &str) -> String {
    format!(
        "{row}.streaming = 0
  AND json_valid({row}.payload_json)
  AND (
    {row}.role = 'assistant'
    OR (
      {row}.role = 'user'
      AND COALESCE(json_extract({row}.payload_json, '$.createdBy'), 'user') = 'user'
    )
  )
  AND NOT EXISTS (
    SELECT 1 FROM orchestration_v2_projection_threads AS excluded_threads
    WHERE excluded_threads.thread_id = {row}.thread_id
      AND ({})
  )
  AND {}",
        excluded_thread("excluded_threads"),
        non_placeholder_message_condition(row)
    )
}

const READABLE_TEXT: &str =
    "COALESCE(messages.search_text, json_extract(messages.payload_json, '$.text'))";

/// `unaccentedMessageSearchText`.
fn unaccented_message_search_text() -> String {
    let text = format!("replace(replace({READABLE_TEXT}, '’', ''''), '‘', '''')");
    let accents = String::from_utf16_lossy(INDEX_DROPPED_ACCENTS);
    let stripped = accents.chars().fold(text.clone(), |inner, accent| {
        format!("replace({inner}, '{accent}', '')")
    });
    format!("CASE WHEN {text} GLOB '*[{accents}]*' THEN {stripped} ELSE {text} END")
}

// --- ThreadSearch.ts ---

/// Letters of Latin-1 Supplement and Extended-A/B/Additional that fold to one ASCII letter,
/// grouped by that letter in first-seen order (`accentedForms`), and all of them (`ACCENTED_LATIN`).
struct AccentedLatin {
    forms: Vec<(u16, String)>,
    letters: Vec<char>,
}

static ACCENTED: LazyLock<AccentedLatin> = LazyLock::new(|| {
    let mut forms: Vec<(u16, String)> = Vec::new();
    for unit in (0xc0..0x250).chain(0x1e00..0x1f00) {
        let folded = fold_search_query(&[unit]);
        let ([letter], Some(c)) = (folded.as_slice(), char::from_u32(u32::from(unit))) else {
            continue;
        };
        if !(u16::from(b'a')..=u16::from(b'z')).contains(letter) {
            continue;
        }
        match forms.iter_mut().find(|(l, _)| l == letter) {
            Some((_, group)) => group.push(c),
            None => forms.push((*letter, c.to_string())),
        }
    }
    let letters = forms.iter().flat_map(|(_, group)| group.chars()).collect();
    AccentedLatin { forms, letters }
});

/// `MESSAGE_HOLDS_ACCENTED_LATIN`: the text holds one of those letters' UTF-8 lead bytes.
static MESSAGE_HOLDS_ACCENTED_LATIN: LazyLock<String> = LazyLock::new(|| {
    let mut leads: Vec<u8> = Vec::new();
    for c in &ACCENTED.letters {
        let lead = c.to_string().as_bytes()[0];
        if !leads.contains(&lead) {
            leads.push(lead);
        }
    }
    leads
        .iter()
        .map(|lead| format!("instr(CAST(message.text AS BLOB), x'{lead:02x}') > 0"))
        .collect::<Vec<_>>()
        .join(" OR ")
});

fn ascii_letter(c: char) -> Option<char> {
    let folded = fold_search_query(&js(&c.to_string()));
    match folded.as_slice() {
        [unit] => char::from_u32(u32::from(*unit)).filter(char::is_ascii_lowercase),
        _ => None,
    }
}

/// `accentInsensitiveGlob`.
fn accent_insensitive_glob(token: &str) -> String {
    let mut pattern = String::from("*");
    for c in token.chars() {
        if let Some(letter) = ascii_letter(c) {
            let forms = ACCENTED
                .forms
                .iter()
                .find(|(l, _)| u32::from(*l) == u32::from(letter))
                .map_or("", |(_, group)| group.as_str());
            pattern.push('[');
            pattern.push(letter);
            pattern.push(letter.to_ascii_uppercase());
            pattern.push_str(forms);
            pattern.push(']');
        } else if matches!(c, '*' | '?' | '[') {
            pattern.push('[');
            pattern.push(c);
            pattern.push(']');
        } else {
            pattern.push(c);
        }
    }
    pattern.push('*');
    pattern
}

fn is_mark(c: char) -> bool {
    GeneralCategoryGroup::Mark.contains(CodePointMapData::<GeneralCategory>::new().get(c))
}

/// `shortTokenSpellings`.
fn short_token_spellings(token: &str) -> Vec<String> {
    let nfd = DecomposingNormalizerBorrowed::new_nfd();
    let mut spellings = vec![String::new()];
    for c in token.chars() {
        let plain: String = nfd
            .normalize(&c.to_string())
            .chars()
            .filter(|c| !is_mark(*c))
            .collect();
        let plain_upper = plain.to_uppercase();
        let forms = [
            c.to_string(),
            c.to_uppercase().collect(),
            plain,
            plain_upper,
        ];
        spellings = spellings
            .iter()
            .flat_map(|prefix| forms.iter().map(move |form| format!("{prefix}{form}")))
            .collect();
    }
    let mut unique: Vec<String> = Vec::with_capacity(spellings.len());
    for spelling in spellings {
        if !unique.contains(&spelling) {
            unique.push(spelling);
        }
    }
    unique
}

/// `buildMessageSearch`: `match` is `None` to scan.
#[derive(Debug, PartialEq)]
struct MessageSearch {
    fts: Option<String>,
    substrings: Value,
    short_spellings: Value,
    hit_limit: f64,
}

fn build_message_search(query: &str, has_index: bool) -> Option<MessageSearch> {
    let tokens = message_search_tokens(&js(query));
    if tokens.long.is_empty() {
        return None;
    }
    let text = |units: &Js| String::from_utf16_lossy(units);
    let indexed = has_index && tokens.long.iter().all(|t| code_points(t).len() >= 3);
    let narrowing: Vec<&Js> = tokens.short.iter().filter(|t| !non_ascii(t)).collect();
    let phrases = tokens
        .long
        .iter()
        .map(|t| format!("\"{}\"", text(t).replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(" ");
    let phrase_words = tokens.exact && tokens.words.len() > 1;
    let near = (tokens.exact && tokens.long.len() > 1).then(|| {
        let joined: usize =
            tokens.words.iter().map(Vec::len).sum::<usize>() + tokens.words.len() - 1;
        joined + (tokens.words.len() - 1) * (EXACT_PHRASE_GAP + PHRASE_WORD_ACCENTS)
    });
    let checked: Vec<&Js> = if indexed {
        narrowing
    } else {
        tokens.long.iter().chain(narrowing).collect()
    };
    let substrings = checked
        .into_iter()
        .map(|token| {
            let token = text(token);
            json!({
                "token": token,
                "accentInsensitive": accent_insensitive_glob(&token),
                "accented": token.chars().any(|c| ACCENTED.letters.contains(&c)),
            })
        })
        .collect();
    let short_spellings = tokens
        .short
        .iter()
        .filter(|t| non_ascii(t))
        .map(|t| json!(short_token_spellings(&text(t))))
        .collect();
    Some(MessageSearch {
        fts: indexed.then(|| match near {
            None => phrases,
            Some(near) => format!("NEAR({phrases}, {near})"),
        }),
        substrings: Value::Array(substrings),
        short_spellings: Value::Array(short_spellings),
        hit_limit: if phrase_words {
            MESSAGE_CANDIDATE_LIMIT
        } else {
            MESSAGE_HIT_LIMIT
        },
    })
}

/// `messageHitsQuery`: `:fts` and `:window` only where the branch reads them.
fn message_hits_sql(indexed: bool) -> String {
    let selected = format!(
        "SELECT
            messages.message_id AS \"messageId\",
            messages.thread_id AS \"threadId\",
            eligible.project_id AS \"projectId\",
            messages.role AS source,
            {READABLE_TEXT} AS text,
            messages.created_at AS \"messageCreatedAt\""
    );
    let source = if indexed {
        format!(
            "{selected}
          FROM orchestration_v2_message_search
          INNER JOIN orchestration_v2_projection_messages AS messages
            ON messages.rowid = orchestration_v2_message_search.rowid
          INNER JOIN eligible ON eligible.thread_id = messages.thread_id
          WHERE orchestration_v2_message_search MATCH :fts
            AND orchestration_v2_message_search.rowid >= coalesce((
              SELECT orchestration_v2_message_search.rowid FROM orchestration_v2_message_search
              WHERE orchestration_v2_message_search MATCH :fts
              ORDER BY orchestration_v2_message_search.rowid DESC
              LIMIT 1 OFFSET :window
            ), 0)
            AND {}",
            non_placeholder_message_condition("messages")
        )
    } else {
        format!(
            "{selected}
          FROM orchestration_v2_projection_messages AS messages
          INNER JOIN eligible ON eligible.thread_id = messages.thread_id
          WHERE {}
            AND messages.rowid > (
              SELECT coalesce(max(rowid), 0) FROM orchestration_v2_projection_messages
            ) - :window",
            indexed_message_condition("messages")
        )
    };
    let unaccented = unaccented_message_search_text();
    format!(
        "WITH eligible AS MATERIALIZED (
      SELECT threads.thread_id, threads.project_id
      FROM orchestration_v2_projection_threads AS threads
      INNER JOIN projection_projects AS projects
        ON projects.project_id = threads.project_id
      WHERE {searchable}
        AND projects.deleted_at IS NULL
        AND (:project_ids IS NULL
          OR threads.project_id IN (SELECT value FROM json_each(:project_ids)))
        AND threads.thread_id NOT IN (SELECT value FROM json_each(:excluded))
    )
    {source}
      AND messages.message_id NOT LIKE 'async-answer:%'
      AND NOT EXISTS (
        SELECT 1 FROM orchestration_v2_projection_runs AS runs
        WHERE runs.run_id = messages.run_id
          AND (
            runs.status = 'rolled_back'
            OR (
              runs.status = 'cancelled'
              AND NOT EXISTS (
                SELECT 1 FROM orchestration_v2_projection_turn_items AS items
                WHERE items.thread_id = messages.thread_id
                  AND items.type IN ('user_message', 'assistant_message')
                  AND json_valid(items.payload_json)
                  AND json_extract(items.payload_json, '$.messageId') = +messages.message_id
                  AND items.run_id = runs.run_id
                  AND (
                    json_extract(items.payload_json, '$.inputIntent') IS NOT 'queued_turn'
                    OR json_extract(runs.payload_json, '$.startedAt') IS NOT NULL
                  )
              )
            )
          )
      )
      AND NOT EXISTS (
        SELECT 1 FROM (SELECT {unaccented} AS text) AS message,
          json_each(:substrings) AS substring
        WHERE instr(lower(message.text), json_extract(substring.value, '$.token')) = 0
          AND NOT (
            (json_extract(substring.value, '$.accented') OR {holds})
            AND message.text GLOB json_extract(substring.value, '$.accentInsensitive')
          )
      )
      AND NOT EXISTS (
        SELECT 1 FROM (SELECT {unaccented} AS text) AS message,
          json_each(:short_spellings) AS token
        WHERE NOT EXISTS (
          SELECT 1 FROM json_each(token.value) AS spelling
          WHERE instr(message.text, spelling.value) > 0
        )
      )
    ORDER BY {order} DESC
    LIMIT :hit_limit",
        searchable = searchable_thread("threads"),
        holds = *MESSAGE_HOLDS_ACCENTED_LATIN,
        order = if indexed {
            "orchestration_v2_message_search.rowid"
        } else {
            "messages.rowid"
        },
    )
}

const LATEST_USER_MESSAGE_AT: &str = "(
  SELECT messages.updated_at
  FROM orchestration_v2_projection_messages AS messages
  WHERE messages.thread_id = threads.thread_id
    AND messages.role = 'user'
    AND COALESCE(json_extract(messages.payload_json, '$.createdBy'), 'user') = 'user'
    AND json_extract(messages.payload_json, '$.scheduledTaskId') IS NULL
  ORDER BY messages.updated_at DESC, messages.message_id DESC
  LIMIT 1
)";

const HAS_ANY_USER_ROLE_MESSAGE: &str = "EXISTS (
  SELECT 1
  FROM orchestration_v2_projection_messages AS messages
  WHERE messages.thread_id = threads.thread_id
    AND messages.role = 'user'
)";

/// A `SearchRow` as it decodes.
#[derive(Clone)]
struct Row {
    message_id: String,
    thread_id: String,
    project_id: String,
    source: &'static str,
    text: String,
    created_at: Option<String>,
}

fn sql_text(value: Sql) -> Option<String> {
    match value {
        Sql::Text(text) => Some(text),
        _ => None,
    }
}

fn sql_text_or_null(value: Sql) -> Option<Option<String>> {
    match value {
        Sql::Null => Some(None),
        Sql::Text(text) => Some(Some(text)),
        _ => None,
    }
}

fn decode_row(values: [Sql; 6]) -> Option<Row> {
    let [message_id, thread_id, project_id, source, text, created_at] = values;
    Some(Row {
        message_id: entity(&sql_text(message_id)?)?,
        thread_id: entity(&sql_text(thread_id)?)?,
        project_id: entity(&sql_text(project_id)?)?,
        source: match sql_text(source)?.as_str() {
            "user" => "user",
            "assistant" => "assistant",
            _ => return None,
        },
        text: sql_text(text)?,
        created_at: sql_text_or_null(created_at)?,
    })
}

fn query_rows<const N: usize>(
    db: &Connection,
    sql: &str,
    params: &[(&str, &dyn rusqlite::ToSql)],
) -> Option<Vec<[Sql; N]>> {
    let mut statement = db.prepare(sql).ok()?;
    statement
        .query_map(params, |row| {
            let mut values: [Sql; N] = std::array::from_fn(|_| Sql::Null);
            for (i, value) in values.iter_mut().enumerate() {
                *value = row.get(i)?;
            }
            Ok(values)
        })
        .ok()?
        .collect::<Result<Vec<_>, _>>()
        .ok()
}

/// The newest hits, or `None` for a failed read or a row the original would not decode.
fn message_rows(db: &Connection, request: &Request) -> Option<Vec<Row>> {
    let tx = db.unchecked_transaction().ok()?;
    let has_index = tx
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE name = 'orchestration_v2_message_search'",
            [],
            |_| Ok(()),
        )
        .is_ok();
    let Some(search) = build_message_search(&request.query, has_index) else {
        return Some(Vec::new());
    };
    let project_ids = request
        .project_ids
        .as_ref()
        .map(|ids| json!(ids).to_string());
    let substrings = search.substrings.to_string();
    let short_spellings = search.short_spellings.to_string();
    let excluded = "[]";
    let rows = match &search.fts {
        Some(fts) => query_rows::<6>(
            &tx,
            &message_hits_sql(true),
            named_params! {
                ":project_ids": project_ids,
                ":excluded": excluded,
                ":fts": fts,
                ":window": MESSAGE_CANDIDATE_LIMIT - 1.0,
                ":substrings": substrings,
                ":short_spellings": short_spellings,
                ":hit_limit": search.hit_limit,
            },
        )?,
        None => query_rows::<6>(
            &tx,
            &message_hits_sql(false),
            named_params! {
                ":project_ids": project_ids,
                ":excluded": excluded,
                ":window": MESSAGE_SCAN_LIMIT,
                ":substrings": substrings,
                ":short_spellings": short_spellings,
                ":hit_limit": search.hit_limit,
            },
        )?,
    };
    rows.into_iter().map(decode_row).collect()
}

/// `MARKDOWN_LINK`, with JS's `\s`, `\S` and `.` spelled out.
static MARKDOWN_LINK: LazyLock<Regex> = LazyLock::new(|| {
    let s = r"\t\n\x0B\x0C\r \u{a0}\u{1680}\u{2000}-\u{200a}\u{2028}\u{2029}\u{202f}\u{205f}\u{3000}\u{feff}";
    let dot = r"[^\n\r\u{2028}\u{2029}]";
    Regex::new(&format!(
        r#"(!?\[)((?:[^\[\]\n]|\[[^\[\]\n]*\])*)(\]\((?:<(?:\\{dot}|[^<>\\\n])*>|(?:\\[^{s}]|[^(){s}\\]|\([^(){s}]*\))*)(?:[ \t]+(?:"[^"\n]*"|'[^'\n]*'|\((?:\\{dot}|[^()\\\n])*\)))?[ \t]*\))"#
    ))
    .expect("valid markdown link pattern")
});

/// `WEBHOOK_URL_TOKEN`.
static WEBHOOK_URL_TOKEN: LazyLock<Regex> = LazyLock::new(|| {
    let s = r"\t\n\x0B\x0C\r \u{a0}\u{1680}\u{2000}-\u{200a}\u{2028}\u{2029}\u{202f}\u{205f}\u{3000}\u{feff}";
    Regex::new(&format!(
        r#"(/(?:v1/hooks/[0-9a-f]{{16}}|api/hooks)/[^/{s}"'\\]+/)[A-Za-z0-9_-]+"#
    ))
    .expect("valid webhook pattern")
});

/// The message as a thread shows it: links as their text, webhook URL tokens withheld.
fn readable(text: &str) -> String {
    let linked = MARKDOWN_LINK.replace_all(text, "$2");
    WEBHOOK_URL_TOKEN
        .replace_all(&linked, "${1}[withheld]")
        .into_owned()
}

struct Hit {
    row: Row,
    text: Js,
    quality: f64,
    offset: usize,
}

/// JS `a || b || c` over differences: the first that is neither 0 nor NaN.
fn first_nonzero(differences: impl IntoIterator<Item = f64>) -> f64 {
    differences
        .into_iter()
        .find(|d| *d != 0.0 && !d.is_nan())
        .unwrap_or(0.0)
}

fn compare_hits(left: &Hit, right: &Hit) -> f64 {
    let not_user = |hit: &Hit| f64::from(u8::from(hit.row.source != "user"));
    let created = |hit: &Hit| js(hit.row.created_at.as_deref().unwrap_or(""));
    first_nonzero([
        right.quality - left.quality,
        not_user(left) - not_user(right),
        locale_compare(&created(right), &created(left)),
    ])
}

/// `OrchestrationV2ThreadOpens` from its JSON column, `None` where the original reads `null`.
fn decode_opens(column: Option<&str>) -> Option<Opens> {
    let value: Value = serde_json::from_str(column?).ok()?;
    let fields = value.as_object()?;
    let finite = |value: &Value| value.as_f64().filter(|n| n.is_finite());
    let scored_at = match fields.get("scoredAt") {
        None => None,
        Some(at) => Some(finite(at)?),
    };
    let score = finite(fields.get("score")?).filter(|s| *s >= 0.0)?;
    let picks = fields.get("picks")?.as_array()?;
    if picks.len() > 3 {
        return None;
    }
    let picks = picks
        .iter()
        .map(|pick| {
            let query = pick.get("query")?.as_str()?;
            (query.encode_utf16().count() <= 32).then_some(())?;
            Some(Some(Pick {
                query: js(query),
                at: finite(pick.get("at")?)?,
            }))
        })
        .collect::<Option<Vec<_>>>()?;
    Some(Opens {
        opened_at: finite(fields.get("openedAt")?)?,
        scored_at,
        score,
        picks,
    })
}

/// `threadOpens`: the ranking subject of each hit thread, or `None` for a row that would not decode.
fn subjects(db: &Connection, thread_ids: &[&str]) -> Option<HashMap<String, Subject>> {
    let sql = format!(
        "SELECT
        threads.thread_id,
        json_extract(threads.payload_json, '$.opens'),
        json_extract(threads.payload_json, '$.createdAt'),
        {LATEST_USER_MESSAGE_AT},
        {HAS_ANY_USER_ROLE_MESSAGE},
        json_extract(threads.payload_json, '$.createdBy'),
        json_extract(threads.payload_json, '$.settledOverride'),
        json_extract(threads.payload_json, '$.pinnedAt')
      FROM orchestration_v2_projection_threads AS threads
      WHERE threads.thread_id IN (SELECT value FROM json_each(:thread_ids))"
    );
    let tx = db.unchecked_transaction().ok()?;
    let rows = query_rows::<8>(
        &tx,
        &sql,
        named_params! { ":thread_ids": json!(thread_ids).to_string() },
    )?;
    rows.into_iter()
        .map(
            |[
                id,
                opens,
                created_at,
                latest,
                has_any,
                created_by,
                settled,
                pinned,
            ]| {
                let opens = decode_opens(sql_text_or_null(opens)?.as_deref());
                let created_at = sql_text(created_at)?;
                let latest = sql_text_or_null(latest)?;
                let has_any = match has_any {
                    Sql::Integer(n) => n as f64,
                    Sql::Real(n) => n,
                    _ => return None,
                };
                let created_by = sql_text_or_null(created_by)?;
                let settled = sql_text_or_null(settled)?;
                let pinned = sql_text_or_null(pinned)?;
                let untouched_automated = latest.is_none()
                    && opens.is_none()
                    && (created_by.as_deref().is_some_and(|by| by != "user") || has_any > 0.0);
                Some((
                    entity(&sql_text(id)?)?,
                    Subject {
                        title: Some(Vec::new()),
                        activity_at: Some(date_parse(latest.as_deref().unwrap_or(&created_at))),
                        opens,
                        untouched_automated,
                        settled: settled.as_deref() == Some("settled"),
                        pinned: pinned.is_some(),
                        ..Subject::default()
                    },
                ))
            },
        )
        .collect()
}

/// ThreadSearch.search: one ranked match per thread, as the original encodes the result.
pub fn search(db: &Connection, request: &Request, now: f64) -> Option<Value> {
    if request.titles_only {
        return Some(json!({ "matches": [] }));
    }
    let rows = message_rows(db, request)?;
    let matcher = MessageMatcher::new(&js(&request.query));
    let mut order: Vec<String> = Vec::new();
    let mut best: HashMap<String, Hit> = HashMap::new();
    let mut counts: HashMap<String, f64> = HashMap::new();
    for row in rows {
        let text = js(&readable(&row.text));
        let Some(found) = matcher.matches(&text) else {
            continue;
        };
        let hit = Hit {
            row,
            text,
            quality: found.quality,
            offset: found.offset,
        };
        let thread = hit.row.thread_id.clone();
        let current = best.get(&thread);
        if current.is_none_or(|current| hit.quality > current.quality) {
            counts.insert(thread.clone(), 1.0);
        } else if current.is_some_and(|current| hit.quality == current.quality) {
            let count = counts.get(&thread).copied().unwrap_or(1.0);
            counts.insert(thread.clone(), count + 1.0);
        }
        if current.is_none_or(|current| compare_hits(&hit, current) < 0.0) {
            if current.is_none() {
                order.push(thread.clone());
            }
            best.insert(thread, hit);
        }
    }
    let subjects = if order.is_empty() {
        HashMap::new()
    } else {
        subjects(db, &order.iter().map(String::as_str).collect::<Vec<_>>())?
    };
    let hits: Vec<&Hit> = order.iter().filter_map(|thread| best.get(thread)).collect();
    let count = |hit: &Hit| counts.get(&hit.row.thread_id).copied().unwrap_or(1.0);
    let ranked = rank_message_matches(
        &hits
            .iter()
            .map(|hit| MessageHit {
                subject: subjects.get(&hit.row.thread_id).cloned(),
                user: hit.row.source == "user",
                quality: hit.quality,
                hits: count(hit),
                message_created_at: js(hit.row.created_at.as_deref().unwrap_or("")),
            })
            .collect::<Vec<_>>(),
        &fold_search_query(&js(&request.query)),
        now,
        true,
        false,
    )
    .ok()?;
    let matches = ranked
        .into_iter()
        .take(request.limit)
        .map(|index| {
            let hit = hits[index];
            json!({
                "threadId": hit.row.thread_id,
                "projectId": hit.row.project_id,
                "source": hit.row.source,
                "snippet": encode_utf16(&palette_search::snippet::build_search_snippet(
                    &hit.text,
                    hit.offset as f64,
                )),
                "messageCreatedAt": hit.row.created_at,
                "quality": number(hit.quality),
                "hits": number(count(hit)),
                "messageId": hit.row.message_id,
            })
        })
        .collect();
    Some(json!({ "matches": Value::Array(matches) }))
}

// --- searchOlderSettled ---

/// `OLDER_SETTLED_TITLE_ROWS`: the best title matches a client gets rows for.
const OLDER_SETTLED_TITLE_ROWS: usize = 15;
/// `SEARCHED_PULL_REQUEST_TITLES` (`packages/shared/src/threadPullRequests.ts`).
const SEARCHED_PULL_REQUEST_TITLES: usize = 3;

/// `new URL(url).host`, or `None` where the original's `parseUrl(...)?.host` is falsy.
fn url_host(text: &str) -> Option<String> {
    let url = url::Url::parse(text).ok()?;
    let host = url.host_str().filter(|host| !host.is_empty())?;
    Some(match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    })
}

/// `threadSearchPullRequests` over decoded (and encoded again) contract values.
fn search_pull_requests(
    links: Option<&Value>,
    linked: Option<&Value>,
    branch: Option<&Value>,
) -> Option<Vec<Option<PullRequest>>> {
    let entry = |link: &Value, title: Option<&str>| -> Option<PullRequest> {
        let number = link["number"].as_i64()?;
        Some(PullRequest {
            number: js(&number.to_string()),
            title: title.filter(|t| !t.is_empty()).map(js),
            references: vec![
                js(&format!("{}#{number}", link["repository"].as_str()?)),
                js(link["url"].as_str()?),
            ],
        })
    };
    let branch_entry = match branch {
        Some(branch) => vec![Some(entry(branch, None)?)],
        None => Vec::new(),
    };
    let links = match links.and_then(Value::as_array) {
        Some(links) if !links.is_empty() => links,
        _ => {
            let mut result = branch_entry;
            if let Some(linked) = linked {
                result.push(Some(entry(linked, None)?));
            }
            return Some(result);
        }
    };
    let updated_at = |link: &Value| {
        let at = link["snapshot"]["updatedAt"]
            .as_str()
            .or(link["linkedAt"].as_str())
            .unwrap_or("");
        let ms = date_parse(at);
        if ms.is_nan() { 0.0 } else { ms }
    };
    let mut newest_first: Vec<(usize, f64)> = links
        .iter()
        .enumerate()
        .filter(|(_, link)| link["source"] != "stack-dismissed")
        .map(|(index, link)| (index, updated_at(link)))
        .collect();
    // Stable, so equal times keep their index order as the original's tiebreak does.
    newest_first.sort_by(|left, right| right.1.total_cmp(&left.1));
    let branch_link = branch.and_then(|branch| {
        let host = url_host(branch["url"].as_str()?)?;
        let repository = branch["repository"].as_str()?.to_lowercase();
        links.iter().position(|link| {
            link["number"] == branch["number"]
                && link["repository"].as_str().map(str::to_lowercase) == Some(repository.clone())
                && link["url"].as_str().and_then(url_host).as_deref() == Some(host.as_str())
        })
    });
    let mut result = if branch_link.is_some() {
        Vec::new()
    } else {
        branch_entry
    };
    for (rank, (index, _)) in newest_first.into_iter().enumerate() {
        let link = &links[index];
        let title = if rank < SEARCHED_PULL_REQUEST_TITLES {
            link["snapshot"]["title"].as_str()
        } else {
            None
        };
        let mut found = entry(link, title)?;
        if let Some(branch) = branch.filter(|_| branch_link == Some(index))
            && link["url"] != branch["url"]
        {
            found.references.push(js(branch["url"].as_str()?));
        }
        result.push(Some(found));
    }
    Some(result)
}

struct OlderSettledRow {
    id: String,
    subject: Subject,
    created_at: String,
    created_by: Option<String>,
}

/// `OlderSettledTitleRow` as the original decodes it, with its ranking subject.
fn older_settled_row(
    values: [Sql; 11],
    environment_label: Option<&str>,
) -> Option<OlderSettledRow> {
    let [
        id,
        title,
        branch,
        pull_requests,
        linked,
        branch_pull_request,
        opens,
        created_at,
        created_by,
        pinned_at,
        project_title,
    ] = values;
    let id = entity(&sql_text(id)?)?;
    let title = sql_text(title)?;
    let branch = sql_text_or_null(branch)?;
    let decoded = |value: Sql, decode: fn(&str) -> Option<Value>| -> Option<Option<Value>> {
        match sql_text_or_null(value)? {
            None => Some(None),
            Some(text) => Some(Some(decode(&text)?)),
        }
    };
    let pull_requests = decoded(
        pull_requests,
        crate::orchestration_schema::pull_request_links,
    )?;
    let linked = decoded(linked, crate::orchestration_schema::linked_pull_request)?;
    let branch_pull_request = decoded(
        branch_pull_request,
        crate::orchestration_schema::linked_pull_request,
    )?;
    let opens = decode_opens(sql_text_or_null(opens)?.as_deref());
    let created_at = sql_text(created_at)?;
    let created_by = sql_text_or_null(created_by)?;
    let pinned = sql_text_or_null(pinned_at)?.is_some();
    let project_title = sql_text(project_title)?;
    let subject = Subject {
        id: Some(js(&id)),
        title: Some(js(&title)),
        branch: branch.as_deref().map(js),
        project_title: Some(js(&project_title)),
        environment_label: environment_label.map(js),
        pull_requests: search_pull_requests(
            pull_requests.as_ref(),
            linked.as_ref(),
            branch_pull_request.as_ref(),
        )?,
        opens,
        settled: true,
        pinned,
        ..Subject::default()
    };
    Some(OlderSettledRow {
        id,
        subject,
        created_at,
        created_by,
    })
}

impl OlderSettledRow {
    /// The subject once the thread's latest user message is known (`rankTitles`' `subjectOf`).
    fn with_latest(&self, latest: Option<&str>, has_any_user_role_message: f64) -> Subject {
        let untouched_automated = latest.is_none()
            && self.subject.opens.is_none()
            && (self.created_by.as_deref().is_some_and(|by| by != "user")
                || has_any_user_role_message > 0.0);
        Subject {
            activity_at: Some(date_parse(latest.unwrap_or(&self.created_at))),
            untouched_automated,
            ..self.subject.clone()
        }
    }
}

/// ThreadSearch.searchOlderSettled: the best older settled title matches, then the message hits'
/// threads that are older settled, or `None` for a failed read or a row that would not decode.
pub fn older_settled_thread_ids(
    db: &Connection,
    request: &Request,
    before: &str,
    message_thread_ids: &[String],
    now: f64,
) -> Option<Vec<String>> {
    let query = fold_search_query(&js(&request.query));
    let project_ids = request
        .project_ids
        .as_ref()
        .map(|ids| json!(ids).to_string());
    let older = "json_extract(threads.payload_json, '$.settledOverride') = 'settled'
        AND json_extract(threads.payload_json, '$.settledAt') < :before
        AND (:project_ids IS NULL
          OR threads.project_id IN (SELECT value FROM json_each(:project_ids)))";
    let searchable = searchable_thread("threads");
    let tx = db.unchecked_transaction().ok()?;
    let candidates = query_rows::<11>(
        &tx,
        &format!(
            "SELECT
        threads.thread_id,
        json_extract(threads.payload_json, '$.title'),
        json_extract(threads.payload_json, '$.branch'),
        json_extract(threads.payload_json, '$.pullRequests'),
        json_extract(threads.payload_json, '$.linkedPullRequest'),
        json_extract(threads.payload_json, '$.branchPullRequest'),
        json_extract(threads.payload_json, '$.opens'),
        json_extract(threads.payload_json, '$.createdAt'),
        json_extract(threads.payload_json, '$.createdBy'),
        json_extract(threads.payload_json, '$.pinnedAt'),
        projects.title
      FROM orchestration_v2_projection_threads AS threads
      INNER JOIN projection_projects AS projects
        ON projects.project_id = threads.project_id
      WHERE {searchable}
        AND projects.deleted_at IS NULL
        AND {older}"
        ),
        named_params! { ":before": before, ":project_ids": project_ids },
    )?;
    tx.commit().ok()?;
    let rows = candidates
        .into_iter()
        .map(|values| older_settled_row(values, request.environment_label.as_deref()))
        .collect::<Option<Vec<_>>>()?;
    // rankTitles: match first, so the latest user message is read only for matched threads.
    let subjects: Vec<Subject> = rows.iter().map(|row| row.with_latest(None, 0.0)).collect();
    let mut ranked: Vec<usize> = rank_threads(&query, &subjects, now, true)
        .ok()?
        .into_iter()
        .map(|(index, _)| index)
        .collect();
    if ranked.len() > 1 {
        let ids: Vec<&str> = ranked.iter().map(|&i| rows[i].id.as_str()).collect();
        let tx = db.unchecked_transaction().ok()?;
        let latest = query_rows::<3>(
            &tx,
            &format!(
                "SELECT
        threads.thread_id,
        {LATEST_USER_MESSAGE_AT},
        {HAS_ANY_USER_ROLE_MESSAGE}
      FROM orchestration_v2_projection_threads AS threads
      WHERE threads.thread_id IN (SELECT value FROM json_each(:thread_ids))"
            ),
            named_params! { ":thread_ids": json!(ids).to_string() },
        )?;
        tx.commit().ok()?;
        let latest = latest
            .into_iter()
            .map(|[id, at, has_any]| {
                let has_any = match has_any {
                    Sql::Integer(n) => n as f64,
                    Sql::Real(n) => n,
                    _ => return None,
                };
                Some((entity(&sql_text(id)?)?, (sql_text_or_null(at)?, has_any)))
            })
            .collect::<Option<HashMap<_, _>>>()?;
        let matched: Vec<usize> = ranked;
        let subjects: Vec<Subject> = matched
            .iter()
            .map(|&i| {
                let row = &rows[i];
                match latest.get(&row.id) {
                    Some((at, has_any)) => row.with_latest(at.as_deref(), *has_any),
                    None => row.with_latest(None, 0.0),
                }
            })
            .collect();
        ranked = rank_threads(&query, &subjects, now, true)
            .ok()?
            .into_iter()
            .map(|(index, _)| matched[index])
            .collect();
    }
    let title_ids: Vec<&str> = ranked
        .iter()
        .take(OLDER_SETTLED_TITLE_ROWS)
        .map(|&i| rows[i].id.as_str())
        .collect();
    let mut seen: std::collections::HashSet<&str> = title_ids.iter().copied().collect();
    let message_candidates: Vec<&str> = message_thread_ids
        .iter()
        .map(String::as_str)
        .filter(|id| seen.insert(id))
        .collect();
    let older_ids: std::collections::HashSet<String> = if message_candidates.is_empty() {
        Default::default()
    } else {
        let tx = db.unchecked_transaction().ok()?;
        let found = query_rows::<1>(
            &tx,
            &format!(
                "SELECT threads.thread_id
      FROM orchestration_v2_projection_threads AS threads
      WHERE threads.thread_id IN (SELECT value FROM json_each(:thread_ids))
        AND {searchable}
        AND {older}"
            ),
            named_params! {
                ":thread_ids": json!(message_candidates).to_string(),
                ":before": before,
                ":project_ids": project_ids,
            },
        )?;
        tx.commit().ok()?;
        found
            .into_iter()
            .map(|[id]| entity(&sql_text(id)?))
            .collect::<Option<_>>()?
    };
    Some(
        title_ids
            .into_iter()
            .chain(
                message_candidates
                    .into_iter()
                    .filter(|id| older_ids.contains(*id)),
            )
            .map(str::to_owned)
            .collect(),
    )
}

/// ThreadSearch.searchThreadsWithOlderSettledRows: the message hits, and with
/// `olderSettledBefore` the shells of the best older settled matches and their snapshot sequence.
pub fn search_threads(db: &Connection, request: &Request, now: f64) -> Option<Value> {
    let mut result = search(db, request, now)?;
    let Some(before) = &request.older_settled_before else {
        return Some(result);
    };
    let message_thread_ids: Vec<String> = result["matches"]
        .as_array()?
        .iter()
        .map(|m| m["threadId"].as_str().map(str::to_owned))
        .collect::<Option<_>>()?;
    let ids = older_settled_thread_ids(db, request, before, &message_thread_ids, now)?;
    let (sequence, threads) = crate::shell::older_settled_page(db, &ids)?;
    result["snapshotSequence"] = json!(sequence);
    result["threads"] = Value::Array(threads);
    Some(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requests_decode_as_the_contract_does_and_leave_the_rest_to_the_original() {
        let decoded =
            decode_request(&json!({ "query": "  rust  ", "limit": 3, "projectIds": [" p "] }));
        assert_eq!(
            decoded,
            Some(Request {
                query: "rust".into(),
                limit: 3,
                project_ids: Some(vec!["p".into()]),
                titles_only: false,
                older_settled_before: None,
                environment_label: None,
            })
        );
        for payload in [
            json!({ "query": " r " }),
            json!({ "query": "x".repeat(201) }),
            json!({ "query": "rust", "limit": 0 }),
            json!({ "query": "rust", "limit": 1.5 }),
            json!({ "query": "rust", "projectIds": ["  "] }),
            json!({ "query": "rust", "olderSettledBefore": 1 }),
            json!({ "query": "rust", "titlesOnly": "yes" }),
        ] {
            assert_eq!(decode_request(&payload), None, "{payload}");
        }
    }

    #[test]
    fn short_spellings_and_globs_cover_case_and_accents() {
        assert_eq!(short_token_spellings("é"), ["é", "É", "e", "E"]);
        assert_eq!(short_token_spellings("ß"), ["ß", "SS"]);
        assert_eq!(
            accent_insensitive_glob("a*"),
            format!("*[aA{}][*]*", ACCENTED.forms[0].1)
        );
        assert!(
            MESSAGE_HOLDS_ACCENTED_LATIN
                .starts_with("instr(CAST(message.text AS BLOB), x'c3') > 0 OR ")
        );
    }

    #[test]
    fn links_read_as_their_text_and_webhook_tokens_are_withheld() {
        assert_eq!(
            readable("see [the docs](https://x.test/a_(b)) now"),
            "see the docs now"
        );
        assert_eq!(
            readable(
                "https://relay.test/v1/hooks/0123456789abcdef/scheduled-task:7f3a9c1e/whk_secret"
            ),
            "https://relay.test/v1/hooks/0123456789abcdef/scheduled-task:7f3a9c1e/[withheld]"
        );
    }

    /// Run by `scripts/check-thread-search.mjs`, which seeds the databases and records the original.
    #[test]
    #[ignore = "needs the oracle file from scripts/check-thread-search.mjs"]
    fn thread_search_matches_original() {
        let path = std::env::var("T3_SEARCH_ORACLE").expect("T3_SEARCH_ORACLE");
        let oracle: Value =
            serde_json::from_str(&std::fs::read_to_string(path).expect("oracle")).expect("json");
        let cases = oracle["cases"].as_array().expect("cases");
        let clip = |v: &Value| v.to_string().chars().take(400).collect::<String>();
        let mut failures = Vec::new();
        for case in cases {
            let db = Connection::open_with_flags(
                case["db"].as_str().expect("db"),
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .expect("open");
            let request = decode_request(&case["request"]).expect("request decodes");
            let actual = search_threads(&db, &request, case["now"].as_f64().expect("now"));
            let expected = case.get("result").cloned();
            if actual != expected {
                failures.push(format!(
                    "{} {}
  original: {}
  rust:     {}",
                    case["db"]
                        .as_str()
                        .unwrap_or_default()
                        .rsplit(['/', '\\'])
                        .next()
                        .unwrap_or_default(),
                    case["request"],
                    expected.map_or("error".into(), |v| clip(&v)),
                    actual.map_or("none".into(), |v| clip(&v)),
                ));
            }
        }
        for failure in failures.iter().take(12) {
            eprintln!("{failure}");
        }
        eprintln!(
            "{}/{} searches match",
            cases.len() - failures.len(),
            cases.len()
        );
        assert!(failures.is_empty());
    }
}
