//! Folded search fields and token matching: `paletteSearch.ts` lines 104 to 644.

use crate::text::*;

/// `SearchField`.
#[derive(Clone, Debug)]
pub struct SearchField {
    pub text: Js,
    pub word_starts: Vec<bool>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Range {
    pub start: usize,
    pub end: usize,
}

/// `marksContinueWord`.
pub fn marks_continue_word(text: &[u16], end: usize) -> bool {
    let Some(&c) = text.get(end) else {
        return false;
    };
    let c = u32::from(c);
    (letter_mark(c) && !combining_accent(c))
        || (join_control(c) && at(text, end as isize + 1, alnum))
}

fn continues_word(previous: u32, character: u32) -> bool {
    alnum(previous) || (letter_mark(previous) && alnum(character) && !spaceless(character))
}

/// `isWordStart`; `None` is `""`.
pub fn is_word_start(
    before_previous: Option<u32>,
    previous: Option<u32>,
    character: u32,
    next: Option<u32>,
) -> bool {
    let test = |c: Option<u32>, f: fn(u32) -> bool| c.is_some_and(f);
    let after_apostrophe = test(previous, apostrophe) && test(before_previous, alnum);
    (alnum(character) || symbol(character))
        && !after_apostrophe
        && match previous {
            None => true,
            Some(p) => {
                !continues_word(p, character)
                    || (lower(p) && upper(character))
                    || (upper(p) && upper(character) && test(next, lower))
                    || digit(p) != digit(character)
                    || is_cjk(character)
            }
        }
}

/// `foldSearchField`.
pub fn fold_search_field(source: &[u16]) -> SearchField {
    let mut word_starts = vec![false; source.len()];
    let characters = code_points(source);
    let mut before_previous = None;
    let mut previous = None;
    let mut next_position = 0;
    for (position, &(character, index, _)) in characters.iter().enumerate() {
        if next_position <= position {
            next_position = position + 1;
            while next_position < characters.len() && combining_accent(characters[next_position].0)
            {
                next_position += 1;
            }
        }
        let next = characters.get(next_position).map(|c| c.0);
        if is_word_start(before_previous, previous, character, next) {
            word_starts[index] = true;
        }
        if !combining_accent(character) || previous.is_none() {
            before_previous = previous;
            previous = Some(character);
        }
    }
    SearchField {
        text: fold_in_place(source),
        word_starts,
    }
}

fn quote_or_space(u: u16) -> bool {
    matches!(u, 0x22 | 0x27 | 0x60 | 0x201c | 0x201d | 0x2018 | 0x2019) || space(u32::from(u))
}

fn double_quote(u: u16) -> bool {
    matches!(u, 0x22 | 0x201c | 0x201d)
}

/// `unwrapQuery`.
pub fn unwrap_query(query: &[u16]) -> &[u16] {
    let mut start = 0;
    let mut end = query.len();
    while start < end && quote_or_space(query[start]) {
        start += 1;
    }
    while end > start && quote_or_space(query[end - 1]) {
        end -= 1;
    }
    &query[start..end]
}

/// `isExactQuery`.
pub fn is_exact_query(query: &[u16]) -> bool {
    let trimmed = trim(query);
    trimmed.len() > 2 && double_quote(trimmed[0]) && double_quote(trimmed[trimmed.len() - 1])
}

/// `foldQueryWords`.
pub fn fold_query_words(query: &[u16]) -> Js {
    fold_words(unwrap_query(query))
}

/// `foldSearchQuery`.
pub fn fold_search_query(query: &[u16]) -> Js {
    let words = fold_query_words(query);
    if !words.is_empty() && is_exact_query(query) {
        let mut out = vec![0x22];
        out.extend(words);
        out.push(0x22);
        out
    } else {
        words
    }
}

/// `exactPhrase`.
pub fn exact_phrase(normalized_query: &[u16]) -> Option<&[u16]> {
    (normalized_query.len() > 2
        && normalized_query[0] == 0x22
        && normalized_query[normalized_query.len() - 1] == 0x22)
        .then(|| &normalized_query[1..normalized_query.len() - 1])
}

fn word_end(field: &SearchField, index: usize) -> usize {
    let mut end = index + 1;
    while end < field.text.len() && !field.word_starts[end] && alnum(u32::from(field.text[end])) {
        end += 1;
    }
    end
}

fn tail(s: &[u16]) -> &[u16] {
    s.get(1..).unwrap_or(s)
}

fn within_one_edit(left: &[u16], right: &[u16], swap_only: bool) -> bool {
    if left.len().abs_diff(right.len()) > usize::from(!swap_only) {
        return false;
    }
    let mut index = 0;
    while index < left.len() && index < right.len() && left[index] == right[index] {
        index += 1;
    }
    let rest_left = &left[index..];
    let rest_right = &right[index..];
    let swapped = rest_left.len() > 1
        && rest_right.len() > 1
        && rest_left[0] == rest_right[1]
        && rest_left[1] == rest_right[0]
        && rest_left[2..] == rest_right[2..];
    if swap_only {
        return swapped;
    }
    swapped
        || rest_left == rest_right
        || tail(rest_left) == tail(rest_right)
        || tail(rest_left) == rest_right
        || rest_left == tail(rest_right)
}

pub const WHOLE_WORD: f64 = 1.0;
pub const WHOLE_NAME: f64 = 1.5;
pub const MID_WORD: f64 = 0.3;
const TYPO: f64 = 0.45;
const JOINED_WORDS: f64 = 0.6;

#[derive(Clone, Debug)]
struct TokenMatch {
    score: f64,
    start: usize,
    end: usize,
    letters: Option<Vec<Range>>,
}

pub fn own_boundary(first: u16) -> bool {
    !alnum(u32::from(first)) && !symbol(u32::from(first))
}

/// `matchToken`.
fn match_token(
    field: &SearchField,
    token: &[u16],
    typos: bool,
    is_primary: bool,
    mid_word: bool,
) -> Option<TokenMatch> {
    if token.is_empty() {
        return None;
    }
    let text = &field.text;
    let mut best: Option<TokenMatch> = None;
    let mut search = index_of(text, token, 0);
    while let Some(index) = search {
        if field.word_starts[index] || own_boundary(token[0]) {
            let end = index + token.len();
            let whole = end >= text.len() || field.word_starts[end] || !alnum(u32::from(text[end]));
            let mut run_end = end;
            while run_end < text.len() && alnum(u32::from(text[run_end])) {
                run_end += 1;
            }
            let score = if whole {
                WHOLE_WORD
            } else {
                0.7 + (0.2 * token.len() as f64) / (run_end - index) as f64
            };
            if best.as_ref().is_none_or(|b| score > b.score) {
                best = Some(TokenMatch {
                    score,
                    start: index,
                    end,
                    letters: None,
                });
            }
            if score == WHOLE_WORD {
                return best;
            }
        } else if mid_word && token.len() >= 4 && best.is_none() {
            best = Some(TokenMatch {
                score: MID_WORD,
                start: index,
                end: index + token.len(),
                letters: None,
            });
        }
        search = index_of(text, token, index + 1);
    }
    if best.as_ref().is_none_or(|b| b.score <= MID_WORD)
        && is_primary
        && let Some(joined) = match_joined_words(field, token)
    {
        return Some(joined);
    }
    if best.as_ref().is_some_and(|b| b.score > MID_WORD) || !typos || token.len() < 3 {
        return best;
    }
    if any_code_point(token, letter) {
        for index in 0..text.len() {
            if !field.word_starts[index] {
                continue;
            }
            let first = text[index];
            let first_letter_kept = first == token[0]
                || (token.len() > 3 && first == token[1] && text.get(index + 1) == Some(&token[0]));
            if !first_letter_kept {
                continue;
            }
            let mut run_end = index + 1;
            while run_end < text.len() && alnum(u32::from(text[run_end])) {
                run_end += 1;
            }
            let word = &text[index..run_end];
            let short = token.len() <= 4;
            let lengths: &[usize] = if short {
                &[token.len(), token.len() + 1]
            } else {
                &[token.len(), token.len() - 1, token.len() + 1]
            };
            for &length in lengths {
                if length > word.len() {
                    continue;
                }
                if within_one_edit(token, &word[..length], short && length == token.len()) {
                    return Some(TokenMatch {
                        score: TYPO,
                        start: index,
                        end: index + length,
                        letters: None,
                    });
                }
            }
        }
    }
    best
}

/// `matchJoinedWords`.
fn match_joined_words(field: &SearchField, token: &[u16]) -> Option<TokenMatch> {
    let text = &field.text;
    let first_start = field.word_starts.iter().position(|&s| s);
    let mut search = index_of(text, &token[..1], 0);
    while let Some(start) = search {
        search = index_of(text, &token[..1], start + 1);
        if !field.word_starts[start] {
            continue;
        }
        let mut runs: Vec<Range> = Vec::new();
        let mut at = start;
        let mut rest = token;
        while !rest.is_empty() && at < text.len() {
            let end = word_end(field, at);
            if rest.len() <= end - at && text[at..].starts_with(rest) {
                runs.push(Range {
                    start: at,
                    end: at + rest.len(),
                });
                rest = &rest[..0];
            } else if rest.starts_with(&text[at..end]) {
                runs.push(Range { start: at, end });
                rest = &rest[end - at..];
                at = end;
                while at < text.len() && !field.word_starts[at] {
                    at += 1;
                }
            } else {
                break;
            }
        }
        let Some(&last) = runs.last() else { continue };
        if !rest.is_empty() || runs.len() < 2 {
            continue;
        }
        if last.end == word_end(field, last.start)
            || last.end - last.start >= 3
            || Some(start) == first_start
            || runs[..runs.len() - 1]
                .iter()
                .all(|run| run.end - run.start >= 3)
        {
            return Some(TokenMatch {
                score: JOINED_WORDS,
                start,
                end: last.end,
                letters: Some(runs),
            });
        }
    }
    None
}

/// `WeightedSearchField`.
#[derive(Clone, Debug, Default)]
pub struct Weighted {
    pub value: Js,
    pub weight: f64,
    pub whole_words: bool,
    pub keyword: bool,
    pub context: bool,
    pub mid_word: bool,
}

/// `SearchFieldsMatch`.
#[derive(Clone, Debug)]
pub struct FieldsMatch {
    pub quality: f64,
    pub whole_words: bool,
    pub strong: bool,
    pub primary_ranges: Vec<Range>,
}

pub const FILLER_WORDS: &[&str] = &[
    "a", "an", "and", "for", "in", "of", "on", "the", "to", "with",
];

pub fn is_filler(token: &[u16]) -> bool {
    FILLER_WORDS
        .iter()
        .any(|w| w.encode_utf16().eq(token.iter().copied()))
}

/// `mergeRanges`.
pub fn merge_ranges(ranges: &[Range]) -> Vec<Range> {
    let mut sorted = ranges.to_vec();
    sorted.sort_by_key(|r| r.start);
    let mut merged: Vec<Range> = Vec::new();
    for range in sorted {
        match merged.last_mut() {
            Some(last) if range.start <= last.end => last.end = last.end.max(range.end),
            _ => merged.push(range),
        }
    }
    merged
}

/// `queryTokens`: the tokens, and whether filler words are optional.
pub fn query_tokens(normalized_query: &[u16]) -> (Vec<Js>, bool) {
    let tokens: Vec<Js> = normalized_query
        .split(|&u| u == 0x20)
        .filter(|t| !t.is_empty())
        .map(<[u16]>::to_vec)
        .collect();
    let filler_optional = tokens.iter().any(|t| !is_filler(t));
    (tokens, filler_optional)
}

fn word_end_at(text: &[u16], word: &[u16], at: usize) -> Option<usize> {
    let mut end = at;
    let mut after_letter = false;
    for &w in word {
        while after_letter
            && end < text.len()
            && w != text[end]
            && combining_accent(u32::from(text[end]))
        {
            end += 1;
        }
        if text.get(end) != Some(&w) {
            return None;
        }
        if !combining_accent(u32::from(text[end])) {
            after_letter = alnum(u32::from(text[end]));
        }
        end += 1;
    }
    Some(end)
}

fn find_whole_phrase(field: &SearchField, words: &[&[u16]]) -> Option<Range> {
    let text = &field.text;
    let first = words[0];
    let own = own_boundary(first[0]);
    let mut search = index_of(text, &first[..1], 0);
    while let Some(start) = search {
        search = index_of(text, &first[..1], start + 1);
        if !field.word_starts[start] && !own {
            continue;
        }
        let mut end = word_end_at(text, first, start);
        for word in &words[1..] {
            let Some(e) = end else { break };
            let mut separator = e;
            while separator < text.len() && combining_accent(u32::from(text[separator])) {
                separator += 1;
            }
            let mut next = separator;
            while next < text.len() && space(u32::from(text[next])) {
                next += 1;
            }
            end = if next > separator {
                word_end_at(text, word, next)
            } else {
                None
            };
        }
        let Some(mut end) = end else { continue };
        while end < text.len() && combining_accent(u32::from(text[end])) {
            end += 1;
        }
        let ends_word = end >= text.len()
            || (!marks_continue_word(text, end)
                && (field.word_starts[end] || !alnum(u32::from(text[end]))));
        if ends_word {
            return Some(Range { start, end });
        }
    }
    None
}

/// A field with its folded form.
pub struct Prepared<'a> {
    pub weighted: &'a Weighted,
    pub field: SearchField,
}

pub fn prepare(fields: &[Weighted]) -> Vec<Prepared<'_>> {
    fields
        .iter()
        .map(|weighted| Prepared {
            weighted,
            field: fold_search_field(&weighted.value),
        })
        .collect()
}

fn match_exact_phrase(phrase: &[u16], fields: &[Prepared<'_>]) -> Option<FieldsMatch> {
    let words: Vec<&[u16]> = phrase
        .split(|&u| u == 0x20)
        .filter(|w| !w.is_empty())
        .collect();
    if words.is_empty() {
        return None;
    }
    let mut best: f64 = 0.0;
    let mut primary_range = None;
    for (position, prepared) in fields.iter().enumerate() {
        if prepared.weighted.value.is_empty() {
            continue;
        }
        let Some(range) = find_whole_phrase(&prepared.field, &words) else {
            continue;
        };
        best = js_max(best, prepared.weighted.weight);
        if position == 0 {
            primary_range = Some(range);
        }
    }
    if best == 0.0 {
        return None;
    }
    let whole_name =
        primary_range.is_some_and(|r| r.start == 0 && r.end == fields[0].field.text.len());
    let bonus = if whole_name {
        WHOLE_NAME - WHOLE_WORD
    } else if primary_range.is_some() && words.len() > 1 {
        0.25
    } else {
        0.0
    };
    Some(FieldsMatch {
        quality: best + bonus,
        whole_words: best >= WHOLE_WORD,
        strong: true,
        primary_ranges: primary_range.into_iter().collect(),
    })
}

/// `matchSearchFields`. `fields[0]` is the primary field when its value is not empty. A field
/// with the same value is the same cached field object in the original, so it is primary too.
// shortcut: the original's field cache evicts past 100,000 fields, after which an equal field may stop
// being primary; upgrade if a search ever folds that many distinct fields (a real install with 646
// threads folds 460, 2026-12-08).
pub fn match_search_fields(
    normalized_query: &[u16],
    fields: &[Prepared<'_>],
    typos: bool,
) -> Option<FieldsMatch> {
    if normalized_query.is_empty() {
        return None;
    }
    if let Some(phrase) = exact_phrase(normalized_query) {
        return match_exact_phrase(phrase, fields);
    }
    let primary = fields.first().filter(|p| !p.weighted.value.is_empty());
    let is_primary =
        |p: &Prepared<'_>| primary.is_some_and(|q| q.weighted.value == p.weighted.value);
    let (tokens, filler_optional) = query_tokens(normalized_query);
    if tokens.is_empty() {
        return None;
    }
    let mut primary_ranges: Vec<Range> = Vec::new();
    let mut total = 0.0;
    let mut counted = 0.0;
    let mut not_whole = false;
    let mut strong = true;
    for token in &tokens {
        let mut best: f64 = 0.0;
        let mut best_primary: Option<TokenMatch> = None;
        let mut at_word_start = false;
        for prepared in fields {
            let weighted = prepared.weighted;
            if weighted.value.is_empty() {
                continue;
            }
            let primary_field = is_primary(prepared);
            if best >= weighted.weight && !primary_field && at_word_start {
                continue;
            }
            let field_typos = typos && !weighted.keyword;
            let Some(m) = match_token(
                &prepared.field,
                token,
                field_typos,
                primary_field,
                weighted.mid_word,
            ) else {
                continue;
            };
            let floor = if weighted.whole_words {
                WHOLE_WORD
            } else if weighted.keyword {
                0.7
            } else {
                0.0
            };
            if m.score < floor {
                continue;
            }
            let score = m.score;
            if primary_field {
                best_primary = Some(m);
            }
            if score >= 0.7 && !weighted.context {
                at_word_start = true;
            }
            if score * weighted.weight > best {
                best = score * weighted.weight;
            }
        }
        if best == 0.0 {
            if filler_optional && is_filler(token) {
                continue;
            }
            return None;
        }
        strong &= at_word_start;
        if let Some(m) = best_primary {
            match m.letters {
                Some(letters) => primary_ranges.extend(letters),
                None => primary_ranges.push(Range {
                    start: m.start,
                    end: m.end,
                }),
            }
        }
        total += best;
        counted += 1.0;
        if is_filler(token) {
            not_whole |= !filler_optional;
        } else {
            not_whole |= token.len() < crate::score::PICK_PREFIX_MIN_LENGTH || best < WHOLE_WORD;
        }
    }
    let mut quality = total / counted;
    if let Some(primary) = primary {
        if primary.field.text == normalized_query {
            quality += WHOLE_NAME - WHOLE_WORD;
        } else if tokens.len() > 1 && includes(&primary.field.text, normalized_query) {
            quality += 0.25;
        }
    }
    Some(FieldsMatch {
        quality,
        whole_words: !not_whole,
        strong,
        primary_ranges: merge_ranges(&primary_ranges),
    })
}
