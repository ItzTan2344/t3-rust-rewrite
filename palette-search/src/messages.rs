//! Message search: `paletteSearch.ts` lines 646 to 1009.
//!
//! The original builds `RegExp`s from the query (`accentedWordPattern`, `wordsTogether`). They use
//! only literal characters, optional accent runs behind a letter, `\s` runs, and two lookarounds,
//! so `Pattern` matches exactly those, backtracking as V8 does.

use crate::fields::{MID_WORD, is_exact_query, is_word_start, marks_continue_word, unwrap_query};
use crate::text::*;

const MESSAGE_TOKEN_MIN_LENGTH: usize = 3;
pub const EXACT_PHRASE_GAP: usize = 16;
pub const PHRASE_WORD_ACCENTS: usize = 3;
const MESSAGE_PHRASE_BONUS: f64 = 0.25;
const MESSAGE_NEAR_BONUS: f64 = 0.1;
const MESSAGE_NEAR_SPAN: f64 = 60.0;
const MESSAGE_WORD_START_LENGTH: usize = 4;
pub const MESSAGE_PREFIX: f64 = 0.8;

fn has_cjk_word(token: &[u16]) -> bool {
    code_points(token)
        .iter()
        .any(|&(cp, _, _)| is_cjk(cp) || (0xac00..=0xd7af).contains(&cp))
}

/// `messageSearchTokens`.
#[derive(Clone, Debug, Default)]
pub struct MessageTokens {
    pub long: Vec<Js>,
    pub short: Vec<Js>,
    pub words: Vec<Js>,
    pub exact: bool,
}

pub fn message_search_tokens(query: &[u16]) -> MessageTokens {
    let straight = replace_unit(unwrap_query(query), &[0x2018, 0x2019], 0x27);
    let tokens = split_whitespace(&to_lower(&nfc(&straight)));
    let searchable = |token: &Js| {
        let length = code_points(token).len();
        length >= MESSAGE_TOKEN_MIN_LENGTH || (length == 2 && has_cjk_word(token))
    };
    MessageTokens {
        long: tokens.iter().filter(|t| searchable(t)).cloned().collect(),
        short: tokens.iter().filter(|t| !searchable(t)).cloned().collect(),
        exact: is_exact_query(query),
        words: tokens,
    }
}

#[derive(Clone, Copy, Debug)]
enum Node {
    Char(u32),
    /// `(?:(?<=[\p{L}\p{N}])[set]{1,max})?`, greedy.
    Accents {
        dropped: bool,
        max: usize,
    },
    /// `\s{min,max}`, greedy.
    Space {
        min: usize,
        max: usize,
    },
    /// `(?<![\p{L}\p{N}])`.
    NotAfterAlnum,
    /// `(?!COMBINING_ACCENT*[\p{L}\p{N}])`.
    NotBeforeAlnum,
}

/// A query pattern; `ignore_case` is the `i` flag (`u` is always on).
#[derive(Clone, Debug)]
pub struct Pattern {
    nodes: Vec<Node>,
    ignore_case: bool,
}

/// The `i` flag's canonical form: Unicode simple case folding.
fn canonical(cp: u32) -> u32 {
    match cp {
        0x3c2 => 0x3c3,
        0x3d0 => 0x3b2,
        0x3d1 => 0x3b8,
        0x3d5 => 0x3c6,
        0x3d6 => 0x3c0,
        0x3f0 => 0x3ba,
        0x3f1 => 0x3c1,
        0x3f5 => 0x3b5,
        0x17f => 0x73,
        0x1e9b => 0x1e61,
        0x345 | 0x1fbe => 0x3b9,
        0x130 => 0x130,
        _ => {
            let Some(c) = char::from_u32(cp) else {
                return cp;
            };
            let mut lower = c.to_lowercase();
            match (lower.next(), lower.next()) {
                (Some(l), None) => u32::from(l),
                _ => cp,
            }
        }
    }
}

impl Pattern {
    fn word(nodes: &mut Vec<Node>, word: &[u16]) {
        for (i, &(cp, _, _)) in code_points(word).iter().enumerate() {
            if i > 0 {
                nodes.push(Node::Accents {
                    dropped: true,
                    max: usize::MAX,
                });
            }
            nodes.push(Node::Char(cp));
        }
    }

    /// `new RegExp(accentedWordPattern(word), "gu")`.
    pub fn accented_word(word: &[u16]) -> Self {
        let mut nodes = Vec::new();
        Self::word(&mut nodes, word);
        Self {
            nodes,
            ignore_case: false,
        }
    }

    /// `wordsTogether`.
    pub fn words_together(words: &[Js], exact: bool) -> Option<Self> {
        if words.len() < 2 || words.iter().any(Vec::is_empty) {
            return None;
        }
        let mut nodes = Vec::new();
        if !exact {
            nodes.push(Node::NotAfterAlnum);
        }
        for (i, word) in words.iter().enumerate() {
            if i > 0 {
                nodes.push(Node::Accents {
                    dropped: false,
                    max: PHRASE_WORD_ACCENTS,
                });
                nodes.push(if exact {
                    Node::Space {
                        min: 1,
                        max: EXACT_PHRASE_GAP,
                    }
                } else {
                    Node::Space {
                        min: 1,
                        max: usize::MAX,
                    }
                });
            }
            Self::word(&mut nodes, word);
        }
        nodes.push(if exact {
            Node::Accents {
                dropped: false,
                max: usize::MAX,
            }
        } else {
            Node::NotBeforeAlnum
        });
        Some(Self {
            nodes,
            ignore_case: true,
        })
    }

    fn run(text: &[u16], from: usize, set: fn(u32) -> bool) -> usize {
        text[from..]
            .iter()
            .take_while(|&&u| set(u32::from(u)))
            .count()
    }

    fn match_at(&self, k: usize, text: &[u16], pos: usize) -> Option<usize> {
        let Some(&node) = self.nodes.get(k) else {
            return Some(pos);
        };
        match node {
            Node::Char(expected) => {
                let (cp, len) = code_point(text, pos)?;
                let same =
                    cp == expected || (self.ignore_case && canonical(cp) == canonical(expected));
                if same {
                    self.match_at(k + 1, text, pos + len)
                } else {
                    None
                }
            }
            Node::Accents { dropped, max } => {
                if code_point_before(text, pos).is_some_and(alnum) {
                    let set = if dropped {
                        dropped_accent
                    } else {
                        combining_accent
                    };
                    let most = Self::run(text, pos, set).min(max);
                    for count in (1..=most).rev() {
                        if let Some(end) = self.match_at(k + 1, text, pos + count) {
                            return Some(end);
                        }
                    }
                }
                self.match_at(k + 1, text, pos)
            }
            Node::Space { min, max } => {
                let most = Self::run(text, pos, space).min(max);
                (min..=most)
                    .rev()
                    .find_map(|count| self.match_at(k + 1, text, pos + count))
            }
            Node::NotAfterAlnum => {
                if code_point_before(text, pos).is_some_and(alnum) {
                    None
                } else {
                    self.match_at(k + 1, text, pos)
                }
            }
            Node::NotBeforeAlnum => {
                let after = pos + Self::run(text, pos, combining_accent);
                if code_point(text, after).is_some_and(|(cp, _)| alnum(cp)) {
                    None
                } else {
                    self.match_at(k + 1, text, pos)
                }
            }
        }
    }

    /// `exec` from `last_index`: the leftmost match.
    pub fn exec(&self, text: &[u16], last_index: usize) -> Option<(usize, usize)> {
        let mut start = last_index;
        while start <= text.len() {
            if let Some(end) = self.match_at(0, text, start) {
                return Some((start, end));
            }
            start += code_point(text, start).map_or(1, |(_, len)| len);
        }
        None
    }
}

fn skip_accents(text: &[u16], from: usize) -> usize {
    let mut position = from;
    while position < text.len() && combining_accent(u32::from(text[position])) {
        position += 1;
    }
    position
}

/// `startsWordAt`.
pub fn starts_word_at(text: &[u16], index: usize) -> bool {
    let character = u32::from(text[index]);
    if !alnum(character) && !symbol(character) {
        return true;
    }
    let i = index as isize;
    is_word_start(
        unit(text, i - 2),
        unit(text, i - 1),
        character,
        unit(text, skip_accents(text, index + 1) as isize),
    )
}

/// `makeWordEndCheck`: whether a word ends right before `end`.
pub fn ends_word_at(text: &[u16], end: usize) -> bool {
    let is_accent = |index: isize| at(text, index, combining_accent);
    let e = end as isize;
    if !is_accent(e) && !is_accent(e - 1) {
        return end >= text.len()
            || (!marks_continue_word(text, end)
                && (!alnum(u32::from(text[end])) || starts_word_at(text, end)));
    }
    let mut start = e;
    while is_accent(start - 1) {
        start -= 1;
    }
    let mut after = e;
    while is_accent(after) {
        after += 1;
    }
    let Some(next) = unit(text, after) else {
        return true;
    };
    if marks_continue_word(text, after as usize) {
        return false;
    }
    if !alnum(next) {
        return true;
    }
    is_word_start(
        unit(text, start - 2),
        unit(text, start - 1),
        next,
        unit(text, after + 1),
    )
}

/// `findPhrase`.
pub fn find_phrase(
    text: &[u16],
    searched: &[u16],
    pattern: &Pattern,
    from: usize,
) -> Option<(usize, usize)> {
    let mut last_index = from;
    while let Some((start, end)) = pattern.exec(searched, last_index) {
        if starts_word_at(text, start) && ends_word_at(text, end) {
            return Some((start, end));
        }
        last_index = start + code_point(searched, start).map_or(1, |(_, len)| len);
    }
    None
}

fn hex_id(run: &[u16]) -> bool {
    run.len() >= 7
        && run
            .iter()
            .all(|&u| u8::try_from(u).is_ok_and(|b| b.is_ascii_hexdigit()))
        && run.iter().any(|&u| (0x30..=0x39).contains(&u))
}

/// `makeInteriorHexHitCheck`, with its kept run.
struct InteriorHex<'a> {
    text: &'a [u16],
    start: usize,
    end: isize,
    hex: bool,
}

impl<'a> InteriorHex<'a> {
    fn new(text: &'a [u16]) -> Self {
        Self {
            text,
            start: 0,
            end: -1,
            hex: false,
        }
    }

    fn check(&mut self, index: usize, hit_end: usize) -> bool {
        if hit_end as isize > self.end {
            let mut start = index;
            while start > 0 && alnum(u32::from(self.text[start - 1])) {
                start -= 1;
            }
            let mut end = hit_end;
            while end < self.text.len() && alnum(u32::from(self.text[end])) {
                end += 1;
            }
            self.start = start;
            self.end = end as isize;
            self.hex = hex_id(&self.text[start..end]);
        }
        self.hex && self.start < index
    }
}

enum Needle<'a> {
    Text(&'a [u16]),
    Pattern(&'a Pattern),
}

/// `tokenHits`.
fn token_hits(searched: &[u16], token: &Needle<'_>) -> Vec<(usize, usize)> {
    let mut hits = Vec::new();
    match token {
        Needle::Text(token) => {
            let mut search = index_of(searched, token, 0);
            while let Some(index) = search {
                hits.push((index, index + token.len()));
                search = index_of(searched, token, index + 1);
            }
        }
        Needle::Pattern(pattern) => {
            let mut last_index = 0;
            while let Some((start, end)) = pattern.exec(searched, last_index) {
                hits.push((start, end));
                last_index = start + code_point(searched, start).map_or(1, |(_, len)| len);
            }
        }
    }
    hits
}

struct Found {
    at: Vec<usize>,
    quality: f64,
}

/// `findMessageToken`.
fn find_message_token(
    text: &[u16],
    folded: &[u16],
    token: &Needle<'_>,
    first_only: bool,
) -> Option<Found> {
    let mut quality = 0.0;
    let mut places = Vec::new();
    let mut interior_hex = InteriorHex::new(text);
    for (index, end) in token_hits(folded, token) {
        if interior_hex.check(index, end) {
            continue;
        }
        let found = if !starts_word_at(text, index) {
            MID_WORD
        } else if ends_word_at(text, end) {
            1.0
        } else {
            MESSAGE_PREFIX
        };
        if found > quality {
            quality = found;
            places = vec![index];
            if first_only && quality == 1.0 {
                return Some(Found {
                    at: places,
                    quality,
                });
            }
        } else if !first_only && found == quality {
            places.push(index);
        }
    }
    (!places.is_empty()).then_some(Found {
        at: places,
        quality,
    })
}

struct Token {
    token: Js,
    folded: Js,
    accented: Pattern,
    non_ascii: bool,
    must_start_word: bool,
    grades: bool,
}

/// `messageMatcher(query)`.
pub struct MessageMatcher {
    tokens: Vec<Token>,
    long: usize,
    short: usize,
    words: usize,
    exact: bool,
    phrase: Option<Pattern>,
    folded_phrase: Option<Pattern>,
    query_non_ascii: bool,
}

/// `MessageMatch`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct MessageMatch {
    pub quality: f64,
    pub offset: usize,
}

impl MessageMatcher {
    pub fn new(query: &[u16]) -> Self {
        let MessageTokens {
            long,
            short,
            words,
            exact,
        } = message_search_tokens(query);
        let tokens = long
            .iter()
            .chain(&short)
            .map(|token| {
                let folded = strip_combining_accents(&fold_in_place(token));
                Token {
                    accented: Pattern::accented_word(&folded),
                    folded,
                    non_ascii: non_ascii(token),
                    must_start_word: code_points(token).len() < MESSAGE_WORD_START_LENGTH,
                    grades: long.contains(token),
                    token: token.clone(),
                }
            })
            .collect();
        let folded_words: Vec<Js> = words
            .iter()
            .map(|w| strip_combining_accents(&fold_in_place(w)))
            .collect();
        Self {
            tokens,
            long: long.len(),
            short: short.len(),
            words: words.len(),
            exact,
            phrase: Pattern::words_together(&words, exact),
            folded_phrase: Pattern::words_together(&folded_words, exact),
            query_non_ascii: non_ascii(query),
        }
    }

    pub fn matches(&self, text: &[u16]) -> Option<MessageMatch> {
        let lower = to_lower(text);
        let plain = if lower.len() == text.len() {
            lower
        } else {
            fold_in_place(text)
        };
        let mut folded: Option<Js> = None;
        let mut decomposed: Option<bool> = None;
        let mut quality: f64 = 1.0;
        let mut positions: Vec<Vec<usize>> = Vec::new();
        let first_only = self.tokens.len() == 1;
        for token in &self.tokens {
            let mut found =
                find_message_token(text, &plain, &Needle::Text(&token.token), first_only);
            if found.as_ref().is_none_or(|f| f.quality != 1.0)
                && !token.folded.is_empty()
                && (token.non_ascii || non_ascii(text))
            {
                let folded = folded.get_or_insert_with(|| fold_in_place(text));
                let decomposed = *decomposed
                    .get_or_insert_with(|| text.iter().any(|&u| dropped_accent(u32::from(u))));
                let needle = if decomposed {
                    Needle::Pattern(&token.accented)
                } else {
                    Needle::Text(&token.folded)
                };
                if let Some(folded_found) = find_message_token(text, folded, &needle, first_only)
                    && found
                        .as_ref()
                        .is_none_or(|f| folded_found.quality >= f.quality)
                {
                    found = Some(folded_found);
                }
            }
            let found = found?;
            if found.quality == MID_WORD && token.must_start_word {
                return None;
            }
            if token.grades {
                quality = js_min(quality, found.quality);
            }
            positions.push(found.at);
        }
        let straight = |value: &[u16]| replace_unit(value, &[0x2018, 0x2019], 0x27);
        let phrase_at = |pattern: Option<&Pattern>, searched: &[u16]| {
            pattern
                .and_then(|p| find_phrase(text, searched, p, 0))
                .map(|(start, _)| start)
        };
        let mut together = phrase_at(self.phrase.as_ref(), &straight(&plain));
        if together.is_none() && (self.query_non_ascii || non_ascii(text)) {
            let folded = folded.get_or_insert_with(|| fold_in_place(text));
            together = phrase_at(self.folded_phrase.as_ref(), &straight(folded));
        }
        if let Some(offset) = together {
            return Some(MessageMatch {
                quality: quality + MESSAGE_PHRASE_BONUS,
                offset,
            });
        }
        if self.exact && (self.words > 1 || quality < 1.0) {
            return None;
        }
        let (near_start, near_length) = shortest_span(&positions);
        Some(MessageMatch {
            quality: if self.long > 1 && near_length <= MESSAGE_NEAR_SPAN {
                quality + MESSAGE_NEAR_BONUS
            } else {
                quality
            },
            offset: if self.short > 0 && self.long > 0 && near_length > MESSAGE_NEAR_SPAN {
                shortest_span(&positions[..self.long]).0
            } else {
                near_start
            },
        })
    }
}

/// `shortestSpan`: start, and length (infinite when no span holds every word).
fn shortest_span(places: &[Vec<usize>]) -> (usize, f64) {
    let mut hits: Vec<(usize, usize)> = places
        .iter()
        .enumerate()
        .flat_map(|(word, at)| at.iter().map(move |&index| (index, word)))
        .collect();
    hits.sort_by_key(|&(index, _)| index);
    let mut counts = vec![0usize; places.len()];
    let mut covered = 0;
    let mut best = (hits.first().map_or(0, |h| h.0), f64::INFINITY);
    let mut left = 0;
    for &(index, word) in &hits {
        counts[word] += 1;
        if counts[word] == 1 {
            covered += 1;
        }
        while covered == places.len() {
            let (first_index, first_word) = hits[left];
            if ((index - first_index) as f64) < best.1 {
                best = (first_index, (index - first_index) as f64);
            }
            counts[first_word] -= 1;
            if counts[first_word] == 0 {
                covered -= 1;
            }
            left += 1;
        }
    }
    best
}
