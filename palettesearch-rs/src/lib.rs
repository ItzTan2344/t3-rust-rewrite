//! JS bindings for `packages/shared/src/paletteSearchEntry.ts`: generated from the signatures in `port.rs` by rust-anything.
//! Regenerate with `rust-anything refresh` after changing them.

use napi_derive::napi;

pub mod js;
pub mod port;
pub mod wire;

#[allow(unused_imports)]
use serde_json::Value;

fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
    payload
        .downcast_ref::<&str>()
        .map(|s| (*s).to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "unknown panic".into())
}

#[allow(dead_code)]
fn run<T>(f: impl FnOnce() -> Result<T, String>) -> napi::Result<T> {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)) {
        Ok(result) => result.map_err(napi::Error::from_reason),
        Err(payload) => Err(napi::Error::from_reason(format!(
            "Rust panic: {}",
            panic_message(&*payload)
        ))),
    }
}

/// `foldSearchQuery`.
#[napi(js_name = "foldSearchQuery")]
pub fn fold_search_query(query: String) -> napi::Result<String> {
    run(move || {
        let out = port::fold_search_query(query)?;
        Ok(out)
    })
}

/// `messageSearchTokens`.
#[napi(js_name = "messageSearchTokens")]
pub fn message_search_tokens(query: String) -> napi::Result<String> {
    run(move || {
        let out = port::message_search_tokens(query)?;
        crate::js::to_json(&out)
    })
}

/// `pickedQuery`.
#[napi(js_name = "pickedQuery")]
pub fn picked_query(query: String) -> napi::Result<String> {
    run(move || {
        let out = port::picked_query(query)?;
        Ok(out)
    })
}

/// `messageMatch`.
#[napi(js_name = "messageMatch")]
pub fn message_match(query: String, text: String) -> napi::Result<String> {
    run(move || {
        let out = port::message_match(query, text)?;
        crate::js::to_json(&out)
    })
}

/// `scoreThreadSearch`.
#[napi(js_name = "scoreThreadSearch")]
pub fn score_thread_search(
    normalized_query: String,
    thread: String,
    now: f64,
    typos: bool,
    picks: bool,
) -> napi::Result<String> {
    run(move || {
        let thread = crate::js::from_json(&thread)?;
        let out = port::score_thread_search(normalized_query, thread, now, typos, picks)?;
        crate::js::to_json(&out)
    })
}

/// `rankThreads`.
#[napi(js_name = "rankThreads")]
pub fn rank_threads(
    normalized_query: String,
    threads: String,
    now: f64,
    picks: bool,
) -> napi::Result<String> {
    run(move || {
        let threads = crate::js::from_json(&threads)?;
        let out = port::rank_threads(normalized_query, threads, now, picks)?;
        crate::js::to_json(&out)
    })
}

/// `rankMessageMatches`.
#[napi(js_name = "rankMessageMatches")]
pub fn rank_message_matches(
    matches: String,
    normalized_query: String,
    now: f64,
    picks: bool,
    without_title_matches: bool,
) -> napi::Result<Vec<f64>> {
    run(move || {
        let matches = crate::js::from_json(&matches)?;
        let out = port::rank_message_matches(
            matches,
            normalized_query,
            now,
            picks,
            without_title_matches,
        )?;
        Ok(out)
    })
}

/// `recordThreadOpen`.
#[napi(js_name = "recordThreadOpen")]
pub fn record_thread_open(
    previous: String,
    at: f64,
    query: Option<String>,
) -> napi::Result<String> {
    run(move || {
        let previous = crate::js::from_json(&previous)?;
        let out = port::record_thread_open(previous, at, query)?;
        crate::js::to_json(&out)
    })
}

// ---- the binary wire ------------------------------------------------------------------------

type WireBuffers = (
    napi::bindgen_prelude::Uint8Array,
    napi::bindgen_prelude::Uint8Array,
    napi::bindgen_prelude::Uint32Array,
);

thread_local! {
    static WIRE: std::cell::RefCell<Option<WireBuffers>> = const { std::cell::RefCell::new(None) };
    static PENDING: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
    static SCRATCH: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Registers the argument, result and argument-length buffers `index.cjs` uses.
#[napi(js_name = "rustAnythingWireInit")]
pub fn rust_anything_wire_init(
    input: napi::bindgen_prelude::Uint8Array,
    output: napi::bindgen_prelude::Uint8Array,
    mut len: napi::bindgen_prelude::Uint32Array,
) {
    WIRE.with(|w| {
        let mut w = w.borrow_mut();
        if let Some((_, _, old)) = w.as_mut() {
            // SAFETY: the call is synchronous; JS does not touch `wLen` until it returns.
            let old = unsafe { old.as_mut() };
            if let Some(owner) = old.get_mut(1) {
                *owner = 0;
            }
        }
        // SAFETY: the call is synchronous; JS does not touch `wLen` until it returns.
        if let Some(owner) = unsafe { len.as_mut() }.get_mut(1) {
            *owner = 1;
        }
        *w = Some((input, output, len));
    });
}

/// Copies a result that did not fit into the (now larger) result buffer.
#[napi(js_name = "rustAnythingWireFlush")]
pub fn rust_anything_wire_flush() -> f64 {
    let bytes = PENDING.with(|p| std::mem::take(&mut *p.borrow_mut()));
    WIRE.with(|w| {
        let mut w = w.borrow_mut();
        let Some((_, output, _)) = w.as_mut() else {
            return -1.0;
        };
        // SAFETY: the call is synchronous; JS does not touch `output` until it returns.
        let out = unsafe { output.as_mut() };
        let n = bytes.len().min(out.len());
        out[..n].copy_from_slice(&bytes[..n]);
        n as f64
    })
}

/// Reads the argument bytes (`wLen[0]` of them), runs `f`, and writes its result; a negative
/// return is the size of a result that did not fit, kept for `rustAnythingWireFlush`.
fn wire_io(
    f: impl FnOnce(&mut wire::Reader, &mut wire::Writer) -> Result<(), String>,
) -> napi::Result<f64> {
    WIRE.with(|cell| {
        let mut guard = cell.borrow_mut();
        let Some((input, output, len)) = guard.as_mut() else {
            return Err(napi::Error::from_reason(
                "rust-anything: the wire buffers are not registered",
            ));
        };
        let len = (len.first().copied().unwrap_or(0) as usize).min(input.len());
        let mut w = wire::Writer(SCRATCH.with(|s| std::mem::take(&mut *s.borrow_mut())));
        w.0.clear();
        let result = run(|| f(&mut wire::Reader::new(&input[..len]), &mut w));
        let keep = |w: wire::Writer| SCRATCH.with(|s| *s.borrow_mut() = w.0);
        match result {
            // A result of another shape than the TS type: JS runs the call through JSON.
            Err(e) if e.reason.starts_with(wire::MISMATCH) => {
                keep(w);
                return Ok(f64::NAN);
            }
            Err(e) => {
                keep(w);
                let mut m = wire::Writer::default();
                m.string16(&e.reason);
                // SAFETY: the call is synchronous; JS does not touch `output` until it returns.
                let out = unsafe { output.as_mut() };
                if m.0.len() > out.len() {
                    return Err(e);
                }
                out[..m.0.len()].copy_from_slice(&m.0);
                return Ok(f64::INFINITY);
            }
            Ok(()) => {}
        }
        // SAFETY: the call is synchronous; JS does not touch `output` until it returns.
        let out = unsafe { output.as_mut() };
        let n = w.0.len();
        if n > out.len() {
            PENDING.with(|p| *p.borrow_mut() = w.0);
            return Ok(-(n as f64));
        }
        out[..n].copy_from_slice(&w.0);
        keep(w);
        Ok(n as f64)
    })
}

/// `foldSearchQuery` over the binary wire.
#[napi(js_name = "foldSearchQueryWire")]
pub fn fold_search_query_wire() -> napi::Result<f64> {
    wire_io(|r, w| {
        let query: String = r.string16()?;
        let out = &port::fold_search_query(query)?;
        w.string16(out);
        Ok(())
    })
}

static S_MESSAGE_SEARCH_TOKENS_OUT: wire::Schema = wire::Schema::Obj(&[
    ("long", wire::Schema::List(&wire::Schema::Str16)),
    ("short", wire::Schema::List(&wire::Schema::Str16)),
    ("words", wire::Schema::List(&wire::Schema::Str16)),
    ("exact", wire::Schema::Bool),
]);

/// `messageSearchTokens` over the binary wire.
#[napi(js_name = "messageSearchTokensWire")]
pub fn message_search_tokens_wire() -> napi::Result<f64> {
    wire_io(|r, w| {
        let query: String = r.string16()?;
        let out = &port::message_search_tokens(query)?;
        wire::write_value(w, out, &S_MESSAGE_SEARCH_TOKENS_OUT)?;
        Ok(())
    })
}

/// `pickedQuery` over the binary wire.
#[napi(js_name = "pickedQueryWire")]
pub fn picked_query_wire() -> napi::Result<f64> {
    wire_io(|r, w| {
        let query: String = r.string16()?;
        let out = &port::picked_query(query)?;
        w.string16(out);
        Ok(())
    })
}

static S_MESSAGE_MATCH_OUT: wire::Schema = wire::Schema::OptJs(&wire::Schema::Obj(&[
    ("quality", wire::Schema::Num),
    ("offset", wire::Schema::Num),
]));

/// `messageMatch` over the binary wire.
#[napi(js_name = "messageMatchWire")]
pub fn message_match_wire() -> napi::Result<f64> {
    wire_io(|r, w| {
        let query: String = r.string16()?;
        let text: String = r.string16()?;
        let out = &port::message_match(query, text)?;
        match out {
            Some(x0) => {
                w.tag(1);
                wire::write_value(w, x0, S_MESSAGE_MATCH_OUT.inner())?;
            }
            None => w.tag(2),
        }
        Ok(())
    })
}

static S_SCORE_THREAD_SEARCH_1: wire::Schema = wire::Schema::Dyn;
static S_SCORE_THREAD_SEARCH_OUT: wire::Schema = wire::Schema::OptJs(&wire::Schema::Obj(&[
    ("score", wire::Schema::Num),
    ("quality", wire::Schema::Num),
    ("wholeWords", wire::Schema::Bool),
    ("strong", wire::Schema::Bool),
    (
        "ranges",
        wire::Schema::List(&wire::Schema::Obj(&[
            ("start", wire::Schema::Dyn),
            ("end", wire::Schema::Dyn),
        ])),
    ),
    (
        "hint",
        wire::Schema::OptJs(&wire::Schema::Obj(&[
            ("field", wire::Schema::Str16),
            ("label", wire::Schema::Str16),
            ("text", wire::Schema::Str16),
            ("ranges", wire::Schema::Dyn),
        ])),
    ),
    ("pickedAt", wire::Schema::OptJs(&wire::Schema::Num)),
    ("pickedExactly", wire::Schema::OptJs(&wire::Schema::Bool)),
    ("groupQuality", wire::Schema::Num),
]));

/// `scoreThreadSearch` over the binary wire.
#[napi(js_name = "scoreThreadSearchWire")]
pub fn score_thread_search_wire() -> napi::Result<f64> {
    wire_io(|r, w| {
        let normalized_query: String = r.string16()?;
        let thread: serde_json::Value = wire::read_value(r, &S_SCORE_THREAD_SEARCH_1)?;
        let now: f64 = r.f64()?;
        let typos: bool = r.bool()?;
        let picks: bool = r.bool()?;
        let out = &port::score_thread_search(normalized_query, thread, now, typos, picks)?;
        match out {
            Some(x0) => {
                w.tag(1);
                wire::write_value(w, x0, S_SCORE_THREAD_SEARCH_OUT.inner())?;
            }
            None => w.tag(2),
        }
        Ok(())
    })
}

static S_RANK_THREADS_1: wire::Schema = wire::Schema::List(&wire::Schema::Obj(&[
    ("id", wire::Schema::OptJs(&wire::Schema::Str16)),
    ("title", wire::Schema::Str16),
    ("branch", wire::Schema::OptJs(&wire::Schema::Str16)),
    ("projectTitle", wire::Schema::OptJs(&wire::Schema::Str16)),
    (
        "environmentLabel",
        wire::Schema::OptJs(&wire::Schema::Str16),
    ),
    (
        "pullRequests",
        wire::Schema::OptJs(&wire::Schema::List(&wire::Schema::Dyn)),
    ),
    ("activityAt", wire::Schema::OptJs(&wire::Schema::Num)),
    (
        "opens",
        wire::Schema::OptJs(&wire::Schema::Obj(&[
            ("openedAt", wire::Schema::Dyn),
            ("scoredAt", wire::Schema::Dyn),
            ("score", wire::Schema::Dyn),
            ("picks", wire::Schema::Dyn),
        ])),
    ),
    (
        "untouchedAutomated",
        wire::Schema::OptJs(&wire::Schema::Bool),
    ),
    ("settled", wire::Schema::OptJs(&wire::Schema::Bool)),
    ("pinned", wire::Schema::OptJs(&wire::Schema::Bool)),
]));
static S_RANK_THREADS_OUT: wire::Schema = wire::Schema::List(&wire::Schema::Obj(&[
    ("index", wire::Schema::Num),
    (
        "match",
        wire::Schema::Obj(&[
            ("score", wire::Schema::Num),
            ("quality", wire::Schema::Num),
            ("wholeWords", wire::Schema::Bool),
            ("strong", wire::Schema::Bool),
            ("ranges", wire::Schema::List(&wire::Schema::Dyn)),
            ("hint", wire::Schema::Dyn),
            ("pickedAt", wire::Schema::OptJs(&wire::Schema::Num)),
            ("pickedExactly", wire::Schema::OptJs(&wire::Schema::Bool)),
            ("groupQuality", wire::Schema::Num),
        ]),
    ),
]));

/// `rankThreads` over the binary wire.
#[napi(js_name = "rankThreadsWire")]
pub fn rank_threads_wire() -> napi::Result<f64> {
    wire_io(|r, w| {
        let normalized_query: String = r.string16()?;
        let threads: Vec<serde_json::Value> =
            r.list(|r| wire::read_value(r, S_RANK_THREADS_1.inner()))?;
        let now: f64 = r.f64()?;
        let picks: bool = r.bool()?;
        let out = &port::rank_threads(normalized_query, threads, now, picks)?;
        w.tag(1);
        w.count(out.len());
        for x0 in out.iter() {
            wire::write_value(w, x0, S_RANK_THREADS_OUT.inner())?;
        }
        Ok(())
    })
}

static S_RANK_MESSAGE_MATCHES_0: wire::Schema = wire::Schema::List(&wire::Schema::Obj(&[
    (
        "subject",
        wire::Schema::OptJs(&wire::Schema::Obj(&[
            ("id", wire::Schema::Dyn),
            ("title", wire::Schema::Dyn),
            ("branch", wire::Schema::Dyn),
            ("projectTitle", wire::Schema::Dyn),
            ("environmentLabel", wire::Schema::Dyn),
            ("pullRequests", wire::Schema::Dyn),
            ("activityAt", wire::Schema::Dyn),
            ("opens", wire::Schema::Dyn),
            ("untouchedAutomated", wire::Schema::Dyn),
            ("settled", wire::Schema::Dyn),
            ("pinned", wire::Schema::Dyn),
        ])),
    ),
    ("source", wire::Schema::OptJs(&wire::Schema::Str16)),
    ("quality", wire::Schema::OptJs(&wire::Schema::Num)),
    ("hits", wire::Schema::OptJs(&wire::Schema::Num)),
    (
        "messageCreatedAt",
        wire::Schema::OptJs(&wire::Schema::Str16),
    ),
]));

/// `rankMessageMatches` over the binary wire.
#[napi(js_name = "rankMessageMatchesWire")]
pub fn rank_message_matches_wire() -> napi::Result<f64> {
    wire_io(|r, w| {
        let matches: Vec<serde_json::Value> =
            r.list(|r| wire::read_value(r, S_RANK_MESSAGE_MATCHES_0.inner()))?;
        let normalized_query: String = r.string16()?;
        let now: f64 = r.f64()?;
        let picks: bool = r.bool()?;
        let without_title_matches: bool = r.bool()?;
        let out = &port::rank_message_matches(
            matches,
            normalized_query,
            now,
            picks,
            without_title_matches,
        )?;
        w.tag(1);
        w.count(out.len());
        for x0 in out.iter() {
            w.f64(*x0);
        }
        Ok(())
    })
}

static S_RECORD_THREAD_OPEN_OUT: wire::Schema = wire::Schema::Obj(&[
    ("openedAt", wire::Schema::Num),
    ("scoredAt", wire::Schema::OptJs(&wire::Schema::Num)),
    ("score", wire::Schema::Num),
    (
        "picks",
        wire::Schema::List(&wire::Schema::Obj(&[
            ("query", wire::Schema::Str16),
            ("at", wire::Schema::Num),
        ])),
    ),
]);

/// `recordThreadOpen` over the binary wire.
#[napi(js_name = "recordThreadOpenWire")]
pub fn record_thread_open_wire() -> napi::Result<f64> {
    wire_io(|r, w| {
        let previous: Option<serde_json::Value> = wire::read_dyn_opt(r)?;
        let at: f64 = r.f64()?;
        let query: Option<String> = r.opt_js(|r| r.string16())?;
        let out = &port::record_thread_open(previous, at, query)?;
        wire::write_value(w, out, &S_RECORD_THREAD_OPEN_OUT)?;
        Ok(())
    })
}
