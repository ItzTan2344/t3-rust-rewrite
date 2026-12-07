//! `/ws`: Rust holds the client's WebSocket and reads its Effect RPC frames (`RpcSerialization.json`:
//! one JSON object or an array of them per message). Methods ported to Rust are answered here;
//! every other frame goes to the original over a WebSocket of its own, opened with the client's own
//! handshake, so the original still decides who may connect (ADR-022).

use axum::body::Body;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{FromRequestParts, Request, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use futures_util::{SinkExt, StreamExt};
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;

use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::{self, client::IntoClientRequest};

use crate::original::{self, Original};

pub async fn socket(State(original): State<Original>, req: Request) -> Response {
    if !crate::upgrade::is_upgrade(&req) {
        return original::proxy(State(original), req).await;
    }
    let (mut parts, _) = req.into_parts();
    let target = parts
        .uri
        .path_and_query()
        .map_or("/ws", |p| p.as_str())
        .to_string();
    let Some(host) = original.base.strip_prefix("http://") else {
        return bad_gateway("original is not plain http");
    };
    let Ok(mut upstream_req) = format!("ws://{host}{target}").into_client_request() else {
        return bad_gateway("unusable request target");
    };
    let mut headers = parts.headers.clone();
    let names = original.cookie.clone();
    original::rename_cookie(&mut headers, header::COOKIE, &names.0, &names.1);
    for (name, value) in &headers {
        let lower = name.as_str();
        // tungstenite writes its own handshake headers; extensions it cannot speak are not offered.
        let own = lower == "host"
            || lower == "connection"
            || lower == "upgrade"
            || lower.starts_with("sec-websocket-");
        if !own {
            upstream_req.headers_mut().append(name, value.clone());
        }
    }
    if let Some(protocols) = parts.headers.get(header::SEC_WEBSOCKET_PROTOCOL) {
        upstream_req
            .headers_mut()
            .insert(header::SEC_WEBSOCKET_PROTOCOL, protocols.clone());
    }
    let (upstream, answer) = match tokio_tungstenite::connect_async(upstream_req).await {
        Ok(connected) => connected,
        // The original refused (no ticket, bad ticket, wrong audience): its answer goes back as is.
        Err(tungstenite::Error::Http(refused)) => {
            let (refused, body) = refused.into_parts();
            let mut response = Response::from_parts(refused, Body::from(body.unwrap_or_default()));
            response.headers_mut().remove(header::TRANSFER_ENCODING);
            return response;
        }
        Err(_) => return bad_gateway("original refused the WebSocket"),
    };
    let Ok(mut upgrade) = WebSocketUpgrade::from_request_parts(&mut parts, &()).await else {
        return (
            StatusCode::BAD_REQUEST,
            "front door: not a WebSocket upgrade",
        )
            .into_response();
    };
    if let Some(chosen) = answer
        .headers()
        .get(header::SEC_WEBSOCKET_PROTOCOL)
        .and_then(|v| v.to_str().ok())
    {
        upgrade = upgrade.protocols([chosen.to_string()]);
    }
    // The original accepted this handshake, so a ticket in it names the socket's session.
    let home = original.home.clone();
    let query = parts.uri.query().map(str::to_string);
    let scopes = tokio::task::spawn_blocking({
        let home = home.clone();
        move || crate::auth::ws_ticket_scopes(&home, query.as_deref())
    })
    .await
    .ok()
    .flatten();
    let session = Session { home, scopes };
    if let Some(mut file) = original::log() {
        use std::io::Write;
        let _ = writeln!(file, "WS {target}");
    }
    upgrade
        .max_message_size(64 << 20)
        .on_upgrade(move |client| relay(client, upstream, names, session))
}

/// What Rust may read for one socket: the original's state folder, and the scopes of the session
/// behind it when Rust knows them (`None`: methods that need a scope stay the original's).
pub(crate) struct Session {
    home: Arc<PathBuf>,
    scopes: Option<Vec<String>>,
}

impl Session {
    fn may(&self, scope: &str) -> bool {
        self.scopes
            .as_ref()
            .is_some_and(|s| s.iter().any(|s| s == scope))
    }
}

type Upstream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn relay(
    client: WebSocket,
    upstream: Upstream,
    names: Arc<(String, String)>,
    session: Session,
) {
    let (mut client_tx, mut client_rx) = client.split();
    let (mut up_tx, mut up_rx) = upstream.split();
    // One writer per side, so answers from Rust and from the original never interleave mid-frame.
    let (to_client, mut client_queue) = mpsc::unbounded_channel::<Message>();
    let (to_up, mut up_queue) = mpsc::unbounded_channel::<tungstenite::Message>();

    let client_writer = tokio::spawn(async move {
        while let Some(message) = client_queue.recv().await {
            let closing = matches!(message, Message::Close(_));
            if client_tx.send(message).await.is_err() || closing {
                break;
            }
        }
        let _ = client_tx.close().await;
    });
    let up_writer = tokio::spawn(async move {
        while let Some(message) = up_queue.recv().await {
            let closing = matches!(message, tungstenite::Message::Close(_));
            if up_tx.send(message).await.is_err() || closing {
                break;
            }
        }
        let _ = up_tx.close().await;
    });

    let from_original = {
        let to_client = to_client.clone();
        async move {
            while let Some(Ok(message)) = up_rx.next().await {
                let message = match message {
                    tungstenite::Message::Text(text) => {
                        Message::Text(rename_in_text(text.as_str(), &names).into())
                    }
                    tungstenite::Message::Binary(bytes) => Message::Binary(bytes),
                    tungstenite::Message::Close(frame) => {
                        let _ = to_client.send(Message::Close(frame.map(|f| {
                            axum::extract::ws::CloseFrame {
                                code: f.code.into(),
                                reason: f.reason.as_str().into(),
                            }
                        })));
                        return;
                    }
                    // tungstenite answers pings itself.
                    _ => continue,
                };
                if to_client.send(message).is_err() {
                    return;
                }
            }
            let _ = to_client.send(Message::Close(None));
        }
    };
    let from_client = async move {
        // Streams Rust serves on this socket, by request id.
        let mut streams = HashSet::new();
        while let Some(Ok(message)) = client_rx.next().await {
            let forward = match message {
                Message::Text(text) => {
                    match answer_natively(text.as_str(), &session, &to_client, &mut streams) {
                        Some(rest) => tungstenite::Message::Text(rest.into()),
                        None => continue,
                    }
                }
                Message::Binary(bytes) => tungstenite::Message::Binary(bytes),
                Message::Close(frame) => {
                    let _ = to_up.send(tungstenite::Message::Close(frame.map(|f| {
                        tungstenite::protocol::CloseFrame {
                            code: f.code.into(),
                            reason: f.reason.as_str().into(),
                        }
                    })));
                    return;
                }
                _ => continue,
            };
            if to_up.send(forward).is_err() {
                return;
            }
        }
        let _ = to_up.send(tungstenite::Message::Close(None));
    };
    tokio::join!(from_original, from_client);
    let _ = tokio::join!(client_writer, up_writer);
}

/// Answers the frames Rust owns and returns what is left for the original (`None`: nothing).
/// Text that is not a frame Rust reads goes on unchanged, so the original's errors stay its own.
fn answer_natively(
    text: &str,
    session: &Session,
    to_client: &mpsc::UnboundedSender<Message>,
    streams: &mut HashSet<String>,
) -> Option<String> {
    let Ok(parsed) = serde_json::from_str::<Value>(text) else {
        return Some(text.to_string());
    };
    let batch = parsed.is_array();
    let frames = match parsed {
        Value::Array(frames) => frames,
        frame => vec![frame],
    };
    let mut rest = Vec::with_capacity(frames.len());
    let mut answered = false;
    for frame in frames {
        match native_answer(&frame, session, streams) {
            Some(answers) => {
                answered = true;
                for answer in answers {
                    let _ = to_client.send(Message::Text(answer.to_string().into()));
                }
            }
            None => rest.push(frame),
        }
    }
    if !answered {
        return Some(text.to_string());
    }
    match rest.len() {
        0 => None,
        1 if !batch => rest.pop().map(|f| f.to_string()),
        _ => Some(Value::Array(rest).to_string()),
    }
}

/// The frames that answer a frame Rust owns (an `Ack` of a Rust stream gets none); `None`: not Rust's.
fn native_answer(
    frame: &Value,
    session: &Session,
    streams: &mut HashSet<String>,
) -> Option<Vec<Value>> {
    match frame.get("_tag")?.as_str()? {
        "Request" => {}
        // A Rust stream sends one chunk and then waits, so Acks need no answer.
        "Ack" => return streams.contains(request_id(frame)?).then(Vec::new),
        "Interrupt" => {
            let id = request_id(frame)?;
            if !streams.remove(id) {
                return None;
            }
            return Some(vec![json!({
                "_tag": "Exit",
                "requestId": id,
                "exit": { "_tag": "Failure", "cause": [{ "_tag": "Interrupt", "fiberId": 0 }] },
            })]);
        }
        _ => return None,
    }
    let id = frame.get("id")?.as_str()?;
    let value = match frame.get("tag")?.as_str()? {
        // Devices are dropped (ADR-015): one empty, disabled snapshot, then nothing until interrupted.
        "subscribeDeviceState" => {
            streams.insert(id.to_string());
            return Some(vec![json!({
                "_tag": "Chunk",
                "requestId": id,
                "values": [{
                    "supportsHostRetry": false,
                    "supportsToolUpdate": false,
                    "supportsToolInspection": false,
                    "supportsEasHosts": false,
                    "supportsSimlockHosts": false,
                    "hostStatus": "disabled",
                    "hostStatuses": {},
                    "devices": [],
                    "sessions": [],
                    "onboardingCompleted": false,
                    "agentAccessEnabled": false,
                    "hubBasePath": "/api/device-hub",
                    "revision": 0,
                    "hosts": [],
                    "easHosts": [],
                    "simlockHosts": [],
                }],
            })]);
        }
        // ws.ts server.probe: the payload is not read.
        "server.probe" => json!({ "serverTime": now_iso() }),
        // Previews are dropped (ADR-015): the report is taken and ignored, as the original answers.
        "preview.reportProfiles" => Value::Null,
        "orchestration.getThreadTitles" => thread_titles(session, frame.get("payload")?)?,
        _ => return None,
    };
    Some(vec![json!({
        "_tag": "Exit",
        "requestId": id,
        "exit": { "_tag": "Success", "value": value },
    })])
}

/// ProjectionStore.getThreadTitles, for an `orchestration:read` session and ids already in their
/// decoded form (ThreadId trims, so padded or blank ids go to the original, as do read errors).
fn thread_titles(session: &Session, payload: &Value) -> Option<Value> {
    if !session.may("orchestration:read") {
        return None;
    }
    let ids = payload
        .get("threadIds")?
        .as_array()?
        .iter()
        .map(|id| {
            // JS and Rust disagree on a few edge whitespace characters; either kind is the original's.
            let id = id.as_str()?;
            let edge = |c: char| c.is_whitespace() || c == '\u{feff}';
            (!id.is_empty() && !id.starts_with(edge) && !id.ends_with(edge)).then_some(id)
        })
        .collect::<Option<Vec<_>>>()?;
    // shortcut: one bound parameter per id, so long lists go to the original; batch if clients send more.
    if ids.len() > 999 {
        return None;
    }
    if ids.is_empty() {
        return Some(json!({}));
    }
    let sql = format!(
        "SELECT thread_id, title FROM orchestration_v2_projection_threads \
         WHERE deleted_at IS NULL AND thread_id IN ({})",
        vec!["?"; ids.len()].join(",")
    );
    // shortcut: a read-only connection per call, as auth.rs does; keep one open once reads are many.
    tokio::task::block_in_place(|| {
        let db = rusqlite::Connection::open_with_flags(
            crate::auth::state_dir(&session.home).join("statev2.sqlite"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .ok()?;
        db.busy_timeout(std::time::Duration::from_secs(5)).ok()?;
        let mut statement = db.prepare(&sql).ok()?;
        let rows = statement
            .query_map(rusqlite::params_from_iter(&ids), |row| {
                Ok((row.get::<_, String>(0)?, Value::String(row.get(1)?)))
            })
            .ok()?
            .collect::<Result<serde_json::Map<_, _>, _>>()
            .ok()?;
        Some(Value::Object(rows))
    })
}

fn request_id(frame: &Value) -> Option<&str> {
    frame.get("requestId")?.as_str()
}

fn now_iso() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

/// The original names its session cookie after its own port; clients know the front door's.
fn rename_in_text(text: &str, names: &(String, String)) -> String {
    let (to, from) = names;
    if from == to || !text.contains(from.as_str()) {
        return text.to_string();
    }
    text.replace(&format!("\"{from}\""), &format!("\"{to}\""))
        .replace(&format!("\"{from}_"), &format!("\"{to}_"))
}

fn bad_gateway(why: &'static str) -> Response {
    let mut response = (StatusCode::BAD_GATEWAY, format!("front door: {why}")).into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_frames_are_answered_and_the_rest_forwarded() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut streams = HashSet::new();
        let none = Session {
            home: Arc::new(PathBuf::new()),
            scopes: None,
        };
        let probe = r#"{"_tag":"Request","id":"1","tag":"server.probe","payload":{},"headers":[]}"#;
        assert_eq!(answer_natively(probe, &none, &tx, &mut streams), None);
        let Some(Message::Text(exit)) = rx.try_recv().ok() else {
            panic!("no answer")
        };
        let exit: Value = serde_json::from_str(exit.as_str()).unwrap();
        assert_eq!(exit["requestId"], "1");
        assert_eq!(exit["exit"]["_tag"], "Success");

        let other =
            r#"{"_tag":"Request","id":"2","tag":"server.getConfig","payload":{},"headers":[]}"#;
        assert_eq!(
            answer_natively(other, &none, &tx, &mut streams).as_deref(),
            Some(other)
        );
        let batch = format!("[{probe},{other}]");
        let rest: Value =
            serde_json::from_str(&answer_natively(&batch, &none, &tx, &mut streams).unwrap())
                .unwrap();
        assert_eq!(rest.as_array().map(Vec::len), Some(1));
        assert_eq!(
            answer_natively("not json", &none, &tx, &mut streams).as_deref(),
            Some("not json")
        );

        // A Rust stream: one chunk, Acks taken, Interrupt ends it; others' Acks go on.
        let devices =
            r#"{"_tag":"Request","id":"7","tag":"subscribeDeviceState","payload":{},"headers":[]}"#;
        while rx.try_recv().is_ok() {}
        assert_eq!(answer_natively(devices, &none, &tx, &mut streams), None);
        assert!(matches!(rx.try_recv(), Ok(Message::Text(t)) if t.as_str().contains("\"Chunk\"")));
        assert_eq!(
            answer_natively(
                r#"{"_tag":"Ack","requestId":"7"}"#,
                &none,
                &tx,
                &mut streams
            ),
            None
        );
        let other_ack = r#"{"_tag":"Ack","requestId":"8"}"#;
        assert_eq!(
            answer_natively(other_ack, &none, &tx, &mut streams).as_deref(),
            Some(other_ack)
        );
        assert_eq!(
            answer_natively(
                r#"{"_tag":"Interrupt","requestId":"7","interruptors":[]}"#,
                &none,
                &tx,
                &mut streams
            ),
            None
        );
        assert!(
            matches!(rx.try_recv(), Ok(Message::Text(t)) if t.as_str().contains("\"Interrupt\""))
        );
        assert!(streams.is_empty());
    }

    #[test]
    fn cookie_names_are_renamed_whole() {
        let names = (
            "t3_session_47831".to_string(),
            "t3_session_5000".to_string(),
        );
        assert_eq!(
            rename_in_text(r#"{"a":"t3_session_5000","b":"t3_session_50001"}"#, &names),
            r#"{"a":"t3_session_47831","b":"t3_session_50001"}"#
        );
    }

    #[test]
    fn thread_titles_read_live_threads_for_readers_only() {
        let home = std::env::temp_dir().join(format!("t3-rpc-test-{}", std::process::id()));
        std::fs::create_dir_all(crate::auth::state_dir(&home)).unwrap();
        let db = rusqlite::Connection::open(crate::auth::state_dir(&home).join("statev2.sqlite"))
            .unwrap();
        db.execute_batch(
            "CREATE TABLE orchestration_v2_projection_threads (thread_id TEXT PRIMARY KEY, title TEXT, deleted_at TEXT);
             INSERT INTO orchestration_v2_projection_threads VALUES ('a', 'A', NULL), ('b', 'B', NULL), ('d', 'D', 'x');",
        )
        .unwrap();
        drop(db);
        let reader = Session {
            home: Arc::new(home.clone()),
            scopes: Some(vec!["orchestration:read".into()]),
        };
        let titles = |session: &Session, payload: Value| thread_titles(session, &payload);
        assert_eq!(
            titles(&reader, json!({ "threadIds": ["a", "d", "zz", "a"] })),
            Some(json!({ "a": "A" })) // deleted and unknown ids are absent
        );
        assert_eq!(titles(&reader, json!({ "threadIds": [] })), Some(json!({})));
        // Decoding would trim, reject or fail: the original answers.
        assert_eq!(titles(&reader, json!({ "threadIds": [" a"] })), None);
        assert_eq!(titles(&reader, json!({ "threadIds": [""] })), None);
        assert_eq!(titles(&reader, json!({ "threadIds": [1] })), None);
        assert_eq!(titles(&reader, json!({})), None);
        let writer = Session {
            home: Arc::new(home.clone()),
            scopes: Some(vec!["settings:write".into()]),
        };
        assert_eq!(titles(&writer, json!({ "threadIds": ["a"] })), None);
        let _ = std::fs::remove_dir_all(&home);
    }
}
