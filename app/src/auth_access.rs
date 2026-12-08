//! `subscribeAuthAccess` (ws.ts): pairing links, client sessions and trusted connect devices, then
//! their changes. Ported from SessionStore (connected sessions, listActive), PairingGrantStore
//! (listActive, listConnectDevices) and EnvironmentAuth.listClientSessions.
//!
//! Rust holds every client socket (ADR-022), so it counts connected sessions itself. Auth writes
//! the original still makes arrive as HTTP requests through the front door; after each one, every
//! Rust stream re-reads SQLite and sends what changed, as the original's change PubSubs would.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex};

use serde_json::{Map, Value, json};
use tokio::sync::{broadcast, mpsc};

use crate::auth::{LEGACY_SCOPES, SCOPES, iso_millis, read_db};

/// What may have changed auth state.
#[derive(Clone, Debug)]
pub(crate) enum Trigger {
    /// A socket of this session opened or closed (SessionStore.markConnected / markDisconnected).
    Socket(String),
    /// The original answered a request that may write auth state.
    Write,
}

/// A trigger and the state read right after it, before anything else could write: the original
/// publishes each write's own events, so a stream must not see two writes as one.
#[derive(Clone)]
pub(crate) struct Change {
    trigger: Trigger,
    view: Option<Arc<View>>,
}

pub(crate) struct Hub {
    connected: Mutex<HashMap<String, usize>>,
    /// A socket opened whose session Rust could not tell: its connected flag is unknown, so new
    /// streams go to the original from then on.
    blind: AtomicBool,
    changes: broadcast::Sender<Change>,
    /// Held while a state is read and sent, so streams get changes in the order they were read.
    publishing: Mutex<()>,
    /// Sessions Rust revoked: their sockets close (SessionStore.awaitInvalidation).
    revocations: broadcast::Sender<String>,
}

pub(crate) static HUB: LazyLock<Hub> = LazyLock::new(|| Hub {
    connected: Mutex::new(HashMap::new()),
    blind: AtomicBool::new(false),
    changes: broadcast::channel(1024).0,
    publishing: Mutex::new(()),
    revocations: broadcast::channel(256).0,
});

/// One open socket; dropping it marks the session disconnected.
pub(crate) struct Connection(Option<String>, Arc<PathBuf>);

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl Hub {
    /// Called on a runtime worker: the read blocks it for one SQLite query.
    pub(crate) fn connect(&self, home: Arc<PathBuf>, sid: Option<String>) -> Connection {
        match &sid {
            Some(sid) => {
                *lock(&self.connected).entry(sid.clone()).or_default() += 1;
                tokio::task::block_in_place(|| self.publish(&home, Trigger::Socket(sid.clone())));
            }
            // shortcut: sticky until restart; drop it once Rust verifies every credential itself.
            None => self.blind.store(true, Ordering::Relaxed),
        }
        Connection(sid, home)
    }

    /// Blocking: reads the state for the streams listening now.
    pub(crate) fn publish(&self, home: &Path, trigger: Trigger) {
        let _order = lock(&self.publishing);
        if self.changes.receiver_count() == 0 {
            return;
        }
        let view = read(home).map(Arc::new);
        let _ = self.changes.send(Change { trigger, view });
    }

    /// SessionStore.revoke / revokeAllExcept after the write: the sessions are no longer
    /// connected, streams hear of it, then their sockets close (and each close publishes again, as
    /// markDisconnected does). Blocking.
    pub(crate) fn revoked(&self, home: &Path, sids: &[String]) {
        {
            let mut connected = lock(&self.connected);
            for sid in sids {
                connected.remove(sid);
            }
        }
        self.publish(home, Trigger::Write);
        for sid in sids {
            let _ = self.revocations.send(sid.clone());
        }
    }

    pub(crate) fn watch_revocations(&self) -> broadcast::Receiver<String> {
        self.revocations.subscribe()
    }

    fn connected_ids(&self) -> Vec<String> {
        lock(&self.connected).keys().cloned().collect()
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        let Some(sid) = self.0.take() else { return };
        {
            let mut connected = lock(&HUB.connected);
            if let Some(count) = connected.get_mut(&sid) {
                *count -= 1;
                if *count == 0 {
                    connected.remove(&sid);
                }
            }
        }
        tokio::task::block_in_place(|| HUB.publish(&self.1, Trigger::Socket(sid)));
    }
}

/// Paths whose non-GET requests may write auth state in the original.
pub(crate) fn may_write(method: &axum::http::Method, path: &str) -> bool {
    method != axum::http::Method::GET
        && method != axum::http::Method::HEAD
        && (path.starts_with("/api/auth/") || path.starts_with("/oauth/"))
}

/// What one stream has told its client: entries by id, in snapshot order.
#[derive(Clone, Default, PartialEq)]
pub(crate) struct View {
    links: Vec<(String, Value)>,
    sessions: Vec<(String, Value)>,
    devices: Vec<Value>,
}

impl View {
    fn payload(&self, current: &str) -> Value {
        json!({
            "pairingLinks": self.links.iter().map(|(_, l)| l.clone()).collect::<Vec<_>>(),
            "clientSessions": self.sessions.iter().map(|(id, s)| with_current(s, id == current)).collect::<Vec<_>>(),
            "connectDevices": self.devices,
        })
    }
}

fn with_current(session: &Value, current: bool) -> Value {
    let mut session = session.clone();
    if let Some(fields) = session.as_object_mut() {
        fields.insert("current".into(), Value::Bool(current));
    }
    session
}

/// A Rust `subscribeAuthAccess` stream: the first chunk, and the task that sends the rest, one
/// chunk per client `Ack`. `None`: the original's (unknown sockets, or rows Rust cannot encode).
pub(crate) fn subscribe(
    home: &Path,
    request_id: &str,
    current: &str,
    acks: mpsc::UnboundedReceiver<()>,
    to_client: mpsc::UnboundedSender<axum::extract::ws::Message>,
) -> Option<Value> {
    if HUB.blind.load(Ordering::Relaxed) {
        return None;
    }
    // Subscribe with the read, as ws.ts starts both store streams before its snapshot.
    let (changes, view) = {
        let _order = lock(&HUB.publishing);
        (HUB.changes.subscribe(), read(home)?)
    };
    let first = chunk(
        request_id,
        vec![
            json!({ "version": 1, "revision": 1, "type": "snapshot", "payload": view.payload(current) }),
        ],
    );
    tokio::spawn(live(
        home.to_path_buf(),
        request_id.to_string(),
        current.to_string(),
        view,
        changes,
        acks,
        to_client,
    ));
    Some(first)
}

fn chunk(request_id: &str, values: Vec<Value>) -> Value {
    json!({ "_tag": "Chunk", "requestId": request_id, "values": values })
}

async fn live(
    home: std::path::PathBuf,
    request_id: String,
    current: String,
    mut view: View,
    mut changes: broadcast::Receiver<Change>,
    mut acks: mpsc::UnboundedReceiver<()>,
    to_client: mpsc::UnboundedSender<axum::extract::ws::Message>,
) {
    let mut revision = 1u64;
    let mut pending: Vec<Value> = Vec::new();
    let mut acked = false;
    loop {
        tokio::select! {
            ack = acks.recv() => {
                // The sender goes when the client interrupts or the socket closes.
                if ack.is_none() { return; }
                acked = true;
            }
            change = changes.recv() => {
                let change = match change {
                    Ok(change) => change,
                    // Missed changes: a full read now still lands on the right state.
                    Err(broadcast::error::RecvError::Lagged(_)) => Change { trigger: Trigger::Write, view: None },
                    Err(broadcast::error::RecvError::Closed) => return,
                };
                let home = home.clone();
                let before = std::mem::take(&mut view);
                let Ok((after, events)) = tokio::task::spawn_blocking(move || match change.view.map_or_else(|| read(&home), |v| Some((*v).clone())) {
                    Some(after) => {
                        let events = diff(&home, &before, &after, &change.trigger);
                        (after, events)
                    }
                    // shortcut: a row Rust cannot encode skips this change; the original would end the stream with an error.
                    None => (before, Vec::new()),
                })
                .await
                else {
                    return;
                };
                view = after;
                for (kind, payload) in events {
                    revision += 1;
                    let payload = if kind == "snapshot" { view.payload(&current) } else { payload };
                    let payload = match kind {
                        "clientUpserted" => with_current(&payload, payload["sessionId"] == current.as_str()),
                        _ => payload,
                    };
                    pending.push(json!({ "version": 1, "revision": revision, "type": kind, "payload": payload }));
                }
            }
        }
        if acked && !pending.is_empty() {
            acked = false;
            let message = chunk(&request_id, std::mem::take(&mut pending)).to_string();
            if to_client
                .send(axum::extract::ws::Message::Text(message.into()))
                .is_err()
            {
                return;
            }
        }
    }
}

/// The events the original's stores publish for a change from `before` to `after`.
fn diff(home: &Path, before: &View, after: &View, trigger: &Trigger) -> Vec<(&'static str, Value)> {
    let mut events = Vec::new();
    if let Trigger::Socket(sid) = trigger {
        // markConnected / markDisconnected publish this session whether or not it changed.
        match after.sessions.iter().find(|(id, _)| id == sid) {
            Some((_, session)) => events.push(("clientUpserted", session.clone())),
            None => events.push(("clientRemoved", json!({ "sessionId": sid }))),
        }
        return events;
    }
    if before.devices != after.devices {
        // ws.ts: device trust has no incremental event, so the whole snapshot goes again.
        events.push(("snapshot", Value::Null));
        return events;
    }
    let ended = |table: &str, column: &str, id: &str| ended(home, table, column, id);
    for (id, _) in &before.links {
        if !after.links.iter().any(|(i, _)| i == id) && ended("auth_pairing_links", "id", id) {
            events.push(("pairingLinkRemoved", json!({ "id": id })));
        }
    }
    for (id, link) in &after.links {
        if before.links.iter().all(|(i, l)| i != id || l != link) {
            events.push(("pairingLinkUpserted", link.clone()));
        }
    }
    for (id, _) in &before.sessions {
        if !after.sessions.iter().any(|(i, _)| i == id) && ended("auth_sessions", "session_id", id)
        {
            events.push(("clientRemoved", json!({ "sessionId": id })));
        }
    }
    for (id, session) in after.sessions.iter().rev() {
        if before.sessions.iter().all(|(i, s)| i != id || s != session) {
            events.push(("clientUpserted", session.clone()));
        }
    }
    events
}

/// Whether a row left the list by a write (revoked, consumed, deleted) rather than by expiring,
/// which the original publishes nothing for.
fn ended(home: &Path, table: &str, column: &str, id: &str) -> bool {
    let consumed = if table == "auth_pairing_links" {
        " OR consumed_at IS NOT NULL"
    } else {
        ""
    };
    let Some(db) = read_db(home) else { return true };
    db.query_row(
        &format!("SELECT revoked_at IS NOT NULL{consumed} FROM {table} WHERE {column} = ?1"),
        [id],
        |row| row.get::<_, bool>(0),
    )
    .unwrap_or(true)
}

/// EnvironmentAuth.listPairingLinks, listClientSessions and listConnectDevices, encoded as the
/// contracts' AuthAccessSnapshot encodes them (without `current`). `None`: a row the original's
/// schemas would refuse.
fn read(home: &Path) -> Option<View> {
    let db = read_db(home)?;
    let now = iso_millis(chrono::Utc::now().timestamp_millis())?;
    let mut view = View::default();

    let mut links = db
        .prepare(
            "SELECT id, scopes, subject, label, proof_key_thumbprint, created_at, expires_at,
                    requires_connect_approval,
                    EXISTS (SELECT 1 FROM auth_connect_devices
                            WHERE auth_connect_devices.proof_key_thumbprint = auth_pairing_links.proof_key_thumbprint),
                    requested_client_json
             FROM auth_pairing_links
             WHERE revoked_at IS NULL AND consumed_at IS NULL AND expires_at > ?1
             ORDER BY created_at DESC, id DESC",
        )
        .ok()?;
    let rows = links
        .query_map([&now], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, Option<String>>(3)?,
                r.get::<_, Option<String>>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, String>(6)?,
                r.get::<_, i64>(7)?,
                r.get::<_, i64>(8)?,
                r.get::<_, Option<String>>(9)?,
            ))
        })
        .ok()?;
    for row in rows {
        let (id, scopes, subject, label, thumbprint, created, expires, requires, approved, client) =
            row.ok()?;
        // PairingGrantStore.listActive: an approved request only waits for its device to spend it.
        if requires == 1 && approved == 1 {
            continue;
        }
        let mut link = Map::new();
        link.insert("id".into(), nonblank(&id)?);
        scope_fields(&mut link, &scopes)?;
        link.insert("subject".into(), nonblank(&subject)?);
        if let Some(label) = label.filter(|l| !l.is_empty()) {
            link.insert("label".into(), nonblank(&label)?);
        }
        link.insert("createdAt".into(), date(&created)?);
        link.insert("expiresAt".into(), date(&expires)?);
        if let (1, Some(thumbprint)) = (requires, thumbprint.filter(|t| !t.is_empty())) {
            let mut request = Map::new();
            request.insert(
                "verificationCode".into(),
                Value::String(verification_code(&thumbprint)),
            );
            if let Some(client) = client {
                request.insert("client".into(), client_json(&client)?);
            }
            link.insert("connectDeviceRequest".into(), Value::Object(request));
        }
        view.links.push((id, Value::Object(link)));
    }

    let connected = HUB.connected_ids();
    let placeholders = (0..connected.len())
        .map(|i| format!("?{}", i + 2))
        .collect::<Vec<_>>();
    let connected_clause = if placeholders.is_empty() {
        "0".to_string()
    } else {
        format!("session_id IN ({})", placeholders.join(", "))
    };
    let mut sessions = db
        .prepare(&format!(
            "SELECT session_id, subject, scopes, method, client_label, client_ip_address,
                    client_user_agent, client_device_type, client_os, client_browser,
                    issued_at, expires_at, last_connected_at
             FROM auth_sessions
             WHERE revoked_at IS NULL AND (expires_at > ?1 OR {connected_clause})
             ORDER BY issued_at DESC, session_id DESC"
        ))
        .ok()?;
    let params: Vec<&dyn rusqlite::ToSql> = std::iter::once(&now as &dyn rusqlite::ToSql)
        .chain(connected.iter().map(|s| s as &dyn rusqlite::ToSql))
        .collect();
    let rows = sessions
        .query_map(params.as_slice(), |r| {
            let text = |i| r.get::<_, Option<String>>(i);
            Ok([
                text(0)?,
                text(1)?,
                text(2)?,
                text(3)?,
                text(4)?,
                text(5)?,
                text(6)?,
                text(7)?,
                text(8)?,
                text(9)?,
                text(10)?,
                text(11)?,
                text(12)?,
            ])
        })
        .ok()?;
    for row in rows {
        let [
            sid,
            subject,
            scopes,
            method,
            label,
            ip,
            agent,
            device,
            os,
            browser,
            issued,
            expires,
            last,
        ] = row.ok()?;
        let sid = sid?;
        let method = method?;
        if ![
            "browser-session-cookie",
            "bearer-access-token",
            "dpop-access-token",
        ]
        .contains(&method.as_str())
        {
            return None;
        }
        let mut session = Map::new();
        session.insert("sessionId".into(), nonblank(&sid)?);
        session.insert("subject".into(), nonblank(&subject?)?);
        scope_fields(&mut session, &scopes?)?;
        session.insert("method".into(), Value::String(method));
        let mut client = Map::new();
        for (key, value) in [("label", label), ("ipAddress", ip), ("userAgent", agent)] {
            if let Some(value) = value.filter(|v| !v.is_empty()) {
                client.insert(key.into(), nonblank(&value)?);
            }
        }
        client.insert("deviceType".into(), device_type(&device?)?);
        for (key, value) in [("os", os), ("browser", browser)] {
            if let Some(value) = value.filter(|v| !v.is_empty()) {
                client.insert(key.into(), nonblank(&value)?);
            }
        }
        session.insert("client".into(), Value::Object(client));
        session.insert("issuedAt".into(), date(&issued?)?);
        session.insert("expiresAt".into(), date(&expires?)?);
        session.insert(
            "lastConnectedAt".into(),
            match last {
                Some(last) => date(&last)?,
                None => Value::Null,
            },
        );
        session.insert("connected".into(), Value::Bool(connected.contains(&sid)));
        view.sessions.push((sid, Value::Object(session)));
    }

    let mut devices = db
        .prepare(
            "SELECT proof_key_thumbprint, client_json, approved_at FROM auth_connect_devices
             ORDER BY approved_at DESC, proof_key_thumbprint",
        )
        .ok()?;
    let rows = devices
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, Option<String>>(1)?,
                r.get::<_, String>(2)?,
            ))
        })
        .ok()?;
    for row in rows {
        let (thumbprint, client, approved) = row.ok()?;
        let mut device = Map::new();
        device.insert("proofKeyThumbprint".into(), nonblank(&thumbprint)?);
        device.insert(
            "verificationCode".into(),
            Value::String(verification_code(&thumbprint)),
        );
        if let Some(client) = client {
            device.insert("client".into(), client_json(&client)?);
        }
        device.insert("approvedAt".into(), date(&approved)?);
        view.devices.push(Value::Object(device));
    }
    Some(view)
}

/// authScopeResponse: legacy `scopes` (stored order) and every grant as `permissions`.
fn scope_fields(fields: &mut Map<String, Value>, stored: &str) -> Option<()> {
    let scopes: Vec<String> = serde_json::from_str(stored).ok()?;
    if !scopes.iter().all(|s| SCOPES.contains(&s.as_str())) {
        return None;
    }
    let legacy: Vec<&String> = scopes
        .iter()
        .filter(|s| LEGACY_SCOPES.contains(&s.as_str()))
        .collect();
    fields.insert("scopes".into(), json!(legacy));
    fields.insert("permissions".into(), json!(scopes));
    Some(())
}

/// TrimmedNonEmptyString, encoded: trimmed, and refused when nothing is left.
fn nonblank(value: &str) -> Option<Value> {
    let trimmed = codec_rs::js::js_trim(value);
    (!trimmed.is_empty()).then(|| Value::String(trimmed.to_string()))
}

fn device_type(value: &str) -> Option<Value> {
    ["desktop", "mobile", "tablet", "bot", "unknown"]
        .contains(&value)
        .then(|| Value::String(value.to_string()))
}

/// DateTimeUtcFromString then DateTimeUtc: stored ISO text back as `toISOString` writes it.
fn date(stored: &str) -> Option<Value> {
    let time = chrono::DateTime::parse_from_rfc3339(stored).ok()?;
    iso_millis(time.timestamp_millis()).map(Value::String)
}

/// `Schema.fromJsonString(AuthClientMetadata)`, decoded and encoded again: known keys only.
fn client_json(stored: &str) -> Option<Value> {
    let decoded: Value = serde_json::from_str(stored).ok()?;
    let decoded = decoded.as_object()?;
    let mut client = Map::new();
    for key in [
        "label",
        "ipAddress",
        "userAgent",
        "deviceType",
        "os",
        "browser",
    ] {
        match (key, decoded.get(key)) {
            ("deviceType", Some(Value::String(v))) => {
                client.insert(key.into(), device_type(v)?);
            }
            ("deviceType", _) => return None,
            (_, Some(Value::String(v))) => {
                client.insert(key.into(), nonblank(v)?);
            }
            (_, Some(_)) => return None,
            (_, None) => {}
        }
    }
    Some(Value::Object(client))
}

/// contracts/auth.ts connectDeviceVerificationCode.
fn verification_code(thumbprint: &str) -> String {
    const BASE64URL: &str = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    const PAIRING: &[u8] = b"23456789ABCDEFGHJKLMNPQRSTUVWXYZ";
    // `slice(0, 8)` counts UTF-16 units; a thumbprint is base64url, so units are chars.
    let code: String = thumbprint
        .chars()
        .take(8)
        .map(|c| {
            let value = BASE64URL.find(c).unwrap_or(0);
            PAIRING[value % PAIRING.len()] as char
        })
        .collect();
    let split = code.len().min(4);
    format!("{}-{}", &code[..split], &code[split..])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verification_code_matches_contracts() {
        // connectDeviceVerificationCode("AbCd-_xyz") in Node.
        assert_eq!(verification_code("AbCd-_xyz"), "2V4X-YZKL");
        assert_eq!(verification_code(""), "-");
    }

    #[test]
    fn socket_events_name_the_session_whatever_changed() {
        let session = json!({ "sessionId": "a", "connected": true });
        let view = View {
            sessions: vec![("a".into(), session.clone())],
            ..View::default()
        };
        let home = Path::new("missing");
        let up = diff(home, &view, &view, &Trigger::Socket("a".into()));
        assert_eq!(up, vec![("clientUpserted", session)]);
        let gone = diff(home, &view, &View::default(), &Trigger::Socket("a".into()));
        assert_eq!(gone, vec![("clientRemoved", json!({ "sessionId": "a" }))]);
        assert!(diff(home, &view, &view, &Trigger::Write).is_empty());
    }
}
