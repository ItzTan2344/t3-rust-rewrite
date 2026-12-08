//! Auth routes, read path (ADR-017): `GET /api/auth/session` and `POST /api/auth/websocket-ticket`
//! (and `/rpc`, `/media`). Ported from `apps/server/src/auth/` (EnvironmentAuth.getSessionState,
//! issueWebSocketTicket, SessionStore.verify, issueWebSocketToken).
//!
//! Rust answers no credential and a valid browser session cookie. Everything else goes to the
//! original unchanged: Authorization or Origin headers (bearer, DPoP, origin checks), tokens that
//! do not verify, expired or revoked sessions, MCP and T3 Connect subjects, DPoP-bound or peer-link
//! claims. Each of those moves when its write path is ported.

use std::path::{Path, PathBuf};

use axum::Router;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, header};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::original::{self, Original};

const SIGNING_SECRET_NAME: &str = "server-signing-key";
const WEBSOCKET_TOKEN_TTL_MS: i64 = 5 * 60 * 1000;
const MCP_CLIENT_SUBJECT: &str = "mcp-client";
const CLOUD_CONNECT_SUBJECT: &str = "cloud-connect";
const SESSION_METHODS: [&str; 3] = [
    "browser-session-cookie",
    "bearer-access-token",
    "dpop-access-token",
];
/// contracts/auth.ts AuthEnvironmentScope.
pub(crate) const SCOPES: [&str; 18] = [
    "orchestration:read",
    "orchestration:operate",
    "settings:write",
    "providers:manage",
    "environment:maintain",
    "preview:operate",
    "diagnostics:read",
    "terminal:read",
    "terminal:operate",
    "filesystem:read",
    "filesystem:write",
    "review:write",
    "source-control:write",
    "access:read",
    "access:write",
    "relay:read",
    "relay:write",
    "relay:configure",
];
/// contracts/auth.ts legacyScopes: the `scopes` old clients understand.
pub(crate) const LEGACY_SCOPES: [&str; 8] = [
    "orchestration:read",
    "orchestration:operate",
    "terminal:operate",
    "review:write",
    "access:read",
    "access:write",
    "relay:read",
    "relay:write",
];

pub fn router() -> Router<Original> {
    Router::new()
        .route("/api/auth/session", any(session))
        .route("/api/auth/websocket-ticket", any(ticket))
        .route("/api/auth/websocket-ticket/{use}", any(ticket))
        .route(
            "/api/auth/pairing-links/revoke",
            any(crate::auth_write::revoke_pairing_link),
        )
        .route(
            "/api/auth/clients/revoke",
            any(crate::auth_write::revoke_client),
        )
        .route(
            "/api/auth/clients/revoke-others",
            any(crate::auth_write::revoke_others),
        )
        .route(
            "/api/auth/browser-session",
            any(crate::auth_write::issue_session),
        )
        .route("/oauth/token", any(crate::auth_write::issue_session))
}

/// What the original would answer for this request's credential, when Rust can tell.
pub(crate) enum Credential {
    None,
    Session(Verified),
}

pub(crate) struct Verified {
    pub(crate) sid: String,
    method: String,
    pub(crate) scopes: Vec<String>,
    exp: i64,
}

#[derive(Deserialize)]
struct SessionClaims {
    v: u8,
    kind: String,
    sid: String,
    sub: String,
    scopes: Vec<String>,
    method: String,
    jkt: Option<serde_json::Value>,
    rtc: Option<serde_json::Value>,
    plk: Option<serde_json::Value>,
    rnw: Option<serde_json::Value>,
    #[expect(
        dead_code,
        reason = "decoded so a non-number fails like the original's schema"
    )]
    iat: f64,
    exp: f64,
}

#[derive(Serialize)]
struct WebSocketClaims<'a> {
    v: u8,
    kind: &'static str,
    sid: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    aud: Option<&'a str>,
    iat: i64,
    exp: i64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Descriptor<'a> {
    policy: &'static str,
    bootstrap_methods: [&'static str; 1],
    session_methods: [&'static str; 3],
    session_cookie_name: &'a str,
    server_update_scope: &'static str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SessionState<'a> {
    authenticated: bool,
    auth: Descriptor<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    scopes: Option<Vec<&'a str>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    permissions: Option<&'a [String]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_method: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    expires_at: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct TicketResult {
    ticket: String,
    expires_at: String,
}

async fn session(State(original): State<Original>, req: Request) -> Response {
    if req.method() != Method::GET {
        return original::proxy(State(original), req).await;
    }
    let Some(credential) = credential(&original, req.headers()).await else {
        return original::proxy(State(original), req).await;
    };
    let name = cookie_name(&original);
    let auth = descriptor(&original, &name);
    let state = match &credential {
        Credential::None => SessionState {
            authenticated: false,
            auth,
            scopes: None,
            permissions: None,
            session_method: None,
            session_id: None,
            expires_at: None,
        },
        Credential::Session(session) => {
            let Some(expires_at) = iso_millis(session.exp) else {
                return original::proxy(State(original), req).await;
            };
            SessionState {
                authenticated: true,
                auth,
                scopes: Some(
                    session
                        .scopes
                        .iter()
                        .map(String::as_str)
                        .filter(|s| LEGACY_SCOPES.contains(s))
                        .collect(),
                ),
                permissions: Some(&session.scopes),
                session_method: Some(&session.method),
                session_id: Some(&session.sid),
                expires_at: Some(expires_at),
            }
        }
    };
    json(&state, false)
}

async fn ticket(State(original): State<Original>, req: Request) -> Response {
    let audience = match req.uri().path().strip_prefix("/api/auth/websocket-ticket") {
        Some("") => None,
        Some("/rpc") => Some("rpc"),
        Some("/media") => Some("media"),
        _ => return original::proxy(State(original), req).await,
    };
    if req.method() != Method::POST {
        return original::proxy(State(original), req).await;
    }
    // No credential is a 401 with a trace id: the original's to answer until errors are ported.
    let Some(Credential::Session(session)) = credential(&original, req.headers()).await else {
        return original::proxy(State(original), req).await;
    };
    let Some(signer) = signer(&original.home) else {
        return original::proxy(State(original), req).await;
    };
    let iat = chrono::Utc::now().timestamp_millis();
    let exp = iat + WEBSOCKET_TOKEN_TTL_MS;
    let claims = WebSocketClaims {
        v: 1,
        kind: "websocket",
        sid: &session.sid,
        aud: audience,
        iat,
        exp,
    };
    let (Ok(payload), Some(expires_at)) = (serde_json::to_vec(&claims), iso_millis(exp)) else {
        return original::proxy(State(original), req).await;
    };
    let payload = URL_SAFE_NO_PAD.encode(payload);
    let signature = URL_SAFE_NO_PAD.encode(
        signer
            .chain_update(payload.as_bytes())
            .finalize()
            .into_bytes(),
    );
    json(
        &TicketResult {
            ticket: format!("{payload}.{signature}"),
            expires_at,
        },
        true,
    )
}

pub(crate) fn json(body: &impl Serialize, no_store: bool) -> Response {
    let Ok(body) = serde_json::to_string(body) else {
        return axum::http::StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let mut response = body.into_response();
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    headers.insert(header::VARY, HeaderValue::from_static("Accept-Encoding"));
    if no_store {
        // http.ts appendCredentialResponseHeaders.
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        headers.insert(header::PRAGMA, HeaderValue::from_static("no-cache"));
    }
    response
}

/// `Date.prototype.toISOString` of an epoch-millisecond time, for years it writes with 4 digits.
pub(crate) fn iso_millis(ms: i64) -> Option<String> {
    let time = chrono::DateTime::from_timestamp_millis(ms)?;
    (0..=9999)
        .contains(&chrono::Datelike::year(&time))
        .then(|| time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
}

/// The session cookie name clients see: utils.ts resolveSessionCookieName for a loopback host.
pub(crate) fn cookie_name(original: &Original) -> String {
    let port = original.front_port;
    if original.desktop {
        return format!("t3_session_{port}");
    }
    let hash = Sha256::digest(state_dir(&original.home).to_string_lossy().as_bytes());
    let hex: String = hash.iter().map(|b| format!("{b:02x}")).collect();
    format!("t3_session_{port}_{}", &hex[..12])
}

/// EnvironmentAuthPolicy.getDescriptor for a loopback host (the front door listens on loopback only).
fn descriptor<'a>(original: &Original, cookie_name: &'a str) -> Descriptor<'a> {
    let (policy, bootstrap) = if original.desktop {
        ("desktop-managed-local", "desktop-bootstrap")
    } else {
        ("loopback-browser", "one-time-token")
    };
    Descriptor {
        policy,
        bootstrap_methods: [bootstrap],
        session_methods: SESSION_METHODS,
        session_cookie_name: cookie_name,
        server_update_scope: "environment:maintain",
    }
}

pub(crate) fn state_dir(home: &Path) -> PathBuf {
    home.join("userdata")
}

fn signer(home: &Path) -> Option<Hmac<Sha256>> {
    let secret = std::fs::read(
        state_dir(home)
            .join("secrets")
            .join(format!("{SIGNING_SECRET_NAME}.bin")),
    )
    .ok()?;
    (!secret.is_empty()).then_some(())?;
    Hmac::<Sha256>::new_from_slice(&secret).ok()
}

/// EnvironmentAuth.resolveRequestCredential and authenticateToken, for the requests Rust answers
/// the same way. `None`: let the original answer.
pub(crate) async fn credential(original: &Original, headers: &HeaderMap) -> Option<Credential> {
    if headers.contains_key(header::AUTHORIZATION) || headers.contains_key(header::ORIGIN) {
        return None;
    }
    let name = cookie_name(original);
    let mut found = None;
    for value in headers.get_all(header::COOKIE) {
        for pair in value.to_str().ok()?.split(';') {
            let Some((key, value)) = pair.trim().split_once('=') else {
                continue;
            };
            if key.trim() == name {
                // Two cookies of this name, or a value the cookie parser decodes: the original's.
                if found.is_some() || value.is_empty() || value.contains(['%', '"']) {
                    return None;
                }
                found = Some(value.trim().to_string());
            }
        }
    }
    let Some(token) = found else {
        return Some(Credential::None);
    };
    let home = original.home.clone();
    tokio::task::spawn_blocking(move || verify(&home, &token))
        .await
        .ok()
        .flatten()
        .map(Credential::Session)
}

/// The session behind a `/ws` upgrade the original has already accepted
/// (EnvironmentAuth.authenticateWebSocketUpgrade, ticket path): its id and scopes. `None`: the
/// socket was not opened with a ticket Rust reads (cookie, bearer, DPoP, encoded query), so its
/// RPCs stay the original's.
pub fn ws_ticket_session(home: &Path, query: Option<&str>) -> Option<(String, Vec<String>)> {
    let claims = signed_claims(home, last_ws_ticket(query?)?)?;
    if claims["kind"] != "websocket" || claims.get("jkt").is_some() {
        return None;
    }
    let sid = claims["sid"].as_str()?;
    let (scopes, revoked): (String, Option<String>) = read_db(home)?
        .query_row(
            "SELECT scopes, revoked_at FROM auth_sessions WHERE session_id = ?1",
            [sid],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .ok()?;
    if revoked.is_some() {
        return None;
    }
    let scopes: Vec<String> = serde_json::from_str(&scopes).ok()?;
    scopes
        .iter()
        .all(|s| SCOPES.contains(&s.as_str()))
        .then(|| (sid.to_string(), scopes))
}

/// The session id of a `/ws` socket the original has already accepted, so its checks (expiry,
/// revocation, DPoP proof, origin) are done: the ticket's, else the token selectRequestCredential
/// picks (cookie, bearer, DPoP). `None`: a credential Rust does not read (encoded values, the
/// legacy or dev cookie).
pub fn socket_session_id(
    home: &Path,
    query: Option<&str>,
    headers: &HeaderMap,
    cookie: &str,
) -> Option<String> {
    if let Some(ticket) = query.and_then(last_ws_ticket) {
        let claims = signed_claims(home, ticket)?;
        return (claims["kind"] == "websocket")
            .then(|| claims["sid"].as_str().map(str::to_string))?;
    }
    let from_cookie = headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(';'))
        .filter_map(|pair| pair.trim().split_once('='))
        .find(|(key, value)| key.trim() == cookie && !value.trim().is_empty())
        .map(|(_, value)| value.trim());
    let from_header = || {
        let value = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
        let (scheme, token) = value.trim().split_once(' ')?;
        ["bearer", "dpop"]
            .contains(&scheme.to_ascii_lowercase().as_str())
            .then(|| token.trim())
    };
    let token = from_cookie.or_else(from_header)?;
    if token.contains(['%', '"']) {
        return None;
    }
    let claims = signed_claims(home, token)?;
    (claims["kind"] == "session").then(|| claims["sid"].as_str().map(str::to_string))?
}

/// URLSearchParams: the last `wsTicket` wins; encoded and blank values are left to the original.
fn last_ws_ticket(query: &str) -> Option<&str> {
    let ticket = query
        .split('&')
        .filter_map(|pair| pair.strip_prefix("wsTicket="))
        .next_back()?;
    (!ticket.trim().is_empty() && !ticket.contains(['%', '+'])).then_some(ticket)
}

/// The claims of a token this server signed; `None` when the signature does not verify.
fn signed_claims(home: &Path, token: &str) -> Option<serde_json::Value> {
    let (payload, signature) = token.split_once('.')?;
    signer(home)?
        .chain_update(payload.as_bytes())
        .verify_slice(&URL_SAFE_NO_PAD.decode(signature).ok()?)
        .ok()?;
    serde_json::from_slice(&URL_SAFE_NO_PAD.decode(payload).ok()?).ok()
}

pub(crate) fn read_db(home: &Path) -> Option<rusqlite::Connection> {
    let db = rusqlite::Connection::open_with_flags(
        state_dir(home).join("statev2.sqlite"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .ok()?;
    db.busy_timeout(std::time::Duration::from_secs(5)).ok()?;
    Some(db)
}

/// SessionStore.verify for a token that verifies and a session that is live; `None` otherwise.
fn verify(home: &Path, token: &str) -> Option<Verified> {
    let mut parts = token.split('.');
    let (payload, signature) = (parts.next()?, parts.next()?);
    if parts.next().is_some() {
        return None;
    }
    let signature = URL_SAFE_NO_PAD.decode(signature).ok()?;
    signer(home)?
        .chain_update(payload.as_bytes())
        .verify_slice(&signature)
        .ok()?;
    let claims: SessionClaims =
        serde_json::from_slice(&URL_SAFE_NO_PAD.decode(payload).ok()?).ok()?;
    let valid = matches!(claims.v, 1 | 2)
        && claims.kind == "session"
        && !claims.sid.is_empty()
        && claims.sid.trim() == claims.sid
        && claims.scopes.iter().all(|s| SCOPES.contains(&s.as_str()))
        && SESSION_METHODS.contains(&claims.method.as_str())
        && claims.jkt.is_none()
        && claims.rtc.is_none()
        && claims.plk.is_none()
        && claims.rnw.as_ref().is_none_or(|r| r.as_u64() == Some(1))
        && claims.sub != MCP_CLIENT_SUBJECT
        && claims.sub != CLOUD_CONNECT_SUBJECT
        && claims.exp.is_finite()
        && claims.exp.fract() == 0.0;
    if !valid {
        return None;
    }
    #[expect(
        clippy::cast_possible_truncation,
        reason = "finite and whole, checked above"
    )]
    let exp = claims.exp as i64;
    if exp <= chrono::Utc::now().timestamp_millis() {
        return None;
    }
    // shortcut: a connection per request, read only; keep one open once the write path is Rust.
    let db = rusqlite::Connection::open_with_flags(
        state_dir(home).join("statev2.sqlite"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .ok()?;
    db.busy_timeout(std::time::Duration::from_secs(5)).ok()?;
    let (scopes, revoked): (String, Option<String>) = db
        .query_row(
            "SELECT scopes, revoked_at FROM auth_sessions WHERE session_id = ?1",
            [&claims.sid],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .ok()?;
    if revoked.is_some() {
        return None;
    }
    let scopes: Vec<String> = serde_json::from_str(&scopes).ok()?;
    if !scopes.iter().all(|s| SCOPES.contains(&s.as_str())) {
        return None;
    }
    Some(Verified {
        sid: claims.sid,
        method: claims.method,
        scopes,
        exp,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn iso_millis_matches_to_iso_string() {
        assert_eq!(
            iso_millis(1_799_214_921_794).as_deref(),
            Some("2027-01-06T05:55:21.794Z")
        );
        assert_eq!(iso_millis(0).as_deref(), Some("1970-01-01T00:00:00.000Z"));
        assert_eq!(iso_millis(253_402_300_800_000), None); // year 10000
    }

    #[test]
    fn verify_accepts_only_signed_live_sessions() {
        let home = std::env::temp_dir().join(format!("t3-auth-test-{}", std::process::id()));
        let secrets = state_dir(&home).join("secrets");
        std::fs::create_dir_all(&secrets).unwrap();
        std::fs::write(secrets.join("server-signing-key.bin"), [7u8; 32]).unwrap();
        let db = rusqlite::Connection::open(state_dir(&home).join("statev2.sqlite")).unwrap();
        db.execute_batch(
            "CREATE TABLE auth_sessions (session_id TEXT PRIMARY KEY, scopes TEXT, revoked_at TEXT);
             INSERT INTO auth_sessions VALUES ('live', '[\"orchestration:read\",\"settings:write\"]', NULL);
             INSERT INTO auth_sessions VALUES ('gone', '[]', '2026-01-01T00:00:00.000Z');",
        )
        .unwrap();
        drop(db);
        let sign = |claims: &str| {
            let payload = URL_SAFE_NO_PAD.encode(claims);
            let sig = signer(&home)
                .unwrap()
                .chain_update(payload.as_bytes())
                .finalize()
                .into_bytes();
            format!("{payload}.{}", URL_SAFE_NO_PAD.encode(sig))
        };
        let claims = |sid: &str, exp: i64| {
            format!(
                r#"{{"v":1,"kind":"session","sid":"{sid}","sub":"browser","scopes":[],"method":"browser-session-cookie","iat":1,"exp":{exp}}}"#
            )
        };
        let later = chrono::Utc::now().timestamp_millis() + 60_000;
        let ok = verify(&home, &sign(&claims("live", later))).unwrap();
        assert_eq!(ok.scopes, ["orchestration:read", "settings:write"]); // from the row, not the token
        assert_eq!(ok.exp, later);
        assert!(verify(&home, &sign(&claims("gone", later))).is_none()); // revoked
        assert!(verify(&home, &sign(&claims("missing", later))).is_none());
        assert!(verify(&home, &sign(&claims("live", 1))).is_none()); // expired
        let forged = sign(&claims("live", later)).replace('.', "x.");
        assert!(verify(&home, &forged).is_none());
        let bound = claims("live", later).replace(r#""iat""#, r#""jkt":"k","iat""#);
        assert!(verify(&home, &sign(&bound)).is_none()); // DPoP-bound: the original's

        let ws = |sid: &str| {
            sign(&format!(
                r#"{{"v":1,"kind":"websocket","sid":"{sid}","iat":1,"exp":2}}"#
            ))
        };
        let query = format!("orchestrationProtocol=2&wsTicket=x&wsTicket={}", ws("live"));
        let (sid, scopes) = ws_ticket_session(&home, Some(&query)).unwrap();
        assert_eq!(
            (sid.as_str(), &scopes[..]),
            (
                "live",
                &[
                    "orchestration:read".to_string(),
                    "settings:write".to_string()
                ][..]
            )
        );
        let none = HeaderMap::new();
        assert_eq!(
            socket_session_id(&home, Some(&query), &none, "c").as_deref(),
            Some("live")
        );
        let mut cookie = HeaderMap::new();
        cookie.insert(
            header::COOKIE,
            format!("a=1; c={}", sign(&claims("gone", 1)))
                .parse()
                .unwrap(),
        );
        // The original accepted the socket, so only the signature is read.
        assert_eq!(
            socket_session_id(&home, None, &cookie, "c").as_deref(),
            Some("gone")
        );
        assert!(socket_session_id(&home, None, &cookie, "other").is_none());
        let mut bearer = HeaderMap::new();
        bearer.insert(
            header::AUTHORIZATION,
            format!("Bearer {}", sign(&claims("live", 1)))
                .parse()
                .unwrap(),
        );
        assert_eq!(
            socket_session_id(&home, None, &bearer, "c").as_deref(),
            Some("live")
        );
        assert!(
            socket_session_id(
                &home,
                Some(&format!("wsTicket={}", sign(&claims("live", 1)))),
                &none,
                "c"
            )
            .is_none()
        );
        assert!(ws_ticket_session(&home, Some(&format!("wsTicket={}", ws("gone")))).is_none());
        assert!(
            ws_ticket_session(
                &home,
                Some(&format!("wsTicket={}", sign(&claims("live", later))))
            )
            .is_none()
        ); // a session token is not a ticket
        assert!(ws_ticket_session(&home, Some("wsTicket=")).is_none());
        assert!(ws_ticket_session(&home, None).is_none());
        let _ = std::fs::remove_dir_all(&home);
    }
}
