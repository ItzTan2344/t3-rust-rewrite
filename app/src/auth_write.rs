//! Auth write routes Rust owns (ADR-025 slice 2): `POST /api/auth/pairing-links/revoke` and
//! `POST /api/auth/clients/revoke`. Ported from http.ts (revokePairingLink, revokeClient),
//! EnvironmentAuth.revokePairingLink / revokeClientSession, PairingGrantStore.revoke and
//! SessionStore.revoke.
//!
//! Rust answers the success path for a browser session cookie with `access:write` and a body that
//! decodes plainly. Errors (bad payloads, missing scope, revoking oneself), other credentials, and
//! sessions bound to a T3 Connect device key (dropped, ADR-015) stay the original's. After a write,
//! Rust publishes the change to its auth streams and closes the revoked session's sockets, as the
//! original's change PubSub and `awaitInvalidation` would.

use std::path::Path;

use axum::body::{Body, Bytes};
use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::http::{Method, header, request::Parts};
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};

use crate::auth::{Credential, credential, iso_millis, json, state_dir};
use crate::auth_access::{HUB, Trigger};
use crate::original::{self, Original};

const ACCESS_WRITE: &str = "access:write";

pub async fn revoke_pairing_link(State(original): State<Original>, req: Request) -> Response {
    let (parts, body) = req.into_parts();
    let Some(body) = read_body(body).await else {
        return original::proxy(State(original), Request::from_parts(parts, Body::empty())).await;
    };
    let Some(id) = accepted(&original, &parts, &body, "id").await else {
        return fall_back(original, parts, body).await;
    };
    let home = original.home.clone();
    let revoked = tokio::task::spawn_blocking(move || {
        let revoked = revoke_link(&home, &id)?;
        if revoked {
            HUB.publish(&home, Trigger::Write);
        }
        Some(revoked)
    })
    .await
    .ok()
    .flatten();
    match revoked {
        Some(revoked) => json(&json!({ "revoked": revoked }), false),
        // shortcut: a failed write is the original's 500 with a trace id; Rust sends a bare 500.
        None => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

pub async fn revoke_client(State(original): State<Original>, req: Request) -> Response {
    let (parts, body) = req.into_parts();
    let Some(body) = read_body(body).await else {
        return original::proxy(State(original), Request::from_parts(parts, Body::empty())).await;
    };
    let Some(Credential::Session(session)) = credential(&original, &parts.headers).await else {
        return fall_back(original, parts, body).await;
    };
    let Some(target) = accepted(&original, &parts, &body, "sessionId").await else {
        return fall_back(original, parts, body).await;
    };
    // Revoking the caller's own session is a 403 the original writes.
    if target == session.sid {
        return fall_back(original, parts, body).await;
    }
    let home = original.home.clone();
    let current = session.sid.clone();
    let outcome =
        tokio::task::spawn_blocking(move || revoke_session_unless_device(&home, &current, &target))
            .await
            .ok()
            .flatten();
    match outcome {
        Some(Some(revoked)) => json(&json!({ "revoked": revoked }), false),
        // A T3 Connect device key: the original revokes the device and its sessions.
        Some(None) => fall_back(original, parts, body).await,
        None => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

async fn read_body(body: Body) -> Option<Bytes> {
    axum::body::to_bytes(body, 64 * 1024).await.ok()
}

async fn fall_back(original: Original, parts: Parts, body: Bytes) -> Response {
    original::proxy(
        State(original),
        Request::from_parts(parts, Body::from(body)),
    )
    .await
}

/// The one payload field, when the original would take this request down its success path's
/// decode: POST, a cookie session with `access:write`, `application/json`, an object holding only
/// `field` as a string that is not blank (TrimmedNonEmptyString, trimmed).
async fn accepted(original: &Original, parts: &Parts, body: &[u8], field: &str) -> Option<String> {
    if parts.method != Method::POST {
        return None;
    }
    let Credential::Session(session) = credential(original, &parts.headers).await? else {
        return None;
    };
    if !session.scopes.iter().any(|s| s == ACCESS_WRITE) {
        return None;
    }
    if parts.headers.get(header::CONTENT_TYPE)?.to_str().ok()? != "application/json" {
        return None;
    }
    let payload: Value = serde_json::from_slice(body).ok()?;
    let fields = payload.as_object()?;
    if fields.len() != 1 {
        return None;
    }
    let value = codec_rs::js::js_trim(fields.get(field)?.as_str()?);
    (!value.is_empty()).then(|| value.to_string())
}

fn write_db(home: &Path) -> Option<rusqlite::Connection> {
    let db = rusqlite::Connection::open_with_flags(
        state_dir(home).join("statev2.sqlite"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .ok()?;
    db.busy_timeout(std::time::Duration::from_secs(5)).ok()?;
    Some(db)
}

fn now() -> Option<String> {
    iso_millis(chrono::Utc::now().timestamp_millis())
}

/// AuthPairingLinkRepository.revoke: a waiting approval request counts as denied; an approved one
/// is left alone.
fn revoke_link(home: &Path, id: &str) -> Option<bool> {
    let db = write_db(home)?;
    let revoked = db
        .query_row(
            "UPDATE auth_pairing_links
             SET revoked_at = ?1,
               connect_denied = requires_connect_approval
             WHERE id = ?2
               AND revoked_at IS NULL
               AND consumed_at IS NULL
               AND NOT (
                 requires_connect_approval = 1
                 AND proof_key_thumbprint IN (SELECT proof_key_thumbprint FROM auth_connect_devices)
               )
             RETURNING id",
            [now()?.as_str(), id],
            |_| Ok(()),
        )
        .map(|()| true)
        .or_else(|e| match e {
            rusqlite::Error::QueryReturnedNoRows => Ok(false),
            e => Err(e),
        })
        .ok()?;
    Some(revoked)
}

/// EnvironmentAuth.revokeClientSession past its self check: `Some(None)` when the target is bound
/// to a device key the caller does not share (EnvironmentAuth.revokeClient revokes the device).
fn revoke_session_unless_device(home: &Path, current: &str, target: &str) -> Option<Option<bool>> {
    let db = write_db(home)?;
    let key_of = |sid: &str| -> Option<Option<String>> {
        db.query_row(
            "SELECT proof_key_thumbprint FROM auth_sessions
             WHERE session_id = ?1 AND proof_key_thumbprint IS NOT NULL",
            [sid],
            |row| row.get::<_, String>(0),
        )
        .map(Some)
        .or_else(|e| match e {
            rusqlite::Error::QueryReturnedNoRows => Ok(None),
            e => Err(e),
        })
        .ok()
    };
    if let Some(key) = key_of(target)?
        && key_of(current)?.as_deref() != Some(key.as_str())
    {
        return Some(None);
    }
    // SessionStore.revoke.
    let revoked = db
        .query_row(
            "UPDATE auth_sessions SET revoked_at = ?1
             WHERE session_id = ?2 AND revoked_at IS NULL
             RETURNING session_id",
            [now()?.as_str(), target],
            |_| Ok(()),
        )
        .map(|()| true)
        .or_else(|e| match e {
            rusqlite::Error::QueryReturnedNoRows => Ok(false),
            e => Err(e),
        })
        .ok()?;
    drop(db);
    if revoked {
        HUB.revoked(home, target);
    }
    Some(Some(revoked))
}
