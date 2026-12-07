//! WebSocket (and any other `Upgrade`) requests: tunnel raw bytes to the original.
//! reqwest cannot carry an upgraded connection, so this speaks HTTP/1.1 to it directly.

use std::io::Write;

use axum::body::Body;
use axum::extract::Request;
use axum::http::{HeaderName, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const MAX_HEAD: usize = 64 * 1024;

pub fn is_upgrade(req: &Request) -> bool {
    req.headers().contains_key(header::UPGRADE)
}

/// `base` is the original's `http://host:port`.
pub async fn tunnel(base: &str, mut req: Request) -> Response {
    let Some(addr) = base.strip_prefix("http://") else {
        return bad_gateway("original is not plain http");
    };
    let Ok(mut upstream) = TcpStream::connect(addr).await else {
        return bad_gateway("original refused the connection");
    };
    let target = req
        .uri()
        .path_and_query()
        .map_or("/", |p| p.as_str())
        .to_string();
    let mut head = Vec::new();
    let _ = write!(
        head,
        "{} {target} HTTP/1.1\r\nhost: {addr}\r\n",
        req.method()
    );
    for (name, value) in req.headers() {
        if name != header::HOST {
            head.extend_from_slice(name.as_str().as_bytes());
            head.extend_from_slice(b": ");
            head.extend_from_slice(value.as_bytes());
            head.extend_from_slice(b"\r\n");
        }
    }
    head.extend_from_slice(b"\r\n");
    if upstream.write_all(&head).await.is_err() {
        return bad_gateway("could not send the request to the original");
    }

    // Read the original's response head; bytes after it already belong to the upgraded stream.
    let mut buf = Vec::new();
    let end = loop {
        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break i + 4;
        }
        if buf.len() > MAX_HEAD {
            return bad_gateway("original's response head too large");
        }
        let mut chunk = [0u8; 4096];
        match upstream.read(&mut chunk).await {
            Ok(0) | Err(_) => return bad_gateway("original closed before answering"),
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
        }
    };
    let rest = buf.split_off(end);
    let mut headers = [httparse::EMPTY_HEADER; 64];
    let mut parsed = httparse::Response::new(&mut headers);
    if !matches!(parsed.parse(&buf), Ok(httparse::Status::Complete(_))) {
        return bad_gateway("original sent an unreadable response head");
    }
    let status =
        StatusCode::from_u16(parsed.code.unwrap_or(502)).unwrap_or(StatusCode::BAD_GATEWAY);
    let mut response = Response::builder().status(status);
    for h in parsed.headers.iter() {
        if let (Ok(n), Ok(v)) = (
            HeaderName::from_bytes(h.name.as_bytes()),
            HeaderValue::from_bytes(h.value),
        ) {
            response = response.header(n, v);
        }
    }

    if status != StatusCode::SWITCHING_PROTOCOLS {
        // Refused upgrade: pass the answer through, body included, until the original closes.
        // Read exactly Content-Length when given: the original may keep the connection open.
        let length = parsed
            .headers
            .iter()
            .find(|h| h.name.eq_ignore_ascii_case("content-length"))
            .and_then(|h| {
                std::str::from_utf8(h.value)
                    .ok()?
                    .trim()
                    .parse::<usize>()
                    .ok()
            });
        let mut body = rest;
        match length {
            Some(n) if body.len() < n => {
                let mut more = vec![0u8; n - body.len()];
                if upstream.read_exact(&mut more).await.is_ok() {
                    body.extend_from_slice(&more);
                }
            }
            Some(n) => body.truncate(n),
            // shortcut: no Content-Length (chunked) reads until close; parse chunks if the original ever sends one.
            None => {
                let _ = upstream.read_to_end(&mut body).await;
            }
        }
        return response
            .body(Body::from(body))
            .unwrap_or_else(|_| bad_gateway("bad response"));
    }

    let on_upgrade = hyper::upgrade::on(&mut req);
    tokio::spawn(async move {
        let Ok(client) = on_upgrade.await else { return };
        let mut client = TokioIo::new(client);
        if !rest.is_empty() && client.write_all(&rest).await.is_err() {
            return;
        }
        let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
    });
    response
        .body(Body::empty())
        .unwrap_or_else(|_| bad_gateway("bad response"))
}

fn bad_gateway(why: &'static str) -> Response {
    (StatusCode::BAD_GATEWAY, format!("front door: {why}")).into_response()
}
