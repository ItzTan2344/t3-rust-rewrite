//! The Rust port of `packages/shared/src/desktopBootstrapTokenEntry.ts`.
//!
//! Replace each `unimplemented!` with the port of the source function. Return `Err` where
//! the source throws or raises: the caller gets an error there too. After changing a
//! signature, run `rust-anything refresh` to regenerate the bindings. `rust-anything diff` checks
//! behavior against what the source recorded.

#![forbid(unsafe_code)]

use codec_rs::js::js_number_string;
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;

const WINDOW_MS: f64 = 12.0 * 60.0 * 60.0 * 1000.0;

/// HMAC-SHA256 of `t3-desktop-bootstrap:<window>`, the window printed as JS prints a number.
fn derive(secret: &str, window: f64) -> Result<String, String> {
    if secret.is_empty() {
        return Err("Mac.key: An HMAC key cannot be empty".into());
    }
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).map_err(|e| e.to_string())?;
    mac.update(format!("t3-desktop-bootstrap:{}", js_number_string(window)).as_bytes());
    Ok(mac
        .finalize()
        .into_bytes()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect())
}

/// Port of `desktopBootstrapTokenWindowMs`.
pub fn desktop_bootstrap_token_window_ms() -> Result<f64, String> {
    Ok(WINDOW_MS)
}

/// Port of `currentDesktopBootstrapToken`.
pub fn current_desktop_bootstrap_token(secret: String, now_ms: f64) -> Result<String, String> {
    derive(&secret, (now_ms / WINDOW_MS).floor())
}

/// Port of `isValidDesktopBootstrapToken`: the previous, current and next window.
pub fn is_valid_desktop_bootstrap_token(
    secret: String,
    token: String,
    now_ms: f64,
) -> Result<bool, String> {
    let current = (now_ms / WINDOW_MS).floor();
    for window in [current - 1.0, current, current + 1.0] {
        if derive(&secret, window)? == token {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_neighbouring_windows_only() {
        let w = WINDOW_MS;
        let token = current_desktop_bootstrap_token("s".into(), 10.0 * w + 1.0).unwrap();
        let ok = |at: f64| is_valid_desktop_bootstrap_token("s".into(), token.clone(), at);
        assert_eq!(ok(11.0 * w), Ok(true));
        assert_eq!(ok(12.0 * w), Ok(false));
        assert!(current_desktop_bootstrap_token(String::new(), 0.0).is_err());
    }
}
