//! The Rust port of the source file named in `rust-anything.json`; the logic lives in `remote-url` so other ports can link it.

#![forbid(unsafe_code)]

pub use remote_url::clone::*;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn drops_logins() {
        assert_eq!(strip("https://u:p@h/a?q#f"), "https://h/a#f");
        assert_eq!(strip("ssh://u:p@h/a?q"), "ssh://u@h/a?q");
        assert_eq!(strip("x::https://u@h/a"), "x::https://h/a");
    }
}
