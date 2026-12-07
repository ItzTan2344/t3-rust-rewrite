//! The Rust port of the source file named in `rust-anything.json`; the logic lives in `remote-url` so other ports can link it.

#![forbid(unsafe_code)]

pub use remote_url::scp::*;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_scp_hosts() {
        assert_eq!(userless_host("host:a/b").as_deref(), Some("host"));
        assert_eq!(userless_host("h::path"), None);
        assert_eq!(userless_host("C:/x"), None);
        assert!(is_ssh_remote_url("git@github.com:o/r".into()).unwrap());
    }
}
