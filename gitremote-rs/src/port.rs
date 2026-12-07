//! The Rust port of the source file named in `rust-anything.json`; the logic lives in `remote-url` so other ports can link it.

#![forbid(unsafe_code)]

pub use remote_url::git::*;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_common_remotes() {
        assert_eq!(
            normalize("git@github.com:Owner/Repo.git"),
            "github.com/owner/repo"
        );
        assert_eq!(
            normalize("https://github.com/owner/repo/"),
            "github.com/owner/repo"
        );
        assert_eq!(
            normalize("persistent-https::https://github.com/o/r"),
            "persistent-https::github.com/o/r"
        );
        assert_eq!(canonical_path("a%20(b)"), canonical_path("a%20%28b%29"));
        assert_eq!(canonical_path("%E0%A4%A"), "%e0%a4%a");
    }
}
