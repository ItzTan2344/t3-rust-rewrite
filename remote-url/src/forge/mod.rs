//! Each built-in source control host's remote rules, from its `definition.ts`.

pub mod azure_devops;
pub mod bitbucket;
pub mod cursor_origin;
pub mod forgejo;
pub mod gitcafe;
pub mod github;
pub mod gitlab;
pub mod tanstack_source;

/// `SourceControlProviderInfo`.
pub struct Provider {
    pub kind: &'static str,
    pub name: String,
    pub base_url: String,
}

pub(crate) fn dotted_label(hostname: &str, label: &str) -> bool {
    hostname.split('.').any(|part| part == label)
}
