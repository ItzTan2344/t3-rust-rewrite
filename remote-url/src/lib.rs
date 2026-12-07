//! Git remote URL helpers shared by the remote-identity ports (gitremote-rs, cloneurl-rs, sourcecontrolurl-rs).

#![forbid(unsafe_code)]

pub mod clone;
pub mod forge;
pub mod git;
pub mod host;
pub mod registry;
pub mod resolver;
pub mod scp;
