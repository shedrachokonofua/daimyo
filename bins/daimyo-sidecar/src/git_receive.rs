//! Validation of Git smart-HTTP `git-receive-pack` ref updates (decision 137, §8.6).
//!
//! The parser and the ref-scope checks live in [`daimyo_types::git_receive`]
//! so the server's git route and molecule's git remote enforce exactly what
//! the sidecar does; this module re-exports them under their old path.

pub use daimyo_types::git_receive::*;
