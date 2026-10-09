//! Shared test support: the sidecar binds fixed ports (§9.2), so only one test
//! may run a server at a time. Every test that starts a sidecar holds [`SERVER`]
//! for its whole duration.

/// Serializes the tests that bind the sidecar's fixed loopback ports.
pub static SERVER: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
