//! Org-bucket object keys and the prefixes they must live under (§11c.1, §11c.2).
//!
//! Every check here runs on the percent-decoded key, and a key that changes
//! when decoded once is refused, so `%2e%2e`, `%2f` and a double encoding can
//! never name a different object than the one the check allowed.

use std::fmt;

/// Longest accepted object key, in bytes (§11c.2).
pub const MAX_KEY_BYTES: usize = 1024;

/// The fixed prefixes of an org bucket (§11c.1).
pub const PREFIXES: [&str; 7] = [
    "agents/",
    "memory/",
    "sessions/",
    "tasks/",
    "projects/",
    "users/",
    "datasets/",
];

/// Prefixes the files API never writes: the engine owns them (§11c.2).
pub const ENGINE_PREFIXES: [&str; 4] = ["tasks/", "sessions/", "memory/", "datasets/"];

/// Why an object key was refused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyError(String);

impl KeyError {
    fn new(reason: impl Into<String>) -> Self {
        Self(reason.into())
    }
}

impl fmt::Display for KeyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for KeyError {}

/// A normalized object key that passed [`validate_key`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectKey(String);

impl ObjectKey {
    /// The key as stored.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ObjectKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for ObjectKey {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

/// Checks `key` and returns it normalized (§11c.2).
///
/// The key must not start with `/`, must contain no empty, `.` or `..`
/// segment, none of `%`, `\`, `?`, `#` or whitespace, stay within
/// [`MAX_KEY_BYTES`], and begin with a §11c.1 prefix. Percent-decoding is
/// applied once first and must reproduce the key unchanged.
pub fn validate_key(key: &str) -> Result<ObjectKey, KeyError> {
    let decoded = decode_once(key)?;
    if decoded != key {
        return Err(KeyError::new(
            "key changes when percent-decoded, which is not allowed",
        ));
    }
    check_segments(&decoded, false)?;
    if !PREFIXES.iter().any(|prefix| decoded.starts_with(prefix)) {
        return Err(KeyError::new(
            "key is outside the org's storage prefixes (§11c.1)",
        ));
    }
    Ok(ObjectKey(decoded))
}

/// Whether the files API may write `key`: a valid key outside the
/// engine-owned prefixes (§11c.2).
pub fn api_writable(key: &ObjectKey) -> bool {
    !ENGINE_PREFIXES
        .iter()
        .any(|prefix| key.as_str().starts_with(prefix))
}

/// The first path segment after a §11c.1 prefix, e.g. the agent name in
/// `agents/<agent>/home/…`.
pub fn prefix_owner(key: &str) -> Option<&str> {
    let rest = PREFIXES
        .iter()
        .find_map(|prefix| key.strip_prefix(prefix))?;
    rest.split('/').next().filter(|segment| !segment.is_empty())
}

/// Whether `key` names an object inside `prefix`.
///
/// Both are normalized first. A prefix matches a key only at a segment
/// boundary, so `users/ada` does not cover `users/ada2/x`.
pub fn key_within(key: &str, prefix: &str) -> bool {
    let (Ok(key), Ok(prefix)) = (normalize(key), normalize(prefix)) else {
        return false;
    };
    let prefix = prefix.trim_end_matches('/');
    key == prefix || key.starts_with(&format!("{prefix}/"))
}

/// Normalizes a key or prefix: percent-decode once, reject a key the
/// decoding changes or that has a `.`, `..` or empty segment.
pub fn normalize(value: &str) -> Result<String, KeyError> {
    let decoded = decode_once(value)?;
    if decoded != value {
        return Err(KeyError::new(
            "key changes when percent-decoded, which is not allowed",
        ));
    }
    // A prefix may end in one slash; an object key may not, so the caller
    // that checks a key uses [`validate_key`].
    check_segments(&decoded, true)?;
    Ok(decoded)
}

/// Percent-decodes `value` once.
///
/// A `%` not followed by two hex digits is refused rather than kept, so a
/// caller cannot smuggle a later decode past the check.
fn decode_once(value: &str) -> Result<String, KeyError> {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            if index + 2 >= bytes.len() {
                return Err(KeyError::new("key has a truncated percent escape"));
            }
            let hex = std::str::from_utf8(&bytes[index + 1..index + 3])
                .ok()
                .and_then(|hex| u8::from_str_radix(hex, 16).ok())
                .ok_or_else(|| KeyError::new("key has a percent escape that is not hex"))?;
            out.push(hex);
            index += 3;
        } else {
            out.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(out).map_err(|_| KeyError::new("key is not valid UTF-8 once decoded"))
}

/// The segment rules shared by keys and prefixes (§11c.2).
fn check_segments(value: &str, allow_trailing_slash: bool) -> Result<(), KeyError> {
    if value.is_empty() {
        return Err(KeyError::new("key is empty"));
    }
    if value.len() > MAX_KEY_BYTES {
        return Err(KeyError::new(format!(
            "key is longer than {MAX_KEY_BYTES} bytes"
        )));
    }
    if value.starts_with('/') {
        return Err(KeyError::new("key must not start with /"));
    }
    if value
        .chars()
        .any(|c| matches!(c, '%' | '\\' | '?' | '#') || c.is_whitespace() || c.is_control())
    {
        return Err(KeyError::new(
            "key contains a character that is not allowed",
        ));
    }
    let mut segments: Vec<&str> = value.split('/').collect();
    if allow_trailing_slash && segments.last() == Some(&"") {
        segments.pop();
    }
    if segments
        .iter()
        .any(|segment| matches!(*segment, "" | "." | ".."))
    {
        return Err(KeyError::new("key has an empty, . or .. segment"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_users_key_is_accepted() {
        let key = validate_key("users/ada/notes.txt").unwrap();
        assert_eq!(key.as_str(), "users/ada/notes.txt");
        assert!(api_writable(&key));
    }

    #[test]
    fn engine_prefixes_are_not_api_writable() {
        for prefix in ENGINE_PREFIXES {
            let key = validate_key(&format!("{prefix}something")).unwrap();
            assert!(!api_writable(&key), "{prefix}");
        }
    }

    #[test]
    fn dotdot_and_its_encodings_are_refused() {
        for key in [
            "users/ada/../../secrets",
            "users/ada/%2e%2e/secrets",
            "users/ada/%2E%2E/secrets",
            "users/%2e%2e/secrets",
            "users/ada/%252e%252e/secrets",
            "users/ada/foo/../../../etc/passwd",
            "../users/ada/x",
            "users/ada/..",
        ] {
            assert!(validate_key(key).is_err(), "{key} should be refused");
        }
    }

    #[test]
    fn an_encoded_slash_cannot_add_a_segment() {
        for key in ["users/ada%2fx", "users%2fada/x", "users/ada/%2f/x"] {
            assert!(validate_key(key).is_err(), "{key} should be refused");
        }
    }

    #[test]
    fn a_foreign_prefix_and_a_bare_bucket_are_refused() {
        for key in ["other-bucket/x", "secret", "/users/ada/x", "users/ada//x"] {
            assert!(validate_key(key).is_err(), "{key} should be refused");
        }
    }

    #[test]
    fn within_matches_at_segment_boundaries_only() {
        assert!(key_within("users/ada/notes.txt", "users/ada/"));
        assert!(key_within("users/ada/notes.txt", "users/ada"));
        assert!(!key_within("users/ada2/notes.txt", "users/ada"));
        assert!(!key_within("users/ada/../../x", "users/ada"));
        assert!(!key_within("users/ada/%2e%2e/x", "users"));
    }
}
