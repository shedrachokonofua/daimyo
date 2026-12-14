//! Org-bucket object keys and the prefixes they must live under (§11c.1, §11c.2).
//!
//! Every check here runs on the percent-decoded key, and a key that changes
//! when decoded once is refused, so `%2e%2e`, `%2f` and a double encoding can
//! never name a different object than the one the check allowed.

use std::fmt;

/// Longest accepted object key, in bytes (§11c.2).
pub const MAX_KEY_BYTES: usize = 1024;

/// The fixed prefixes of an org bucket (§11c.1).
pub const PREFIXES: [&str; 8] = [
    "agents/",
    "bundles/",
    "memory/",
    "sessions/",
    "tasks/",
    "projects/",
    "users/",
    "datasets/",
];

/// The only prefixes the files API writes (§11c.2): a person's own
/// `users/<sub>/` and a project's `projects/<project>/`. Every other §11c.1
/// prefix (`agents/`, `bundles/`, `tasks/`, `sessions/`, `memory/`, `datasets/`)
/// is written by the engine or a workspace grant, never through this API.
pub const WRITABLE_PREFIXES: [&str; 2] = ["users/", "projects/"];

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
/// Whether the files API may write `key`: under `users/` or `projects/`
/// (§11c.2). Every other prefix is refused before any Cedar decision.
pub fn api_writable(key: &ObjectKey) -> bool {
    WRITABLE_PREFIXES
        .iter()
        .any(|prefix| key.as_str().starts_with(prefix))
}

/// The `<sub>` a `users/<sub>/…` key names, or `""` when the key is not
/// under a person's prefix or names no directory below it (§11c.2).
///
/// Authorization reads ownership from the key, never from the row, so a
/// caller cannot name another person's `users/<sub>/` and be recorded as
/// its owner. A prefix such as `users/ada/` names `ada` too.
pub fn key_owner(key: &str) -> &str {
    segment_under(key, "users/")
}

/// The `<project>` a `projects/<project>/…` key names, or `""` (§11c.2).
pub fn key_project(key: &str) -> &str {
    segment_under(key, "projects/")
}

/// The first segment after `root`, when a `/` follows it.
fn segment_under<'a>(key: &'a str, root: &str) -> &'a str {
    let Some(rest) = key.strip_prefix(root) else {
        return "";
    };
    match rest.split_once('/') {
        Some((segment, _)) if !segment.is_empty() => segment,
        _ => "",
    }
}

/// Whether `key` names an object inside the directory `prefix`.
///
/// Both are normalized first. The key must lie strictly below the directory:
/// `users/ada/x` is inside `users/ada/` (or `users/ada`), but the key
/// `users/ada` itself is not, and neither is `users/ada2/x`.
pub fn key_within(key: &str, prefix: &str) -> bool {
    let (Ok(key), Ok(prefix)) = (normalize(key), normalize(prefix)) else {
        return false;
    };
    key.starts_with(&format!("{}/", prefix.trim_end_matches('/')))
}

/// Whether a LIST prefix stays inside the granted directory `prefix`.
///
/// A list prefix is a string match on keys, so it must extend the directory
/// past its `/` boundary: `agents/x/home/` and `agents/x/home/sub` qualify,
/// while `agents/x/home` and `agents/x/homeX/` do not.
pub fn prefix_within(list_prefix: &str, prefix: &str) -> bool {
    let (Ok(list_prefix), Ok(prefix)) = (normalize(list_prefix), normalize(prefix)) else {
        return false;
    };
    list_prefix.starts_with(&format!("{}/", prefix.trim_end_matches('/')))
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

/// Most file inputs one task or session turn accepts (§17).
pub const MAX_FILE_INPUTS: usize = 32;

/// Total bytes one task's file inputs may carry (§17).
pub const MAX_INPUT_BYTES: i64 = 1024 * 1024 * 1024;

/// One file input to a task, session turn, or command task (§11c.2, §8.6).
///
/// Exactly one of `key` (a single object), `prefix` (every object under it,
/// the remainder of each key preserved), or `fileSet` (an immutable retained
/// file set id) is set. `path` is where the copy lands under
/// `/workspace/inputs`: relative, no `..`, and for a `prefix` or `fileSet`
/// the directory entries land beneath (e.g. `<assignment>/<slot>`).
#[derive(
    Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "camelCase")]
pub struct FileInput {
    /// A single object key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// Every object under this prefix.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
    /// An immutable retained file set id (§8.6).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_set: Option<String>,
    /// Optional declared subset of relative entry paths within `fileSet`
    /// (§8.6, §13.3). Only valid when `fileSet` is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subset: Option<Vec<String>>,
    /// Where the copy lands, relative to the inputs directory. Empty is
    /// refused by validation, so a client that omits it gets a clear error
    /// rather than a deserialization failure.
    #[serde(default)]
    pub path: String,
}

/// Why a file input was refused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InputError(String);

impl InputError {
    /// An error with `message`.
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl fmt::Display for InputError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for InputError {}

impl FileInput {
    /// Checks one entry: exactly one of `key`/`prefix`/`fileSet`, normalized,
    /// optional `subset` only with `fileSet`, and a `path` that cannot escape
    /// the inputs directory (§11c.2, §8.6).
    pub fn validate(&self) -> Result<(), InputError> {
        let count = usize::from(self.key.is_some())
            + usize::from(self.prefix.is_some())
            + usize::from(self.file_set.is_some());
        if count == 0 {
            return Err(InputError::new(
                "a file input needs exactly one of fileSet, key, or prefix",
            ));
        }
        if count > 1 {
            return Err(InputError::new(
                "a file input names exactly one of fileSet, key, or prefix, not multiple",
            ));
        }
        if self.subset.is_some() && self.file_set.is_none() {
            return Err(InputError::new("subset is only allowed on a fileSet input"));
        }
        if let Some(key) = &self.key {
            validate_key(key).map_err(|err| InputError::new(err.to_string()))?;
        } else if let Some(prefix) = &self.prefix {
            normalize(prefix).map_err(|err| InputError::new(err.to_string()))?;
        } else if let Some(file_set) = &self.file_set {
            crate::file_sets::validate_handle_id(file_set, "fileSet").map_err(InputError::new)?;
            if let Some(subset) = &self.subset {
                if subset.len() > crate::file_sets::MAX_FILE_SET_FILES {
                    return Err(InputError::new(format!(
                        "fileSet subset exceeds {} entries",
                        crate::file_sets::MAX_FILE_SET_FILES
                    )));
                }
                let mut seen = std::collections::BTreeSet::new();
                for entry_path in subset {
                    crate::file_sets::validate_entry_path(entry_path).map_err(InputError::new)?;
                    if !seen.insert(entry_path.as_str()) {
                        return Err(InputError::new(format!(
                            "duplicate path {entry_path:?} in fileSet subset"
                        )));
                    }
                }
            }
        }
        validate_input_path(&self.path)
    }
}

/// Checks a whole input list: at most [`MAX_FILE_INPUTS`] entries (one
/// `fileSet` counts as one input), every entry valid, and no overlapping
/// destination paths (§11c.2, §8.6). The 1 GiB total is checked against object
/// sizes at admission, not here.
pub fn validate_inputs(inputs: &[FileInput]) -> Result<(), InputError> {
    if inputs.len() > MAX_FILE_INPUTS {
        return Err(InputError::new(format!(
            "at most {MAX_FILE_INPUTS} file inputs, got {}",
            inputs.len()
        )));
    }
    for input in inputs {
        input.validate()?;
    }
    check_no_overlapping_destinations(inputs.iter().map(|i| i.path.as_str()))?;
    Ok(())
}

/// Rejects duplicate or ancestor/descendant overlapping destination paths.
pub fn check_no_overlapping_destinations<'a>(
    paths: impl IntoIterator<Item = &'a str>,
) -> Result<(), InputError> {
    let mut sorted: Vec<&'a str> = paths.into_iter().collect();
    sorted.sort_unstable();
    for pair in sorted.windows(2) {
        let a = pair[0];
        let b = pair[1];
        if a == b || (b.starts_with(a) && b.as_bytes().get(a.len()) == Some(&b'/')) {
            return Err(InputError::new(format!(
                "overlapping file input destinations {a:?} and {b:?}"
            )));
        }
    }
    Ok(())
}

/// Checks `path` is relative and stays inside the inputs directory: no
/// leading or trailing `/`, no empty, `.` or `..` segment (§11c.2). The
/// sidecar's `inputs` command enforces the same rule when it writes.
pub fn validate_input_path(path: &str) -> Result<(), InputError> {
    if path.is_empty() || path.starts_with('/') {
        return Err(InputError::new(format!(
            "input path {path:?} must be relative"
        )));
    }
    if path.ends_with('/') {
        return Err(InputError::new(format!(
            "input path {path:?} must not end in a slash"
        )));
    }
    if path
        .split('/')
        .any(|segment| matches!(segment, "" | "." | ".."))
    {
        return Err(InputError::new(format!(
            "input path {path:?} escapes the inputs directory"
        )));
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
    fn only_user_and_project_prefixes_are_api_writable() {
        for prefix in PREFIXES {
            let key = validate_key(&format!("{prefix}something")).unwrap();
            assert_eq!(
                api_writable(&key),
                WRITABLE_PREFIXES.contains(&prefix),
                "{prefix}"
            );
        }
        let bundle_key =
            validate_key("bundles/seven30-skills/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.json")
                .unwrap();
        assert!(!api_writable(&bundle_key));
    }

    #[test]
    fn ownership_comes_from_the_key() {
        assert_eq!(key_owner("users/user:ada/n.txt"), "user:ada");
        assert_eq!(key_owner("users/user:ada/"), "user:ada");
        assert_eq!(key_owner("users/user:ada"), "");
        assert_eq!(key_owner("users//x"), "");
        assert_eq!(key_owner("users/ada2/x"), "ada2");
        assert_eq!(key_owner("projects/qa/x"), "");
        assert_eq!(key_project("projects/qa/x/y"), "qa");
        assert_eq!(key_project("projects/qa/"), "qa");
        assert_eq!(key_project("projects/qa"), "");
        assert_eq!(key_project("users/ada/x"), "");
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

    #[test]
    fn a_key_is_never_the_directory_itself() {
        // The granted directory `home/` does not contain the object `home`.
        assert!(!key_within("agents/x/home", "agents/x/home/"));
        assert!(!key_within("agents/x/home", "agents/x/home"));
        assert!(key_within("agents/x/home/a", "agents/x/home/"));
    }

    #[test]
    fn a_list_prefix_stays_inside_the_directory_past_its_boundary() {
        assert!(prefix_within("agents/x/home/", "agents/x/home/"));
        assert!(prefix_within("agents/x/home/sub/", "agents/x/home"));
        assert!(!prefix_within("agents/x/home", "agents/x/home/"));
        assert!(!prefix_within("agents/x/homeX/", "agents/x/home/"));
        assert!(!prefix_within("agents/x/", "agents/x/home/"));
        assert!(!prefix_within("", "agents/x/home/"));
        assert!(!prefix_within("agents/x/home/../../y/", "agents/x/home/"));
    }

    #[test]
    fn a_file_input_needs_exactly_one_source_and_a_safe_path() {
        let key = |path: &str| FileInput {
            key: Some("users/ada/n.txt".to_owned()),
            path: path.to_owned(),
            ..Default::default()
        };
        assert!(key("notes/n.txt").validate().is_ok());
        assert!(key("n.txt").validate().is_ok());
        for path in ["../escape", "/abs", "a//b", "a/.", "docs/", ""] {
            assert!(key(path).validate().is_err(), "{path:?}");
        }
        assert!(
            FileInput {
                key: Some("users/ada/n.txt".to_owned()),
                prefix: Some("users/ada/".to_owned()),
                path: "n.txt".to_owned(),
                ..Default::default()
            }
            .validate()
            .is_err()
        );
        assert!(
            FileInput {
                key: Some("users/ada/n.txt".to_owned()),
                file_set: Some("fs_01J9Z8GYB2M3N4P5Q6R7S8T9V0".to_owned()),
                path: "n.txt".to_owned(),
                ..Default::default()
            }
            .validate()
            .is_err()
        );
        assert!(
            FileInput {
                path: "n.txt".to_owned(),
                ..Default::default()
            }
            .validate()
            .is_err()
        );
        // Valid fileSet with optional subset.
        assert!(
            FileInput {
                file_set: Some("fs_01J9Z8GYB2M3N4P5Q6R7S8T9V0".to_owned()),
                subset: Some(vec!["screens/a.png".to_owned()]),
                path: "asgn-1/design".to_owned(),
                ..Default::default()
            }
            .validate()
            .is_ok()
        );
        // Subset without fileSet is refused.
        assert!(
            FileInput {
                key: Some("users/ada/n.txt".to_owned()),
                subset: Some(vec!["a.txt".to_owned()]),
                path: "n.txt".to_owned(),
                ..Default::default()
            }
            .validate()
            .is_err()
        );
        // A prefix entry normalizes too.
        assert!(
            FileInput {
                prefix: Some("datasets/../x/".to_owned()),
                path: "docs".to_owned(),
                ..Default::default()
            }
            .validate()
            .is_err()
        );
    }

    #[test]
    fn at_most_32_file_inputs_are_accepted_and_overlaps_rejected() {
        let mk = |i: usize| FileInput {
            key: Some("users/ada/n.txt".to_owned()),
            path: format!("slot-{i}/n.txt"),
            ..Default::default()
        };
        let ok: Vec<_> = (0..MAX_FILE_INPUTS).map(mk).collect();
        assert!(validate_inputs(&ok).is_ok());
        let too_many: Vec<_> = (0..=MAX_FILE_INPUTS).map(mk).collect();
        assert!(validate_inputs(&too_many).is_err());

        // Exact duplicate destination rejected.
        assert!(
            validate_inputs(&[
                FileInput {
                    file_set: Some("fs_1".to_owned()),
                    path: "asgn/slot".to_owned(),
                    ..Default::default()
                },
                FileInput {
                    file_set: Some("fs_2".to_owned()),
                    path: "asgn/slot".to_owned(),
                    ..Default::default()
                },
            ])
            .is_err()
        );
        // Nested ancestor/descendant destination rejected.
        assert!(
            validate_inputs(&[
                FileInput {
                    file_set: Some("fs_1".to_owned()),
                    path: "asgn/slot".to_owned(),
                    ..Default::default()
                },
                FileInput {
                    key: Some("users/ada/n.txt".to_owned()),
                    path: "asgn/slot/nested.txt".to_owned(),
                    ..Default::default()
                },
            ])
            .is_err()
        );
        // Sibling slots under the same assignment are allowed.
        assert!(
            validate_inputs(&[
                FileInput {
                    file_set: Some("fs_1".to_owned()),
                    path: "asgn/d1".to_owned(),
                    ..Default::default()
                },
                FileInput {
                    file_set: Some("fs_2".to_owned()),
                    path: "asgn/d2".to_owned(),
                    ..Default::default()
                },
            ])
            .is_ok()
        );
    }
}
