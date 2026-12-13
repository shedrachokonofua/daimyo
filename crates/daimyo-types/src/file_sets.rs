//! Immutable file sets, verified upload handles, and canonical §4.2 index
//! hashing (§8.6, §6.2, §4.2, §13, decision 150).

use std::collections::BTreeSet;
use std::fmt;

use serde::de::{self, Deserializer, MapAccess, Visitor};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::files::MAX_KEY_BYTES;

/// Maximum number of files permitted in a single file set (§8.6, §13.3).
pub const MAX_FILE_SET_FILES: usize = 2_000;

/// Maximum UTF-8 byte length of an uploaded file-set JSON index (§8.6).
pub const MAX_FILE_SET_INDEX_BYTES: usize = 8 * 1024 * 1024;

/// Maximum length of a `media` type string on a file-set entry.
pub const MAX_MEDIA_BYTES: usize = 256;

/// Maximum length of an idempotency key header for file-set creation (§8.2, §8.6).
pub const MAX_IDEMPOTENCY_KEY_BYTES: usize = 200;

/// Maximum length of a `sealDigest` string.
pub const MAX_SEAL_DIGEST_BYTES: usize = 128;

/// Verified metadata returned by task artifact upload and org file completion (§8.6).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VerifiedUpload {
    /// Immutable upload handle bound to org, producer, task/assignment (when applicable), and version.
    pub handle: String,
    /// Lowercase 64-char hex SHA-256 computed on the stored bytes.
    pub sha256: String,
    /// Exact stored byte size.
    pub size: u64,
}

/// One entry supplied in a file-set source list or uploaded JSON index (§6.2).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FileSetEntryInput {
    /// Relative destination path inside the file set (no leading/trailing `/`, no `.` or `..`).
    pub path: String,
    /// MIME media type, e.g. `image/png`.
    pub media: String,
    /// Verified upload handle previously returned by artifact upload or file completion.
    pub handle: String,
}

/// Disjoint file-set input source (§6.2, §8.6).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum FileSetSource {
    /// Inline list of file entries.
    #[serde(rename_all = "camelCase")]
    Files {
        /// Ordered file entries (sorted by `path` when computing the index digest).
        files: Vec<FileSetEntryInput>,
    },
    /// Reference to an uploaded UTF-8 JSON index `{version: 1, files: [...]}`.
    #[serde(rename_all = "camelCase")]
    Index {
        /// Handle of the uploaded index object (also accepts `index_handle`).
        #[serde(alias = "index_handle")]
        index_handle: String,
    },
}

/// Optional source scope constraining a controller import from org files (§8.6).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FileSetImportScope {
    /// Restrict imported org files to this project.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    /// Restrict imported org files to keys strictly beneath this prefix.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
    /// Restrict imported org files to handles uploaded by this principal `sub`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub producer: Option<String>,
}

/// One verified entry in a committed file set's sorted index (§8.6).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VerifiedFileSetEntry {
    /// Normalized relative path inside the file set.
    pub path: String,
    /// Media type recorded for this file.
    pub media: String,
    /// Exact verified byte size.
    pub size: u64,
    /// Verified lowercase 64-char hex SHA-256 of the file's bytes.
    pub sha256: String,
}

/// Lifecycle state of a file set (§8.6).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileSetState {
    /// Retained and available for new admissions and reads.
    Active,
    /// Released by its retention owner; new admissions and replays return 410.
    Released,
}

impl FileSetState {
    /// Wire / database representation.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Released => "released",
        }
    }
}

impl fmt::Display for FileSetState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Uploaded JSON index document (`{version: 1, files: [FileEntry]}`) (§6.2, §8.6).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UploadedFileSetIndex {
    /// Schema version (must be `1`).
    pub version: u32,
    /// Entries declared in the index.
    pub files: Vec<FileSetEntryInput>,
}

/// Parses an uploaded UTF-8 JSON file-set index, enforcing:
/// - valid UTF-8 and size cap ([`MAX_FILE_SET_INDEX_BYTES`]),
/// - no duplicate JSON object keys anywhere (§4.2),
/// - no floating-point numbers (§4.2),
/// - `version == 1`, no unknown fields, and no nested index objects (§8.6),
/// - at most [`MAX_FILE_SET_FILES`] entries.
pub fn parse_uploaded_index(bytes: &[u8]) -> Result<UploadedFileSetIndex, String> {
    if bytes.len() > MAX_FILE_SET_INDEX_BYTES {
        return Err(format!(
            "file-set index exceeds the {} byte limit",
            MAX_FILE_SET_INDEX_BYTES
        ));
    }
    let text =
        std::str::from_utf8(bytes).map_err(|_| "file-set index must be valid UTF-8".to_owned())?;
    let mut de = serde_json::Deserializer::from_str(text);
    let value = StrictJsonValue::deserialize(&mut de)
        .map_err(|err| format!("invalid file-set index JSON: {err}"))?;
    de.end()
        .map_err(|err| format!("trailing data in file-set index JSON: {err}"))?;

    let Value::Object(mut root) = value.0 else {
        return Err("file-set index must be a JSON object".to_owned());
    };
    let version_val = root
        .remove("version")
        .ok_or_else(|| "file-set index requires version: 1".to_owned())?;
    let version = version_val
        .as_u64()
        .and_then(|v| u32::try_from(v).ok())
        .filter(|v| *v == 1)
        .ok_or_else(|| "file-set index version must be integer 1".to_owned())?;
    let files_val = root
        .remove("files")
        .ok_or_else(|| "file-set index requires a files array".to_owned())?;
    if let Some((unknown, _)) = root.into_iter().next() {
        return Err(format!(
            "file-set index contains unexpected field {unknown:?}"
        ));
    }
    let Value::Array(raw_files) = files_val else {
        return Err("file-set index files must be an array".to_owned());
    };
    if raw_files.len() > MAX_FILE_SET_FILES {
        return Err(format!(
            "file-set index exceeds the {MAX_FILE_SET_FILES}-file limit ({} files)",
            raw_files.len()
        ));
    }
    let mut files = Vec::with_capacity(raw_files.len());
    for (idx, item) in raw_files.into_iter().enumerate() {
        let Value::Object(mut obj) = item else {
            return Err(format!("file-set index files[{idx}] must be an object"));
        };
        if obj.contains_key("indexHandle")
            || obj.contains_key("index_handle")
            || obj.contains_key("source")
            || obj.contains_key("kind")
        {
            return Err(format!(
                "nested indexes are not allowed (file-set index files[{idx}])"
            ));
        }
        let path = obj
            .remove("path")
            .and_then(|v| v.as_str().map(str::to_owned))
            .ok_or_else(|| format!("file-set index files[{idx}].path must be a string"))?;
        let media = obj
            .remove("media")
            .and_then(|v| v.as_str().map(str::to_owned))
            .ok_or_else(|| format!("file-set index files[{idx}].media must be a string"))?;
        let handle = obj
            .remove("handle")
            .and_then(|v| v.as_str().map(str::to_owned))
            .ok_or_else(|| format!("file-set index files[{idx}].handle must be a string"))?;
        if let Some((unknown, _)) = obj.into_iter().next() {
            return Err(format!(
                "file-set index files[{idx}] contains unexpected field {unknown:?}"
            ));
        }
        files.push(FileSetEntryInput {
            path,
            media,
            handle,
        });
    }
    Ok(UploadedFileSetIndex { version, files })
}

/// Validates a relative path inside a file set (§8.6, §13.3).
///
/// Rejects empty paths, leading/trailing `/`, empty/`.`/`..` segments,
/// `%`, `\`, `?`, `#`, control characters, and paths over [`MAX_KEY_BYTES`].
pub fn validate_entry_path(path: &str) -> Result<(), String> {
    if path.is_empty() {
        return Err("file-set entry path must not be empty".to_owned());
    }
    if path.len() > MAX_KEY_BYTES {
        return Err(format!("file-set entry path exceeds {MAX_KEY_BYTES} bytes"));
    }
    if path.starts_with('/') || path.ends_with('/') {
        return Err(format!(
            "file-set entry path {path:?} must be relative without leading or trailing slash"
        ));
    }
    if path
        .chars()
        .any(|c| matches!(c, '%' | '\\' | '?' | '#') || c.is_control())
    {
        return Err(format!(
            "file-set entry path {path:?} contains a disallowed character"
        ));
    }
    if path.split('/').any(|seg| matches!(seg, "" | "." | "..")) {
        return Err(format!(
            "file-set entry path {path:?} has an empty, . or .. segment"
        ));
    }
    Ok(())
}

/// Validates a media type string on a file-set entry.
pub fn validate_media(media: &str) -> Result<(), String> {
    if media.is_empty() || media.len() > MAX_MEDIA_BYTES {
        return Err(format!("media type must be 1..={MAX_MEDIA_BYTES} bytes"));
    }
    if !media.is_ascii() || media.chars().any(|c| c.is_control()) || !media.contains('/') {
        return Err(format!("invalid media type {media:?}"));
    }
    Ok(())
}

/// Validates an opaque upload handle or file-set id identifier.
pub fn validate_handle_id(id: &str, field: &str) -> Result<(), String> {
    let valid = !id.is_empty()
        && id.len() <= 128
        && id != "."
        && id != ".."
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'));
    if valid {
        Ok(())
    } else {
        Err(format!("invalid {field} {id:?}"))
    }
}

/// Validates an idempotency key header (`1..=200` visible ASCII bytes, §8.2/§8.6).
pub fn validate_idempotency_key(key: &str) -> Result<(), String> {
    if key.is_empty() || key.len() > MAX_IDEMPOTENCY_KEY_BYTES {
        return Err(format!(
            "Idempotency-Key must be 1..={MAX_IDEMPOTENCY_KEY_BYTES} visible ASCII bytes"
        ));
    }
    if !key.bytes().all(|b| (0x21..=0x7e).contains(&b)) {
        return Err("Idempotency-Key must contain only visible ASCII bytes".to_owned());
    }
    Ok(())
}

/// Validates an entry list for bounds, path safety, media types, handles, and
/// path uniqueness / non-overlapping file-vs-directory paths.
pub fn validate_entry_inputs(entries: &[FileSetEntryInput]) -> Result<(), String> {
    if entries.len() > MAX_FILE_SET_FILES {
        return Err(format!(
            "file set exceeds the {MAX_FILE_SET_FILES}-file limit ({} files)",
            entries.len()
        ));
    }
    let mut seen: BTreeSet<&str> = BTreeSet::new();
    for entry in entries {
        validate_entry_path(&entry.path)?;
        validate_media(&entry.media)?;
        validate_handle_id(&entry.handle, "handle")?;
        if !seen.insert(entry.path.as_str()) {
            return Err(format!("duplicate path {:?} in file set", entry.path));
        }
    }
    // Reject file-vs-directory path conflicts (e.g. `a/b` and `a/b/c`).
    let sorted: Vec<&str> = seen.into_iter().collect();
    for pair in sorted.windows(2) {
        if pair[1].starts_with(pair[0]) && pair[1].as_bytes().get(pair[0].len()) == Some(&b'/') {
            return Err(format!(
                "overlapping paths {:?} and {:?} in file set",
                pair[0], pair[1]
            ));
        }
    }
    Ok(())
}

/// Encodes `value` using §4.2 canonical JSON:
/// - UTF-8 compact JSON with no whitespace,
/// - object keys recursively sorted by UTF-8 bytes,
/// - minimal string escapes (`\"`, `\\`, `\b`, `\f`, `\n`, `\r`, `\t`, and
///   lowercase `\u00xx` for other control bytes `< 0x20`),
/// - exact strings without Unicode normalization, booleans, null, and base-ten
///   integers,
/// - rejects floating-point numbers.
pub fn canonical_json_bytes(value: &Value) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    write_canonical_json(&mut out, value)?;
    Ok(out)
}

/// Computes the §4.2 SHA-256 hex digest of `value` encoded as canonical JSON.
pub fn canonical_json_sha256(value: &Value) -> Result<String, String> {
    let bytes = canonical_json_bytes(value)?;
    Ok(hex::encode(Sha256::digest(&bytes)))
}

/// Computes the §4.2 canonical SHA-256 index digest over a set of verified
/// file-set entries (sorted by `path` in UTF-8 byte order).
pub fn file_set_index_digest(entries: &[VerifiedFileSetEntry]) -> String {
    let mut sorted: Vec<&VerifiedFileSetEntry> = entries.iter().collect();
    sorted.sort_by(|a, b| a.path.as_bytes().cmp(b.path.as_bytes()));
    let mut out = Vec::with_capacity(sorted.len() * 128 + 2);
    out.push(b'[');
    for (idx, entry) in sorted.into_iter().enumerate() {
        if idx > 0 {
            out.push(b',');
        }
        // Keys sorted by UTF-8 bytes: media, path, sha256, size.
        out.extend_from_slice(br#"{"media":"#);
        write_canonical_str(&mut out, &entry.media);
        out.extend_from_slice(br#","path":"#);
        write_canonical_str(&mut out, &entry.path);
        out.extend_from_slice(br#","sha256":"#);
        write_canonical_str(&mut out, &entry.sha256);
        out.extend_from_slice(br#","size":"#);
        out.extend_from_slice(entry.size.to_string().as_bytes());
        out.push(b'}');
    }
    out.push(b']');
    hex::encode(Sha256::digest(&out))
}

fn write_canonical_json(out: &mut Vec<u8>, value: &Value) -> Result<(), String> {
    match value {
        Value::Null => out.extend_from_slice(b"null"),
        Value::Bool(true) => out.extend_from_slice(b"true"),
        Value::Bool(false) => out.extend_from_slice(b"false"),
        Value::Number(num) => {
            if let Some(i) = num.as_i64() {
                out.extend_from_slice(i.to_string().as_bytes());
            } else if let Some(u) = num.as_u64() {
                out.extend_from_slice(u.to_string().as_bytes());
            } else {
                return Err(format!("floating-point values are not permitted ({num})"));
            }
        }
        Value::String(s) => write_canonical_str(out, s),
        Value::Array(items) => {
            out.push(b'[');
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    out.push(b',');
                }
                write_canonical_json(out, item)?;
            }
            out.push(b']');
        }
        Value::Object(map) => {
            let mut members: Vec<(&String, &Value)> = map.iter().collect();
            members.sort_by(|(a, _), (b, _)| a.as_bytes().cmp(b.as_bytes()));
            out.push(b'{');
            for (idx, (k, v)) in members.into_iter().enumerate() {
                if idx > 0 {
                    out.push(b',');
                }
                write_canonical_str(out, k);
                out.push(b':');
                write_canonical_json(out, v)?;
            }
            out.push(b'}');
        }
    }
    Ok(())
}

fn write_canonical_str(out: &mut Vec<u8>, s: &str) {
    out.push(b'"');
    for ch in s.chars() {
        match ch {
            '"' => out.extend_from_slice(br#"\""#),
            '\\' => out.extend_from_slice(br#"\\"#),
            '\x08' => out.extend_from_slice(br#"\b"#),
            '\x0c' => out.extend_from_slice(br#"\f"#),
            '\n' => out.extend_from_slice(br#"\n"#),
            '\r' => out.extend_from_slice(br#"\r"#),
            '\t' => out.extend_from_slice(br#"\t"#),
            c if (c as u32) < 0x20 => {
                let code = c as u32;
                let hex_bytes = format!("\\u{code:04x}");
                out.extend_from_slice(hex_bytes.as_bytes());
            }
            c => {
                let mut buf = [0u8; 4];
                out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
            }
        }
    }
    out.push(b'"');
}

/// Wrapper around `serde_json::Value` that rejects duplicate object keys and
/// floating-point numbers during deserialization (§4.2).
struct StrictJsonValue(Value);

impl<'de> Deserialize<'de> for StrictJsonValue {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct StrictVisitor;

        impl<'de> Visitor<'de> for StrictVisitor {
            type Value = StrictJsonValue;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a strict JSON value without duplicate keys or floats")
            }

            fn visit_bool<E>(self, v: bool) -> Result<Self::Value, E> {
                Ok(StrictJsonValue(Value::Bool(v)))
            }

            fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E> {
                Ok(StrictJsonValue(Value::Number(v.into())))
            }

            fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E> {
                Ok(StrictJsonValue(Value::Number(v.into())))
            }

            fn visit_f64<E: de::Error>(self, v: f64) -> Result<Self::Value, E> {
                Err(E::custom(format!(
                    "floating-point value {v} is not allowed in canonical index"
                )))
            }

            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
                Ok(StrictJsonValue(Value::String(v.to_owned())))
            }

            fn visit_string<E>(self, v: String) -> Result<Self::Value, E> {
                Ok(StrictJsonValue(Value::String(v)))
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(StrictJsonValue(Value::Null))
            }

            fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut items = Vec::new();
                while let Some(elem) = seq.next_element::<StrictJsonValue>()? {
                    items.push(elem.0);
                }
                Ok(StrictJsonValue(Value::Array(items)))
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut out = serde_json::Map::new();
                while let Some((key, val)) = map.next_entry::<String, StrictJsonValue>()? {
                    if out.contains_key(&key) {
                        return Err(de::Error::custom(format!("duplicate JSON key {key:?}")));
                    }
                    out.insert(key, val.0);
                }
                Ok(StrictJsonValue(Value::Object(out)))
            }
        }

        deserializer.deserialize_any(StrictVisitor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn index_digest_is_order_independent_and_matches_canonical_json() {
        let a = VerifiedFileSetEntry {
            path: "b.txt".to_owned(),
            media: "text/plain".to_owned(),
            size: 3,
            sha256: "a".repeat(64),
        };
        let b = VerifiedFileSetEntry {
            path: "a.png".to_owned(),
            media: "image/png".to_owned(),
            size: 48211,
            sha256: "b".repeat(64),
        };
        let d1 = file_set_index_digest(&[a.clone(), b.clone()]);
        let d2 = file_set_index_digest(&[b.clone(), a.clone()]);
        assert_eq!(d1, d2);
        let expected_json = format!(
            r#"[{{"media":"image/png","path":"a.png","sha256":"{}","size":48211}},{{"media":"text/plain","path":"b.txt","sha256":"{}","size":3}}]"#,
            "b".repeat(64),
            "a".repeat(64),
        );
        assert_eq!(d1, hex::encode(Sha256::digest(expected_json.as_bytes())));
    }

    #[test]
    fn canonical_json_escapes_controls_and_rejects_floats() {
        let val = json!({"z": "a\x01\"\\", "a": 42});
        let encoded = String::from_utf8(canonical_json_bytes(&val).unwrap()).unwrap();
        assert_eq!(encoded, r#"{"a":42,"z":"a\u0001\"\\"}"#);
        assert!(canonical_json_bytes(&json!({"f": 1.5})).is_err());
    }

    #[test]
    fn parse_uploaded_index_rejects_duplicates_floats_and_nested_indexes() {
        let valid =
            br#"{"version":1,"files":[{"path":"a/b.txt","media":"text/plain","handle":"fh_1"}]}"#;
        let parsed = parse_uploaded_index(valid).unwrap();
        assert_eq!(parsed.version, 1);
        assert_eq!(parsed.files.len(), 1);

        // Duplicate key rejected.
        let dup = br#"{"version":1,"version":1,"files":[]}"#;
        assert!(parse_uploaded_index(dup).is_err());

        // Float rejected.
        let float_v = br#"{"version":1.0,"files":[]}"#;
        assert!(parse_uploaded_index(float_v).is_err());

        // Nested index rejected.
        let nested = br#"{"version":1,"files":[{"path":"idx","media":"application/json","indexHandle":"fh_2"}]}"#;
        assert!(parse_uploaded_index(nested).is_err());

        // Wrong version rejected.
        let bad_ver = br#"{"version":2,"files":[]}"#;
        assert!(parse_uploaded_index(bad_ver).is_err());
    }

    #[test]
    fn validate_entry_inputs_rejects_duplicates_and_overlaps() {
        let mk = |path: &str| FileSetEntryInput {
            path: path.to_owned(),
            media: "text/plain".to_owned(),
            handle: "fh_1".to_owned(),
        };
        assert!(validate_entry_inputs(&[mk("a/b.txt"), mk("a/c.txt")]).is_ok());
        assert!(validate_entry_inputs(&[mk("a/b.txt"), mk("a/b.txt")]).is_err());
        assert!(validate_entry_inputs(&[mk("a/b"), mk("a/b/c.txt")]).is_err());
        for bad in [
            "", "/abs", "dir/", "a//b", "a/../b", "a/./b", "a%2fb", "a\\b",
        ] {
            assert!(validate_entry_inputs(&[mk(bad)]).is_err(), "{bad:?}");
        }
    }
}
