//! Content-addressed object-storage helpers for `ConfigBundle` versions.
//!
//! Large `ConfigBundle` payloads (such as multi-version skill directories) are
//! stored in the org's S3-compatible bucket (`Org.spec.storage.bucket`) under
//! `bundles/<bundle>/<sha256>.json`, while the `ConfigBundle` Kubernetes CR
//! remains authoritative and append-only by referencing `{ key, sha256, skills }`.

use std::collections::BTreeSet;

use bytes::Bytes;
use daimyo_archive::ObjectStores;
use daimyo_types::crd::{BundleStorageRef, BundleVersion};
use daimyo_types::files;
use serde_json::Value;

use crate::compile::content_hash;

/// The fixed org-bucket prefix under which storage-backed bundle payloads live.
pub const BUNDLE_STORAGE_PREFIX: &str = "bundles/";

/// Content-addressed object key for a version of `bundle` with canonical digest `sha256`.
pub fn bundle_storage_key(bundle: &str, sha256: &str) -> String {
    format!("{BUNDLE_STORAGE_PREFIX}{bundle}/{sha256}.json")
}

/// Whether `value` is a 64-character lowercase hexadecimal SHA-256 digest.
pub fn is_valid_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

/// Validates that `storage` points to a normalized object key under
/// `bundles/<bundle>/` and carries a 64-character lowercase hex SHA-256 digest.
pub fn validate_bundle_storage_ref(bundle: &str, storage: &BundleStorageRef) -> Result<(), String> {
    let key = files::validate_key(&storage.key)
        .map_err(|err| format!("invalid bundle storage key {:?}: {err}", storage.key))?;
    let expected_prefix = format!("{BUNDLE_STORAGE_PREFIX}{bundle}/");
    if !key.as_str().starts_with(&expected_prefix) {
        return Err(format!(
            "bundle storage key {:?} must live under {expected_prefix:?}",
            storage.key
        ));
    }
    if !is_valid_sha256(&storage.sha256) {
        return Err(format!(
            "bundle storage sha256 {:?} must be 64 lowercase hex characters",
            storage.sha256
        ));
    }
    Ok(())
}

/// Extracts the sorted list of `<name>` skill directories containing
/// `skills/<name>/SKILL.md` from a ConfigBundle version's `contents`.
///
/// Supports both the standard nested `contents.files` map (matching
/// [`crate::BUNDLE_FILES_KEY`] and `daimyoctl bundles publish`) and a flat
/// `contents` object if present.
pub fn extract_bundle_skills(contents: &Value) -> Vec<String> {
    let mut skills = BTreeSet::new();
    let mut collect_from = |map: &serde_json::Map<String, Value>| {
        for (path, content) in map {
            if !content.is_string() {
                continue;
            }
            if let Some(rest) = path.strip_prefix("skills/")
                && let Some(name) = rest.strip_suffix("/SKILL.md")
                && !name.is_empty()
                && !name.contains('/')
                && name != "."
                && name != ".."
            {
                skills.insert(name.to_owned());
            }
        }
    };
    if let Some(files) = contents.get("files").and_then(Value::as_object) {
        collect_from(files);
    }
    if let Some(flat) = contents.as_object() {
        collect_from(flat);
    }
    skills.into_iter().collect()
}

/// Canonical SHA-256 digest of a `BundleVersion`, whether stored inline or in S3.
///
/// Returns `None` if the entry violates the exactly-one-of invariant.
pub fn bundle_version_hash(entry: &BundleVersion) -> Option<String> {
    match (&entry.contents, &entry.storage) {
        (Some(contents), None) => Some(content_hash(&contents.0)),
        (None, Some(storage)) => Some(storage.sha256.clone()),
        _ => None,
    }
}

/// Sorted list of `<name>` skill directories carried by a `BundleVersion`,
/// extracted from inline `contents` or read from `storage.skills`.
pub fn bundle_version_skills(entry: &BundleVersion) -> Vec<String> {
    match (&entry.contents, &entry.storage) {
        (Some(contents), None) => extract_bundle_skills(&contents.0),
        (None, Some(storage)) => {
            let mut skills = storage.skills.clone();
            skills.sort();
            skills.dedup();
            skills
        }
        _ => Vec::new(),
    }
}

/// Writes `contents` (must be a JSON object) to `bundles/<bundle>/<sha256>.json`
/// in `bucket` and returns the corresponding [`BundleStorageRef`].
pub async fn write_bundle_to_storage(
    stores: &ObjectStores,
    bucket: &str,
    bundle: &str,
    contents: &Value,
) -> Result<BundleStorageRef, String> {
    if bucket.is_empty() {
        return Err("org storage bucket is empty".to_owned());
    }
    if !contents.is_object() {
        return Err("bundle contents must be a JSON object".to_owned());
    }
    let sha256 = content_hash(contents);
    let key = bundle_storage_key(bundle, &sha256);
    let skills = extract_bundle_skills(contents);
    let bytes = serde_json::to_vec(contents)
        .map_err(|err| format!("serializing bundle {bundle} contents failed: {err}"))?;
    daimyo_archive::write_object(stores, bucket, &key, Bytes::from(bytes))
        .await
        .map_err(|err| format!("writing bundle {bundle} object {key:?} failed: {err}"))?;
    Ok(BundleStorageRef {
        key,
        sha256,
        skills,
    })
}

/// Reads and verifies a storage-backed bundle version from `bucket`.
///
/// Enforces key prefix scoping, valid JSON object structure, and exact canonical
/// SHA-256 equality against `storage.sha256`.
pub async fn read_bundle_from_storage(
    stores: &ObjectStores,
    bucket: &str,
    bundle: &str,
    storage: &BundleStorageRef,
) -> Result<Value, String> {
    validate_bundle_storage_ref(bundle, storage)?;
    if bucket.is_empty() {
        return Err("org storage bucket is empty".to_owned());
    }
    let Some(bytes) = daimyo_archive::read_object(stores, bucket, &storage.key)
        .await
        .map_err(|err| {
            format!(
                "reading bundle {bundle} object {:?} failed: {err}",
                storage.key
            )
        })?
    else {
        return Err(format!(
            "bundle {bundle} object {:?} was not found in bucket {bucket:?}",
            storage.key
        ));
    };
    let value: Value = serde_json::from_slice(&bytes).map_err(|err| {
        format!(
            "bundle {bundle} object {:?} is not valid JSON: {err}",
            storage.key
        )
    })?;
    if !value.is_object() {
        return Err(format!(
            "bundle {bundle} object {:?} must be a JSON object",
            storage.key
        ));
    }
    let actual = content_hash(&value);
    if actual != storage.sha256 {
        return Err(format!(
            "bundle {bundle} object {:?} sha256 mismatch: expected {}, got {actual}",
            storage.key, storage.sha256
        ));
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn storage_ref_validation_scopes_key_and_digest() {
        let sha = "0123456789abcdef".repeat(4);
        let good = BundleStorageRef {
            key: bundle_storage_key("seven30-skills", &sha),
            sha256: sha.clone(),
            skills: vec!["alpha".to_owned()],
        };
        assert!(validate_bundle_storage_ref("seven30-skills", &good).is_ok());

        // Cross-bundle key is rejected.
        assert!(validate_bundle_storage_ref("other-skills", &good).is_err());

        // Traversal and foreign prefixes are rejected.
        for bad_key in [
            format!("bundles/seven30-skills/../other/{sha}.json"),
            format!("bundles/seven30-skills/%2e%2e/other/{sha}.json"),
            format!("memory/seven30-skills/{sha}.json"),
            format!("users/ada/{sha}.json"),
            format!("/bundles/seven30-skills/{sha}.json"),
        ] {
            let bad = BundleStorageRef {
                key: bad_key.clone(),
                sha256: sha.clone(),
                skills: Vec::new(),
            };
            assert!(
                validate_bundle_storage_ref("seven30-skills", &bad).is_err(),
                "{bad_key} must be refused"
            );
        }

        // Uppercase, short, or non-hex digests are rejected.
        for bad_sha in [
            "ABCD".repeat(16),
            "a".repeat(63),
            "g".repeat(64),
            format!("sha256:{sha}"),
        ] {
            let bad = BundleStorageRef {
                key: bundle_storage_key("seven30-skills", &sha),
                sha256: bad_sha.clone(),
                skills: Vec::new(),
            };
            assert!(
                validate_bundle_storage_ref("seven30-skills", &bad).is_err(),
                "{bad_sha} must be refused"
            );
        }
    }

    #[test]
    fn bundle_version_hash_and_skills_match_across_inline_and_storage() {
        let contents = json!({
            "files": {
                "skills/zeta/SKILL.md": "# Zeta",
                "skills/alpha/SKILL.md": "# Alpha",
                "skills/alpha/refs/guide.md": "# Ref",
                "skills/incomplete/README.md": "no skill md",
                "agents/worker.md": "# Worker",
            }
        });
        let sha = content_hash(&contents);
        let inline = BundleVersion::inline(1, contents);
        let stored = BundleVersion::stored(
            1,
            BundleStorageRef {
                key: bundle_storage_key("demo", &sha),
                sha256: sha.clone(),
                skills: vec!["zeta".to_owned(), "alpha".to_owned(), "alpha".to_owned()],
            },
        );
        assert_eq!(bundle_version_hash(&inline), Some(sha.clone()));
        assert_eq!(bundle_version_hash(&stored), Some(sha));
        assert_eq!(bundle_version_skills(&inline), vec!["alpha", "zeta"]);
        assert_eq!(bundle_version_skills(&stored), vec!["alpha", "zeta"]);

        let neither = BundleVersion {
            version: 1,
            contents: None,
            storage: None,
        };
        assert_eq!(bundle_version_hash(&neither), None);
    }
}
