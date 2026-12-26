//! The NUL rule for every value bound to PostgreSQL.
//!
//! PostgreSQL `jsonb` rejects the JSON escape for U+0000 (SQLSTATE `22P05`)
//! and `text` rejects the zero byte (SQLSTATE `22021`). Tool output, command
//! output and model text can hold it. Each writer passes such values through
//! these helpers, which replace U+0000 with U+FFFD in strings and object keys
//! at every depth. Input without U+0000 is borrowed, not copied.
//!
//! Digests and byte counts of original content are computed before this rule.

use std::borrow::Cow;

use serde::Serialize;
use serde_json::Value;

use crate::error::{Result, StoreError};

const NUL_REPLACEMENT: &str = "\u{FFFD}";

/// `text` as a `text` column stores it.
pub fn text(text: &str) -> Cow<'_, str> {
    if text.contains('\0') {
        Cow::Owned(text.replace('\0', NUL_REPLACEMENT))
    } else {
        Cow::Borrowed(text)
    }
}

/// [`text`] for a nullable column.
pub fn text_opt(value: Option<&str>) -> Option<Cow<'_, str>> {
    value.map(text)
}

/// [`text`] for a `text[]` column.
pub fn texts(values: &[String]) -> Cow<'_, [String]> {
    if values.iter().any(|value| value.contains('\0')) {
        Cow::Owned(
            values
                .iter()
                .map(|value| text(value).into_owned())
                .collect(),
        )
    } else {
        Cow::Borrowed(values)
    }
}

/// `value` as a `jsonb` column stores it.
///
/// Fails with [`StoreError::JsonbKeyCollision`] when two keys of one object
/// become equal, so that no field is dropped or merged.
pub fn value(value: &Value) -> Result<Cow<'_, Value>> {
    if !contains_nul(value) {
        return Ok(Cow::Borrowed(value));
    }
    let mut owned = value.clone();
    replace(&mut owned)?;
    Ok(Cow::Owned(owned))
}

/// [`value`] for a nullable column.
pub fn value_opt(json: Option<&Value>) -> Result<Option<Cow<'_, Value>>> {
    json.map(value).transpose()
}

/// Serializes `source` and applies [`value`].
pub fn encode<T: Serialize + ?Sized>(source: &T) -> Result<Value> {
    let mut json = serde_json::to_value(source)
        .map_err(|err| StoreError::Sql(sqlx::Error::Encode(Box::new(err))))?;
    if contains_nul(&json) {
        replace(&mut json)?;
    }
    Ok(json)
}

fn contains_nul(value: &Value) -> bool {
    match value {
        Value::String(text) => text.contains('\0'),
        Value::Array(items) => items.iter().any(contains_nul),
        Value::Object(fields) => fields
            .iter()
            .any(|(key, value)| key.contains('\0') || contains_nul(value)),
        _ => false,
    }
}

fn replace(value: &mut Value) -> Result<()> {
    match value {
        Value::String(string) => {
            if let Cow::Owned(clean) = text(string) {
                *string = clean;
            }
        }
        Value::Array(items) => items.iter_mut().try_for_each(replace)?,
        Value::Object(fields) => {
            fields.values_mut().try_for_each(replace)?;
            if fields.keys().any(|key| key.contains('\0')) {
                for (key, value) in std::mem::take(fields) {
                    if fields.insert(text(&key).into_owned(), value).is_some() {
                        return Err(StoreError::JsonbKeyCollision);
                    }
                }
            }
        }
        _ => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_value_without_nul_is_borrowed() {
        let clean = json!({"text": "héllo \u{FFFD} \\u0000", "list": [1, true, null, {"k": "v"}]});
        assert!(matches!(value(&clean).unwrap(), Cow::Borrowed(_)));
        assert!(matches!(text("a\\u0000b"), Cow::Borrowed(_)));
        assert!(matches!(texts(&["a".to_owned()]), Cow::Borrowed(_)));
    }

    #[test]
    fn nul_is_replaced_in_strings_and_keys_at_every_depth() {
        let dirty: Value = serde_json::from_str(
            r#"{"outer":[{"a\u0000b":"made\u0000up","literal":"made\\u0000up","é":["\u0000",7]}]}"#,
        )
        .unwrap();
        assert_eq!(
            *value(&dirty).unwrap(),
            json!({"outer": [{
                "a\u{FFFD}b": "made\u{FFFD}up",
                "literal": "made\\u0000up",
                "é": ["\u{FFFD}", 7],
            }]})
        );
        assert_eq!(text("a\0b\0"), "a\u{FFFD}b\u{FFFD}");
        assert_eq!(*texts(&["\0".to_owned()]), ["\u{FFFD}".to_owned()]);
    }

    #[test]
    fn colliding_keys_fail_without_naming_the_key_or_value() {
        for input in [
            r#"{"sentinel-key-7f3a\u0000":1,"sentinel-key-7f3a\uFFFD":2}"#,
            r#"{"sentinel-key-7f3a\uFFFD":2,"sentinel-key-7f3a\u0000":1}"#,
            r#"{"x":[{"sentinel-key-7f3a\u0000\uFFFD":1,"sentinel-key-7f3a\uFFFD\u0000":2}]}"#,
        ] {
            assert!(input.contains("sentinel-key-7f3a"));
            let dirty: Value = serde_json::from_str(input).unwrap();
            let error = value(&dirty).unwrap_err();
            assert!(matches!(error, StoreError::JsonbKeyCollision));
            let shown = format!("{error} {error:?}");
            assert!(shown.contains("object keys collide"), "{shown}");
            assert!(!shown.contains("sentinel-key-7f3a"));
            assert!(std::error::Error::source(&error).is_none());
        }
    }
}
