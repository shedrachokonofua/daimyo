//! Identifier newtypes and the validation rules the spec fixes.
//!
//! Every identifier serializes as its plain string form and round-trips through
//! [`FromStr`], which is what makes them usable as URL path segments, NATS
//! subject segments and primary keys without extra conversion.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

/// Rejection of a textual identifier, carrying the offending value.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid {kind} {value:?}: {reason}")]
pub struct IdError {
    /// Identifier family, e.g. `"org"`.
    pub kind: &'static str,
    /// The rejected input.
    pub value: String,
    /// The rule that rejected it.
    pub reason: &'static str,
}

impl IdError {
    fn new(kind: &'static str, value: &str, reason: &'static str) -> Self {
        Self {
            kind,
            value: value.to_owned(),
            reason,
        }
    }
}

/// Returns whether `value` matches `^[a-z][a-z0-9-]*$` with length in `[min, max]`.
fn is_slug(value: &str, min: usize, max: usize) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() < min || bytes.len() > max {
        return false;
    }
    if !bytes[0].is_ascii_lowercase() {
        return false;
    }
    bytes[1..]
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

/// Returns whether `value` is a DNS label: 1 to 63 characters, starting with a
/// lowercase letter, then lowercase letters, digits or hyphens, not ending in a hyphen.
///
/// Workflow and schedule names must be DNS labels, so they are valid resource
/// names and usable on the command line (§11.5, §12.6).
pub fn is_dns_label(value: &str) -> bool {
    let bytes = value.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 63
        && bytes[0].is_ascii_lowercase()
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
        && !value.ends_with('-')
}

/// Organization name: `^[a-z][a-z0-9-]{1,30}$`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct OrgName(String);

impl OrgName {
    /// Parses an organization name, rejecting anything outside the pattern.
    pub fn new(value: impl Into<String>) -> Result<Self, IdError> {
        let value = value.into();
        if is_slug(&value, 2, 32) {
            Ok(Self(value))
        } else {
            Err(IdError::new(
                "org name",
                &value,
                "expected 2-32 chars matching ^[a-z][a-z0-9-]{1,30}$",
            ))
        }
    }

    /// The name as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for OrgName {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for OrgName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for OrgName {
    type Err = IdError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::new(value)
    }
}

impl TryFrom<String> for OrgName {
    type Error = IdError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<OrgName> for String {
    fn from(value: OrgName) -> Self {
        value.0
    }
}

/// Project name: `^[a-z][a-z0-9-]{1,30}$`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ProjectName(String);

impl ProjectName {
    /// Parses a project name, rejecting anything outside the pattern.
    pub fn new(value: impl Into<String>) -> Result<Self, IdError> {
        let value = value.into();
        if is_slug(&value, 2, 32) {
            Ok(Self(value))
        } else {
            Err(IdError::new(
                "project name",
                &value,
                "expected 2-32 chars matching ^[a-z][a-z0-9-]{1,30}$",
            ))
        }
    }

    /// The name as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for ProjectName {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ProjectName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for ProjectName {
    type Err = IdError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::new(value)
    }
}

impl TryFrom<String> for ProjectName {
    type Error = IdError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<ProjectName> for String {
    fn from(value: ProjectName) -> Self {
        value.0
    }
}

/// Agent name: `^[a-z][a-z0-9-]{1,30}$`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct AgentName(String);

impl AgentName {
    /// Parses an agent name, rejecting anything outside the pattern.
    pub fn new(value: impl Into<String>) -> Result<Self, IdError> {
        let value = value.into();
        if is_slug(&value, 2, 32) {
            Ok(Self(value))
        } else {
            Err(IdError::new(
                "agent name",
                &value,
                "expected 2-32 chars matching ^[a-z][a-z0-9-]{1,30}$",
            ))
        }
    }

    /// The name as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for AgentName {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for AgentName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for AgentName {
    type Err = IdError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::new(value)
    }
}

impl TryFrom<String> for AgentName {
    type Error = IdError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<AgentName> for String {
    fn from(value: AgentName) -> Self {
        value.0
    }
}

/// Operation name: `^[a-z][a-z0-9-]{0,62}$`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct OperationName(String);

impl OperationName {
    /// Parses an operation name, rejecting anything outside the pattern.
    pub fn new(value: impl Into<String>) -> Result<Self, IdError> {
        let value = value.into();
        if is_slug(&value, 1, 63) {
            Ok(Self(value))
        } else {
            Err(IdError::new(
                "operation name",
                &value,
                "expected 1-63 chars matching ^[a-z][a-z0-9-]{0,62}$",
            ))
        }
    }

    /// The name as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for OperationName {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for OperationName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for OperationName {
    type Err = IdError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::new(value)
    }
}

impl TryFrom<String> for OperationName {
    type Error = IdError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<OperationName> for String {
    fn from(value: OperationName) -> Self {
        value.0
    }
}
/// Task identifier: a ULID rendered as its 26-character Crockford string.
///
/// The canonical string form is stored (rather than the `ulid::Ulid` value) so
/// that every identifier type in this module offers the same borrowed-string
/// API; Crockford base32 preserves ULID ordering, so sorting and comparing the
/// strings matches the underlying timestamps. Use [`TaskId::ulid`] for the typed
/// value.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct TaskId(String);

impl TaskId {
    /// Generates a new task ID from the current time.
    pub fn generate() -> Self {
        Self(ulid::Ulid::generate().to_string())
    }

    /// Parses a 26-character Crockford ULID string.
    pub fn new(value: impl Into<String>) -> Result<Self, IdError> {
        let value = value.into();
        match ulid::Ulid::from_string(&value) {
            Ok(ulid) if ulid.to_string() == value => Ok(Self(value)),
            _ => Err(IdError::new(
                "task id",
                &value,
                "expected a 26-character ULID string",
            )),
        }
    }

    /// The typed ULID behind this task ID.
    pub fn ulid(&self) -> ulid::Ulid {
        // Cannot fail: the constructor validated the canonical rendering.
        ulid::Ulid::from_string(&self.0).expect("task id holds a valid ULID")
    }

    /// The task ID as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for TaskId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for TaskId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for TaskId {
    type Err = IdError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::new(value)
    }
}

impl TryFrom<String> for TaskId {
    type Error = IdError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<TaskId> for String {
    fn from(value: TaskId) -> Self {
        value.0
    }
}

/// Session identifier: a ULID rendered as its 26-character Crockford string.
///
/// Sessions address conversations the way tasks address one-shot invocations,
/// so [`SessionId`] shares [`TaskId`]'s validation and borrowed-string API.
/// Use [`SessionId::ulid`] for the typed value.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct SessionId(String);

impl SessionId {
    /// Generates a new session ID from the current time.
    pub fn generate() -> Self {
        Self(ulid::Ulid::generate().to_string())
    }

    /// Parses a 26-character Crockford ULID string.
    pub fn new(value: impl Into<String>) -> Result<Self, IdError> {
        let value = value.into();
        match ulid::Ulid::from_string(&value) {
            Ok(ulid) if ulid.to_string() == value => Ok(Self(value)),
            _ => Err(IdError::new(
                "session id",
                &value,
                "expected a 26-character ULID string",
            )),
        }
    }

    /// The typed ULID behind this session ID.
    pub fn ulid(&self) -> ulid::Ulid {
        // Cannot fail: the constructor validated the canonical rendering.
        ulid::Ulid::from_string(&self.0).expect("session id holds a valid ULID")
    }

    /// The session ID as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for SessionId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SessionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for SessionId {
    type Err = IdError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::new(value)
    }
}

impl TryFrom<String> for SessionId {
    type Error = IdError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<SessionId> for String {
    fn from(value: SessionId) -> Self {
        value.0
    }
}

/// Runtime swarm identifier: a ULID rendered as its 26-character Crockford string.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct SwarmId(String);

impl SwarmId {
    /// Generates a new swarm ID from the current time.
    pub fn generate() -> Self {
        Self(ulid::Ulid::generate().to_string())
    }

    /// Parses a 26-character Crockford ULID string.
    pub fn new(value: impl Into<String>) -> Result<Self, IdError> {
        let value = value.into();
        match ulid::Ulid::from_string(&value) {
            Ok(ulid) if ulid.to_string() == value => Ok(Self(value)),
            _ => Err(IdError::new(
                "swarm id",
                &value,
                "expected a 26-character ULID string",
            )),
        }
    }

    /// The typed ULID behind this swarm ID.
    pub fn ulid(&self) -> ulid::Ulid {
        ulid::Ulid::from_string(&self.0).expect("swarm id holds a valid ULID")
    }

    /// The swarm ID as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for SwarmId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SwarmId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for SwarmId {
    type Err = IdError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::new(value)
    }
}

impl TryFrom<String> for SwarmId {
    type Error = IdError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<SwarmId> for String {
    fn from(value: SwarmId) -> Self {
        value.0
    }
}

/// Swarm work-item identifier: a ULID rendered as its 26-character Crockford string.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct SwarmItemId(String);

impl SwarmItemId {
    /// Generates a new swarm item ID from the current time.
    pub fn generate() -> Self {
        Self(ulid::Ulid::generate().to_string())
    }

    /// Parses a 26-character Crockford ULID string.
    pub fn new(value: impl Into<String>) -> Result<Self, IdError> {
        let value = value.into();
        match ulid::Ulid::from_string(&value) {
            Ok(ulid) if ulid.to_string() == value => Ok(Self(value)),
            _ => Err(IdError::new(
                "swarm item id",
                &value,
                "expected a 26-character ULID string",
            )),
        }
    }

    /// The typed ULID behind this swarm item ID.
    pub fn ulid(&self) -> ulid::Ulid {
        ulid::Ulid::from_string(&self.0).expect("swarm item id holds a valid ULID")
    }

    /// The swarm item ID as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for SwarmItemId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SwarmItemId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for SwarmItemId {
    type Err = IdError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::new(value)
    }
}

impl TryFrom<String> for SwarmItemId {
    type Error = IdError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<SwarmItemId> for String {
    fn from(value: SwarmItemId) -> Self {
        value.0
    }
}

/// Revision identifier: `r-<n>` with `n` a positive integer, per agent.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct RevisionId(String);

impl RevisionId {
    /// Parses `r-<n>` with `n >= 1`.
    pub fn new(value: impl Into<String>) -> Result<Self, IdError> {
        let value = value.into();
        let number = value.strip_prefix("r-").filter(|n| {
            !n.is_empty() && !n.starts_with('0') && n.bytes().all(|b| b.is_ascii_digit())
        });
        match number.and_then(|n| n.parse::<u32>().ok()) {
            Some(n) if n >= 1 => Ok(Self(format!("r-{n}"))),
            _ => Err(IdError::new(
                "revision id",
                &value,
                "expected r-<n> with n >= 1 and no leading zeros",
            )),
        }
    }

    /// Builds the revision ID for revision number `n`.
    pub fn from_number(n: u32) -> Result<Self, IdError> {
        if n >= 1 {
            Ok(Self(format!("r-{n}")))
        } else {
            Err(IdError::new(
                "revision id",
                &n.to_string(),
                "expected n >= 1",
            ))
        }
    }

    /// The revision number.
    pub fn number(&self) -> u32 {
        self.0[2..].parse().expect("revision id holds a number")
    }

    /// The revision ID as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for RevisionId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for RevisionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for RevisionId {
    type Err = IdError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::new(value)
    }
}

impl TryFrom<String> for RevisionId {
    type Error = IdError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<RevisionId> for String {
    fn from(value: RevisionId) -> Self {
        value.0
    }
}

/// Implements `JsonSchema` as a plain string for an identifier newtype.
macro_rules! id_schema {
    ($ty:ty, $name:literal, $pattern:literal) => {
        impl schemars::JsonSchema for $ty {
            fn schema_name() -> std::borrow::Cow<'static, str> {
                std::borrow::Cow::Borrowed($name)
            }

            fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
                schemars::json_schema!({ "type": "string", "pattern": $pattern })
            }
        }
    };
}

id_schema!(OrgName, "OrgName", "^[a-z][a-z0-9-]{1,30}$");
id_schema!(ProjectName, "ProjectName", "^[a-z][a-z0-9-]{1,30}$");
id_schema!(AgentName, "AgentName", "^[a-z][a-z0-9-]{1,30}$");
id_schema!(OperationName, "OperationName", "^[a-z][a-z0-9-]{0,62}$");
id_schema!(TaskId, "TaskId", "^[0-9A-HJKMNP-TV-Z]{26}$");
id_schema!(SessionId, "SessionId", "^[0-9A-HJKMNP-TV-Z]{26}$");
id_schema!(SwarmId, "SwarmId", "^[0-9A-HJKMNP-TV-Z]{26}$");
id_schema!(SwarmItemId, "SwarmItemId", "^[0-9A-HJKMNP-TV-Z]{26}$");

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slug_boundaries_are_enforced() {
        assert!(OrgName::new("ab").is_ok());
        assert!(OrgName::new("a").is_err(), "one char is too short");
        assert!(OrgName::new("seven30").is_ok());
        assert!(OrgName::new("seven-30").is_ok());
        assert!(OrgName::new("a".repeat(32)).is_ok());
        assert!(OrgName::new("a".repeat(33)).is_err());
        assert!(OrgName::new("7even").is_err(), "must start lowercase");
        assert!(OrgName::new("Seven30").is_err());
        assert!(
            OrgName::new("seven_30").is_err(),
            "underscore is not allowed"
        );
        assert!(OrgName::new("seven 30").is_err());
        assert!(OrgName::new("-even").is_err());
        assert!(OrgName::new("").is_err());
    }

    #[test]
    fn operation_name_boundaries_are_enforced() {
        assert!(OperationName::new("s").is_ok());
        assert!(OperationName::new("a".repeat(63)).is_ok());
        assert!(OperationName::new("a".repeat(64)).is_err());
        assert!(OperationName::new("say-now").is_ok());
        assert!(OperationName::new("Say").is_err());
        assert!(OperationName::new("").is_err());
    }

    #[test]
    fn task_id_round_trips() {
        let task = TaskId::generate();
        let text = task.to_string();
        assert_eq!(text.len(), 26, "ULIDs render as 26 chars");
        assert_eq!(TaskId::from_str(&text).unwrap(), task);
        assert_eq!(task.ulid().to_string(), text);

        let json = serde_json::to_string(&task).unwrap();
        assert_eq!(json, format!("\"{text}\""));
        let back: TaskId = serde_json::from_str(&json).unwrap();
        assert_eq!(back, task);
        assert!(TaskId::new("not-a-ulid").is_err());
        assert!(TaskId::new("").is_err());
        // Lowercase Crockford is not the canonical rendering.
        assert!(TaskId::new(task.to_string().to_lowercase().as_str()).is_err());
    }

    #[test]
    fn session_id_round_trips() {
        let session = SessionId::generate();
        let text = session.to_string();
        assert_eq!(text.len(), 26, "ULIDs render as 26 chars");
        assert_eq!(SessionId::from_str(&text).unwrap(), session);
        assert_eq!(session.ulid().to_string(), text);

        let json = serde_json::to_string(&session).unwrap();
        assert_eq!(json, format!("\"{text}\""));
        let back: SessionId = serde_json::from_str(&json).unwrap();
        assert_eq!(back, session);

        assert!(SessionId::new("not-a-ulid").is_err());
        assert!(SessionId::new("").is_err());
        // Lowercase Crockford is not the canonical rendering.
        assert!(SessionId::new(session.to_string().to_lowercase().as_str()).is_err());
    }

    #[test]
    fn revision_id_validates_shape() {
        assert_eq!(RevisionId::new("r-1").unwrap().number(), 1);
        assert_eq!(RevisionId::new("r-42").unwrap().to_string(), "r-42");
        assert_eq!(RevisionId::from_number(7).unwrap().as_str(), "r-7");
        assert!(RevisionId::new("r-0").is_err());
        assert!(RevisionId::new("r-").is_err());
        assert!(RevisionId::new("r-01").is_err(), "no leading zeros");
        assert!(RevisionId::new("7").is_err());
        let json = serde_json::to_string(&RevisionId::new("r-3").unwrap()).unwrap();
        assert_eq!(json, "\"r-3\"");
    }

    #[test]
    fn ids_serialize_as_plain_strings() {
        let org = OrgName::new("seven30").unwrap();
        assert_eq!(serde_json::to_string(&org).unwrap(), "\"seven30\"");
        let back: OrgName = serde_json::from_str("\"seven30\"").unwrap();
        assert_eq!(back, org);
        assert_eq!(org.as_ref(), "seven30");
    }
}
