//! Memory stores (§11c.3): what an agent attaches, where a store lives in the
//! org bucket, and what a pod and its sidecar are told about a mount.
//!
//! A **memory store** is a named, versioned directory of text documents. An
//! agent attaches one with `Agent.spec.memory`; the engine copies it into
//! `/memory/<store>/` before the agent starts and the sidecar writes the
//! changes back through its own S3 endpoint while the task or session runs.
//! The agent-facing S3 endpoint never grants `memory/`, read or write: the
//! mounted directory is an agent's only memory write path, and the sync is
//! what turns its changes into versions. The sync signs with an internal
//! credential of its own, held only in the grants file the agent process
//! cannot read.
//!
//! Two prefixes of the org bucket are involved (§11c.1):
//!
//! | Prefix | Written by | Contents |
//! |---|---|---|
//! | `memory/<store>/` | the sidecar's memory sync (internal credential), and the API on an edit | the store's live documents |
//! | `memory/.versions/<store>/` | the engine alone | immutable version bodies, content-addressed by sha256 |
//!
//! The version prefix is deliberately outside every store prefix: a task's
//! grant never covers it, so an agent cannot rewrite the history its own
//! versions are read from.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::grants::SecretString;

/// Longest accepted memory document body, in bytes (§17).
///
/// Memory documents are text (markdown by convention) that a task edits with
/// ordinary file tools and the API accepts inline, so they are bounded like
/// an inline result rather than like an org file.
pub const MAX_DOC_BYTES: usize = 1024 * 1024;

/// Longest accepted store name, in bytes.
pub const MAX_STORE_BYTES: usize = 63;

/// Longest accepted document path inside a store, in bytes.
pub const MAX_PATH_BYTES: usize = 1024;

/// Most documents one store holds. A write that would exceed it is
/// `quota-exceeded` (§17).
pub const MAX_STORE_DOCS: i64 = 10_000;

/// Most documents one sync report carries. A larger sync is split, so one
/// report stays inside a request body the API accepts.
pub const MAX_SYNC_CHANGES: usize = 256;

/// Most memory stores one agent attaches (§17).
pub const MAX_MOUNTS: usize = 8;

/// The largest total of documents one launch fetches into `/memory` (§17).
///
/// The engine refuses a launch that would fetch more, and the launcher sizes
/// each store's volume with the same bound, so a mount can neither fill the
/// node's disk nor be refused by its own volume.
pub const MAX_MOUNT_BYTES: i64 = 256 * 1024 * 1024;

/// The directory every store is mounted under.
pub const MEMORY_ROOT: &str = "/memory";

/// The prefix every version body lives under, inside `memory/`.
pub const VERSIONS_SEGMENT: &str = ".versions";

/// The longest `instructions` an attachment carries, in bytes (SPEC-0004).
pub const MAX_INSTRUCTIONS_BYTES: usize = 4096;

/// The `scope` value agent specs used for a store kept per caller. It is
/// removed (SPEC-0004): a store is attached per session by whoever creates
/// the session, never picked from who called.
pub const LEGACY_PER_USER_SCOPE: &str = "perUser";

/// What an agent may do with an attached store (§11c.3).
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum MemoryAccess {
    /// The mount is read-only: the sidecar never syncs it back.
    Read,
    /// Changes in the mount are written back and versioned.
    #[default]
    Write,
}

impl MemoryAccess {
    /// Whether changes are written back.
    pub fn is_write(self) -> bool {
        matches!(self, Self::Write)
    }
}

/// One store a workload holds (§11c.3): an entry of `Agent.spec.memory`,
/// which every task and session of the agent gets, or a store the caller
/// attached when it created the workload (SPEC-0004).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct MemoryMount {
    /// The store's name, unique inside the org.
    pub store: String,
    /// Whether the agent may write the mount.
    #[serde(default)]
    pub access: MemoryAccess,
    /// How to use the store in this workload; shown to the agent beside the
    /// store's own description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
    /// The former name of `instructions`, read when that is absent
    /// ([`MemoryMount::guidance`]). What a store holds is the store's own
    /// description now (SPEC-0004).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Removed (SPEC-0004). `shared` is accepted and means nothing; a spec
    /// that says `perUser` is refused, and a pinned revision compiled before
    /// the removal mounts nothing for it ([`MemoryMount::is_legacy_per_user`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
}

impl MemoryMount {
    /// How to use the store, as the mount says: its `instructions`, or the
    /// `description` an older spec wrote.
    pub fn guidance(&self) -> Option<&str> {
        self.instructions.as_deref().or(self.description.as_deref())
    }

    /// Whether this is a per-caller mount of a revision compiled before
    /// `scope` was removed. Such a mount is never resolved: treating it as a
    /// plain store would put every caller in one directory.
    pub fn is_legacy_per_user(&self) -> bool {
        self.scope.as_deref() == Some(LEGACY_PER_USER_SCOPE)
    }
}

/// One store a caller attaches when it creates a task or a session
/// (SPEC-0004): the store's name alone, or the name with an access and
/// instructions.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
pub enum MemoryAttachment {
    /// The store, with the most access the caller may have on it.
    Name(String),
    /// The store with what else the caller says about it.
    #[serde(rename_all = "camelCase")]
    Full {
        /// The store's name.
        store: String,
        /// `read` or `write`; the most the caller may have when absent.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        access: Option<MemoryAccess>,
        /// How to use the store in this workload.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        instructions: Option<String>,
    },
}

impl MemoryAttachment {
    /// The store's name as the caller wrote it.
    pub fn store(&self) -> &str {
        match self {
            Self::Name(store) | Self::Full { store, .. } => store,
        }
    }

    /// The access the caller asked for, when it named one.
    pub fn access(&self) -> Option<MemoryAccess> {
        match self {
            Self::Name(_) => None,
            Self::Full { access, .. } => *access,
        }
    }

    /// The caller's instructions, when it gave any.
    pub fn instructions(&self) -> Option<&str> {
        match self {
            Self::Name(_) => None,
            Self::Full { instructions, .. } => instructions.as_deref(),
        }
    }
}

/// The stores a spec names for the tasks it starts (a schedule, a trigger, a
/// workflow's agent step), as the attachments a create request would carry.
pub fn declared_attachments(mounts: &[MemoryMount]) -> Vec<MemoryAttachment> {
    mounts
        .iter()
        .map(|mount| MemoryAttachment::Full {
            store: mount.store.clone(),
            access: Some(mount.access),
            instructions: mount.guidance().map(str::to_owned),
        })
        .collect()
}

/// Checks the stores a spec names for the tasks it starts: what
/// [`validate_attachments`] checks, and that none says `scope: perUser`,
/// which is removed.
pub fn validate_declared(mounts: &[MemoryMount]) -> Result<(), MemoryError> {
    if let Some(mount) = mounts.iter().find(|mount| mount.is_legacy_per_user()) {
        return Err(MemoryError::new(format!(
            "memory store {}: scope perUser was removed",
            mount.store
        )));
    }
    validate_attachments(&declared_attachments(mounts))
}

/// Checks an attachment list as a create request carries it: every store
/// name valid and named once, every `instructions` within
/// [`MAX_INSTRUCTIONS_BYTES`].
pub fn validate_attachments(attachments: &[MemoryAttachment]) -> Result<(), MemoryError> {
    let mut seen = std::collections::BTreeSet::new();
    for attachment in attachments {
        let store = validate_store(attachment.store())?;
        if !seen.insert(store.clone()) {
            return Err(MemoryError::new(format!(
                "memory store {store} is attached twice"
            )));
        }
        if attachment
            .instructions()
            .is_some_and(|text| text.len() > MAX_INSTRUCTIONS_BYTES)
        {
            return Err(MemoryError::new(format!(
                "the instructions of memory store {store} are at most {MAX_INSTRUCTIONS_BYTES} bytes"
            )));
        }
    }
    Ok(())
}

/// Why a store name or document path was refused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemoryError(String);

impl MemoryError {
    fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl fmt::Display for MemoryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for MemoryError {}

/// Checks a store name and returns it as stored (§11c.3).
///
/// A name is one path segment of the org bucket's `memory/` prefix: lowercase
/// letters, digits and `-`, starting and ending alphanumeric, at most
/// [`MAX_STORE_BYTES`] bytes. It is never `.versions`, which the engine owns.
pub fn validate_store(name: &str) -> Result<String, MemoryError> {
    if name.is_empty() {
        return Err(MemoryError::new("a store name is not empty"));
    }
    if name.len() > MAX_STORE_BYTES {
        return Err(MemoryError::new(format!(
            "a store name is at most {MAX_STORE_BYTES} bytes"
        )));
    }
    if name == VERSIONS_SEGMENT {
        return Err(MemoryError::new(
            ".versions is the engine's version prefix, not a store name",
        ));
    }
    let alphanumeric = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit();
    if !name.chars().all(|c| alphanumeric(c) || c == '-')
        || !name.starts_with(alphanumeric)
        || !name.ends_with(alphanumeric)
    {
        return Err(MemoryError::new(
            "a store name is lowercase letters, digits and -, starting and ending alphanumeric",
        ));
    }
    Ok(name.to_owned())
}

/// Checks a document path inside a store and returns it as stored (§11c.3).
///
/// The path is relative to the store's directory: no leading or trailing `/`,
/// no empty, `.` or `..` segment, none of `%`, `\`, `?`, `#`, whitespace or a
/// control character, and at most [`MAX_PATH_BYTES`] bytes. These are the
/// object key rules of §11c.2 applied to the remainder of the key, so a path
/// can neither escape its store nor change meaning when it is decoded. A `%`
/// is refused on every surface (§11c.3), so a percent-encoded path is never
/// decoded — and a segment that decodes to `.` or `..` is refused by the
/// segment rule wherever it arrives.
pub fn validate_path(path: &str) -> Result<String, MemoryError> {
    if path.is_empty() {
        return Err(MemoryError::new("a document path is not empty"));
    }
    if path.len() > MAX_PATH_BYTES {
        return Err(MemoryError::new(format!(
            "a document path is at most {MAX_PATH_BYTES} bytes"
        )));
    }
    if path.starts_with('/') {
        return Err(MemoryError::new("a document path is relative to its store"));
    }
    if path.ends_with('/') {
        return Err(MemoryError::new(
            "a document path names a document, not a directory",
        ));
    }
    if path.contains('%') {
        return Err(MemoryError::new("a document path is not percent-encoded"));
    }
    if path
        .chars()
        .any(|c| matches!(c, '\\' | '?' | '#') || c.is_whitespace() || c.is_control())
    {
        return Err(MemoryError::new(
            "a document path contains a character that is not allowed",
        ));
    }
    if path
        .split('/')
        .any(|segment| matches!(segment, "" | "." | ".."))
    {
        return Err(MemoryError::new(
            "a document path has an empty, . or .. segment",
        ));
    }
    Ok(path.to_owned())
}

/// Checks a `path_prefix` filter and returns it normalized (§11c.3).
///
/// A prefix is a document path that may end in one `/`; the empty prefix
/// covers the whole store.
pub fn validate_prefix(prefix: &str) -> Result<String, MemoryError> {
    if prefix.is_empty() {
        return Ok(String::new());
    }
    let checked = validate_path(prefix.trim_end_matches('/'))?;
    Ok(format!("{checked}/"))
}

/// The live S3 prefix a mount reads and writes (§11c.3): the whole store.
pub fn live_prefix(store: &str) -> String {
    format!("memory/{store}/")
}

/// The version prefix of a store: `memory/.versions/<store>/`.
///
/// No task grant ever covers it, so version bodies are the engine's alone.
pub fn version_prefix(store: &str) -> String {
    format!("memory/{VERSIONS_SEGMENT}/{store}/")
}

/// The object key of one immutable version body, content-addressed.
///
/// Two versions with the same content — a restore, or two tasks syncing the
/// same edit — share one object, so restoring an old version or applying a
/// dream's candidate set copies no bytes.
pub fn version_key(store: &str, sha256: &str) -> String {
    format!("{}{sha256}", version_prefix(store))
}

/// The live object key of one document.
pub fn live_key(store: &str, namespace: &str, path: &str) -> String {
    if namespace.is_empty() {
        format!("memory/{store}/{path}")
    } else {
        format!("memory/{store}/{namespace}/{path}")
    }
}

/// Where a store's mount lands in the agent container (§11c.3).
pub fn mount_dir(store: &str) -> String {
    format!("{MEMORY_ROOT}/{store}")
}

/// One mount as the agent container sees it: a `DAIMYO_MEMORY` entry
/// (§11c.3) and a line of the harness system-prompt note.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PodMount {
    /// The store's name.
    pub store: String,
    /// Where the store is mounted, `/memory/<store>`.
    pub path: String,
    /// `read` or `write`.
    pub access: MemoryAccess,
    /// Always `shared`. A mount is a whole store (SPEC-0004); the field
    /// stays because agent SDKs released before that drop a mount without it.
    pub scope: String,
    /// What the store holds, as the store says.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// How to use the store in this workload, as the attachment says.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
}

impl PodMount {
    /// The mount of one attachment of a store described as `description`.
    pub fn new(mount: &MemoryMount, description: Option<String>) -> Self {
        Self {
            store: mount.store.clone(),
            path: mount_dir(&mount.store),
            access: mount.access,
            scope: "shared".to_owned(),
            description,
            instructions: mount.guidance().map(str::to_owned),
        }
    }
}

/// The `DAIMYO_MEMORY` value: a JSON list of [`PodMount`] (§11c.3).
///
/// Empty yields `None`, so an agent without memory stores has no variable.
pub fn pod_mounts_json(mounts: &[PodMount]) -> Option<String> {
    if mounts.is_empty() {
        return None;
    }
    Some(serde_json::to_string(mounts).expect("mounts serialize"))
}

/// The note appended to a harness agent's system prompt (§11c.3).
///
/// It names every mount, its access and what the agent says it is for, so a
/// harness CLI that reads no Daimyo contract still knows these directories
/// are memory and not scratch, and it says what the two search tools are
/// for, since memory holds what was worth keeping and not everything said.
pub fn prompt_note(mounts: &[MemoryMount]) -> Option<String> {
    if mounts.is_empty() {
        return None;
    }
    let mut note = String::from(
        "\n\n# Memory\n\nThese directories are memory stores: what you write there is kept, \
         versioned, and read by your later tasks and sessions. Read what is relevant before you \
         start, and write what is worth keeping as ordinary markdown files.\n",
    );
    for mount in mounts {
        let access = match mount.access {
            MemoryAccess::Read => "read-only",
            MemoryAccess::Write => "read and write",
        };
        let description = mount
            .guidance()
            .map(str::trim)
            .filter(|text| !text.is_empty())
            .unwrap_or("no description");
        note.push_str(&format!(
            "\n- `{}/` ({access}): {description}",
            mount_dir(&mount.store)
        ));
    }
    note.push_str(
        "\n\nMemory holds curated working context, not everything that was said. Past \
         conversations and tool calls remain permanently archived in L2 recall (prefer \
         helpers first, escalate to SQL for counts/joins/substrings/timelines):\n\
         - `memory_search`: searches mounted memory files and top past-conversation passages.\n\
         - `recall_search`: hybrid lexical+vector+reranked search over past turns and tool \
         summaries (`since`, `until`, `agent`, `conversation`, `tool`); returns `conv:<id>#t<n>` refs.\n\
         - `recall_list`: lists past conversations or rollups (`groupBy`: `agent`, `day`, `tool`).\n\
         - `recall_read`: reads a bounded verbatim turn slice (`fromTurn..toTurn`) and scrubbed \
         tool outputs by conversation id or `conv:<id>#t<n>` ref.\n\
         - `recall_query`: read-only Postgres `SELECT` directly over your full authorized \
         `conversations`, `turns`, and `tool_calls` tables — supports GIN `fts([col,] 'q')`, \
         `fts_rank()`, `snippet(col, 'q')`, `pg_trgm` `ILIKE`/`fuzzy(col, 'term')` (for IDs, \
         URLs, error codes, tool names), `pgvector` `semantic_score([task_id,] 'q')`, CTEs, \
         JOINs, and window functions. Use `snippet()` or `LEFT(text, 250)` + `LIMIT` instead \
         of dumping full turns, then `recall_read` exact turns.\n\
         Check memory or recall before saying you do not know something from earlier work.",
    );
    Some(note)
}

/// One mounted store as the sidecar syncs it (§11c.3).
///
/// The engine writes this into the grants file. `prefix` is concrete — the
/// caller's directory is already resolved — and `baseline` is the store's
/// content when the pod's mount was fetched, so a first sync does not report
/// the fetched documents as changes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncMount {
    /// The store's name.
    pub store: String,
    /// The mounted directory, `/memory/<store>`.
    pub dir: String,
    /// Whether the sidecar writes changes back at all.
    pub access: MemoryAccess,
    /// The live S3 prefix of the mount, ending in `/`.
    pub prefix: String,
    /// The documents the mount was fetched with: path, sha256 and size.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub baseline: Vec<BaselineDoc>,
}

/// One document a mount was fetched with.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BaselineDoc {
    /// The document's path inside the store.
    pub path: String,
    /// The sha256 of the fetched body.
    pub sha256: String,
    /// The size of the fetched body, in bytes.
    pub size_bytes: i64,
}

/// The memory section of a pod's grants file (§11c.3).
///
/// Absent when the task or session attaches no store. The sidecar syncs every
/// `write` mount through its own `s3` endpoint on port 15007 — writes the
/// agent can never make there, since that endpoint never grants `memory/` and
/// the sync alone holds [`MemorySync::token`] — and reports what changed to
/// the API through its port 15003 proxy, which adds the task token.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MemorySync {
    /// The org bucket the live keys are written to.
    pub bucket: String,
    /// The sync's internal credential (§11c.3): the sidecar's S3 proxy admits
    /// `memory/` writes only on a request carrying it. It lives in the grants
    /// file, which the agent container never has mounted, so the agent
    /// process cannot use it.
    pub token: SecretString,
    /// Longest time between syncs while the pod lives, in seconds (§11c.3:
    /// 60 s while a session is hot).
    pub interval_secs: u64,
    /// The mounted stores.
    pub mounts: Vec<SyncMount>,
    /// The server-held storage credential the sidecar's S3 endpoint signs
    /// the sync with. Present on every pod launched by a server that holds
    /// one: without it a pod that has no `s3` grant of its own serves no S3
    /// endpoint, and the sync has nowhere to upload. A grants file written
    /// before the field existed reads as `None` and syncs through its `s3`
    /// grant, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage: Option<MemoryStorage>,
}

/// The org bucket's upstream and the credential the memory sync signs with
/// (§11c.3): the same server-held credential an `s3` grant re-signs with,
/// carried here so the sync does not depend on the agent holding such a grant.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MemoryStorage {
    /// Upstream S3 endpoint, path-style.
    pub endpoint: url::Url,
    /// Signing region.
    pub region: String,
    /// Access key id of the server-held credential.
    pub access_key_id: String,
    /// Secret access key of the server-held credential.
    pub secret_access_key: SecretString,
}

/// One document a sync found changed (§11c.3).
///
/// The engine reads the live object back and hashes it itself, so `sha256`
/// and `size_bytes` are a hint that lets it skip an unchanged document
/// without a round trip, never the recorded truth.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncChange {
    /// The document's path inside the store.
    pub path: String,
    /// The sha256 the sidecar computed, absent for a deletion.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    /// The size the sidecar measured, in bytes.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub size_bytes: i64,
    /// Whether the document was removed from the mount.
    #[serde(default, skip_serializing_if = "is_false")]
    pub deleted: bool,
    /// The version the mount's copy started from: the sha256 the store held
    /// when the mount last agreed with it, absent for a document the mount
    /// created. Only a report that also carries `known` sets it. When the
    /// store has moved past it, the engine merges instead of replacing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_sha256: Option<String>,
}

fn is_zero(value: &i64) -> bool {
    *value == 0
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// The body of a sync report: what one mount's sync changed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncRequest {
    /// The changed documents, at most [`MAX_SYNC_CHANGES`] of them.
    pub changes: Vec<SyncChange>,
    /// The documents the mount believes the store holds. Present, it asks
    /// for the store's current state back ([`SyncSummary::current`]) and
    /// makes the report's `base_sha256` meaningful; absent (an older
    /// sidecar), every change replaces the stored version as before.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub known: Option<Vec<BaselineDoc>>,
}

/// One live document of the mounted namespace, as a sync answers it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CurrentDoc {
    /// The document's path inside the store.
    pub path: String,
    /// The current version's sha256.
    pub sha256: String,
    /// The current version's size, in bytes.
    pub size_bytes: i64,
    /// When the current version was written, in Unix seconds.
    pub modified: i64,
    /// A presigned GET of the current body, present when the mount's known
    /// copy differs from it, so the sidecar can bring the mount up to date.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

/// What a sync recorded (§11c.3).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncSummary {
    /// New versions the sync recorded.
    pub versions: u64,
    /// Reported documents whose content had not changed.
    pub unchanged: u64,
    /// Reported documents the engine refused: too large, unreadable, or a
    /// path the mount may not write.
    pub refused: u64,
    /// Reported documents the store had changed since the mount's copy
    /// started: written as a merge of both, or, for a deletion, kept.
    #[serde(default)]
    pub merged: u64,
    /// The namespace's live documents after the report, when it carried
    /// `known`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current: Option<Vec<CurrentDoc>>,
}

/// Upkeep settings (§11c.3): what the engine does to keep a store with
/// nobody asking.
///
/// A store holds the fields it sets itself and the server's `[memory.upkeep]`
/// the rest; a field neither sets takes the built-in default named on it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Upkeep {
    /// Whether each namespace is dreamed once a day when it has new
    /// conversations. Default `true`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dream: Option<bool>,
    /// The time of day the daily dream is due, `HH:MM` in `timezone`.
    /// Default `04:00`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dream_at: Option<String>,
    /// The IANA time zone `dreamAt` is read in. Default `UTC`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timezone: Option<String>,
    /// Whether a namespace's new conversations are observed once they have
    /// gone quiet: what they add is appended to the namespace's journal, the
    /// same day. Default: as `dream`, so a store that keeps itself gets
    /// neither.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observe: Option<bool>,
    /// How many minutes a conversation has to be quiet before it is
    /// observed. Default `10`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observe_after_minutes: Option<u32>,
    /// Store-specific upkeep instructions passed to the observer, dreamer,
    /// and checker (e.g. taxonomy, domain status rules, pruning guidance).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
}

impl Upkeep {
    /// These settings over `under`: each field this one sets, and `under`'s
    /// for the rest.
    #[must_use]
    pub fn over(&self, under: &Upkeep) -> Upkeep {
        Upkeep {
            dream: self.dream.or(under.dream),
            dream_at: self.dream_at.clone().or_else(|| under.dream_at.clone()),
            timezone: self.timezone.clone().or_else(|| under.timezone.clone()),
            observe: self.observe.or(under.observe),
            observe_after_minutes: self.observe_after_minutes.or(under.observe_after_minutes),
            instructions: self
                .instructions
                .clone()
                .or_else(|| under.instructions.clone()),
        }
    }
}

/// What one run of the memory agents over a namespace does (§11c.3).
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "lowercase")]
pub enum DreamKind {
    /// Rewrites the namespace's documents from what they and the
    /// conversations say; checked for lost facts before it is applied.
    #[default]
    Dream,
    /// Appends what the conversations since the last run add to the
    /// namespace's journal, and changes nothing else.
    Observation,
}

impl DreamKind {
    /// The kind as it is stored and shown.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            DreamKind::Dream => "dream",
            DreamKind::Observation => "observation",
        }
    }

    /// The kind a stored value names; anything else is a dream, the kind
    /// every row had before observations.
    #[must_use]
    pub fn of(stored: &str) -> Self {
        if stored == "observation" {
            DreamKind::Observation
        } else {
            DreamKind::Dream
        }
    }
}

/// Where a namespace's journal lives (§11c.3): one document a day,
/// `journal/<yyyy-mm-dd>.md`.
pub const JOURNAL_DIR: &str = "journal";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_store_name_is_checked_and_kept() {
        assert_eq!(validate_store("team-notes").unwrap(), "team-notes");
        assert_eq!(validate_store("notes2").unwrap(), "notes2");
        for name in [
            "",
            "Notes",
            "notes_",
            "-notes",
            "notes-",
            "a/b",
            "notes ",
            ".versions",
            &"n".repeat(MAX_STORE_BYTES + 1),
        ] {
            assert!(validate_store(name).is_err(), "{name:?} should be refused");
        }
    }

    #[test]
    fn a_document_path_is_relative_and_cannot_escape() {
        assert_eq!(validate_path("notes/a.md").unwrap(), "notes/a.md");
        assert_eq!(validate_path("a.md").unwrap(), "a.md");
        for path in [
            "",
            "/a.md",
            "a.md/",
            "./a.md",
            "../a.md",
            "a/../b.md",
            "a//b.md",
            "a%2fb.md",
            "a b.md",
            "a\\b.md",
            "a?b.md",
            "a#b.md",
            &"a".repeat(MAX_PATH_BYTES + 1),
        ] {
            assert!(validate_path(path).is_err(), "{path:?} should be refused");
        }
    }

    #[test]
    fn a_list_prefix_keeps_one_trailing_slash() {
        assert_eq!(validate_prefix("").unwrap(), "");
        assert_eq!(validate_prefix("notes").unwrap(), "notes/");
        assert_eq!(validate_prefix("notes/").unwrap(), "notes/");
        assert_eq!(validate_prefix("notes/a.md").unwrap(), "notes/a.md/");
        assert!(validate_prefix("../notes").is_err());
    }

    #[test]
    fn a_mount_covers_the_whole_store() {
        assert_eq!(live_prefix("notes"), "memory/notes/");
        assert_eq!(live_key("notes", "", "a.md"), "memory/notes/a.md");
    }

    #[test]
    fn version_bodies_live_outside_every_store_prefix() {
        assert_eq!(version_prefix("notes"), "memory/.versions/notes/");
        assert_eq!(version_key("notes", "ab12"), "memory/.versions/notes/ab12");
        // A store's live prefix never covers the version bodies, so a grant
        // for one store cannot rewrite another document's history — nor its
        // own.
        for store in ["notes", ".versions"] {
            let live = format!("memory/{store}/");
            assert!(!version_prefix("notes").starts_with(&live) || store == ".versions");
        }
        assert!(validate_store(VERSIONS_SEGMENT).is_err());
    }

    #[test]
    fn the_pod_mount_list_names_every_store() {
        let mounts = vec![
            MemoryMount {
                store: "notes".to_owned(),
                access: MemoryAccess::Write,
                instructions: Some("Check it before you ask".to_owned()),
                description: None,
                scope: None,
            },
            MemoryMount {
                store: "policy".to_owned(),
                access: MemoryAccess::Read,
                instructions: None,
                description: None,
                scope: None,
            },
        ];
        let pods = vec![
            PodMount::new(&mounts[0], Some("What the team learned".to_owned())),
            PodMount::new(&mounts[1], None),
        ];
        let json = pod_mounts_json(&pods).unwrap();
        assert_eq!(
            json,
            r#"[{"store":"notes","path":"/memory/notes","access":"write","scope":"shared","description":"What the team learned","instructions":"Check it before you ask"},{"store":"policy","path":"/memory/policy","access":"read","scope":"shared"}]"#
        );
        assert_eq!(pod_mounts_json(&[]), None);
        let note = prompt_note(&mounts).unwrap();
        assert!(
            note.contains("`/memory/notes/` (read and write): Check it before you ask"),
            "{note}"
        );
        assert!(
            note.contains("`/memory/policy/` (read-only): no description"),
            "{note}"
        );
        for tool in [
            "`memory_search`",
            "`recall_search`",
            "`recall_list`",
            "`recall_read`",
            "`recall_query`",
        ] {
            assert!(note.contains(tool), "prompt_note missing {tool}: {note}");
        }
        assert_eq!(prompt_note(&[]), None);
    }

    #[test]
    fn a_mount_reads_the_fields_older_specs_wrote() {
        // `description` is the former name of `instructions`.
        let mount: MemoryMount = serde_json::from_str(
            r#"{"store":"notes","access":"read","description":"What the team learned"}"#,
        )
        .unwrap();
        assert_eq!(
            mount,
            MemoryMount {
                store: "notes".to_owned(),
                access: MemoryAccess::Read,
                instructions: None,
                description: Some("What the team learned".to_owned()),
                scope: None,
            }
        );
        assert_eq!(mount.guidance(), Some("What the team learned"));
        assert!(!mount.is_legacy_per_user());
        // `access` defaults to the writable mount.
        let bare: MemoryMount = serde_json::from_str(r#"{"store":"notes"}"#).unwrap();
        assert_eq!(bare.access, MemoryAccess::Write);
        // A revision compiled before `scope` was removed still reads, and
        // says what it was so nothing mounts it as a plain store.
        let legacy: MemoryMount =
            serde_json::from_str(r#"{"store":"notes","scope":"perUser"}"#).unwrap();
        assert!(legacy.is_legacy_per_user());
        let shared: MemoryMount =
            serde_json::from_str(r#"{"store":"notes","scope":"shared"}"#).unwrap();
        assert!(!shared.is_legacy_per_user());
    }

    #[test]
    fn an_attachment_is_a_name_or_a_name_with_more() {
        let list: Vec<MemoryAttachment> = serde_json::from_str(
            r#"["ada-personal", {"store": "handbook", "access": "read", "instructions": "House rules."}]"#,
        )
        .unwrap();
        assert_eq!(list[0].store(), "ada-personal");
        assert_eq!(list[0].access(), None);
        assert_eq!(list[0].instructions(), None);
        assert_eq!(list[1].store(), "handbook");
        assert_eq!(list[1].access(), Some(MemoryAccess::Read));
        assert_eq!(list[1].instructions(), Some("House rules."));
        validate_attachments(&list).unwrap();

        let twice: Vec<MemoryAttachment> =
            serde_json::from_str(r#"["notes", {"store": "notes"}]"#).unwrap();
        assert!(validate_attachments(&twice).is_err());
        let bad_name: Vec<MemoryAttachment> = serde_json::from_str(r#"["Not A Store"]"#).unwrap();
        assert!(validate_attachments(&bad_name).is_err());
        let long = MemoryAttachment::Full {
            store: "notes".to_owned(),
            access: None,
            instructions: Some("x".repeat(MAX_INSTRUCTIONS_BYTES + 1)),
        };
        assert!(validate_attachments(&[long]).is_err());
    }

    #[test]
    fn a_sync_report_round_trips() {
        let report = SyncRequest {
            changes: vec![
                SyncChange {
                    path: "a.md".to_owned(),
                    sha256: Some("ab12".to_owned()),
                    size_bytes: 12,
                    deleted: false,
                    base_sha256: None,
                },
                SyncChange {
                    path: "gone.md".to_owned(),
                    sha256: None,
                    size_bytes: 0,
                    deleted: true,
                    base_sha256: None,
                },
            ],
            known: None,
        };
        let json = serde_json::to_string(&report).unwrap();
        assert_eq!(
            json,
            r#"{"changes":[{"path":"a.md","sha256":"ab12","sizeBytes":12},{"path":"gone.md","deleted":true}]}"#
        );
        assert_eq!(serde_json::from_str::<SyncRequest>(&json).unwrap(), report);
    }
}
