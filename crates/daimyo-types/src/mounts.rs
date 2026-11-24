//! Volume mounts of an agent (§6.1, §11c.4): existing PersistentVolumeClaims
//! of the org's task namespace, mounted under `/mnt`.
//!
//! A mount is storage the cluster operator provisioned, not Daimyo: the
//! claim lives in the task pod's own namespace, and that namespace boundary
//! is the authorization. It is mounted outside `/workspace` on purpose, so
//! the journal and the workspace snapshot (§8.7, §11a.2) never walk it.

use serde::{Deserialize, Serialize};

/// The directory every mount sits under: a mount named `n` is `/mnt/n`.
pub const MOUNT_ROOT: &str = "/mnt";

/// The most mounts one agent declares (§17).
pub const MAX_MOUNTS: usize = 8;

/// The longest mount name: with the `mnt-` volume-name prefix the whole
/// stays inside the 63 characters a DNS-1123 label allows.
const MAX_NAME_CHARS: usize = 59;

/// Prefix of a mount's pod volume name. No other volume of a task pod
/// starts with it, so a mount can never take another volume's name.
pub const VOLUME_PREFIX: &str = "mnt-";

/// One mounted claim (§11c.4, `Agent.spec.mounts`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct AgentMount {
    /// The mount's name, a DNS label: the agent sees it at `/mnt/<name>`.
    pub name: String,
    /// Name of a PersistentVolumeClaim in the org's task namespace.
    pub claim: String,
    /// Whether the mount is read-only; `true` when omitted.
    #[serde(default = "read_only_default", skip_serializing_if = "is_true")]
    pub read_only: bool,
    /// A directory of the claim to mount instead of its root.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sub_path: Option<String>,
}

/// A mount is read-only unless it says otherwise.
fn read_only_default() -> bool {
    true
}

/// Whether `value` is the default, so it can be omitted from JSON.
fn is_true(value: &bool) -> bool {
    *value
}

impl AgentMount {
    /// Where the containers see the mount: `/mnt/<name>`.
    pub fn path(&self) -> String {
        format!("{MOUNT_ROOT}/{}", self.name)
    }

    /// The pod volume's name: `mnt-<name>`.
    pub fn volume_name(&self) -> String {
        format!("{VOLUME_PREFIX}{}", self.name)
    }
}

/// Checks an agent's mounts: at most [`MAX_MOUNTS`], each name a DNS label
/// used once, each claim a DNS subdomain, each `subPath` relative without
/// a `..` segment. `Err` names the first mount that fails and why.
pub fn validate_mounts(mounts: &[AgentMount]) -> Result<(), String> {
    if mounts.len() > MAX_MOUNTS {
        return Err(format!("an agent declares at most {MAX_MOUNTS} mounts"));
    }
    let mut seen = std::collections::BTreeSet::new();
    for mount in mounts {
        let name = mount.name.as_str();
        if name.len() > MAX_NAME_CHARS || !is_dns_label(name) {
            return Err(format!(
                "mount name {name:?} must be a DNS label of at most {MAX_NAME_CHARS} characters"
            ));
        }
        if !seen.insert(name) {
            return Err(format!("mount {name:?} is declared more than once"));
        }
        let claim = mount.claim.as_str();
        if claim.is_empty() || claim.len() > 253 || !claim.split('.').all(is_dns_label) {
            return Err(format!(
                "mount {name:?} claim {claim:?} must be a PersistentVolumeClaim name (a DNS subdomain)"
            ));
        }
        if let Some(sub_path) = &mount.sub_path
            && (sub_path.is_empty()
                || sub_path.starts_with('/')
                || sub_path.contains('\0')
                || sub_path
                    .split('/')
                    .any(|part| part.is_empty() || part == "." || part == ".."))
        {
            return Err(format!(
                "mount {name:?} subPath {sub_path:?} must be a relative path without empty, . or .. segments"
            ));
        }
    }
    Ok(())
}

/// Whether `label` is a DNS-1123 label: lowercase letters, digits and `-`,
/// starting and ending alphanumeric, at most 63 characters.
fn is_dns_label(label: &str) -> bool {
    let bytes = label.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 63
        && bytes.first().is_some_and(u8::is_ascii_alphanumeric)
        && bytes.last().is_some_and(u8::is_ascii_alphanumeric)
        && bytes
            .iter()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'-')
}

/// One mount as the pod's containers are told of it in `DAIMYO_MOUNTS`
/// (§13.3).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PodMount {
    /// The mount's name.
    pub name: String,
    /// Where it is mounted, `/mnt/<name>`.
    pub path: String,
    /// Whether it is read-only.
    pub read_only: bool,
}

/// The `DAIMYO_MOUNTS` value: a JSON list `[{"name", "path", "readOnly"}]`
/// (§13.3). Empty yields `None`, so an agent without mounts has no variable.
pub fn mounts_json(mounts: &[AgentMount]) -> Option<String> {
    if mounts.is_empty() {
        return None;
    }
    let listed: Vec<PodMount> = mounts
        .iter()
        .map(|mount| PodMount {
            name: mount.name.clone(),
            path: mount.path(),
            read_only: mount.read_only,
        })
        .collect();
    Some(serde_json::to_string(&listed).expect("mounts serialize"))
}

/// The note appended to a harness agent's system prompt (§11c.4), so a CLI
/// that reads no Daimyo contract still knows the directories exist, which
/// are read-only, and that they are not part of the workspace.
pub fn prompt_note(mounts: &[AgentMount]) -> Option<String> {
    if mounts.is_empty() {
        return None;
    }
    let mut note = String::from(
        "\n\n# Mounts\n\nThese directories are mounted storage outside the workspace: they are \
         not saved with it, and a tool that takes a workspace file also takes a path under \
         them.\n",
    );
    for mount in mounts {
        let access = if mount.read_only {
            "read-only"
        } else {
            "read and write"
        };
        note.push_str(&format!("\n- `{}/` ({access})", mount.path()));
    }
    Some(note)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mount(name: &str) -> AgentMount {
        AgentMount {
            name: name.to_owned(),
            claim: "media-library".to_owned(),
            read_only: true,
            sub_path: None,
        }
    }

    #[test]
    fn a_mount_is_read_only_unless_it_says_otherwise() {
        let bare: AgentMount =
            serde_json::from_str(r#"{"name":"media","claim":"media-library"}"#).unwrap();
        assert_eq!(bare, mount("media"));
        assert_eq!(
            serde_json::to_string(&bare).unwrap(),
            r#"{"name":"media","claim":"media-library"}"#
        );
        let writable: AgentMount = serde_json::from_str(
            r#"{"name":"out","claim":"exports","readOnly":false,"subPath":"agents/a"}"#,
        )
        .unwrap();
        assert!(!writable.read_only);
        assert_eq!(writable.sub_path.as_deref(), Some("agents/a"));
        assert_eq!(writable.path(), "/mnt/out");
        assert_eq!(writable.volume_name(), "mnt-out");
    }

    #[test]
    fn names_claims_and_sub_paths_are_validated() {
        assert!(validate_mounts(&[mount("media"), mount("books-2")]).is_ok());
        assert!(validate_mounts(&[mount("media"), mount("media")]).is_err());
        for name in ["", "Media", "-a", "a-", "a/b", "a.b", &"a".repeat(60)] {
            assert!(validate_mounts(&[mount(name)]).is_err(), "{name:?}");
        }
        for claim in ["", "Media", "a..b", "a/b"] {
            let mut bad = mount("media");
            bad.claim = claim.to_owned();
            assert!(validate_mounts(&[bad]).is_err(), "{claim:?}");
        }
        for sub_path in ["", "/abs", "a/../b", "..", "a//b", "./a"] {
            let mut bad = mount("media");
            bad.sub_path = Some(sub_path.to_owned());
            assert!(validate_mounts(&[bad]).is_err(), "{sub_path:?}");
        }
        let many: Vec<AgentMount> = (0..=MAX_MOUNTS).map(|n| mount(&format!("m{n}"))).collect();
        assert!(validate_mounts(&many).is_err());
    }

    #[test]
    fn the_environment_value_and_the_prompt_note_name_each_mount() {
        let mut out = mount("out");
        out.read_only = false;
        assert_eq!(
            mounts_json(&[mount("media"), out.clone()]).unwrap(),
            r#"[{"name":"media","path":"/mnt/media","readOnly":true},{"name":"out","path":"/mnt/out","readOnly":false}]"#
        );
        assert_eq!(mounts_json(&[]), None);
        let note = prompt_note(&[mount("media"), out]).unwrap();
        assert!(note.contains("`/mnt/media/` (read-only)"), "{note}");
        assert!(note.contains("`/mnt/out/` (read and write)"), "{note}");
        assert_eq!(prompt_note(&[]), None);
    }
}
