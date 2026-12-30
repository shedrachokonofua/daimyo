//! What a snapshot and a sync of one mount see.
//!
//! A path outside the filter is invisible to both sides: a snapshot never
//! captures it and a sync never writes or deletes it. That is how build
//! outputs and caches (`target/`, `node_modules/`, …) survive a sync
//! untouched, and how a mount nested inside another (a `cache` at
//! `repo/target`) stays owned by its own mount.

use std::path::Path;

use daimyo_archive::journal::{has_excluded_workspace_ancestor, is_excluded_workspace_path};
use serde::{Deserialize, Serialize};

/// The exclusion policy of a mount.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Exclusions {
    /// The journal's reproducible build and cache directories at any depth
    /// (G16: `target`, `node_modules`, `.cache`, …) plus the harness
    /// `TMPDIR`. `.git` is included.
    #[default]
    Workspace,
    /// Nothing is excluded but nested mounts.
    None,
}

impl Exclusions {
    /// The stored name.
    pub fn as_str(self) -> &'static str {
        match self {
            Exclusions::Workspace => "workspace",
            Exclusions::None => "none",
        }
    }

    /// Parses the stored name.
    pub fn parse(s: &str) -> Option<Exclusions> {
        match s {
            "workspace" => Some(Exclusions::Workspace),
            "none" => Some(Exclusions::None),
            _ => None,
        }
    }
}

/// The paths one snapshot or sync covers.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Filter {
    /// The exclusion policy.
    pub exclusions: Exclusions,
    /// Root-relative paths owned by nested mounts; each is skipped with
    /// everything beneath it.
    pub nested: Vec<String>,
}

impl Filter {
    /// A filter with `exclusions` and no nested mounts.
    pub fn new(exclusions: Exclusions) -> Filter {
        Filter {
            exclusions,
            nested: Vec::new(),
        }
    }

    /// Whether the walk descends into the directory at `relative`.
    pub fn enters_dir(&self, relative: &str) -> bool {
        if self.is_nested(relative) {
            return false;
        }
        match self.exclusions {
            Exclusions::Workspace => !is_excluded_workspace_path(Path::new(relative)),
            Exclusions::None => true,
        }
    }

    /// Whether the file or link at `relative` is covered.
    pub fn covers_file(&self, relative: &str) -> bool {
        if self.is_nested(relative) {
            return false;
        }
        match self.exclusions {
            Exclusions::Workspace => !has_excluded_workspace_ancestor(Path::new(relative)),
            Exclusions::None => true,
        }
    }

    /// The tagged cache directory `path` marks, if this filter leaves such
    /// directories out: `<dir>/CACHEDIR.TAG` (<https://bford.info/cachedir/>),
    /// which cargo and others write whatever the directory is called. The
    /// root itself is never one.
    pub fn cache_tagged_by<'a>(&self, path: &'a str) -> Option<&'a str> {
        match self.exclusions {
            Exclusions::Workspace => path.strip_suffix("/CACHEDIR.TAG"),
            Exclusions::None => None,
        }
    }

    fn is_nested(&self, relative: &str) -> bool {
        self.nested.iter().any(|nested| {
            relative == nested
                || relative
                    .strip_prefix(nested.as_str())
                    .is_some_and(|rest| rest.starts_with('/'))
        })
    }
}

/// How a file that marks its directory as a cache begins.
pub const CACHE_TAG_SIGNATURE: &[u8] = b"Signature: 8a477f597d28d172789f06886806bc55";

/// Splits a workspace-relative path into its normal components, refusing
/// anything that could leave the root (`..`, absolute, empty, NUL).
pub fn clean_relative(path: &str) -> Option<Vec<&str>> {
    if path.is_empty() || path.starts_with('/') || path.contains('\0') {
        return None;
    }
    let parts: Vec<&str> = path
        .split('/')
        .filter(|p| !p.is_empty() && *p != ".")
        .collect();
    if parts.is_empty() || parts.contains(&"..") {
        return None;
    }
    Some(parts)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_outputs_and_nested_mounts_are_outside_and_git_is_inside() {
        let filter = Filter {
            exclusions: Exclusions::Workspace,
            nested: vec!["vendor/cache".into()],
        };
        assert!(filter.covers_file(".git/HEAD"));
        assert!(filter.enters_dir(".git/objects"));
        assert!(!filter.enters_dir("target"));
        assert!(!filter.covers_file("crates/x/target/debug/x"));
        assert!(filter.covers_file("scripts/build"));
        assert!(!filter.enters_dir("vendor/cache"));
        assert!(!filter.covers_file("vendor/cache/a"));
        assert!(filter.covers_file("vendor/cachet"));
        let none = Filter::new(Exclusions::None);
        assert!(none.enters_dir("target"));
    }

    #[test]
    fn relative_paths_stay_inside() {
        assert_eq!(clean_relative("a/./b"), Some(vec!["a", "b"]));
        assert!(clean_relative("../a").is_none());
        assert!(clean_relative("/a").is_none());
        assert!(clean_relative("a/../../b").is_none());
        assert!(clean_relative("").is_none());
    }
}
