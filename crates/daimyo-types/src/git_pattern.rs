//! Validated Git repository grant patterns and smart-HTTP paths.

/// A single project or every project below a namespace (including subgroups).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RepoPattern {
    /// An exact project path, without the `.git` suffix.
    Exact(String),
    /// A namespace path, without the trailing `/*`.
    Group(String),
}

impl RepoPattern {
    /// Parse a GitLab path, optionally ending in a whole-segment wildcard.
    pub fn parse(s: &str) -> Result<Self, String> {
        let (path, group) = s.strip_suffix("/*").map_or((s, false), |p| (p, true));
        if !valid_repo(path) {
            return Err(format!("invalid git repository pattern {s:?}"));
        }
        Ok(if group {
            Self::Group(path.to_owned())
        } else {
            Self::Exact(path.to_owned())
        })
    }

    /// Whether this pattern is a group wildcard (`ns/*`).
    pub fn is_wildcard(&self) -> bool {
        matches!(self, Self::Group(_))
    }

    /// Match a repository path that has already been validated.
    pub fn matches_repo(&self, repo: &str) -> bool {
        match self {
            Self::Exact(path) => path == repo,
            Self::Group(path) => below(repo, path),
        }
    }

    /// Whether every repository in this pattern is permitted by `allowed`.
    pub fn within(&self, allowed: &RepoPattern) -> bool {
        match (self, allowed) {
            (Self::Exact(path), _) => allowed.matches_repo(path),
            (Self::Group(path), Self::Group(parent)) => path == parent || below(path, parent),
            (Self::Group(_), Self::Exact(_)) => false,
        }
    }
}

fn below(path: &str, parent: &str) -> bool {
    path.strip_prefix(parent)
        .is_some_and(|rest| rest.starts_with('/') && rest.len() > 1)
}

fn valid_repo(path: &str) -> bool {
    path.split('/').all(|segment| {
        !segment.is_empty()
            && !segment.starts_with(['.', '-'])
            && !segment.ends_with(".git")
            && !segment.ends_with(".atom")
            && segment
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
    })
}

/// Split `/<repo>.git/<rest>`, rejecting escaped or malformed repository paths.
pub fn split_git_path(path: &str) -> Option<(&str, &str)> {
    if path.contains('%') || path.contains("//") || path.split('/').any(|s| s == "..") {
        return None;
    }
    let (repo, rest) = path.strip_prefix('/')?.split_once(".git/")?;
    if !valid_repo(repo) || rest.is_empty() || rest.contains(".git") {
        return None;
    }
    Some((repo, rest))
}

/// A validated Git ref pattern for scoped write grants (decision 137, §8.6).
///
/// Accepts fully qualified literal refs (`refs/heads/feature/x`) or a single
/// terminal `/*` after a non-empty namespace (`refs/heads/*`,
/// `refs/heads/cicada/*`).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum RefPattern {
    /// An exact fully qualified ref name, e.g. `refs/heads/cicada/v2/action-42`.
    Literal(String),
    /// A namespace prefix ending in `/`, e.g. `refs/heads/cicada/` for `refs/heads/cicada/*`.
    Prefix(String),
}

impl RefPattern {
    /// Parses a scoped write ref pattern.
    pub fn parse(s: &str) -> Result<Self, String> {
        if !s.starts_with("refs/") {
            return Err(format!("git ref {s:?} must start with \"refs/\""));
        }
        if s.bytes().any(|b| b.is_ascii_control() || b == b' ')
            || s.contains("..")
            || s.contains("@{")
            || s.contains("//")
            || s.contains(['\\', '?', '[', '~', '^', ':'])
            || s.ends_with('/')
            || s.ends_with('.')
        {
            return Err(format!("invalid git ref pattern {s:?}"));
        }
        if let Some(prefix) = s.strip_suffix("/*") {
            if prefix.contains('*') {
                return Err(format!(
                    "git ref pattern {s:?} may only use a single terminal /* wildcard"
                ));
            }
            // Require at least `refs/<namespace>/*` (two segments before `/*`).
            let rest = prefix.strip_prefix("refs/").unwrap_or("");
            if rest.is_empty() || !valid_ref_segments(rest) {
                return Err(format!(
                    "git ref wildcard {s:?} must follow a non-empty namespace (e.g. refs/heads/*)"
                ));
            }
            return Ok(Self::Prefix(format!("{prefix}/")));
        }
        if s.contains('*') {
            return Err(format!(
                "git ref pattern {s:?} may only use a single terminal /* wildcard"
            ));
        }
        let rest = s.strip_prefix("refs/").unwrap_or("");
        // Literal ref needs at least `refs/<namespace>/<name>`.
        if !rest.contains('/') || !valid_ref_segments(rest) {
            return Err(format!(
                "literal git ref {s:?} must be fully qualified (e.g. refs/heads/main)"
            ));
        }
        Ok(Self::Literal(s.to_owned()))
    }

    /// Whether this pattern is a literal ref (not a wildcard prefix).
    pub fn is_literal(&self) -> bool {
        matches!(self, Self::Literal(_))
    }

    /// Whether `refname` is permitted by this pattern.
    pub fn matches_ref(&self, refname: &str) -> bool {
        if !valid_literal_ref(refname) {
            return false;
        }
        match self {
            Self::Literal(exact) => exact == refname,
            Self::Prefix(prefix) => refname.starts_with(prefix) && refname.len() > prefix.len(),
        }
    }

    /// Whether every ref matched by `self` is also matched by `allowed`.
    pub fn within(&self, allowed: &RefPattern) -> bool {
        match (self, allowed) {
            (Self::Literal(child), Self::Literal(parent)) => child == parent,
            (Self::Literal(child), Self::Prefix(parent)) => {
                child.starts_with(parent) && child.len() > parent.len()
            }
            (Self::Prefix(child), Self::Prefix(parent)) => {
                child == parent || child.starts_with(parent)
            }
            (Self::Prefix(_), Self::Literal(_)) => false,
        }
    }

    /// Whether `self` and `other` can match any common ref (§8.6 ambiguity check).
    pub fn overlaps(&self, other: &RefPattern) -> bool {
        self.within(other) || other.within(self)
    }
}

fn valid_ref_segments(rest: &str) -> bool {
    rest.split('/').all(|seg| {
        !seg.is_empty()
            && !seg.starts_with('.')
            && !seg.ends_with('.')
            && !seg.ends_with(".lock")
            && seg != "@"
    })
}

/// Validates a concrete ref name sent on a Git push.
pub fn valid_literal_ref(s: &str) -> bool {
    RefPattern::parse(s).is_ok_and(|p| p.is_literal())
}

/// Validates an `expectedOldSha` commit hash (40 or 64 hex chars, non-zero).
pub fn validate_expected_old_sha(sha: &str) -> Result<(), String> {
    let valid_len = sha.len() == 40 || sha.len() == 64;
    if !valid_len || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(format!(
            "expectedOldSha {sha:?} must be 40 (or 64) hex characters"
        ));
    }
    if sha.bytes().all(|b| b == b'0') {
        return Err("expectedOldSha must not be the all-zero OID".to_owned());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pattern_syntax() {
        for pattern in ["so/x", "so/sub/x", "so/*", "so/sub/*", "so/a-b_c.d"] {
            assert!(RepoPattern::parse(pattern).is_ok(), "{pattern}");
        }
        for pattern in [
            "*",
            "so/*/x",
            "so/x*",
            "so/.x",
            "so/x.git",
            "../x",
            "so//x",
            "",
            "so/-x",
            "so/x.atom",
            "so/x%20",
            "so/..",
            "so/x/",
        ] {
            assert!(RepoPattern::parse(pattern).is_err(), "{pattern}");
        }
    }

    #[test]
    fn containment_and_matching_respect_namespace_boundaries() {
        let group = RepoPattern::parse("so/*").unwrap();
        for pattern in ["so/x", "so/sub/*", "so/*"] {
            assert!(RepoPattern::parse(pattern).unwrap().within(&group));
        }
        for pattern in ["so2/x", "so", "other/*"] {
            assert!(!RepoPattern::parse(pattern).unwrap().within(&group));
        }
        assert!(group.matches_repo("so/sub/x"));
        assert!(!group.matches_repo("so2/x"));
        assert!(!group.matches_repo("so"));
        let exact = RepoPattern::parse("so/x").unwrap();
        assert!(exact.within(&exact));
        assert!(!group.within(&exact));
        assert!(!RepoPattern::parse("so/x/y").unwrap().within(&exact));
    }

    #[test]
    fn git_paths_are_strict() {
        assert_eq!(
            split_git_path("/so/sub/b.git/info/refs"),
            Some(("so/sub/b", "info/refs"))
        );
        for path in [
            "so/a.git/info/refs",
            "/so/../x.git/info/refs",
            "/so/%2e%2e/x.git/info/refs",
            "/so//x.git/info/refs",
            "/so/a.git/../b.git/info/refs",
            "/so/a.git/b.git/info/refs",
            "/so/a.git",
            "/so/.x.git/info/refs",
        ] {
            assert_eq!(split_git_path(path), None, "{path}");
        }
    }
}
