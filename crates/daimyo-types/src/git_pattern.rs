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
