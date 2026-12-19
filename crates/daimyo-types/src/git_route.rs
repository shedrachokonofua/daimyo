//! Git smart-HTTP route rules shared by every Git proxy (§9.1, decision 137).
//!
//! The sidecar's loopback git port, the server's `/v1/git/` route and
//! molecule's `GrantGit` remote all decide the same two questions from the
//! same grant fields: which smart-HTTP requests a git grant forwards
//! ([`route_allows`]), and which ref updates a scoped write grant accepts
//! ([`GitGrantRule::check_updates`]). Keeping both here means a grant never
//! means one thing on a pod and another on the server.

use crate::crd::GitAccess;
use crate::git_pattern::{RefPattern, RepoPattern, split_git_path, validate_expected_old_sha};
use crate::git_receive::{RefUpdate, validate_receive_pack_updates};

/// The three smart-HTTP endpoints a git grant forwards.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GitEndpoint {
    /// `GET /<repo>.git/info/refs?service=...` (ref advertisement).
    InfoRefs,
    /// `POST /<repo>.git/git-upload-pack` (fetch, protocol v0/v1/v2).
    UploadPack,
    /// `POST /<repo>.git/git-receive-pack` (push).
    ReceivePack,
}

/// One classified smart-HTTP request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GitRequest<'a> {
    /// The `<group>/<project>` repository path, without `.git`.
    pub repo: &'a str,
    /// The endpoint addressed.
    pub endpoint: GitEndpoint,
    /// Whether the request is part of a push: `git-receive-pack`, or a ref
    /// advertisement asking for any service but `git-upload-pack`.
    pub push: bool,
}

/// Classifies `path` (and its `query`) as a smart-HTTP request, or `None`
/// when the path is not exactly `/<repo>.git/{info/refs,git-upload-pack,git-receive-pack}`
/// for a valid, unescaped repository path. Matching is case-sensitive.
pub fn classify<'a>(path: &'a str, query: Option<&str>) -> Option<GitRequest<'a>> {
    let (repo, service) = split_git_path(path)?;
    let endpoint = match service {
        "info/refs" => GitEndpoint::InfoRefs,
        "git-upload-pack" => GitEndpoint::UploadPack,
        "git-receive-pack" => GitEndpoint::ReceivePack,
        _ => return None,
    };
    let push = endpoint == GitEndpoint::ReceivePack || query.is_some_and(requests_push);
    Some(GitRequest {
        repo,
        endpoint,
        push,
    })
}

/// Whether a git query asks for anything but the fetch service.
///
/// `git http-backend` reads `service` wherever it sits in the query and
/// percent-decodes it, so every `service` parameter is decoded and checked;
/// only `git-upload-pack` is a read.
pub fn requests_push(query: &str) -> bool {
    url::form_urlencoded::parse(query.as_bytes())
        .any(|(key, value)| key == "service" && value != "git-upload-pack")
}

/// Whether a git grant for `pattern` with `access` forwards `path?query`
/// (the sidecar's `PathRule::Git` rule, §9.1): a valid smart-HTTP path for
/// a repository the pattern matches, and never a push for `access: read`.
pub fn route_allows(
    pattern: &RepoPattern,
    access: GitAccess,
    path: &str,
    query: Option<&str>,
) -> bool {
    let Some(request) = classify(path, query) else {
        return false;
    };
    pattern.matches_repo(request.repo) && !(request.push && access == GitAccess::Read)
}

/// One git grant's rules, parsed and validated once (§9.1, decision 137).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GitGrantRule {
    /// `<group>/<project>` repository or `<group>/*` namespace.
    pub pattern: RepoPattern,
    /// Whether the grant may push.
    pub access: GitAccess,
    /// Optional write ref allowlist enforced on `git-receive-pack`.
    pub refs: Option<Vec<RefPattern>>,
    /// Optional required old commit SHA for single-ref compare-and-update pushes.
    pub expected_old_sha: Option<String>,
    /// Require fast-forward updates on the scoped ref.
    pub fast_forward_only: bool,
}

impl GitGrantRule {
    /// Parses a git grant's fields, refusing the shapes compile and admission
    /// refuse: a ref scope on a read grant, an empty ref list or a scope on a
    /// namespace pattern, a malformed ref pattern, and an `expectedOldSha`
    /// that is malformed or not paired with exactly one literal ref.
    pub fn parse(
        repo: &str,
        access: GitAccess,
        refs: Option<&[String]>,
        expected_old_sha: Option<&str>,
        fast_forward_only: bool,
    ) -> Result<Self, String> {
        let pattern = RepoPattern::parse(repo)?;
        let refs = match refs {
            Some(list) => {
                if access != GitAccess::Write || list.is_empty() || pattern.is_wildcard() {
                    return Err("git grant has invalid ref scope".to_owned());
                }
                Some(
                    list.iter()
                        .map(|raw| RefPattern::parse(raw))
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(|_| "git grant ref pattern is invalid".to_owned())?,
                )
            }
            None => None,
        };
        if let Some(sha) = expected_old_sha
            && (validate_expected_old_sha(sha).is_err()
                || !refs
                    .as_ref()
                    .is_some_and(|r| r.len() == 1 && r[0].is_literal()))
        {
            return Err("git grant has invalid expectedOldSha".to_owned());
        }
        Ok(Self {
            pattern,
            access,
            refs,
            expected_old_sha: expected_old_sha.map(str::to_owned),
            fast_forward_only,
        })
    }

    /// Parses an issued `git` grant, or `None` for any other kind.
    pub fn from_issued(grant: &crate::grants::IssuedGrant) -> Option<Result<Self, String>> {
        let crate::grants::IssuedGrant::Git {
            repo,
            access,
            refs,
            expected_old_sha,
            fast_forward_only,
            ..
        } = grant
        else {
            return None;
        };
        Some(Self::parse(
            repo,
            *access,
            refs.as_deref(),
            expected_old_sha.as_deref(),
            *fast_forward_only,
        ))
    }

    /// Whether this grant forwards `request` at all (repository and access).
    pub fn allows(&self, request: &GitRequest<'_>) -> bool {
        self.pattern.matches_repo(request.repo) && !(request.push && self.access == GitAccess::Read)
    }

    /// Whether pushes under this grant must have their ref updates checked.
    pub fn is_scoped(&self) -> bool {
        self.refs.is_some() || self.expected_old_sha.is_some() || self.fast_forward_only
    }

    /// Checks the ref updates of one `git-receive-pack` request against this
    /// grant. `fastForwardOnly` cannot be proven by a proxy that never sees
    /// the ancestry, so a grant carrying it refuses every push.
    pub fn check_updates(&self, updates: &[RefUpdate]) -> Result<(), String> {
        if self.fast_forward_only {
            return Err(
                "git fastForwardOnly cannot be enforced without ancestry verification".to_owned(),
            );
        }
        validate_receive_pack_updates(
            updates,
            self.refs.as_deref(),
            self.expected_old_sha.as_deref(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const OLD: &str = "1111111111111111111111111111111111111111";
    const NEW: &str = "2222222222222222222222222222222222222222";

    #[test]
    fn classifies_only_the_three_smart_http_endpoints() {
        let info = classify("/so/app.git/info/refs", Some("service=git-upload-pack")).unwrap();
        assert_eq!(info.repo, "so/app");
        assert_eq!(info.endpoint, GitEndpoint::InfoRefs);
        assert!(!info.push);
        let push_ad = classify("/so/app.git/info/refs", Some("service=git-receive-pack")).unwrap();
        assert!(push_ad.push);
        let encoded =
            classify("/so/app.git/info/refs", Some("service=git-receive%2Dpack")).unwrap();
        assert!(encoded.push);
        assert!(classify("/so/app.git/git-receive-pack", None).unwrap().push);
        assert!(!classify("/so/app.git/git-upload-pack", None).unwrap().push);
        assert!(classify("/so/app.git/HEAD", None).is_none());
        assert!(classify("/so/app.git/objects/info/packs", None).is_none());
        assert!(classify("/so/%61pp.git/info/refs", None).is_none());
        assert!(classify("/so/../x.git/info/refs", None).is_none());
    }

    #[test]
    fn read_grants_refuse_every_push_shape() {
        let pattern = RepoPattern::parse("so/*").unwrap();
        assert!(route_allows(
            &pattern,
            GitAccess::Read,
            "/so/app.git/git-upload-pack",
            None
        ));
        assert!(!route_allows(
            &pattern,
            GitAccess::Read,
            "/so/app.git/git-receive-pack",
            None
        ));
        assert!(!route_allows(
            &pattern,
            GitAccess::Read,
            "/so/app.git/info/refs",
            Some("service=git-receive-pack")
        ));
        assert!(route_allows(
            &pattern,
            GitAccess::Write,
            "/so/app.git/info/refs",
            Some("service=git-receive-pack")
        ));
        assert!(!route_allows(
            &pattern,
            GitAccess::Write,
            "/other/app.git/info/refs",
            None
        ));
    }

    #[test]
    fn parses_and_enforces_scoped_write_grants() {
        let refs = vec!["refs/heads/cicada/a-1".to_owned()];
        let rule =
            GitGrantRule::parse("so/app", GitAccess::Write, Some(&refs), None, false).unwrap();
        assert!(rule.is_scoped());
        let ok = RefUpdate {
            old_oid: OLD.into(),
            new_oid: NEW.into(),
            refname: "refs/heads/cicada/a-1".into(),
        };
        let sibling = RefUpdate {
            refname: "refs/heads/cicada/a-2".into(),
            ..ok.clone()
        };
        assert!(rule.check_updates(std::slice::from_ref(&ok)).is_ok());
        assert!(rule.check_updates(&[sibling]).is_err());

        let cas =
            GitGrantRule::parse("so/app", GitAccess::Write, Some(&refs), Some(OLD), false).unwrap();
        assert!(cas.check_updates(std::slice::from_ref(&ok)).is_ok());
        let stale = RefUpdate {
            old_oid: NEW.into(),
            ..ok.clone()
        };
        assert!(cas.check_updates(&[stale]).is_err());

        let ff = GitGrantRule::parse("so/app", GitAccess::Write, Some(&refs), None, true).unwrap();
        assert!(ff.check_updates(&[ok]).is_err());

        // Shapes compile refuses are refused here too.
        assert!(GitGrantRule::parse("so/app", GitAccess::Read, Some(&refs), None, false).is_err());
        assert!(GitGrantRule::parse("so/*", GitAccess::Write, Some(&refs), None, false).is_err());
        assert!(GitGrantRule::parse("so/app", GitAccess::Write, Some(&[]), None, false).is_err());
        assert!(GitGrantRule::parse("so/app", GitAccess::Write, None, Some(OLD), false).is_err());
        let unscoped = GitGrantRule::parse("so/*", GitAccess::Write, None, None, false).unwrap();
        assert!(!unscoped.is_scoped());
    }
}
