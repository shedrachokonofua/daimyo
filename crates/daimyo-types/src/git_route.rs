//! Git smart-HTTP route rules shared by every Git proxy (§9.1, decision 137).
//!
//! The sidecar's loopback git port, the server's `/v1/git/` route and
//! molecule's `GrantGit` remote all decide the same two questions from the
//! same grant fields: which smart-HTTP requests a git grant forwards
//! ([`route_allows`]), and which ref updates a scoped write grant accepts
//! ([`GitGrantRule::check_command`]). Keeping both here means a grant never
//! means one thing on a pod and another on the server.

use crate::crd::GitAccess;
use crate::git_pattern::{RefPattern, RepoPattern, split_git_path, validate_expected_old_sha};
use crate::git_receive::{CommandBlock, PUSH_OPTIONS_REFUSED, validate_receive_pack_updates};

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

/// One restriction a write grant can set. A runtime that accepts a restricted
/// grant must enforce every restriction the grant sets; molecule runners report
/// theirs in `/healthz`, so the wire names are the grant field names.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum GitRestriction {
    /// `refs`: the ref allowlist.
    Refs,
    /// `expectedOldSha`: compare-and-update.
    ExpectedOldSha,
    /// `fastForwardOnly`: no history rewrites.
    FastForwardOnly,
    /// `allowPushOptions: false`.
    PushOptions,
}

impl GitRestriction {
    /// Every restriction.
    pub const ALL: [Self; 4] = [
        Self::Refs,
        Self::ExpectedOldSha,
        Self::FastForwardOnly,
        Self::PushOptions,
    ];

    /// The grant field that sets this restriction.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Refs => "refs",
            Self::ExpectedOldSha => "expectedOldSha",
            Self::FastForwardOnly => "fastForwardOnly",
            Self::PushOptions => "allowPushOptions",
        }
    }

    /// The restriction a wire name denotes; `None` for a name this release
    /// does not know.
    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|r| r.as_str() == name)
    }
}

/// Restrictions as one comma-separated list of grant field names.
pub fn restriction_names(restrictions: &std::collections::BTreeSet<GitRestriction>) -> String {
    restrictions
        .iter()
        .map(|r| r.as_str())
        .collect::<Vec<_>>()
        .join(", ")
}

/// What each live molecule runner reports it enforces, one set per runner.
/// A workload runs on one runner, so reports are never combined.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RunnerGitSupport(pub Vec<std::collections::BTreeSet<GitRestriction>>);

impl RunnerGitSupport {
    /// The restrictions in `required` that keep every runner from taking the
    /// workload: empty when one runner reports all of them, otherwise the
    /// smallest set any runner lacks, or all of `required` with no runner.
    pub fn missing(
        &self,
        required: &std::collections::BTreeSet<GitRestriction>,
    ) -> std::collections::BTreeSet<GitRestriction> {
        if required.is_empty() {
            return Default::default();
        }
        self.0
            .iter()
            .map(|reported| required.difference(reported).copied().collect())
            .min_by_key(std::collections::BTreeSet::len)
            .unwrap_or_else(|| required.clone())
    }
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
    /// Whether Git push options (`push-options` capability on
    /// `git-receive-pack`) are allowed. Defaults to `true` when omitted.
    pub allow_push_options: bool,
}

impl GitGrantRule {
    /// Parses a git grant's fields, refusing the shapes compile and admission
    /// refuse: a ref scope on a read grant, an empty ref list or a scope on a
    /// namespace pattern, a malformed ref pattern, an `expectedOldSha`
    /// that is malformed or not paired with exactly one literal ref, and
    /// `allowPushOptions` on a read grant.
    pub fn parse(
        repo: &str,
        access: GitAccess,
        refs: Option<&[String]>,
        expected_old_sha: Option<&str>,
        fast_forward_only: bool,
        allow_push_options: Option<bool>,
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
        if allow_push_options.is_some() && access != GitAccess::Write {
            return Err("git grant allowPushOptions requires write access".to_owned());
        }
        Ok(Self {
            pattern,
            access,
            refs,
            expected_old_sha: expected_old_sha.map(str::to_owned),
            fast_forward_only,
            allow_push_options: allow_push_options.unwrap_or(true),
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
            allow_push_options,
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
            *allow_push_options,
        ))
    }

    /// Whether this grant forwards `request` at all (repository and access).
    pub fn allows(&self, request: &GitRequest<'_>) -> bool {
        self.pattern.matches_repo(request.repo) && !(request.push && self.access == GitAccess::Read)
    }

    /// The restrictions this grant sets.
    pub fn restrictions(&self) -> std::collections::BTreeSet<GitRestriction> {
        [
            (self.refs.is_some(), GitRestriction::Refs),
            (
                self.expected_old_sha.is_some(),
                GitRestriction::ExpectedOldSha,
            ),
            (self.fast_forward_only, GitRestriction::FastForwardOnly),
            (!self.allow_push_options, GitRestriction::PushOptions),
        ]
        .into_iter()
        .filter_map(|(set, restriction)| set.then_some(restriction))
        .collect()
    }

    /// Whether a push must have its command block checked.
    pub fn is_scoped(&self) -> bool {
        !self.restrictions().is_empty()
    }

    /// Checks a push's command block. A proxy that never sees the pushed
    /// history cannot prove ancestry, so `fastForwardOnly` refuses every push
    /// here; see [`Self::check_fast_forward`].
    pub fn check_command(&self, block: &CommandBlock) -> Result<(), String> {
        if self.fast_forward_only {
            return Err(
                "git fastForwardOnly cannot be enforced without ancestry verification".to_owned(),
            );
        }
        self.check_fields(block)
    }

    /// Checks a push for a proxy that holds the pushed history: every check of
    /// [`Self::check_command`], and for `fastForwardOnly` no deletion and,
    /// for each update of an existing ref, `descends(old, new)`.
    pub fn check_fast_forward(
        &self,
        block: &CommandBlock,
        descends: impl Fn(&str, &str) -> Result<(), String>,
    ) -> Result<(), String> {
        self.check_fields(block)?;
        if !self.fast_forward_only {
            return Ok(());
        }
        for update in &block.updates {
            if update.is_delete() {
                return Err(format!(
                    "git fastForwardOnly refuses deleting {}",
                    update.refname
                ));
            }
            if !update.is_create() {
                descends(&update.old_oid, &update.new_oid)?;
            }
        }
        Ok(())
    }

    fn check_fields(&self, block: &CommandBlock) -> Result<(), String> {
        if !self.allow_push_options && block.push_options {
            return Err(PUSH_OPTIONS_REFUSED.to_owned());
        }
        validate_receive_pack_updates(
            &block.updates,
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
        use crate::git_receive::RefUpdate;

        let refs = vec!["refs/heads/cicada/a-1".to_owned()];
        let rule = GitGrantRule::parse("so/app", GitAccess::Write, Some(&refs), None, false, None)
            .unwrap();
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
        let cmd = |update: RefUpdate, push_options: bool| CommandBlock {
            updates: vec![update],
            push_options,
        };
        assert!(rule.check_command(&cmd(ok.clone(), false)).is_ok());
        assert!(rule.check_command(&cmd(ok.clone(), true)).is_ok());
        assert!(rule.check_command(&cmd(sibling, false)).is_err());

        let cas = GitGrantRule::parse(
            "so/app",
            GitAccess::Write,
            Some(&refs),
            Some(OLD),
            false,
            None,
        )
        .unwrap();
        assert!(cas.check_command(&cmd(ok.clone(), false)).is_ok());
        let stale = RefUpdate {
            old_oid: NEW.into(),
            ..ok.clone()
        };
        assert!(cas.check_command(&cmd(stale, false)).is_err());

        let ff =
            GitGrantRule::parse("so/app", GitAccess::Write, Some(&refs), None, true, None).unwrap();
        assert!(ff.check_command(&cmd(ok.clone(), false)).is_err());

        // allowPushOptions: false scopes even an unscoped-ref write grant.
        let no_opts =
            GitGrantRule::parse("so/*", GitAccess::Write, None, None, false, Some(false)).unwrap();
        assert!(no_opts.is_scoped());
        assert!(no_opts.check_command(&cmd(ok.clone(), false)).is_ok());
        assert_eq!(
            no_opts.check_command(&cmd(ok.clone(), true)).unwrap_err(),
            PUSH_OPTIONS_REFUSED
        );

        let allow_opts =
            GitGrantRule::parse("so/*", GitAccess::Write, None, None, false, Some(true)).unwrap();
        assert!(!allow_opts.is_scoped());
        assert!(allow_opts.check_command(&cmd(ok, true)).is_ok());

        // Shapes compile refuses are refused here too.
        assert!(
            GitGrantRule::parse("so/app", GitAccess::Read, Some(&refs), None, false, None).is_err()
        );
        assert!(
            GitGrantRule::parse("so/*", GitAccess::Write, Some(&refs), None, false, None).is_err()
        );
        assert!(
            GitGrantRule::parse("so/app", GitAccess::Write, Some(&[]), None, false, None).is_err()
        );
        assert!(
            GitGrantRule::parse("so/app", GitAccess::Write, None, Some(OLD), false, None).is_err()
        );
        assert!(
            GitGrantRule::parse("so/app", GitAccess::Read, None, None, false, Some(false)).is_err()
        );
        let unscoped =
            GitGrantRule::parse("so/*", GitAccess::Write, None, None, false, None).unwrap();
        assert!(!unscoped.is_scoped());
    }
}
