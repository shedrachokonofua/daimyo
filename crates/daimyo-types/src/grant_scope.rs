//! Narrow-only grant projection and deterministic effective-grant digest (§8.6).
//!
//! At task, session, turn, or swarm admission, a caller may supply `grantScope`
//! naming the subset of grants retained from the pinned ceiling (the revision's
//! declared grants, or a session's narrowed ceiling). Every retained entry must
//! match a ceiling grant by name and kind and must strictly equal or narrow
//! every constraint; unrecognized or widened entries fail closed.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::crd::{
    GitAccess, GitGrant, GrantSpec, HttpGrant, KubernetesGrant, McpGrant, ModelGrant, S3Access,
    S3Grant, TunnelGrant,
};
use crate::git_pattern::RefPattern;
use crate::git_route::GitRestriction;

/// The restrictions the write grants in `grants` set: what a runtime must
/// enforce before it may hold them.
pub fn git_restrictions_spec(grants: &[GrantSpec]) -> BTreeSet<GitRestriction> {
    let mut found = BTreeSet::new();
    for git in grants.iter().filter_map(|grant| grant.git.as_ref()) {
        if git.access != GitAccess::Write {
            continue;
        }
        found.extend(
            [
                (git.refs.is_some(), GitRestriction::Refs),
                (
                    git.expected_old_sha.is_some(),
                    GitRestriction::ExpectedOldSha,
                ),
                (git.fast_forward_only, GitRestriction::FastForwardOnly),
                (
                    git.allow_push_options == Some(false),
                    GitRestriction::PushOptions,
                ),
            ]
            .into_iter()
            .filter_map(|(set, restriction)| set.then_some(restriction)),
        );
    }
    found
}

/// Whether any write grant in `grants` is restricted.
pub fn has_scoped_git_write_spec(grants: &[GrantSpec]) -> bool {
    !git_restrictions_spec(grants).is_empty()
}

/// Validates `requested` as a narrow-only projection of `ceiling`.
///
/// Omitted ceiling entries are dropped; an empty `requested` slice retains no
/// grants. Returns the retained grants sorted by `name` so the effective grant
/// set has a canonical order.
pub fn narrow_grants(
    ceiling: &[GrantSpec],
    requested: &[GrantSpec],
) -> Result<Vec<GrantSpec>, String> {
    let by_name: BTreeMap<&str, &GrantSpec> = ceiling
        .iter()
        .map(|grant| (grant.name.as_str(), grant))
        .collect();
    let mut seen = BTreeSet::new();
    let mut out = Vec::with_capacity(requested.len());

    for child in requested {
        if !seen.insert(child.name.as_str()) {
            return Err(format!(
                "duplicate grant name {:?} in grantScope",
                child.name
            ));
        }
        let Some(parent) = by_name.get(child.name.as_str()) else {
            return Err(format!(
                "grant {:?} in grantScope is not declared on the ceiling",
                child.name
            ));
        };
        check_single_variant(parent)?;
        check_single_variant(child)?;
        narrow_one(parent, child)?;
        out.push(child.clone());
    }

    out.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(out)
}

/// Holds a turn's grant set, cut from `from`, to the newer ceiling `onto`.
///
/// A grant still within `onto` stays as the turn has it. One the turn took
/// whole from `from` follows `onto`. Every other grant is dropped, so the
/// result never exceeds `onto`.
pub fn rebase_grants(
    from: &[GrantSpec],
    onto: &[GrantSpec],
    turn: Vec<GrantSpec>,
) -> Vec<GrantSpec> {
    turn.into_iter()
        .filter_map(|grant| {
            let ceiling = onto.iter().find(|live| live.name == grant.name)?;
            if narrow_grants(std::slice::from_ref(ceiling), std::slice::from_ref(&grant)).is_ok() {
                Some(grant)
            } else {
                from.contains(&grant).then(|| ceiling.clone())
            }
        })
        .collect()
}

/// Canonical SHA-256 hex digest of an effective grant set (independent of order).
pub fn effective_grant_digest(grants: &[GrantSpec]) -> String {
    let mut sorted = grants.to_vec();
    sorted.sort_by(|a, b| a.name.cmp(&b.name));
    let value = serde_json::to_value(&sorted).expect("GrantSpec serializes");
    let mut hasher = Sha256::new();
    hash_canonical(&mut hasher, &value);
    hex::encode(hasher.finalize())
}

fn hash_canonical(hasher: &mut Sha256, value: &Value) {
    match value {
        Value::Object(map) => {
            let mut members: Vec<(&String, &Value)> = map.iter().collect();
            members.sort_unstable_by_key(|(name, _)| *name);
            hasher.update(b"{");
            for (index, (name, member)) in members.into_iter().enumerate() {
                if index > 0 {
                    hasher.update(b",");
                }
                hasher.update(Value::from(name.as_str()).to_string().as_bytes());
                hasher.update(b":");
                hash_canonical(hasher, member);
            }
            hasher.update(b"}");
        }
        Value::Array(items) => {
            hasher.update(b"[");
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    hasher.update(b",");
                }
                hash_canonical(hasher, item);
            }
            hasher.update(b"]");
        }
        scalar => hasher.update(scalar.to_string().as_bytes()),
    }
}

fn check_single_variant(grant: &GrantSpec) -> Result<(), String> {
    let count = [
        grant.model.is_some(),
        grant.git.is_some(),
        grant.http.is_some(),
        grant.mcp.is_some(),
        grant.s3.is_some(),
        grant.tunnel.is_some(),
        grant.kubernetes.is_some(),
    ]
    .into_iter()
    .filter(|set| *set)
    .count();
    if count != 1 {
        return Err(format!(
            "grant {:?} must set exactly one grant kind",
            grant.name
        ));
    }
    Ok(())
}

fn narrow_one(parent: &GrantSpec, child: &GrantSpec) -> Result<(), String> {
    match (
        (&parent.model, &child.model),
        (&parent.git, &child.git),
        (&parent.http, &child.http),
        (&parent.mcp, &child.mcp),
        (&parent.s3, &child.s3),
        (&parent.tunnel, &child.tunnel),
        (&parent.kubernetes, &child.kubernetes),
    ) {
        (
            (Some(p), Some(c)),
            (None, None),
            (None, None),
            (None, None),
            (None, None),
            (None, None),
            (None, None),
        ) => narrow_model(&child.name, p, c),
        (
            (None, None),
            (Some(p), Some(c)),
            (None, None),
            (None, None),
            (None, None),
            (None, None),
            (None, None),
        ) => narrow_git(&child.name, p, c),
        (
            (None, None),
            (None, None),
            (Some(p), Some(c)),
            (None, None),
            (None, None),
            (None, None),
            (None, None),
        ) => narrow_http(&child.name, p, c),
        (
            (None, None),
            (None, None),
            (None, None),
            (Some(p), Some(c)),
            (None, None),
            (None, None),
            (None, None),
        ) => narrow_mcp(&child.name, p, c),
        (
            (None, None),
            (None, None),
            (None, None),
            (None, None),
            (Some(p), Some(c)),
            (None, None),
            (None, None),
        ) => narrow_s3(&child.name, p, c),
        (
            (None, None),
            (None, None),
            (None, None),
            (None, None),
            (None, None),
            (Some(p), Some(c)),
            (None, None),
        ) => narrow_tunnel(&child.name, p, c),
        (
            (None, None),
            (None, None),
            (None, None),
            (None, None),
            (None, None),
            (None, None),
            (Some(p), Some(c)),
        ) => narrow_kubernetes(&child.name, p, c),
        _ => Err(format!(
            "grant {:?} kind in grantScope does not match the ceiling",
            child.name
        )),
    }
}

fn narrow_model(name: &str, parent: &ModelGrant, child: &ModelGrant) -> Result<(), String> {
    if child.gateway != parent.gateway {
        return Err(format!(
            "model grant {name:?} gateway mode must match the ceiling"
        ));
    }
    if child.models.is_empty() {
        return Err(format!("model grant {name:?} models must not be empty"));
    }
    for model in &child.models {
        if !parent.models.iter().any(|allowed| allowed == model) {
            return Err(format!(
                "model grant {name:?} model {model:?} widens the ceiling"
            ));
        }
    }
    if parent.gateway {
        // Gateway allowance IDs derive from the owning session and grant name,
        // and Moira keeps the smallest cap seen via LEAST. Changing budgetUsd
        // on a narrowed turn would permanently shrink the session allowance.
        return match (parent.budget_usd, child.budget_usd) {
            (Some(max), Some(val))
                if max.is_finite() && max > 0.0 && val.is_finite() && val > 0.0 && val == max =>
            {
                Ok(())
            }
            _ => Err(format!(
                "gateway model grant {name:?} budgetUsd must match the ceiling cap"
            )),
        };
    }
    match (parent.budget_usd, child.budget_usd) {
        (Some(max), Some(val)) if val.is_finite() && val >= 0.0 && val <= max => Ok(()),
        (Some(_), _) => Err(format!(
            "model grant {name:?} budgetUsd widens or drops the ceiling cap"
        )),
        (None, Some(val)) if val.is_finite() && val >= 0.0 => Ok(()),
        (None, None) => Ok(()),
        (None, Some(_)) => Err(format!(
            "model grant {name:?} budgetUsd must be finite and nonnegative"
        )),
    }
}

fn narrow_git(name: &str, parent: &GitGrant, child: &GitGrant) -> Result<(), String> {
    let parent_repo = parent
        .validate()
        .map_err(|err| format!("ceiling git grant {name:?}: {err}"))?;
    let child_repo = child
        .validate()
        .map_err(|err| format!("git grant {name:?}: {err}"))?;
    if !child_repo.within(&parent_repo) {
        return Err(format!(
            "git grant {name:?} repo {:?} widens ceiling {:?}",
            child.repo, parent.repo
        ));
    }
    if parent.access == GitAccess::Read && child.access == GitAccess::Write {
        return Err(format!(
            "git grant {name:?} cannot widen access from read to write"
        ));
    }
    if child.access == GitAccess::Write {
        if let Some(p_refs) = &parent.refs {
            let Some(c_refs) = &child.refs else {
                return Err(format!(
                    "git grant {name:?} cannot drop ceiling ref restrictions"
                ));
            };
            let parsed_parent: Vec<RefPattern> = p_refs
                .iter()
                .map(|r| RefPattern::parse(r))
                .collect::<Result<_, _>>()?;
            for raw in c_refs {
                let parsed_child = RefPattern::parse(raw)?;
                if !parsed_parent.iter().any(|p| parsed_child.within(p)) {
                    return Err(format!(
                        "git grant {name:?} ref {raw:?} widens ceiling refs"
                    ));
                }
            }
        }
        if let Some(p_sha) = &parent.expected_old_sha
            && child
                .expected_old_sha
                .as_deref()
                .is_none_or(|c| !c.eq_ignore_ascii_case(p_sha))
        {
            return Err(format!(
                "git grant {name:?} cannot drop or change ceiling expectedOldSha"
            ));
        }
        if parent.fast_forward_only && !child.fast_forward_only {
            return Err(format!(
                "git grant {name:?} cannot disable ceiling fastForwardOnly"
            ));
        }
        if parent.allow_push_options == Some(false) && child.allow_push_options != Some(false) {
            return Err(format!(
                "git grant {name:?} cannot enable ceiling allowPushOptions"
            ));
        }
    }
    Ok(())
}

fn narrow_http(name: &str, parent: &HttpGrant, child: &HttpGrant) -> Result<(), String> {
    if child.base_url != parent.base_url {
        return Err(format!("http grant {name:?} baseUrl cannot change"));
    }
    if child.auth != parent.auth {
        return Err(format!(
            "http grant {name:?} auth cannot drift from ceiling"
        ));
    }
    if child.internal != parent.internal {
        return Err(format!("http grant {name:?} internal flag cannot change"));
    }
    for prefix in &child.path_prefixes {
        if prefix.contains("..") || prefix.contains('%') {
            return Err(format!(
                "http grant {name:?} pathPrefix {prefix:?} is invalid"
            ));
        }
        if !parent
            .path_prefixes
            .iter()
            .any(|allowed| path_prefix_within(prefix, allowed))
        {
            return Err(format!(
                "http grant {name:?} pathPrefix {prefix:?} widens ceiling"
            ));
        }
    }
    Ok(())
}

fn path_prefix_within(child: &str, parent: &str) -> bool {
    let parent_norm = parent.trim_end_matches('/');
    let child_norm = child.trim_end_matches('/');
    if parent_norm.is_empty() {
        return child.starts_with('/');
    }
    child_norm == parent_norm
        || child_norm
            .strip_prefix(parent_norm)
            .is_some_and(|rest| rest.starts_with('/'))
}

fn narrow_mcp(name: &str, parent: &McpGrant, child: &McpGrant) -> Result<(), String> {
    if child.url != parent.url {
        return Err(format!("mcp grant {name:?} url cannot change"));
    }
    if child.auth != parent.auth {
        return Err(format!("mcp grant {name:?} auth cannot drift from ceiling"));
    }
    if let Some(p_tools) = &parent.tools {
        let Some(c_tools) = &child.tools else {
            return Err(format!(
                "mcp grant {name:?} cannot widen from allowlisted tools to all tools"
            ));
        };
        for tool in c_tools {
            if !p_tools.contains(tool) {
                return Err(format!(
                    "mcp grant {name:?} tool entry widens or alters ceiling tool policy"
                ));
            }
        }
    }
    if let Some(c_events) = &child.events {
        let Some(p_events) = &parent.events else {
            return Err(format!(
                "mcp grant {name:?} cannot grant events absent from ceiling"
            ));
        };
        for event in c_events {
            if !p_events.contains(event) {
                return Err(format!(
                    "mcp grant {name:?} event entry widens or alters ceiling event policy"
                ));
            }
        }
    }
    if child.files != parent.files
        && let Some(c_files) = &child.files
    {
        let Some(p_files) = &parent.files else {
            return Err(format!(
                "mcp grant {name:?} cannot introduce new file rules not on ceiling"
            ));
        };
        for rule in c_files {
            if !p_files.contains(rule) {
                return Err(format!("mcp grant {name:?} file rule widens ceiling"));
            }
        }
    }
    Ok(())
}

fn narrow_s3(name: &str, parent: &S3Grant, child: &S3Grant) -> Result<(), String> {
    for entry in &child.prefixes {
        let covered = parent.prefixes.iter().any(|allowed| {
            let access_ok = match (allowed.access, entry.access) {
                (S3Access::Write, _) => true,
                (S3Access::Read, S3Access::Read) => true,
                (S3Access::Read, S3Access::Write) => false,
            };
            access_ok && entry.prefix.starts_with(&allowed.prefix)
        });
        if !covered {
            return Err(format!(
                "s3 grant {name:?} prefix {:?} widens ceiling",
                entry.prefix
            ));
        }
    }
    Ok(())
}

fn narrow_tunnel(name: &str, parent: &TunnelGrant, child: &TunnelGrant) -> Result<(), String> {
    if child.url != parent.url {
        return Err(format!("tunnel grant {name:?} url cannot change"));
    }
    if child.auth != parent.auth {
        return Err(format!(
            "tunnel grant {name:?} auth cannot drift from ceiling"
        ));
    }
    if let Some(p_ports) = &parent.ports {
        let Some(c_ports) = &child.ports else {
            return Err(format!(
                "tunnel grant {name:?} cannot drop ceiling port restrictions"
            ));
        };
        for port in c_ports {
            if !p_ports.contains(port) {
                return Err(format!("tunnel grant {name:?} port {port} widens ceiling"));
            }
        }
    }
    Ok(())
}

fn narrow_kubernetes(
    name: &str,
    parent: &KubernetesGrant,
    child: &KubernetesGrant,
) -> Result<(), String> {
    if child.service_account != parent.service_account {
        return Err(format!(
            "kubernetes grant {name:?} serviceAccount cannot change"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crd::GrantAuth;

    fn git_spec(name: &str, repo: &str, access: GitAccess, refs: Option<Vec<&str>>) -> GrantSpec {
        GrantSpec {
            name: name.to_owned(),
            model: None,
            git: Some(GitGrant {
                repo: repo.to_owned(),
                access,
                refs: refs.map(|v| v.into_iter().map(str::to_owned).collect()),
                expected_old_sha: None,
                fast_forward_only: false,
                allow_push_options: None,
            }),
            http: None,
            mcp: None,
            s3: None,
            tunnel: None,
            kubernetes: None,
        }
    }

    fn model_spec(name: &str, models: &[&str], budget_usd: Option<f64>) -> GrantSpec {
        GrantSpec {
            name: name.to_owned(),
            model: Some(ModelGrant {
                models: models.iter().map(|s| (*s).to_owned()).collect(),
                budget_usd,
                gateway: false,
            }),
            git: None,
            http: None,
            mcp: None,
            s3: None,
            tunnel: None,
            kubernetes: None,
        }
    }

    #[test]
    fn narrow_git_allows_scoping_repo_and_refs_and_rejects_widening() {
        let ceiling = vec![
            git_spec("repo", "seven30/*", GitAccess::Write, None),
            model_spec("llm", &["fast", "strong"], Some(5.0)),
        ];

        // Empty scope retains nothing.
        assert!(narrow_grants(&ceiling, &[]).unwrap().is_empty());

        // Narrowing wildcard repo + unscoped write to exact repo + single branch succeeds.
        let narrowed = narrow_grants(
            &ceiling,
            &[git_spec(
                "repo",
                "seven30/routefit",
                GitAccess::Write,
                Some(vec!["refs/heads/cicada/action-42"]),
            )],
        )
        .unwrap();
        assert_eq!(narrowed.len(), 1);

        // Widening repo outside ceiling is refused.
        assert!(
            narrow_grants(
                &ceiling,
                &[git_spec("repo", "other/repo", GitAccess::Read, None)]
            )
            .is_err()
        );

        // Unknown grant name is refused.
        assert!(
            narrow_grants(
                &ceiling,
                &[git_spec(
                    "unknown",
                    "seven30/routefit",
                    GitAccess::Read,
                    None
                )]
            )
            .is_err()
        );

        // Widening model list or budget is refused.
        assert!(
            narrow_grants(
                &ceiling,
                &[model_spec("llm", &["fast", "extra"], Some(2.0))]
            )
            .is_err()
        );
        assert!(narrow_grants(&ceiling, &[model_spec("llm", &["fast"], Some(10.0))]).is_err());
        assert!(narrow_grants(&ceiling, &[model_spec("llm", &["fast"], None)]).is_err());
        assert!(narrow_grants(&ceiling, &[model_spec("llm", &["fast"], Some(2.0))]).is_ok());

        // Second-level narrowing (turn under session): cannot widen refs or drop them.
        assert!(
            narrow_grants(
                &narrowed,
                &[git_spec("repo", "seven30/routefit", GitAccess::Write, None)]
            )
            .is_err()
        );
        assert!(
            narrow_grants(
                &narrowed,
                &[git_spec(
                    "repo",
                    "seven30/routefit",
                    GitAccess::Write,
                    Some(vec!["refs/heads/main"]),
                )]
            )
            .is_err()
        );
    }

    #[test]
    fn narrow_http_rejects_auth_drift_and_wider_prefix() {
        let ceiling = vec![GrantSpec {
            name: "api".to_owned(),
            model: None,
            git: None,
            http: Some(HttpGrant {
                base_url: "https://api.example.com".parse().unwrap(),
                path_prefixes: vec!["/v1/projects".to_owned()],
                auth: Some(GrantAuth::TaskToken {
                    audience: "api".to_owned(),
                }),
                internal: false,
            }),
            mcp: None,
            s3: None,
            tunnel: None,
            kubernetes: None,
        }];

        let mut ok = ceiling[0].clone();
        ok.http.as_mut().unwrap().path_prefixes = vec!["/v1/projects/42".to_owned()];
        assert!(narrow_grants(&ceiling, &[ok]).is_ok());

        let mut wider = ceiling[0].clone();
        wider.http.as_mut().unwrap().path_prefixes = vec!["/v1".to_owned()];
        assert!(narrow_grants(&ceiling, &[wider]).is_err());

        let mut auth_drift = ceiling[0].clone();
        auth_drift.http.as_mut().unwrap().auth = Some(GrantAuth::TaskToken {
            audience: "other".to_owned(),
        });
        assert!(narrow_grants(&ceiling, &[auth_drift]).is_err());
    }

    #[test]
    fn effective_grant_digest_is_order_independent() {
        let a = git_spec("b-repo", "seven30/a", GitAccess::Read, None);
        let b = model_spec("a-llm", &["fast"], Some(1.0));
        assert_eq!(
            effective_grant_digest(&[a.clone(), b.clone()]),
            effective_grant_digest(&[b, a])
        );
    }

    #[test]
    fn git_grant_rejects_overlapping_refs_and_declines_fast_forward_only() {
        // Overlapping prefix + literal MUST be rejected as ambiguous (§8.6, 4.3).
        let overlap_literal = GitGrant {
            repo: "seven30/routefit".to_owned(),
            access: GitAccess::Write,
            refs: Some(vec![
                "refs/heads/a/*".to_owned(),
                "refs/heads/a/b".to_owned(),
            ]),
            expected_old_sha: None,
            fast_forward_only: false,
            allow_push_options: None,
        };
        assert!(
            overlap_literal.validate().is_err(),
            "overlapping prefix + literal refs must be rejected"
        );

        // Overlapping nested prefixes MUST be rejected.
        let overlap_prefix = GitGrant {
            repo: "seven30/routefit".to_owned(),
            access: GitAccess::Write,
            refs: Some(vec![
                "refs/heads/a/*".to_owned(),
                "refs/heads/a/b/*".to_owned(),
            ]),
            expected_old_sha: None,
            fast_forward_only: false,
            allow_push_options: None,
        };
        assert!(
            overlap_prefix.validate().is_err(),
            "overlapping nested prefix refs must be rejected"
        );

        // Disjoint refs still pass.
        let disjoint = GitGrant {
            repo: "seven30/routefit".to_owned(),
            access: GitAccess::Write,
            refs: Some(vec![
                "refs/heads/a/*".to_owned(),
                "refs/heads/b/*".to_owned(),
            ]),
            expected_old_sha: None,
            fast_forward_only: false,
            allow_push_options: None,
        };
        assert!(disjoint.validate().is_ok());

        // fastForwardOnly=true MUST be declined when ancestry cannot be enforced (§8.6, 4.3).
        let ff = GitGrant {
            repo: "seven30/routefit".to_owned(),
            access: GitAccess::Write,
            refs: Some(vec!["refs/heads/cicada/a".to_owned()]),
            expected_old_sha: Some("1111111111111111111111111111111111111111".to_owned()),
            fast_forward_only: true,
            allow_push_options: None,
        };
        assert!(
            ff.validate().is_err(),
            "fastForwardOnly=true must be declined without ancestry verification"
        );
    }

    #[test]
    fn a_turn_grant_set_never_exceeds_the_newer_ceiling() {
        let mut gateway = model_spec("models", &["tier/strong", "tier/fast"], Some(2.0));
        gateway.model.as_mut().unwrap().gateway = true;
        let mut narrowed = gateway.clone();
        narrowed.model.as_mut().unwrap().models = vec!["tier/fast".to_owned()];
        let plain = model_spec("models", &["tier/strong"], Some(1.0));
        let rebase = |onto: &[GrantSpec], turn: &GrantSpec| {
            rebase_grants(std::slice::from_ref(&gateway), onto, vec![turn.clone()])
        };

        // Taken whole: follows the newer spec, gateway mode and budget too.
        assert_eq!(
            rebase(std::slice::from_ref(&plain), &gateway),
            vec![plain.clone()]
        );
        // Narrowed by the turn and no longer within the ceiling: dropped.
        assert_eq!(rebase(std::slice::from_ref(&plain), &narrowed), Vec::new());
        // Removed by the newer revision: dropped.
        assert_eq!(rebase(&[], &gateway), Vec::new());
        // Still within the ceiling: kept as the turn has it.
        assert_eq!(
            rebase(std::slice::from_ref(&gateway), &narrowed),
            vec![narrowed.clone()]
        );
    }

    #[test]
    fn model_gateway_mode_cannot_change_under_narrowing() {
        let mut parent = model_spec("models", &["tier/strong"], Some(5.0));
        parent.model.as_mut().unwrap().gateway = true;
        let litellm_child = model_spec("models", &["tier/strong"], Some(2.0));
        assert!(
            narrow_grants(std::slice::from_ref(&parent), &[litellm_child])
                .unwrap_err()
                .contains("gateway mode")
        );

        let mut gateway_child = model_spec("models", &["tier/strong"], Some(2.0));
        gateway_child.model.as_mut().unwrap().gateway = true;
        assert!(
            narrow_grants(std::slice::from_ref(&parent), &[gateway_child])
                .unwrap_err()
                .contains("budgetUsd")
        );

        let mut same_cap_child = model_spec("models", &["tier/strong"], Some(5.0));
        same_cap_child.model.as_mut().unwrap().gateway = true;
        assert!(narrow_grants(&[parent], &[same_cap_child]).is_ok());

        let litellm_parent = model_spec("models", &["tier/strong"], Some(5.0));
        let mut flipped_child = model_spec("models", &["tier/strong"], Some(2.0));
        flipped_child.model.as_mut().unwrap().gateway = true;
        assert!(
            narrow_grants(&[litellm_parent], &[flipped_child])
                .unwrap_err()
                .contains("gateway mode")
        );
    }

    #[test]
    fn allow_push_options_narrows_and_rejects_widening_or_read_access() {
        let parent = git_spec("repo", "seven30/routefit", GitAccess::Write, None);
        assert!(!has_scoped_git_write_spec(std::slice::from_ref(&parent)));

        let mut no_opts = parent.clone();
        no_opts.git.as_mut().unwrap().allow_push_options = Some(false);
        assert!(has_scoped_git_write_spec(std::slice::from_ref(&no_opts)));

        // Narrowing from unset (allowed) to false succeeds.
        assert!(
            narrow_grants(
                std::slice::from_ref(&parent),
                std::slice::from_ref(&no_opts)
            )
            .is_ok()
        );

        // Widening from false back to unset or true is rejected.
        assert!(narrow_grants(std::slice::from_ref(&no_opts), &[parent]).is_err());
        let mut explicit_true = no_opts.clone();
        explicit_true.git.as_mut().unwrap().allow_push_options = Some(true);
        assert!(narrow_grants(std::slice::from_ref(&no_opts), &[explicit_true]).is_err());

        // Narrowing write(allowPushOptions=false) to read(None) succeeds.
        let read_only = git_spec("repo", "seven30/routefit", GitAccess::Read, None);
        assert!(narrow_grants(&[no_opts], &[read_only]).is_ok());

        // allowPushOptions on a read grant is rejected by validate().
        let read_with_flag = GitGrant {
            repo: "seven30/routefit".to_owned(),
            access: GitAccess::Read,
            refs: None,
            expected_old_sha: None,
            fast_forward_only: false,
            allow_push_options: Some(false),
        };
        assert!(read_with_flag.validate().is_err());
    }
}
