//! Per-agent GitLab identities, tracked memberships and orphan-token cleanup.

use std::collections::BTreeMap;

use crate::broker::MintContext;
use chrono::{Duration, Utc};
use daimyo_store::{Store, git_identities};
use daimyo_types::crd::{GitAccess, GitConfig, GitIdentityMode, GrantAuth, GrantSpec};
use daimyo_types::git_pattern::RepoPattern;
use daimyo_types::grants::SecretString;
use sqlx::Connection;
use url::Url;

use crate::broker::Broker;
use crate::error::{BrokerError, Result};
use crate::gitlab::{GitlabAdmin, MemberOf};

/// Singleflight slot for one mint's shared GitLab identity so concurrent git /
/// `auth: {gitlab: {}}` grants execute `mint_git_identity` at most once, even
/// when reconciliation fails.
#[derive(Default)]
pub(crate) struct GitIdentityCell {
    cell: tokio::sync::OnceCell<std::result::Result<(SecretString, Option<String>), String>>,
    first_error: std::sync::Mutex<Option<BrokerError>>,
}

impl Broker {
    pub(crate) async fn gitlab_admin(&self) -> Result<GitlabAdmin> {
        let secret = self.cfg.git_admin_token_secret.as_ref().ok_or_else(|| {
            BrokerError::Grant(
                "git.adminTokenSecret is required for perAgent GitLab identities".into(),
            )
        })?;
        let token = self
            .secrets
            .read(&secret.path, &secret.key)
            .await
            .map_err(|_| BrokerError::Grant("could not read git.adminTokenSecret".into()))?;
        Ok(GitlabAdmin::new(self.cfg.git_upstream.clone(), token))
    }

    /// The task's GitLab credential, minted on first use and shared by every
    /// git grant and every `auth: {gitlab: {}}` grant of the set, even when
    /// grants are minted concurrently.
    pub(crate) async fn git_identity(
        &self,
        store: &Store,
        context: &MintContext,
        grants: &[GrantSpec],
        org_row: Option<&daimyo_store::orgs::OrgRow>,
        slot: &GitIdentityCell,
    ) -> Result<(SecretString, Option<String>)> {
        let outcome = slot
            .cell
            .get_or_init(|| async {
                match self
                    .mint_git_identity(store, context, grants, org_row)
                    .await
                {
                    Ok(pair) => Ok(pair),
                    Err(err) => {
                        let msg = err.to_string();
                        *slot
                            .first_error
                            .lock()
                            .expect("git identity error lock is not poisoned") = Some(err);
                        Err(msg)
                    }
                }
            })
            .await;
        match outcome {
            Ok(pair) => Ok(pair.clone()),
            Err(msg) => Err(slot
                .first_error
                .lock()
                .expect("git identity error lock is not poisoned")
                .take()
                .unwrap_or_else(|| BrokerError::Grant(msg.clone()))),
        }
    }

    pub(crate) async fn mint_git_identity(
        &self,
        store: &Store,
        context: &MintContext,
        grants: &[GrantSpec],
        org_row: Option<&daimyo_store::orgs::OrgRow>,
    ) -> Result<(SecretString, Option<String>)> {
        let git = org_row
            .and_then(|row| row.spec.get("git").cloned())
            .map(serde_json::from_value::<GitConfig>)
            .transpose()
            .map_err(|_| BrokerError::Grant("invalid org git configuration".into()))?;
        let api = gitlab_api_upstreams(grants).collect::<Vec<_>>();
        if git
            .as_ref()
            .is_none_or(|git| git.identity == GitIdentityMode::OrgToken)
        {
            if let Some((name, _)) = api.first() {
                return Err(BrokerError::Grant(format!(
                    "grant {name}: auth gitlab needs the org's git.identity perAgent"
                )));
            }
            let token = self
                .secrets
                .read(&format!("orgs/{}/gitlab", context.org), "token")
                .await?;
            return Ok((token, None));
        }
        if let Some(base) = git.as_ref().and_then(|git| git.base_url.as_ref())
            && base != &self.cfg.git_upstream
        {
            return Err(BrokerError::Grant(
                "perAgent GitLab identities require the org's spec.git.baseUrl to match the server's git.defaultBaseUrl; the administrator credential is only sent to the configured host".into(),
            ));
        }
        if let Some((name, _)) = api
            .iter()
            .find(|(_, upstream)| upstream.origin() != self.cfg.git_upstream.origin())
        {
            return Err(BrokerError::Grant(format!(
                "grant {name}: auth gitlab sends the agent's GitLab token, so its upstream must be the server's git.defaultBaseUrl"
            )));
        }
        let admin = self.gitlab_admin().await?;
        // The reconcile transaction must hold its per-agent advisory lock
        // across the GitLab calls below, so it cannot use short statements;
        // it runs on the dedicated identity pool instead of the engine or
        // Deskplane cleanup pools. The transaction-scoped lock still serializes
        // replicas on (org, agent).
        let mut conn = store.git_identity_conn().await?;
        let mut tx = conn.begin().await.map_err(daimyo_store::StoreError::from)?;
        git_identities::lock_reconcile(&mut tx, context.org.as_str(), context.agent.as_str())
            .await?;
        let user = match git_identities::get(&mut tx, context.org.as_str(), context.agent.as_str())
            .await?
        {
            Some(identity) => to_u64(identity.gitlab_user_id)?,
            None => {
                let username = format!("daimyo_{}_{}", context.org, context.agent);
                let email = format!(
                    "{}.{}@{}",
                    context.agent,
                    context.org,
                    self.cfg
                        .git_identity_email_domain
                        .as_deref()
                        .unwrap_or("daimyo.invalid")
                );
                let user = admin.ensure_user(&username, &username, &email).await?;
                git_identities::upsert(
                    &mut tx,
                    context.org.as_str(),
                    context.agent.as_str(),
                    to_i64(user)?,
                )
                .await?;
                user
            }
        };
        let desired = desired_memberships(grants)?;
        let owned =
            git_identities::list_memberships(&mut tx, context.org.as_str(), context.agent.as_str())
                .await?;
        let mut added = Vec::new();
        let reconciled = async {
            for row in &owned {
                let kind = member_kind(&row.kind)?;
                match desired.get(&(row.kind.clone(), row.path.clone())) {
                    None => {
                        admin
                            .remove_member_by_id(kind, to_u64(row.gitlab_id)?, user)
                            .await?;
                        git_identities::delete_membership(
                            &mut tx,
                            context.org.as_str(),
                            context.agent.as_str(),
                            &row.kind,
                            &row.path,
                        )
                        .await?;
                    }
                    Some(level) => {
                        let membership = admin.ensure_member(kind, &row.path, user, *level).await?;
                        if membership.access_level != *level {
                            admin
                                .set_member_level(kind, membership.gitlab_id, user, *level)
                                .await?;
                        }
                        git_identities::upsert_membership(
                            &mut tx,
                            &git_identities::MembershipRow {
                                org_id: context.org.to_string(),
                                agent: context.agent.to_string(),
                                kind: row.kind.clone(),
                                path: row.path.clone(),
                                gitlab_id: to_i64(membership.gitlab_id)?,
                                access_level: i16::from(*level),
                            },
                        )
                        .await?;
                    }
                }
            }
            for ((kind, path), level) in &desired {
                if owned
                    .iter()
                    .any(|row| &row.kind == kind && &row.path == path)
                {
                    continue;
                }
                let member = member_kind(kind)?;
                let membership = admin.ensure_member(member, path, user, *level).await?;
                // Never take ownership of a membership an operator added.
                if membership.added {
                    added.push((member, membership.gitlab_id));
                    git_identities::upsert_membership(
                        &mut tx,
                        &git_identities::MembershipRow {
                            org_id: context.org.to_string(),
                            agent: context.agent.to_string(),
                            kind: kind.clone(),
                            path: path.clone(),
                            gitlab_id: to_i64(membership.gitlab_id)?,
                            access_level: i16::from(*level),
                        },
                    )
                    .await?;
                }
            }
            Ok::<(), BrokerError>(())
        }
        .await;
        if let Err(error) = reconciled {
            for (kind, id) in added {
                if let Err(cleanup) = admin.remove_member_by_id(kind, id, user).await {
                    tracing::warn!(%cleanup, gitlab_id = id, "could not undo a membership added by a failed identity reconcile");
                }
            }
            drop(tx);
            return Err(error);
        }
        tx.commit().await.map_err(daimyo_store::StoreError::from)?;
        drop(conn);
        let scopes = pat_scopes(grants, !api.is_empty());
        let (id, token) = admin
            .create_pat(
                user,
                &format!("daimyo:{}", context.workload),
                &scopes,
                pat_expiry(context.deadline),
            )
            .await?;
        Ok((SecretString::new(token), Some(format!("gitlab-pat:{id}"))))
    }

    pub(crate) async fn revoke_git_pat(&self, reference: &str) -> Result<()> {
        let Some(id) = reference.strip_prefix("gitlab-pat:") else {
            return Ok(());
        };
        let id = id
            .parse()
            .map_err(|_| BrokerError::Grant("invalid GitLab PAT reference".into()))?;
        self.gitlab_admin().await?.revoke_pat(id).await
    }

    /// Finds PATs minted just before a crash, including those without grant rows.
    pub(crate) async fn sweep_git_pats(&self, store: &Store) -> Result<()> {
        if self.cfg.git_admin_token_secret.is_none() {
            return Ok(());
        }
        // List identities on a short-lived connection; the admin secret read
        // and the GitLab calls below hold no database connection.
        let identities = {
            let mut conn = store.engine_conn().await?;
            let identities = git_identities::list(&mut conn).await?;
            drop(conn);
            identities
        };
        if identities.is_empty() {
            return Ok(());
        }
        let admin = self.gitlab_admin().await?;
        let terminal: Vec<String> = daimyo_types::task::TaskState::ALL
            .iter()
            .filter(|state| state.is_terminal())
            .map(ToString::to_string)
            .collect();
        for identity in identities {
            for pat in admin.list_pats(to_u64(identity.gitlab_user_id)?).await? {
                if pat.revoked {
                    continue;
                }
                let Some(task) = pat.name.strip_prefix("daimyo:") else {
                    continue;
                };
                if task.parse::<daimyo_types::ids::TaskId>().is_err() {
                    continue;
                }
                // One short connection per terminal check, released before
                // the GitLab revocation call.
                let done: bool = {
                    let mut conn = store.engine_conn().await?;
                    let done: bool = sqlx::query_scalar(
                        "SELECT EXISTS (SELECT 1 FROM tasks WHERE id = $1 AND org_id = $3 AND state = ANY($2::text[])) OR EXISTS (SELECT 1 FROM sessions WHERE id = $1 AND org_id = $3 AND state = 'closed')"
                    ).bind(task).bind(&terminal).bind(&identity.org_id).fetch_one(&mut *conn).await.map_err(daimyo_store::StoreError::from)?;
                    drop(conn);
                    done
                };
                if done && let Err(error) = admin.revoke_pat(pat.id).await {
                    tracing::warn!(%error, pat_id = pat.id, "GitLab orphan PAT revocation failed; sweep retries");
                }
            }
        }
        Ok(())
    }
}

/// The scopes of the task's PAT: the git grants' repository scope, if any,
/// and `read_api` when a grant sends the token to the REST API.
fn pat_scopes(grants: &[GrantSpec], api: bool) -> Vec<&'static str> {
    let mut git = grants
        .iter()
        .filter_map(|grant| grant.git.as_ref())
        .peekable();
    let mut scopes = Vec::with_capacity(2);
    if git.peek().is_some() {
        scopes.push(if git.any(|git| git.access == GitAccess::Write) {
            "write_repository"
        } else {
            "read_repository"
        });
    }
    if api {
        scopes.push("read_api");
    }
    scopes
}

/// The grant name and upstream of each `http` or `mcp` grant that sends the
/// agent's GitLab token (`auth: {gitlab: {}}`).
fn gitlab_api_upstreams(grants: &[GrantSpec]) -> impl Iterator<Item = (&str, &Url)> {
    grants.iter().filter_map(|grant| {
        let (auth, upstream) = match (&grant.http, &grant.mcp) {
            (Some(http), _) => (http.auth.as_ref(), &http.base_url),
            (None, Some(mcp)) => (mcp.auth.as_ref(), &mcp.url),
            (None, None) => return None,
        };
        matches!(auth, Some(GrantAuth::Gitlab {})).then_some((grant.name.as_str(), upstream))
    })
}

/// GitLab expires a PAT at 00:00 UTC on `expires_at`. The date is the UTC day
/// after the mint's stored expiry (`deadline + GRACE`), and never earlier than
/// tomorrow, so the token is still valid at that expiry. Revocation, not this
/// date, is the real bound.
fn pat_expiry(deadline: chrono::DateTime<Utc>) -> chrono::NaiveDate {
    let grant_day = (deadline + crate::broker::GRANT_GRACE)
        .date_naive()
        .succ_opt()
        .expect("grant expiry date has a successor");
    let tomorrow = (Utc::now() + Duration::days(1)).date_naive();
    grant_day.max(tomorrow)
}

fn desired_memberships(grants: &[GrantSpec]) -> Result<BTreeMap<(String, String), u8>> {
    let mut desired = BTreeMap::new();
    for git in grants.iter().filter_map(|grant| grant.git.as_ref()) {
        let (kind, path) = match RepoPattern::parse(&git.repo).map_err(BrokerError::Grant)? {
            RepoPattern::Group(path) => ("group", path),
            RepoPattern::Exact(path) => ("project", path),
        };
        let level = if git.access == GitAccess::Write {
            30
        } else {
            20
        };
        desired
            .entry((kind.to_owned(), path))
            .and_modify(|old: &mut u8| *old = (*old).max(level))
            .or_insert(level);
    }
    let covered: Vec<_> = desired
        .iter()
        .filter(|((kind, path), level)| {
            desired
                .iter()
                .any(|((other_kind, other_path), other_level)| {
                    other_kind == "group"
                        && (kind, path) != (other_kind, other_path)
                        && other_level >= level
                        && path
                            .strip_prefix(other_path.as_str())
                            .is_some_and(|rest| rest.starts_with('/'))
                })
        })
        .map(|(key, _)| key.clone())
        .collect();
    for key in covered {
        desired.remove(&key);
    }
    Ok(desired)
}

fn member_kind(kind: &str) -> Result<MemberOf> {
    match kind {
        "group" => Ok(MemberOf::Group),
        "project" => Ok(MemberOf::Project),
        _ => Err(BrokerError::Grant(
            "invalid tracked GitLab membership kind".into(),
        )),
    }
}
fn to_i64(id: u64) -> Result<i64> {
    id.try_into()
        .map_err(|_| BrokerError::Grant("GitLab id exceeds database range".into()))
}
fn to_u64(id: i64) -> Result<u64> {
    id.try_into()
        .map_err(|_| BrokerError::Grant("negative GitLab id in database".into()))
}
