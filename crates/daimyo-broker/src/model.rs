//! The model-gateway side of a grant: creating and deleting virtual keys (§9.1).

use std::collections::BTreeMap;

use async_trait::async_trait;
use daimyo_types::grants::SecretString;
use serde::{Deserialize, Serialize};
use url::Url;

use crate::error::{BrokerError, Result};

/// What the broker asks a model gateway for when minting one `model` grant.
#[derive(Clone, Debug, PartialEq)]
pub struct ModelKeyRequest {
    /// Maximum spend in US dollars (`max_budget`).
    pub max_budget: Option<f64>,
    /// Key lifetime as a LiteLLM duration, e.g. `"3900s"` (`duration`).
    pub duration: String,
    /// Models the key may call (`models`).
    pub models: Vec<String>,
    /// `{org, project, agent, task}` attached to the key (`metadata`).
    pub metadata: BTreeMap<String, String>,
    /// Shared LiteLLM user budget this key must join.
    ///
    /// `None` keeps the existing per-key `max_budget`. When set, the gateway
    /// creates that user once and every key of the session attaches to it, so
    /// a renewal cannot reset the cap. The per-key budget still applies.
    pub shared_user: Option<SharedUserBudget>,
    /// LiteLLM team the key joins (`team_id`).
    ///
    /// `None` mints a key outside any team. The team's model list then bounds
    /// what the key can reach. Only the key joins the team: the shared user
    /// never does.
    pub team_id: Option<String>,
}

impl ModelKeyRequest {
    /// Builds a request for `models` that lives `duration` and may spend `max_budget`.
    pub fn new(
        max_budget: Option<f64>,
        duration: impl Into<String>,
        models: Vec<String>,
        metadata: BTreeMap<String, String>,
    ) -> Self {
        Self {
            max_budget,
            duration: duration.into(),
            models,
            metadata,
            shared_user: None,
            team_id: None,
        }
    }
}
/// A LiteLLM internal user whose budget is shared by every key attached to it.
///
/// The id is stable for one session (`daimyo-session:<org>:<session>`). The
/// gateway creates the user without a `budget_duration`, so spend is never
/// reset. A later key reads the existing user and refuses it when the id,
/// reset fields or team differ, or when its cap is above this one. A lower
/// cap is raised to this one: the session was upgraded to a revision with a
/// larger background budget (§11a.9).
#[derive(Clone, Debug, PartialEq)]
pub struct SharedUserBudget {
    /// LiteLLM `user_id`.
    pub id: String,
    /// LiteLLM user `max_budget`, in USD. Finite and positive.
    pub max_budget: f64,
}

/// Provider read-back of a shared LiteLLM user (§8.4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SharedUserInfo {
    /// LiteLLM `user_id`.
    pub user_id: String,
    /// Configured `max_budget` in micro-USD, when present.
    pub max_budget_microusd: Option<i64>,
    /// Cumulative provider spend in micro-USD.
    pub spend_microusd: i64,
}

/// Creates and deletes virtual keys at a model gateway.
#[async_trait]
pub trait ModelKeys: Send + Sync {
    /// Mints a key and returns its stable id plus the secret the sidecar holds.
    async fn create(&self, req: ModelKeyRequest) -> Result<(String, SecretString)>;

    /// Deletes a key by the id [`ModelKeys::create`] returned.
    ///
    /// Deleting a key that is already gone succeeds.
    async fn delete(&self, key_id: &str) -> Result<()>;

    /// Reads the final spend of `key_id` in USD (`GET /key/info?key=`).
    ///
    /// `None` means the gateway reports no spend yet; the caller records a
    /// provisional ledger row that the sweeper reconciles (§8.4).
    async fn spend(&self, key_id: &str) -> Result<Option<f64>>;
    /// Reads the lifetime spend of a shared LiteLLM user (`GET /user/info`).
    ///
    /// `None` means that user does not exist. A present value is finite and
    /// nonnegative. This is the session's lifetime total; callers must not
    /// replace it with a sum of key spends.
    async fn user_spend(&self, user_id: &str) -> Result<Option<f64>>;

    /// Reads a key's cumulative spend in micro-USD (single decimal rounding,
    /// ties to even, §8.4).
    async fn spend_microusd(&self, key_id: &str) -> Result<Option<i64>> {
        match self.spend(key_id).await? {
            Some(usd) => daimyo_types::budget::usd_f64_to_microusd(usd)
                .map(Some)
                .map_err(BrokerError::Model),
            None => Ok(None),
        }
    }

    /// Reads a shared LiteLLM user's current cap and cumulative spend in micro-USD (§8.4).
    async fn shared_user_info(&self, user_id: &str) -> Result<Option<SharedUserInfo>> {
        match self.user_spend(user_id).await? {
            Some(usd) => {
                let spend_microusd =
                    daimyo_types::budget::usd_f64_to_microusd(usd).map_err(BrokerError::Model)?;
                Ok(Some(SharedUserInfo {
                    user_id: user_id.to_owned(),
                    max_budget_microusd: None,
                    spend_microusd,
                }))
            }
            None => Ok(None),
        }
    }

    /// Creates or updates a shared LiteLLM user's cap in either direction
    /// (raising or lowering) and confirms the applied state via read-back (§8.4).
    async fn upsert_shared_user(
        &self,
        user_id: &str,
        max_budget_microusd: i64,
    ) -> Result<SharedUserInfo> {
        let spend_microusd = match self.user_spend(user_id).await? {
            Some(usd) => {
                daimyo_types::budget::usd_f64_to_microusd(usd).map_err(BrokerError::Model)?
            }
            None => 0,
        };
        Ok(SharedUserInfo {
            user_id: user_id.to_owned(),
            max_budget_microusd: Some(max_budget_microusd),
            spend_microusd,
        })
    }
}

/// Body of `POST /key/generate` (§9.1).
#[derive(Serialize)]
struct GenerateBody<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    max_budget: Option<f64>,
    duration: &'a str,
    models: &'a [String],
    metadata: &'a BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    user_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    team_id: Option<&'a str>,
}
/// Body of `POST /user/new` for a budget shared by a session's keys.
///
/// `budget_duration` is omitted, so LiteLLM never resets the user's spend.
#[derive(Serialize)]
struct NewUserBody<'a> {
    user_id: &'a str,
    max_budget: f64,
    auto_create_key: bool,
}

/// Body of `POST /user/update` raising a shared user's cap.
#[derive(Serialize)]
struct UpdateUserBudgetBody<'a> {
    user_id: &'a str,
    max_budget: f64,
}

/// Envelope of `GET /user/info?user_id=`.
#[derive(Debug, Deserialize)]
struct UserInfoResponse {
    user_id: Option<String>,
    user_info: Option<SharedUserRecord>,
}

/// The user-table fields that decide whether an existing budget can be reused.
#[derive(Debug, Deserialize)]
struct SharedUserRecord {
    #[serde(default)]
    user_id: Option<String>,
    max_budget: Option<f64>,
    #[serde(default)]
    spend: Option<f64>,
    #[serde(default)]
    budget_duration: Option<String>,
    #[serde(default)]
    budget_reset_at: Option<String>,
    #[serde(default)]
    team_id: Option<String>,
}

/// Everything but the cap: the same user, no reset window, no team.
fn shape_matches(expected: &SharedUserBudget, existing: &SharedUserRecord) -> bool {
    let identity_matches = existing
        .user_id
        .as_deref()
        .is_none_or(|id| id == expected.id);
    let no_reset = existing.budget_duration.as_deref().unwrap_or("").is_empty()
        && existing.budget_reset_at.as_deref().unwrap_or("").is_empty();
    let no_team = existing.team_id.as_deref().unwrap_or("").is_empty();
    identity_matches && no_reset && no_team
}

fn validate_shared_user(expected: &SharedUserBudget, existing: &SharedUserRecord) -> Result<()> {
    let budget_matches = existing
        .max_budget
        .is_some_and(|budget| budget.to_bits() == expected.max_budget.to_bits());
    if budget_matches && shape_matches(expected, existing) {
        return Ok(());
    }
    Err(BrokerError::Model(format!(
        "shared user {} does not match the pinned session budget",
        expected.id
    )))
}

/// Whether `existing` is this session's user under a lower cap, the state an
/// upgrade to a larger background budget leaves until the next mint.
fn needs_raise(expected: &SharedUserBudget, existing: &SharedUserRecord) -> bool {
    existing
        .max_budget
        .is_some_and(|budget| budget.is_finite() && budget < expected.max_budget)
        && shape_matches(expected, existing)
}

fn finite_nonnegative(spend: Option<f64>, user_id: &str) -> Result<f64> {
    match spend {
        Some(value) if value.is_finite() && value >= 0.0 => Ok(value),
        Some(_) => Err(BrokerError::Model(format!(
            "shared user {user_id} reported a spend that is not finite and nonnegative"
        ))),
        None => Err(BrokerError::Model(format!(
            "shared user {user_id} did not report spend"
        ))),
    }
}

/// The fields of a `/key/generate` response the broker keeps.
#[derive(Deserialize)]
struct GenerateResponse {
    key: String,
    #[serde(default)]
    token_id: Option<String>,
}

/// Body of `POST /key/delete`.
#[derive(Serialize)]
struct DeleteBody<'a> {
    keys: &'a [&'a str],
}

/// LiteLLM admin API client for virtual keys (`POST /key/generate`, `POST /key/delete`).
pub struct LiteLlm {
    http: reqwest::Client,
    base: Url,
    admin_key: SecretString,
}

impl LiteLlm {
    /// Talks to a LiteLLM proxy at `base` using `admin_key` as the bearer token.
    pub fn new(base: Url, admin_key: SecretString) -> Self {
        Self {
            http: reqwest::Client::new(),
            base,
            admin_key,
        }
    }

    fn endpoint(&self, path: &str) -> Result<Url> {
        self.base
            .join(path)
            .map_err(|err| BrokerError::Model(err.to_string()))
    }
    /// Creates `shared` when absent. An existing user is kept, including its
    /// spend. After a successful create, the user is read and checked the same
    /// way, because the gateway may apply defaults the request did not ask for.
    /// A higher cap, a reset window, a team, or a different id fails closed.
    /// A lower cap is raised and read back before the same check. A create
    /// that loses the race is accepted only after that same check.
    async fn ensure_shared_user(&self, shared: &SharedUserBudget) -> Result<()> {
        if !shared.max_budget.is_finite() || shared.max_budget <= 0.0 {
            return Err(BrokerError::Model(format!(
                "shared user {} has a budget that is not positive and finite",
                shared.id
            )));
        }
        match self.shared_user(&shared.id).await? {
            Some(existing) => self.adopt_shared_user(shared, existing).await,
            None => match self.create_shared_user(shared).await {
                Ok(()) => {
                    let created = self.shared_user(&shared.id).await?.ok_or_else(|| {
                        BrokerError::Model(format!(
                            "shared user {} was created but could not be read",
                            shared.id
                        ))
                    })?;
                    validate_shared_user(shared, &created)
                }
                Err(BrokerError::Model(message)) if message.contains("already exists") => {
                    let existing = self.shared_user(&shared.id).await?.ok_or_else(|| {
                        BrokerError::Model(format!(
                            "shared user {} was reported existing but could not be read",
                            shared.id
                        ))
                    })?;
                    self.adopt_shared_user(shared, existing).await
                }
                Err(other) => Err(other),
            },
        }
    }

    /// Accepts an existing user for `shared`, first raising a lower cap.
    async fn adopt_shared_user(
        &self,
        shared: &SharedUserBudget,
        existing: SharedUserRecord,
    ) -> Result<()> {
        if !needs_raise(shared, &existing) {
            return validate_shared_user(shared, &existing);
        }
        self.raise_shared_user(shared).await?;
        let raised = self.shared_user(&shared.id).await?.ok_or_else(|| {
            BrokerError::Model(format!(
                "shared user {} was raised but could not be read",
                shared.id
            ))
        })?;
        validate_shared_user(shared, &raised)
    }

    async fn raise_shared_user(&self, shared: &SharedUserBudget) -> Result<()> {
        let url = self.endpoint("user/update")?;
        let body = UpdateUserBudgetBody {
            user_id: &shared.id,
            max_budget: shared.max_budget,
        };
        let response = self
            .http
            .post(url)
            .bearer_auth(self.admin_key.expose())
            .json(&body)
            .send()
            .await
            .map_err(|err| BrokerError::Model(err.to_string()))?;
        let status = response.status();
        if !status.is_success() {
            return Err(BrokerError::Model(format!("user/update returned {status}")));
        }
        Ok(())
    }

    async fn shared_user(&self, id: &str) -> Result<Option<SharedUserRecord>> {
        let mut url = self.endpoint("user/info")?;
        url.query_pairs_mut().append_pair("user_id", id);
        let response = self
            .http
            .get(url)
            .bearer_auth(self.admin_key.expose())
            .send()
            .await
            .map_err(|err| BrokerError::Model(err.to_string()))?;
        let status = response.status();
        if status.as_u16() == 404 {
            return Ok(None);
        }
        if !status.is_success() {
            return Err(BrokerError::Model(format!("user/info returned {status}")));
        }
        let body: UserInfoResponse = response
            .json()
            .await
            .map_err(|err| BrokerError::Model(err.to_string()))?;
        if body.user_id.as_deref() != Some(id) {
            return Err(BrokerError::Model(format!(
                "user/info for {id} returned a different user"
            )));
        }
        Ok(body.user_info)
    }

    async fn create_shared_user(&self, shared: &SharedUserBudget) -> Result<()> {
        let url = self.endpoint("user/new")?;
        let body = NewUserBody {
            user_id: &shared.id,
            max_budget: shared.max_budget,
            auto_create_key: false,
        };
        let response = self
            .http
            .post(url)
            .bearer_auth(self.admin_key.expose())
            .json(&body)
            .send()
            .await
            .map_err(|err| BrokerError::Model(err.to_string()))?;
        let status = response.status();
        if status.as_u16() == 409 {
            let detail = response.text().await.unwrap_or_default();
            return Err(BrokerError::Model(format!(
                "shared user {} already exists: {detail}",
                shared.id
            )));
        }
        if !status.is_success() {
            return Err(BrokerError::Model(format!("user/new returned {status}")));
        }
        Ok(())
    }
}

impl std::fmt::Debug for LiteLlm {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LiteLlm")
            .field("base", &self.base)
            .field("admin_key", &"***")
            .finish()
    }
}

#[async_trait]
impl ModelKeys for LiteLlm {
    async fn create(&self, req: ModelKeyRequest) -> Result<(String, SecretString)> {
        if let Some(shared) = &req.shared_user {
            if shared.id.starts_with("daimyo-budget:") {
                let limit_microusd = daimyo_types::budget::usd_f64_to_microusd(shared.max_budget)
                    .map_err(BrokerError::Model)?;
                if self.shared_user_info(&shared.id).await?.is_none() {
                    self.upsert_shared_user(&shared.id, limit_microusd).await?;
                }
            } else {
                self.ensure_shared_user(shared).await?;
            }
        }
        let url = self.endpoint("key/generate")?;
        let body = GenerateBody {
            max_budget: req.max_budget,
            duration: &req.duration,
            models: &req.models,
            metadata: &req.metadata,
            user_id: req.shared_user.as_ref().map(|shared| shared.id.as_str()),
            team_id: req.team_id.as_deref(),
        };
        let response = self
            .http
            .post(url)
            .bearer_auth(self.admin_key.expose())
            .json(&body)
            .send()
            .await
            .map_err(|err| BrokerError::Model(err.to_string()))?;
        let status = response.status();
        if !status.is_success() {
            return Err(BrokerError::Model(format!(
                "key/generate returned {status}"
            )));
        }
        let generated: GenerateResponse = response
            .json()
            .await
            .map_err(|err| BrokerError::Model(err.to_string()))?;
        if generated.key.is_empty() {
            return Err(BrokerError::Model(
                "key/generate returned an empty key".into(),
            ));
        }
        // `token_id` is the hashed row id LiteLLM deletes by; fall back to the
        // secret, which `/key/delete` hashes itself when no id was returned.
        let id = generated
            .token_id
            .filter(|id| !id.is_empty())
            .unwrap_or_else(|| generated.key.clone());
        Ok((id, SecretString::new(generated.key)))
    }

    async fn delete(&self, key_id: &str) -> Result<()> {
        let url = self.endpoint("key/delete")?;
        let body = DeleteBody { keys: &[key_id] };
        let response = self
            .http
            .post(url)
            .bearer_auth(self.admin_key.expose())
            .json(&body)
            .send()
            .await
            .map_err(|err| BrokerError::Model(err.to_string()))?;
        let status = response.status();
        // A second revoke finds the key already gone; that is success.
        if status.is_success() || status.as_u16() == 404 {
            Ok(())
        } else {
            Err(BrokerError::Model(format!("key/delete returned {status}")))
        }
    }

    async fn spend(&self, key_id: &str) -> Result<Option<f64>> {
        let mut url = self.endpoint("key/info")?;
        url.query_pairs_mut().append_pair("key", key_id);
        let response = self
            .http
            .get(url)
            .bearer_auth(self.admin_key.expose())
            .send()
            .await
            .map_err(|err| BrokerError::Model(err.to_string()))?;
        let status = response.status();
        // A deleted or unknown key reports no spend; the caller records a
        // provisional row the sweeper reconciles (§8.4).
        if status.as_u16() == 404 {
            return Ok(None);
        }
        if !status.is_success() {
            return Err(BrokerError::Model(format!("key/info returned {status}")));
        }
        let info: KeyInfoResponse = response
            .json()
            .await
            .map_err(|err| BrokerError::Model(err.to_string()))?;
        Ok(info.spend_usd())
    }

    async fn user_spend(&self, user_id: &str) -> Result<Option<f64>> {
        let Some(user) = self.shared_user(user_id).await? else {
            return Ok(None);
        };
        finite_nonnegative(user.spend, user_id).map(Some)
    }

    async fn spend_microusd(&self, key_id: &str) -> Result<Option<i64>> {
        let mut url = self.endpoint("key/info")?;
        url.query_pairs_mut().append_pair("key", key_id);
        let response = self
            .http
            .get(url)
            .bearer_auth(self.admin_key.expose())
            .send()
            .await
            .map_err(|err| BrokerError::Model(err.to_string()))?;
        let status = response.status();
        if status.as_u16() == 404 {
            return Ok(None);
        }
        if !status.is_success() {
            return Err(BrokerError::Model(format!("key/info returned {status}")));
        }
        let body: serde_json::Value = response
            .json()
            .await
            .map_err(|err| BrokerError::Model(err.to_string()))?;
        let Some(info) = body.get("info") else {
            return Ok(None);
        };
        let raw = info
            .get("spend")
            .filter(|v| !v.is_null())
            .or_else(|| info.get("total_spend").filter(|v| !v.is_null()));
        match raw {
            Some(v) => daimyo_types::budget::parse_usd_json_to_microusd(v)
                .map(Some)
                .map_err(BrokerError::Model),
            None => Ok(None),
        }
    }

    async fn shared_user_info(&self, user_id: &str) -> Result<Option<SharedUserInfo>> {
        let mut url = self.endpoint("user/info")?;
        url.query_pairs_mut().append_pair("user_id", user_id);
        let response = self
            .http
            .get(url)
            .bearer_auth(self.admin_key.expose())
            .send()
            .await
            .map_err(|err| BrokerError::Model(err.to_string()))?;
        let status = response.status();
        if status.as_u16() == 404 {
            return Ok(None);
        }
        if !status.is_success() {
            return Err(BrokerError::Model(format!("user/info returned {status}")));
        }
        let body: serde_json::Value = response
            .json()
            .await
            .map_err(|err| BrokerError::Model(err.to_string()))?;
        let Some(user) = body.get("user_info").filter(|v| v.is_object()) else {
            return Ok(None);
        };
        let resolved_id = user
            .get("user_id")
            .and_then(serde_json::Value::as_str)
            .or_else(|| body.get("user_id").and_then(serde_json::Value::as_str))
            .unwrap_or(user_id)
            .to_owned();
        if resolved_id != user_id {
            return Err(BrokerError::Model(format!(
                "user/info for {user_id} returned mismatched user_id {resolved_id}"
            )));
        }
        let no_reset = user
            .get("budget_duration")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("")
            .is_empty()
            && user
                .get("budget_reset_at")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("")
                .is_empty();
        let no_team = user
            .get("team_id")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("")
            .is_empty();
        if !no_reset || !no_team {
            return Err(BrokerError::Model(format!(
                "shared user {user_id} has unexpected reset window or team binding"
            )));
        }
        let max_budget_microusd = match user.get("max_budget").filter(|v| !v.is_null()) {
            Some(v) => Some(
                daimyo_types::budget::parse_usd_json_to_microusd(v).map_err(BrokerError::Model)?,
            ),
            None => None,
        };
        let spend_microusd = match user.get("spend").filter(|v| !v.is_null()) {
            Some(v) => {
                daimyo_types::budget::parse_usd_json_to_microusd(v).map_err(BrokerError::Model)?
            }
            None => 0,
        };
        Ok(Some(SharedUserInfo {
            user_id: resolved_id,
            max_budget_microusd,
            spend_microusd,
        }))
    }

    async fn upsert_shared_user(
        &self,
        user_id: &str,
        max_budget_microusd: i64,
    ) -> Result<SharedUserInfo> {
        if max_budget_microusd < 0 {
            return Err(BrokerError::Model(format!(
                "shared user {user_id} limit must be non-negative"
            )));
        }
        // Never send 0.0 as an unlimited default to LiteLLM (§8.4): LiteLLM
        // treats null/omitted as unlimited, while 0.0 or positive decimal
        // enforces the cap; Daimyo also fences all admission when limit == 0.
        let max_budget_usd = daimyo_types::budget::microusd_to_usd_f64(max_budget_microusd);
        let shared = SharedUserBudget {
            id: user_id.to_owned(),
            max_budget: max_budget_usd,
        };
        match self.shared_user_info(user_id).await? {
            Some(existing) => {
                if existing.max_budget_microusd != Some(max_budget_microusd) {
                    self.raise_shared_user(&shared).await?;
                }
            }
            None => match self.create_shared_user(&shared).await {
                Ok(()) => {}
                Err(BrokerError::Model(message)) if message.contains("already exists") => {
                    self.raise_shared_user(&shared).await?;
                }
                Err(other) => return Err(other),
            },
        }
        let confirmed = self.shared_user_info(user_id).await?.ok_or_else(|| {
            BrokerError::Model(format!(
                "shared user {user_id} was upserted but could not be read back"
            ))
        })?;
        if confirmed.max_budget_microusd != Some(max_budget_microusd) {
            return Err(BrokerError::Model(format!(
                "shared user {user_id} read-back limit {:?} != expected {max_budget_microusd}",
                confirmed.max_budget_microusd
            )));
        }
        Ok(confirmed)
    }
}

/// The fields of a `GET /key/info` response the broker reads spend from.
#[derive(Deserialize)]
struct KeyInfoResponse {
    #[serde(default)]
    info: Option<KeyInfo>,
}

/// One key's reported usage, in the shapes LiteLLM returns.
#[derive(Deserialize)]
struct KeyInfo {
    #[serde(default)]
    spend: Option<f64>,
    #[serde(default)]
    total_spend: Option<f64>,
}

impl KeyInfoResponse {
    /// The reported spend in USD, or `None` when the gateway knows none yet.
    fn spend_usd(&self) -> Option<f64> {
        let info = self.info.as_ref()?;
        info.spend.or(info.total_spend)
    }
}

/// Embeds and reranks text at a model gateway (§11c.3).
///
/// Memory search indexes documents and queries through the gateway's
/// embedding alias, and recall orders its candidates through a rerank alias.
/// The broker already holds the gateway's admin credential, so the engine
/// reaches both through this port and never sees a key.
#[async_trait]
pub trait Embedder: Send + Sync {
    /// Returns one vector per input text, in the input's order.
    async fn embed(&self, model: &str, input: &[String]) -> Result<Vec<Vec<f32>>>;

    /// Scores how well each of `documents` answers `query`, one score per
    /// document in the documents' order, higher the better. A gateway that
    /// cannot rerank says so, and the caller keeps its own order.
    async fn rerank(&self, model: &str, query: &str, documents: &[String]) -> Result<Vec<f64>> {
        let _ = (model, query, documents);
        Err(BrokerError::Model(
            "this gateway does not rerank".to_owned(),
        ))
    }
}

/// The longest a rerank may take. A search waits for it and keeps its own
/// order when it does not come. Measured on one cluster whose GPU also
/// served chat: some forty passages of up to 1,600 characters took 4.6
/// seconds at the median and 7.7 at the ninetieth percentile, and a search
/// hands over fewer than that, so a rerank that has not come in eight
/// seconds is behind a busy or a cold model.
const RERANK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(8);

/// Body of `POST /rerank`.
#[derive(Serialize)]
struct RerankBody<'a> {
    model: &'a str,
    query: &'a str,
    documents: &'a [String],
}

/// The fields of a `/rerank` response recall keeps.
#[derive(Deserialize)]
struct RerankResponse {
    #[serde(default)]
    results: Vec<RerankItem>,
}

/// One scored document of a `/rerank` response.
#[derive(Deserialize)]
struct RerankItem {
    /// The document's position in the request.
    index: usize,
    relevance_score: f64,
}

/// Body of `POST /embeddings`.
#[derive(Serialize)]
struct EmbeddingsBody<'a> {
    model: &'a str,
    input: &'a [String],
}

/// The fields of an `/embeddings` response the indexer keeps.
#[derive(Deserialize)]
struct EmbeddingsResponse {
    #[serde(default)]
    data: Vec<EmbeddingItem>,
}

/// One embedding of an `/embeddings` response.
#[derive(Deserialize)]
struct EmbeddingItem {
    /// The input's position, which a gateway may answer out of order.
    #[serde(default)]
    index: usize,
    #[serde(default)]
    embedding: Vec<f32>,
}

#[async_trait]
impl Embedder for LiteLlm {
    async fn embed(&self, model: &str, input: &[String]) -> Result<Vec<Vec<f32>>> {
        if input.is_empty() {
            return Ok(Vec::new());
        }
        let url = self.endpoint("embeddings")?;
        let body = EmbeddingsBody { model, input };
        let response = self
            .http
            .post(url)
            .bearer_auth(self.admin_key.expose())
            .json(&body)
            .send()
            .await
            .map_err(|err| BrokerError::Model(err.to_string()))?;
        let status = response.status();
        if !status.is_success() {
            return Err(BrokerError::Model(format!("embeddings returned {status}")));
        }
        let answered: EmbeddingsResponse = response
            .json()
            .await
            .map_err(|err| BrokerError::Model(err.to_string()))?;
        let mut items: Vec<(usize, Vec<f32>)> = answered
            .data
            .into_iter()
            .map(|item| (item.index, item.embedding))
            .collect();
        items.sort_by_key(|(index, _)| *index);
        Ok(items.into_iter().map(|(_, vector)| vector).collect())
    }

    async fn rerank(&self, model: &str, query: &str, documents: &[String]) -> Result<Vec<f64>> {
        if documents.is_empty() {
            return Ok(Vec::new());
        }
        let url = self.endpoint("rerank")?;
        let body = RerankBody {
            model,
            query,
            documents,
        };
        let response = self
            .http
            .post(url)
            .timeout(RERANK_TIMEOUT)
            .bearer_auth(self.admin_key.expose())
            .json(&body)
            .send()
            .await
            .map_err(|err| BrokerError::Model(err.to_string()))?;
        let status = response.status();
        if !status.is_success() {
            return Err(BrokerError::Model(format!("rerank returned {status}")));
        }
        let answered: RerankResponse = response
            .json()
            .await
            .map_err(|err| BrokerError::Model(err.to_string()))?;
        // A score for every document or none: a partial answer would rank
        // the documents it left out below ones it scored low.
        let mut scores: Vec<Option<f64>> = vec![None; documents.len()];
        for item in answered.results {
            if let Some(slot) = scores.get_mut(item.index) {
                *slot = Some(item.relevance_score);
            }
        }
        scores
            .into_iter()
            .collect::<Option<Vec<f64>>>()
            .ok_or_else(|| BrokerError::Model("rerank did not score every document".to_owned()))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use wiremock::matchers::{body_json, method, path, query_param};
    use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

    fn request(shared: Option<SharedUserBudget>) -> ModelKeyRequest {
        let mut request =
            ModelKeyRequest::new(Some(1.0), "3900s", vec!["model".into()], BTreeMap::new());
        request.shared_user = shared;
        request
    }

    fn user(id: &str, budget: f64, spend: f64) -> Value {
        json!({
            "user_id": id,
            "user_info": {
                "user_id": id,
                "max_budget": budget,
                "spend": spend,
                "budget_duration": null,
                "budget_reset_at": null,
                "team_id": null
            }
        })
    }

    /// Whether `/user/new` has run: the state the two creation tests share.
    ///
    /// Mounting a 404 mock before a 200 mock with the same matcher is not a
    /// sequence: the newer mock can shadow the older one, so the test would
    /// pass even if the gateway never created the user. These responders make
    /// the order a fact instead: `/user/info` 404s until `/user/new` flips the
    /// flag, then answers with the stored row.
    #[derive(Clone)]
    struct CreatedFlag(Arc<AtomicBool>);

    impl Respond for CreatedFlag {
        fn respond(&self, _request: &Request) -> ResponseTemplate {
            self.0.store(true, Ordering::SeqCst);
            ResponseTemplate::new(200).set_body_json(json!({"user_id": "created"}))
        }
    }

    #[derive(Clone)]
    struct UserInfo {
        created: Arc<AtomicBool>,
        row: Value,
    }

    impl Respond for UserInfo {
        fn respond(&self, _request: &Request) -> ResponseTemplate {
            if self.created.load(Ordering::SeqCst) {
                ResponseTemplate::new(200).set_body_json(self.row.clone())
            } else {
                ResponseTemplate::new(404)
            }
        }
    }

    /// Mounts `/user/info` and `/user/new` so creation is what moves the
    /// gateway from "no such user" to `row`. Returns nothing; assertions read
    /// the mounted expectations on drop.
    async fn mount_creation(server: &MockServer, shared: &SharedUserBudget, row: Value) {
        let created = Arc::new(AtomicBool::new(false));
        Mock::given(method("GET"))
            .and(path("/user/info"))
            .and(query_param("user_id", &shared.id))
            .respond_with(UserInfo {
                created: created.clone(),
                row,
            })
            .mount(server)
            .await;
        Mock::given(method("POST"))
            .and(path("/user/new"))
            .and(body_json(json!({
                "user_id": shared.id, "max_budget": shared.max_budget, "auto_create_key": false
            })))
            .respond_with(CreatedFlag(created))
            .expect(1)
            .mount(server)
            .await;
    }

    /// An org's team rides on the key alone: the key attaches to the session
    /// user, whose `/user/new` body carries no team, and a request without a
    /// team sends no `team_id` field at all.
    #[tokio::test]
    async fn a_team_joins_the_key_and_never_the_shared_user() {
        let server = MockServer::start().await;
        let shared = SharedUserBudget {
            id: "daimyo-session:seven30:ses-1".into(),
            max_budget: 2.5,
        };
        mount_creation(&server, &shared, user(&shared.id, 2.5, 0.0)).await;
        Mock::given(method("POST"))
            .and(path("/key/generate"))
            .and(body_json(json!({
                "max_budget": 1.0, "duration": "3900s", "models": ["model"], "metadata": {},
                "user_id": shared.id, "team_id": "seven30"
            })))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"key": "sk-a", "token_id": "tok-a"})),
            )
            .expect(1)
            .mount(&server)
            .await;
        let gateway = LiteLlm::new(server.uri().parse().unwrap(), SecretString::new("sk-admin"));
        let mut team_request = request(Some(shared));
        team_request.team_id = Some("seven30".into());
        gateway.create(team_request).await.unwrap();
    }

    /// Without a team the body has no `team_id` key, not a null one.
    #[tokio::test]
    async fn a_request_without_a_team_sends_no_team_id() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/key/generate"))
            .and(body_json(json!({
                "max_budget": 1.0, "duration": "3900s", "models": ["model"], "metadata": {}
            })))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"key": "sk-a", "token_id": "tok-a"})),
            )
            .expect(1)
            .mount(&server)
            .await;
        let gateway = LiteLlm::new(server.uri().parse().unwrap(), SecretString::new("sk-admin"));
        gateway.create(request(None)).await.unwrap();
        let received = server.received_requests().await.unwrap();
        let body: Value = serde_json::from_slice(&received[0].body).unwrap();
        assert!(body.get("team_id").is_none(), "{body}");
    }

    /// Two keys of one session create the user once and attach to that same cap.
    #[tokio::test]
    async fn two_keys_share_one_user_budget() {
        let server = MockServer::start().await;
        let shared = SharedUserBudget {
            id: "daimyo-session:seven30:ses-1".into(),
            max_budget: 2.5,
        };
        mount_creation(&server, &shared, user(&shared.id, 2.5, 1.25)).await;
        Mock::given(method("POST")).and(path("/key/generate")).and(body_json(json!({
            "max_budget": 1.0, "duration": "3900s", "models": ["model"], "metadata": {}, "user_id": shared.id
        }))).respond_with(ResponseTemplate::new(200).set_body_json(json!({"key": "sk-a", "token_id": "tok-a"})))
            .expect(2).mount(&server).await;
        let gateway = LiteLlm::new(server.uri().parse().unwrap(), SecretString::new("sk-admin"));
        gateway.create(request(Some(shared.clone()))).await.unwrap();
        gateway.create(request(Some(shared.clone()))).await.unwrap();
        assert_eq!(gateway.user_spend(&shared.id).await.unwrap(), Some(1.25));
    }

    /// A user whose cap or reset window differs is refused and mints no key.
    #[tokio::test]
    async fn an_inconsistent_shared_user_fails_closed() {
        let server = MockServer::start().await;
        let shared = SharedUserBudget {
            id: "daimyo-session:seven30:ses-1".into(),
            max_budget: 2.5,
        };
        let mut row = user(&shared.id, 9.0, 0.0);
        row["user_info"]["budget_duration"] = json!("30d");
        Mock::given(method("GET"))
            .and(path("/user/info"))
            .respond_with(ResponseTemplate::new(200).set_body_json(row))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/key/generate"))
            .respond_with(ResponseTemplate::new(500))
            .expect(0)
            .mount(&server)
            .await;
        let gateway = LiteLlm::new(server.uri().parse().unwrap(), SecretString::new("sk-admin"));
        let error = gateway
            .create(request(Some(shared)))
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("does not match"), "{error}");
    }

    /// `/user/info` answers `before` until `/user/update` runs, then `after`.
    #[derive(Clone)]
    struct RaisedUser {
        raised: Arc<AtomicBool>,
        before: Value,
        after: Value,
    }

    impl Respond for RaisedUser {
        fn respond(&self, _request: &Request) -> ResponseTemplate {
            let row = if self.raised.load(Ordering::SeqCst) {
                &self.after
            } else {
                &self.before
            };
            ResponseTemplate::new(200).set_body_json(row.clone())
        }
    }

    /// After an upgrade to a larger session budget, the next key raises the
    /// user's cap, keeps its spend and attaches to it.
    #[tokio::test]
    async fn a_lower_shared_cap_is_raised_before_the_key() {
        let server = MockServer::start().await;
        let shared = SharedUserBudget {
            id: "daimyo-session:seven30:ses-1".into(),
            max_budget: 200.0,
        };
        let raised = Arc::new(AtomicBool::new(false));
        Mock::given(method("GET"))
            .and(path("/user/info"))
            .and(query_param("user_id", &shared.id))
            .respond_with(RaisedUser {
                raised: raised.clone(),
                before: user(&shared.id, 20.0, 20.04),
                after: user(&shared.id, 200.0, 20.04),
            })
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/user/update"))
            .and(body_json(
                json!({"user_id": shared.id, "max_budget": 200.0}),
            ))
            .respond_with(move |_: &Request| {
                raised.store(true, Ordering::SeqCst);
                ResponseTemplate::new(200).set_body_json(json!({"user_id": "updated"}))
            })
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST")).and(path("/key/generate")).and(body_json(json!({
            "max_budget": 1.0, "duration": "3900s", "models": ["model"], "metadata": {}, "user_id": shared.id
        }))).respond_with(ResponseTemplate::new(200).set_body_json(json!({"key": "sk-a", "token_id": "tok-a"})))
            .expect(1).mount(&server).await;
        let gateway = LiteLlm::new(server.uri().parse().unwrap(), SecretString::new("sk-admin"));
        gateway.create(request(Some(shared.clone()))).await.unwrap();
        assert_eq!(gateway.user_spend(&shared.id).await.unwrap(), Some(20.04));
    }

    /// A key pinned to a smaller budget than the user's never lowers the cap.
    #[tokio::test]
    async fn a_higher_shared_cap_is_not_lowered() {
        let server = MockServer::start().await;
        let shared = SharedUserBudget {
            id: "daimyo-session:seven30:ses-1".into(),
            max_budget: 20.0,
        };
        Mock::given(method("GET"))
            .and(path("/user/info"))
            .respond_with(ResponseTemplate::new(200).set_body_json(user(&shared.id, 200.0, 0.0)))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/user/update"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/key/generate"))
            .respond_with(ResponseTemplate::new(500))
            .expect(0)
            .mount(&server)
            .await;
        let gateway = LiteLlm::new(server.uri().parse().unwrap(), SecretString::new("sk-admin"));
        let error = gateway
            .create(request(Some(shared)))
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("does not match"), "{error}");
    }

    /// A user with a reset window is refused even when its cap is lower:
    /// raising it would leave the window in place.
    #[tokio::test]
    async fn a_lower_cap_with_a_reset_window_is_not_raised() {
        let server = MockServer::start().await;
        let shared = SharedUserBudget {
            id: "daimyo-session:seven30:ses-1".into(),
            max_budget: 200.0,
        };
        let mut row = user(&shared.id, 20.0, 0.0);
        row["user_info"]["budget_duration"] = json!("30d");
        Mock::given(method("GET"))
            .and(path("/user/info"))
            .respond_with(ResponseTemplate::new(200).set_body_json(row))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/user/update"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&server)
            .await;
        let gateway = LiteLlm::new(server.uri().parse().unwrap(), SecretString::new("sk-admin"));
        let error = gateway
            .create(request(Some(shared)))
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("does not match"), "{error}");
    }
    /// A reset window the gateway adds while creating is refused before a key.
    #[tokio::test]
    async fn a_gateway_default_reset_after_create_fails_closed() {
        let server = MockServer::start().await;
        let shared = SharedUserBudget {
            id: "daimyo-session:seven30:ses-1".into(),
            max_budget: 2.5,
        };
        let mut row = user(&shared.id, 2.5, 0.0);
        row["user_info"]["budget_duration"] = json!("30d");
        mount_creation(&server, &shared, row).await;
        Mock::given(method("POST"))
            .and(path("/key/generate"))
            .respond_with(ResponseTemplate::new(500))
            .expect(0)
            .mount(&server)
            .await;
        let gateway = LiteLlm::new(server.uri().parse().unwrap(), SecretString::new("sk-admin"));
        let error = gateway
            .create(request(Some(shared)))
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("does not match"), "{error}");
    }

    /// A `/user/info` row with no `spend` field cannot be read as zero.
    #[tokio::test]
    async fn a_shared_user_without_spend_is_not_zero() {
        let server = MockServer::start().await;
        let shared = SharedUserBudget {
            id: "daimyo-session:seven30:ses-1".into(),
            max_budget: 2.5,
        };
        let mut row = user(&shared.id, 2.5, 0.0);
        row["user_info"].as_object_mut().unwrap().remove("spend");
        Mock::given(method("GET"))
            .and(path("/user/info"))
            .and(query_param("user_id", &shared.id))
            .respond_with(ResponseTemplate::new(200).set_body_json(row))
            .mount(&server)
            .await;
        let gateway = LiteLlm::new(server.uri().parse().unwrap(), SecretString::new("sk-admin"));
        let error = gateway
            .user_spend(&shared.id)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("did not report spend"), "{error}");
    }

    /// Creation validates the budget shape, not spend: a gateway that reports
    /// no spend for the user it just created still mints the key, and the
    /// missing spend fails only the lifetime read.
    #[tokio::test]
    async fn a_created_user_without_spend_still_mints_and_spend_fails() {
        let server = MockServer::start().await;
        let shared = SharedUserBudget {
            id: "daimyo-session:seven30:ses-1".into(),
            max_budget: 2.5,
        };
        let mut row = user(&shared.id, 2.5, 0.0);
        row["user_info"].as_object_mut().unwrap().remove("spend");
        mount_creation(&server, &shared, row).await;
        Mock::given(method("POST")).and(path("/key/generate")).and(body_json(json!({
            "max_budget": 1.0, "duration": "3900s", "models": ["model"], "metadata": {}, "user_id": shared.id
        }))).respond_with(ResponseTemplate::new(200).set_body_json(json!({"key": "sk-a", "token_id": "tok-a"})))
            .expect(1).mount(&server).await;
        let gateway = LiteLlm::new(server.uri().parse().unwrap(), SecretString::new("sk-admin"));
        gateway.create(request(Some(shared.clone()))).await.unwrap();
        let error = gateway
            .user_spend(&shared.id)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("did not report spend"), "{error}");
    }

    #[tokio::test]
    async fn upsert_shared_user_updates_limit_in_both_directions_and_reads_decimal_spend() {
        let server = MockServer::start().await;
        let uid = "daimyo-budget:seven30:b-1:lifetime";

        // 1. Initial GET returns 404, POST /user/new creates at 3.0, second GET confirms 3.0.
        Mock::given(method("GET"))
            .and(path("/user/info"))
            .and(query_param("user_id", uid))
            .respond_with(ResponseTemplate::new(404))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/user/new"))
            .and(body_json(json!({
                "user_id": uid,
                "max_budget": 3.0,
                "auto_create_key": false,
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"user_id": uid})))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/user/info"))
            .and(query_param("user_id", uid))
            .respond_with(ResponseTemplate::new(200).set_body_json(user(uid, 3.0, 0.1234565)))
            .up_to_n_times(2)
            .mount(&server)
            .await;

        let gateway = LiteLlm::new(server.uri().parse().unwrap(), SecretString::new("sk-admin"));
        let created = gateway.upsert_shared_user(uid, 3_000_000).await.unwrap();
        assert_eq!(created.max_budget_microusd, Some(3_000_000));
        // 0.1234565 rounds ties-to-even -> 123456 micro-USD.
        assert_eq!(created.spend_microusd, 123_456);

        // 2. Lower limit in-place to 1.5 via POST /user/update.
        Mock::given(method("POST"))
            .and(path("/user/update"))
            .and(body_json(json!({
                "user_id": uid,
                "max_budget": 1.5,
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"user_id": uid})))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/user/info"))
            .and(query_param("user_id", uid))
            .respond_with(ResponseTemplate::new(200).set_body_json(user(uid, 1.5, 0.25)))
            .mount(&server)
            .await;

        let lowered = gateway.upsert_shared_user(uid, 1_500_000).await.unwrap();
        assert_eq!(lowered.max_budget_microusd, Some(1_500_000));
        assert_eq!(lowered.spend_microusd, 250_000);

        // 3. Key spend reads decimal micro-USD directly.
        Mock::given(method("GET"))
            .and(path("/key/info"))
            .and(query_param("key", "tok-1"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"info": {"spend": "0.0246135"}})),
            )
            .mount(&server)
            .await;
        let key_spend = gateway.spend_microusd("tok-1").await.unwrap();
        assert_eq!(key_spend, Some(24_614));
    }
}
