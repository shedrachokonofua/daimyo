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
        }
    }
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
}

/// Body of `POST /key/generate` (§9.1).
#[derive(Serialize)]
struct GenerateBody<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    max_budget: Option<f64>,
    duration: &'a str,
    models: &'a [String],
    metadata: &'a BTreeMap<String, String>,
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
        let url = self.endpoint("key/generate")?;
        let body = GenerateBody {
            max_budget: req.max_budget,
            duration: &req.duration,
            models: &req.models,
            metadata: &req.metadata,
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

/// Embeds text at a model gateway (§11c.3).
///
/// Memory search indexes documents and queries through the gateway's
/// embedding alias. The broker already holds the gateway's admin credential,
/// so the indexer reaches it through this port and never sees a key.
#[async_trait]
pub trait Embedder: Send + Sync {
    /// Returns one vector per input text, in the input's order.
    async fn embed(&self, model: &str, input: &[String]) -> Result<Vec<Vec<f32>>>;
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
}
