//! ServiceAccount credentials bound to the task's grants Secret.

use chrono::{DateTime, Utc};
use daimyo_types::grants::SecretBinding;
use k8s_openapi::api::authentication::v1::{BoundObjectReference, TokenRequest, TokenRequestSpec};
use k8s_openapi::api::core::v1::ServiceAccount;
use kube::Api;
use kube::api::PostParams;
use url::Url;

use crate::{BrokerError, Result, SecretString};

/// Server-held API client and public trust material for Kubernetes grants.
pub struct KubernetesTokens {
    client: kube::Client,
    /// API endpoint the sidecar connects to.
    pub upstream: Url,
    /// Cluster trust roots, never a client credential.
    pub ca_pem: String,
}

impl KubernetesTokens {
    /// Reuses the server's Kubernetes client for TokenRequests.
    pub fn new(client: kube::Client, upstream: Url, ca_pem: String) -> Self {
        Self {
            client,
            upstream,
            ca_pem,
        }
    }

    /// Requests a token with default API-server audiences and a Secret binding.
    pub async fn mint(
        &self,
        org: &str,
        service_account: &str,
        secret: &SecretBinding,
        deadline: DateTime<Utc>,
    ) -> Result<SecretString> {
        if secret.name.is_empty() || secret.uid.is_empty() {
            return Err(BrokerError::Grant(
                "Kubernetes grant requires a grants Secret name and UID".into(),
            ));
        }
        let accounts: Api<ServiceAccount> =
            Api::namespaced(self.client.clone(), &format!("{org}-tasks"));
        let request = TokenRequest {
            spec: Some(TokenRequestSpec {
                audiences: Some(Vec::new()),
                bound_object_ref: Some(BoundObjectReference {
                    api_version: Some("v1".into()),
                    kind: Some("Secret".into()),
                    name: Some(secret.name.clone()),
                    uid: Some(secret.uid.clone()),
                }),
                expiration_seconds: Some(expiration_seconds(deadline, Utc::now())),
            }),
            ..Default::default()
        };
        let response = accounts
            .create_token_request(service_account, &PostParams::default(), &request)
            .await
            .map_err(|err| {
                BrokerError::Grant(format!(
                    "Kubernetes TokenRequest for {org}-tasks/{service_account}: {err}"
                ))
            })?;
        let status = response.status.ok_or_else(|| {
            BrokerError::Grant("Kubernetes TokenRequest returned no status".into())
        })?;
        let token = status
            .token
            .filter(|token| !token.is_empty())
            .ok_or_else(|| {
                BrokerError::Grant("Kubernetes TokenRequest returned no token".into())
            })?;
        Ok(SecretString::new(token))
    }
}

fn expiration_seconds(deadline: DateTime<Utc>, now: DateTime<Utc>) -> i64 {
    (deadline - now + chrono::Duration::minutes(5))
        .num_seconds()
        .max(600)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;
    use wiremock::matchers::{body_partial_json, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn token_request_is_secret_bound_and_has_expiry_floor() {
        let api = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/namespaces/personal-tasks/serviceaccounts/dev/token"))
            .and(body_partial_json(serde_json::json!({
                "spec": {
                    "audiences": [],
                    "expirationSeconds": 600,
                    "boundObjectRef": {"apiVersion":"v1", "kind":"Secret", "name":"task-grants", "uid":"secret-uid"}
                }
            })))
            .respond_with(ResponseTemplate::new(201).set_body_json(serde_json::json!({
                "apiVersion":"authentication.k8s.io/v1", "kind":"TokenRequest",
                "metadata":{}, "spec":{"audiences":[]},
                "status":{"token":"bound-token", "expirationTimestamp":"2026-10-24T12:00:00Z"}
            })))
            .expect(1)
            .mount(&api).await;
        let client = kube::Client::try_from(kube::Config::new(api.uri().parse().unwrap())).unwrap();
        let tokens =
            KubernetesTokens::new(client, Url::parse(&api.uri()).unwrap(), "cluster-ca".into());
        let secret = SecretBinding {
            name: "task-grants".into(),
            uid: "secret-uid".into(),
        };
        let token = tokens
            .mint(
                "personal",
                "dev",
                &secret,
                Utc::now() + Duration::seconds(1),
            )
            .await
            .unwrap();
        assert_eq!(token.expose(), "bound-token");
        api.verify().await;
    }

    #[test]
    fn expiration_follows_deadline_plus_grace() {
        let now = Utc::now();
        assert_eq!(expiration_seconds(now + Duration::seconds(900), now), 1200);
        assert_eq!(expiration_seconds(now - Duration::seconds(30), now), 600);
    }

    #[tokio::test]
    async fn missing_service_account_names_the_request() {
        let api = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "apiVersion":"v1", "kind":"Status", "status":"Failure",
                "message":"serviceaccounts dev not found", "reason":"NotFound", "code":404
            })))
            .expect(1)
            .mount(&api)
            .await;
        let client = kube::Client::try_from(kube::Config::new(api.uri().parse().unwrap())).unwrap();
        let tokens = KubernetesTokens::new(client, Url::parse(&api.uri()).unwrap(), String::new());
        let binding = SecretBinding {
            name: "task-grants".into(),
            uid: "uid".into(),
        };
        let error = tokens
            .mint("personal", "dev", &binding, Utc::now())
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("TokenRequest for personal-tasks/dev")
        );
        api.verify().await;
    }

    #[tokio::test]
    async fn empty_uid_is_never_sent_as_an_unbound_request() {
        let api = MockServer::start().await;
        let client = kube::Client::try_from(kube::Config::new(api.uri().parse().unwrap())).unwrap();
        let tokens = KubernetesTokens::new(client, Url::parse(&api.uri()).unwrap(), String::new());
        let binding = SecretBinding {
            name: "task-grants".into(),
            uid: String::new(),
        };
        assert!(
            tokens
                .mint("personal", "dev", &binding, Utc::now())
                .await
                .is_err()
        );
        assert!(api.received_requests().await.unwrap().is_empty());
    }
}
