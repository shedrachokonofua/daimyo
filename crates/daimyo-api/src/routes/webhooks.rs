//! Verified webhook ingress: `POST /v1/orgs/{org}/webhooks/{name}` (§12.4, W5).
//!
//! The route carries no bearer authentication: possession of the shared token
//! or the HMAC secret *is* the authentication. A verified body is published as
//! a CloudEvent to `daimyo.<org>.ext.<name>` on the `TRIGGERS-<org>` work-queue
//! stream, where the trigger consumer picks it up (§12.3). Verification
//! failures are `401 unauthenticated`; bodies and header values are never
//! logged.

use std::sync::Arc;

use axum::Json;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use daimyo_types::crd::WebhookVerify;
use daimyo_types::events::{CloudEvent, EXT_EVENT_V1};
use daimyo_types::ids::OrgName;
use daimyo_types::problem::{Problem, ProblemKind};
use sha2::{Digest, Sha256};

use crate::extract::{Path, Bytes};
use crate::dto::WebhookAccepted;
use crate::state::{ApiState, not_found};

/// Path parameters of the webhook route.
#[derive(serde::Deserialize, utoipa::IntoParams)]
pub struct WebhookPath {
    /// Owning organization.
    #[param(value_type = String)]
    pub org: OrgName,
    /// Webhook name, also the `ext.<name>` subject segment.
    pub name: String,
}

/// `POST /v1/orgs/{org}/webhooks/{name}`.
///
/// Verifies the body per the org spec's webhook declaration and publishes it
/// as a CloudEvent. No bearer token is required (or used) on this route.
#[utoipa::path(
    post,
    path = "/v1/orgs/{org}/webhooks/{name}",
    tag = "webhooks",
    params(WebhookPath),
    responses(
        (status = 200, description = "The body verified and was published.", body = WebhookAccepted),
        (status = 401, description = "Verification failed.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such webhook.", body = crate::dto::ProblemDoc),
    ),
)]
pub async fn receive_webhook(
    State(state): State<Arc<ApiState>>,
    Path(path): Path<WebhookPath>,
    headers: HeaderMap,
    Bytes(body): Bytes,
) -> Response {
    let spec = match state.org_spec(&path.org).await {
        Ok(spec) => spec,
        Err(problem) => return crate::problem_response(problem),
    };
    let Some(declared) = spec.webhooks.iter().find(|hook| hook.name == path.name) else {
        return crate::problem_response(not_found("webhook", &path.name));
    };
    if let Err(problem) = verify(&declared.verify, &*state.secrets, &headers, &body).await {
        return crate::problem_response(problem);
    }
    let data = serde_json::from_slice(&body)
        .unwrap_or_else(|_| serde_json::Value::String(String::from_utf8_lossy(&body).into_owned()));
    let subject = format!("daimyo.{}.ext.{}", path.org, path.name);
    let event = CloudEvent::new(
        format!("/orgs/{}/webhooks/{}", path.org, path.name),
        subject.clone(),
        EXT_EVENT_V1,
        0,
        data,
    );
    let js = state.nats.for_org(&path.org);
    if let Err(err) = daimyo_events::ensure_streams(js, &path.org).await {
        return crate::problem_response(unavailable(format!(
            "the trigger stream is unavailable: {err}"
        )));
    }
    let payload = match serde_json::to_vec(&event) {
        Ok(payload) => payload,
        Err(err) => {
            return crate::problem_response(unavailable(format!(
                "the event did not serialize: {err}"
            )));
        }
    };
    let ack = js
        .send_publish(
            subject,
            async_nats::jetstream::message::PublishMessage::build()
                .payload(payload.into())
                .message_id(&event.id),
        )
        .await;
    let ack = match ack {
        Ok(ack) => ack,
        Err(err) => {
            return crate::problem_response(unavailable(format!(
                "the trigger stream is unavailable: {err}"
            )));
        }
    };
    if ack.await.is_err() {
        return crate::problem_response(unavailable("the trigger stream did not acknowledge"));
    }
    (
        axum::http::StatusCode::OK,
        Json(WebhookAccepted {
            accepted: true,
            event_id: event.id,
        }),
    )
        .into_response()
}

/// Verifies `body` per the webhook's declaration, reading the shared secret
/// from the broker's secret store.
///
/// `gitlabToken` compares the `X-Gitlab-Token` header in constant time.
/// `hmacSha256` verifies `X-Daimyo-Signature: sha256=<hex>` over the raw body.
/// The secret at either declaration's path is read at key `token`.
pub async fn verify(
    declared: &WebhookVerify,
    secrets: &dyn daimyo_broker::SecretStore,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<(), Problem> {
    match declared {
        WebhookVerify::GitlabToken { secret } => {
            let expected = secrets.read(secret, "token").await.map_err(|_| denied())?;
            let presented = headers
                .get("x-gitlab-token")
                .and_then(|value| value.to_str().ok())
                .ok_or_else(denied)?;
            if !constant_time_eq(presented.as_bytes(), expected.expose().as_bytes()) {
                return Err(denied());
            }
            Ok(())
        }
        WebhookVerify::HmacSha256 { secret } => {
            let expected = secrets.read(secret, "token").await.map_err(|_| denied())?;
            let presented = headers
                .get("x-daimyo-signature")
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.strip_prefix("sha256="))
                .and_then(|value| hex::decode(value).ok())
                .ok_or_else(denied)?;
            let computed = hmac_sha256(expected.expose().as_bytes(), body);
            if !constant_time_eq(&presented, &computed) {
                return Err(denied());
            }
            Ok(())
        }
    }
}

/// A 401 naming no secret and no header value.
fn denied() -> Problem {
    Problem::new(ProblemKind::Unauthenticated).with_detail("webhook verification failed")
}

/// A 503 wrapping `detail`.
fn unavailable(detail: impl Into<String>) -> Problem {
    Problem::new(ProblemKind::Unavailable).with_detail(detail)
}

/// Compares two byte strings without leaking their content through timing.
///
/// The length check leaks length; that is accepted (it is what secret
/// comparisons standardly leak).
fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    left.iter()
        .zip(right)
        .fold(0u8, |diff, (left, right)| diff | (left ^ right))
        == 0
}

/// HMAC-SHA256 of `message` under `key` (RFC 2104, block size 64).
fn hmac_sha256(key: &[u8], message: &[u8]) -> [u8; 32] {
    let mut block = [0u8; 64];
    if key.len() > block.len() {
        block[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let mut inner = Sha256::new();
    inner.update(block.map(|byte| byte ^ 0x36));
    inner.update(message);
    let inner = inner.finalize();
    let mut outer = Sha256::new();
    outer.update(block.map(|byte| byte ^ 0x5c));
    outer.update(inner);
    let computed = outer.finalize();
    let mut mac = [0u8; 32];
    mac.copy_from_slice(&computed);
    mac
}

#[cfg(test)]
mod tests {
    use super::*;

    use daimyo_broker::StaticSecrets;

    /// The RFC 4231 test vector (key `0x0b * 20`, data `Hi There`).
    #[test]
    fn hmac_matches_the_rfc_vector() {
        let mac = hmac_sha256(&[0x0b; 20], b"Hi There");
        assert_eq!(
            hex::encode(mac),
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"
        );
    }

    #[tokio::test]
    async fn good_tokens_verify_and_bad_ones_do_not() {
        let secrets = StaticSecrets::new()
            .insert("orgs/seven30/webhooks/gitlab", "token", "s3cret")
            .insert("orgs/seven30/webhooks/ci", "token", "hmac-key");
        let body = br#"{"status":"smoke_passed"}"#;

        let mut headers = HeaderMap::new();
        headers.insert("x-gitlab-token", "s3cret".parse().unwrap());
        verify(
            &WebhookVerify::GitlabToken {
                secret: "orgs/seven30/webhooks/gitlab".to_owned(),
            },
            &secrets,
            &headers,
            body,
        )
        .await
        .expect("good token verifies");

        let mut bad = HeaderMap::new();
        bad.insert("x-gitlab-token", "wrong".parse().unwrap());
        assert!(
            verify(
                &WebhookVerify::GitlabToken {
                    secret: "orgs/seven30/webhooks/gitlab".to_owned(),
                },
                &secrets,
                &bad,
                body,
            )
            .await
            .is_err(),
            "a bad token is rejected"
        );

        let mac = hex::encode(hmac_sha256(b"hmac-key", body));
        let mut signed = HeaderMap::new();
        signed.insert(
            "x-daimyo-signature",
            format!("sha256={mac}").parse().unwrap(),
        );
        verify(
            &WebhookVerify::HmacSha256 {
                secret: "orgs/seven30/webhooks/ci".to_owned(),
            },
            &secrets,
            &signed,
            body,
        )
        .await
        .expect("a good signature verifies");

        let mut tampered = HeaderMap::new();
        tampered.insert(
            "x-daimyo-signature",
            format!("sha256={}", hex::encode(hmac_sha256(b"hmac-key", b"{}")))
                .parse()
                .unwrap(),
        );
        assert!(
            verify(
                &WebhookVerify::HmacSha256 {
                    secret: "orgs/seven30/webhooks/ci".to_owned(),
                },
                &secrets,
                &tampered,
                body,
            )
            .await
            .is_err(),
            "a signature over another body is rejected"
        );

        assert!(
            verify(
                &WebhookVerify::HmacSha256 {
                    secret: "orgs/seven30/webhooks/ci".to_owned(),
                },
                &secrets,
                &HeaderMap::new(),
                body,
            )
            .await
            .is_err(),
            "a missing signature is rejected"
        );
    }
}
