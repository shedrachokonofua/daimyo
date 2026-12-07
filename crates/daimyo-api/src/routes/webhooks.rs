//! Verified webhook ingress: `POST /v1/orgs/{org}/webhooks/{name}` (§12.4, W5).
//!
//! The route carries no bearer authentication: possession of the shared token
//! or the HMAC secret *is* the authentication. A verified body is published as
//! a CloudEvent to `daimyo.<org>.ext.<name>` on the `TRIGGERS-<org>` work-queue
//! stream, where the trigger consumer picks it up (§12.3). Verification
//! failures are `401 unauthenticated`; bodies and header values are never
//! logged.
//!
//! Replays start nothing. An `hmacSha256` request signs its
//! `X-Daimyo-Timestamp` together with the body and is refused outside
//! [`TIMESTAMP_TOLERANCE`] of the server clock. Every verified request is
//! published with a delivery id as its `Nats-Msg-Id` (the signature for
//! `hmacSha256`, the GitLab delivery id for `gitlabToken`), and the `TRIGGERS`
//! stream deduplicates those ids for longer than the tolerance window spans,
//! so a repeated delivery is `409 conflict`.

use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::http::header::HeaderName;
use axum::response::{IntoResponse, Response};
use daimyo_types::crd::WebhookVerify;
use daimyo_types::events::{CloudEvent, EXT_EVENT_V1};
use daimyo_types::ids::OrgName;
use daimyo_types::problem::{Problem, ProblemKind};
use sha2::{Digest, Sha256};

use crate::dto::WebhookAccepted;
use crate::extract::{Bytes, Path};
use crate::state::{ApiState, not_found};

/// How far an `hmacSha256` request's signed timestamp may stray from the
/// server clock, either way (§12.4).
pub const TIMESTAMP_TOLERANCE: Duration = Duration::from_secs(5 * 60);

// A replay can arrive as late as the whole tolerance window after the first
// delivery; the stream must still remember the first one's id by then.
const _: () =
    assert!(2 * TIMESTAMP_TOLERANCE.as_secs() < daimyo_events::TRIGGERS_DUPLICATE_WINDOW.as_secs());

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
        (status = 401, description = "Verification failed, or the signed timestamp is outside the tolerance.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such webhook.", body = crate::dto::ProblemDoc),
        (status = 409, description = "This delivery was already accepted; nothing was published.", body = crate::dto::ProblemDoc),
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
    let now = chrono::Utc::now().timestamp();
    let delivery = match verify(&declared.verify, &*state.secrets, &headers, &body, now).await {
        Ok(delivery) => delivery,
        Err(problem) => return crate::problem_response(problem),
    };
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
    let message_id = match &delivery {
        Some(delivery) => format!("webhook/{}/{delivery}", path.name),
        None => event.id.clone(),
    };
    let ack = js
        .send_publish(
            subject,
            async_nats::jetstream::message::PublishMessage::build()
                .payload(payload.into())
                .message_id(&message_id),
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
    let Ok(ack) = ack.await else {
        return crate::problem_response(unavailable("the trigger stream did not acknowledge"));
    };
    if ack.duplicate {
        return crate::problem_response(
            Problem::new(ProblemKind::Conflict)
                .with_detail("this webhook delivery was already accepted"),
        );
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
/// from the broker's secret store, and returns the delivery id the route
/// deduplicates on.
///
/// `gitlabToken` compares the `X-Gitlab-Token` header in constant time; its
/// delivery id is GitLab's `Idempotency-Key` (else `X-Gitlab-Event-UUID`),
/// and a request carrying neither is not deduplicated. `hmacSha256` verifies
/// `X-Daimyo-Signature: sha256=<hex>` over `<X-Daimyo-Timestamp>.<body>`,
/// refuses a timestamp (Unix seconds) more than [`TIMESTAMP_TOLERANCE`] away
/// from `now`, and uses the signature as the delivery id. The secret at either
/// declaration's path is read at key `token`.
pub async fn verify(
    declared: &WebhookVerify,
    secrets: &dyn daimyo_broker::SecretStore,
    headers: &HeaderMap,
    body: &[u8],
    now: i64,
) -> Result<Option<String>, Problem> {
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
            Ok(headers
                .get("idempotency-key")
                .or_else(|| headers.get("x-gitlab-event-uuid"))
                .map(|delivery| hex::encode(Sha256::digest(delivery.as_bytes()))))
        }
        WebhookVerify::HmacSha256 {
            secret,
            header,
            timestamp_header,
            separator,
            prefix,
        } => {
            let expected = secrets.read(secret, "token").await.map_err(|_| denied())?;
            let sig_header_name = HeaderName::from_bytes(
                header
                    .as_deref()
                    .unwrap_or("x-daimyo-signature")
                    .to_ascii_lowercase()
                    .as_bytes(),
            )
            .map_err(|_| denied())?;
            let ts_header_name = HeaderName::from_bytes(
                timestamp_header
                    .as_deref()
                    .unwrap_or("x-daimyo-timestamp")
                    .to_ascii_lowercase()
                    .as_bytes(),
            )
            .map_err(|_| denied())?;
            let sep = separator.as_deref().unwrap_or(".");
            let pfx = prefix.as_deref().unwrap_or("sha256=");

            let timestamp = headers
                .get(&ts_header_name)
                .and_then(|value| value.to_str().ok())
                .ok_or_else(denied)?;
            let presented = headers
                .get(&sig_header_name)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.strip_prefix(pfx))
                .and_then(|value| hex::decode(value).ok())
                .ok_or_else(denied)?;
            let computed = hmac_sha256(
                expected.expose().as_bytes(),
                &[timestamp.as_bytes(), sep.as_bytes(), body],
            );
            if !constant_time_eq(&presented, &computed) {
                return Err(denied());
            }
            let signed_at: i64 = timestamp.parse().map_err(|_| denied())?;
            if signed_at.abs_diff(now) > TIMESTAMP_TOLERANCE.as_secs() {
                return Err(Problem::new(ProblemKind::Unauthenticated).with_detail(
                    "the webhook timestamp is more than 5 minutes from the server clock",
                ));
            }
            Ok(Some(hex::encode(computed)))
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

/// HMAC-SHA256 under `key` of the concatenation of `message` (RFC 2104, block
/// size 64).
fn hmac_sha256(key: &[u8], message: &[&[u8]]) -> [u8; 32] {
    let mut block = [0u8; 64];
    if key.len() > block.len() {
        block[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let mut inner = Sha256::new();
    inner.update(block.map(|byte| byte ^ 0x36));
    for part in message {
        inner.update(part);
    }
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

    /// When the signed test requests were made.
    const NOW: i64 = 1_791_590_400;

    /// The RFC 4231 test vector (key `0x0b * 20`, data `Hi There`).
    #[test]
    fn hmac_matches_the_rfc_vector() {
        let mac = hmac_sha256(&[0x0b; 20], &[b"Hi There"]);
        assert_eq!(
            hex::encode(mac),
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"
        );
        assert_eq!(
            hmac_sha256(&[0x0b; 20], &[b"Hi", b" There"]),
            mac,
            "the message parts are concatenated"
        );
    }

    /// Headers signing `body` at `timestamp` under `key`.
    fn signed(key: &[u8], timestamp: i64, body: &[u8]) -> HeaderMap {
        let timestamp = timestamp.to_string();
        let mac = hex::encode(hmac_sha256(key, &[timestamp.as_bytes(), b".", body]));
        let mut headers = HeaderMap::new();
        headers.insert("x-daimyo-timestamp", timestamp.parse().unwrap());
        headers.insert(
            "x-daimyo-signature",
            format!("sha256={mac}").parse().unwrap(),
        );
        headers
    }

    fn hmac_hook() -> WebhookVerify {
        WebhookVerify::HmacSha256 {
            secret: "orgs/seven30/webhooks/ci".to_owned(),
            header: None,
            timestamp_header: None,
            separator: None,
            prefix: None,
        }
    }

    fn grafana_hmac_hook() -> WebhookVerify {
        WebhookVerify::HmacSha256 {
            secret: "orgs/seven30/webhooks/grafana".to_owned(),
            header: Some("X-Grafana-Alerting-Signature".to_owned()),
            timestamp_header: Some("X-Grafana-Alerting-Timestamp".to_owned()),
            separator: Some(":".to_owned()),
            prefix: Some(String::new()),
        }
    }

    fn secrets() -> StaticSecrets {
        StaticSecrets::new()
            .insert("orgs/seven30/webhooks/gitlab", "token", "s3cret")
            .insert("orgs/seven30/webhooks/ci", "token", "hmac-key")
            .insert("orgs/seven30/webhooks/grafana", "token", "grafana-key")
    }

    #[tokio::test]
    async fn good_tokens_verify_and_bad_ones_do_not() {
        let secrets = secrets();
        let body = br#"{"status":"smoke_passed"}"#;
        let gitlab = WebhookVerify::GitlabToken {
            secret: "orgs/seven30/webhooks/gitlab".to_owned(),
        };

        let mut headers = HeaderMap::new();
        headers.insert("x-gitlab-token", "s3cret".parse().unwrap());
        assert_eq!(
            verify(&gitlab, &secrets, &headers, body, NOW)
                .await
                .expect("good token verifies"),
            None,
            "a request without a delivery id is not deduplicated"
        );
        headers.insert("x-gitlab-event-uuid", "event-1".parse().unwrap());
        let by_event = verify(&gitlab, &secrets, &headers, body, NOW)
            .await
            .expect("good token verifies");
        assert!(by_event.is_some(), "the event uuid is the delivery id");
        headers.insert("idempotency-key", "retry-1".parse().unwrap());
        let by_key = verify(&gitlab, &secrets, &headers, body, NOW)
            .await
            .expect("good token verifies");
        assert!(
            by_key.is_some() && by_key != by_event,
            "the idempotency key wins over the event uuid"
        );

        let mut bad = HeaderMap::new();
        bad.insert("x-gitlab-token", "wrong".parse().unwrap());
        assert!(
            verify(&gitlab, &secrets, &bad, body, NOW).await.is_err(),
            "a bad token is rejected"
        );

        let good = signed(b"hmac-key", NOW, body);
        let delivery = verify(&hmac_hook(), &secrets, &good, body, NOW)
            .await
            .expect("a good signature verifies");
        assert_eq!(
            delivery,
            Some(hex::encode(hmac_sha256(
                b"hmac-key",
                &[NOW.to_string().as_bytes(), b".", body]
            ))),
            "the signature is the delivery id"
        );

        let tampered = signed(b"hmac-key", NOW, b"{}");
        assert!(
            verify(&hmac_hook(), &secrets, &tampered, body, NOW)
                .await
                .is_err(),
            "a signature over another body is rejected"
        );

        let mut moved = signed(b"hmac-key", NOW, body);
        moved.insert("x-daimyo-timestamp", (NOW + 1).to_string().parse().unwrap());
        assert!(
            verify(&hmac_hook(), &secrets, &moved, body, NOW + 1)
                .await
                .is_err(),
            "the timestamp is signed"
        );

        assert!(
            verify(&hmac_hook(), &secrets, &HeaderMap::new(), body, NOW)
                .await
                .is_err(),
            "a missing signature is rejected"
        );

        let mut untimed = HeaderMap::new();
        untimed.insert(
            "x-daimyo-signature",
            format!("sha256={}", hex::encode(hmac_sha256(b"hmac-key", &[body])))
                .parse()
                .unwrap(),
        );
        assert!(
            verify(&hmac_hook(), &secrets, &untimed, body, NOW)
                .await
                .is_err(),
            "a signature without a timestamp is rejected"
        );
    }

    #[tokio::test]
    async fn timestamps_outside_the_tolerance_are_refused() {
        let secrets = secrets();
        let body = br#"{"status":"smoke_passed"}"#;
        let tolerance = TIMESTAMP_TOLERANCE.as_secs() as i64;
        for at in [NOW - tolerance, NOW + tolerance] {
            verify(
                &hmac_hook(),
                &secrets,
                &signed(b"hmac-key", at, body),
                body,
                NOW,
            )
            .await
            .expect("a timestamp at the edge of the tolerance verifies");
        }
        for at in [NOW - tolerance - 1, NOW + tolerance + 1] {
            let refused = verify(
                &hmac_hook(),
                &secrets,
                &signed(b"hmac-key", at, body),
                body,
                NOW,
            )
            .await
            .expect_err("a timestamp outside the tolerance is refused");
            assert!(matches!(refused.kind, ProblemKind::Unauthenticated));
        }
    }

    #[tokio::test]
    async fn parameterized_grafana_hmac_verifies_and_rejects_mismatches() {
        let secrets = secrets();
        let body = br#"{"status":"firing","alerts":[{"labels":{"alertname":"HighLatency"}}]}"#;
        let hook = grafana_hmac_hook();

        let ts = NOW.to_string();
        let mac = hex::encode(hmac_sha256(b"grafana-key", &[ts.as_bytes(), b":", body]));
        let mut headers = HeaderMap::new();
        headers.insert("x-grafana-alerting-timestamp", ts.parse().unwrap());
        headers.insert("x-grafana-alerting-signature", mac.parse().unwrap());

        let delivery = verify(&hook, &secrets, &headers, body, NOW)
            .await
            .expect("valid Grafana 13.2 HMAC verifies");
        assert_eq!(delivery, Some(mac.clone()));

        // Prefixing sha256= must fail when prefix is explicitly "".
        let mut with_prefix = headers.clone();
        with_prefix.insert(
            "x-grafana-alerting-signature",
            format!("sha256={mac}").parse().unwrap(),
        );
        assert!(
            verify(&hook, &secrets, &with_prefix, body, NOW)
                .await
                .is_err(),
            "unexpected prefix is rejected when prefix is empty"
        );

        // Signing with "." separator instead of ":" must fail.
        let wrong_sep_mac = hex::encode(hmac_sha256(b"grafana-key", &[ts.as_bytes(), b".", body]));
        let mut wrong_sep = HeaderMap::new();
        wrong_sep.insert("x-grafana-alerting-timestamp", ts.parse().unwrap());
        wrong_sep.insert(
            "x-grafana-alerting-signature",
            wrong_sep_mac.parse().unwrap(),
        );
        assert!(
            verify(&hook, &secrets, &wrong_sep, body, NOW)
                .await
                .is_err(),
            "wrong separator is rejected"
        );

        // Legacy Daimyo headers must not satisfy a Grafana-configured hook.
        let legacy = signed(b"grafana-key", NOW, body);
        assert!(
            verify(&hook, &secrets, &legacy, body, NOW).await.is_err(),
            "wrong header names are rejected"
        );

        // Timestamp outside tolerance is still rejected.
        let stale_ts = (NOW - TIMESTAMP_TOLERANCE.as_secs() as i64 - 1).to_string();
        let stale_mac = hex::encode(hmac_sha256(
            b"grafana-key",
            &[stale_ts.as_bytes(), b":", body],
        ));
        let mut stale = HeaderMap::new();
        stale.insert("x-grafana-alerting-timestamp", stale_ts.parse().unwrap());
        stale.insert("x-grafana-alerting-signature", stale_mac.parse().unwrap());
        assert!(
            verify(&hook, &secrets, &stale, body, NOW).await.is_err(),
            "stale Grafana timestamp is rejected"
        );

        // Invalid configured header name fails cleanly with 401.
        let bad_hook = WebhookVerify::HmacSha256 {
            secret: "orgs/seven30/webhooks/grafana".to_owned(),
            header: Some("bad header\r\n".to_owned()),
            timestamp_header: None,
            separator: None,
            prefix: None,
        };
        assert!(
            verify(&bad_hook, &secrets, &headers, body, NOW)
                .await
                .is_err(),
            "invalid header name fails cleanly"
        );
    }
}
