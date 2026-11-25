//! The org's token endpoint: RFC 8693 token exchange for workload tokens (§7.6).
//!
//! A service that received a workload token addressed to itself exchanges it
//! here, at the token's own issuer, for a token of the same workload addressed
//! to a downstream service. There is no client authentication: the subject
//! token is the credential, and `Org.spec.tokenExchange` decides which
//! audiences it may be exchanged between.

use std::collections::HashMap;
use std::sync::Arc;

use axum::Json;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use daimyo_identity::{
    ACCESS_TOKEN_TYPE, AuthError, ExchangeError, JWT_TOKEN_TYPE, SubjectToken,
    TOKEN_EXCHANGE_GRANT_TYPE, exchange_permitted,
};
use daimyo_store::audit::{AuditRecord, Decision};
use daimyo_types::ids::OrgName;
use serde::Serialize;
use serde_json::json;

use crate::extract::{Bytes, Path};
use crate::state::{ApiState, unavailable};

/// The audit action of a token exchange decision (§15.2).
const ACTION: &str = "token::exchange";

/// Longest `audience` the endpoint reads. A longer one names no audience any
/// rule could list, and is kept out of the audit row.
const MAX_AUDIENCE_BYTES: usize = 255;

/// The form parameters the endpoint reads. One sent twice is a malformed
/// request (RFC 6749 §3.2); a parameter outside this list is ignored.
const PARAMETERS: [&str; 8] = [
    "grant_type",
    "subject_token",
    "subject_token_type",
    "requested_token_type",
    "audience",
    "resource",
    "actor_token",
    "actor_token_type",
];

/// The form body of `POST /orgs/{org}/token` (RFC 8693 §2.1).
#[derive(utoipa::ToSchema)]
#[allow(dead_code)]
pub struct TokenExchangeRequestDoc {
    /// `urn:ietf:params:oauth:grant-type:token-exchange`.
    pub grant_type: String,
    /// A workload token this org issued, without a `purpose` claim.
    pub subject_token: String,
    /// `urn:ietf:params:oauth:token-type:access_token` or `…:jwt`.
    pub subject_token_type: String,
    /// The one audience the new token is for.
    pub audience: String,
    /// `urn:ietf:params:oauth:token-type:access_token`, when sent.
    pub requested_token_type: Option<String>,
}

/// A successful exchange (RFC 8693 §2.2.1).
#[derive(Clone, Debug, Serialize, utoipa::ToSchema)]
pub struct TokenExchangeDoc {
    /// The token for the requested audience.
    pub access_token: String,
    /// `urn:ietf:params:oauth:token-type:access_token`.
    pub issued_token_type: String,
    /// `Bearer`.
    pub token_type: String,
    /// Seconds until the token expires: at most 300, and never past the
    /// subject token's own expiry.
    pub expires_in: u64,
}

/// A refused exchange (RFC 6749 §5.2).
#[derive(Clone, Debug, Serialize, utoipa::ToSchema)]
pub struct OAuthErrorDoc {
    /// `invalid_request`, `unsupported_grant_type`, `invalid_grant` or
    /// `invalid_target`.
    pub error: String,
    /// Why, in words. Never the token.
    pub error_description: String,
}

/// `POST /orgs/{org}/token` — exchanges a workload token of this org for one
/// of the same workload addressed to another audience (RFC 8693, §7.6).
///
/// No bearer token and no client authentication: the subject token is the
/// credential. Refusals are RFC 6749 §5.2 errors with status 400; an unknown
/// org (404) and an unreachable store or signer (503) are problem documents,
/// as on the org's other issuer routes.
#[utoipa::path(
    post,
    path = "/orgs/{org}/token",
    tag = "meta",
    params(("org" = String, Path, description = "Organization name")),
    request_body(content = TokenExchangeRequestDoc, content_type = "application/x-www-form-urlencoded"),
    responses(
        (status = 200, description = "The token for the requested audience.", body = TokenExchangeDoc),
        (status = 400, description = "The exchange was refused: `invalid_request`, `unsupported_grant_type`, `invalid_grant` (the subject token) or `invalid_target` (the audience).", body = OAuthErrorDoc),
        (status = 404, description = "No such organization.", body = crate::dto::ProblemDoc),
        (status = 503, description = "The store or the org's signing keys are unavailable.", body = crate::dto::ProblemDoc),
    ),
)]
pub async fn token(
    State(state): State<Arc<ApiState>>,
    Path(org): Path<OrgName>,
    headers: HeaderMap,
    Bytes(body): Bytes,
) -> Response {
    // Only real orgs are issuers, and only they get a metric series.
    let spec = match state.org_spec(&org).await {
        Ok(spec) => spec,
        Err(problem) => return crate::problem_response(problem),
    };
    let refuse = |refusal: Refusal| {
        state
            .engine
            .metrics
            .observe_token_exchange(org.as_str(), refusal.code);
        refusal.into_response()
    };

    let request = match ExchangeRequest::parse(&headers, &body) {
        Ok(request) => request,
        Err(refusal) => return refuse(refusal),
    };
    let subject = match state
        .authenticator()
        .verify_subject_token(&org, &request.subject_token)
        .await
    {
        Ok(subject) => subject,
        Err(AuthError::JwksUnavailable(err)) => {
            tracing::warn!(%org, error = %err, "org signing keys are unavailable");
            return crate::problem_response(unavailable(format!(
                "the signing keys of org {org} are unavailable"
            )));
        }
        // Nothing is known about who sent an unverifiable token, so the
        // refusal is counted and not audited: the audit chain holds decisions
        // about workloads, and an anonymous caller cannot append to it.
        Err(err) => {
            return refuse(Refusal::new(
                "invalid_grant",
                format!("the subject token was not accepted: {err}"),
            ));
        }
    };

    let request_id = crate::request_id(&headers);
    let audit = |decision: Decision, reason: Option<&'static str>| AuditRecord {
        org: org.clone(),
        principal: subject.sub(),
        act: daimyo_authz::act_chain(subject.principal()),
        action: ACTION.to_owned(),
        resource: format!("orgs/{org}/token"),
        decision,
        policy_ids: Vec::new(),
        request_id: Some(request_id.clone()),
        detail: exchange_detail(&subject, &request.audience, reason),
    };
    let deny = |code: &'static str, reason: &'static str, description: String| {
        (
            audit(Decision::Deny, Some(reason)),
            Refusal::new(code, description),
        )
    };

    let refused =
        if !exchange_permitted(&spec.token_exchange, subject.audience(), &request.audience) {
            Some(deny(
                "invalid_target",
                "audience-not-permitted",
                format!(
                    "org {org} permits no exchange of a token for `{}` into the requested audience",
                    subject.audience()
                ),
            ))
        } else {
            match state.workload_is_live(&org, subject.workload()).await {
                Ok(true) => None,
                Ok(false) => Some(deny(
                    "invalid_grant",
                    "workload-ended",
                    "the workload the subject token identifies has ended".to_owned(),
                )),
                Err(problem) => return crate::problem_response(problem),
            }
        };
    if let Some((record, refusal)) = refused {
        // The refusal stands whether or not its row could be written.
        if let Err(err) = state.store().append_audit(&record).await {
            tracing::warn!(%org, error = %err, "a refused token exchange was not audited");
        }
        return refuse(refusal);
    }

    let exchanged = match state
        .task_issuer()
        .exchange(
            &subject,
            &spec.token_exchange,
            &request.audience,
            chrono::Utc::now(),
        )
        .await
    {
        Ok(exchanged) => exchanged,
        Err(ExchangeError::NotPermitted) => {
            return refuse(Refusal::new(
                "invalid_target",
                format!("org {org} permits no exchange into the requested audience"),
            ));
        }
        Err(ExchangeError::Issue(err)) => {
            tracing::warn!(%org, error = %err, "an exchanged token could not be signed");
            return crate::problem_response(unavailable(format!(
                "the signing keys of org {org} are unavailable"
            )));
        }
    };
    // No token leaves without its row on the chain (§15.2).
    if let Err(err) = state
        .store()
        .append_audit(&audit(Decision::Allow, None))
        .await
    {
        return crate::problem_response(crate::state::unavailable_store(err));
    }
    state
        .engine
        .metrics
        .observe_token_exchange(org.as_str(), "issued");
    (
        [
            (header::CONTENT_TYPE, "application/json"),
            (header::CACHE_CONTROL, "no-store"),
            (header::PRAGMA, "no-cache"),
        ],
        Json(TokenExchangeDoc {
            access_token: exchanged.token,
            issued_token_type: ACCESS_TOKEN_TYPE.to_owned(),
            token_type: "Bearer".to_owned(),
            expires_in: exchanged.expires_in,
        }),
    )
        .into_response()
}

/// What an audit row says about one exchange decision: the workload, the
/// audience its token was for, the audience it asked for, and why it was
/// refused when it was.
fn exchange_detail(
    subject: &SubjectToken,
    audience: &str,
    reason: Option<&'static str>,
) -> serde_json::Value {
    let mut detail = json!({
        "workload": subject.sub(),
        "from": subject.audience(),
        "audience": audience,
    });
    if let Some(reason) = reason {
        detail["reason"] = json!(reason);
    }
    detail
}

/// A well-formed exchange request.
struct ExchangeRequest {
    subject_token: String,
    audience: String,
}

impl ExchangeRequest {
    /// Reads the form body, refusing everything the endpoint does not serve.
    fn parse(headers: &HeaderMap, body: &[u8]) -> Result<Self, Refusal> {
        let invalid = |description: &str| Refusal::new("invalid_request", description.to_owned());
        let form = headers
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(';').next())
            .is_some_and(|media| {
                media
                    .trim()
                    .eq_ignore_ascii_case("application/x-www-form-urlencoded")
            });
        if !form {
            return Err(invalid(
                "the request body must be application/x-www-form-urlencoded",
            ));
        }
        let mut fields: HashMap<&'static str, String> = HashMap::new();
        for (name, value) in url::form_urlencoded::parse(body) {
            let Some(known) = PARAMETERS.iter().copied().find(|known| *known == name) else {
                continue;
            };
            if fields.insert(known, value.into_owned()).is_some() {
                return Err(Refusal::new(
                    "invalid_request",
                    format!("`{known}` is given more than once"),
                ));
            }
        }
        let mut take = |name: &str| fields.remove(name).filter(|value| !value.is_empty());

        let Some(grant_type) = take("grant_type") else {
            return Err(invalid("`grant_type` is required"));
        };
        if grant_type != TOKEN_EXCHANGE_GRANT_TYPE {
            return Err(Refusal::new(
                "unsupported_grant_type",
                format!("the only grant type is {TOKEN_EXCHANGE_GRANT_TYPE}"),
            ));
        }
        if take("actor_token").is_some() || take("actor_token_type").is_some() {
            return Err(invalid("`actor_token` is not supported"));
        }
        if take("resource").is_some() {
            return Err(invalid(
                "`resource` is not supported: name the target with `audience`",
            ));
        }
        let Some(subject_token) = take("subject_token") else {
            return Err(invalid("`subject_token` is required"));
        };
        match take("subject_token_type").as_deref() {
            Some(ACCESS_TOKEN_TYPE | JWT_TOKEN_TYPE) => {}
            Some(_) => {
                return Err(invalid(
                    "`subject_token_type` must be the access_token or jwt token type",
                ));
            }
            None => return Err(invalid("`subject_token_type` is required")),
        }
        if take("requested_token_type").is_some_and(|requested| requested != ACCESS_TOKEN_TYPE) {
            return Err(invalid(
                "`requested_token_type` must be the access_token token type",
            ));
        }
        let Some(audience) = take("audience") else {
            return Err(invalid("`audience` is required"));
        };
        if audience.len() > MAX_AUDIENCE_BYTES {
            return Err(Refusal::new(
                "invalid_target",
                format!("`audience` is longer than {MAX_AUDIENCE_BYTES} bytes"),
            ));
        }
        Ok(Self {
            subject_token,
            audience,
        })
    }
}

/// An RFC 6749 §5.2 error: its code and a description that never holds the token.
struct Refusal {
    code: &'static str,
    description: String,
}

impl Refusal {
    fn new(code: &'static str, description: String) -> Self {
        Self { code, description }
    }

    fn into_response(self) -> Response {
        (
            StatusCode::BAD_REQUEST,
            [
                (header::CONTENT_TYPE, "application/json"),
                (header::CACHE_CONTROL, "no-store"),
                (header::PRAGMA, "no-cache"),
            ],
            Json(OAuthErrorDoc {
                error: self.code.to_owned(),
                error_description: self.description,
            }),
        )
            .into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn form(pairs: &[(&str, &str)]) -> (HeaderMap, Vec<u8>) {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            "application/x-www-form-urlencoded; charset=UTF-8"
                .parse()
                .unwrap(),
        );
        let body = url::form_urlencoded::Serializer::new(String::new())
            .extend_pairs(pairs)
            .finish();
        (headers, body.into_bytes())
    }

    fn valid() -> Vec<(&'static str, &'static str)> {
        vec![
            ("grant_type", TOKEN_EXCHANGE_GRANT_TYPE),
            ("subject_token", "a.b.c"),
            ("subject_token_type", ACCESS_TOKEN_TYPE),
            ("audience", "deskplane"),
        ]
    }

    fn code_of(pairs: &[(&str, &str)]) -> Option<&'static str> {
        let (headers, body) = form(pairs);
        ExchangeRequest::parse(&headers, &body)
            .err()
            .map(|refusal| refusal.code)
    }

    #[test]
    fn a_well_formed_request_parses() {
        let (headers, body) = form(&valid());
        let request = ExchangeRequest::parse(&headers, &body).ok().unwrap();
        assert_eq!(request.subject_token, "a.b.c");
        assert_eq!(request.audience, "deskplane");

        let mut jwt_typed = valid();
        jwt_typed[2] = ("subject_token_type", JWT_TOKEN_TYPE);
        jwt_typed.push(("requested_token_type", ACCESS_TOKEN_TYPE));
        jwt_typed.push(("scope", "ignored"));
        assert_eq!(code_of(&jwt_typed), None);
    }

    #[test]
    fn malformed_requests_are_refused_by_code() {
        let without = |name: &str| -> Vec<(&'static str, &'static str)> {
            valid()
                .into_iter()
                .filter(|(key, _)| *key != name)
                .collect()
        };
        let with = |name: &'static str, value: &'static str| {
            let mut pairs = without(name);
            pairs.push((name, value));
            pairs
        };
        for name in [
            "grant_type",
            "subject_token",
            "subject_token_type",
            "audience",
        ] {
            assert_eq!(code_of(&without(name)), Some("invalid_request"), "{name}");
            assert_eq!(code_of(&with(name, "")), Some("invalid_request"), "{name}");
        }
        assert_eq!(
            code_of(&with("grant_type", "client_credentials")),
            Some("unsupported_grant_type")
        );
        assert_eq!(
            code_of(&with(
                "subject_token_type",
                "urn:ietf:params:oauth:token-type:id_token"
            )),
            Some("invalid_request")
        );
        for (name, value) in [
            ("requested_token_type", JWT_TOKEN_TYPE),
            ("actor_token", "a.b.c"),
            ("resource", "https://deskplane.example"),
            // A second audience: exactly one is served.
            ("audience", "pop"),
        ] {
            let mut pairs = valid();
            pairs.push((name, value));
            assert_eq!(code_of(&pairs), Some("invalid_request"), "{name}");
        }
        let long = "a".repeat(MAX_AUDIENCE_BYTES + 1);
        let mut pairs: Vec<(&str, &str)> = without("audience");
        pairs.push(("audience", &long));
        assert_eq!(code_of(&pairs), Some("invalid_target"));

        // JSON, or no content type at all, is not a token request.
        let (_, body) = form(&valid());
        let mut json_headers = HeaderMap::new();
        json_headers.insert(header::CONTENT_TYPE, "application/json".parse().unwrap());
        for headers in [json_headers, HeaderMap::new()] {
            assert_eq!(
                ExchangeRequest::parse(&headers, &body)
                    .err()
                    .map(|refusal| refusal.code),
                Some("invalid_request")
            );
        }
    }
}
