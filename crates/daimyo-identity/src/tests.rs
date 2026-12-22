//! Acceptance tests for inbound authentication and task-token issuing.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use chrono::{TimeDelta, Utc};
use daimyo_types::crd::TokenExchangeRule;
use daimyo_types::ids::{
    AgentName, OperationName, OrgName, ProjectName, RevisionId, SessionId, TaskId,
};
use daimyo_types::principal::{Actor, Principal};
use daimyo_types::task::{TriggerInfo, TriggerKind};
use daimyo_types::workload::Workload;
use p256::ecdsa::SigningKey;
use p256::ecdsa::signature::Signer as _;
use p256::elliptic_curve::Generate;
use p256::elliptic_curve::pkcs8::{EncodePrivateKey, EncodePublicKey};
use serde_json::{Value, json};
use url::Url;
use wiremock::matchers::{body_json, header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use crate::authenticator::{Authenticator, Clock, IssuerConfig, JWKS_MAX_AGE, TaskTokenVerifier};
use crate::error::{AuthError, ExchangeError, SignerError};
use crate::exchange::{EXCHANGED_TOKEN_TTL_SECONDS, exchange_permitted};
use crate::issuer::{TaskClaims, TaskTokenIssuer};
use crate::jwk::{Es256PublicJwk, Jwks};
use crate::jwt;
use crate::signer::{LocalSigner, Signer, TransitSigner};

fn org() -> OrgName {
    OrgName::new("seven30").unwrap()
}

struct Minted {
    key: SigningKey,
    jwk: Es256PublicJwk,
}

fn mint_key(kid: &str) -> Minted {
    let key = SigningKey::generate();
    let jwk = Es256PublicJwk::from_verifying_key(kid, key.verifying_key());
    Minted { key, jwk }
}

fn compact(key: &SigningKey, kid: &str, claims: &Value) -> String {
    jwt::sign_es256(kid, key, claims).unwrap()
}

fn user_claims(issuer: &str, exp: i64, nbf: Option<i64>) -> Value {
    let mut claims = json!({
        "iss": issuer,
        "aud": "daimyo",
        "exp": exp,
        "preferred_username": "shdrch",
        "groups": ["platform", "oncall"],
    });
    if let Some(nbf) = nbf {
        claims["nbf"] = json!(nbf);
    }
    claims
}

fn user_issuer(server: &MockServer) -> IssuerConfig {
    IssuerConfig {
        issuer: Url::parse(&server.uri()).unwrap(),
        jwks_uri: Url::parse(&format!("{}/jwks.json", server.uri())).unwrap(),
        audiences: vec!["daimyo".to_owned()],
        principal_claim: "preferred_username".to_owned(),
        principal_prefix: "user:".to_owned(),
        required_claims: Vec::new(),
        groups_claim: Some("groups".to_owned()),
    }
}

fn service_issuer(server: &MockServer) -> IssuerConfig {
    IssuerConfig {
        issuer: Url::parse(&format!("{}/gitlab", server.uri())).unwrap(),
        jwks_uri: Url::parse(&format!("{}/gitlab/keys", server.uri())).unwrap(),
        audiences: vec!["daimyo".to_owned()],
        principal_claim: "project_path".to_owned(),
        principal_prefix: "ci:".to_owned(),
        required_claims: Vec::new(),
        groups_claim: None,
    }
}

async fn mount_jwks(server: &MockServer, route: &str, keys: &Jwks) {
    Mock::given(method("GET"))
        .and(path(route))
        .respond_with(ResponseTemplate::new(200).set_body_json(keys.to_value()))
        .mount(server)
        .await;
}

fn authenticator() -> Authenticator {
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let verifier = TaskTokenVerifier::new(
        Url::parse("https://daimyo.example").unwrap(),
        Arc::new(LocalSigner::generate([])),
    );
    Authenticator::new(http, verifier)
}

#[tokio::test]
async fn user_token_maps_to_user_principal_with_groups() {
    let minted = mint_key("user-key");
    let server = MockServer::start().await;
    mount_jwks(
        &server,
        "/jwks.json",
        &Jwks {
            keys: vec![minted.jwk.clone()],
        },
    )
    .await;
    let issuer = user_issuer(&server);
    let token = compact(
        &minted.key,
        "user-key",
        &user_claims(issuer.issuer.as_str(), Utc::now().timestamp() + 600, None),
    );

    let principal = authenticator()
        .authenticate(&org(), &[issuer], &token)
        .await
        .unwrap();

    assert_eq!(
        principal,
        Principal::User {
            org: org(),
            id: "shdrch".into(),
            groups: vec!["platform".into(), "oncall".into()],
        }
    );
    assert_eq!(principal.sub(), "user:shdrch");
}

/// Keycloak signs RS256 and publishes an `RSA-OAEP` encryption key in the
/// same JWKS; the signing key must verify and the encryption key be ignored.
#[tokio::test]
async fn keycloak_rs256_token_verifies_and_hs256_confusion_is_rejected() {
    let pem = include_str!("testdata/rsa-test-key.pem");
    let n = include_str!("testdata/rsa-test-key.n").trim();
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/jwks.json"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"keys": [
            {"kid": "kc-enc", "kty": "RSA", "alg": "RSA-OAEP", "use": "enc", "n": n, "e": "AQAB"},
            {"kid": "kc-sig", "kty": "RSA", "alg": "RS256", "use": "sig", "n": n, "e": "AQAB"},
        ]})))
        .mount(&server)
        .await;
    let issuer = user_issuer(&server);
    let claims = user_claims(issuer.issuer.as_str(), Utc::now().timestamp() + 600, None);

    let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256);
    header.kid = Some("kc-sig".to_owned());
    let token = jsonwebtoken::encode(
        &header,
        &claims,
        &jsonwebtoken::EncodingKey::from_rsa_pem(pem.as_bytes()).unwrap(),
    )
    .unwrap();
    let auth = authenticator();
    let principal = auth
        .authenticate(&org(), std::slice::from_ref(&issuer), &token)
        .await
        .unwrap();
    assert_eq!(principal.sub(), "user:shdrch");

    // HS256 keyed with public material must never verify against an RSA key.
    let mut forged_header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256);
    forged_header.kid = Some("kc-sig".to_owned());
    let forged = jsonwebtoken::encode(
        &forged_header,
        &claims,
        &jsonwebtoken::EncodingKey::from_secret(n.as_bytes()),
    )
    .unwrap();
    assert!(matches!(
        auth.authenticate(&org(), &[issuer], &forged).await,
        Err(AuthError::BadSignature)
    ));
}

#[tokio::test]
async fn service_prefix_maps_to_service_principal() {
    let minted = mint_key("ci-key");
    let server = MockServer::start().await;
    mount_jwks(
        &server,
        "/gitlab/keys",
        &Jwks {
            keys: vec![minted.jwk.clone()],
        },
    )
    .await;
    let issuer = service_issuer(&server);
    let token = compact(
        &minted.key,
        "ci-key",
        &json!({
            "iss": issuer.issuer.as_str(),
            "aud": ["daimyo"],
            "exp": Utc::now().timestamp() + 600,
            "project_path": "seven30/marrow",
        }),
    );

    let principal = authenticator()
        .authenticate(&org(), &[issuer], &token)
        .await
        .unwrap();

    assert_eq!(
        principal,
        Principal::Service {
            org: org(),
            id: "ci:seven30/marrow".into(),
        }
    );
    assert_eq!(principal.sub(), "ci:seven30/marrow");
}

/// A service is never given a person's `sub` (P1). Only the exact prefix
/// `user:` makes a user, so an issuer mapped with `user:eval-`, or a service
/// claim that itself begins `user:`, would yield a service called
/// `user:…`: the same `sub` as a person, with another memory namespace.
#[tokio::test]
async fn a_service_mapping_that_would_carry_a_users_sub_is_refused() {
    let minted = mint_key("ci-key");
    let server = MockServer::start().await;
    mount_jwks(
        &server,
        "/gitlab/keys",
        &Jwks {
            keys: vec![minted.jwk.clone()],
        },
    )
    .await;
    let token = |issuer: &IssuerConfig, id: &str| {
        compact(
            &minted.key,
            "ci-key",
            &json!({
                "iss": issuer.issuer.as_str(),
                "aud": ["daimyo"],
                "exp": Utc::now().timestamp() + 600,
                "project_path": id,
            }),
        )
    };
    let prefixed = IssuerConfig {
        principal_prefix: "user:eval-".to_owned(),
        ..service_issuer(&server)
    };
    assert!(matches!(
        authenticator()
            .authenticate(
                &org(),
                std::slice::from_ref(&prefixed),
                &token(&prefixed, "r1")
            )
            .await,
        Err(AuthError::InvalidClaims)
    ));
    let service = service_issuer(&server);
    // `starts_with` would keep a claim that already spells a prefix; here it
    // does not start with `ci:`, so it becomes `ci:user:ada`, a service's own.
    let principal = authenticator()
        .authenticate(
            &org(),
            std::slice::from_ref(&service),
            &token(&service, "user:ada"),
        )
        .await
        .unwrap();
    assert_eq!(principal.sub(), "ci:user:ada");
}

#[tokio::test]
async fn issuer_without_a_trailing_slash_still_matches() {
    // GitLab signs `iss` as `https://gitlab.home.shdr.ch` (no trailing
    // slash) while `Url` renders the configured issuer with one. Both the
    // issuer lookup and the claim check must ignore that difference.
    let minted = mint_key("gitlab-key");
    let server = MockServer::start().await;
    mount_jwks(
        &server,
        "/jwks.json",
        &Jwks {
            keys: vec![minted.jwk.clone()],
        },
    )
    .await;
    let issuer = IssuerConfig {
        issuer: Url::parse("https://gitlab.home.shdr.ch/").unwrap(),
        jwks_uri: Url::parse(&format!("{}/jwks.json", server.uri())).unwrap(),
        audiences: vec!["daimyo".to_owned()],
        principal_claim: "preferred_username".to_owned(),
        principal_prefix: "user:".to_owned(),
        required_claims: Vec::new(),
        groups_claim: None,
    };
    let token = compact(
        &minted.key,
        "gitlab-key",
        &user_claims(
            "https://gitlab.home.shdr.ch",
            Utc::now().timestamp() + 600,
            None,
        ),
    );

    let principal = authenticator()
        .authenticate(&org(), &[issuer], &token)
        .await
        .unwrap();

    assert_eq!(
        principal,
        Principal::User {
            org: org(),
            id: "shdrch".into(),
            groups: vec![],
        }
    );
}

/// A shared issuer scoped per org by `requiredClaims`.
fn ci_issuer(server: &MockServer, required: Vec<(&str, &str)>) -> IssuerConfig {
    IssuerConfig {
        issuer: Url::parse("https://gitlab.home.shdr.ch").unwrap(),
        jwks_uri: Url::parse(&format!("{}/jwks.json", server.uri())).unwrap(),
        audiences: vec!["daimyo".to_owned()],
        principal_claim: "project_path".to_owned(),
        principal_prefix: "ci:".to_owned(),
        required_claims: required
            .into_iter()
            .map(|(claim, pattern)| (claim.to_owned(), pattern.to_owned()))
            .collect(),
        groups_claim: None,
    }
}

/// A GitLab CI token carrying `project_path` and `namespace_path`.
fn ci_claims(namespace_path: &str) -> Value {
    json!({
        "iss": "https://gitlab.home.shdr.ch",
        "aud": "daimyo",
        "exp": Utc::now().timestamp() + 600,
        "project_path": "seven30/marrow",
        "namespace_path": namespace_path,
    })
}

#[tokio::test]
async fn required_claims_scope_a_shared_issuer_to_one_namespace() {
    let minted = mint_key("gitlab-key");
    let server = MockServer::start().await;
    mount_jwks(
        &server,
        "/jwks.json",
        &Jwks {
            keys: vec![minted.jwk.clone()],
        },
    )
    .await;
    let issuer = ci_issuer(&server, vec![("namespace_path", "seven30*")]);
    let auth = authenticator();

    let own = compact(&minted.key, "gitlab-key", &ci_claims("seven30"));
    let nested = compact(&minted.key, "gitlab-key", &ci_claims("seven30/marrow"));
    let other = compact(&minted.key, "gitlab-key", &ci_claims("attaining/siege"));

    let principal = auth
        .authenticate(&org(), std::slice::from_ref(&issuer), &own)
        .await
        .expect("seven30 namespace");
    assert_eq!(
        principal,
        Principal::Service {
            org: org(),
            id: "ci:seven30/marrow".to_owned(),
        }
    );
    auth.authenticate(&org(), std::slice::from_ref(&issuer), &nested)
        .await
        .expect("nested seven30 path");
    // A CI token from another namespace is rejected for seven30.
    assert!(matches!(
        auth.authenticate(&org(), &[issuer], &other).await,
        Err(AuthError::UntrustedIssuer)
    ));
}

#[tokio::test]
async fn required_claims_reject_a_missing_claim_and_exact_values_match() {
    let minted = mint_key("gitlab-key");
    let server = MockServer::start().await;
    mount_jwks(
        &server,
        "/jwks.json",
        &Jwks {
            keys: vec![minted.jwk.clone()],
        },
    )
    .await;
    let auth = authenticator();

    let exact = ci_issuer(&server, vec![("namespace_path", "seven30")]);
    let scoped = compact(&minted.key, "gitlab-key", &ci_claims("seven30"));
    auth.authenticate(&org(), std::slice::from_ref(&exact), &scoped)
        .await
        .expect("exact value matches");
    let nested = compact(&minted.key, "gitlab-key", &ci_claims("seven30/marrow"));
    // An exact pattern does not match a longer value.
    assert!(matches!(
        auth.authenticate(&org(), &[exact], &nested).await,
        Err(AuthError::UntrustedIssuer)
    ));

    let missing = ci_issuer(&server, vec![("team", "platform")]);
    // A missing claim rejects the token.
    assert!(matches!(
        auth.authenticate(&org(), &[missing], &scoped).await,
        Err(AuthError::UntrustedIssuer)
    ));
}

/// A GitLab CI token whose `groups` claim is `groups` (any JSON value).
fn group_claims(groups: Value) -> Value {
    let mut claims = ci_claims("seven30");
    claims["groups"] = groups;
    claims
}

#[tokio::test]
async fn required_claims_match_an_array_claim_when_any_element_matches() {
    let minted = mint_key("gitlab-key");
    let server = MockServer::start().await;
    mount_jwks(
        &server,
        "/jwks.json",
        &Jwks {
            keys: vec![minted.jwk.clone()],
        },
    )
    .await;
    let auth = authenticator();
    let issuer = ci_issuer(&server, vec![("groups", "seven30-developer")]);
    let token = |groups: Value| compact(&minted.key, "gitlab-key", &group_claims(groups));

    // One element matches: accepted.
    auth.authenticate(
        &org(),
        std::slice::from_ref(&issuer),
        &token(json!(["offline_access", "seven30-developer"])),
    )
    .await
    .expect("an element matches");
    // No element matches: rejected.
    assert!(matches!(
        auth.authenticate(
            &org(),
            std::slice::from_ref(&issuer),
            &token(json!(["offline_access", "other"]))
        )
        .await,
        Err(AuthError::UntrustedIssuer)
    ));
    // An empty array matches nothing.
    assert!(matches!(
        auth.authenticate(&org(), std::slice::from_ref(&issuer), &token(json!([])))
            .await,
        Err(AuthError::UntrustedIssuer)
    ));
    // An array with a non-string element is rejected even when another
    // element would match.
    assert!(matches!(
        auth.authenticate(
            &org(),
            std::slice::from_ref(&issuer),
            &token(json!(["seven30-developer", 7]))
        )
        .await,
        Err(AuthError::UntrustedIssuer)
    ));
    // A claim that is neither a string nor an array is rejected.
    assert!(matches!(
        auth.authenticate(&org(), std::slice::from_ref(&issuer), &token(json!(true)))
            .await,
        Err(AuthError::UntrustedIssuer)
    ));
    // Globs apply per element.
    let glob = ci_issuer(&server, vec![("groups", "seven30-*")]);
    auth.authenticate(&org(), &[glob], &token(json!(["x", "seven30-admin"])))
        .await
        .expect("a glob matches an element");
}

#[tokio::test]
async fn rejects_wrong_audience_untrusted_issuer_expired_nbf_and_bad_signature() {
    let minted = mint_key("user-key");
    let other = mint_key("other");
    let server = MockServer::start().await;
    mount_jwks(
        &server,
        "/jwks.json",
        &Jwks {
            keys: vec![minted.jwk.clone()],
        },
    )
    .await;
    let issuer = user_issuer(&server);
    let auth = authenticator();
    let now = Utc::now().timestamp();

    let wrong_aud = compact(
        &minted.key,
        "user-key",
        &json!({
            "iss": issuer.issuer.as_str(),
            "aud": "someone-else",
            "exp": now + 600,
            "preferred_username": "shdrch",
        }),
    );
    let untrusted = compact(
        &minted.key,
        "user-key",
        &user_claims("https://evil.example", now + 600, None),
    );
    let expired = compact(
        &minted.key,
        "user-key",
        &user_claims(issuer.issuer.as_str(), now - 120, None),
    );
    let early = compact(
        &minted.key,
        "user-key",
        &user_claims(issuer.issuer.as_str(), now + 600, Some(now + 600)),
    );
    let forged = compact(
        &other.key,
        "user-key",
        &user_claims(issuer.issuer.as_str(), now + 600, None),
    );

    let issuers = [issuer];
    assert!(matches!(
        auth.authenticate(&org(), &issuers, &wrong_aud).await,
        Err(AuthError::InvalidAudience)
    ));
    assert!(matches!(
        auth.authenticate(&org(), &issuers, &untrusted).await,
        Err(AuthError::UntrustedIssuer)
    ));
    assert!(matches!(
        auth.authenticate(&org(), &issuers, &expired).await,
        Err(AuthError::Expired)
    ));
    assert!(matches!(
        auth.authenticate(&org(), &issuers, &early).await,
        Err(AuthError::NotYetValid)
    ));
    assert!(matches!(
        auth.authenticate(&org(), &issuers, &forged).await,
        Err(AuthError::BadSignature)
    ));
}

#[tokio::test]
async fn unknown_kid_refreshes_jwks_once_inside_the_minimum_interval() {
    let first = mint_key("first");
    let second = mint_key("second");
    let server = MockServer::start().await;
    mount_jwks(
        &server,
        "/jwks.json",
        &Jwks {
            keys: vec![first.jwk.clone()],
        },
    )
    .await;
    let issuer = user_issuer(&server);
    let auth = authenticator();
    let now = Utc::now().timestamp();
    let old = compact(
        &first.key,
        "first",
        &user_claims(issuer.issuer.as_str(), now + 600, None),
    );
    auth.authenticate(&org(), std::slice::from_ref(&issuer), &old)
        .await
        .unwrap();

    // A second document is published, but the cache is still inside 30 seconds.
    server.reset().await;
    mount_jwks(
        &server,
        "/jwks.json",
        &Jwks {
            keys: vec![second.jwk.clone()],
        },
    )
    .await;
    let rotated = compact(
        &second.key,
        "second",
        &user_claims(issuer.issuer.as_str(), now + 600, None),
    );
    assert!(matches!(
        auth.authenticate(&org(), &[issuer], &rotated).await,
        Err(AuthError::UnknownKey)
    ));
    // The unknown kid caused exactly one refresh attempt, which was suppressed.
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn unknown_kid_fetches_jwks_when_the_cache_is_cold() {
    let minted = mint_key("rotated");
    let server = MockServer::start().await;
    mount_jwks(
        &server,
        "/jwks.json",
        &Jwks {
            keys: vec![minted.jwk],
        },
    )
    .await;
    let issuer = user_issuer(&server);
    let token = compact(
        &minted.key,
        "rotated",
        &user_claims(issuer.issuer.as_str(), Utc::now().timestamp() + 600, None),
    );

    authenticator()
        .authenticate(&org(), &[issuer], &token)
        .await
        .unwrap();

    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn issued_task_token_verifies_as_task_principal_with_deadline_grace() {
    let signer = Arc::new(LocalSigner::generate([org()]));
    let issuer = TaskTokenIssuer::new(
        Url::parse("https://daimyo.example").unwrap(),
        signer.clone(),
    );
    let deadline = Utc::now() + TimeDelta::minutes(30);
    let exp = deadline + TimeDelta::minutes(5);
    let task = TaskId::generate();
    let act = Actor::new("user:shdrch", None);
    let token = issuer
        .issue(TaskClaims {
            trust: Default::default(),
            org: org(),
            project: ProjectName::new("marrow").unwrap(),
            agent: AgentName::new("marrow").unwrap(),
            workload: Workload::Task(task.clone()),
            revision: RevisionId::new("r-1").unwrap(),
            operation: OperationName::new("say").unwrap(),
            trigger: TriggerInfo::new(TriggerKind::Api, "user:shdrch"),
            aud: "daimyo".into(),
            exp,
            act: Some(act.clone()),
            swarm: None,
        })
        .await
        .unwrap();

    let verifier = TaskTokenVerifier::new(Url::parse("https://daimyo.example").unwrap(), signer);
    let principal = Authenticator::new(reqwest::Client::new(), verifier)
        .authenticate(&org(), &[], &token)
        .await
        .unwrap();

    match &principal {
        Principal::Workload {
            org: got_org,
            project,
            agent,
            workload: Workload::Task(got_task),
            revision,
            act: got_act,
            trust,
            swarm: _,
        } => {
            assert_eq!(got_org, &org());
            assert_eq!(project.as_str(), "marrow");
            assert_eq!(agent.as_str(), "marrow");
            assert_eq!(got_task, &task);
            assert_eq!(revision.as_str(), "r-1");
            assert_eq!(got_act, &Some(act));
            assert_eq!(*trust, daimyo_types::crd::AgentTrust::Private);
        }
        other => panic!("expected a task principal, got {other:?}"),
    }
    assert_eq!(
        principal.sub(),
        format!("task:seven30/marrow/marrow/{task}")
    );

    let claims = jwt::unverified_claims(&token).unwrap();
    assert_eq!(claims["exp"].as_i64().unwrap(), exp.timestamp());
    assert_eq!(claims["iss"], issuer.issuer_url(&org()).as_str());
    assert_eq!(claims["aud"], "daimyo");

    let discovery = issuer.discovery(&org()).await;
    assert_eq!(discovery["issuer"], issuer.issuer_url(&org()).as_str());
    assert_eq!(
        discovery["jwks_uri"],
        format!("{}/jwks.json", issuer.issuer_url(&org()))
    );
    assert_eq!(
        discovery["id_token_signing_alg_values_supported"][0],
        "ES256"
    );
}
/// A minted session token authenticates as a session workload, and a task
/// token as a task workload (§7.2). A `task:` sub never yields a session,
/// whatever id it carries.
#[tokio::test]
async fn a_session_token_authenticates_as_a_session_and_a_task_token_as_a_task() {
    let signer = Arc::new(LocalSigner::generate([org()]));
    let issuer = TaskTokenIssuer::new(
        Url::parse("https://daimyo.example").unwrap(),
        signer.clone(),
    );
    let verifier = TaskTokenVerifier::new(Url::parse("https://daimyo.example").unwrap(), signer);
    let auth = Authenticator::new(reqwest::Client::new(), verifier);
    let session = SessionId::generate();
    let task = TaskId::generate();

    let session_token = issuer
        .issue(claims_for(Workload::Session(session.clone())))
        .await
        .unwrap();
    let principal = auth
        .authenticate(&org(), &[], &session_token)
        .await
        .unwrap();
    assert!(
        matches!(principal.workload(), Some(Workload::Session(got)) if got == &session),
        "{principal:?}"
    );
    assert_eq!(
        principal.sub(),
        format!("session:seven30/marrow/marrow/{session}")
    );

    let task_token = issuer
        .issue(claims_for(Workload::Task(task.clone())))
        .await
        .unwrap();
    let principal = auth.authenticate(&org(), &[], &task_token).await.unwrap();
    assert!(
        matches!(principal.workload(), Some(Workload::Task(got)) if got == &task),
        "{principal:?}"
    );
    // A `task:` sub names a task even when its id is a session's. Nothing
    // infers a session from the id.
    let task_shaped = TaskId::new(session.to_string()).unwrap();
    let presented = issuer
        .issue(claims_for(Workload::Task(task_shaped.clone())))
        .await
        .unwrap();
    let principal = auth.authenticate(&org(), &[], &presented).await.unwrap();
    assert!(
        matches!(principal.workload(), Some(Workload::Task(got)) if got == &task_shaped),
        "a task: sub is a task, got {principal:?}"
    );
    assert!(principal.workload().unwrap().session().is_none());
    assert_eq!(
        jwt::unverified_claims(&presented).unwrap()["sub"],
        format!("task:seven30/marrow/marrow/{session}")
    );
}

/// A token names its run, the bare workload id spans record as
/// `gen_ai.conversation.id`, so a gateway can group a run's calls by a
/// signed claim rather than by what the caller says (§15.4).
#[tokio::test]
async fn a_token_names_its_run() {
    let signer = Arc::new(LocalSigner::generate([org()]));
    let issuer = TaskTokenIssuer::new(Url::parse("https://daimyo.example").unwrap(), signer);
    let session = SessionId::generate();
    let task = TaskId::generate();
    for (workload, id) in [
        (Workload::Session(session.clone()), session.to_string()),
        (Workload::Task(task.clone()), task.to_string()),
    ] {
        let token = issuer.issue(claims_for(workload)).await.unwrap();
        assert_eq!(jwt::unverified_claims(&token).unwrap()["run"], id);
    }
}

#[tokio::test]
async fn external_trust_survives_signed_task_and_session_tokens() {
    let signer = Arc::new(LocalSigner::generate([org()]));
    let base = Url::parse("https://daimyo.example").unwrap();
    let issuer = TaskTokenIssuer::new(base.clone(), signer.clone());
    let auth = Authenticator::new(reqwest::Client::new(), TaskTokenVerifier::new(base, signer));
    for workload in [
        Workload::Task(TaskId::generate()),
        Workload::Session(SessionId::generate()),
    ] {
        let mut claims = claims_for(workload);
        claims.trust = daimyo_types::crd::AgentTrust::External;
        let token = issuer.issue(claims).await.unwrap();
        assert!(
            auth.authenticate(&org(), &[], &token)
                .await
                .unwrap()
                .is_external()
        );
        assert_eq!(jwt::unverified_claims(&token).unwrap()["trust"], "external");
    }
}

/// Claims identifying `workload`, otherwise the same as a task token.
fn claims_for(workload: Workload) -> TaskClaims {
    TaskClaims {
        trust: Default::default(),
        workload,
        org: org(),
        project: ProjectName::new("marrow").unwrap(),
        agent: AgentName::new("marrow").unwrap(),
        revision: RevisionId::new("r-1").unwrap(),
        operation: OperationName::new("say").unwrap(),
        trigger: TriggerInfo::new(TriggerKind::Api, "user:shdrch"),
        aud: "daimyo".into(),
        exp: Utc::now() + TimeDelta::minutes(10),
        act: None,
        swarm: None,
    }
}

#[tokio::test]
async fn transit_signer_posts_jws_marshaling_and_reads_live_keys() {
    let key = SigningKey::generate();
    let public_pem = key
        .verifying_key()
        .to_public_key_pem(p256::elliptic_curve::pkcs8::LineEnding::LF)
        .unwrap();
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/transit/keys/daimyo-seven30"))
        .and(header("X-Vault-Token", "test-token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": {
                "type": "ecdsa-p256",
                "keys": {
                    "1": { "public_key": public_pem, "expired": true },
                    "2": { "public_key": public_pem, "expired": false }
                }
            }
        })))
        .mount(&server)
        .await;

    let token_file =
        std::env::temp_dir().join(format!("daimyo-transit-test-{}", TaskId::generate()));
    std::fs::write(&token_file, "test-token\n").unwrap();
    let signer = TransitSigner::new(crate::OpenBao::new(
        reqwest::Client::new(),
        Url::parse(&server.uri()).unwrap(),
        crate::OpenBaoAuthMethod::TokenFile(token_file.clone()),
    ));
    let jwks = signer.jwks(&org()).await.unwrap();
    let keys = jwks["keys"].as_array().unwrap();
    assert_eq!(keys.len(), 1);
    assert_eq!(keys[0]["kid"], "2");
    assert_eq!(keys[0]["crv"], "P-256");
    assert_eq!(signer.kid(&org()).await.unwrap(), "2");

    let signing_input = b"header.payload";
    let signature: p256::ecdsa::Signature = key.sign(signing_input);
    let encoded = URL_SAFE_NO_PAD.encode(signature.to_bytes());
    Mock::given(method("POST"))
        .and(path("/v1/transit/sign/daimyo-seven30"))
        .and(header("X-Vault-Token", "test-token"))
        .and(body_json(json!({
            // Standard, padded base64: `header.payload` needs one `=`.
            "input": "aGVhZGVyLnBheWxvYWQ=",
            "marshaling_algorithm": "jws",
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": { "signature": format!("vault:v2:{encoded}") }
        })))
        .mount(&server)
        .await;

    let (kid, raw) = signer.sign_es256(&org(), signing_input).await.unwrap();
    assert_eq!(kid, "2");
    assert_eq!(raw, signature.to_bytes().to_vec());
    let _ = std::fs::remove_file(&token_file);
}

#[tokio::test]
async fn local_signer_loads_pem_files_by_org_name() {
    let key = SigningKey::generate();
    let pem = key
        .to_pkcs8_pem(p256::elliptic_curve::pkcs8::LineEnding::LF)
        .unwrap();
    let dir = std::env::temp_dir().join(format!("daimyo-identity-{}", TaskId::generate()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("seven30.pem"), pem.as_str()).unwrap();

    let signer = LocalSigner::from_pem_dir(&dir).unwrap();
    let (kid, raw) = signer.sign_es256(&org(), b"header.payload").await.unwrap();
    assert_eq!(kid, "seven30");
    assert_eq!(raw.len(), 64);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn local_signer_generates_a_key_for_unknown_orgs() {
    // An org created after boot has no pre-generated key; the first signing
    // or JWKS request mints one, so supervision never fails `NoKey`.
    let signer = LocalSigner::generate([]);
    let late = OrgName::new("late-org").unwrap();
    let (kid, raw) = signer.sign_es256(&late, b"header.payload").await.unwrap();
    assert_eq!(kid, "local-late-org");
    assert_eq!(raw.len(), 64);
    // The key is stable across calls.
    let (again, _) = signer.sign_es256(&late, b"other").await.unwrap();
    assert_eq!(again, kid);
    assert!(signer.jwks(&late).await.is_ok());
}

/// A signer whose orgs each pick their own `kid`, like OpenBao Transit, where
/// every org's first key version is `"1"`. Orgs can be added after the
/// verifier is built, and JWKS reads are counted.
#[derive(Default)]
struct PerOrgSigner {
    keys: std::sync::Mutex<std::collections::HashMap<String, (String, SigningKey)>>,
    jwks_reads: std::sync::atomic::AtomicUsize,
}

impl PerOrgSigner {
    fn add(&self, org: &OrgName, kid: &str) -> SigningKey {
        let key = SigningKey::generate();
        self.keys
            .lock()
            .unwrap()
            .insert(org.to_string(), (kid.to_owned(), key.clone()));
        key
    }

    fn jwks_reads(&self) -> usize {
        self.jwks_reads.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn lookup(&self, org: &OrgName) -> Result<(String, SigningKey), crate::error::SignerError> {
        self.keys
            .lock()
            .unwrap()
            .get(org.as_str())
            .cloned()
            .ok_or_else(|| crate::error::SignerError::NoKey(org.to_string()))
    }
}

#[async_trait::async_trait]
impl Signer for PerOrgSigner {
    async fn kid(&self, org: &OrgName) -> Result<String, crate::error::SignerError> {
        Ok(self.lookup(org)?.0)
    }

    async fn sign_es256(
        &self,
        org: &OrgName,
        signing_input: &[u8],
    ) -> Result<(String, Vec<u8>), crate::error::SignerError> {
        let (kid, key) = self.lookup(org)?;
        let signature: p256::ecdsa::Signature = key.sign(signing_input);
        Ok((kid, signature.to_bytes().to_vec()))
    }

    async fn jwks(&self, org: &OrgName) -> Result<Value, crate::error::SignerError> {
        self.jwks_reads
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let (kid, key) = self.lookup(org)?;
        Ok(Jwks {
            keys: vec![Es256PublicJwk::from_verifying_key(kid, key.verifying_key())],
        }
        .to_value())
    }
}

fn base_url() -> Url {
    Url::parse("https://daimyo.example").unwrap()
}

fn task_authenticator(signer: Arc<PerOrgSigner>) -> Authenticator {
    Authenticator::new(
        reqwest::Client::new(),
        TaskTokenVerifier::new(base_url(), signer),
    )
}

async fn issue_task_token(signer: Arc<PerOrgSigner>, org: &OrgName) -> String {
    TaskTokenIssuer::new(base_url(), signer)
        .issue(TaskClaims {
            trust: Default::default(),
            org: org.clone(),
            project: ProjectName::new("marrow").unwrap(),
            agent: AgentName::new("marrow").unwrap(),
            workload: Workload::Task(TaskId::generate()),
            revision: RevisionId::new("r-1").unwrap(),
            operation: OperationName::new("say").unwrap(),
            trigger: TriggerInfo::new(TriggerKind::Api, "user:shdrch"),
            aud: "daimyo".into(),
            exp: Utc::now() + TimeDelta::minutes(10),
            act: None,
            swarm: None,
        })
        .await
        .unwrap()
}

/// Task claims for `org`, signed by hand with `key` under `kid`.
fn forged_task_token(key: &SigningKey, kid: &str, org: &OrgName) -> String {
    compact(
        key,
        kid,
        &json!({
            "iss": format!("https://daimyo.example/orgs/{org}"),
            "aud": "daimyo",
            "exp": Utc::now().timestamp() + 600,
            "sub": format!("task:{org}/marrow/marrow/{}", TaskId::generate()),
            "org": org.as_str(),
            "project": "marrow",
            "agent": "marrow",
            "revision": "r-1",
        }),
    )
}

#[tokio::test]
async fn task_tokens_of_orgs_sharing_a_kid_verify_for_their_own_org() {
    // Every org's Transit key starts at version "1": the verifier must not
    // resolve a `kid` across orgs.
    let personal = OrgName::new("personal").unwrap();
    let qa = OrgName::new("qa").unwrap();
    let signer = Arc::new(PerOrgSigner::default());
    signer.add(&personal, "1");
    signer.add(&qa, "1");
    let auth = task_authenticator(signer.clone());

    for org in [&personal, &qa] {
        let token = issue_task_token(signer.clone(), org).await;
        let principal = auth.authenticate(org, &[], &token).await.unwrap();
        assert!(
            matches!(&principal, Principal::Workload { org: got, .. } if got == org),
            "{org}: {principal:?}"
        );
    }
}

#[tokio::test]
async fn task_token_signed_by_another_orgs_key_is_rejected() {
    let personal = OrgName::new("personal").unwrap();
    let qa = OrgName::new("qa").unwrap();
    let seven30 = org();
    let signer = Arc::new(PerOrgSigner::default());
    let personal_key = signer.add(&personal, "1");
    signer.add(&qa, "1");
    signer.add(&seven30, "2");
    let auth = task_authenticator(signer.clone());
    // Load personal's keys first, so they are in the verifier.
    let own = issue_task_token(signer.clone(), &personal).await;
    auth.authenticate(&personal, &[], &own).await.unwrap();

    // personal's key and kid, claiming qa's issuer and org: checked against
    // qa's key "1", which is different key material.
    let forged = forged_task_token(&personal_key, "1", &qa);
    assert!(matches!(
        auth.authenticate(&qa, &[], &forged).await,
        Err(AuthError::BadSignature)
    ));
    // A kid only another org publishes is unknown to this org.
    let forged = forged_task_token(&personal_key, "1", &seven30);
    assert!(matches!(
        auth.authenticate(&seven30, &[], &forged).await,
        Err(AuthError::UnknownKey)
    ));
}

#[tokio::test]
async fn task_tokens_of_an_org_added_after_construction_verify() {
    // org qa is created on a running server: its keys did not exist when the
    // verifier was built, nor when its first token was presented.
    let personal = OrgName::new("personal").unwrap();
    let qa = OrgName::new("qa").unwrap();
    let signer = Arc::new(PerOrgSigner::default());
    signer.add(&personal, "1");
    let auth = task_authenticator(signer.clone());
    let own = issue_task_token(signer.clone(), &personal).await;
    auth.authenticate(&personal, &[], &own).await.unwrap();

    let early = forged_task_token(&SigningKey::generate(), "1", &qa);
    assert!(matches!(
        auth.authenticate(&qa, &[], &early).await,
        Err(AuthError::JwksUnavailable(_))
    ));

    signer.add(&qa, "1");
    let token = issue_task_token(signer.clone(), &qa).await;
    let principal = auth.authenticate(&qa, &[], &token).await.unwrap();
    assert!(matches!(principal, Principal::Workload { org, .. } if org == qa));
}

#[tokio::test]
async fn unknown_task_kid_refreshes_an_orgs_keys_at_most_every_interval() {
    let qa = OrgName::new("qa").unwrap();
    let signer = Arc::new(PerOrgSigner::default());
    signer.add(&qa, "1");
    let auth = task_authenticator(signer.clone());
    let token = issue_task_token(signer.clone(), &qa).await;
    auth.authenticate(&qa, &[], &token).await.unwrap();
    auth.authenticate(&qa, &[], &token).await.unwrap();
    assert_eq!(signer.jwks_reads(), 1);

    // A fresh load is younger than MIN_JWKS_REFRESH: unknown kids reuse it.
    let unknown = forged_task_token(&SigningKey::generate(), "2", &qa);
    for _ in 0..3 {
        assert!(matches!(
            auth.authenticate(&qa, &[], &unknown).await,
            Err(AuthError::UnknownKey)
        ));
    }
    assert_eq!(signer.jwks_reads(), 1);
}

/// A clock the test moves by hand; the authenticator it builds reads it.
#[derive(Clone)]
struct TestClock(Arc<parking_lot::Mutex<chrono::DateTime<Utc>>>);

impl TestClock {
    fn start() -> Self {
        Self(Arc::new(parking_lot::Mutex::new(Utc::now())))
    }

    fn advance(&self, by: TimeDelta) {
        *self.0.lock() += by;
    }

    fn clock(&self) -> Clock {
        let now = self.0.clone();
        Arc::new(move || *now.lock())
    }
}

fn authenticator_at(clock: &TestClock) -> Authenticator {
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let verifier = TaskTokenVerifier::new(
        Url::parse("https://daimyo.example").unwrap(),
        Arc::new(LocalSigner::generate([])),
    );
    Authenticator::with_clock(http, verifier, clock.clock())
}

/// A user token minted under `kid` by `key`, valid for an hour.
fn user_token(key: &SigningKey, kid: &str, issuer: &IssuerConfig) -> String {
    compact(
        key,
        kid,
        &user_claims(issuer.issuer.as_str(), Utc::now().timestamp() + 3600, None),
    )
}

/// Keycloak-style rotation that reuses a `kid`: the cached key fails the
/// signature, so the verifier refetches once and the new key validates.
#[tokio::test]
async fn rotated_key_under_a_reused_kid_validates_after_one_refetch() {
    let before = mint_key("rotating");
    let after = mint_key("rotating");
    let server = MockServer::start().await;
    mount_jwks(
        &server,
        "/jwks.json",
        &Jwks {
            keys: vec![before.jwk.clone()],
        },
    )
    .await;
    let issuer = user_issuer(&server);
    let clock = TestClock::start();
    let auth = authenticator_at(&clock);
    auth.authenticate(
        &org(),
        std::slice::from_ref(&issuer),
        &user_token(&before.key, "rotating", &issuer),
    )
    .await
    .unwrap();

    server.reset().await;
    mount_jwks(
        &server,
        "/jwks.json",
        &Jwks {
            keys: vec![after.jwk.clone()],
        },
    )
    .await;
    clock.advance(TimeDelta::seconds(31));
    let principal = auth
        .authenticate(
            &org(),
            std::slice::from_ref(&issuer),
            &user_token(&after.key, "rotating", &issuer),
        )
        .await
        .unwrap();
    assert_eq!(principal.sub(), "user:shdrch");
    assert_eq!(
        server.received_requests().await.unwrap().len(),
        1,
        "exactly one refetch after the rotation"
    );
}

#[tokio::test]
async fn unknown_kid_refetches_once_the_minimum_interval_has_passed() {
    let first = mint_key("first");
    let second = mint_key("second");
    let server = MockServer::start().await;
    mount_jwks(
        &server,
        "/jwks.json",
        &Jwks {
            keys: vec![first.jwk.clone()],
        },
    )
    .await;
    let issuer = user_issuer(&server);
    let clock = TestClock::start();
    let auth = authenticator_at(&clock);
    auth.authenticate(
        &org(),
        std::slice::from_ref(&issuer),
        &user_token(&first.key, "first", &issuer),
    )
    .await
    .unwrap();

    server.reset().await;
    mount_jwks(
        &server,
        "/jwks.json",
        &Jwks {
            keys: vec![second.jwk.clone()],
        },
    )
    .await;
    clock.advance(TimeDelta::seconds(31));
    auth.authenticate(
        &org(),
        std::slice::from_ref(&issuer),
        &user_token(&second.key, "second", &issuer),
    )
    .await
    .unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

/// Bad tokens under a known `kid` and under an unknown one share one refetch
/// per interval: a flood of forgeries cannot hammer the issuer.
#[tokio::test]
async fn repeated_bad_tokens_refetch_at_most_once_per_interval() {
    let trusted = mint_key("shared");
    let forger = mint_key("shared");
    let server = MockServer::start().await;
    mount_jwks(
        &server,
        "/jwks.json",
        &Jwks {
            keys: vec![trusted.jwk.clone()],
        },
    )
    .await;
    let issuer = user_issuer(&server);
    let clock = TestClock::start();
    let auth = authenticator_at(&clock);
    let issuers = std::slice::from_ref(&issuer);
    auth.authenticate(
        &org(),
        issuers,
        &user_token(&trusted.key, "shared", &issuer),
    )
    .await
    .unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 1);

    clock.advance(TimeDelta::seconds(31));
    for _ in 0..20 {
        let forged = user_token(&forger.key, "shared", &issuer);
        assert!(matches!(
            auth.authenticate(&org(), issuers, &forged).await,
            Err(AuthError::BadSignature)
        ));
    }
    assert_eq!(
        server.received_requests().await.unwrap().len(),
        2,
        "one refetch for the forgeries, the rest suppressed"
    );

    for _ in 0..20 {
        let ghost = user_token(&forger.key, "ghost", &issuer);
        assert!(matches!(
            auth.authenticate(&org(), issuers, &ghost).await,
            Err(AuthError::UnknownKey)
        ));
    }
    assert_eq!(server.received_requests().await.unwrap().len(), 2);

    clock.advance(TimeDelta::seconds(31));
    assert!(matches!(
        auth.authenticate(&org(), issuers, &user_token(&forger.key, "shared", &issuer))
            .await,
        Err(AuthError::BadSignature)
    ));
    assert_eq!(server.received_requests().await.unwrap().len(), 3);
}

/// A failing JWKS endpoint is asked at most once per interval, not once per token.
#[tokio::test]
async fn failed_refetches_are_rate_limited_too() {
    let trusted = mint_key("shared");
    let ghost = mint_key("ghost");
    let server = MockServer::start().await;
    mount_jwks(
        &server,
        "/jwks.json",
        &Jwks {
            keys: vec![trusted.jwk.clone()],
        },
    )
    .await;
    let issuer = user_issuer(&server);
    let clock = TestClock::start();
    let auth = authenticator_at(&clock);
    let issuers = std::slice::from_ref(&issuer);
    auth.authenticate(
        &org(),
        issuers,
        &user_token(&trusted.key, "shared", &issuer),
    )
    .await
    .unwrap();

    server.reset().await;
    Mock::given(method("GET"))
        .and(path("/jwks.json"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;
    clock.advance(TimeDelta::seconds(31));
    for _ in 0..20 {
        let token = user_token(&ghost.key, "ghost", &issuer);
        assert!(matches!(
            auth.authenticate(&org(), issuers, &token).await,
            Err(AuthError::JwksUnavailable(_) | AuthError::UnknownKey)
        ));
    }
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

/// Keys older than `JWKS_MAX_AGE` are refetched without any bad token, so a key
/// the issuer removed stops validating.
#[tokio::test]
async fn keys_older_than_the_max_age_are_refetched_so_removed_keys_stop_validating() {
    let retired = mint_key("retired");
    let current = mint_key("current");
    let server = MockServer::start().await;
    mount_jwks(
        &server,
        "/jwks.json",
        &Jwks {
            keys: vec![retired.jwk.clone()],
        },
    )
    .await;
    let issuer = user_issuer(&server);
    let clock = TestClock::start();
    let auth = authenticator_at(&clock);
    let issuers = std::slice::from_ref(&issuer);
    auth.authenticate(
        &org(),
        issuers,
        &user_token(&retired.key, "retired", &issuer),
    )
    .await
    .unwrap();

    server.reset().await;
    mount_jwks(
        &server,
        "/jwks.json",
        &Jwks {
            keys: vec![current.jwk.clone()],
        },
    )
    .await;
    clock.advance(TimeDelta::from_std(JWKS_MAX_AGE).unwrap() + TimeDelta::seconds(1));
    assert!(matches!(
        auth.authenticate(
            &org(),
            issuers,
            &user_token(&retired.key, "retired", &issuer)
        )
        .await,
        Err(AuthError::UnknownKey)
    ));
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

/// An issuer that restarts with a new key under the same `kid`: the signer
/// publishes whichever key it currently holds.
struct RotatingSigner(parking_lot::Mutex<SigningKey>);

impl RotatingSigner {
    fn current(&self) -> SigningKey {
        self.0.lock().clone()
    }

    fn rotate(&self, key: SigningKey) {
        *self.0.lock() = key;
    }
}

#[async_trait]
impl Signer for RotatingSigner {
    async fn kid(&self, _org: &OrgName) -> Result<String, SignerError> {
        Ok("rotating".to_owned())
    }

    async fn sign_es256(
        &self,
        _org: &OrgName,
        signing_input: &[u8],
    ) -> Result<(String, Vec<u8>), SignerError> {
        let signature: p256::ecdsa::Signature = self.current().sign(signing_input);
        Ok(("rotating".to_owned(), signature.to_bytes().to_vec()))
    }

    async fn jwks(&self, _org: &OrgName) -> Result<Value, SignerError> {
        let key = self.current();
        Ok(Jwks {
            keys: vec![Es256PublicJwk::from_verifying_key(
                "rotating",
                key.verifying_key(),
            )],
        }
        .to_value())
    }
}

async fn issue_rotating_token(issuer: &TaskTokenIssuer) -> String {
    issuer
        .issue(TaskClaims {
            trust: Default::default(),
            org: org(),
            project: ProjectName::new("marrow").unwrap(),
            agent: AgentName::new("marrow").unwrap(),
            workload: Workload::Task(TaskId::generate()),
            revision: RevisionId::new("r-1").unwrap(),
            operation: OperationName::new("say").unwrap(),
            trigger: TriggerInfo::new(TriggerKind::Api, "user:shdrch"),
            aud: "daimyo".into(),
            exp: Utc::now() + TimeDelta::minutes(30),
            act: None,
            swarm: None,
        })
        .await
        .unwrap()
}

/// A task token signed after the issuer rotated to a new key under the same
/// `kid` verifies after one refetch of the org's keys.
#[tokio::test]
async fn task_token_under_a_reused_kid_verifies_after_one_refetch() {
    let signer = Arc::new(RotatingSigner(parking_lot::Mutex::new(
        SigningKey::generate(),
    )));
    let base = Url::parse("https://daimyo.example").unwrap();
    let issuer = TaskTokenIssuer::new(base.clone(), signer.clone());
    let clock = TestClock::start();
    let verifier = TaskTokenVerifier::new(base, signer.clone());
    let auth = Authenticator::with_clock(reqwest::Client::new(), verifier, clock.clock());

    let before = issue_rotating_token(&issuer).await;
    auth.authenticate(&org(), &[], &before).await.unwrap();

    signer.rotate(SigningKey::generate());
    clock.advance(TimeDelta::seconds(31));
    let after = issue_rotating_token(&issuer).await;
    let principal = auth.authenticate(&org(), &[], &after).await.unwrap();
    assert!(matches!(principal, Principal::Workload { .. }));
}

/// The org rule the exchange tests run under: `meridian` tokens may become
/// `deskplane` or `pop` tokens.
fn meridian_rules() -> Vec<TokenExchangeRule> {
    vec![TokenExchangeRule {
        from: "meridian".to_owned(),
        to: vec!["deskplane".to_owned(), "pop".to_owned()],
    }]
}

/// Claims of `workload` addressed to `aud`, as an external agent two calls
/// deep: the fullest identity a workload token carries.
fn delegated_claims(workload: Workload, aud: &str, exp: chrono::DateTime<Utc>) -> TaskClaims {
    TaskClaims {
        trust: daimyo_types::crd::AgentTrust::External,
        trigger: TriggerInfo::new(TriggerKind::Api, "task:seven30/marrow/caller/01J0"),
        aud: aud.to_owned(),
        exp,
        act: Some(Actor::new(
            "task:seven30/marrow/caller/01J0",
            Some(Actor::new("user:shdrch", None)),
        )),
        ..claims_for(workload)
    }
}

/// An issuer and an authenticator over one signer that knows [`org`].
fn exchange_parties() -> (Arc<LocalSigner>, TaskTokenIssuer, Authenticator) {
    let signer = Arc::new(LocalSigner::generate([org()]));
    let issuer = TaskTokenIssuer::new(base_url(), signer.clone());
    let auth = Authenticator::new(
        reqwest::Client::new(),
        TaskTokenVerifier::new(base_url(), signer.clone()),
    );
    (signer, issuer, auth)
}

#[tokio::test]
async fn an_exchanged_token_keeps_the_workloads_identity_under_the_new_audience() {
    let (signer, issuer, auth) = exchange_parties();
    for workload in [
        Workload::Task(TaskId::generate()),
        Workload::Session(SessionId::generate()),
    ] {
        let subject_jwt = issuer
            .issue(delegated_claims(
                workload.clone(),
                "meridian",
                Utc::now() + TimeDelta::minutes(30),
            ))
            .await
            .unwrap();
        let subject = auth
            .verify_subject_token(&org(), &subject_jwt)
            .await
            .unwrap();
        assert_eq!(subject.audience(), "meridian");
        assert_eq!(subject.workload(), &workload);

        let now = Utc::now();
        let exchanged = issuer
            .exchange(&subject, &meridian_rules(), "deskplane", now)
            .await
            .unwrap();

        let before = jwt::unverified_claims(&subject_jwt).unwrap();
        let after = jwt::unverified_claims(&exchanged.token).unwrap();
        for claim in [
            "iss",
            "sub",
            "org",
            "project",
            "agent",
            "revision",
            "run",
            "operation",
            "trust",
            "trigger",
            "act",
        ] {
            assert!(
                !before[claim].is_null(),
                "the subject token carries {claim}"
            );
            assert_eq!(after[claim], before[claim], "{claim} is preserved");
        }
        assert_eq!(after["trust"], "external");
        assert_eq!(
            after["act"],
            json!({
                "sub": "task:seven30/marrow/caller/01J0",
                "act": { "sub": "user:shdrch", "act": null },
            }),
            "the delegation chain is carried whole"
        );
        assert_eq!(after["aud"], "deskplane");
        assert_eq!(after["iat"].as_i64().unwrap(), now.timestamp());
        assert!(after.get("purpose").is_none());
        assert_eq!(
            after.as_object().unwrap().len(),
            before.as_object().unwrap().len(),
            "no claim is added or dropped"
        );
        assert_eq!(
            jwt::unverified_kid(&exchanged.token).unwrap(),
            jwt::unverified_kid(&subject_jwt).unwrap(),
            "the org's normal kid"
        );

        // The new audience verifies it against the org's published key.
        let key = signer.public_jwk(&org()).unwrap();
        jwt::verify_es256(
            &exchanged.token,
            &key,
            &["deskplane".to_owned()],
            Some(issuer.issuer_url(&org()).as_str()),
        )
        .unwrap();
        // It is not a Daimyo API token, and the subject token never was one.
        for token in [&exchanged.token, &subject_jwt] {
            assert!(matches!(
                auth.authenticate(&org(), &[], token).await,
                Err(AuthError::InvalidAudience)
            ));
        }
    }
}

#[tokio::test]
async fn an_exchanged_token_expires_in_five_minutes_or_with_its_subject_token() {
    let (_signer, issuer, auth) = exchange_parties();
    let now = Utc::now();

    let long = now + TimeDelta::minutes(30);
    let subject_jwt = issuer
        .issue(delegated_claims(
            Workload::Task(TaskId::generate()),
            "meridian",
            long,
        ))
        .await
        .unwrap();
    let subject = auth
        .verify_subject_token(&org(), &subject_jwt)
        .await
        .unwrap();
    assert_eq!(subject.expires_at().timestamp(), long.timestamp());
    let exchanged = issuer
        .exchange(&subject, &meridian_rules(), "pop", now)
        .await
        .unwrap();
    assert_eq!(EXCHANGED_TOKEN_TTL_SECONDS, 300);
    assert_eq!(exchanged.expires_in, 300);
    assert_eq!(exchanged.expires_at.timestamp(), now.timestamp() + 300);
    let claims = jwt::unverified_claims(&exchanged.token).unwrap();
    assert_eq!(claims["exp"].as_i64().unwrap(), now.timestamp() + 300);
    assert_eq!(claims["iat"].as_i64().unwrap(), now.timestamp());

    let short = now + TimeDelta::seconds(120);
    let subject_jwt = issuer
        .issue(delegated_claims(
            Workload::Task(TaskId::generate()),
            "meridian",
            short,
        ))
        .await
        .unwrap();
    let subject = auth
        .verify_subject_token(&org(), &subject_jwt)
        .await
        .unwrap();
    let exchanged = issuer
        .exchange(&subject, &meridian_rules(), "pop", now)
        .await
        .unwrap();
    assert_eq!(
        exchanged.expires_at.timestamp(),
        short.timestamp(),
        "never past the subject token's exp"
    );
    assert_eq!(
        exchanged.expires_in,
        u64::try_from(short.timestamp() - now.timestamp()).unwrap()
    );
    let claims = jwt::unverified_claims(&exchanged.token).unwrap();
    assert_eq!(claims["exp"].as_i64().unwrap(), short.timestamp());
}

#[test]
fn exchange_policy_is_default_deny_and_never_yields_daimyo() {
    let rules = meridian_rules();
    assert!(exchange_permitted(&rules, "meridian", "deskplane"));
    assert!(exchange_permitted(&rules, "meridian", "pop"));
    assert!(!exchange_permitted(&rules, "meridian", "litellm"));
    assert!(!exchange_permitted(&rules, "meridian", "meridian"));
    assert!(!exchange_permitted(&rules, "deskplane", "pop"));
    assert!(!exchange_permitted(&rules, "daimyo", "pop"));
    assert!(!exchange_permitted(&[], "meridian", "deskplane"));

    // Rules for one `from` add up.
    let split = vec![
        TokenExchangeRule {
            from: "meridian".to_owned(),
            to: vec!["deskplane".to_owned()],
        },
        TokenExchangeRule {
            from: "meridian".to_owned(),
            to: vec!["pop".to_owned()],
        },
    ];
    assert!(exchange_permitted(&split, "meridian", "deskplane"));
    assert!(exchange_permitted(&split, "meridian", "pop"));

    // A rule naming `daimyo` is invalid and grants nothing; `daimyo` is
    // refused even if a rule slipped through validation.
    let into_daimyo = vec![TokenExchangeRule {
        from: "meridian".to_owned(),
        to: vec!["daimyo".to_owned(), "pop".to_owned()],
    }];
    assert!(!exchange_permitted(&into_daimyo, "meridian", "daimyo"));
    assert!(!exchange_permitted(&into_daimyo, "meridian", "pop"));
}

#[tokio::test]
async fn an_exchange_no_rule_permits_signs_nothing() {
    let signer = Arc::new(PerOrgSigner::default());
    signer.add(&org(), "1");
    let issuer = TaskTokenIssuer::new(base_url(), signer.clone());
    let auth = task_authenticator(signer.clone());
    let subject_jwt = issuer
        .issue(delegated_claims(
            Workload::Task(TaskId::generate()),
            "meridian",
            Utc::now() + TimeDelta::minutes(10),
        ))
        .await
        .unwrap();
    let subject = auth
        .verify_subject_token(&org(), &subject_jwt)
        .await
        .unwrap();

    for (rules, audience) in [
        (Vec::new(), "deskplane"),
        (meridian_rules(), "litellm"),
        (meridian_rules(), "daimyo"),
        (meridian_rules(), "meridian"),
        (
            vec![TokenExchangeRule {
                from: "pop".to_owned(),
                to: vec!["deskplane".to_owned()],
            }],
            "deskplane",
        ),
    ] {
        assert!(
            matches!(
                issuer
                    .exchange(&subject, &rules, audience, Utc::now())
                    .await,
                Err(ExchangeError::NotPermitted)
            ),
            "{audience} under {rules:?}"
        );
    }
}

/// Workload claims of [`org`] addressed to `meridian`, for tokens signed by hand.
fn subject_claims(exp: i64) -> Value {
    json!({
        "iss": "https://daimyo.example/orgs/seven30",
        "aud": "meridian",
        "exp": exp,
        "iat": Utc::now().timestamp(),
        "sub": format!("task:seven30/marrow/marrow/{}", TaskId::generate()),
        "org": "seven30",
        "project": "marrow",
        "agent": "marrow",
        "revision": "r-1",
        "operation": "say",
        "trust": "private",
        "trigger": { "kind": "api", "by": "user:shdrch" },
    })
}

#[tokio::test]
async fn subject_tokens_that_are_not_a_live_workload_identity_are_refused() {
    let signer = Arc::new(PerOrgSigner::default());
    let key = signer.add(&org(), "1");
    let qa = OrgName::new("qa").unwrap();
    let qa_key = signer.add(&qa, "1");
    let issuer = TaskTokenIssuer::new(base_url(), signer.clone());
    let auth = task_authenticator(signer.clone());
    let soon = Utc::now().timestamp() + 600;

    // The hand-signed baseline is accepted, so each refusal below is its own.
    let valid = compact(&key, "1", &subject_claims(soon));
    auth.verify_subject_token(&org(), &valid).await.unwrap();

    // A purpose-bound token, as the issuer mints it and with any value.
    let release = issuer
        .issue_deskplane_release(claims_for(Workload::Task(TaskId::generate())))
        .await
        .unwrap();
    assert!(matches!(
        auth.verify_subject_token(&org(), &release).await,
        Err(AuthError::PurposeBound)
    ));
    let mut purposed = subject_claims(soon);
    purposed["purpose"] = Value::Null;
    assert!(matches!(
        auth.verify_subject_token(&org(), &compact(&key, "1", &purposed))
            .await,
        Err(AuthError::PurposeBound)
    ));

    // Expired: long ago, and inside the bearer path's clock-skew leeway.
    for past in [3600, 10] {
        let expired = compact(&key, "1", &subject_claims(Utc::now().timestamp() - past));
        assert!(
            matches!(
                auth.verify_subject_token(&org(), &expired).await,
                Err(AuthError::Expired)
            ),
            "expired {past}s ago"
        );
    }

    // Another org's token, presented at this org: its issuer is not this one.
    let mut foreign = subject_claims(soon);
    foreign["iss"] = json!("https://daimyo.example/orgs/qa");
    foreign["org"] = json!("qa");
    let foreign = compact(&qa_key, "1", &foreign);
    assert!(matches!(
        auth.verify_subject_token(&org(), &foreign).await,
        Err(AuthError::UntrustedIssuer)
    ));
    // Another org's key claiming this org's issuer.
    let forged = compact(&qa_key, "1", &subject_claims(soon));
    assert!(matches!(
        auth.verify_subject_token(&org(), &forged).await,
        Err(AuthError::BadSignature)
    ));
    // A key the org never published.
    let unknown = compact(&SigningKey::generate(), "9", &subject_claims(soon));
    assert!(matches!(
        auth.verify_subject_token(&org(), &unknown).await,
        Err(AuthError::UnknownKey)
    ));
    // A tampered payload under a real signature.
    let mut parts: Vec<&str> = valid.split('.').collect();
    let mut tampered = subject_claims(soon);
    tampered["aud"] = json!("daimyo");
    let payload = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&tampered).unwrap());
    parts[1] = &payload;
    assert!(matches!(
        auth.verify_subject_token(&org(), &parts.join(".")).await,
        Err(AuthError::BadSignature)
    ));

    // Signed by the org, but not one workload addressed to one audience.
    let mut many = subject_claims(soon);
    many["aud"] = json!(["meridian", "pop"]);
    assert!(matches!(
        auth.verify_subject_token(&org(), &compact(&key, "1", &many))
            .await,
        Err(AuthError::InvalidAudience)
    ));
    let mut person = subject_claims(soon);
    person["sub"] = json!("user:shdrch");
    assert!(matches!(
        auth.verify_subject_token(&org(), &compact(&key, "1", &person))
            .await,
        Err(AuthError::InvalidTaskToken)
    ));
    assert!(matches!(
        auth.verify_subject_token(&org(), "not-a-jwt").await,
        Err(AuthError::Malformed)
    ));
}

/// Only the identity claims cross an exchange: a claim the subject token
/// carries beyond them stays with its own audience.
#[tokio::test]
async fn an_exchange_carries_no_claim_beyond_the_identity() {
    let signer = Arc::new(PerOrgSigner::default());
    let key = signer.add(&org(), "1");
    let issuer = TaskTokenIssuer::new(base_url(), signer.clone());
    let auth = task_authenticator(signer.clone());
    let mut claims = subject_claims(Utc::now().timestamp() + 600);
    claims["jti"] = json!("one-use");
    claims["scope"] = json!("meridian:admin");
    claims["nbf"] = json!(Utc::now().timestamp() - 5);
    let subject = auth
        .verify_subject_token(&org(), &compact(&key, "1", &claims))
        .await
        .unwrap();
    assert!(subject.act().is_none());

    let exchanged = issuer
        .exchange(&subject, &meridian_rules(), "pop", Utc::now())
        .await
        .unwrap();
    let after = jwt::unverified_claims(&exchanged.token).unwrap();
    for dropped in ["jti", "scope", "nbf", "act", "purpose"] {
        assert!(after.get(dropped).is_none(), "{dropped} is not carried");
    }
    assert_eq!(after["sub"], claims["sub"]);
    assert_eq!(after["trigger"], claims["trigger"]);
    assert_eq!(after["aud"], "pop");
}

#[tokio::test]
async fn discovery_names_the_token_endpoint_and_its_one_grant() {
    let (_signer, issuer, _auth) = exchange_parties();
    let discovery = issuer.discovery(&org()).await;
    assert_eq!(
        discovery["token_endpoint"],
        "https://daimyo.example/orgs/seven30/token"
    );
    assert_eq!(
        discovery["grant_types_supported"],
        json!(["urn:ietf:params:oauth:grant-type:token-exchange"])
    );
    assert_eq!(
        discovery["jwks_uri"],
        "https://daimyo.example/orgs/seven30/jwks.json"
    );
}

#[tokio::test]
async fn swarm_claims_survive_issue_verify_and_token_exchange() {
    let (_signer, issuer, auth) = exchange_parties();
    let swarm_id = daimyo_types::ids::SwarmId::generate();
    let mut claims = claims_for(Workload::Session(SessionId::generate()));
    claims.aud = "meridian".into();
    claims.swarm = Some(daimyo_types::swarm::SwarmIdentity {
        id: swarm_id.clone(),
        alias: "auth".into(),
    });
    let token = issuer.issue(claims).await.unwrap();
    let raw = jwt::unverified_claims(&token).unwrap();
    assert_eq!(raw["swarm_id"], swarm_id.as_str());
    assert_eq!(raw["swarm_alias"], "auth");

    let subject = auth.verify_subject_token(&org(), &token).await.unwrap();
    assert_eq!(
        subject.principal().swarm(),
        Some(&daimyo_types::swarm::SwarmIdentity {
            id: swarm_id.clone(),
            alias: "auth".into(),
        })
    );

    let exchanged = issuer
        .exchange(&subject, &meridian_rules(), "pop", Utc::now())
        .await
        .unwrap();
    let after = jwt::unverified_claims(&exchanged.token).unwrap();
    assert_eq!(after["swarm_id"], swarm_id.as_str());
    assert_eq!(after["swarm_alias"], "auth");
}

/// The workload principal a git proxy token is minted for.
fn git_principal() -> Principal {
    Principal::Workload {
        trust: Default::default(),
        org: org(),
        project: ProjectName::new("marrow").unwrap(),
        agent: AgentName::new("marrow").unwrap(),
        workload: Workload::Session(SessionId::generate()),
        revision: RevisionId::new("r-1").unwrap(),
        act: Some(Actor {
            sub: "user:shdrch".into(),
            act: None,
        }),
        swarm: None,
    }
}

#[tokio::test]
async fn a_git_proxy_token_round_trips_and_is_no_runtime_identity() {
    let signer = Arc::new(PerOrgSigner::default());
    signer.add(&org(), "1");
    let issuer = TaskTokenIssuer::new(base_url(), signer.clone());
    let auth = task_authenticator(signer.clone());
    let principal = git_principal();
    let fence = crate::GitFenceClaim {
        resource: "repo/so/app/cicada/a-1".into(),
        fencing_token: 42,
    };
    let exp = Utc::now() + TimeDelta::minutes(5);
    let token = issuer
        .issue_git_proxy(&principal, "sb-1", "ex-1", Some(fence.clone()), exp)
        .await
        .unwrap();

    let identity = auth.verify_git_proxy_token(&token).await.unwrap();
    assert_eq!(identity.principal, principal);
    assert_eq!(identity.sandbox, "sb-1");
    assert_eq!(identity.exec, "ex-1");
    assert_eq!(identity.fence, Some(fence));
    assert_eq!(identity.expires_at.timestamp(), exp.timestamp());
    let claims = jwt::unverified_claims(&token).unwrap();
    assert_eq!(claims["aud"], crate::GIT_PROXY_AUDIENCE);
    assert_eq!(claims["purpose"], crate::GIT_PROXY_PURPOSE);
    assert_eq!(claims["jti"], "ex-1");

    // Not a bearer for the API, and never exchangeable.
    assert!(matches!(
        auth.authenticate(&org(), &[], &token).await,
        Err(AuthError::InvalidAudience)
    ));
    assert!(matches!(
        auth.verify_subject_token(&org(), &token).await,
        Err(AuthError::PurposeBound)
    ));

    // A user has no workload grants to derive a token from.
    let user = Principal::User {
        org: org(),
        id: "shdrch".into(),
        groups: vec![],
    };
    assert!(matches!(
        issuer.issue_git_proxy(&user, "sb", "ex", None, exp).await,
        Err(crate::IssueError::NotAWorkload)
    ));
}

#[tokio::test]
async fn forged_expired_and_ordinary_tokens_are_not_git_proxy_tokens() {
    let signer = Arc::new(PerOrgSigner::default());
    let key = signer.add(&org(), "1");
    let qa = OrgName::new("qa").unwrap();
    let qa_key = signer.add(&qa, "1");
    let issuer = TaskTokenIssuer::new(base_url(), signer.clone());
    let auth = task_authenticator(signer.clone());
    let principal = git_principal();

    // Expired, even inside the bearer path's clock-skew leeway.
    let past = issuer
        .issue_git_proxy(
            &principal,
            "sb",
            "ex",
            None,
            Utc::now() - TimeDelta::seconds(5),
        )
        .await
        .unwrap();
    assert!(matches!(
        auth.verify_git_proxy_token(&past).await,
        Err(AuthError::Expired)
    ));

    // An ordinary task token, and one re-addressed to the git audience
    // without the purpose, are refused.
    let ordinary = issue_task_token(signer.clone(), &org()).await;
    assert!(matches!(
        auth.verify_git_proxy_token(&ordinary).await,
        Err(AuthError::InvalidAudience)
    ));
    let good = issuer
        .issue_git_proxy(
            &principal,
            "sb",
            "ex",
            None,
            Utc::now() + TimeDelta::minutes(5),
        )
        .await
        .unwrap();
    let mut claims = jwt::unverified_claims(&good).unwrap();
    claims["org"] = json!("qa");
    claims["iss"] = json!("https://daimyo.example/orgs/qa");
    // Re-signed with another org's key: the claims say `qa`, so `qa`'s key
    // verifies, but the workload `sub` names `seven30`.
    let cross = compact(&qa_key, "1", &claims);
    assert!(matches!(
        auth.verify_git_proxy_token(&cross).await,
        Err(AuthError::InvalidTaskToken)
    ));
    // Claims rewritten without re-signing fail the signature.
    let (head, _, sig) = {
        let mut parts = good.split('.');
        (
            parts.next().unwrap().to_owned(),
            parts.next().unwrap().to_owned(),
            parts.next().unwrap().to_owned(),
        )
    };
    let mut tampered = jwt::unverified_claims(&good).unwrap();
    tampered["sandbox"] = json!("another");
    let forged = format!(
        "{head}.{}.{sig}",
        URL_SAFE_NO_PAD.encode(serde_json::to_vec(&tampered).unwrap())
    );
    assert!(matches!(
        auth.verify_git_proxy_token(&forged).await,
        Err(AuthError::BadSignature)
    ));
    // A token claiming this org but signed with a key it never published.
    let stranger = mint_key("1");
    let mut unsigned = jwt::unverified_claims(&good).unwrap();
    unsigned["exec"] = json!("ex-2");
    assert!(matches!(
        auth.verify_git_proxy_token(&compact(&stranger.key, "1", &unsigned))
            .await,
        Err(AuthError::BadSignature)
    ));
    // Any other purpose is refused.
    let mut purposed = jwt::unverified_claims(&good).unwrap();
    purposed["purpose"] = json!("deskplane-release");
    assert!(matches!(
        auth.verify_git_proxy_token(&compact(&key, "1", &purposed))
            .await,
        Err(AuthError::PurposeBound)
    ));
}

#[tokio::test]
async fn call_token_is_es256_signed_and_refused_by_daimyo_subject_exchange() {
    let (_signer, issuer, auth) = exchange_parties();
    let project: ProjectName = "cicada".parse().unwrap();
    let claims = crate::CallTokenClaims {
        sub: "workflow:seven30/cicada/cicada-rollout/01RUN00000000000000000001".into(),
        org: org(),
        project: project.clone(),
        caller: "cicada-rollout".into(),
        run: "01RUN00000000000000000001".into(),
        aud: "cicada-effects".into(),
        exp: Utc::now() + TimeDelta::minutes(5),
        swarm_id: None,
    };
    let token = issuer.issue_call_token(claims).await.unwrap();

    // Verify ES256 signature against the org's published JWKS.
    let jwks = Jwks::from_value(&issuer.jwks(&org()).await.unwrap()).unwrap();
    let kid = jsonwebtoken::decode_header(&token).unwrap().kid.unwrap();
    let key = jwks.find(&kid).unwrap();
    let verified = jwt::verify_es256(
        &token,
        key,
        &["cicada-effects".to_owned()],
        Some("https://daimyo.example/orgs/seven30"),
    )
    .unwrap();
    assert_eq!(verified["iss"], "https://daimyo.example/orgs/seven30");
    assert_eq!(verified["aud"], "cicada-effects");
    assert_eq!(verified["purpose"], crate::CALL_TOKEN_PURPOSE);
    assert_eq!(verified["org"], "seven30");
    assert_eq!(verified["project"], "cicada");
    assert_eq!(verified["caller"], "cicada-rollout");
    assert_eq!(verified["run"], "01RUN00000000000000000001");
    assert!(verified.get("swarm_id").is_none());

    // Purpose-bound call token is refused by Daimyo's token-exchange endpoint
    // even if someone sets aud = daimyo.
    let daimyo_aud_token = issuer
        .issue_call_token(crate::CallTokenClaims {
            sub: "swarm:seven30/cicada/lead/01SWARM0000000000000000001".into(),
            org: org(),
            project,
            caller: "lead".into(),
            run: "01SWARM0000000000000000001".into(),
            aud: "daimyo".into(),
            exp: Utc::now() + TimeDelta::minutes(5),
            swarm_id: Some("01SWARM0000000000000000001".into()),
        })
        .await
        .unwrap();
    assert!(matches!(
        auth.verify_subject_token(&org(), &daimyo_aud_token).await,
        Err(AuthError::PurposeBound)
    ));
}

#[tokio::test]
async fn allowance_token_matches_gateway_verifier_contract_and_rejects_invalid_caps() {
    let (signer, issuer, _auth) = exchange_parties();
    let now = Utc::now();
    let token_exp = now + TimeDelta::hours(8);
    let allowance_exp = u64::try_from((now + TimeDelta::hours(48)).timestamp()).unwrap();
    let session = SessionId::generate();
    let mut claims = delegated_claims(
        Workload::Session(session.clone()),
        "gateway-audience",
        token_exp,
    );
    claims.swarm = None;

    let allowance = crate::AllowanceClaim {
        id: format!("daimyo:seven30:session:{session}:models"),
        cap: crate::AllowanceCap {
            unit: crate::AllowanceUnit::Usd,
            amount: 12.5,
        },
        exp: allowance_exp,
        domain: "daimyo".to_owned(),
    };

    let token = issuer
        .issue_with_allowance(claims.clone(), allowance.clone())
        .await
        .unwrap();

    // Protected header contract: ES256, non-empty kid, no embedded key headers.
    let header_b64 = token.split('.').next().unwrap();
    let header_bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(header_b64)
        .unwrap();
    let header: Value = serde_json::from_slice(&header_bytes).unwrap();
    assert_eq!(header["alg"], "ES256");
    assert!(header["kid"].as_str().is_some_and(|kid| !kid.is_empty()));
    for forbidden in ["jwk", "jku", "x5c", "x5u"] {
        assert!(
            header.get(forbidden).is_none(),
            "forbidden header {forbidden}"
        );
    }

    // Verify signature and payload claims matching daimyo-task-claims.json and authenticator.ts.
    let key = signer.public_jwk(&org()).unwrap();
    let verified = jwt::verify_es256(
        &token,
        &key,
        &["gateway-audience".to_owned()],
        Some("https://daimyo.example/orgs/seven30"),
    )
    .unwrap();
    assert_eq!(
        verified["sub"].as_str().unwrap(),
        format!("session:seven30/marrow/marrow/{session}")
    );
    assert_eq!(verified["org"], "seven30");
    assert_eq!(verified["project"], "marrow");
    assert_eq!(verified["agent"], "marrow");
    assert_eq!(verified["run"], session.as_str());
    assert!(verified["revision"].as_str().is_some_and(|s| !s.is_empty()));
    assert!(
        verified["operation"]
            .as_str()
            .is_some_and(|s| !s.is_empty())
    );
    assert_eq!(verified["trust"], "external");
    assert!(verified["trigger"]["kind"].is_string());
    assert!(verified["trigger"]["by"].is_string());
    assert_eq!(
        verified["act"],
        json!({
            "sub": "task:seven30/marrow/caller/01J0",
            "act": { "sub": "user:shdrch", "act": null },
        })
    );
    assert!(verified.get("swarm_id").is_none());
    assert!(verified.get("swarm_alias").is_none());
    assert!(verified.get("purpose").is_none());
    assert_eq!(
        verified["exp"].as_u64().unwrap(),
        u64::try_from(token_exp.timestamp()).unwrap()
    );
    assert_eq!(
        verified["allowance"],
        json!({
            "id": allowance.id,
            "cap": { "unit": "usd", "amount": 12.5 },
            "exp": allowance_exp,
            "domain": "daimyo",
        })
    );

    // Non-gateway tokens omit the allowance claim completely.
    let plain = issuer.issue(claims.clone()).await.unwrap();
    let plain_claims = jwt::unverified_claims(&plain).unwrap();
    assert!(plain_claims.get("allowance").is_none());

    // Invalid allowance shapes fail closed before signing.
    for bad in [
        crate::AllowanceClaim {
            id: String::new(),
            ..allowance.clone()
        },
        crate::AllowanceClaim {
            domain: String::new(),
            ..allowance.clone()
        },
        crate::AllowanceClaim {
            cap: crate::AllowanceCap {
                unit: crate::AllowanceUnit::Usd,
                amount: 0.0,
            },
            ..allowance.clone()
        },
        crate::AllowanceClaim {
            cap: crate::AllowanceCap {
                unit: crate::AllowanceUnit::Usd,
                amount: -1.0,
            },
            ..allowance.clone()
        },
        crate::AllowanceClaim {
            cap: crate::AllowanceCap {
                unit: crate::AllowanceUnit::Usd,
                amount: f64::NAN,
            },
            ..allowance.clone()
        },
        crate::AllowanceClaim {
            cap: crate::AllowanceCap {
                unit: crate::AllowanceUnit::Usd,
                amount: f64::INFINITY,
            },
            ..allowance.clone()
        },
    ] {
        assert!(
            issuer
                .issue_with_allowance(claims.clone(), bad)
                .await
                .is_err()
        );
    }
}
