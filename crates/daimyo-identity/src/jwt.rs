//! Compact JWS verification: ES256 for Daimyo's own task tokens, and any
//! asymmetric JWK algorithm for external issuers (Keycloak signs RS256).

use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use chrono::{DateTime, Utc};
use jsonwebtoken::jwk::{Jwk, KeyAlgorithm};
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header};
use p256::ecdsa::Signature;
#[cfg(test)]
use p256::ecdsa::signature::Signer as _;
use p256::ecdsa::signature::Verifier as _;
#[cfg(test)]
use serde::Serialize;
use serde_json::Value;
#[cfg(test)]
use serde_json::json;

use crate::error::AuthError;
#[cfg(test)]
use crate::error::SignerError;
use crate::jwk::Es256PublicJwk;

/// Clock skew allowed when checking `exp` and `nbf`.
const LEEWAY_SECONDS: i64 = 60;

/// Signs `claims` with `key` and returns the compact serialization.
#[cfg(test)]
pub(crate) fn sign_es256(
    kid: &str,
    key: &p256::ecdsa::SigningKey,
    claims: &impl Serialize,
) -> Result<String, SignerError> {
    let header = URL_SAFE_NO_PAD.encode(
        serde_json::to_vec(&json!({"alg": "ES256", "typ": "JWT", "kid": kid}))
            .map_err(|err| SignerError::KeyMaterial(err.to_string()))?,
    );
    let payload = URL_SAFE_NO_PAD.encode(
        serde_json::to_vec(claims).map_err(|err| SignerError::KeyMaterial(err.to_string()))?,
    );
    let signing_input = format!("{header}.{payload}");
    let signature: Signature = key.sign(signing_input.as_bytes());
    Ok(format!(
        "{signing_input}.{}",
        URL_SAFE_NO_PAD.encode(signature.to_bytes())
    ))
}

/// Whether two issuer URLs name the same issuer, ignoring a trailing slash.
///
/// [`url::Url`] always renders a trailing slash on a bare-host URL, while some
/// providers (e.g. GitLab) sign an `iss` without one. Comparing the raw
/// strings would reject their tokens as untrusted.
pub(crate) fn issuer_eq(configured: &str, presented: &str) -> bool {
    configured.trim_end_matches('/') == presented.trim_end_matches('/')
}

/// Verifies a compact ES256 JWT against `key` and returns its claims.
///
/// `audiences` must be non-empty; `aud` is accepted when it contains any of them.
/// `issuer`, when set, must name the same issuer as `iss` (see [`issuer_eq`]).
/// Time checks allow [`LEEWAY_SECONDS`] of skew.
pub fn verify_es256(
    token: &str,
    key: &Es256PublicJwk,
    audiences: &[String],
    issuer: Option<&str>,
) -> Result<Value, AuthError> {
    let claims = verified_es256_claims(token, key)?;
    check_claims(&claims, Some(audiences), issuer)?;
    Ok(claims)
}

/// Verifies a compact ES256 JWT against `key` whatever its `aud`, and returns
/// its claims. `iss`, `exp` and `nbf` are checked as in [`verify_es256`]; the
/// caller decides what the audience may be.
pub fn verify_es256_any_audience(
    token: &str,
    key: &Es256PublicJwk,
    issuer: Option<&str>,
) -> Result<Value, AuthError> {
    let claims = verified_es256_claims(token, key)?;
    check_claims(&claims, None, issuer)?;
    Ok(claims)
}

/// The claims of a compact ES256 JWT whose signature verifies against `key`.
/// No claim is checked.
fn verified_es256_claims(token: &str, key: &Es256PublicJwk) -> Result<Value, AuthError> {
    if decode_header(token).map_err(|_| AuthError::Malformed)?.alg != Algorithm::ES256 {
        return Err(AuthError::BadSignature);
    }
    let (signing_input, signature) = split(token)?;
    let kid = unverified_kid(token)?;
    if kid.as_deref() != Some(key.kid.as_str()) {
        return Err(AuthError::UnknownKey);
    }
    let verifying = p256::ecdsa::VerifyingKey::from_sec1_bytes(&uncompressed(key))
        .map_err(|_| AuthError::BadSignature)?;
    verifying
        .verify(signing_input.as_bytes(), &signature)
        .map_err(|_| AuthError::BadSignature)?;
    unverified_claims(token)
}

/// Signature algorithms accepted from external issuers: asymmetric only, so a
/// token can never be verified with a shared secret or `none`.
const EXTERNAL_ALGORITHMS: [Algorithm; 9] = [
    Algorithm::RS256,
    Algorithm::RS384,
    Algorithm::RS512,
    Algorithm::PS256,
    Algorithm::PS384,
    Algorithm::PS512,
    Algorithm::ES256,
    Algorithm::ES384,
    Algorithm::EdDSA,
];

/// Verifies a compact JWT from an external issuer against its JWK.
///
/// The header `alg` must be asymmetric and, when the JWK pins an `alg`, equal
/// to it (no algorithm confusion). Claims are checked as in [`verify_es256`].
pub fn verify_jwk(
    token: &str,
    key: &Jwk,
    audiences: &[String],
    issuer: Option<&str>,
) -> Result<Value, AuthError> {
    let alg = decode_header(token).map_err(|_| AuthError::Malformed)?.alg;
    if !EXTERNAL_ALGORITHMS.contains(&alg) {
        return Err(AuthError::BadSignature);
    }
    if let Some(pinned) = key.common.key_algorithm
        && pinned != KeyAlgorithm::from(alg)
    {
        return Err(AuthError::BadSignature);
    }
    let decoding = DecodingKey::from_jwk(key).map_err(|_| AuthError::BadSignature)?;
    // Signature only: `check_claims` owns iss/aud/exp/nbf so both verifiers
    // apply the same rules and leeway.
    let mut validation = Validation::new(alg);
    validation.validate_exp = false;
    validation.validate_nbf = false;
    validation.validate_aud = false;
    validation.required_spec_claims.clear();
    let claims = decode::<Value>(token, &decoding, &validation)
        .map_err(|_| AuthError::BadSignature)?
        .claims;
    check_claims(&claims, Some(audiences), issuer)?;
    Ok(claims)
}

/// Reads the unverified `kid` header; a missing header is `Ok(None)`.
pub fn unverified_kid(token: &str) -> Result<Option<String>, AuthError> {
    let header = decode_header(token).map_err(|_| AuthError::Malformed)?;
    Ok(header.kid)
}

/// Decodes the payload of a compact JWT without checking its signature.
pub fn unverified_claims(token: &str) -> Result<Value, AuthError> {
    let (_header, payload, _signature) = parts(token)?;
    let bytes = URL_SAFE_NO_PAD
        .decode(payload)
        .map_err(|_| AuthError::Malformed)?;
    serde_json::from_slice(&bytes).map_err(|_| AuthError::Malformed)
}

/// Whether `earlier` is at least `interval` before `later`.
pub fn elapsed_at_least(earlier: DateTime<Utc>, later: DateTime<Utc>, interval: Duration) -> bool {
    later.signed_duration_since(earlier) >= chrono::Duration::from_std(interval).unwrap_or_default()
}

fn split(token: &str) -> Result<(&str, Signature), AuthError> {
    let (header, payload, signature) = parts(token)?;
    let dot = header.len();
    let signing_input = &token[..dot + 1 + payload.len()];
    let raw = URL_SAFE_NO_PAD
        .decode(signature)
        .map_err(|_| AuthError::Malformed)?;
    let signature = Signature::from_slice(&raw).map_err(|_| AuthError::BadSignature)?;
    Ok((signing_input, signature))
}

fn parts(token: &str) -> Result<(&str, &str, &str), AuthError> {
    let mut pieces = token.split('.');
    match (pieces.next(), pieces.next(), pieces.next(), pieces.next()) {
        (Some(header), Some(payload), Some(signature), None)
            if !header.is_empty() && !payload.is_empty() && !signature.is_empty() =>
        {
            Ok((header, payload, signature))
        }
        _ => Err(AuthError::Malformed),
    }
}

fn uncompressed(key: &Es256PublicJwk) -> [u8; 65] {
    let mut point = [0u8; 65];
    point[0] = 0x04;
    point[1..33].copy_from_slice(&key.x);
    point[33..].copy_from_slice(&key.y);
    point
}

/// Checks `iss`, `aud`, `exp` and `nbf`. `audiences` of `None` accepts any `aud`.
fn check_claims(
    claims: &Value,
    audiences: Option<&[String]>,
    issuer: Option<&str>,
) -> Result<(), AuthError> {
    let iss = claims
        .get("iss")
        .and_then(Value::as_str)
        .ok_or(AuthError::InvalidClaims)?;
    if let Some(expected) = issuer
        && !issuer_eq(expected, iss)
    {
        return Err(AuthError::UntrustedIssuer);
    }
    if let Some(audiences) = audiences
        && !audience_accepted(claims.get("aud"), audiences)
    {
        return Err(AuthError::InvalidAudience);
    }
    let now = Utc::now().timestamp();
    let exp = unix_claim(claims, "exp")?.ok_or(AuthError::InvalidClaims)?;
    if exp < now - LEEWAY_SECONDS {
        return Err(AuthError::Expired);
    }
    if let Some(nbf) = unix_claim(claims, "nbf")?
        && nbf > now + LEEWAY_SECONDS
    {
        return Err(AuthError::NotYetValid);
    }
    Ok(())
}

fn audience_accepted(aud: Option<&Value>, audiences: &[String]) -> bool {
    match aud {
        Some(Value::String(one)) => audiences.iter().any(|accepted| accepted == one),
        Some(Value::Array(many)) => many.iter().any(|value| {
            value
                .as_str()
                .is_some_and(|one| audiences.iter().any(|accepted| accepted == one))
        }),
        _ => false,
    }
}

fn unix_claim(claims: &Value, name: &str) -> Result<Option<i64>, AuthError> {
    match claims.get(name) {
        None => Ok(None),
        Some(Value::Number(number)) => number.as_i64().map(Some).ok_or(AuthError::InvalidClaims),
        Some(_) => Err(AuthError::InvalidClaims),
    }
}
