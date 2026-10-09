//! Failures from inbound authentication and task-token issuing.

use thiserror::Error;

/// Why a bearer token was rejected (§7.1).
///
/// Variants name the check that failed and carry no token material.
#[derive(Debug, Error)]
pub enum AuthError {
    /// The bearer value is not a compact JWS.
    #[error("bearer token is not a JWT")]
    Malformed,

    /// The token's `iss` is not in the org's issuer list and is not Daimyo's.
    #[error("issuer is not trusted for this org")]
    UntrustedIssuer,

    /// The signature does not verify against the issuer's keys.
    #[error("token signature is invalid")]
    BadSignature,

    /// `aud` does not contain a configured audience (or `daimyo` for task tokens).
    #[error("token audience is not accepted")]
    InvalidAudience,

    /// `exp` is in the past.
    #[error("token is expired")]
    Expired,

    /// `nbf` is in the future.
    #[error("token is not yet valid")]
    NotYetValid,

    /// A required claim is missing or has the wrong shape.
    #[error("token claims are invalid")]
    InvalidClaims,

    /// The token's `kid` is absent from the issuer's JWKS, even after a refresh.
    #[error("signing key is unknown")]
    UnknownKey,

    /// The issuer's JWKS could not be fetched.
    #[error("issuer JWKS is unavailable: {0}")]
    JwksUnavailable(String),

    /// A task token's `sub` or context claims do not describe a task.
    #[error("task token claims do not describe a task")]
    InvalidTaskToken,
}

/// Why a task token could not be issued.
#[derive(Debug, Error)]
pub enum IssueError {
    /// The signer refused the request or its JWKS.
    #[error("signer failed: {0}")]
    Signer(String),

    /// Claims could not be serialized into a JWT payload.
    #[error("task claims could not be encoded")]
    Encode,
}

/// Why a [`crate::Signer`] could not sign or publish keys.
#[derive(Debug, Error)]
pub enum SignerError {
    /// No ES256 key is configured for the org.
    #[error("no signing key for org {0}")]
    NoKey(String),

    /// A PEM file in the key directory could not be read or parsed.
    #[error("signing key could not be loaded: {0}")]
    KeyMaterial(String),

    /// OpenBao Transit rejected the request or returned an unusable body.
    #[error("transit request failed: {0}")]
    Transit(String),
}
