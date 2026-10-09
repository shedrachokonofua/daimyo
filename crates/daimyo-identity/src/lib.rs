//! Inbound JWT validation, run-token issuing, JWKS and OIDC discovery.
#![warn(missing_docs)]

mod authenticator;
mod error;
mod issuer;
mod jwk;
mod jwt;
mod signer;

pub use authenticator::{Authenticator, IssuerConfig, RunTokenVerifier};
pub use error::{AuthError, IssueError, SignerError};
pub use issuer::{RunClaims, RunTokenIssuer};
pub use jwk::{Es256PublicJwk, Jwks};
pub use signer::{LocalSigner, Signer, TransitSigner};

#[cfg(test)]
mod tests;
