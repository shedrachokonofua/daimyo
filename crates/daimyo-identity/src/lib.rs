//! Inbound JWT validation, task-token issuing, JWKS, OIDC discovery and the
//! OpenBao client the signer and the secrets reader share.
#![warn(missing_docs)]

mod authenticator;
mod error;
mod issuer;
mod jwk;
mod jwt;
mod openbao;
mod signer;

pub use authenticator::{Authenticator, IssuerConfig, TaskTokenVerifier};
pub use error::{AuthError, IssueError, SignerError};
pub use issuer::{TaskClaims, TaskTokenIssuer};
pub use jwk::{Es256PublicJwk, Jwks};
pub use openbao::{OpenBao, OpenBaoAuthMethod, OpenBaoError};
pub use signer::{LocalSigner, Signer, TransitSigner};

#[cfg(test)]
mod tests;
