//! Inbound JWT validation, task-token issuing and exchange, JWKS, OIDC
//! discovery and the OpenBao client the signer and the secrets reader share.
#![warn(missing_docs)]

mod authenticator;
mod error;
mod exchange;
mod git_proxy;
mod issuer;
mod jwk;
mod jwt;
mod openbao;
mod signer;

pub use authenticator::{Authenticator, IssuerConfig, TaskTokenVerifier};
pub use error::{AuthError, ExchangeError, IssueError, SignerError};
pub use exchange::{
    ACCESS_TOKEN_TYPE, EXCHANGED_TOKEN_TTL_SECONDS, ExchangedToken, JWT_TOKEN_TYPE, SubjectToken,
    TOKEN_EXCHANGE_GRANT_TYPE, exchange_permitted,
};
pub use git_proxy::{GIT_PROXY_AUDIENCE, GIT_PROXY_PURPOSE, GitFenceClaim, GitProxyIdentity};
pub use issuer::{
    AllowanceCap, AllowanceClaim, AllowanceUnit, CALL_TOKEN_PURPOSE, CallTokenClaims, TaskClaims,
    TaskTokenIssuer,
};
pub use jwk::{Es256PublicJwk, Jwks};
pub use openbao::{OpenBao, OpenBaoAuthMethod, OpenBaoError};
pub use signer::{LocalSigner, Signer, TransitSigner};

#[cfg(test)]
mod tests;
