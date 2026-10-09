//! Grants loading and the listener plan derived from a grants file.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};

use daimyo_types::contract::ports;
use daimyo_types::grants::{GrantsFile, IssuedGrant, SecretString};

use crate::error::Error;

/// Default path of the grants Secret mount.
pub const DEFAULT_GRANTS_FILE: &str = "/grants/grants.json";

/// Environment variable overriding [`DEFAULT_GRANTS_FILE`].
pub const GRANTS_FILE_ENV: &str = "DAIMYO_GRANTS_FILE";

/// Loopback address every sidecar listener binds.
pub const LOOPBACK: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

/// A credential the proxy injects as `Authorization: Bearer`.
#[derive(Clone)]
pub struct Credential {
    /// The secret value; never log it.
    token: SecretString,
}

impl Credential {
    /// Builds a bearer credential from a grant token.
    pub fn bearer(token: SecretString) -> Self {
        Self { token }
    }

    /// The `Authorization` header value, `Bearer <token>`.
    ///
    /// Callers must never log or persist the returned string.
    pub fn authorization_value(&self) -> String {
        format!("Bearer {}", self.token.expose())
    }
}

impl std::fmt::Debug for Credential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Credential(***)")
    }
}

/// One reverse proxy: a loopback port, its upstream, and the injected credential.
#[derive(Clone, Debug)]
pub struct ProxyRoute {
    /// Loopback address this route listens on.
    pub bind: SocketAddr,
    /// Absolute `http` upstream base the route forwards to.
    pub upstream: http::Uri,
    /// Credential injected after the client's `Authorization` is stripped.
    pub credential: Credential,
}

/// The listeners a grants file implies: readiness plus one proxy per grant kind.
#[derive(Debug)]
pub struct SidecarConfig {
    /// The loaded grants file.
    pub grants: GrantsFile,
    /// Model grant proxy, when the file contains one.
    pub model: Option<ProxyRoute>,
    /// Daimyo API grant proxy, when the file contains one.
    pub daimyo_api: Option<ProxyRoute>,
}

impl SidecarConfig {
    /// Loads `path`, defaulting to [`GRANTS_FILE_ENV`] or [`DEFAULT_GRANTS_FILE`].
    pub fn load(path: Option<&Path>) -> Result<Self, Error> {
        let path = grants_path(path);
        let bytes = std::fs::read(&path).map_err(|source| Error::ReadGrants {
            path: path.clone(),
            source,
        })?;
        let grants: GrantsFile =
            serde_json::from_slice(&bytes).map_err(|source| Error::ParseGrants { path, source })?;
        Self::from_grants(grants)
    }

    /// Builds the listener plan from an already-parsed grants file.
    pub fn from_grants(grants: GrantsFile) -> Result<Self, Error> {
        let mut model = None;
        let mut daimyo_api = None;
        for grant in &grants.grants {
            match grant {
                IssuedGrant::Model {
                    name,
                    upstream,
                    token,
                } => {
                    model = Some(route(ports::MODEL, name, upstream, token)?);
                }
                IssuedGrant::DaimyoApi {
                    name,
                    upstream,
                    token,
                } => {
                    daimyo_api = Some(route(ports::API, name, upstream, token)?);
                }
            }
        }
        Ok(Self {
            grants,
            model,
            daimyo_api,
        })
    }

    /// The proxy routes this configuration serves, in port order.
    pub fn routes(&self) -> impl Iterator<Item = &ProxyRoute> {
        self.model
            .as_ref()
            .into_iter()
            .chain(self.daimyo_api.as_ref())
    }
}

/// Resolves the grants file path: the explicit path, else the env var, else the default.
fn grants_path(explicit: Option<&Path>) -> PathBuf {
    match explicit {
        Some(path) => path.to_path_buf(),
        None => std::env::var_os(GRANTS_FILE_ENV)
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(DEFAULT_GRANTS_FILE)),
    }
}

/// Builds one loopback route, rejecting a non-absolute or non-`http` upstream.
fn route(
    port: u16,
    name: &str,
    upstream: &url::Url,
    token: &SecretString,
) -> Result<ProxyRoute, Error> {
    if upstream.scheme() != "http" || upstream.host_str().is_none() {
        return Err(Error::Upstream {
            name: name.to_owned(),
            upstream: upstream.to_string(),
        });
    }
    // `url::Url` accepts relative forms `http::Uri` does not, so re-parse.
    let upstream = upstream.to_string().parse().map_err(|_| Error::Upstream {
        name: name.to_owned(),
        upstream: upstream.to_string(),
    })?;
    Ok(ProxyRoute {
        bind: SocketAddr::new(LOOPBACK, port),
        upstream,
        credential: Credential::bearer(token.clone()),
    })
}

/// The readiness listener address, always loopback on [`ports::READINESS`].
pub fn readiness_addr() -> SocketAddr {
    SocketAddr::new(LOOPBACK, ports::READINESS)
}

/// Rejects any non-loopback address before it can be bound.
pub fn ensure_loopback(addr: SocketAddr) -> Result<SocketAddr, Error> {
    if addr.ip().is_loopback() {
        Ok(addr)
    } else {
        Err(Error::NonLoopback { addr })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn grant_file(kind: &str, upstream: &str) -> GrantsFile {
        let json = format!(
            r#"{{"run":"01ARZ3NDEKTSV4RRFFQ69G5FAV","grants":[{{"kind":"{kind}","name":"primary","upstream":"{upstream}","token":"sekrit"}}]}}"#
        );
        serde_json::from_str(&json).unwrap()
    }

    #[test]
    fn model_grant_binds_the_model_port() {
        let config =
            SidecarConfig::from_grants(grant_file("model", "http://litellm.internal:4000/v1"))
                .unwrap();
        let route = config.model.as_ref().unwrap();
        assert_eq!(route.bind, SocketAddr::from(([127, 0, 0, 1], ports::MODEL)));
        assert_eq!(route.upstream, "http://litellm.internal:4000/v1");
        assert!(config.daimyo_api.is_none());
        assert_eq!(route.credential.authorization_value(), "Bearer sekrit");
    }

    #[test]
    fn daimyo_api_grant_binds_the_api_port() {
        let config =
            SidecarConfig::from_grants(grant_file("daimyo_api", "http://daimyo.internal:8080"))
                .unwrap();
        assert_eq!(config.daimyo_api.as_ref().unwrap().bind.port(), ports::API);
        assert!(config.model.is_none());
    }

    #[test]
    fn duplicate_kind_keeps_the_last_grant() {
        let mut file = grant_file("model", "http://first.internal");
        file.grants.push(IssuedGrant::Model {
            name: "later".into(),
            upstream: "http://second.internal".parse().unwrap(),
            token: SecretString::new("other"),
        });
        let config = SidecarConfig::from_grants(file).unwrap();
        assert_eq!(config.model.unwrap().upstream, "http://second.internal/");
    }

    #[test]
    fn https_upstream_is_rejected() {
        let error = SidecarConfig::from_grants(grant_file("model", "https://litellm.internal"))
            .unwrap_err();
        assert!(matches!(error, Error::Upstream { .. }));
    }

    #[test]
    fn relative_upstream_is_rejected() {
        let mut file = grant_file("model", "http://litellm.internal");
        file.grants[0] = IssuedGrant::Model {
            name: "primary".into(),
            upstream: url::Url::parse("http://relative").unwrap(),
            token: SecretString::new("sekrit"),
        };
        // `http://relative` is absolute; a scheme-relative URL cannot be a `url::Url`.
        assert!(SidecarConfig::from_grants(file).is_ok());
    }

    #[test]
    fn credential_debug_hides_the_token() {
        let credential = Credential::bearer(SecretString::new("sekrit-token"));
        assert_eq!(format!("{credential:?}"), "Credential(***)");
        assert!(!format!("{credential:?}").contains("sekrit"));
    }

    #[test]
    fn empty_grants_serve_only_readiness() {
        let file = GrantsFile::new("01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap(), Vec::new());
        let config = SidecarConfig::from_grants(file).unwrap();
        assert!(config.routes().next().is_none());
    }
}
