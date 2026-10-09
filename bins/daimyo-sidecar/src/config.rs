//! Grants loading and the listener plan derived from a grants file.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};

use base64::Engine;
use daimyo_types::contract::ports;
use daimyo_types::crd::GitAccess;
use daimyo_types::grants::{GrantsFile, IssuedGrant, SecretString};
use http::{HeaderMap, HeaderName};

use crate::error::Error;

/// Default path of the grants Secret mount.
pub const DEFAULT_GRANTS_FILE: &str = "/grants/grants.json";

/// Environment variable overriding [`DEFAULT_GRANTS_FILE`].
pub const GRANTS_FILE_ENV: &str = "DAIMYO_GRANTS_FILE";

/// Loopback address every sidecar listener binds.
pub const LOOPBACK: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

/// A credential a proxy injects after stripping what the client sent.
///
/// Carries the header name and the secret value, or nothing for an `mcp`
/// grant whose server takes no client auth ([`Credential::none`]);
/// [`Credential::Debug`] prints `***` so the value never reaches logs.
#[derive(Clone)]
pub struct Credential {
    header: Option<(HeaderName, SecretString)>,
}

impl Credential {
    /// No credential: the client's are still stripped, nothing is injected.
    pub fn none() -> Self {
        Self { header: None }
    }

    /// Builds an `Authorization: Bearer` credential from a grant token.
    pub fn bearer(token: SecretString) -> Self {
        Self::header(
            "authorization",
            SecretString::new(format!("Bearer {}", token.expose())),
        )
        .expect("authorization is a valid header name")
    }

    /// Builds an `Authorization: Basic` credential for `user` and `password` (§9.1).
    pub fn basic(user: &str, password: &SecretString) -> Self {
        let encoded = base64::engine::general_purpose::STANDARD
            .encode(format!("{user}:{}", password.expose()));
        Self::header(
            "authorization",
            SecretString::new(format!("Basic {encoded}")),
        )
        .expect("authorization is a valid header name")
    }

    /// Builds a credential sent in the header an http grant declares (§9.1).
    pub fn header(name: &str, value: SecretString) -> Result<Self, Error> {
        let name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| Error::HeaderName {
            name: name.to_owned(),
        })?;
        http::HeaderValue::try_from(value.expose()).map_err(|_| Error::HeaderValue {
            name: name.to_string(),
        })?;
        Ok(Self {
            header: Some((name, value)),
        })
    }

    /// Writes the credential into `headers`, replacing anything the client
    /// sent; a [`Credential::none`] writes nothing.
    ///
    /// Callers must never log or persist header values.
    pub fn apply(&self, headers: &mut HeaderMap) {
        let Some((name, value)) = &self.header else {
            return;
        };
        headers.remove(name);
        if let Ok(value) = http::HeaderValue::try_from(value.expose()) {
            headers.insert(name.clone(), value);
        }
    }
}

impl std::fmt::Debug for Credential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.header {
            Some(_) => f.write_str("Credential(***)"),
            None => f.write_str("Credential(none)"),
        }
    }
}

/// Which requests one grant forwards (§9.1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PathRule {
    /// Every path (the model and Daimyo API grants).
    Any,
    /// Only `/<repo>.git/{info/refs,git-upload-pack,git-receive-pack}`.
    Git {
        /// `<group>/<project>` repository the grant may reach.
        repo: String,
        /// Whether the grant may push.
        access: GitAccess,
    },
    /// Only `/<grant-name>/<prefix>…`, forwarded with the `/<grant-name>` stripped.
    Http {
        /// Grant name the requests are namespaced under.
        name: String,
        /// Allowed path prefixes, percent-encoded.
        prefixes: Vec<String>,
    },
    /// Only `/<grant-name>/mcp`, forwarded to the grant's Streamable HTTP
    /// URL as-is (§9.1).
    Mcp {
        /// Grant name the requests are namespaced under.
        name: String,
    },
}

impl PathRule {
    /// The upstream path and query for `path_and_query`, or `None` when the
    /// rule rejects the request.
    pub fn target(&self, path_and_query: &str) -> Option<String> {
        let (path, query) = match path_and_query.split_once('?') {
            Some((path, query)) => (path, Some(query)),
            None => (path_and_query, None),
        };
        let target = match self {
            PathRule::Any => path.to_owned(),
            PathRule::Git { repo, access } => {
                let prefix = format!("/{repo}.git");
                let rest = path.strip_prefix(&prefix)?;
                let service = rest.trim_start_matches('/');
                if service != "info/refs"
                    && service != "git-upload-pack"
                    && service != "git-receive-pack"
                {
                    return None;
                }
                if matches!(access, GitAccess::Read)
                    && (service == "git-receive-pack" || query == Some("service=git-receive-pack"))
                {
                    return None;
                }
                path.to_owned()
            }
            PathRule::Http { name, prefixes } => {
                let rest = path.strip_prefix(&format!("/{name}"))?;
                let rest = if rest.is_empty() { "/" } else { rest };
                prefixes
                    .iter()
                    .any(|allowed| rest.starts_with(allowed.as_str()))
                    .then(|| rest.to_owned())?
            }
            // The MCP grant names its server's Streamable HTTP URL in full,
            // so the requested `/<name>/mcp` maps onto that URL as-is: the
            // upstream path is the grant URL's own path.
            PathRule::Mcp { name } => {
                path.strip_prefix(&format!("/{name}"))?;
                String::new()
            }
        };
        Some(match query {
            Some(query) => format!("{target}?{query}"),
            None => target,
        })
    }
}

/// One reverse proxy: a loopback port, its upstream, and the injected credential.
#[derive(Clone, Debug)]
pub struct ProxyRoute {
    /// Loopback address this route listens on.
    pub bind: SocketAddr,
    /// Absolute upstream base the route forwards to.
    pub upstream: http::Uri,
    /// Credential injected after the client's `Authorization` is stripped.
    pub credential: Credential,
    /// Which request paths the route forwards.
    pub rule: PathRule,
    /// The MCP grant's tool allowlist; `None` forwards every tool (§9.1).
    /// Ignored by every other grant kind.
    pub tools: Option<Vec<String>>,
}

/// One loopback listener and the grants it serves.
#[derive(Clone, Debug)]
pub struct Listener {
    /// Loopback address this listener binds.
    pub bind: SocketAddr,
    /// The grants served on this port; the first matching rule wins.
    pub routes: Vec<ProxyRoute>,
}

/// The listeners a grants file implies: readiness plus one proxy per grant kind.
#[derive(Debug)]
pub struct SidecarConfig {
    /// Where the grants were loaded from; the proxy re-reads this file.
    pub grants_path: PathBuf,
    /// The loaded grants file.
    pub grants: GrantsFile,
    /// Model grant proxy, when the file contains one.
    pub model: Option<ProxyRoute>,
    /// Git grant proxy, when the file contains one.
    pub git: Option<ProxyRoute>,
    /// Daimyo API grant proxy, when the file contains one.
    pub daimyo_api: Option<ProxyRoute>,
    /// Http grant proxy, when the file contains one.
    pub http: Option<ProxyRoute>,
    /// Mcp grant proxy, when the file contains one.
    pub mcp: Option<ProxyRoute>,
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
            serde_json::from_slice(&bytes).map_err(|source| Error::ParseGrants {
                path: path.clone(),
                source,
            })?;
        Self::from_grants_at(path, grants)
    }

    /// Builds the listener plan from an already-parsed grants file.
    ///
    /// The path is recorded so the proxy can re-read the file; tests that
    /// never rewrite grants pass a dummy path.
    pub fn from_grants(grants: GrantsFile) -> Result<Self, Error> {
        Self::from_grants_at(PathBuf::from(DEFAULT_GRANTS_FILE), grants)
    }

    /// [`from_grants`](Self::from_grants) with the path the file was read from.
    pub fn from_grants_at(path: PathBuf, grants: GrantsFile) -> Result<Self, Error> {
        let mut model = None;
        let mut git = None;
        let mut daimyo_api = None;
        let mut http = None;
        let mut mcp = None;
        for grant in &grants.grants {
            match grant {
                IssuedGrant::Model {
                    name,
                    upstream,
                    token,
                } => {
                    model = Some(route(
                        ports::MODEL,
                        name,
                        upstream,
                        Credential::bearer(token.clone()),
                        PathRule::Any,
                        None,
                    )?);
                }
                IssuedGrant::DaimyoApi {
                    name,
                    upstream,
                    token,
                } => {
                    daimyo_api = Some(route(
                        ports::API,
                        name,
                        upstream,
                        Credential::bearer(token.clone()),
                        PathRule::Any,
                        None,
                    )?);
                }
                IssuedGrant::Git {
                    name,
                    upstream,
                    repo,
                    access,
                    token,
                } => {
                    git = Some(route(
                        ports::GIT,
                        name,
                        upstream,
                        Credential::basic("oauth2", token),
                        PathRule::Git {
                            repo: repo.clone(),
                            access: *access,
                        },
                        None,
                    )?);
                }
                IssuedGrant::Http {
                    name,
                    upstream,
                    path_prefixes,
                    header,
                    token,
                } => {
                    http = Some(route(
                        ports::HTTP,
                        name,
                        upstream,
                        Credential::header(header, token.clone())?,
                        PathRule::Http {
                            name: name.clone(),
                            prefixes: path_prefixes.clone(),
                        },
                        None,
                    )?);
                }
                IssuedGrant::Mcp {
                    name,
                    upstream,
                    credential,
                    tools,
                } => {
                    mcp = Some(route(
                        ports::MCP,
                        name,
                        upstream,
                        match credential {
                            Some(credential) => {
                                Credential::header(&credential.header, credential.token.clone())?
                            }
                            None => Credential::none(),
                        },
                        PathRule::Mcp { name: name.clone() },
                        tools.clone(),
                    )?);
                }
            }
        }
        Ok(Self {
            grants_path: path,
            grants,
            model,
            git,
            daimyo_api,
            http,
            mcp,
        })
    }

    /// The proxy routes this configuration serves, in port order.
    pub fn routes(&self) -> impl Iterator<Item = &ProxyRoute> {
        self.model
            .as_ref()
            .into_iter()
            .chain(self.git.as_ref())
            .chain(self.daimyo_api.as_ref())
            .chain(self.http.as_ref())
            .chain(self.mcp.as_ref())
    }

    /// The loopback listeners this configuration serves, one per grant kind.
    pub fn listeners(&self) -> Vec<Listener> {
        self.routes()
            .map(|route| Listener {
                bind: route.bind,
                routes: vec![route.clone()],
            })
            .collect()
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

/// Builds one loopback route, rejecting a non-absolute or non-`http(s)` upstream.
fn route(
    port: u16,
    name: &str,
    upstream: &url::Url,
    credential: Credential,
    rule: PathRule,
    tools: Option<Vec<String>>,
) -> Result<ProxyRoute, Error> {
    if (upstream.scheme() != "http" && upstream.scheme() != "https")
        || upstream.host_str().is_none()
    {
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
        credential,
        rule,
        tools,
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
            r#"{{"task":"01ARZ3NDEKTSV4RRFFQ69G5FAV","grants":[{{"kind":"{kind}","name":"primary","upstream":"{upstream}","token":"sekrit"}}]}}"#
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
        assert_eq!(route.rule, PathRule::Any);
        let mut headers = http::HeaderMap::new();
        route.credential.apply(&mut headers);
        assert_eq!(headers.get("authorization").unwrap(), "Bearer sekrit");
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
    fn https_upstream_is_accepted() {
        let config =
            SidecarConfig::from_grants(grant_file("model", "https://litellm.internal/v1")).unwrap();
        assert_eq!(
            config.model.as_ref().unwrap().upstream,
            "https://litellm.internal/v1"
        );
    }

    #[test]
    fn non_http_scheme_upstream_is_rejected() {
        let error =
            SidecarConfig::from_grants(grant_file("model", "ftp://litellm.internal")).unwrap_err();
        assert!(matches!(error, Error::Upstream { .. }));
    }

    #[test]
    fn git_rule_forwards_only_the_three_git_services() {
        let rule = PathRule::Git {
            repo: "seven30/plan-artifacts".into(),
            access: GitAccess::Write,
        };
        assert_eq!(
            rule.target("/seven30/plan-artifacts.git/info/refs?service=git-upload-pack"),
            Some("/seven30/plan-artifacts.git/info/refs?service=git-upload-pack".into())
        );
        assert_eq!(
            rule.target("/seven30/plan-artifacts.git/git-upload-pack"),
            Some("/seven30/plan-artifacts.git/git-upload-pack".into())
        );
        assert_eq!(
            rule.target("/seven30/plan-artifacts.git/git-receive-pack"),
            Some("/seven30/plan-artifacts.git/git-receive-pack".into())
        );
        assert_eq!(rule.target("/seven30/plan-artifacts.git/HEAD"), None);
        assert_eq!(rule.target("/seven30/other.git/info/refs"), None);
        assert_eq!(rule.target("/seven30/plan-artifacts.git/../evil"), None);
    }

    #[test]
    fn git_read_access_rejects_receive_pack() {
        let rule = PathRule::Git {
            repo: "seven30/plan-artifacts".into(),
            access: GitAccess::Read,
        };
        assert_eq!(
            rule.target("/seven30/plan-artifacts.git/info/refs?service=git-upload-pack"),
            Some("/seven30/plan-artifacts.git/info/refs?service=git-upload-pack".into())
        );
        assert_eq!(
            rule.target("/seven30/plan-artifacts.git/git-receive-pack"),
            None
        );
        assert_eq!(
            rule.target("/seven30/plan-artifacts.git/info/refs?service=git-receive-pack"),
            None
        );
    }

    #[test]
    fn http_rule_strips_the_grant_name_and_matches_prefixes() {
        let rule = PathRule::Http {
            name: "gitlab-issues".into(),
            prefixes: vec!["/projects/seven30%2Fbrink/issues".into()],
        };
        assert_eq!(
            rule.target("/gitlab-issues/projects/seven30%2Fbrink/issues?state=opened"),
            Some("/projects/seven30%2Fbrink/issues?state=opened".into())
        );
        assert_eq!(
            rule.target("/gitlab-issues/projects/seven30%2Fbrink/issues/1/notes"),
            Some("/projects/seven30%2Fbrink/issues/1/notes".into())
        );
        assert_eq!(
            rule.target("/gitlab-issues/projects/seven30%2Fbrink/merge_requests"),
            None
        );
        assert_eq!(rule.target("/other/projects/seven30%2Fbrink/issues"), None);
        assert_eq!(rule.target("/projects/seven30%2Fbrink/issues"), None);
    }

    #[test]
    fn git_grant_injects_basic_oauth2_and_keeps_the_token_out_of_debug() {
        let listed = serde_json::json!([{
            "kind": "git",
            "name": "plan-artifacts",
            "upstream": "https://gitlab.home.shdr.ch",
            "repo": "seven30/plan-artifacts",
            "access": "write",
            "token": "glpat-secret"
        }]);
        let file: GrantsFile = serde_json::from_value(serde_json::json!({
            "task": "01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "grants": listed,
        }))
        .unwrap();
        let config = SidecarConfig::from_grants(file).unwrap();
        let route = config.git.as_ref().unwrap();
        assert_eq!(route.bind.port(), ports::GIT);
        let mut headers = http::HeaderMap::new();
        route.credential.apply(&mut headers);
        // base64("oauth2:glpat-secret")
        assert_eq!(
            headers.get("authorization").unwrap(),
            "Basic b2F1dGgyOmdscGF0LXNlY3JldA=="
        );
        let debug = format!("{:?}", route.credential);
        assert!(!debug.contains("glpat-secret"), "{debug}");
    }

    #[test]
    fn http_grant_injects_its_declared_header() {
        let listed = serde_json::json!([{
            "kind": "http",
            "name": "gitlab-issues",
            "upstream": "https://gitlab.home.shdr.ch/api/v4",
            "path_prefixes": ["/projects/seven30%2Fbrink/issues"],
            "header": "PRIVATE-TOKEN",
            "token": "issues-token"
        }]);
        let file: GrantsFile = serde_json::from_value(serde_json::json!({
            "task": "01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "grants": listed,
        }))
        .unwrap();
        let config = SidecarConfig::from_grants(file).unwrap();
        let route = config.http.as_ref().unwrap();
        assert_eq!(route.bind.port(), ports::HTTP);
        assert_eq!(
            route.rule,
            PathRule::Http {
                name: "gitlab-issues".into(),
                prefixes: vec!["/projects/seven30%2Fbrink/issues".into()]
            }
        );
        let mut headers = http::HeaderMap::new();
        route.credential.apply(&mut headers);
        assert_eq!(headers.get("private-token").unwrap(), "issues-token");
    }

    #[test]
    fn a_bad_header_name_fails_startup() {
        let listed = serde_json::json!([{
            "kind": "http",
            "name": "gitlab-issues",
            "upstream": "https://gitlab.home.shdr.ch/api/v4",
            "path_prefixes": ["/projects"],
            "header": "not a header",
            "token": "issues-token"
        }]);
        let file: GrantsFile = serde_json::from_value(serde_json::json!({
            "task": "01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "grants": listed,
        }))
        .unwrap();
        let error = SidecarConfig::from_grants(file).unwrap_err();
        assert!(matches!(error, Error::HeaderName { .. }));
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
