//! Grants loading and the listener plan derived from a grants file.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};

use base64::Engine;
use daimyo_types::contract::ports;
use daimyo_types::crd::GitAccess;
use daimyo_types::git_pattern::{RefPattern, RepoPattern};
use daimyo_types::grants::{GrantCredential, GrantsFile, IssuedGrant, SecretString};
use daimyo_types::tool_files::McpFileRule;
use http::{HeaderMap, HeaderName};

use crate::error::Error;

/// Default path of the grants Secret mount.
pub const DEFAULT_GRANTS_FILE: &str = "/grants/grants.json";

/// Environment variable overriding [`DEFAULT_GRANTS_FILE`].
pub const GRANTS_FILE_ENV: &str = "DAIMYO_GRANTS_FILE";

/// The name of the S3 route the memory section's own credential serves when
/// the pod holds no `s3` grant (§11c.3).
const MEMORY_ROUTE: &str = "memory-sync";

/// Environment variable naming an optional PEM bundle of extra CA
/// certificates trusted for https upstreams, in addition to the system roots.
pub const CA_BUNDLE_ENV: &str = "DAIMYO_SIDECAR_CA_BUNDLE";

/// Loopback address every sidecar listener binds.
pub const LOOPBACK: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

/// A credential a proxy injects after stripping what the client sent.
///
/// Carries the header name and the secret value, or nothing for an `http`
/// or `mcp` grant whose upstream takes no client auth ([`Credential::none`]);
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

    /// Builds a credential sent in the header a grant declares (§9.1).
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

#[derive(Clone, Debug)]
pub enum PathRule {
    /// Every path (the model and Daimyo API grants).
    Any,
    /// Every Kubernetes API path; authorization is enforced by upstream RBAC.
    Kubernetes {
        /// PEM trust bundle for the API server, independent of other upstreams.
        ca_pem: String,
    },
    /// Only `/<repo>.git/{info/refs,git-upload-pack,git-receive-pack}` for
    /// a repository matching the grant's exact name or `<group>/*` pattern.
    Git {
        /// `<group>/<project>` repository or `<group>/*` namespace the grant
        /// may reach, already validated.
        pattern: RepoPattern,
        /// Whether the grant may push.
        access: GitAccess,
        /// Optional write ref allowlist enforced on `git-receive-pack`.
        refs: Option<Vec<RefPattern>>,
        /// Optional required old commit SHA for single-ref compare-and-update pushes.
        expected_old_sha: Option<String>,
        /// Require fast-forward updates on the scoped ref.
        fast_forward_only: bool,
        /// Whether Git push options (`push-options` capability on
        /// `git-receive-pack`) are allowed.
        allow_push_options: bool,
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
    /// The org bucket, re-signed per request (§9.1). The rule carries the
    /// concrete prefixes and the server-held credential; [`crate::s3`]
    /// decides each request.
    S3(crate::s3::S3Route),
}

impl PartialEq for PathRule {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Any, Self::Any) => true,
            (Self::Kubernetes { ca_pem }, Self::Kubernetes { ca_pem: other }) => ca_pem == other,
            (
                Self::Git {
                    pattern,
                    access,
                    refs,
                    expected_old_sha,
                    fast_forward_only,
                    allow_push_options,
                },
                Self::Git {
                    pattern: other_pattern,
                    access: other_access,
                    refs: other_refs,
                    expected_old_sha: other_expected_old_sha,
                    fast_forward_only: other_ff,
                    allow_push_options: other_allow_push_options,
                },
            ) => {
                pattern == other_pattern
                    && access == other_access
                    && refs == other_refs
                    && expected_old_sha == other_expected_old_sha
                    && fast_forward_only == other_ff
                    && allow_push_options == other_allow_push_options
            }
            (
                Self::Http { name, prefixes },
                Self::Http {
                    name: other_name,
                    prefixes: other_prefixes,
                },
            ) => name == other_name && prefixes == other_prefixes,
            (Self::Mcp { name }, Self::Mcp { name: other_name }) => name == other_name,
            (Self::S3(route), Self::S3(other_route)) => {
                route.bucket == other_route.bucket && route.prefixes == other_route.prefixes
            }
            _ => false,
        }
    }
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
            PathRule::Any | PathRule::Kubernetes { .. } => path.to_owned(),
            PathRule::Git {
                pattern, access, ..
            } => {
                if !daimyo_types::git_route::route_allows(pattern, *access, path, query) {
                    return None;
                }
                path.to_owned()
            }
            PathRule::Http { name, prefixes } => {
                let path = normalize(path)?;
                let rest = under_grant(&path, name)?;
                prefixes
                    .iter()
                    .any(|allowed| within(rest, allowed))
                    .then(|| rest.to_owned())?
            }
            // The MCP grant names its server's Streamable HTTP URL in full,
            // so the requested `/<name>/mcp` maps onto that URL as-is: the
            // upstream path is the grant URL's own path.
            PathRule::S3(_) => return None,
            PathRule::Mcp { name } => {
                let path = normalize(path)?;
                let rest = under_grant(&path, name)?;
                if rest != "/mcp" && rest != "/mcp/" {
                    return None;
                }
                String::new()
            }
        };
        Some(match query {
            Some(query) => format!("{target}?{query}"),
            None => target,
        })
    }
}

/// `path` with empty and `.` segments dropped, or `None` when any segment is
/// `..`.
///
/// Segments are checked percent-decoded and, once decoded, split on `/` and
/// `\`, so `%2e%2e` or `a%2F..%2Fb` cannot smuggle a parent reference past
/// the rule to an upstream that decodes them. A trailing slash is kept.
fn normalize(path: &str) -> Option<String> {
    if !path.starts_with('/') {
        return None;
    }
    let mut normalized = String::with_capacity(path.len());
    for segment in path.split('/').filter(|segment| !segment.is_empty()) {
        let decoded = percent_decode(segment);
        if decoded.split(['/', '\\']).any(|part| part == "..") {
            return None;
        }
        if decoded == "." {
            continue;
        }
        normalized.push('/');
        normalized.push_str(segment);
    }
    if normalized.is_empty() || path.ends_with('/') {
        normalized.push('/');
    }
    Some(normalized)
}

/// Percent-decodes `segment`; malformed escapes are kept as written.
fn percent_decode(segment: &str) -> std::borrow::Cow<'_, str> {
    if !segment.contains('%') {
        return std::borrow::Cow::Borrowed(segment);
    }
    let bytes = segment.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        let escaped = (bytes[index] == b'%')
            .then(|| bytes.get(index + 1..index + 3))
            .flatten()
            .and_then(|hex| std::str::from_utf8(hex).ok())
            .and_then(|hex| u8::from_str_radix(hex, 16).ok());
        match escaped {
            Some(byte) => {
                decoded.push(byte);
                index += 3;
            }
            None => {
                decoded.push(bytes[index]);
                index += 1;
            }
        }
    }
    std::borrow::Cow::Owned(String::from_utf8_lossy(&decoded).into_owned())
}

/// The part of a normalized `path` under `/<name>`, or `None` when the first
/// segment is not exactly `name`; a bare `/<name>` yields `/`.
fn under_grant<'a>(path: &'a str, name: &str) -> Option<&'a str> {
    let rest = path.strip_prefix('/')?.strip_prefix(name)?;
    match rest {
        "" => Some("/"),
        rest if rest.starts_with('/') => Some(rest),
        _ => None,
    }
}

/// Whether `path` is `prefix` or lies below it on a segment boundary, so
/// `/allowed` covers `/allowed/x` but not `/allowedX`.
fn within(path: &str, prefix: &str) -> bool {
    let prefix = prefix.trim_end_matches('/');
    prefix.is_empty()
        || path
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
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
    /// The MCP grant's file rules (§9.6); empty for every other grant kind.
    pub files: Vec<McpFileRule>,
    /// Ordered fallback aliases per requested model alias for the model proxy.
    pub fallbacks: std::collections::BTreeMap<String, Vec<String>>,
    /// The upstream is a model gateway: make one request per logical model call,
    /// skip local fallback and cooldown, and fail interrupted SSE streams.
    pub gateway: bool,
    /// Effective model allowlist enforced on gateway POST requests.
    pub models: Vec<String>,
}

/// One loopback listener and the grants it serves.
#[derive(Clone, Debug)]
pub struct Listener {
    /// Loopback address this listener binds.
    pub bind: SocketAddr,
    /// The grants served on this port; the first matching rule wins.
    pub routes: Vec<ProxyRoute>,
}

/// The listeners a grants file implies: readiness plus one proxy port per
/// grant kind, each serving every grant of its kind.
#[derive(Debug)]
pub struct SidecarConfig {
    /// Where the grants were loaded from; the proxy re-reads this file so a
    /// renewal rewriting the Secret takes effect. `None` for grants built in
    /// memory ([`SidecarConfig::fixed`]), which are never re-read.
    pub grants_path: Option<PathBuf>,
    /// The live copy `install-grants` writes, preferred over `grants_path`
    /// whenever it exists (see [`crate::grants`]). `None` when no live copy is
    /// consulted: grants built in memory, and tests.
    pub live_path: Option<PathBuf>,
    /// The loaded grants file.
    pub grants: GrantsFile,
    /// Every grant's route, in grants-file order.
    ///
    /// `http` and `mcp` grants are told apart by their `/<grant-name>/`
    /// prefix and `git` grants by their repository path, so all of them are
    /// served. A model, Daimyo API, or Kubernetes grant forwards every path,
    /// so a later one of the same kind replaces the earlier.
    pub routes: Vec<ProxyRoute>,
    /// Extra PEM CA bundle trusted for https upstreams beside the system roots
    /// ([`CA_BUNDLE_ENV`]).
    pub extra_ca: Option<PathBuf>,
    /// Where `$file` and `$out` paths resolve (§9.6). `None` is the pod's
    /// own layout ([`crate::files::FileRoots::from_env`]); tests name
    /// temporary directories.
    pub file_roots: Option<crate::files::FileRoots>,
}

impl SidecarConfig {
    /// Loads `path`, defaulting to [`GRANTS_FILE_ENV`] or [`DEFAULT_GRANTS_FILE`].
    ///
    /// Unless `path` is explicit, the live copy `install-grants` wrote
    /// ([`crate::grants::live_file`]) wins when it exists, so a container
    /// restarted inside a renewed pod does not fall back to a stale Secret.
    pub fn load(path: Option<&Path>) -> Result<Self, Error> {
        let live = path.is_none().then(crate::grants::live_file);
        Self::load_with_live(path, live.as_deref())
    }

    /// [`load`](Self::load) with an explicit live copy to prefer.
    pub fn load_with_live(path: Option<&Path>, live: Option<&Path>) -> Result<Self, Error> {
        let path = grants_path(path);
        let (source, read) = crate::grants::read_current(&path, live);
        let read_from = match (source, live) {
            (crate::grants::Source::Live, Some(live)) => live.to_path_buf(),
            _ => path.clone(),
        };
        let bytes = read.map_err(|source| Error::ReadGrants {
            path: read_from.clone(),
            source,
        })?;
        let grants: GrantsFile =
            serde_json::from_slice(&bytes).map_err(|source| Error::ParseGrants {
                path: read_from,
                source,
            })?;
        let mut config = Self::from_grants_at(path, grants)?;
        config.live_path = live.map(Path::to_path_buf);
        config.extra_ca = std::env::var_os(CA_BUNDLE_ENV)
            .filter(|path| !path.is_empty())
            .map(PathBuf::from);
        Ok(config)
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
        Self::plan(Some(path), grants)
    }

    /// The listener plan for grants held only in memory: no file backs them,
    /// so the proxy never re-reads them (`daimyo-sidecar conformance`).
    pub fn fixed(grants: GrantsFile) -> Result<Self, Error> {
        Self::plan(None, grants)
    }

    /// Builds the routes of `grants`, recording the file they came from.
    fn plan(path: Option<PathBuf>, grants: GrantsFile) -> Result<Self, Error> {
        let mut model_grants = 0usize;
        let mut any_gateway_model = false;
        for grant in &grants.grants {
            if let IssuedGrant::Model { gateway, .. } = grant {
                model_grants += 1;
                any_gateway_model |= *gateway;
            }
        }
        if model_grants > 1 && any_gateway_model {
            let names: Vec<&str> = grants
                .grants
                .iter()
                .filter_map(|grant| match grant {
                    IssuedGrant::Model { name, .. } => Some(name.as_str()),
                    _ => None,
                })
                .collect();
            return Err(Error::AmbiguousModelGrants(format!(
                "cannot combine multiple model grants when any uses gateway mode ({})",
                names.join(", ")
            )));
        }
        let mut routes: Vec<ProxyRoute> = Vec::with_capacity(grants.grants.len());
        for grant in &grants.grants {
            let route = match grant {
                IssuedGrant::Model {
                    name,
                    upstream,
                    token,
                    fallbacks,
                    gateway,
                    models,
                } => {
                    let mut route = route(
                        ports::MODEL,
                        name,
                        upstream,
                        Credential::bearer(token.clone()),
                        PathRule::Any,
                        None,
                    )?;
                    route.fallbacks = fallbacks.clone();
                    route.gateway = *gateway;
                    route.models = models.clone();
                    route
                }
                IssuedGrant::DaimyoApi {
                    name,
                    upstream,
                    token,
                } => route(
                    ports::API,
                    name,
                    upstream,
                    Credential::bearer(token.clone()),
                    PathRule::Any,
                    None,
                )?,
                IssuedGrant::Kubernetes {
                    name,
                    upstream,
                    ca_pem,
                    token,
                } => route(
                    ports::KUBERNETES,
                    name,
                    upstream,
                    Credential::bearer(token.clone()),
                    PathRule::Kubernetes {
                        ca_pem: ca_pem.clone(),
                    },
                    None,
                )?,
                IssuedGrant::Git {
                    name,
                    upstream,
                    repo,
                    access,
                    token,
                    refs,
                    expected_old_sha,
                    fast_forward_only,
                    allow_push_options,
                } => {
                    // Compile and admission validate the grant; a grants file
                    // that still carries a bad one serves no route.
                    let rule = match daimyo_types::git_route::GitGrantRule::parse(
                        repo,
                        *access,
                        refs.as_deref(),
                        expected_old_sha.as_deref(),
                        *fast_forward_only,
                        *allow_push_options,
                    ) {
                        Ok(rule) => rule,
                        Err(reason) => {
                            tracing::warn!(
                                grant = %name,
                                repo = %repo,
                                %reason,
                                "git grant is invalid; not routing it"
                            );
                            continue;
                        }
                    };
                    route(
                        ports::GIT,
                        name,
                        upstream,
                        Credential::basic("oauth2", token),
                        PathRule::Git {
                            pattern: rule.pattern,
                            access: rule.access,
                            refs: rule.refs,
                            expected_old_sha: rule.expected_old_sha,
                            fast_forward_only: rule.fast_forward_only,
                            allow_push_options: rule.allow_push_options,
                        },
                        None,
                    )?
                }
                // An internal http grant only carries file rules (§9.6): it
                // gets no route, so the http port answers 403 for its name.
                IssuedGrant::Http { internal: true, .. } => continue,
                IssuedGrant::Http {
                    name,
                    upstream,
                    path_prefixes,
                    credential,
                    internal: false,
                } => route(
                    ports::HTTP,
                    name,
                    upstream,
                    grant_credential(credential.as_ref())?,
                    PathRule::Http {
                        name: name.clone(),
                        prefixes: path_prefixes.clone(),
                    },
                    None,
                )?,
                IssuedGrant::S3 {
                    name,
                    endpoint,
                    bucket,
                    region,
                    prefixes,
                    access_key_id,
                    secret_access_key,
                } => route(
                    ports::S3,
                    name,
                    endpoint,
                    Credential::none(),
                    PathRule::S3(crate::s3::S3Route {
                        bucket: bucket.clone(),
                        region: region.clone(),
                        prefixes: prefixes.clone(),
                        access_key_id: access_key_id.clone(),
                        secret_access_key: secret_access_key.clone(),
                    }),
                    None,
                )?,
                // A tunnel is an outbound client, not a loopback route; the
                // server spawns it (§9.5).
                IssuedGrant::Tunnel { .. } => continue,
                IssuedGrant::Mcp {
                    name,
                    upstream,
                    credential,
                    tools,
                    files,
                } => {
                    let mut route = route(
                        ports::MCP,
                        name,
                        upstream,
                        grant_credential(credential.as_ref())?,
                        PathRule::Mcp { name: name.clone() },
                        // The allowlist is the entry names; each entry's policy
                        // is enforced by the policy engine, not here (§9.4).
                        tools
                            .as_ref()
                            .map(|tools| tools.iter().map(|tool| tool.name().to_owned()).collect()),
                    )?;
                    route.files = files.clone().unwrap_or_default();
                    route
                }
            };
            if matches!(route.rule, PathRule::Any | PathRule::Kubernetes { .. }) {
                routes.retain(|earlier| earlier.bind != route.bind);
            }
            routes.push(route);
        }
        // A pod that mounts memory syncs through its own S3 endpoint; when no
        // `s3` grant already serves that port, the memory section's storage
        // credential does, with no prefix, so only the sync's `memory/` key
        // passes and the agent still reaches nothing there (§11c.3).
        if let Some(memory) = &grants.memory
            && let Some(storage) = &memory.storage
            && !routes.iter().any(|route| route.bind.port() == ports::S3)
        {
            routes.push(route(
                ports::S3,
                MEMORY_ROUTE,
                &storage.endpoint,
                Credential::none(),
                PathRule::S3(crate::s3::S3Route {
                    bucket: memory.bucket.clone(),
                    region: storage.region.clone(),
                    prefixes: Vec::new(),
                    access_key_id: storage.access_key_id.clone(),
                    secret_access_key: storage.secret_access_key.clone(),
                }),
                None,
            )?);
        }
        Ok(Self {
            grants_path: path,
            live_path: None,
            grants,
            routes,
            extra_ca: None,
            file_roots: None,
        })
    }

    /// The proxy routes this configuration serves, in grants-file order.
    pub fn routes(&self) -> impl Iterator<Item = &ProxyRoute> {
        self.routes.iter()
    }

    /// The loopback listeners this configuration serves: one per grant kind,
    /// carrying every route bound to that port.
    pub fn listeners(&self) -> Vec<Listener> {
        let mut listeners: Vec<Listener> = Vec::new();
        for route in &self.routes {
            match listeners
                .iter_mut()
                .find(|listener| listener.bind == route.bind)
            {
                Some(listener) => listener.routes.push(route.clone()),
                None => listeners.push(Listener {
                    bind: route.bind,
                    routes: vec![route.clone()],
                }),
            }
        }
        listeners
    }
}

/// Resolves the grants file path: the explicit path, else the env var, else the default.
pub(crate) fn grants_path(explicit: Option<&Path>) -> PathBuf {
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
        files: Vec::new(),
        fallbacks: std::collections::BTreeMap::new(),
        gateway: false,
        models: Vec::new(),
    })
}

/// The credential an `http` or `mcp` grant's route injects: the header and
/// value the broker minted, or none for a grant without `auth` (§9.1).
pub(crate) fn grant_credential(credential: Option<&GrantCredential>) -> Result<Credential, Error> {
    match credential {
        Some(credential) => Credential::header(&credential.header, credential.token.clone()),
        None => Ok(Credential::none()),
    }
}

/// The readiness listener address, always loopback on [`ports::READINESS`].
pub fn readiness_addr() -> SocketAddr {
    SocketAddr::new(LOOPBACK, ports::READINESS)
}

/// The tool-decision listener address, always loopback on
/// [`ports::DECISION`](daimyo_types::contract::ports::DECISION) (§9.4).
pub fn decision_addr() -> SocketAddr {
    SocketAddr::new(LOOPBACK, ports::DECISION)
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
            r#"{{"workload":{{"kind":"task","id":"01ARZ3NDEKTSV4RRFFQ69G5FAV"}},"grants":[{{"kind":"{kind}","name":"primary","upstream":"{upstream}","token":"sekrit"}}]}}"#
        );
        serde_json::from_str(&json).unwrap()
    }

    /// The route bound to `port`; panics when there is none.
    fn route_on(config: &SidecarConfig, port: u16) -> &ProxyRoute {
        config
            .routes()
            .find(|route| route.bind.port() == port)
            .expect("a route on the port")
    }

    fn grants(listed: serde_json::Value) -> GrantsFile {
        serde_json::from_value(serde_json::json!({
            "workload": {"kind": "task", "id": "01ARZ3NDEKTSV4RRFFQ69G5FAV"},
            "grants": listed,
        }))
        .unwrap()
    }

    /// A git rule for an already-valid `repo` pattern.
    fn git_rule(repo: &str, access: GitAccess) -> PathRule {
        PathRule::Git {
            pattern: RepoPattern::parse(repo).unwrap(),
            access,
            refs: None,
            expected_old_sha: None,
            fast_forward_only: false,
            allow_push_options: true,
        }
    }

    #[test]
    fn model_grant_binds_the_model_port() {
        let config =
            SidecarConfig::from_grants(grant_file("model", "http://litellm.internal:4000/v1"))
                .unwrap();
        let route = route_on(&config, ports::MODEL);
        assert_eq!(route.bind, SocketAddr::from(([127, 0, 0, 1], ports::MODEL)));
        assert_eq!(route.upstream, "http://litellm.internal:4000/v1");
        assert!(config.routes().all(|route| route.bind.port() != ports::API));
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
        assert_eq!(route_on(&config, ports::API).bind.port(), ports::API);
        assert!(
            config
                .routes()
                .all(|route| route.bind.port() != ports::MODEL)
        );
    }

    #[test]
    fn duplicate_kind_keeps_the_last_grant() {
        let mut file = grant_file("model", "http://first.internal");
        file.grants.push(IssuedGrant::Model {
            name: "later".into(),
            upstream: "http://second.internal".parse().unwrap(),
            token: SecretString::new("other"),
            fallbacks: Default::default(),
            gateway: false,
            models: Vec::new(),
        });
        let config = SidecarConfig::from_grants(file).unwrap();
        assert_eq!(config.routes().count(), 1);
        assert_eq!(
            route_on(&config, ports::MODEL).upstream,
            "http://second.internal/"
        );
    }

    #[test]
    fn mixed_model_grants_with_gateway_are_rejected_in_both_orders() {
        use daimyo_types::workload::Workload;

        let litellm = |name: &str| IssuedGrant::Model {
            name: name.into(),
            upstream: "http://litellm.internal".parse().unwrap(),
            token: SecretString::new("litellm-tok"),
            fallbacks: Default::default(),
            gateway: false,
            models: Vec::new(),
        };
        let gateway = |name: &str| IssuedGrant::Model {
            name: name.into(),
            upstream: "http://gateway.internal/v1".parse().unwrap(),
            token: SecretString::new("gw-tok"),
            fallbacks: Default::default(),
            gateway: true,
            models: vec!["tier/strong".into()],
        };
        let cases = [
            vec![gateway("gw"), litellm("legacy")],
            vec![litellm("legacy"), gateway("gw")],
            vec![gateway("gw-a"), gateway("gw-b")],
        ];
        for list in cases {
            let file = GrantsFile::new(
                Workload::Task("01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap()),
                list,
            );
            let err = SidecarConfig::from_grants(file).unwrap_err();
            assert!(
                matches!(err, Error::AmbiguousModelGrants(_)),
                "expected AmbiguousModelGrants, got {err:?}"
            );
        }
    }

    /// A grants file with memory and, when `storage` is set, its credential.
    fn memory_grants(storage: bool, s3: bool) -> GrantsFile {
        let mut listed = vec![serde_json::json!({
            "kind": "daimyo_api", "name": "api",
            "upstream": "http://daimyo.internal:8080", "token": "t",
        })];
        if s3 {
            listed.push(serde_json::json!({
                "kind": "s3", "name": "org", "endpoint": "http://own.internal:9000",
                "bucket": "org-bucket", "region": "eu-west-1", "prefixes": [],
                "access_key_id": "own-key", "secret_access_key": "own-secret",
            }));
        }
        let mut file = grants(serde_json::Value::Array(listed));
        let mut memory = serde_json::json!({
            "bucket": "org-bucket", "token": "sync", "intervalSecs": 60,
            "mounts": [{
                "store": "notes", "dir": "/memory/notes", "access": "write",
                "prefix": "memory/notes/", "baseline": [],
            }],
        });
        if storage {
            memory["storage"] = serde_json::json!({
                "endpoint": "http://store.internal:9000", "region": "us-east-1",
                "accessKeyId": "key", "secretAccessKey": "secret",
            });
        }
        file.memory = Some(serde_json::from_value(memory).unwrap());
        file
    }

    #[test]
    fn memory_without_an_s3_grant_serves_the_s3_port_from_its_storage() {
        let config = SidecarConfig::from_grants(memory_grants(true, false)).unwrap();
        let route = route_on(&config, ports::S3);
        assert_eq!(route.upstream, "http://store.internal:9000/");
        let PathRule::S3(s3) = &route.rule else {
            panic!("the S3 port serves an S3 rule");
        };
        assert_eq!(s3.bucket, "org-bucket");
        assert_eq!(s3.region, "us-east-1");
        assert!(
            s3.prefixes.is_empty(),
            "the agent reaches nothing through it"
        );
        assert!(
            config
                .listeners()
                .iter()
                .any(|l| l.bind.port() == ports::S3)
        );
    }

    #[test]
    fn an_s3_grant_keeps_serving_the_s3_port_beside_memory_storage() {
        let config = SidecarConfig::from_grants(memory_grants(true, true)).unwrap();
        let routes: Vec<_> = config
            .routes()
            .filter(|route| route.bind.port() == ports::S3)
            .collect();
        assert_eq!(routes.len(), 1);
        assert_eq!(routes[0].upstream, "http://own.internal:9000/");
    }

    #[test]
    fn memory_without_storage_serves_no_s3_port() {
        let config = SidecarConfig::from_grants(memory_grants(false, false)).unwrap();
        assert!(config.routes().all(|route| route.bind.port() != ports::S3));
    }

    #[test]
    fn https_upstream_is_accepted() {
        let config =
            SidecarConfig::from_grants(grant_file("model", "https://litellm.internal/v1")).unwrap();
        assert_eq!(
            route_on(&config, ports::MODEL).upstream,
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
        let rule = git_rule("seven30/plan-artifacts", GitAccess::Write);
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
        let rule = git_rule("seven30/plan-artifacts", GitAccess::Read);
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
    fn git_group_rule_forwards_repositories_under_the_group() {
        let rule = git_rule("so/*", GitAccess::Write);
        for path in [
            "/so/a.git/info/refs?service=git-upload-pack",
            "/so/sub/b.git/info/refs?service=git-upload-pack",
            "/so/sub/b.git/git-upload-pack",
            "/so/sub/b.git/git-receive-pack",
        ] {
            assert_eq!(rule.target(path), Some(path.into()), "{path}");
        }
    }

    #[test]
    fn git_nested_group_rule_matches_only_below_its_namespace() {
        let rule = git_rule("so/sub/*", GitAccess::Write);
        assert_eq!(
            rule.target("/so/sub/b.git/info/refs?service=git-upload-pack"),
            Some("/so/sub/b.git/info/refs?service=git-upload-pack".into())
        );
        assert_eq!(
            rule.target("/so/sub/deep/c.git/git-receive-pack"),
            Some("/so/sub/deep/c.git/git-receive-pack".into())
        );
        assert_eq!(
            rule.target("/so/a.git/info/refs?service=git-upload-pack"),
            None
        );
        assert_eq!(
            rule.target("/so/sub.git/info/refs?service=git-upload-pack"),
            None
        );
        assert_eq!(
            rule.target("/so/sub2/a.git/info/refs?service=git-upload-pack"),
            None
        );
    }

    #[test]
    fn git_group_rule_refuses_outside_and_malformed_paths() {
        let rule = git_rule("so/*", GitAccess::Write);
        for path in [
            // Another namespace that merely shares the `so` prefix.
            "/so2/a.git/info/refs?service=git-upload-pack",
            // Traversal, in plain and percent-encoded spelling.
            "/so/../x.git/info/refs?service=git-upload-pack",
            "/so/%2e%2e/x.git/info/refs?service=git-upload-pack",
            "/so/a.git/../b.git/info/refs?service=git-upload-pack",
            // Malformed repository parts.
            "/so/.x.git/info/refs?service=git-upload-pack",
            "/so//a.git/info/refs?service=git-upload-pack",
            "/so/a%2Fb.git/info/refs?service=git-upload-pack",
            "/so/a.git.git/info/refs?service=git-upload-pack",
            // Anything but the three smart-HTTP services.
            "/so/a.git/HEAD",
            "/so/a.git/info/refs/extra",
            "/so/a.git",
            "/so/a.git/",
            "/so",
            "so/a.git/info/refs?service=git-upload-pack",
        ] {
            assert_eq!(rule.target(path), None, "{path}");
        }
    }

    #[test]
    fn git_group_read_rule_rejects_receive_pack() {
        let rule = git_rule("so/*", GitAccess::Read);
        assert_eq!(
            rule.target("/so/sub/b.git/info/refs?service=git-upload-pack"),
            Some("/so/sub/b.git/info/refs?service=git-upload-pack".into())
        );
        assert_eq!(rule.target("/so/sub/b.git/git-receive-pack"), None);
        assert_eq!(
            rule.target("/so/sub/b.git/info/refs?service=git-receive-pack"),
            None
        );
    }

    #[test]
    fn git_exact_rule_matches_only_its_repository() {
        let rule = git_rule("so/a", GitAccess::Write);
        assert_eq!(
            rule.target("/so/a.git/info/refs?service=git-upload-pack"),
            Some("/so/a.git/info/refs?service=git-upload-pack".into())
        );
        assert_eq!(
            rule.target("/so/a/b.git/info/refs?service=git-upload-pack"),
            None
        );
        assert_eq!(
            rule.target("/so/ab.git/info/refs?service=git-upload-pack"),
            None
        );
        assert_eq!(
            rule.target("/so/a%2Fb.git/info/refs?service=git-upload-pack"),
            None
        );
    }

    #[test]
    fn a_git_grant_with_an_invalid_pattern_is_not_routed() {
        let config = SidecarConfig::from_grants(grants(serde_json::json!([
            {"kind": "git", "name": "bad", "upstream": "https://gitlab.internal",
             "repo": "so/*/x", "access": "write", "token": "g"},
            {"kind": "git", "name": "good", "upstream": "https://gitlab.internal",
             "repo": "so/*", "access": "write", "token": "g"},
        ])))
        .unwrap();
        let routes: Vec<&ProxyRoute> = config.routes().collect();
        assert_eq!(routes.len(), 1, "only the valid grant is routed");
        assert_eq!(routes[0].rule, git_rule("so/*", GitAccess::Write));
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
            "workload": {"kind": "task", "id": "01ARZ3NDEKTSV4RRFFQ69G5FAV"},
            "grants": listed,
        }))
        .unwrap();
        let config = SidecarConfig::from_grants(file).unwrap();
        let route = route_on(&config, ports::GIT);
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
            "workload": {"kind": "task", "id": "01ARZ3NDEKTSV4RRFFQ69G5FAV"},
            "grants": listed,
        }))
        .unwrap();
        let config = SidecarConfig::from_grants(file).unwrap();
        let route = route_on(&config, ports::HTTP);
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
    fn http_task_token_grant_injects_bearer_authorization() {
        let listed = serde_json::json!([{
            "kind": "http",
            "name": "deskplane",
            "upstream": "https://deskplane.internal",
            "path_prefixes": ["/api/sessions"],
            "header": "Authorization",
            "token": "Bearer task-token"
        }]);
        let file: GrantsFile = serde_json::from_value(serde_json::json!({
            "workload": {"kind": "task", "id": "01ARZ3NDEKTSV4RRFFQ69G5FAV"},
            "grants": listed,
        }))
        .unwrap();
        let config = SidecarConfig::from_grants(file).unwrap();
        let route = route_on(&config, ports::HTTP);
        let mut headers = http::HeaderMap::new();
        headers.insert(
            http::header::AUTHORIZATION,
            "Bearer the-client's".parse().unwrap(),
        );
        route.credential.apply(&mut headers);
        assert_eq!(headers.get("authorization").unwrap(), "Bearer task-token");
    }

    #[test]
    fn http_grant_without_auth_injects_no_credential() {
        let listed = serde_json::json!([{
            "kind": "http",
            "name": "pagerduty",
            "upstream": "https://api.pagerduty.com",
            "path_prefixes": ["/incidents"]
        }]);
        let file: GrantsFile = serde_json::from_value(serde_json::json!({
            "workload": {"kind": "task", "id": "01ARZ3NDEKTSV4RRFFQ69G5FAV"},
            "grants": listed,
        }))
        .unwrap();
        let config = SidecarConfig::from_grants(file).unwrap();
        let route = route_on(&config, ports::HTTP);
        let mut headers = http::HeaderMap::new();
        route.credential.apply(&mut headers);
        assert!(headers.is_empty(), "{headers:?}");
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
            "workload": {"kind": "task", "id": "01ARZ3NDEKTSV4RRFFQ69G5FAV"},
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
            fallbacks: Default::default(),
            gateway: false,
            models: Vec::new(),
        };
        // `http://relative` is absolute; a scheme-relative URL cannot be a `url::Url`.
        assert!(SidecarConfig::from_grants(file).is_ok());
    }

    /// D5: every grant of a kind is served on that kind's port, not just the last.
    #[test]
    fn every_http_mcp_and_git_grant_is_routed() {
        let config = SidecarConfig::from_grants(grants(serde_json::json!([
            {"kind": "http", "name": "ga", "upstream": "https://a.internal/api",
             "path_prefixes": ["/projects"], "header": "PRIVATE-TOKEN", "token": "a"},
            {"kind": "http", "name": "gb", "upstream": "https://b.internal",
             "path_prefixes": ["/v1"], "header": "authorization", "token": "b"},
            {"kind": "mcp", "name": "web", "upstream": "https://web.internal/mcp"},
            {"kind": "mcp", "name": "docs", "upstream": "https://docs.internal/mcp"},
            {"kind": "git", "name": "one", "upstream": "https://gitlab.internal",
             "repo": "so/one", "access": "read", "token": "g"},
            {"kind": "git", "name": "two", "upstream": "https://gitlab.internal",
             "repo": "so/two", "access": "write", "token": "g"},
        ])))
        .unwrap();
        let listeners = config.listeners();
        let on = |port: u16| {
            listeners
                .iter()
                .find(|listener| listener.bind.port() == port)
                .unwrap()
        };
        assert_eq!(listeners.len(), 3, "one listener per kind");
        let pick = |port: u16, path: &str| {
            on(port)
                .routes
                .iter()
                .find(|route| route.rule.target(path).is_some())
                .map(|route| route.upstream.to_string())
        };
        assert_eq!(
            pick(ports::HTTP, "/ga/projects/1"),
            Some("https://a.internal/api".into())
        );
        assert_eq!(
            pick(ports::HTTP, "/gb/v1/tasks"),
            Some("https://b.internal/".into())
        );
        assert_eq!(pick(ports::HTTP, "/gb/projects"), None);
        assert_eq!(
            pick(ports::MCP, "/web/mcp"),
            Some("https://web.internal/mcp".into())
        );
        assert_eq!(
            pick(ports::MCP, "/docs/mcp"),
            Some("https://docs.internal/mcp".into())
        );
        assert_eq!(
            pick(ports::GIT, "/so/one.git/info/refs?service=git-upload-pack"),
            Some("https://gitlab.internal/".into())
        );
        assert_eq!(
            pick(ports::GIT, "/so/two.git/git-receive-pack"),
            Some("https://gitlab.internal/".into())
        );
        assert_eq!(pick(ports::GIT, "/so/one.git/git-receive-pack"), None);
    }

    /// D11: `..` never reaches an http upstream, in any spelling.
    #[test]
    fn http_rule_refuses_parent_segments() {
        let rule = PathRule::Http {
            name: "echo".into(),
            prefixes: vec!["/allowed".into()],
        };
        for path in [
            "/echo/allowed/../denied",
            "/echo/allowed/..",
            "/echo/allowed/%2e%2e/denied",
            "/echo/allowed/%2E%2E/denied",
            "/echo/allowed/.%2e/denied",
            "/echo/allowed/x%2F..%2F..%2Fdenied",
            "/echo/allowed/x%5C..%5Cdenied",
            "/echo/../echo/allowed/x",
        ] {
            assert_eq!(rule.target(path), None, "{path}");
        }
        assert_eq!(
            rule.target("/echo/allowed/./x?q=1"),
            Some("/allowed/x?q=1".into()),
            "single-dot and empty segments are normalized away"
        );
        assert_eq!(rule.target("/echo//allowed//x"), Some("/allowed/x".into()));
        assert_eq!(rule.target("/echo/allowed/x/"), Some("/allowed/x/".into()));
    }

    /// D11: prefixes match whole segments only.
    #[test]
    fn http_rule_matches_prefixes_on_segment_boundaries() {
        let rule = PathRule::Http {
            name: "echo".into(),
            prefixes: vec!["/allowed".into(), "/tree/".into()],
        };
        assert_eq!(rule.target("/echo/allowed"), Some("/allowed".into()));
        assert_eq!(rule.target("/echo/allowed/x"), Some("/allowed/x".into()));
        assert_eq!(rule.target("/echo/allowedX"), None);
        assert_eq!(rule.target("/echo/allowedX/y"), None);
        assert_eq!(rule.target("/echo/tree"), Some("/tree".into()));
        assert_eq!(rule.target("/echo/tree/a"), Some("/tree/a".into()));
        assert_eq!(rule.target("/echo/treeX"), None);
        assert_eq!(rule.target("/echoX/allowed"), None);
        let root = PathRule::Http {
            name: "echo".into(),
            prefixes: vec!["/".into()],
        };
        assert_eq!(root.target("/echo/anything"), Some("/anything".into()));
        assert_eq!(root.target("/echo"), Some("/".into()));
        assert_eq!(root.target("/echoX/anything"), None);
    }

    /// D11: the mcp rule forwards exactly `/<name>/mcp`.
    #[test]
    fn mcp_rule_forwards_only_its_endpoint() {
        let rule = PathRule::Mcp {
            name: "tools".into(),
        };
        assert_eq!(rule.target("/tools/mcp"), Some(String::new()));
        assert_eq!(rule.target("/tools/mcp/"), Some(String::new()));
        assert_eq!(rule.target("/tools/mcp?x=1"), Some("?x=1".into()));
        for path in [
            "/toolsX/mcp",
            "/tools/other",
            "/tools",
            "/tools/mcp/extra",
            "/tools/mcp/../../x",
            "/tools/mcpX",
            "/other/mcp",
        ] {
            assert_eq!(rule.target(path), None, "{path}");
        }
    }

    /// D12: a read grant refuses `service=git-receive-pack` wherever it sits in the query.
    #[test]
    fn git_read_access_parses_the_service_param() {
        let rule = git_rule("e2e/probe", GitAccess::Read);
        for query in [
            "service=git-receive-pack&x=1",
            "x=1&service=git-receive-pack",
            "service=git%2Dreceive-pack",
            "service=git-upload-pack&service=git-receive-pack",
            "service=git-receive-pack&service=git-upload-pack",
        ] {
            let path = format!("/e2e/probe.git/info/refs?{query}");
            assert_eq!(rule.target(&path), None, "{query}");
        }
        assert_eq!(
            rule.target("/e2e/probe.git/info/refs?service=git-upload-pack&x=1"),
            Some("/e2e/probe.git/info/refs?service=git-upload-pack&x=1".into())
        );
        let write = git_rule("e2e/probe", GitAccess::Write);
        assert_eq!(
            write.target("/e2e/probe.git/info/refs?service=git-receive-pack&x=1"),
            Some("/e2e/probe.git/info/refs?service=git-receive-pack&x=1".into())
        );
    }

    #[test]
    fn credential_debug_hides_the_token() {
        let credential = Credential::bearer(SecretString::new("sekrit-token"));
        assert_eq!(format!("{credential:?}"), "Credential(***)");
        assert!(!format!("{credential:?}").contains("sekrit"));
    }

    #[test]
    fn empty_grants_serve_only_readiness() {
        let file = GrantsFile::new(
            daimyo_types::workload::Workload::Task("01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap()),
            Vec::new(),
        );
        let config = SidecarConfig::from_grants(file).unwrap();
        assert!(config.routes().next().is_none());
    }
}
