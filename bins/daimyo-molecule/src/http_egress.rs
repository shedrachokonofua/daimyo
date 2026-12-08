//! Dynamic `GrantsCell`-backed HTTP egress for molecule commands (`js`, `bun`,
//! `node`, `tool`).
//!
//! No hostname or upstream is hardcoded here. Every allowed route and direct
//! host is derived live from the run's current [`GrantsCell`] on each
//! outgoing request, so grant renewals and policy changes take effect on the
//! next `fetch()` call:
//!
//! - `IssuedGrant::Http { internal: true, .. }` is **never** exposed to guest
//!   commands (it is reserved for host-side `$file`/`$out` brokering).
//! - `IssuedGrant::Http { internal: false, credential: Some(..), .. }` gets a
//!   virtual proxy route (`http://<slug>.daimyo.internal`) advertised via
//!   `DAIMYO_HTTP_<NAME>_URL` that strips guest auth headers and injects the
//!   grant credential on the host.
//! - `IssuedGrant::Http { internal: false, credential: None, .. }` gets both
//!   its virtual proxy route AND a direct host rule (`https://<host>`) so
//!   unmodified scripts talking to public APIs (e.g. Polymarket, YouTube) work
//!   when and only when those grants are declared on the agent, protected by
//!   `molecule-host`'s SSRF/DNS-rebinding private-IP guard.

//! - `IssuedGrant::S3 { .. }` gets a virtual S3 proxy route at
//!   `http://s3.daimyo.internal` (plus virtual-hosted `http://<bucket>.s3.daimyo.internal`)
//!   advertised via `AWS_ENDPOINT_URL`, `AWS_REGION`, and dummy keys that strips
//!   guest auth, enforces bucket/prefix/read-write/`memory/` rules, and re-signs
//!   requests with SigV4 (`UNSIGNED-PAYLOAD`) on the host.

use std::sync::{Arc, RwLock};

use daimyo_types::grants::{GrantsFile, IssuedGrant};
use molecule_host::http::{
    DirectHostRule, HttpEgressPolicy, HttpError, HttpHandler, HttpRequest, HttpResponse, RouteRule,
};

use crate::grants::GrantsCell;
use crate::s3::{build_s3_http_client, handle_http_request, has_s3_grants, is_s3_virtual_host};

/// Suffix of virtual hostnames served by [`GrantHttpHandler`].
pub const VIRTUAL_SUFFIX: &str = ".daimyo.internal";

/// RFC-1123 DNS-safe virtual authority for HTTP grant `name`.
pub fn virtual_authority(name: &str) -> String {
    let mut slug = String::with_capacity(name.len());
    let mut prev_dash = false;
    for ch in name.chars() {
        let lower = ch.to_ascii_lowercase();
        if lower.is_ascii_alphanumeric() {
            slug.push(lower);
            prev_dash = false;
        } else if !prev_dash && !slug.is_empty() {
            slug.push('-');
            prev_dash = true;
        }
    }
    let slug = slug.trim_end_matches('-');
    let slug = if slug.is_empty() { "grant" } else { slug };
    format!("{slug}{VIRTUAL_SUFFIX}")
}

/// Environment variables (`DAIMYO_HTTP_<NAME>_URL`) advertising every
/// non-internal `http` grant as its virtual proxy base URL.
pub fn http_grant_env(grants: &GrantsFile) -> Vec<(String, String)> {
    grants
        .grants
        .iter()
        .filter_map(|grant| match grant {
            IssuedGrant::Http {
                name,
                internal: false,
                ..
            } => Some((
                format!("DAIMYO_HTTP_{}_URL", name.to_uppercase().replace('-', "_")),
                format!("http://{}", virtual_authority(name)),
            )),
            _ => None,
        })
        .collect()
}

/// Compiles `grants` into a declarative [`HttpEgressPolicy`].
///
/// An empty grants file produces an empty policy that denies all outgoing HTTP.
pub fn policy_for(grants: &GrantsFile) -> HttpEgressPolicy {
    let mut policy = HttpEgressPolicy::new();
    for grant in &grants.grants {
        let IssuedGrant::Http {
            name,
            upstream,
            path_prefixes,
            credential,
            internal,
        } = grant
        else {
            continue;
        };
        if *internal {
            continue;
        }
        let inject_headers = credential
            .as_ref()
            .map(|cred| vec![(cred.header.clone(), cred.token.expose().to_owned())])
            .unwrap_or_default();
        policy = policy.with_route(RouteRule {
            virtual_authority: virtual_authority(name),
            virtual_path_prefix: None,
            upstream_base: upstream.as_str().trim_end_matches('/').to_owned(),
            allowed_methods: Vec::new(),
            allowed_path_prefixes: path_prefixes.clone(),
            inject_headers,
            strip_guest_auth: credential.is_some(),
            // Grant upstreams may be cluster-internal Kubernetes Services
            // (e.g. `http://snapotter.snapotter.svc:8080`). Redirects still
            // re-validate against the policy.
            allow_private_ip: true,
        });
        // Unauthenticated grants also permit direct requests to the granted
        // host so scripts with public API URLs run unmodified under strict
        // SSRF / private-IP protection.
        if credential.is_none()
            && let Some(host) = upstream.host_str()
        {
            policy = policy.with_direct_host(DirectHostRule {
                host: host.to_owned(),
                port: upstream.port(),
                allow_http: upstream.scheme() == "http",
                allowed_methods: Vec::new(),
                allowed_path_prefixes: path_prefixes.clone(),
                allow_private_ip: false,
            });
        }
    }
    policy
}

/// Live [`HttpHandler`] backed by a run's [`GrantsCell`], caching the compiled
/// [`HttpEgressPolicy`] per grants generation so steady-state `fetch()` calls
/// skip recompiling rules while still picking up live grant rotations immediately.
pub struct GrantHttpHandler {
    grants: Arc<GrantsCell>,
    s3_client: reqwest::Client,
    cached_policy: RwLock<(u64, Arc<HttpEgressPolicy>)>,
}

impl GrantHttpHandler {
    /// Creates a handler reading allowed HTTP and S3 egress dynamically from `grants`.
    pub fn new(grants: Arc<GrantsCell>) -> Self {
        let initial = grants.current();
        let policy = Arc::new(policy_for(&initial.file));
        Self {
            grants,
            s3_client: build_s3_http_client(),
            cached_policy: RwLock::new((initial.generation, policy)),
        }
    }

    fn policy_for_current(&self, current: &crate::grants::Current) -> Arc<HttpEgressPolicy> {
        {
            let guard = self
                .cached_policy
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.0 == current.generation {
                return Arc::clone(&guard.1);
            }
        }
        let compiled = Arc::new(policy_for(&current.file));
        let mut guard = self
            .cached_policy
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.0 == current.generation {
            return Arc::clone(&guard.1);
        }
        *guard = (current.generation, Arc::clone(&compiled));
        compiled
    }
}

#[async_trait::async_trait]
impl HttpHandler for GrantHttpHandler {
    async fn send(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let current = self.grants.current();
        if has_s3_grants(&current.file)
            && url::Url::parse(&request.uri)
                .ok()
                .and_then(|url| url.host_str().map(is_s3_virtual_host))
                .unwrap_or(false)
        {
            return handle_http_request(&self.s3_client, &current.file, request).await;
        }
        let policy = self.policy_for_current(&current);
        policy.send(request).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use daimyo_types::grants::{GrantCredential, SecretString};
    use daimyo_types::ids::SessionId;
    use daimyo_types::workload::Workload;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn collect_body(body: molecule_host::http::HttpResponseBody) -> Vec<u8> {
        use futures::StreamExt;
        match body {
            molecule_host::http::HttpResponseBody::Bytes(b) => b.to_vec(),
            molecule_host::http::HttpResponseBody::Stream(mut stream) => {
                let mut out = Vec::new();
                while let Some(chunk) = stream.next().await {
                    out.extend_from_slice(&chunk.unwrap());
                }
                out
            }
        }
    }

    fn grants_file(grants: Vec<IssuedGrant>) -> GrantsFile {
        let session = SessionId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap();
        GrantsFile::new(Workload::Session(session), grants)
    }

    #[test]
    fn internal_grants_are_hidden_and_unauthenticated_grants_allow_direct_hosts() {
        let file = grants_file(vec![
            IssuedGrant::Http {
                name: "snapotter".to_owned(),
                upstream: "http://snapotter.svc:8080".parse().unwrap(),
                path_prefixes: vec!["/api/v1/".to_owned()],
                credential: Some(GrantCredential {
                    header: "x-api-key".to_owned(),
                    token: SecretString::new("secret-1"),
                }),
                internal: false,
            },
            IssuedGrant::Http {
                name: "nextcloud_files".to_owned(),
                upstream: "http://nextcloud.svc".parse().unwrap(),
                path_prefixes: vec!["/remote.php/dav/".to_owned()],
                credential: Some(GrantCredential {
                    header: "authorization".to_owned(),
                    token: SecretString::new("Basic xyz"),
                }),
                internal: true,
            },
            IssuedGrant::Http {
                name: "polymarket_gamma".to_owned(),
                upstream: "https://gamma-api.polymarket.com".parse().unwrap(),
                path_prefixes: vec!["/".to_owned()],
                credential: None,
                internal: false,
            },
        ]);

        let env = http_grant_env(&file);
        assert_eq!(
            env,
            vec![
                (
                    "DAIMYO_HTTP_SNAPOTTER_URL".to_owned(),
                    "http://snapotter.daimyo.internal".to_owned()
                ),
                (
                    "DAIMYO_HTTP_POLYMARKET_GAMMA_URL".to_owned(),
                    "http://polymarket-gamma.daimyo.internal".to_owned()
                ),
            ]
        );

        let policy = policy_for(&file);
        assert_eq!(policy.routes.len(), 2);
        assert_eq!(
            policy.routes[0].virtual_authority,
            "snapotter.daimyo.internal"
        );
        assert!(policy.routes[0].strip_guest_auth);
        assert_eq!(
            policy.routes[1].virtual_authority,
            "polymarket-gamma.daimyo.internal"
        );
        assert!(!policy.routes[1].strip_guest_auth);
        assert_eq!(policy.direct_hosts.len(), 1);
        assert_eq!(policy.direct_hosts[0].host, "gamma-api.polymarket.com");
        assert!(!policy.direct_hosts[0].allow_http);
        assert!(!policy.direct_hosts[0].allow_private_ip);
    }

    #[tokio::test]
    async fn handler_reflects_live_grant_rotation_and_blocks_internal_grants() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = vec![0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).into_owned();
                let auth = req
                    .lines()
                    .find(|l| l.to_ascii_lowercase().starts_with("authorization:"))
                    .unwrap_or("")
                    .to_owned();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    auth.len(),
                    auth
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });

        let make = |token: &str| {
            grants_file(vec![
                IssuedGrant::Http {
                    name: "api".to_owned(),
                    upstream: format!("http://{addr}").parse().unwrap(),
                    path_prefixes: vec!["/v1".to_owned()],
                    credential: Some(GrantCredential {
                        header: "authorization".to_owned(),
                        token: SecretString::new(token),
                    }),
                    internal: false,
                },
                IssuedGrant::Http {
                    name: "hidden".to_owned(),
                    upstream: format!("http://{addr}").parse().unwrap(),
                    path_prefixes: vec!["/".to_owned()],
                    credential: None,
                    internal: true,
                },
            ])
        };

        let cell = Arc::new(GrantsCell::new(make("Bearer first")));
        let handler = GrantHttpHandler::new(cell.clone());

        // Internal grant is denied even via virtual authority.
        let denied = handler
            .send(HttpRequest {
                method: "GET".to_owned(),
                uri: "http://hidden.daimyo.internal/secret".to_owned(),
                headers: Vec::new(),
                body: bytes::Bytes::new(),
                connect_timeout: None,
                first_byte_timeout: None,
                between_bytes_timeout: None,
            })
            .await;
        assert!(matches!(denied, Err(HttpError::Denied(_))), "{denied:?}");

        // First call injects "Bearer first" and strips guest auth.
        let r1 = handler
            .send(HttpRequest {
                method: "GET".to_owned(),
                uri: "http://api.daimyo.internal/v1/ping".to_owned(),
                headers: vec![("authorization".to_owned(), b"Bearer forged".to_vec())],
                body: bytes::Bytes::new(),
                connect_timeout: None,
                first_byte_timeout: None,
                between_bytes_timeout: None,
            })
            .await
            .unwrap();
        let b1 = collect_body(r1.body).await;
        assert!(String::from_utf8_lossy(&b1).contains("Bearer first"));

        // Rotate credential live and verify next call sees "Bearer second".
        let gen1 = cell.current();
        let p1 = handler.policy_for_current(&gen1);
        let p1_again = handler.policy_for_current(&gen1);
        assert!(
            Arc::ptr_eq(&p1, &p1_again),
            "policy should be cached within the same grants generation"
        );
        cell.replace(make("Bearer second"));
        let gen2 = cell.current();
        let p2 = handler.policy_for_current(&gen2);
        assert!(
            !Arc::ptr_eq(&p1, &p2),
            "replacing grants must invalidate cached HttpEgressPolicy"
        );
        let r2 = handler
            .send(HttpRequest {
                method: "GET".to_owned(),
                uri: "http://api.daimyo.internal/v1/ping".to_owned(),
                headers: Vec::new(),
                body: bytes::Bytes::new(),
                connect_timeout: None,
                first_byte_timeout: None,
                between_bytes_timeout: None,
            })
            .await
            .unwrap();
        let b2 = collect_body(r2.body).await;
        assert!(String::from_utf8_lossy(&b2).contains("Bearer second"));

        server.await.unwrap();
    }

    #[tokio::test]
    async fn handler_routes_s3_virtual_host_and_denies_without_s3_grant() {
        use axum::Router;
        use axum::routing::get;
        use daimyo_types::crd::{S3Access, S3Prefix};

        let app = Router::new().route(
            "/org-bucket/shared/doc.txt",
            get(|headers: axum::http::HeaderMap| async move {
                let auth = headers
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_owned();
                format!("ok:{auth}")
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });

        let cell = Arc::new(GrantsCell::new(grants_file(Vec::new())));
        let handler = GrantHttpHandler::new(cell.clone());

        // Without an S3 grant, http://s3.daimyo.internal is denied by HTTP policy.
        let denied = handler
            .send(HttpRequest {
                method: "GET".to_owned(),
                uri: "http://s3.daimyo.internal/org-bucket/shared/doc.txt".to_owned(),
                headers: Vec::new(),
                body: bytes::Bytes::new(),
                connect_timeout: None,
                first_byte_timeout: None,
                between_bytes_timeout: None,
            })
            .await;
        assert!(matches!(denied, Err(HttpError::Denied(_))), "{denied:?}");

        // Live grant update adds S3 grant -> next request succeeds and is SigV4-signed.
        cell.replace(grants_file(vec![IssuedGrant::S3 {
            name: "org-files".to_owned(),
            endpoint: format!("http://{addr}").parse().unwrap(),
            bucket: "org-bucket".to_owned(),
            region: "us-east-1".to_owned(),
            prefixes: vec![S3Prefix {
                prefix: "shared/".to_owned(),
                access: S3Access::Read,
            }],
            access_key_id: "AKIA_LIVE_KEY".to_owned(),
            secret_access_key: SecretString::new("SECRET_LIVE_KEY"),
        }]));

        let ok = handler
            .send(HttpRequest {
                method: "GET".to_owned(),
                uri: "http://s3.daimyo.internal/org-bucket/shared/doc.txt".to_owned(),
                headers: Vec::new(),
                body: bytes::Bytes::new(),
                connect_timeout: None,
                first_byte_timeout: None,
                between_bytes_timeout: None,
            })
            .await
            .unwrap();
        assert_eq!(ok.status, 200);
        let body = collect_body(ok.body).await;
        let text = String::from_utf8_lossy(&body);
        assert!(text.starts_with("ok:AWS4-HMAC-SHA256 "), "{text}");
        assert!(text.contains("AKIA_LIVE_KEY"), "{text}");

        // Outside prefix returns 403 S3 AccessDenied XML.
        let forbidden = handler
            .send(HttpRequest {
                method: "GET".to_owned(),
                uri: "http://s3.daimyo.internal/org-bucket/private/doc.txt".to_owned(),
                headers: Vec::new(),
                body: bytes::Bytes::new(),
                connect_timeout: None,
                first_byte_timeout: None,
                between_bytes_timeout: None,
            })
            .await
            .unwrap();
        assert_eq!(forbidden.status, 403);

        server.abort();
    }
}
