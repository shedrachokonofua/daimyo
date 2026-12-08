//! Virtual S3 HTTP egress proxy (`grants.s3`) for Molecule runs (§9.1, §11c.2).
//!
//! Mirrors `daimyo-sidecar`'s port `15007` S3 proxy in-process for WASM runs:
//! - Guest env advertises `AWS_ENDPOINT_URL=http://s3.daimyo.internal`,
//!   `AWS_REGION`, `DAIMYO_S3_BUCKET`, and dummy AWS keys (real credentials
//!   never enter the guest).
//! - [`GrantHttpHandler`](crate::http_egress::GrantHttpHandler) routes
//!   `http://s3.daimyo.internal` (path-style) and
//!   `http://<bucket>.s3.daimyo.internal` (virtual-hosted) here.
//! - Every request is authorized against the live [`GrantsFile`] via
//!   [`daimyo_sidecar::s3::authorize_agent_request`] (bucket, concrete prefix,
//!   read/write, `memory/` unconditionally refused) and re-signed with SigV4
//!   `UNSIGNED-PAYLOAD` via [`daimyo_sidecar::s3::sign_upstream_headers`].

use std::time::Duration;

use bytes::Bytes;
use daimyo_sidecar::s3::{
    ACCESS_DENIED_XML, MAX_OBJECT_BYTES, S3Route, authorize_agent_request, sign_upstream_headers,
};
use daimyo_types::contract::env;
use daimyo_types::crd::S3Access;
use daimyo_types::grants::{GrantsFile, IssuedGrant};
use futures::StreamExt;
use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};
use molecule_host::http::{HttpError, HttpRequest, HttpResponse, HttpResponseBody};

/// Virtual authority served by [`crate::http_egress::GrantHttpHandler`] for S3
/// grants (`AWS_ENDPOINT_URL=http://s3.daimyo.internal`).
pub const S3_VIRTUAL_HOST: &str = "s3.daimyo.internal";

/// Maximum buffered S3 upload size accepted from a Wasm guest (64 MiB).
/// Bounds per-request runner RAM well below the sidecar's 1 GiB pod limit while
/// streaming chunks out to S3 without extra full-buffer copies.
pub const MAX_GUEST_S3_UPLOAD_BYTES: u64 = 64 * 1024 * 1024;

const UPLOAD_CHUNK_BYTES: usize = 256 * 1024;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// Merged S3 route for one `(endpoint, bucket, region)` tuple in a [`GrantsFile`].
#[derive(Clone, Debug)]
pub struct ResolvedS3Route {
    /// Upstream S3 endpoint URL (path-style).
    pub endpoint: url::Url,
    /// Authorization and signing route (shared with `daimyo-sidecar`).
    pub route: S3Route,
}

/// Extracts and merges all `IssuedGrant::S3` entries in `grants`.
pub fn s3_routes(grants: &GrantsFile) -> Vec<ResolvedS3Route> {
    let mut routes: Vec<ResolvedS3Route> = Vec::new();
    for grant in &grants.grants {
        let IssuedGrant::S3 {
            endpoint,
            bucket,
            region,
            prefixes,
            access_key_id,
            secret_access_key,
            ..
        } = grant
        else {
            continue;
        };
        if let Some(existing) = routes.iter_mut().find(|entry| {
            entry.endpoint.as_str() == endpoint.as_str()
                && entry.route.bucket == *bucket
                && entry.route.region == *region
        }) {
            for prefix in prefixes {
                if !existing.route.prefixes.contains(prefix) {
                    existing.route.prefixes.push(prefix.clone());
                }
            }
        } else {
            routes.push(ResolvedS3Route {
                endpoint: endpoint.clone(),
                route: S3Route {
                    bucket: bucket.clone(),
                    region: region.clone(),
                    prefixes: prefixes.clone(),
                    access_key_id: access_key_id.clone(),
                    secret_access_key: secret_access_key.clone(),
                },
            });
        }
    }
    routes
}

/// Whether `grants` currently holds at least one `IssuedGrant::S3`.
pub fn has_s3_grants(grants: &GrantsFile) -> bool {
    grants
        .grants
        .iter()
        .any(|grant| matches!(grant, IssuedGrant::S3 { .. }))
}

/// Guest environment variables for `s3` grants (dummy keys only; real keys stay
/// host-side).
pub fn s3_grant_env(grants: &GrantsFile) -> Vec<(String, String)> {
    let routes = s3_routes(grants);
    let Some(first) = routes.first() else {
        return Vec::new();
    };
    vec![
        (
            env::AWS_ENDPOINT_URL.to_owned(),
            format!("http://{S3_VIRTUAL_HOST}"),
        ),
        (env::AWS_REGION.to_owned(), first.route.region.clone()),
        (
            env::AWS_ACCESS_KEY_ID.to_owned(),
            env::S3_DUMMY_KEY.to_owned(),
        ),
        (
            env::AWS_SECRET_ACCESS_KEY.to_owned(),
            env::S3_DUMMY_SECRET.to_owned(),
        ),
        ("DAIMYO_S3_BUCKET".to_owned(), first.route.bucket.clone()),
    ]
}

/// System prompt note naming the run's granted S3 prefixes and virtual endpoint.
pub fn s3_prompt_section(grants: &GrantsFile) -> Option<String> {
    let routes = s3_routes(grants);
    let mut lines = Vec::new();
    for resolved in &routes {
        for prefix in &resolved.route.prefixes {
            let mode = match prefix.access {
                S3Access::Read => "read",
                S3Access::Write => "read and write",
            };
            lines.push(format!(
                "- s3://{}/{} ({mode})",
                resolved.route.bucket, prefix.prefix
            ));
        }
    }
    if lines.is_empty() {
        return None;
    }
    Some(format!(
        "S3 prefixes granted via `AWS_ENDPOINT_URL=http://{S3_VIRTUAL_HOST}` (path-style `http://{S3_VIRTUAL_HOST}/<bucket>/<key>` or virtual-hosted, signed automatically by the host):\n{}",
        lines.join("\n")
    ))
}

/// Whether `host` targets `s3.daimyo.internal` or `<bucket>.s3.daimyo.internal`.
pub fn is_s3_virtual_host(host: &str) -> bool {
    let name = match host.rsplit_once(':') {
        Some((h, port)) if !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()) => h,
        _ => host,
    }
    .to_ascii_lowercase();
    name == S3_VIRTUAL_HOST
        || name
            .strip_suffix(&format!(".{S3_VIRTUAL_HOST}"))
            .is_some_and(|label| !label.is_empty())
}

/// Reusable host-to-S3 HTTP client with redirects disabled.
pub fn build_s3_http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("S3 HTTP client")
}

/// Authorizes, re-signs, and forwards one guest S3 HTTP request.
pub async fn handle_http_request(
    client: &reqwest::Client,
    grants: &GrantsFile,
    req: HttpRequest,
) -> Result<HttpResponse, HttpError> {
    let url = url::Url::parse(&req.uri)
        .map_err(|err| HttpError::InvalidUri(format!("invalid S3 URI: {err}")))?;
    let host_from_uri = url
        .host_str()
        .ok_or_else(|| HttpError::InvalidUri("S3 URI missing host".to_owned()))?;
    if !is_s3_virtual_host(host_from_uri) {
        return Err(HttpError::Denied(format!(
            "host {host_from_uri:?} is not the virtual S3 endpoint"
        )));
    }

    let method = Method::from_bytes(req.method.as_bytes())
        .map_err(|err| HttpError::InvalidMethod(err.to_string()))?;

    let mut headers = HeaderMap::new();
    for (name, value) in &req.headers {
        let Ok(header_name) = HeaderName::from_bytes(name.as_bytes()) else {
            return Ok(access_denied());
        };
        let Ok(header_value) = HeaderValue::from_bytes(value) else {
            return Ok(access_denied());
        };
        headers.append(header_name, header_value);
    }

    let upload_cap = MAX_OBJECT_BYTES.min(MAX_GUEST_S3_UPLOAD_BYTES);
    if (req.body.len() as u64) > upload_cap
        || headers
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<u64>().ok())
            .is_some_and(|len| len > upload_cap)
    {
        return Ok(access_denied());
    }

    // Path-style targets `s3.daimyo.internal/<bucket>/<key>` (`host = None`);
    // virtual-hosted targets `<bucket>.s3.daimyo.internal/<key>` (`host = Some(...)`).
    let host_lower = host_from_uri.to_ascii_lowercase();
    let auth_host = (host_lower != S3_VIRTUAL_HOST).then_some(host_lower.as_str());
    let path = url.path();
    let query = url.query().unwrap_or("");

    let routes = s3_routes(grants);
    let Some((resolved, target)) = routes.iter().find_map(|resolved| {
        authorize_agent_request(&resolved.route, &method, auth_host, path, query, &headers)
            .ok()
            .map(|target| (resolved, target))
    }) else {
        return Ok(access_denied());
    };

    let Ok(endpoint_uri) = resolved.endpoint.as_str().parse::<http::Uri>() else {
        return Ok(access_denied());
    };
    let Some((signed_uri, signed_headers)) = sign_upstream_headers(
        &endpoint_uri,
        &resolved.route,
        &method,
        &target.key,
        query,
        &headers,
    ) else {
        return Ok(access_denied());
    };

    let mut builder = client.request(method, signed_uri.to_string());
    for (name, value) in &signed_headers {
        if *name == header::HOST {
            continue;
        }
        builder = builder.header(name, value);
    }
    if !req.body.is_empty() {
        let len = req.body.len() as u64;
        builder = builder.header(header::CONTENT_LENGTH, len);
        let body = req.body;
        let chunk_stream = futures::stream::unfold((body, 0usize), |(buf, offset)| async move {
            if offset >= buf.len() {
                return None;
            }
            let end = (offset + UPLOAD_CHUNK_BYTES).min(buf.len());
            let slice = buf.slice(offset..end);
            Some((Ok::<Bytes, std::io::Error>(slice), (buf, end)))
        });
        builder = builder.body(reqwest::Body::wrap_stream(chunk_stream));
    }
    if let Some(timeout) = req.first_byte_timeout {
        builder = builder.timeout(timeout);
    }

    let response = builder.send().await.map_err(|err| {
        if err.is_timeout() {
            HttpError::Timeout("S3 upstream request timed out".to_owned())
        } else {
            HttpError::Connect("S3 upstream request failed".to_owned())
        }
    })?;

    let status = response.status().as_u16();
    let resp_headers = response
        .headers()
        .iter()
        .map(|(k, v)| (k.as_str().to_owned(), v.as_bytes().to_vec()))
        .collect();
    let stream = response
        .bytes_stream()
        .map(|item| item.map_err(|err| format!("S3 response stream error: {err}")));
    Ok(HttpResponse {
        status,
        headers: resp_headers,
        body: HttpResponseBody::Stream(Box::pin(stream)),
    })
}

fn access_denied() -> HttpResponse {
    HttpResponse::bytes(
        StatusCode::FORBIDDEN.as_u16(),
        vec![("content-type".to_owned(), b"application/xml".to_vec())],
        Bytes::from_static(ACCESS_DENIED_XML),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    use axum::Router;
    use axum::body::Bytes as AxumBytes;
    use axum::extract::{Path as AxumPath, State};
    use axum::http::{HeaderMap as AxumHeaders, StatusCode as AxumStatus};
    use axum::response::IntoResponse;
    use axum::routing::get;
    use daimyo_types::crd::S3Prefix;
    use daimyo_types::grants::SecretString;
    use daimyo_types::ids::TaskId;
    use daimyo_types::workload::Workload;

    #[derive(Clone, Default)]
    struct MockS3 {
        objects: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
        seen_auth: Arc<Mutex<Vec<String>>>,
    }

    fn grants_with_s3(endpoint: &url::Url, prefixes: Vec<S3Prefix>) -> GrantsFile {
        let task = TaskId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap();
        GrantsFile::new(
            Workload::Task(task),
            vec![IssuedGrant::S3 {
                name: "org-files".to_owned(),
                endpoint: endpoint.clone(),
                bucket: "org-bucket".to_owned(),
                region: "us-east-1".to_owned(),
                prefixes,
                access_key_id: "AKIA_REAL_SERVER_KEY".to_owned(),
                secret_access_key: SecretString::new("REAL_SUPER_SECRET_KEY"),
            }],
        )
    }

    #[test]
    fn env_and_prompt_never_expose_real_credentials() {
        let url: url::Url = "http://minio.svc:9000".parse().unwrap();
        let file = grants_with_s3(
            &url,
            vec![
                S3Prefix {
                    prefix: "shared/".to_owned(),
                    access: S3Access::Read,
                },
                S3Prefix {
                    prefix: "agents/ivy/".to_owned(),
                    access: S3Access::Write,
                },
            ],
        );
        let env_vars = s3_grant_env(&file);
        assert!(env_vars.contains(&(
            "AWS_ENDPOINT_URL".to_owned(),
            "http://s3.daimyo.internal".to_owned()
        )));
        assert!(env_vars.contains(&("AWS_REGION".to_owned(), "us-east-1".to_owned())));
        assert!(env_vars.contains(&("AWS_ACCESS_KEY_ID".to_owned(), env::S3_DUMMY_KEY.to_owned())));
        assert!(env_vars.contains(&(
            "AWS_SECRET_ACCESS_KEY".to_owned(),
            env::S3_DUMMY_SECRET.to_owned()
        )));
        assert!(env_vars.contains(&("DAIMYO_S3_BUCKET".to_owned(), "org-bucket".to_owned())));
        for (_, v) in &env_vars {
            assert!(!v.contains("AKIA_REAL_SERVER_KEY"));
            assert!(!v.contains("REAL_SUPER_SECRET_KEY"));
        }

        let prompt = s3_prompt_section(&file).expect("prompt section");
        assert!(prompt.contains("s3://org-bucket/shared/ (read)"));
        assert!(prompt.contains("s3://org-bucket/agents/ivy/ (read and write)"));
        assert!(!prompt.contains("AKIA_REAL_SERVER_KEY"));
        assert!(!prompt.contains("REAL_SUPER_SECRET_KEY"));
    }

    #[tokio::test]
    async fn proxy_signs_and_enforces_path_virtual_host_readonly_and_memory() {
        let state = MockS3::default();
        state.objects.lock().unwrap().insert(
            "org-bucket/shared/hello.txt".to_owned(),
            b"hello s3".to_vec(),
        );

        let app = Router::new()
            .route(
                "/{bucket}/{*key}",
                get(
                    |State(s): State<MockS3>,
                     AxumPath((b, k)): AxumPath<(String, String)>,
                     h: AxumHeaders| async move {
                        if let Some(a) = h.get("authorization").and_then(|v| v.to_str().ok()) {
                            s.seen_auth.lock().unwrap().push(a.to_owned());
                        }
                        match s.objects.lock().unwrap().get(&format!("{b}/{k}")).cloned() {
                            Some(data) => (AxumStatus::OK, data).into_response(),
                            None => AxumStatus::NOT_FOUND.into_response(),
                        }
                    },
                )
                .put(
                    |State(s): State<MockS3>,
                     AxumPath((b, k)): AxumPath<(String, String)>,
                     h: AxumHeaders,
                     body: AxumBytes| async move {
                        if let Some(a) = h.get("authorization").and_then(|v| v.to_str().ok()) {
                            s.seen_auth.lock().unwrap().push(a.to_owned());
                        }
                        s.objects
                            .lock()
                            .unwrap()
                            .insert(format!("{b}/{k}"), body.to_vec());
                        AxumStatus::OK
                    },
                ),
            )
            .with_state(state.clone());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint: url::Url = format!("http://{}", listener.local_addr().unwrap())
            .parse()
            .unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });

        let file = grants_with_s3(
            &endpoint,
            vec![
                S3Prefix {
                    prefix: "shared/".to_owned(),
                    access: S3Access::Read,
                },
                S3Prefix {
                    prefix: "agents/ivy/".to_owned(),
                    access: S3Access::Write,
                },
            ],
        );
        let client = build_s3_http_client();

        // Path-style GET succeeds and strips forged guest Authorization.
        let resp = handle_http_request(
            &client,
            &file,
            HttpRequest {
                method: "GET".to_owned(),
                uri: "http://s3.daimyo.internal/org-bucket/shared/hello.txt".to_owned(),
                headers: vec![("authorization".to_owned(), b"AWS4 forged".to_vec())],
                body: Bytes::new(),
                connect_timeout: None,
                first_byte_timeout: None,
                between_bytes_timeout: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(resp.status, 200);
        let body = match resp.body {
            HttpResponseBody::Bytes(b) => b.to_vec(),
            HttpResponseBody::Stream(mut s) => {
                let mut out = Vec::new();
                while let Some(c) = s.next().await {
                    out.extend_from_slice(&c.unwrap());
                }
                out
            }
        };
        assert_eq!(body, b"hello s3");

        // Virtual-hosted PUT under writable prefix succeeds.
        let resp = handle_http_request(
            &client,
            &file,
            HttpRequest {
                method: "PUT".to_owned(),
                uri: "http://org-bucket.s3.daimyo.internal/agents/ivy/out.txt".to_owned(),
                headers: vec![("content-type".to_owned(), b"text/plain".to_vec())],
                body: Bytes::from_static(b"written via http"),
                connect_timeout: None,
                first_byte_timeout: None,
                between_bytes_timeout: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(resp.status, 200);
        assert_eq!(
            state
                .objects
                .lock()
                .unwrap()
                .get("org-bucket/agents/ivy/out.txt")
                .unwrap(),
            b"written via http"
        );

        // Upstream calls carried real SigV4 signatures, never the forged header.
        let seen = state.seen_auth.lock().unwrap().clone();
        assert_eq!(seen.len(), 2);
        assert!(
            seen.iter()
                .all(|a| a.starts_with("AWS4-HMAC-SHA256 ") && a.contains("AKIA_REAL_SERVER_KEY"))
        );

        // Read-only write, other bucket, memory/, traversal, and >1 GiB all return 403.
        for (method, uri) in [
            (
                "PUT",
                "http://s3.daimyo.internal/org-bucket/shared/nope.txt",
            ),
            (
                "GET",
                "http://s3.daimyo.internal/other-bucket/shared/hello.txt",
            ),
            (
                "GET",
                "http://s3.daimyo.internal/org-bucket/memory/notes/a.md",
            ),
            (
                "GET",
                "http://s3.daimyo.internal/org-bucket?list-type=2&prefix=memory/",
            ),
            (
                "GET",
                "http://s3.daimyo.internal/org-bucket/shared/../other/secret.txt",
            ),
        ] {
            let resp = handle_http_request(
                &client,
                &file,
                HttpRequest {
                    method: method.to_owned(),
                    uri: uri.to_owned(),
                    headers: Vec::new(),
                    body: Bytes::new(),
                    connect_timeout: None,
                    first_byte_timeout: None,
                    between_bytes_timeout: None,
                },
            )
            .await
            .unwrap();
            assert_eq!(resp.status, 403, "{method} {uri} must return 403");
        }

        let oversized = handle_http_request(
            &client,
            &file,
            HttpRequest {
                method: "PUT".to_owned(),
                uri: "http://s3.daimyo.internal/org-bucket/agents/ivy/huge.bin".to_owned(),
                headers: vec![(
                    "content-length".to_owned(),
                    (MAX_OBJECT_BYTES + 1).to_string().into_bytes(),
                )],
                body: Bytes::new(),
                connect_timeout: None,
                first_byte_timeout: None,
                between_bytes_timeout: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(oversized.status, 403);

        let over_guest_cap = handle_http_request(
            &client,
            &file,
            HttpRequest {
                method: "PUT".to_owned(),
                uri: "http://s3.daimyo.internal/org-bucket/agents/ivy/over-cap.bin".to_owned(),
                headers: vec![(
                    "content-length".to_owned(),
                    (MAX_GUEST_S3_UPLOAD_BYTES + 1).to_string().into_bytes(),
                )],
                body: Bytes::new(),
                connect_timeout: None,
                first_byte_timeout: None,
                between_bytes_timeout: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(over_guest_cap.status, 403);

        server.abort();
    }
}
