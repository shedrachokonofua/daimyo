//! The `s3` grant's sidecar endpoint (§9.1).
//!
//! The agent talks to `127.0.0.1:15007` with dummy credentials. This module
//! checks every request against the grant's concrete prefixes and, when it
//! is allowed, re-signs it with the server-held credential and streams it to
//! the org bucket. A request outside the grant is a 403 S3 `AccessDenied`
//! and is never forwarded.
//!
//! `memory/` is never one of those prefixes, read or write (§11c.3): the
//! agent's only memory write path is its mounted `/memory/<store>/`, whose
//! changes the sidecar's sync writes back on the same endpoint under an
//! internal credential the agent process cannot use.

use std::collections::BTreeMap;
use std::net::IpAddr;

use bytes::Bytes;
use daimyo_types::crd::{S3Access, S3Prefix};
use daimyo_types::grants::SecretString;
use daimyo_types::memory::MemorySync;
use http::{HeaderMap, HeaderName, HeaderValue, Method, Request, Response, StatusCode, header};
use hyper::body::{Body, Incoming};
use object_store::aws::{AwsAuthorizer, AwsCredential};
use object_store::client::HttpRequestBody;

use crate::config::ProxyRoute;
use crate::proxy::{Clients, ProxyBody, record};

/// The grant material one `s3` route enforces and re-signs with.
#[derive(Clone, Debug)]
pub struct S3Route {
    /// The only bucket the grant may name.
    pub bucket: String,
    /// Signing region.
    pub region: String,
    /// Concrete prefixes and the access each allows.
    pub prefixes: Vec<S3Prefix>,
    /// Access key id of the server-held credential.
    pub access_key_id: String,
    /// Secret access key of the server-held credential.
    pub secret_access_key: SecretString,
}

/// Why an S3 grant request was refused (§11c.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Denial {
    /// The request names a bucket the grant does not hold.
    OtherBucket,
    /// The key is not inside any granted prefix.
    OutsidePrefix,
    /// The prefix allows reading but the request writes.
    ReadOnly,
    /// The request is not an S3 operation the grant proxies.
    Unsupported,
}

/// Handles one request on the `s3` port: authorize, re-sign, forward.
///
/// `memory` is the pod's sync section when it mounts stores (§11c.3): it is
/// the only key that opens `memory/` on this endpoint.
pub async fn forward(
    route: &ProxyRoute,
    s3: &S3Route,
    memory: Option<&MemorySync>,
    clients: &Clients,
    request: Request<Incoming>,
) -> Response<ProxyBody> {
    let method = request.method().clone();
    let started = std::time::Instant::now();
    let path = request.uri().path().to_owned();
    let query = request.uri().query().unwrap_or("").to_owned();

    let host = request
        .headers()
        .get(header::HOST)
        .and_then(|value| value.to_str().ok());
    let decided = match authorize(s3, memory, &method, host, &path, &query, request.headers()) {
        Ok(target) => target,
        Err(_denial) => {
            record(&method, &path, StatusCode::FORBIDDEN, 0, started);
            return access_denied();
        }
    };

    // The §17 object cap is enforced before the body is read: a request
    // whose Content-Length exceeds it is refused outright, and the body
    // itself streams through to the bucket, re-signed with an
    // `UNSIGNED-PAYLOAD` hash so it never waits on a digest.
    let (parts, body) = request.into_parts();
    if parts
        .headers
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .is_some_and(|length| length > MAX_OBJECT_BYTES)
    {
        record(&method, &path, StatusCode::FORBIDDEN, 0, started);
        return access_denied();
    }

    let upstream = match signed_request(route, s3, &method, &decided, &query, &parts.headers, body)
    {
        Ok(request) => request,
        Err(()) => {
            record(&method, &path, StatusCode::BAD_GATEWAY, 0, started);
            return access_denied();
        }
    };
    match clients.streaming.request(upstream).await {
        Ok(response) => {
            let status = response.status();
            let bytes = response.body().size_hint().lower();
            record(&method, &path, status, bytes, started);
            response.map(ProxyBody::upstream)
        }
        Err(error) => {
            record(&method, &path, StatusCode::BAD_GATEWAY, 0, started);
            tracing::debug!(error = %error, "s3 upstream request failed");
            access_denied()
        }
    }
}

/// One object through this grant, the §17 file cap (1 GiB).
pub const MAX_OBJECT_BYTES: u64 = 1024 * 1024 * 1024;

/// 403 S3 `AccessDenied` XML body; names no grant material (§9.2).
pub const ACCESS_DENIED_XML: &[u8] = br#"<?xml version="1.0" encoding="UTF-8"?>
<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>"#;

/// The copy source header: a copy reads the object it names.
const COPY_SOURCE: HeaderName = HeaderName::from_static("x-amz-copy-source");

/// The client headers forwarded and signed by name (§11c.2). Lowercase.
const FORWARDED_HEADERS: [&str; 20] = [
    "cache-control",
    "content-disposition",
    "content-encoding",
    "content-language",
    "content-md5",
    "content-type",
    "expires",
    "if-match",
    "if-modified-since",
    "if-none-match",
    "if-unmodified-since",
    "x-amz-copy-source",
    "x-amz-copy-source-range",
    "x-amz-metadata-directive",
    "x-amz-tagging",
    "x-amz-tagging-directive",
    "x-amz-copy-source-if-match",
    "x-amz-copy-source-if-none-match",
    "x-amz-copy-source-if-modified-since",
    "x-amz-copy-source-if-unmodified-since",
];

/// Client header prefixes forwarded and signed: user metadata, which a PUT
/// or a copy with `x-amz-metadata-directive: REPLACE` stores (§11c.2).
const FORWARDED_PREFIXES: [&str; 1] = ["x-amz-meta-"];

/// The bucket and key a request may act on, once authorized.
#[derive(Debug)]
pub struct Target {
    /// Object key inside the org bucket. Empty for a bucket-level operation.
    pub key: String,
    /// Whether the operation writes.
    pub write: bool,
}

/// Authorizes an agent-originated S3 HTTP request against `s3` (§11c.2).
///
/// Agent traffic never receives the internal memory sync credential, so
/// `memory/` is unconditionally refused (§11c.3).
pub fn authorize_agent_request(
    s3: &S3Route,
    method: &Method,
    host: Option<&str>,
    path: &str,
    query: &str,
    headers: &HeaderMap,
) -> Result<Target, Denial> {
    authorize(s3, None, method, host, path, query, headers)
}

/// Decides a request: the bucket must be the org bucket and the key must sit
/// inside a granted prefix with enough access (§11c.2) — except under
/// `memory/`, which no grant ever covers and the sidecar's own sync opens
/// with its internal credential (§11c.3).
fn authorize(
    s3: &S3Route,
    memory: Option<&MemorySync>,
    method: &Method,
    host: Option<&str>,
    path: &str,
    query: &str,
    headers: &HeaderMap,
) -> Result<Target, Denial> {
    let (bucket, key) = bucket_and_key(host, path).ok_or(Denial::Unsupported)?;
    if bucket != s3.bucket {
        return Err(Denial::OtherBucket);
    }
    // A query component must decode once, and a prefix must be named once: a
    // second prefix could name a different one from the one authorized.
    if query.split('&').any(|pair| query_decode(pair).is_none())
        || query_values(query, "prefix").len() > 1
    {
        return Err(Denial::Unsupported);
    }
    let operation = operation(method, query);
    let write = operation.writes();
    if let Some(source) = copy_source(headers)? {
        authorize_copy_source(s3, memory, &source, headers)?;
    }
    if key.is_empty() {
        // A bucket-level list names its prefix as the client sent it. A list
        // matches decoded keys, so the prefix is decoded once, then it must
        // stay inside a granted directory past its `/` boundary.
        let prefix = match query_values(query, "prefix").first() {
            Some(raw) => query_decode(raw).ok_or(Denial::Unsupported)?,
            None => String::new(),
        };
        return if listable(s3, memory, headers, &prefix, write) {
            Ok(Target { key, write })
        } else {
            Err(Denial::OutsidePrefix)
        };
    }
    let key = daimyo_types::files::normalize(&key).map_err(|_| Denial::OutsidePrefix)?;
    if !granted(s3, memory, headers, &key, write) {
        return Err(if write && granted(s3, memory, headers, &key, false) {
            Denial::ReadOnly
        } else {
            Denial::OutsidePrefix
        });
    }
    Ok(Target { key, write })
}

/// The `x-amz-copy-source` of a request, canonicalized as it is signed. A
/// request names one source; a second header is refused, since the grant
/// could not tell which object the bucket would copy.
fn copy_source(headers: &HeaderMap) -> Result<Option<String>, Denial> {
    let mut values = headers.get_all(COPY_SOURCE).iter();
    let Some(first) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(Denial::Unsupported);
    }
    let value = first.to_str().map_err(|_| Denial::Unsupported)?;
    Ok(Some(canonical_value(value)))
}

/// A copy reads its source, so the source must be an object of this bucket
/// inside a granted prefix with read access (§11c.2), or inside a mounted
/// store's prefix under the sync's internal credential (§11c.3). A source
/// that names a version, or that the decoding changes, is refused.
fn authorize_copy_source(
    s3: &S3Route,
    memory: Option<&MemorySync>,
    source: &str,
    headers: &HeaderMap,
) -> Result<(), Denial> {
    if source.contains('?') {
        return Err(Denial::Unsupported);
    }
    let (bucket, key) = bucket_and_key(None, source).ok_or(Denial::Unsupported)?;
    if bucket != s3.bucket {
        return Err(Denial::OtherBucket);
    }
    if key.is_empty() {
        return Err(Denial::Unsupported);
    }
    let key = daimyo_types::files::normalize(&key).map_err(|_| Denial::OutsidePrefix)?;
    if granted(s3, memory, headers, &key, false) {
        Ok(())
    } else {
        Err(Denial::OutsidePrefix)
    }
}

/// Whether `key` sits inside some granted prefix with enough access.
///
/// A key under `memory/` is never inside a granted one: the memory stores are
/// the sidecar's sync's alone, so a memory key is decided by the credential
/// instead (§11c.3).
fn granted(
    s3: &S3Route,
    memory: Option<&MemorySync>,
    headers: &HeaderMap,
    key: &str,
    write: bool,
) -> bool {
    if is_memory_key(key) {
        return sync_granted(memory, headers, key, write);
    }
    s3.prefixes.iter().any(|prefix| {
        let enough = !write || matches!(prefix.access, S3Access::Write);
        enough && daimyo_types::files::key_within(key, &prefix.prefix)
    })
}

/// Whether a bucket-level request on `prefix` stays inside a granted directory
/// with enough access, or inside a mounted store's directory under the sync's
/// internal credential. A list reads, and `write` includes `read`.
fn listable(
    s3: &S3Route,
    memory: Option<&MemorySync>,
    headers: &HeaderMap,
    prefix: &str,
    write: bool,
) -> bool {
    if !prefix.is_empty() && is_memory_key(prefix) {
        return sync_granted(memory, headers, prefix, write);
    }
    s3.prefixes.iter().any(|grant| {
        let enough = !write || matches!(grant.access, S3Access::Write);
        enough && daimyo_types::files::prefix_within(prefix, &grant.prefix)
    })
}

/// The header the sidecar's own sync adds to its S3 requests (§11c.3).
///
/// The grants file carrying the token is mounted only in the sidecar
/// container, so the agent process cannot learn it: the endpoint an agent
/// reaches on 127.0.0.1:15007 therefore never opens `memory/`, whatever the
/// sidecar's own traffic is allowed to do.
pub(crate) const SYNC_HEADER: HeaderName = HeaderName::from_static("x-daimyo-memory-sync");

/// Whether `key` addresses the `memory/` prefix of the org layout (§11c.1).
fn is_memory_key(key: &str) -> bool {
    key == "memory" || key.starts_with("memory/")
}

/// Whether the sync's internal credential opens `key` (§11c.3).
///
/// The credential is the grants file's memory section itself: it opens a
/// mount's prefix at the mount's access — a `write` mount is the only one
/// the sync ever writes, and the version prefix it never covers, since the
/// sync's mounts never fetch or report it. A caller who presents no token, a
/// wrong one, or one the pod's grants do not carry opens nothing.
fn sync_granted(memory: Option<&MemorySync>, headers: &HeaderMap, key: &str, write: bool) -> bool {
    let Some(memory) = memory else {
        return false;
    };
    let Some(presented) = headers
        .get(&SYNC_HEADER)
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    if presented != memory.token.expose() {
        return false;
    }
    memory.mounts.iter().any(|mount| {
        let enough = !write || mount.access.is_write();
        enough && daimyo_types::files::key_within(key, &mount.prefix)
    })
}

/// The S3 operation a request performs, as far as the grant cares.
enum Operation {
    Get,
    Put,
    Delete,
    Head,
    List,
    /// A multipart upload part or completion.
    Multipart,
}

impl Operation {
    fn writes(self) -> bool {
        matches!(self, Self::Put | Self::Delete | Self::Multipart)
    }
}

/// Classifies a request. Anything else is refused.
fn operation(method: &Method, query: &str) -> Operation {
    if query_has(query, "uploads") || query_has(query, "uploadId") || query_has(query, "partNumber")
    {
        return Operation::Multipart;
    }
    match *method {
        Method::GET => {
            if query_has(query, "list-type") {
                Operation::List
            } else {
                Operation::Get
            }
        }
        Method::HEAD => Operation::Head,
        Method::PUT | Method::POST => Operation::Put,
        Method::DELETE => Operation::Delete,
        _ => Operation::Get,
    }
}

/// The bucket and key a request names (§11c.2). A path-style request carries
/// the bucket as its first path segment, `/<bucket>/<key>`. A virtual-hosted
/// request names its bucket in the `Host` header (`<bucket>.<host>`), and its
/// path is the key. Either way the path must survive percent-decoding
/// unchanged, so an encoded slash or dot cannot name another object.
fn bucket_and_key(host: Option<&str>, path: &str) -> Option<(String, String)> {
    let path = path.strip_prefix('/').unwrap_or(path);
    if !unchanged_by_decoding(path) {
        return None;
    }
    if let Some(bucket) = host.and_then(virtual_host_bucket) {
        return Some((bucket.to_owned(), path.to_owned()));
    }
    if path.is_empty() {
        return None;
    }
    let (bucket, key) = path.split_once('/').unwrap_or((path, ""));
    Some((bucket.to_owned(), key.to_owned()))
}

/// Whether percent-decoding `path` once leaves it unchanged and it has no
/// `.`, `..` or empty segment. The empty path is valid: it is the bucket root
/// of a virtual-hosted request.
fn unchanged_by_decoding(path: &str) -> bool {
    path.is_empty() || daimyo_types::files::normalize(path).is_ok_and(|decoded| decoded == path)
}

/// The bucket a virtual-hosted `Host` names: the leftmost label of a DNS
/// name. An IP address, a bracketed IPv6 literal, `localhost` and a
/// single-label host name name no bucket, so such a request is path-style.
fn virtual_host_bucket(host: &str) -> Option<&str> {
    let name = match host.rsplit_once(':') {
        Some((name, port)) if port.bytes().all(|byte| byte.is_ascii_digit()) => name,
        _ => host,
    };
    if name.is_empty() || name.starts_with('[') || name.parse::<IpAddr>().is_ok() {
        return None;
    }
    let (label, rest) = name.split_once('.')?;
    if label.is_empty() || rest.is_empty() {
        return None;
    }
    Some(label)
}

/// Whether `query` carries `name` as a parameter.
fn query_has(query: &str, name: &str) -> bool {
    query.split('&').any(|pair| {
        let (key, _) = pair.split_once('=').unwrap_or((pair, ""));
        key == name
    })
}

/// Every value of query parameter `name`, still percent-encoded as sent.
fn query_values(query: &str, name: &str) -> Vec<String> {
    query
        .split('&')
        .filter_map(|pair| {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            (key == name).then(|| value.to_owned())
        })
        .collect()
}

/// Builds the SigV4-signed upstream URI and header set (with `UNSIGNED-PAYLOAD`)
/// for an already-authorized request against `upstream` (§11c.2).
///
/// Only safe S3 metadata, conditional, and copy headers from `headers` are
/// forwarded and signed; client authorization headers are dropped.
pub fn sign_upstream_headers(
    upstream: &http::Uri,
    s3: &S3Route,
    method: &Method,
    key: &str,
    query: &str,
    headers: &HeaderMap,
) -> Option<(http::Uri, HeaderMap)> {
    let canonical_uri = canonical_path(&s3.bucket, key);
    let host = host_header(upstream).ok()?;
    let uri = upstream_uri(upstream, &canonical_uri, query).ok()?;
    let forwarded = forwarded_headers(headers).ok()?;
    let mut signable = Request::builder()
        .method(method.clone())
        .uri(uri.clone())
        .body(HttpRequestBody::empty())
        .ok()?;
    for (name, value) in &forwarded {
        signable.headers_mut().append(
            HeaderName::from_bytes(name.as_bytes()).ok()?,
            header_value(value).ok()?,
        );
    }
    let cred = AwsCredential {
        key_id: s3.access_key_id.clone(),
        secret_key: s3.secret_access_key.expose().to_owned(),
        token: None,
    };
    AwsAuthorizer::new(&cred, "s3", &s3.region)
        .with_sign_payload(false)
        .try_authorize(&mut signable, None)
        .ok()?;
    let mut signed_headers = signable.into_parts().0.headers;
    signed_headers.insert(header::HOST, header_value(&host).ok()?);
    Some((uri, signed_headers))
}

/// Builds the re-signed upstream request using `object_store`'s SigV4
/// authorizer with `UNSIGNED-PAYLOAD` so the body streams through untouched.
fn signed_request(
    route: &ProxyRoute,
    s3: &S3Route,
    method: &Method,
    target: &Target,
    query: &str,
    headers: &HeaderMap,
    body: Incoming,
) -> Result<Request<Incoming>, ()> {
    let (uri, signed_headers) =
        sign_upstream_headers(&route.upstream, s3, method, &target.key, query, headers).ok_or(())?;
    let mut request = Request::builder()
        .method(method.clone())
        .uri(uri)
        .body(body)
        .map_err(|_| ())?;
    *request.headers_mut() = signed_headers;
    Ok(request)
}

/// Percent-decodes one query component once (`+` stays `+`). `None` for a
/// malformed escape or non-UTF-8 bytes.
fn query_decode(value: &str) -> Option<String> {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let hex = bytes.get(index + 1..index + 3)?;
            if !hex.iter().all(u8::is_ascii_hexdigit) {
                return None;
            }
            let text = std::str::from_utf8(hex).ok()?;
            out.push(u8::from_str_radix(text, 16).ok()?);
            index += 3;
        } else {
            out.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// RFC 3986 path-style S3 URI: `/<bucket>` or `/<bucket>/<encoded-key>`.
fn canonical_path(bucket: &str, key: &str) -> String {
    fn encode_segment(value: &str) -> String {
        const HEX: &[u8; 16] = b"0123456789ABCDEF";
        let mut out = String::with_capacity(value.len());
        for byte in value.bytes() {
            if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
                out.push(char::from(byte));
            } else {
                out.push('%');
                out.push(char::from(HEX[usize::from(byte >> 4)]));
                out.push(char::from(HEX[usize::from(byte & 0x0f)]));
            }
        }
        out
    }
    if key.is_empty() {
        return format!("/{}", encode_segment(bucket));
    }
    let encoded_key = key
        .split('/')
        .map(encode_segment)
        .collect::<Vec<_>>()
        .join("/");
    format!("/{}/{encoded_key}", encode_segment(bucket))
}

/// The upstream `host` header value, omitting default ports (`:80` / `:443`)
/// to match `url::Url` canonicalization inside `object_store::aws::AwsAuthorizer`.
fn host_header(upstream: &http::Uri) -> Result<String, ()> {
    let host = upstream.host().ok_or(())?;
    let scheme = upstream.scheme_str().unwrap_or("http");
    let port = upstream
        .port_u16()
        .filter(|&p| !((scheme == "http" && p == 80) || (scheme == "https" && p == 443)));
    Ok(match port {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    })
}

/// The upstream URI for the re-signed request.
fn upstream_uri(upstream: &http::Uri, path: &str, query: &str) -> Result<http::Uri, ()> {
    let query = if query.is_empty() {
        String::new()
    } else {
        format!("?{query}")
    };
    format!(
        "{}://{}{path}{query}",
        upstream.scheme_str().unwrap_or("http"),
        host_header(upstream)?
    )
    .parse()
    .map_err(|_| ())
}

/// The client headers the proxy forwards and signs, and so keeps in the
/// upstream request: those that change what the bucket stores or does, which
/// are the object's metadata and content headers, the copy source and its
/// conditions, the metadata and tagging directives, and the conditional
/// request headers (§11c.2). Any other client header is dropped.
fn forwarded_headers(headers: &HeaderMap) -> Result<Vec<(String, String)>, ()> {
    let mut values: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (name, value) in headers {
        if forwards(name.as_str()) {
            let value = canonical_value(value.to_str().map_err(|_| ())?);
            values
                .entry(name.as_str().to_owned())
                .or_default()
                .push(value);
        }
    }
    Ok(values
        .into_iter()
        .map(|(name, values)| (name, values.join(",")))
        .collect())
}

/// Whether the proxy forwards the client header `name` (lowercase).
fn forwards(name: &str) -> bool {
    FORWARDED_HEADERS.contains(&name)
        || FORWARDED_PREFIXES
            .iter()
            .any(|prefix| name.starts_with(prefix))
}

/// A header value as SigV4 canonicalizes it: leading and trailing spaces
/// removed and each run of inner spaces folded to one.
fn canonical_value(value: &str) -> String {
    value
        .split(' ')
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

/// A header value, or an error when it is not a valid header.
fn header_value(value: &str) -> Result<HeaderValue, ()> {
    HeaderValue::from_str(value).map_err(|_| ())
}

/// A 403 S3 `AccessDenied`. The body names no grant material (§9.2).
fn access_denied() -> Response<ProxyBody> {
    Response::builder()
        .status(StatusCode::FORBIDDEN)
        .header(header::CONTENT_TYPE, "application/xml")
        .body(ProxyBody::once(Bytes::from_static(ACCESS_DENIED_XML)))
        .expect("the access denied response is valid")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn route() -> S3Route {
        S3Route {
            bucket: "daimyo-qa".to_owned(),
            region: "us-east-1".to_owned(),
            prefixes: vec![S3Prefix {
                prefix: "users/ada/".to_owned(),
                access: S3Access::Write,
            }],
            access_key_id: "minioadmin".to_owned(),
            secret_access_key: SecretString::new("minioadmin"),
        }
    }

    use daimyo_types::memory::{MemoryAccess, SyncMount};

    /// A path-style request with no copy source.
    fn decide(s3: &S3Route, method: &Method, path: &str, query: &str) -> Result<Target, Denial> {
        authorize(s3, None, method, None, path, query, &HeaderMap::new())
    }

    /// A PUT of `/daimyo-qa/users/ada/dst.txt` copying from `source`.
    fn copy(s3: &S3Route, source: &str) -> Result<Target, Denial> {
        let mut headers = HeaderMap::new();
        headers.insert(COPY_SOURCE, HeaderValue::from_str(source).unwrap());
        authorize(
            s3,
            None,
            &Method::PUT,
            None,
            "/daimyo-qa/users/ada/dst.txt",
            "",
            &headers,
        )
    }

    /// A request of a pod whose grants carry `memory`, with `headers`.
    fn decide_mounts(
        s3: &S3Route,
        memory: &MemorySync,
        method: &Method,
        path: &str,
        query: &str,
        headers: &HeaderMap,
    ) -> Result<Target, Denial> {
        authorize(s3, Some(memory), method, None, path, query, headers)
    }

    /// The headers the sync presents: its internal credential only.
    fn sync_headers(memory: &MemorySync) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            SYNC_HEADER,
            HeaderValue::from_str(memory.token.expose()).unwrap(),
        );
        headers
    }

    /// A grants file's memory section: one writable mount of `memory/notes/`.
    fn memory_section() -> MemorySync {
        MemorySync {
            bucket: "daimyo-qa".to_owned(),
            token: SecretString::new("sync-token"),
            interval_secs: 60,
            storage: None,
            mounts: vec![SyncMount {
                store: "notes".to_owned(),
                dir: "/memory/notes".to_owned(),
                access: MemoryAccess::Write,
                prefix: "memory/notes/".to_owned(),
                baseline: Vec::new(),
            }],
        }
    }

    /// An `s3` route that names the mount's prefix, as a grant that compiled
    /// before the decision never to grant `memory/` would.
    fn memory_granted_route() -> S3Route {
        let mut route = route();
        route.prefixes.push(S3Prefix {
            prefix: "memory/notes/".to_owned(),
            access: S3Access::Write,
        });
        route
    }

    #[test]
    fn a_key_inside_the_prefix_is_allowed() {
        let target = decide(&route(), &Method::PUT, "/daimyo-qa/users/ada/notes.txt", "").unwrap();
        assert_eq!(target.key, "users/ada/notes.txt");
        assert!(target.write);
    }

    #[test]
    fn dotdot_and_encoded_slashes_are_refused() {
        let route = route();
        for path in [
            "/daimyo-qa/users/ada/../../secrets",
            "/daimyo-qa/users/ada/%2e%2e/secrets",
            "/daimyo-qa/users/%2e%2e/secrets",
            "/daimyo-qa/users/ada/%2fhidden",
        ] {
            assert!(decide(&route, &Method::GET, path, "").is_err(), "{path}");
        }
    }

    #[test]
    fn another_bucket_is_refused() {
        let denial = decide(&route(), &Method::GET, "/daimyo-other/users/ada/x", "").unwrap_err();
        assert_eq!(denial, Denial::OtherBucket);
    }

    #[test]
    fn a_prefix_outside_the_grant_is_refused() {
        let denial = decide(&route(), &Method::GET, "/daimyo-qa/users/bob/x", "").unwrap_err();
        assert_eq!(denial, Denial::OutsidePrefix);
    }

    #[test]
    fn a_read_grant_refuses_a_write() {
        let mut route = route();
        route.prefixes[0].access = S3Access::Read;
        let denial = decide(&route, &Method::PUT, "/daimyo-qa/users/ada/x", "").unwrap_err();
        assert_eq!(denial, Denial::ReadOnly);
        assert!(decide(&route, &Method::GET, "/daimyo-qa/users/ada/x", "").is_ok());
    }

    #[test]
    fn a_list_outside_the_prefix_is_refused() {
        let denial = decide(
            &route(),
            &Method::GET,
            "/daimyo-qa",
            "list-type=2&prefix=users/bob/",
        )
        .unwrap_err();
        assert_eq!(denial, Denial::OutsidePrefix);
        assert!(
            decide(
                &route(),
                &Method::GET,
                "/daimyo-qa",
                "list-type=2&prefix=users/ada/"
            )
            .is_ok()
        );
    }

    #[test]
    fn path_style_and_virtual_hosted_requests_name_the_same_key() {
        let route = route();
        let (bucket, key) = bucket_and_key(None, "/daimyo-qa/users/ada/notes.txt").unwrap();
        assert_eq!(
            (bucket.as_str(), key.as_str()),
            ("daimyo-qa", "users/ada/notes.txt")
        );
        let (bucket, key) =
            bucket_and_key(Some("daimyo-qa.s3.local"), "/users/ada/notes.txt").unwrap();
        assert_eq!(
            (bucket.as_str(), key.as_str()),
            ("daimyo-qa", "users/ada/notes.txt")
        );
        for host in ["daimyo-qa.s3.local", "daimyo-qa.s3.local:15007"] {
            let target = authorize(
                &route,
                None,
                &Method::PUT,
                Some(host),
                "/users/ada/notes.txt",
                "",
                &HeaderMap::new(),
            )
            .unwrap_or_else(|denial| panic!("{host}: {denial:?}"));
            assert_eq!(target.key, "users/ada/notes.txt", "{host}");
        }
        // A loopback or `localhost` Host names no bucket: the path does.
        for host in ["127.0.0.1:15007", "localhost:15007", "[::1]:15007"] {
            let target = authorize(
                &route,
                None,
                &Method::PUT,
                Some(host),
                "/daimyo-qa/users/ada/notes.txt",
                "",
                &HeaderMap::new(),
            )
            .unwrap_or_else(|denial| panic!("{host}: {denial:?}"));
            assert_eq!(target.key, "users/ada/notes.txt", "{host}");
        }
    }

    #[test]
    fn a_virtual_hosted_request_for_another_bucket_is_refused() {
        let denial = authorize(
            &route(),
            None,
            &Method::GET,
            Some("daimyo-other.s3.local"),
            "/users/ada/x",
            "",
            &HeaderMap::new(),
        )
        .unwrap_err();
        assert_eq!(denial, Denial::OtherBucket);
    }

    #[test]
    fn a_virtual_hosted_dotdot_is_refused_and_a_virtual_hosted_list_is_checked() {
        let route = route();
        let host = Some("daimyo-qa.s3.local");
        let headers = HeaderMap::new();
        assert!(
            authorize(
                &route,
                None,
                &Method::GET,
                host,
                "/users/ada/../../x",
                "",
                &headers
            )
            .is_err()
        );
        let denial = authorize(
            &route,
            None,
            &Method::GET,
            host,
            "/",
            "list-type=2&prefix=users/bob/",
            &headers,
        )
        .unwrap_err();
        assert_eq!(denial, Denial::OutsidePrefix);
        let target = authorize(
            &route,
            None,
            &Method::GET,
            host,
            "/",
            "list-type=2&prefix=users/ada/",
            &headers,
        )
        .unwrap();
        assert_eq!(target.key, "");
    }

    #[test]
    fn a_copy_within_the_grant_is_allowed() {
        let target = copy(&route(), "/daimyo-qa/users/ada/src.txt").unwrap();
        assert_eq!(target.key, "users/ada/dst.txt");
        // The source may also be named without its leading slash.
        assert!(copy(&route(), "daimyo-qa/users/ada/src.txt").is_ok());
    }

    #[test]
    fn a_copy_from_a_foreign_prefix_is_refused() {
        let denial = copy(&route(), "/daimyo-qa/users/bob/secret.txt").unwrap_err();
        assert_eq!(denial, Denial::OutsidePrefix);
        let denial = copy(&route(), "/daimyo-other/users/ada/src.txt").unwrap_err();
        assert_eq!(denial, Denial::OtherBucket);
    }

    #[test]
    fn a_copy_source_must_be_read_granted_and_plain() {
        let mut route = route();
        route.prefixes.push(S3Prefix {
            prefix: "projects/qa/".to_owned(),
            access: S3Access::Read,
        });
        // A read grant is enough to copy from, but not to copy into.
        assert!(copy(&route, "/daimyo-qa/projects/qa/input.txt").is_ok());
        let mut headers = HeaderMap::new();
        headers.insert(
            COPY_SOURCE,
            HeaderValue::from_static("/daimyo-qa/projects/qa/input.txt"),
        );
        let denial = authorize(
            &route,
            None,
            &Method::PUT,
            None,
            "/daimyo-qa/projects/qa/copy.txt",
            "",
            &headers,
        )
        .unwrap_err();
        assert_eq!(denial, Denial::ReadOnly);
        // A version id names an object version the grant has no rule for.
        assert!(copy(&route, "/daimyo-qa/users/ada/src.txt?versionId=v1").is_err());
        assert!(copy(&route, "/daimyo-qa/users/ada/../../bob/x").is_err());
    }

    #[test]
    fn two_copy_sources_are_refused() {
        let mut headers = HeaderMap::new();
        headers.append(
            COPY_SOURCE,
            HeaderValue::from_static("/daimyo-qa/users/ada/a"),
        );
        headers.append(
            COPY_SOURCE,
            HeaderValue::from_static("/daimyo-qa/users/ada/b"),
        );
        let denial = authorize(
            &route(),
            None,
            &Method::PUT,
            None,
            "/daimyo-qa/users/ada/dst.txt",
            "",
            &headers,
        )
        .unwrap_err();
        assert_eq!(denial, Denial::Unsupported);
    }

    #[test]
    fn the_copy_and_content_headers_are_forwarded_and_the_rest_dropped() {
        let mut headers = HeaderMap::new();
        for (name, value) in [
            ("x-amz-copy-source", "/daimyo-qa/users/ada/src.txt"),
            ("x-amz-copy-source-range", "bytes=0-9"),
            ("x-amz-copy-source-if-match", "\"etag\""),
            ("x-amz-metadata-directive", "REPLACE"),
            ("x-amz-tagging", "k=v"),
            ("x-amz-meta-note", "hi"),
            ("if-none-match", "*"),
            ("content-type", "text/plain;   charset=utf-8  "),
            ("authorization", "AWS4-HMAC-SHA256 Credential=dummy"),
            ("x-api-key", "client-secret"),
        ] {
            headers.append(
                HeaderName::from_bytes(name.as_bytes()).unwrap(),
                HeaderValue::from_str(value).unwrap(),
            );
        }
        let forwarded = forwarded_headers(&headers).unwrap();
        let names: Vec<&str> = forwarded.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(
            names,
            [
                "content-type",
                "if-none-match",
                "x-amz-copy-source",
                "x-amz-copy-source-if-match",
                "x-amz-copy-source-range",
                "x-amz-meta-note",
                "x-amz-metadata-directive",
                "x-amz-tagging",
            ]
        );
        let content_type = &forwarded[0].1;
        assert_eq!(content_type, "text/plain; charset=utf-8");
    }

    #[test]
    fn a_list_prefix_must_stay_inside_the_granted_directory() {
        let route = route();
        let list = |query: &str| decide(&route, &Method::GET, "/daimyo-qa", query);
        // No slash after the directory: `users/ada` also names `users/adaX/`.
        for prefix in ["users/ada", "users/adaX/", "users/", ""] {
            let query = format!("list-type=2&prefix={prefix}");
            assert_eq!(list(&query).unwrap_err(), Denial::OutsidePrefix, "{prefix}");
        }
        assert!(list("list-type=2&prefix=users/ada/").is_ok());
        assert!(list("list-type=2&prefix=users/ada/sub/").is_ok());
    }

    #[test]
    fn a_list_prefix_is_decoded_once_before_it_is_granted() {
        let route = route();
        let list = |query: &str| decide(&route, &Method::GET, "/daimyo-qa", query);
        // A client escapes the slash; the decoded prefix is inside the grant.
        assert!(list("list-type=2&prefix=users%2Fada%2F").is_ok());
        // A double escape decodes to a still-encoded prefix: refused.
        assert_eq!(
            list("list-type=2&prefix=users%252Fbob%252F").unwrap_err(),
            Denial::OutsidePrefix
        );
        assert_eq!(
            list("list-type=2&prefix=users%2Fada%2F%2e%2e%2Fbob%2F").unwrap_err(),
            Denial::OutsidePrefix
        );
    }

    #[test]
    fn a_malformed_query_escape_or_a_second_prefix_is_refused() {
        let route = route();
        let list = |query: &str| decide(&route, &Method::GET, "/daimyo-qa", query);
        assert_eq!(
            list("list-type=2&prefix=users%zz").unwrap_err(),
            Denial::Unsupported
        );
        assert_eq!(
            list("list-type=2&prefix=users/ada/&prefix=users/bob/").unwrap_err(),
            Denial::Unsupported
        );
    }

    #[test]
    fn a_key_equal_to_the_directory_and_a_double_slash_bucket_are_refused() {
        let route = route();
        let denial = decide(&route, &Method::PUT, "/daimyo-qa/users/ada", "").unwrap_err();
        assert_eq!(denial, Denial::OutsidePrefix);
        for path in ["//daimyo-qa/users/ada/x", "//daimyo-qa/users/ada/"] {
            assert!(decide(&route, &Method::GET, path, "").is_err(), "{path}");
        }
        assert!(copy(&route, "//daimyo-qa/users/ada/src.txt").is_err());
    }

    #[test]
    fn authorizer_signs_unsigned_payload_with_query_parameters() {
        let cred = AwsCredential {
            key_id: "minioadmin".to_owned(),
            secret_key: "minioadmin".to_owned(),
            token: None,
        };
        let mut req = Request::builder()
            .method(Method::GET)
            .uri("http://s3.example.test:9000/daimyo-qa?list-type=2&continuation-token=1%2Fabc%3D")
            .body(HttpRequestBody::empty())
            .unwrap();
        AwsAuthorizer::new(&cred, "s3", "us-east-1")
            .with_sign_payload(false)
            .try_authorize(&mut req, None)
            .unwrap();
        assert_eq!(
            req.headers().get("x-amz-content-sha256").unwrap(),
            "UNSIGNED-PAYLOAD"
        );
        let auth = req
            .headers()
            .get(header::AUTHORIZATION)
            .unwrap()
            .to_str()
            .unwrap();
        assert!(auth.starts_with("AWS4-HMAC-SHA256 Credential=minioadmin/"));
        assert!(auth.contains("/us-east-1/s3/aws4_request"));
    }

    #[test]
    fn a_key_is_signed_with_each_segment_uri_encoded() {
        assert_eq!(
            canonical_path("daimyo-test", "memory/notes/users/ci:marrow/a.md"),
            "/daimyo-test/memory/notes/users/ci%3Amarrow/a.md"
        );
        assert_eq!(canonical_path("daimyo-test", ""), "/daimyo-test");
        assert_eq!(
            canonical_path("daimyo-test", "a/b-c_d.e~f"),
            "/daimyo-test/a/b-c_d.e~f"
        );
    }

    /// The agent's S3 endpoint never opens `memory/`, read or write, even
    /// when a grant names the prefix: a store's write-back path is the
    /// sidecar's sync alone, under an internal credential (§11c.3).
    #[test]
    fn a_memory_key_is_refused_without_the_sync_credential() {
        let mount = memory_granted_route();
        let memory = memory_section();
        for method in [&Method::PUT, &Method::DELETE, &Method::GET] {
            let path = format!("/daimyo-qa/memory/notes/{method:?}.md");
            assert_eq!(
                decide(&mount, method, &path, "").unwrap_err(),
                Denial::OutsidePrefix,
                "{method} {path}"
            );
            // The agent's spelling of the sync's own request: no credential.
            assert_eq!(
                decide_mounts(&mount, &memory, method, &path, "", &HeaderMap::new()).unwrap_err(),
                Denial::OutsidePrefix,
                "{method} {path} without the credential"
            );
        }
        // A list of the mounted store is the sync's too.
        assert_eq!(
            decide(
                &mount,
                &Method::GET,
                "/daimyo-qa",
                "list-type=2&prefix=memory/notes/"
            )
            .unwrap_err(),
            Denial::OutsidePrefix
        );
        // A wrong credential opens nothing.
        let mut wrong = HeaderMap::new();
        wrong.insert(SYNC_HEADER, HeaderValue::from_static("not-the-token"));
        assert_eq!(
            decide_mounts(
                &mount,
                &memory,
                &Method::PUT,
                "/daimyo-qa/memory/notes/x.md",
                "",
                &wrong
            )
            .unwrap_err(),
            Denial::OutsidePrefix
        );
    }

    /// The credential opens exactly the mounted prefixes at their access, and
    /// nothing else: version bodies and another store stay the engine's
    /// alone, and a read mount is not writable even with it (§11c.3).
    #[test]
    fn the_sync_credential_opens_only_the_mount_prefixes() {
        let mount = memory_granted_route();
        let memory = memory_section();
        let headers = sync_headers(&memory);
        let decided = decide_mounts(
            &mount,
            &memory,
            &Method::PUT,
            "/daimyo-qa/memory/notes/x.md",
            "",
            &headers,
        )
        .unwrap();
        assert_eq!(decided.key, "memory/notes/x.md");
        assert!(decided.write);
        assert!(
            decide_mounts(
                &mount,
                &memory,
                &Method::GET,
                "/daimyo-qa/memory/notes/x.md",
                "",
                &headers
            )
            .is_ok()
        );
        assert!(
            decide_mounts(
                &mount,
                &memory,
                &Method::DELETE,
                "/daimyo-qa/memory/notes/x.md",
                "",
                &headers
            )
            .is_ok()
        );
        assert!(
            decide_mounts(
                &mount,
                &memory,
                &Method::GET,
                "/daimyo-qa",
                "list-type=2&prefix=memory/notes/",
                &headers
            )
            .is_ok()
        );
        // The version bodies and any other store stay closed to it.
        for key in ["memory/.versions/notes/ab12", "memory/other/x.md"] {
            let path = format!("/daimyo-qa/{key}");
            assert_eq!(
                decide_mounts(&mount, &memory, &Method::PUT, &path, "", &headers).unwrap_err(),
                Denial::OutsidePrefix,
                "{key}"
            );
            let listed = format!("list-type=2&prefix={key}/");
            assert_eq!(
                decide_mounts(
                    &mount,
                    &memory,
                    &Method::GET,
                    "/daimyo-qa",
                    &listed,
                    &headers
                )
                .unwrap_err(),
                Denial::OutsidePrefix,
                "listing {key}"
            );
        }
        // A list one level above the mount's directory is refused too.
        assert_eq!(
            decide_mounts(
                &mount,
                &memory,
                &Method::GET,
                "/daimyo-qa",
                "list-type=2&prefix=memory/",
                &headers
            )
            .unwrap_err(),
            Denial::OutsidePrefix
        );
        // A copy source under the mount is readable with it; one under the
        // version prefix is not.
        let mut source = HeaderMap::new();
        source.insert(
            COPY_SOURCE,
            HeaderValue::from_static("/daimyo-qa/memory/notes/src.md"),
        );
        source.insert(
            SYNC_HEADER,
            HeaderValue::from_str(memory.token.expose()).unwrap(),
        );
        assert!(
            authorize(
                &mount,
                Some(&memory),
                &Method::PUT,
                None,
                "/daimyo-qa/memory/notes/dst.md",
                "",
                &source
            )
            .is_ok()
        );
        source.insert(
            COPY_SOURCE,
            HeaderValue::from_static("/daimyo-qa/memory/.versions/notes/ab12"),
        );
        assert!(
            authorize(
                &mount,
                Some(&memory),
                &Method::PUT,
                None,
                "/daimyo-qa/memory/notes/dst.md",
                "",
                &source
            )
            .is_err()
        );
        // A read-only mount reads with the credential but is never writable.
        let mut read = memory_section();
        read.mounts[0].access = MemoryAccess::Read;
        let read_headers = sync_headers(&read);
        assert!(
            decide_mounts(
                &mount,
                &read,
                &Method::GET,
                "/daimyo-qa/memory/notes/x.md",
                "",
                &read_headers
            )
            .is_ok()
        );
        assert_eq!(
            decide_mounts(
                &mount,
                &read,
                &Method::PUT,
                "/daimyo-qa/memory/notes/x.md",
                "",
                &read_headers
            )
            .unwrap_err(),
            Denial::ReadOnly
        );
    }
}
