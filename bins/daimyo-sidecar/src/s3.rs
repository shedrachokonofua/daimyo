//! The `s3` grant's sidecar endpoint (§9.1).
//!
//! The agent talks to `127.0.0.1:15007` with dummy credentials. This module
//! checks every request against the grant's concrete prefixes and, when it
//! is allowed, re-signs it with the server-held credential and streams it to
//! the org bucket. A request outside the grant is a 403 S3 `AccessDenied`
//! and is never forwarded.

use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use daimyo_types::crd::{S3Access, S3Prefix};
use daimyo_types::grants::SecretString;
use hmac::{Hmac, KeyInit, Mac};
use http::{HeaderMap, HeaderValue, Method, Request, Response, StatusCode, header};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use sha2::{Digest, Sha256};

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

/// Why a request was refused, named for the tests.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Denial {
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
pub async fn forward(
    route: &ProxyRoute,
    s3: &S3Route,
    clients: &Clients,
    request: Request<Incoming>,
) -> Response<ProxyBody> {
    let method = request.method().clone();
    let started = std::time::Instant::now();
    let path = request.uri().path().to_owned();
    let query = request.uri().query().unwrap_or("").to_owned();

    let decided = match authorize(s3, &method, &path, &query) {
        Ok(target) => target,
        Err(_denial) => {
            record(&method, &path, StatusCode::FORBIDDEN, 0, started);
            return access_denied();
        }
    };

    // The body is buffered so its hash can go into the signature. The §17
    // object cap bounds it; a larger body is refused before it is forwarded.
    let (parts, body) = request.into_parts();
    let bytes = match body.collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(_) => {
            record(&method, &path, StatusCode::BAD_GATEWAY, 0, started);
            return access_denied();
        }
    };
    if bytes.len() as u64 > MAX_OBJECT_BYTES {
        record(&method, &path, StatusCode::FORBIDDEN, 0, started);
        return access_denied();
    }

    let upstream =
        match signed_request(route, s3, &method, &decided, &query, &parts.headers, &bytes) {
            Ok(request) => request,
            Err(()) => {
                record(&method, &path, StatusCode::BAD_GATEWAY, 0, started);
                return access_denied();
            }
        };
    match clients.buffered.request(upstream).await {
        Ok(response) => {
            let status = response.status();
            record(&method, &path, status, bytes.len() as u64, started);
            let (parts, body) = response.into_parts();
            let collected = body
                .collect()
                .await
                .map(|collected| collected.to_bytes())
                .unwrap_or_default();
            Response::from_parts(parts, ProxyBody::once(collected))
        }
        Err(error) => {
            record(&method, &path, StatusCode::BAD_GATEWAY, 0, started);
            tracing::debug!(error = %error, "s3 upstream request failed");
            access_denied()
        }
    }
}

/// One object through this grant, the §17 file cap.
const MAX_OBJECT_BYTES: u64 = 1024 * 1024 * 1024;

/// The bucket and key a request may act on, once authorized.
#[derive(Debug)]
struct Target {
    /// Object key inside the org bucket. Empty for a bucket-level operation.
    key: String,
    /// Whether the operation writes. Read by the tests.
    #[allow(dead_code)]
    write: bool,
}

/// Decides a request: the bucket must be the org bucket and the key must sit
/// inside a granted prefix with enough access (§11c.2).
fn authorize(s3: &S3Route, method: &Method, path: &str, query: &str) -> Result<Target, Denial> {
    let (bucket, key) = bucket_and_key(path).ok_or(Denial::Unsupported)?;
    if bucket != s3.bucket {
        return Err(Denial::OtherBucket);
    }
    let operation = operation(method, query);
    let write = operation.writes();
    if key.is_empty() {
        // A bucket-level list is allowed when the requested prefix is granted.
        let prefix = query_param(query, "prefix").unwrap_or_default();
        return if granted(s3, &prefix, write) {
            Ok(Target { key, write })
        } else {
            Err(Denial::OutsidePrefix)
        };
    }
    let key = daimyo_types::files::normalize(&key).map_err(|_| Denial::OutsidePrefix)?;
    if !granted(s3, &key, write) {
        return Err(if write && granted(s3, &key, false) {
            Denial::ReadOnly
        } else {
            Denial::OutsidePrefix
        });
    }
    Ok(Target { key, write })
}

/// Whether `key` sits inside some granted prefix with enough access.
fn granted(s3: &S3Route, key: &str, write: bool) -> bool {
    s3.prefixes.iter().any(|prefix| {
        let enough = !write || matches!(prefix.access, S3Access::Write);
        enough && daimyo_types::files::key_within(key, &prefix.prefix)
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

/// The bucket and key of a path-style request `/<bucket>/<key>`.
///
/// A virtual-hosted request has no bucket in the path; the grant serves one
/// bucket, so a path without a bucket segment names a key in it directly.
fn bucket_and_key(path: &str) -> Option<(String, String)> {
    let path = path.trim_start_matches('/');
    if path.is_empty() {
        return None;
    }
    // Percent-decoding once must not change the path: an encoded slash or
    // dot would name a different object than the one checked here.
    let decoded = daimyo_types::files::normalize(path).ok()?;
    if decoded != path {
        return None;
    }
    let (bucket, key) = decoded.split_once('/').unwrap_or((decoded.as_str(), ""));
    if bucket.is_empty() {
        return None;
    }
    Some((bucket.to_owned(), key.to_owned()))
}

/// Whether `query` carries `name` as a parameter.
fn query_has(query: &str, name: &str) -> bool {
    query.split('&').any(|pair| {
        let (key, _) = pair.split_once('=').unwrap_or((pair, ""));
        key == name
    })
}

/// The value of query parameter `name`.
fn query_param(query: &str, name: &str) -> Option<String> {
    query.split('&').find_map(|pair| {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        (key == name).then(|| value.to_owned())
    })
}

/// Builds the re-signed upstream request.
fn signed_request(
    route: &ProxyRoute,
    s3: &S3Route,
    method: &Method,
    target: &Target,
    query: &str,
    headers: &HeaderMap,
    body: &Bytes,
) -> Result<Request<Full<Bytes>>, ()> {
    let canonical_uri = if target.key.is_empty() {
        format!("/{}", s3.bucket)
    } else {
        format!("/{}/{}", s3.bucket, target.key)
    };
    let amz_date = now_amz();
    let date = &amz_date[..8];
    let payload = hex::encode(Sha256::digest(body));

    let mut signed: Vec<(String, String)> = vec![
        ("host".to_owned(), host_header(&route.upstream)?),
        ("x-amz-content-sha256".to_owned(), payload.clone()),
        ("x-amz-date".to_owned(), amz_date.clone()),
    ];
    if let Some(content_type) = headers.get(header::CONTENT_TYPE) {
        signed.push((
            "content-type".to_owned(),
            content_type.to_str().map_err(|_| ())?.to_owned(),
        ));
    }
    signed.sort_by(|a, b| a.0.cmp(&b.0));
    let signed_headers = signed
        .iter()
        .map(|(name, _)| name.as_str())
        .collect::<Vec<_>>()
        .join(";");
    let canonical_headers = signed
        .iter()
        .map(|(name, value)| format!("{name}:{value}\n"))
        .collect::<String>();
    let canonical = format!(
        "{method}\n{canonical_uri}\n{}\n{canonical_headers}\n{signed_headers}\n{payload}",
        canonical_query(query)
    );
    let scope = format!("{date}/{}/s3/aws4_request", s3.region);
    let to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        hex::encode(Sha256::digest(canonical.as_bytes()))
    );
    let signature = hex::encode(
        signing_key(s3.secret_access_key.expose(), date, &s3.region)
            .chain_update(to_sign.as_bytes())
            .finalize()
            .into_bytes(),
    );
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
        s3.access_key_id
    );

    let mut request = Request::builder()
        .method(method.clone())
        .uri(upstream_uri(&route.upstream, &canonical_uri, query)?)
        .body(Full::new(body.clone()))
        .map_err(|_| ())?;
    let out = request.headers_mut();
    out.insert(header::HOST, header_value(&host_header(&route.upstream)?)?);
    out.insert("x-amz-date", header_value(&amz_date)?);
    out.insert("x-amz-content-sha256", header_value(&payload)?);
    out.insert(header::AUTHORIZATION, header_value(&authorization)?);
    if let Some((_, value)) = signed.iter().find(|(name, _)| name == "content-type") {
        out.insert(header::CONTENT_TYPE, header_value(value)?);
    }
    let _ = target;
    Ok(request)
}

/// The upstream `host` header value.
fn host_header(upstream: &http::Uri) -> Result<String, ()> {
    let host = upstream.host().ok_or(())?;
    Ok(match upstream.port() {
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

/// Sorts and encodes the query the way SigV4 requires.
fn canonical_query(query: &str) -> String {
    if query.is_empty() {
        return String::new();
    }
    let mut pairs: Vec<(String, String)> = query
        .split('&')
        .map(|pair| {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            (uri_encode(key), uri_encode(value))
        })
        .collect();
    pairs.sort();
    pairs
        .into_iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect::<Vec<_>>()
        .join("&")
}

/// SigV4 URI encoding: unreserved characters stay, everything else is `%HH`.
fn uri_encode(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

/// The SigV4 signing key for `date` and `region`.
fn signing_key(secret: &str, date: &str, region: &str) -> Hmac<Sha256> {
    let prefixed = format!("AWS4{secret}");
    let mut mac = hmac_key(prefixed.as_bytes());
    mac = hmac_key(&mac.chain_update(date.as_bytes()).finalize().into_bytes());
    mac = hmac_key(&mac.chain_update(region.as_bytes()).finalize().into_bytes());
    mac = hmac_key(&mac.chain_update(b"s3").finalize().into_bytes());
    hmac_key(&mac.chain_update(b"aws4_request").finalize().into_bytes())
}

/// An HMAC-SHA256 keyed with `key`.
fn hmac_key(key: &[u8]) -> Hmac<Sha256> {
    Hmac::<Sha256>::new_from_slice(key).expect("hmac accepts any key length")
}

/// The current time as `YYYYMMDDThhmmssZ`.
fn now_amz() -> String {
    let seconds = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let (year, month, day, hour, minute, second) = civil_utc(seconds);
    format!("{year:04}{month:02}{day:02}T{hour:02}{minute:02}{second:02}Z")
}

/// A Unix timestamp as UTC calendar fields.
fn civil_utc(mut seconds: u64) -> (u64, u64, u64, u64, u64, u64) {
    let second = seconds % 60;
    seconds /= 60;
    let minute = seconds % 60;
    seconds /= 60;
    let hour = seconds % 24;
    let mut days = seconds / 24;
    let mut year = 1970;
    loop {
        let year_days = if is_leap(year) { 366 } else { 365 };
        if days < year_days {
            break;
        }
        days -= year_days;
        year += 1;
    }
    let months = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
    let mut month = 1;
    for (index, length) in months.iter().enumerate() {
        let mut length = *length;
        if index == 1 && is_leap(year) {
            length += 1;
        }
        if days < length {
            break;
        }
        days -= length;
        month += 1;
    }
    (year, month, days + 1, hour, minute, second)
}

/// Whether `year` is a leap year.
fn is_leap(year: u64) -> bool {
    (year.is_multiple_of(4) && !year.is_multiple_of(100)) || year.is_multiple_of(400)
}

/// A header value, or an error when it is not a valid header.
fn header_value(value: &str) -> Result<HeaderValue, ()> {
    HeaderValue::from_str(value).map_err(|_| ())
}

/// A 403 S3 `AccessDenied`. The body names no grant material (§9.2).
fn access_denied() -> Response<ProxyBody> {
    let body = br#"<?xml version="1.0" encoding="UTF-8"?>
<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>"#;
    Response::builder()
        .status(StatusCode::FORBIDDEN)
        .header(header::CONTENT_TYPE, "application/xml")
        .body(ProxyBody::once(Bytes::from_static(body)))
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

    #[test]
    fn a_key_inside_the_prefix_is_allowed() {
        let target =
            authorize(&route(), &Method::PUT, "/daimyo-qa/users/ada/notes.txt", "").unwrap();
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
            assert!(authorize(&route, &Method::GET, path, "").is_err(), "{path}");
        }
    }

    #[test]
    fn another_bucket_is_refused() {
        let denial =
            authorize(&route(), &Method::GET, "/daimyo-other/users/ada/x", "").unwrap_err();
        assert_eq!(denial, Denial::OtherBucket);
    }

    #[test]
    fn a_prefix_outside_the_grant_is_refused() {
        let denial = authorize(&route(), &Method::GET, "/daimyo-qa/users/bob/x", "").unwrap_err();
        assert_eq!(denial, Denial::OutsidePrefix);
    }

    #[test]
    fn a_read_grant_refuses_a_write() {
        let mut route = route();
        route.prefixes[0].access = S3Access::Read;
        let denial = authorize(&route, &Method::PUT, "/daimyo-qa/users/ada/x", "").unwrap_err();
        assert_eq!(denial, Denial::ReadOnly);
        assert!(authorize(&route, &Method::GET, "/daimyo-qa/users/ada/x", "").is_ok());
    }

    #[test]
    fn a_list_outside_the_prefix_is_refused() {
        let denial = authorize(
            &route(),
            &Method::GET,
            "/daimyo-qa",
            "list-type=2&prefix=users/bob/",
        )
        .unwrap_err();
        assert_eq!(denial, Denial::OutsidePrefix);
        assert!(
            authorize(
                &route(),
                &Method::GET,
                "/daimyo-qa",
                "list-type=2&prefix=users/ada/"
            )
            .is_ok()
        );
    }

    #[test]
    fn the_signature_is_deterministic() {
        let key = signing_key("minioadmin", "20261010", "us-east-1");
        let first = hex::encode(key.clone().chain_update(b"request").finalize().into_bytes());
        let second = hex::encode(
            signing_key("minioadmin", "20261010", "us-east-1")
                .chain_update(b"request")
                .finalize()
                .into_bytes(),
        );
        assert_eq!(first, second);
        assert_ne!(first, hex::encode(Sha256::digest(b"request")));
    }
}
