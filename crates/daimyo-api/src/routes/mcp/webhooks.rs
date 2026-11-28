//! MCP Events webhook subscriptions (`events/subscribe`, `events/unsubscribe`),
//! Standard Webhooks HMAC signing, SSRF hardening, endpoint verification, and
//! the background delivery worker ([`McpWebhookWorker`]) (SEP-3415 Beta).

use std::collections::{BTreeMap, HashMap};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use chrono::{DateTime, Utc};
use daimyo_store::LockKey;
use daimyo_store::log_wake::LogWake;
use daimyo_store::mcp_subscriptions::{
    self, McpEventSubscriptionRow, UpsertMcpSubscription, WAKE_TOPIC,
};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use hmac::{Hmac, KeyInit, Mac};
use rand::Rng;
use rmcp::RoleServer;
use rmcp::model::{CustomResult, ErrorCode, ErrorData};
use rmcp::service::RequestContext;
use serde::{Deserialize, Deserializer};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use url::Url;

use super::DaimyoMcp;
use super::events::{
    ERR_FORBIDDEN, EventOccurrence, advance_cursor_for_max_age, authorize_and_resolve,
    decode_cursor, encode_cursor, err_callback_endpoint, err_not_found, err_resource_exhausted,
    err_unsupported, fetch_page, head_sequence, parse_event_spec, validate_mcp_name_header,
};
use crate::state::{ApiState, McpWebhookConfig};

type HmacSha256 = Hmac<Sha256>;

/// Safe SEP-3415 `CallbackEndpointError` reason categories.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CallbackReason {
    ConnectionRefused,
    Timeout,
    TlsError,
    Http4xx,
    Http5xx,
    ChallengeFailed,
}

impl CallbackReason {
    fn as_str(self) -> &'static str {
        match self {
            Self::ConnectionRefused => "connection_refused",
            Self::Timeout => "timeout",
            Self::TlsError => "tls_error",
            Self::Http4xx => "http_4xx",
            Self::Http5xx => "http_5xx",
            Self::ChallengeFailed => "challenge_failed",
        }
    }
}

/// Custom deserializer that distinguishes an absent JSON field (`None`) from an
/// explicit `null` (`Some(None)`) or an integer (`Some(Some(ms))`).
fn deserialize_optional_nullable_u64<'de, D>(
    deserializer: D,
) -> Result<Option<Option<u64>>, D::Error>
where
    D: Deserializer<'de>,
{
    Ok(Some(Option::<u64>::deserialize(deserializer)?))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SubscribeDelivery {
    mode: String,
    url: String,
    secret: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SubscribeEventsParams {
    name: String,
    #[serde(default = "empty_object")]
    arguments: Value,
    delivery: SubscribeDelivery,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default)]
    max_age_ms: Option<u64>,
    #[serde(default, deserialize_with = "deserialize_optional_nullable_u64")]
    ttl_ms: Option<Option<u64>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UnsubscribeDelivery {
    url: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UnsubscribeEventsParams {
    name: String,
    #[serde(default = "empty_object")]
    arguments: Value,
    delivery: UnsubscribeDelivery,
}

fn empty_object() -> Value {
    json!({})
}

/// SEP-3415 `events/subscribe`.
pub(super) async fn handle_subscribe(
    mcp: &DaimyoMcp,
    params: Option<Value>,
    context: RequestContext<RoleServer>,
) -> Result<CustomResult, ErrorData> {
    let raw =
        params.ok_or_else(|| ErrorData::invalid_params("missing events/subscribe params", None))?;
    let parsed: SubscribeEventsParams = serde_json::from_value(raw).map_err(|err| {
        ErrorData::invalid_params(format!("invalid events/subscribe params: {err}"), None)
    })?;
    validate_mcp_name_header(&context, "events/subscribe", &parsed.name)?;

    if parsed.delivery.mode != "webhook" {
        return Err(err_unsupported(
            "delivery.mode",
            Value::String(parsed.delivery.mode),
        ));
    }

    let url = validate_webhook_url(&parsed.delivery.url)?;
    validate_webhook_secret(&parsed.delivery.secret)?;

    let spec = parse_event_spec(&parsed.name, parsed.arguments.clone())?;
    let (state, principal) = mcp.parts();
    let cfg = state.mcp_webhooks();
    let expires_at = negotiate_ttl(parsed.ttl_ms, cfg)?;

    let source = authorize_and_resolve(state, principal, &spec).await?;
    let kind = source.cursor_kind();
    let target = source.cursor_target();

    let canonical_args = canonical_json(&parsed.arguments);
    let org_id = principal.org().as_str();
    let principal_sub = principal.sub();
    let sub_id = deterministic_subscription_id(
        org_id,
        &principal_sub,
        url.as_str(),
        &parsed.name,
        &canonical_args,
    );

    // Check existing subscription and enforce per-principal quota for new subscriptions.
    let existing = {
        let mut tx = state
            .store()
            .engine_tx()
            .await
            .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?;
        let existing = mcp_subscriptions::get_by_key(
            &mut tx,
            org_id,
            &principal_sub,
            url.as_str(),
            &parsed.name,
            &canonical_args,
        )
        .await
        .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?;
        if existing.is_none() {
            let count = mcp_subscriptions::count_for_principal(&mut tx, org_id, &principal_sub)
                .await
                .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?;
            if usize::try_from(count).unwrap_or(usize::MAX) >= cfg.max_subscriptions_per_principal {
                return Err(err_resource_exhausted(
                    "subscriptions",
                    cfg.max_subscriptions_per_principal,
                ));
            }
        }
        existing
    };

    // Mandatory endpoint verification BEFORE persisting/activating the subscription.
    verify_endpoint(state, principal, &url, &sub_id, &parsed.delivery.secret).await?;

    // Determine cursor and truncation per SEP-3415:
    // - If `cursor` provided: validate, apply `maxAgeMs` floor, and reposition.
    // - If `cursor` omitted/null on refresh: keep existing cursor without repositioning.
    // - If `cursor` omitted/null on new subscription: start from current head.
    let (initial_cursor, reposition_cursor, truncated) = match parsed.cursor.as_deref() {
        Some(raw_cursor) => {
            let after_seq = decode_cursor(raw_cursor, kind, &target)?;
            let (effective_seq, truncated) =
                advance_cursor_for_max_age(state, principal, &source, after_seq, parsed.max_age_ms)
                    .await?;
            let encoded = encode_cursor(kind, &target, effective_seq);
            (encoded.clone(), Some(encoded), truncated)
        }
        None => {
            if let Some(ref row) = existing {
                (row.cursor.clone(), None, false)
            } else {
                let head = head_sequence(state, &source).await?;
                (encode_cursor(kind, &target, head), None, false)
            }
        }
    };

    let principal_json = serde_json::to_value(principal).map_err(|err| {
        ErrorData::internal_error(format!("principal serialization: {err}"), None)
    })?;
    let secret_grace_until = Utc::now()
        + chrono::Duration::from_std(cfg.secret_rotation_grace)
            .unwrap_or_else(|_| chrono::Duration::minutes(5));

    let mut tx = state
        .store()
        .engine_tx()
        .await
        .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?;
    let outcome = mcp_subscriptions::upsert(
        &mut tx,
        &UpsertMcpSubscription {
            id: sub_id,
            org_id: org_id.to_owned(),
            principal_sub,
            principal_json,
            callback_url: url.to_string(),
            event_name: parsed.name,
            arguments: parsed.arguments,
            canonical_args,
            secret: parsed.delivery.secret,
            secret_grace_until,
            initial_cursor,
            reposition_cursor,
            expires_at,
        },
    )
    .await
    .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?;
    tx.commit()
        .await
        .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?;

    let sub = outcome.subscription;
    let mut body = serde_json::Map::new();
    body.insert("resultType".to_owned(), json!("complete"));
    body.insert("id".to_owned(), json!(sub.id));
    body.insert(
        "refreshBefore".to_owned(),
        match sub.expires_at {
            Some(ts) => json!(ts.to_rfc3339()),
            None => Value::Null,
        },
    );
    body.insert("cursor".to_owned(), json!(sub.cursor));
    body.insert("truncated".to_owned(), json!(truncated));

    if let Some(prior) = outcome.prior_status {
        let mut status = serde_json::Map::new();
        status.insert("active".to_owned(), json!(prior.active));
        status.insert(
            "lastDeliveryAt".to_owned(),
            match prior.last_delivery_at {
                Some(ts) => json!(ts.to_rfc3339()),
                None => Value::Null,
            },
        );
        status.insert(
            "lastError".to_owned(),
            match prior.last_error {
                Some(err) => json!(err),
                None => Value::Null,
            },
        );
        if let Some(failed_since) = prior.failed_since {
            status.insert("failedSince".to_owned(), json!(failed_since.to_rfc3339()));
        }
        body.insert("deliveryStatus".to_owned(), Value::Object(status));
    }

    Ok(CustomResult::new(Value::Object(body)))
}

/// SEP-3415 `events/unsubscribe`.
pub(super) async fn handle_unsubscribe(
    mcp: &DaimyoMcp,
    params: Option<Value>,
    context: RequestContext<RoleServer>,
) -> Result<CustomResult, ErrorData> {
    let raw = params
        .ok_or_else(|| ErrorData::invalid_params("missing events/unsubscribe params", None))?;
    let parsed: UnsubscribeEventsParams = serde_json::from_value(raw).map_err(|err| {
        ErrorData::invalid_params(format!("invalid events/unsubscribe params: {err}"), None)
    })?;
    validate_mcp_name_header(&context, "events/unsubscribe", &parsed.name)?;

    let url = validate_webhook_url(&parsed.delivery.url)?;
    let _spec = parse_event_spec(&parsed.name, parsed.arguments.clone())?;
    let canonical_args = canonical_json(&parsed.arguments);

    let (state, principal) = mcp.parts();
    let mut tx = state
        .store()
        .engine_tx()
        .await
        .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?;
    let removed = mcp_subscriptions::delete_by_key(
        &mut tx,
        principal.org().as_str(),
        &principal.sub(),
        url.as_str(),
        &parsed.name,
        &canonical_args,
    )
    .await
    .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?;
    tx.commit()
        .await
        .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?;

    if removed.is_none() {
        return Err(err_not_found(
            "no matching webhook subscription found",
            "subscription",
        ));
    }

    Ok(CustomResult::new(json!({ "resultType": "complete" })))
}

/// Canonical compact JSON with recursively sorted object keys.
pub(super) fn canonical_json(value: &Value) -> String {
    let normalized = sort_json(value);
    serde_json::to_string(&normalized).expect("normalized JSON serializes")
}

fn sort_json(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let sorted: BTreeMap<String, Value> =
                map.iter().map(|(k, v)| (k.clone(), sort_json(v))).collect();
            let mut out = serde_json::Map::new();
            for (k, v) in sorted {
                out.insert(k, v);
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.iter().map(sort_json).collect()),
        other => other.clone(),
    }
}

/// Deterministic subscription ID (`sub_<16 hex of sha256>`).
pub(super) fn deterministic_subscription_id(
    org: &str,
    principal_sub: &str,
    callback_url: &str,
    event_name: &str,
    canonical_args: &str,
) -> String {
    let mut hasher = Sha256::new();
    for part in [org, principal_sub, callback_url, event_name, canonical_args] {
        hasher.update((part.len() as u64).to_le_bytes());
        hasher.update(part.as_bytes());
    }
    let hex_digest = hex::encode(hasher.finalize());
    format!("sub_{}", &hex_digest[..16])
}

/// Validates a webhook callback URL: must be valid `https://`, non-empty host,
/// no embedded userinfo, and no fragment.
pub(super) fn validate_webhook_url(raw: &str) -> Result<Url, ErrorData> {
    let url = Url::parse(raw)
        .map_err(|err| ErrorData::invalid_params(format!("invalid delivery.url: {err}"), None))?;
    if url.scheme() != "https" {
        return Err(ErrorData::invalid_params(
            "delivery.url must use the https:// scheme",
            None,
        ));
    }
    if url.host_str().is_none_or(str::is_empty) {
        return Err(ErrorData::invalid_params(
            "delivery.url must include a host",
            None,
        ));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(ErrorData::invalid_params(
            "delivery.url must not contain credentials",
            None,
        ));
    }
    if url.fragment().is_some() {
        return Err(ErrorData::invalid_params(
            "delivery.url must not contain a fragment",
            None,
        ));
    }
    Ok(url)
}

/// Validates a Standard Webhooks secret: `whsec_` prefix + standard base64
/// decoding to `24..=64` raw bytes.
pub(super) fn validate_webhook_secret(secret: &str) -> Result<Vec<u8>, ErrorData> {
    let Some(b64) = secret.strip_prefix("whsec_") else {
        return Err(ErrorData::invalid_params(
            "delivery.secret must start with 'whsec_'",
            None,
        ));
    };
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(b64)
        .map_err(|_| {
            ErrorData::invalid_params("delivery.secret must be valid base64 after 'whsec_'", None)
        })?;
    if !(24..=64).contains(&decoded.len()) {
        return Err(ErrorData::invalid_params(
            format!(
                "delivery.secret decoded length must be 24..=64 bytes, got {}",
                decoded.len()
            ),
            None,
        ));
    }
    Ok(decoded)
}

/// Negotiates subscription expiration from `ttlMs`:
/// - `None` (field absent): server default TTL
/// - `Some(None)` (explicit `null`): no expiry if allowed, else `Unsupported (-32026)`
/// - `Some(Some(ms))`: positive integer clamped to `[min_ttl, max_ttl]`
pub(super) fn negotiate_ttl(
    requested: Option<Option<u64>>,
    cfg: &McpWebhookConfig,
) -> Result<Option<DateTime<Utc>>, ErrorData> {
    let duration = match requested {
        None => cfg.default_ttl,
        Some(None) => {
            if cfg.allow_no_expiry {
                return Ok(None);
            }
            return Err(err_unsupported("noExpiry", Value::Null));
        }
        Some(Some(0)) => {
            return Err(ErrorData::invalid_params(
                "ttlMs must be a positive integer or null",
                None,
            ));
        }
        Some(Some(ms)) => Duration::from_millis(ms).clamp(cfg.min_ttl, cfg.max_ttl),
    };
    let delta = chrono::Duration::from_std(duration).unwrap_or_else(|_| chrono::Duration::hours(1));
    Ok(Some(Utc::now() + delta))
}

/// Computes Standard Webhooks `webhook-signature` header value (`v1,<b64>`,
/// space-separated when dual-signing during secret rotation).
pub(super) fn sign_webhook(
    webhook_id: &str,
    timestamp: i64,
    raw_body: &[u8],
    secrets: &[&str],
) -> Result<String, ErrorData> {
    let prefix = format!("{webhook_id}.{timestamp}.");
    let mut parts = Vec::with_capacity(secrets.len());
    for secret in secrets {
        let key_bytes = validate_webhook_secret(secret)?;
        let mut mac = HmacSha256::new_from_slice(&key_bytes)
            .map_err(|_| ErrorData::internal_error("invalid HMAC key", None))?;
        mac.update(prefix.as_bytes());
        mac.update(raw_body);
        let sig = base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes());
        parts.push(format!("v1,{sig}"));
    }
    Ok(parts.join(" "))
}

/// Constant-time byte-slice comparison for challenge verification.
pub(super) fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Returns `true` if `ip` falls in any IANA special-purpose / non-globally-routable
/// IPv4 or IPv6 range (SSRF blocklist).
pub(super) fn is_blocked_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_blocked_ipv4(v4),
        IpAddr::V6(v6) => is_blocked_ipv6(v6),
    }
}

fn is_blocked_ipv4(ip: Ipv4Addr) -> bool {
    let n = u32::from(ip);
    // 0.0.0.0/8 (this host)
    (n >> 24) == 0
        // 10.0.0.0/8 (RFC 1918)
        || (n >> 24) == 10
        // 100.64.0.0/10 (RFC 6598 CGNAT)
        || (n >> 22) == (100u32 << 2 | 1)
        // 127.0.0.0/8 (loopback)
        || (n >> 24) == 127
        // 169.254.0.0/16 (link-local / cloud metadata)
        || (n >> 16) == ((169u32 << 8) | 254)
        // 172.16.0.0/12 (RFC 1918)
        || (n >> 20) == ((172u32 << 4) | 1)
        // 192.0.0.0/24 (IETF protocol assignments)
        || (n >> 8) == (192u32 << 16)
        // 192.0.2.0/24 (TEST-NET-1)
        || (n >> 8) == ((192u32 << 16) | 2)
        // 192.88.99.0/24 (6to4 relay anycast, deprecated)
        || (n >> 8) == ((192u32 << 16) | (88 << 8) | 99)
        // 192.168.0.0/16 (RFC 1918)
        || (n >> 16) == ((192u32 << 8) | 168)
        // 198.18.0.0/15 (benchmarking)
        || (n >> 17) == ((198u32 << 7) | 9)
        // 198.51.100.0/24 (TEST-NET-2)
        || (n >> 8) == ((198u32 << 16) | (51 << 8) | 100)
        // 203.0.113.0/24 (TEST-NET-3)
        || (n >> 8) == ((203u32 << 16) | 113)
        // 224.0.0.0/4 (multicast) and 240.0.0.0/4 (reserved + 255.255.255.255 broadcast)
        || (n >> 28) >= 14
}

fn is_blocked_ipv6(ip: Ipv6Addr) -> bool {
    if ip.is_unspecified() || ip.is_loopback() || ip.is_multicast() {
        return true;
    }
    if let Some(v4) = ip.to_ipv4_mapped() {
        return is_blocked_ipv4(v4);
    }
    let segs = ip.segments();
    // 64:ff9b::/96 (NAT64 well-known prefix) and 64:ff9b:1::/48 (local-use NAT64)
    if segs[0] == 0x0064 && segs[1] == 0xff9b {
        return true;
    }
    // 100::/64 (discard-only)
    if segs[0] == 0x0100 && segs[1] == 0 && segs[2] == 0 && segs[3] == 0 {
        return true;
    }
    // 2001::/23 (IETF protocol assignments: Teredo, benchmarking, etc.)
    if segs[0] == 0x2001 && (segs[1] & 0xfe00) == 0x0000 {
        return true;
    }
    // 2001:db8::/32 (documentation)
    if segs[0] == 0x2001 && segs[1] == 0x0db8 {
        return true;
    }
    // fc00::/7 (unique local addresses)
    if (segs[0] & 0xfe00) == 0xfc00 {
        return true;
    }
    // fe80::/10 (link-local)
    if (segs[0] & 0xffc0) == 0xfe80 {
        return true;
    }
    false
}

/// Matches a hostname against an exact host or `*.suffix` wildcard pattern (case-insensitive).
pub(super) fn host_matches_pattern(host: &str, pattern: &str) -> bool {
    let host = host.trim().trim_end_matches('.').to_ascii_lowercase();
    let pattern = pattern.trim().trim_end_matches('.').to_ascii_lowercase();
    if pattern.is_empty() {
        return false;
    }
    if let Some(suffix) = pattern.strip_prefix("*.") {
        // Must match a subdomain label boundary (`foo.home.shdr.ch`), not `evilhome.shdr.ch`.
        host.len() > suffix.len() + 1
            && host.ends_with(suffix)
            && host.as_bytes()[host.len() - suffix.len() - 1] == b'.'
    } else {
        host == pattern
    }
}

fn is_verification_allowlisted(cfg: &McpWebhookConfig, host: &str) -> bool {
    cfg.allowed_hosts
        .iter()
        .any(|pattern| host_matches_pattern(host, pattern))
}

fn is_private_ip_allowed(cfg: &McpWebhookConfig, host: &str) -> bool {
    cfg.allow_private_hosts
        || cfg
            .private_allowed_hosts
            .iter()
            .any(|pattern| host_matches_pattern(host, pattern))
}

/// Checks whether a webhook URL's path falls under a receiver prefix from
/// `/.well-known/mcp-webhook-receiver.json` on a path-segment boundary.
pub(super) fn path_matches_receiver_prefix(path: &str, prefix: &str) -> bool {
    if !prefix.starts_with('/') {
        return false;
    }
    if prefix == "/" {
        return path.starts_with('/');
    }
    let normalized = prefix.trim_end_matches('/');
    path == normalized
        || path
            .strip_prefix(normalized)
            .is_some_and(|rest| rest.starts_with('/'))
}

/// Resolves DNS for `url`, validates every resolved IP against the SSRF
/// blocklist (unless private IPs are explicitly permitted for `host`), and
/// constructs a `reqwest::Client` pinned to the validated IP with redirects disabled.
async fn build_pinned_client(
    url: &Url,
    cfg: &McpWebhookConfig,
) -> Result<reqwest::Client, CallbackReason> {
    let host = url.host_str().ok_or(CallbackReason::ConnectionRefused)?;
    let port = url.port_or_known_default().unwrap_or(443);
    let allow_private = is_private_ip_allowed(cfg, host);

    let addrs: Vec<SocketAddr> =
        if let Ok(ip) = IpAddr::from_str(host.trim_matches(|c| c == '[' || c == ']')) {
            vec![SocketAddr::new(ip, port)]
        } else {
            tokio::net::lookup_host((host, port))
                .await
                .map_err(|_| CallbackReason::ConnectionRefused)?
                .collect()
        };

    if addrs.is_empty() {
        return Err(CallbackReason::ConnectionRefused);
    }
    if !allow_private && addrs.iter().any(|addr| is_blocked_ip(addr.ip())) {
        return Err(CallbackReason::ConnectionRefused);
    }

    let pinned = addrs[0];
    let mut builder = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(cfg.delivery_timeout)
        .resolve(host, pinned);
    if let Some(pem) = &cfg.extra_ca_pem {
        let cert = reqwest::Certificate::from_pem(pem).map_err(|_| CallbackReason::TlsError)?;
        builder = builder.add_root_certificate(cert);
    }
    builder.build().map_err(|_| CallbackReason::TlsError)
}

fn classify_reqwest_error(err: &reqwest::Error) -> CallbackReason {
    if err.is_timeout() {
        return CallbackReason::Timeout;
    }
    let msg = err.to_string().to_ascii_lowercase();
    if msg.contains("tls")
        || msg.contains("ssl")
        || msg.contains("certificate")
        || msg.contains("handshake")
        || msg.contains("invalidpeer")
    {
        return CallbackReason::TlsError;
    }
    CallbackReason::ConnectionRefused
}

fn random_hex(bytes: usize) -> String {
    let mut buf = vec![0u8; bytes];
    rand::rng().fill_bytes(&mut buf);
    hex::encode(buf)
}

/// Runs SEP-3415 mandatory endpoint verification before subscription activation:
/// 0. Cached `(org, principal, callback_url)` verification in Postgres;
/// 1. Allowlist match (`config.allowed_hosts`);
/// 2. `https://<origin>/.well-known/mcp-webhook-receiver.json` prefix check;
/// 3. Signed `{"type":"verification","challenge":"<nonce>"}` POST echoing `{"challenge":"<nonce>"}`.
async fn verify_endpoint(
    state: &ApiState,
    principal: &Principal,
    url: &Url,
    subscription_id: &str,
    secret: &str,
) -> Result<(), ErrorData> {
    let cfg = state.mcp_webhooks();
    let host = url
        .host_str()
        .ok_or_else(|| ErrorData::invalid_params("delivery.url missing host", None))?;

    // Step 0: Check DB verification cache.
    {
        let mut tx = state
            .store()
            .engine_tx()
            .await
            .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?;
        if mcp_subscriptions::is_endpoint_verified(
            &mut tx,
            principal.org().as_str(),
            &principal.sub(),
            url.as_str(),
        )
        .await
        .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?
        {
            return Ok(());
        }
    }

    // Step 1 (a): Operator allowlist bypasses active handshake, still enforcing SSRF IP check.
    if is_verification_allowlisted(cfg, host) {
        build_pinned_client(url, cfg)
            .await
            .map_err(|reason| err_callback_endpoint(reason.as_str()))?;
        return Ok(());
    }

    // Build SSRF-hardened pinned client once for well-known + challenge on the same origin.
    let client = build_pinned_client(url, cfg)
        .await
        .map_err(|reason| err_callback_endpoint(reason.as_str()))?;

    let cache_until = Utc::now()
        + chrono::Duration::from_std(cfg.verification_cache_ttl)
            .unwrap_or_else(|_| chrono::Duration::hours(24));

    // Step 2 (b): Check `/.well-known/mcp-webhook-receiver.json`.
    if let Ok(mut wk_url) = Url::parse(&format!("{}://{}", url.scheme(), host)) {
        if let Some(port) = url.port() {
            let _ = wk_url.set_port(Some(port));
        }
        wk_url.set_path("/.well-known/mcp-webhook-receiver.json");
        if let Ok(resp) = client.get(wk_url).send().await
            && resp.status().is_success()
            && let Ok(doc) = resp.json::<Value>().await
            && let Some(receivers) = doc.get("receivers").and_then(Value::as_array)
        {
            let matched = receivers
                .iter()
                .filter_map(Value::as_str)
                .any(|prefix| path_matches_receiver_prefix(url.path(), prefix));
            if matched {
                record_verification_cache(state, principal, url.as_str(), cache_until).await?;
                return Ok(());
            }
        }
    }

    // Step 3 (c): Signed challenge verification POST.
    let challenge = random_hex(32);
    let body = serde_json::to_vec(&json!({
        "type": "verification",
        "challenge": challenge,
    }))
    .expect("challenge JSON serializes");
    let webhook_id = format!("msg_verification_{}", random_hex(12));
    let timestamp = Utc::now().timestamp();
    let signature = sign_webhook(&webhook_id, timestamp, &body, &[secret])?;

    let resp = client
        .post(url.clone())
        .header("Content-Type", "application/json")
        .header("webhook-id", &webhook_id)
        .header("webhook-timestamp", timestamp.to_string())
        .header("webhook-signature", &signature)
        .header("X-MCP-Subscription-Id", subscription_id)
        .body(body)
        .send()
        .await
        .map_err(|err| err_callback_endpoint(classify_reqwest_error(&err).as_str()))?;

    let status = resp.status();
    if status.is_client_error() {
        return Err(err_callback_endpoint(CallbackReason::Http4xx.as_str()));
    }
    if status.is_server_error() || !status.is_success() {
        return Err(err_callback_endpoint(CallbackReason::Http5xx.as_str()));
    }

    let payload: Value = resp
        .json()
        .await
        .map_err(|_| err_callback_endpoint(CallbackReason::ChallengeFailed.as_str()))?;
    let echoed = payload
        .get("challenge")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if !constant_time_eq(echoed.as_bytes(), challenge.as_bytes()) {
        return Err(err_callback_endpoint(
            CallbackReason::ChallengeFailed.as_str(),
        ));
    }

    record_verification_cache(state, principal, url.as_str(), cache_until).await?;
    Ok(())
}

async fn record_verification_cache(
    state: &ApiState,
    principal: &Principal,
    url: &str,
    expires_at: DateTime<Utc>,
) -> Result<(), ErrorData> {
    let mut tx = state
        .store()
        .engine_tx()
        .await
        .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?;
    mcp_subscriptions::record_endpoint_verified(
        &mut tx,
        principal.org().as_str(),
        &principal.sub(),
        url,
        expires_at,
    )
    .await
    .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?;
    tx.commit()
        .await
        .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?;
    Ok(())
}

/// Per-subscription in-memory retry tracker (watermarks stay in Postgres).
#[derive(Clone, Debug)]
struct RetryEntry {
    seq: i64,
    attempts: u32,
    next_attempt_at: tokio::time::Instant,
}

/// Background worker that delivers SEP-3415 webhook events across all orgs
/// under [`LockKey::McpWebhooks`] so only one replica dispatches at a time.
pub struct McpWebhookWorker {
    state: Arc<ApiState>,
    retries: Mutex<HashMap<String, RetryEntry>>,
}

impl McpWebhookWorker {
    /// Creates a new webhook delivery worker backed by `state`.
    pub fn new(state: Arc<ApiState>) -> Self {
        Self {
            state,
            retries: Mutex::new(HashMap::new()),
        }
    }

    /// Runs the singleton delivery loop until `shutdown` is cancelled.
    pub async fn run(&self, shutdown: CancellationToken) {
        let store = self.state.store();
        let poll_interval = self.state.mcp_webhooks().worker_poll_interval;
        while !shutdown.is_cancelled() {
            let guard = match store.try_advisory_lock(LockKey::McpWebhooks).await {
                Ok(Some(guard)) => guard,
                Ok(None) => {
                    tokio::select! {
                        () = shutdown.cancelled() => return,
                        () = tokio::time::sleep(Duration::from_secs(2)) => continue,
                    }
                }
                Err(err) => {
                    tracing::warn!(error = %err, "mcp webhook lock acquire failed");
                    tokio::select! {
                        () = shutdown.cancelled() => return,
                        () = tokio::time::sleep(Duration::from_secs(2)) => continue,
                    }
                }
            };

            let mut wake_subs = LogWake::work(store, WAKE_TOPIC);
            let mut wake_outbox = LogWake::work(store, "outbox");

            loop {
                if let Err(err) = self.poll_once().await {
                    tracing::warn!(error = ?err, "mcp webhook delivery pass failed");
                }
                tokio::select! {
                    biased;
                    () = shutdown.cancelled() => {
                        let _ = guard.release().await;
                        return;
                    }
                    () = guard.lost() => {
                        tracing::warn!("mcp webhook advisory lock lost; reacquiring");
                        break;
                    }
                    () = wake_subs.changed() => {
                        wake_subs.drain();
                    }
                    () = wake_outbox.changed() => {
                        wake_outbox.drain();
                    }
                    () = tokio::time::sleep(poll_interval) => {}
                }
            }
        }
    }

    /// Executes one full delivery pass: reaps expired subscriptions and
    /// delivers pending occurrences for every active subscription.
    pub async fn poll_once(&self) -> Result<(), Problem> {
        let store = self.state.store();
        let active_subs = {
            let mut tx = store.engine_tx().await.map_err(|err| {
                Problem::new(ProblemKind::Unavailable).with_detail(err.to_string())
            })?;
            let _ = mcp_subscriptions::reap_expired(&mut tx)
                .await
                .map_err(|err| {
                    Problem::new(ProblemKind::Unavailable).with_detail(err.to_string())
                })?;
            let subs = mcp_subscriptions::list_active(&mut tx)
                .await
                .map_err(|err| {
                    Problem::new(ProblemKind::Unavailable).with_detail(err.to_string())
                })?;
            tx.commit().await.map_err(|err| {
                Problem::new(ProblemKind::Unavailable).with_detail(err.to_string())
            })?;
            subs
        };

        for sub in active_subs {
            self.process_subscription(sub).await;
        }
        Ok(())
    }

    async fn process_subscription(&self, sub: McpEventSubscriptionRow) {
        // Respect per-subscription retry backoff before hitting DB/network again.
        {
            let retries = self.retries.lock().await;
            if let Some(entry) = retries.get(&sub.id)
                && tokio::time::Instant::now() < entry.next_attempt_at
            {
                return;
            }
        }

        let Ok(principal) = serde_json::from_value::<Principal>(sub.principal_json.clone()) else {
            tracing::warn!(subscription_id = %sub.id, "corrupt principal_json on webhook subscription");
            return;
        };
        let Ok(spec) = parse_event_spec(&sub.event_name, sub.arguments.clone()) else {
            return;
        };

        // Re-verify Cedar authorization; revoke subscription with `terminated` if denied.
        let source = match authorize_and_resolve(&self.state, &principal, &spec).await {
            Ok(source) => source,
            Err(err) if err.code == ErrorCode(ERR_FORBIDDEN) => {
                let _ = self
                    .send_control_envelope(
                        &sub,
                        "terminated",
                        json!({
                            "type": "terminated",
                            "error": {
                                "code": err.code.0,
                                "message": err.message,
                                "data": err.data,
                            }
                        }),
                    )
                    .await;
                if let Ok(mut tx) = self.state.store().engine_tx().await {
                    let _ = mcp_subscriptions::delete_by_id(&mut tx, &sub.id).await;
                    let _ = tx.commit().await;
                }
                self.retries.lock().await.remove(&sub.id);
                return;
            }
            Err(_) => return,
        };

        let kind = source.cursor_kind();
        let target = source.cursor_target();
        let Ok(after_seq) = decode_cursor(&sub.cursor, kind, &target) else {
            return;
        };

        let Ok(page) = fetch_page(&self.state, &principal, &source, after_seq, None, 50).await
        else {
            return;
        };

        if page.events.is_empty() {
            if page.cursor_seq > after_seq {
                let next_cursor = encode_cursor(kind, &target, page.cursor_seq);
                if let Ok(mut tx) = self.state.store().engine_tx().await {
                    let _ = mcp_subscriptions::advance_cursor(&mut tx, &sub.id, &next_cursor).await;
                    let _ = tx.commit().await;
                }
            }
            return;
        }

        for occ in page.events {
            let next_cursor = encode_cursor(kind, &target, occ.seq);
            match self.deliver_occurrence(&sub, &occ, &next_cursor).await {
                DeliveryOutcome::Delivered => {
                    self.retries.lock().await.remove(&sub.id);
                    if let Ok(mut tx) = self.state.store().engine_tx().await {
                        let _ = mcp_subscriptions::record_delivery_success(
                            &mut tx,
                            &sub.id,
                            &next_cursor,
                            Utc::now(),
                        )
                        .await;
                        let _ = tx.commit().await;
                    }
                }
                DeliveryOutcome::NonRetryable => {
                    // 410 Gone or 413 Payload Too Large: abandon occurrence without failing/suspending.
                    self.retries.lock().await.remove(&sub.id);
                    if let Ok(mut tx) = self.state.store().engine_tx().await {
                        let _ =
                            mcp_subscriptions::advance_cursor(&mut tx, &sub.id, &next_cursor).await;
                        let _ = tx.commit().await;
                    }
                }
                DeliveryOutcome::Failed(reason) => {
                    self.handle_delivery_failure(&sub, occ.seq, &next_cursor, reason)
                        .await;
                    break;
                }
            }
        }
    }

    async fn handle_delivery_failure(
        &self,
        sub: &McpEventSubscriptionRow,
        seq: i64,
        next_cursor: &str,
        reason: CallbackReason,
    ) {
        let cfg = self.state.mcp_webhooks();
        let now = Utc::now();
        let suspend = sub.failed_since.is_some_and(|since| {
            let elapsed = now.signed_duration_since(since);
            elapsed.to_std().is_ok_and(|d| d >= cfg.suspend_after)
        });

        let attempts = {
            let mut retries = self.retries.lock().await;
            let entry = retries.entry(sub.id.clone()).or_insert(RetryEntry {
                seq,
                attempts: 0,
                next_attempt_at: tokio::time::Instant::now(),
            });
            if entry.seq != seq {
                entry.seq = seq;
                entry.attempts = 0;
            }
            entry.attempts += 1;
            let shift = (entry.attempts.saturating_sub(1)).min(10);
            let backoff = cfg.retry_base_backoff.saturating_mul(1u32 << shift);
            entry.next_attempt_at = tokio::time::Instant::now() + backoff;
            entry.attempts
        };

        if let Ok(mut tx) = self.state.store().engine_tx().await {
            let _ = mcp_subscriptions::record_delivery_failure(
                &mut tx,
                &sub.id,
                reason.as_str(),
                now,
                suspend,
            )
            .await;
            if !suspend && attempts >= cfg.max_event_attempts {
                let _ = mcp_subscriptions::advance_cursor(&mut tx, &sub.id, next_cursor).await;
            }
            let _ = tx.commit().await;
        }

        if suspend {
            self.retries.lock().await.remove(&sub.id);
        } else if attempts >= cfg.max_event_attempts {
            self.retries.lock().await.remove(&sub.id);
            let _ = self
                .send_control_envelope(
                    sub,
                    "gap",
                    json!({
                        "type": "gap",
                        "reason": "delivery_failed",
                        "cursor": next_cursor,
                    }),
                )
                .await;
        }
    }

    async fn deliver_occurrence(
        &self,
        sub: &McpEventSubscriptionRow,
        occ: &EventOccurrence,
        cursor: &str,
    ) -> DeliveryOutcome {
        let Ok(url) = Url::parse(&sub.callback_url) else {
            return DeliveryOutcome::Failed(CallbackReason::ConnectionRefused);
        };
        let cfg = self.state.mcp_webhooks();
        let client = match build_pinned_client(&url, cfg).await {
            Ok(client) => client,
            Err(reason) => return DeliveryOutcome::Failed(reason),
        };
        let body =
            serde_json::to_vec(&occ.to_delivered_json(cursor)).expect("occurrence JSON serializes");
        let webhook_id = format!("msg_{}", ulid::Ulid::generate());
        let timestamp = Utc::now().timestamp();
        let secrets = active_signing_secrets(sub, Utc::now());
        let Ok(signature) = sign_webhook(&webhook_id, timestamp, &body, &secrets) else {
            return DeliveryOutcome::Failed(CallbackReason::ChallengeFailed);
        };

        let resp = match client
            .post(url)
            .header("Content-Type", "application/json")
            .header("webhook-id", &webhook_id)
            .header("webhook-timestamp", timestamp.to_string())
            .header("webhook-signature", &signature)
            .header("X-MCP-Subscription-Id", &sub.id)
            .body(body)
            .send()
            .await
        {
            Ok(resp) => resp,
            Err(err) => return DeliveryOutcome::Failed(classify_reqwest_error(&err)),
        };

        let status = resp.status();
        if status.is_success() {
            DeliveryOutcome::Delivered
        } else if status == reqwest::StatusCode::GONE
            || status == reqwest::StatusCode::PAYLOAD_TOO_LARGE
        {
            DeliveryOutcome::NonRetryable
        } else if status.is_client_error() {
            DeliveryOutcome::Failed(CallbackReason::Http4xx)
        } else {
            DeliveryOutcome::Failed(CallbackReason::Http5xx)
        }
    }

    async fn send_control_envelope(
        &self,
        sub: &McpEventSubscriptionRow,
        kind: &str,
        payload: Value,
    ) -> Result<(), CallbackReason> {
        let url = Url::parse(&sub.callback_url).map_err(|_| CallbackReason::ConnectionRefused)?;
        let client = build_pinned_client(&url, self.state.mcp_webhooks()).await?;
        let body = serde_json::to_vec(&payload).expect("control envelope serializes");
        let webhook_id = format!("msg_{kind}_{}", random_hex(12));
        let timestamp = Utc::now().timestamp();
        let secrets = active_signing_secrets(sub, Utc::now());
        let signature = sign_webhook(&webhook_id, timestamp, &body, &secrets)
            .map_err(|_| CallbackReason::ChallengeFailed)?;
        client
            .post(url)
            .header("Content-Type", "application/json")
            .header("webhook-id", &webhook_id)
            .header("webhook-timestamp", timestamp.to_string())
            .header("webhook-signature", &signature)
            .header("X-MCP-Subscription-Id", &sub.id)
            .body(body)
            .send()
            .await
            .map_err(|err| classify_reqwest_error(&err))?;
        Ok(())
    }
}

enum DeliveryOutcome {
    Delivered,
    NonRetryable,
    Failed(CallbackReason),
}

fn active_signing_secrets(sub: &McpEventSubscriptionRow, now: DateTime<Utc>) -> Vec<&str> {
    let mut secrets = vec![sub.secret.as_str()];
    if let (Some(prev), Some(until)) = (sub.previous_secret.as_deref(), sub.previous_secret_until)
        && until > now
    {
        secrets.push(prev);
    }
    secrets
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_secret(len: usize) -> String {
        let bytes = vec![0x42u8; len];
        format!(
            "whsec_{}",
            base64::engine::general_purpose::STANDARD.encode(bytes)
        )
    }

    #[test]
    fn canonical_json_sorts_keys_recursively_and_produces_stable_sub_id() {
        let a = json!({"b": 1, "a": {"d": 2, "c": 3}});
        let b = json!({"a": {"c": 3, "d": 2}, "b": 1});
        assert_eq!(canonical_json(&a), canonical_json(&b));
        assert_eq!(canonical_json(&a), r#"{"a":{"c":3,"d":2},"b":1}"#);

        let id1 = deterministic_subscription_id(
            "seven30",
            "user:alice",
            "https://hooks.example.com/events",
            "task.events",
            &canonical_json(&a),
        );
        let id2 = deterministic_subscription_id(
            "seven30",
            "user:alice",
            "https://hooks.example.com/events",
            "task.events",
            &canonical_json(&b),
        );
        assert_eq!(id1, id2);
        assert!(id1.starts_with("sub_"));
        assert_eq!(id1.len(), 20);
    }

    #[test]
    fn webhook_secret_validation_enforces_prefix_and_24_to_64_bytes() {
        assert_eq!(validate_webhook_secret(&test_secret(24)).unwrap().len(), 24);
        assert_eq!(validate_webhook_secret(&test_secret(32)).unwrap().len(), 32);
        assert_eq!(validate_webhook_secret(&test_secret(64)).unwrap().len(), 64);

        assert!(validate_webhook_secret(&test_secret(23)).is_err());
        assert!(validate_webhook_secret(&test_secret(65)).is_err());
        assert!(validate_webhook_secret("badprefix_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA").is_err());
        assert!(validate_webhook_secret("whsec_!!!not-base64!!!").is_err());
    }

    #[test]
    fn webhook_url_validation_requires_clean_https() {
        assert!(validate_webhook_url("https://hooks.example.com/mcp").is_ok());
        assert!(validate_webhook_url("http://hooks.example.com/mcp").is_err());
        assert!(validate_webhook_url("https://user:pass@hooks.example.com/mcp").is_err());
        assert!(validate_webhook_url("https://hooks.example.com/mcp#frag").is_err());
    }

    #[test]
    fn ssrf_blocklist_blocks_all_iana_special_purpose_ranges_and_allows_public() {
        let blocked = [
            "0.0.0.1",
            "10.0.0.1",
            "100.64.0.1",
            "100.127.255.254",
            "127.0.0.1",
            "169.254.169.254",
            "172.16.0.1",
            "172.31.255.254",
            "192.0.0.1",
            "192.0.2.1",
            "192.88.99.1",
            "192.168.1.1",
            "198.18.0.1",
            "198.19.255.254",
            "198.51.100.1",
            "203.0.113.1",
            "224.0.0.1",
            "240.0.0.1",
            "255.255.255.255",
            "::",
            "::1",
            "::ffff:127.0.0.1",
            "::ffff:10.0.0.1",
            "::ffff:169.254.169.254",
            "64:ff9b::10.0.0.1",
            "100::1",
            "2001::1",
            "2001:db8::1",
            "fc00::1",
            "fd12:3456::1",
            "fe80::1",
            "ff02::1",
        ];
        for raw in blocked {
            let ip: IpAddr = raw.parse().unwrap();
            assert!(is_blocked_ip(ip), "{raw} must be blocked");
        }

        let allowed = [
            "1.1.1.1",
            "8.8.8.8",
            "93.184.216.34",
            "100.63.255.255",
            "100.128.0.1",
            "172.15.255.255",
            "172.32.0.1",
            "2606:4700:4700::1111",
            "2001:4860:4860::8888",
        ];
        for raw in allowed {
            let ip: IpAddr = raw.parse().unwrap();
            assert!(!is_blocked_ip(ip), "{raw} must be allowed");
        }
    }

    #[test]
    fn wildcard_host_and_receiver_prefix_matching_enforce_boundaries() {
        assert!(host_matches_pattern("orion.home.shdr.ch", "*.home.shdr.ch"));
        assert!(host_matches_pattern("a.b.home.shdr.ch", "*.home.shdr.ch"));
        assert!(!host_matches_pattern("home.shdr.ch", "*.home.shdr.ch"));
        assert!(!host_matches_pattern("evilhome.shdr.ch", "*.home.shdr.ch"));
        assert!(host_matches_pattern(
            "ORION.home.shdr.ch.",
            "orion.home.shdr.ch"
        ));

        assert!(path_matches_receiver_prefix("/webhooks", "/webhooks"));
        assert!(path_matches_receiver_prefix(
            "/webhooks/daimyo",
            "/webhooks"
        ));
        assert!(path_matches_receiver_prefix(
            "/webhooks/daimyo",
            "/webhooks/"
        ));
        assert!(!path_matches_receiver_prefix("/webhooks-evil", "/webhooks"));
        assert!(path_matches_receiver_prefix("/anything", "/"));
    }

    #[test]
    fn standard_webhooks_signing_and_dual_signing_match_spec() {
        let s1 = test_secret(32);
        let s2 = format!(
            "whsec_{}",
            base64::engine::general_purpose::STANDARD.encode([0x99u8; 32])
        );
        let body = br#"{"eventId":"e1"}"#;
        let single = sign_webhook("msg_1", 1_700_000_000, body, &[&s1]).unwrap();
        assert!(single.starts_with("v1,"));
        assert!(!single.contains(' '));

        let dual = sign_webhook("msg_1", 1_700_000_000, body, &[&s2, &s1]).unwrap();
        let parts: Vec<&str> = dual.split(' ').collect();
        assert_eq!(parts.len(), 2);
        assert!(parts[0].starts_with("v1,"));
        assert_eq!(parts[1], single);
    }

    #[test]
    fn ttl_negotiation_handles_absent_clamped_and_explicit_null() {
        let mut cfg = McpWebhookConfig::default();
        // Absent -> default
        assert!(negotiate_ttl(None, &cfg).unwrap().is_some());
        // Explicit null -> None when allowed
        assert!(negotiate_ttl(Some(None), &cfg).unwrap().is_none());
        // Explicit null -> Unsupported (-32026) when disabled
        cfg.allow_no_expiry = false;
        let err = negotiate_ttl(Some(None), &cfg).unwrap_err();
        assert_eq!(err.code, ErrorCode(super::super::events::ERR_UNSUPPORTED));
        // Zero -> InvalidParams
        let err = negotiate_ttl(Some(Some(0)), &cfg).unwrap_err();
        assert_eq!(err.code, ErrorCode::INVALID_PARAMS);
        // Valid ms -> Some
        assert!(negotiate_ttl(Some(Some(120_000)), &cfg).unwrap().is_some());
    }

    #[test]
    fn constant_time_eq_compares_correctly() {
        assert!(constant_time_eq(b"abc", b"abc"));
        assert!(!constant_time_eq(b"abc", b"abd"));
        assert!(!constant_time_eq(b"abc", b"ab"));
    }
}
