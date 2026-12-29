//! S3 configuration and the per-bucket store cache.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use aws_credential_types::Credentials;
use aws_sigv4::http_request::{
    PayloadChecksumKind, PercentEncodingMode, SignableBody, SignableRequest, SignatureLocation,
    SigningSettings, sign,
};
use aws_sigv4::sign::v4;
use aws_smithy_runtime_api::client::identity::Identity;
use http::Method;
use object_store::aws::{AmazonS3, AmazonS3Builder, S3ConditionalPut};
use object_store::path::Path;
use object_store::{ClientOptions, ObjectStore, ObjectStoreExt as _, PutMode, PutPayload};
use url::Url;

use crate::error::{ArchiveError, Result};

/// The longest one request may take. An upload of the largest allowed audit
/// archive, 512 MiB in one request, fits at 2 MiB/s.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(300);

/// Endpoint and credentials shared by every org bucket (Q5).
///
/// The bucket name itself comes from `Org.spec.storage.bucket`; this config
/// only carries what is the same for every org.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StorageConfig {
    /// S3 API endpoint, e.g. `http://localhost:9000`.
    pub endpoint: String,
    /// Access key id.
    pub access_key_id: String,
    /// Secret access key.
    pub secret_access_key: String,
    /// Signing region.
    pub region: String,
}

impl StorageConfig {
    /// Reads the configuration from the environment.
    ///
    /// `DAIMYO_TEST_S3_URL` (falling back to `http://localhost:9000`) is the
    /// endpoint; `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and
    /// `AWS_DEFAULT_REGION` are the credentials, defaulting to the dev stack's
    /// `minioadmin` / `us-east-1`.
    pub fn from_env() -> Self {
        Self {
            endpoint: std::env::var("DAIMYO_TEST_S3_URL")
                .unwrap_or_else(|_| "http://localhost:9000".to_owned()),
            access_key_id: std::env::var("AWS_ACCESS_KEY_ID")
                .unwrap_or_else(|_| "minioadmin".to_owned()),
            secret_access_key: std::env::var("AWS_SECRET_ACCESS_KEY")
                .unwrap_or_else(|_| "minioadmin".to_owned()),
            region: std::env::var("AWS_DEFAULT_REGION").unwrap_or_else(|_| "us-east-1".to_owned()),
        }
    }
}

/// One S3 client per bucket, built from a shared [`StorageConfig`].
#[derive(Debug)]
pub struct ObjectStores {
    config: StorageConfig,
    buckets: Mutex<HashMap<String, Arc<AmazonS3>>>,
}

impl ObjectStores {
    /// Builds a store cache from the shared endpoint and credentials.
    pub fn new(cfg: &StorageConfig) -> Self {
        Self {
            config: cfg.clone(),
            buckets: Mutex::new(HashMap::new()),
        }
    }

    /// Returns the object store for `bucket`, building it on first use.
    ///
    /// The concrete client implements [`object_store::signer::Signer`], so
    /// callers can presign without a second client.
    pub fn for_bucket(&self, bucket: &str) -> Result<Arc<AmazonS3>> {
        let mut buckets = self
            .buckets
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(store) = buckets.get(bucket) {
            return Ok(Arc::clone(store));
        }
        let store = build_store(&self.config, bucket)?;
        buckets.insert(bucket.to_owned(), Arc::clone(&store));
        Ok(store)
    }

    /// Presigns a PUT that accepts exactly `size` bytes (§11c.2).
    ///
    /// `Content-Length` is signed via `aws-sigv4` (which `object_store`'s
    /// `SignedUrlOptions` disallows), so the bucket refuses a PUT whose length
    /// is not `size`: the declared size is both the bound and the exact length.
    pub async fn presign_put_exact(
        &self,
        bucket: &str,
        key: &str,
        ttl: Duration,
        size: i64,
    ) -> Result<Url> {
        presign_put_with_length(&self.config, bucket, key, ttl, size, SystemTime::now())
    }
}

impl Clone for ObjectStores {
    fn clone(&self) -> Self {
        Self {
            config: self.config.clone(),
            buckets: Mutex::new(
                self.buckets
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone(),
            ),
        }
    }
}

/// Builds an S3 client for one bucket against the configured endpoint.
fn build_store(config: &StorageConfig, bucket: &str) -> Result<Arc<AmazonS3>> {
    let client = AmazonS3Builder::new()
        .with_endpoint(&config.endpoint)
        .with_bucket_name(bucket)
        .with_access_key_id(&config.access_key_id)
        .with_secret_access_key(&config.secret_access_key)
        .with_region(&config.region)
        .with_client_options(
            ClientOptions::new()
                .with_allow_http(true)
                .with_timeout(REQUEST_TIMEOUT),
        )
        .with_virtual_hosted_style_request(false)
        // `If-None-Match: *` for a create-only put.
        .with_conditional_put(S3ConditionalPut::ETagMatch)
        .build()
        .map_err(|error| ArchiveError::Config(error.to_string()))?;
    Ok(Arc::new(client))
}

/// Writes `key` in one request that the store must refuse, with
/// [`object_store::Error::AlreadyExists`], when the key already holds an
/// object. A multipart upload would not do: it completes by overwriting.
pub(crate) async fn create_only(
    client: &dyn ObjectStore,
    key: &Path,
    payload: PutPayload,
) -> object_store::Result<()> {
    client
        .put_opts(key, payload, PutMode::Create.into())
        .await
        .map(drop)
}

/// Why [`check_create_only`] did not pass. It carries no store message, which
/// could repeat request details.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("storage check failed at {step}: {error_type} on {key}")]
pub struct StorageCheckError {
    /// `create`, `second_create_refused` or `read_original`.
    pub step: &'static str,
    /// The kind of failure.
    pub error_type: &'static str,
    /// The object the check wrote.
    pub key: String,
}

/// Proves that the store behind `client` creates an object, refuses to create
/// it again and keeps the first bytes, under a key of its own.
pub async fn check_create_only(
    client: &dyn ObjectStore,
) -> std::result::Result<String, StorageCheckError> {
    const ORIGINAL: &[u8] = b"daimyo create-only check";
    let name = format!("preflight/create-only/{}", ulid::Ulid::generate());
    let key = Path::from(name.as_str());
    let failed = |step, error_type| StorageCheckError {
        step,
        error_type,
        key: name.clone(),
    };
    let passed = |step| tracing::info!(step, key = %name, "storage check step passed");

    create_only(client, &key, PutPayload::from_static(ORIGINAL))
        .await
        .map_err(|error| failed("create", error_type(&error)))?;
    passed("create");

    match create_only(client, &key, PutPayload::from_static(b"a second write")).await {
        Err(object_store::Error::AlreadyExists { .. }) => passed("second_create_refused"),
        Ok(()) => return Err(failed("second_create_refused", "SecondWriteAccepted")),
        Err(error) => return Err(failed("second_create_refused", error_type(&error))),
    }

    let read = async { client.get(&key).await?.bytes().await };
    let bytes = read
        .await
        .map_err(|error| failed("read_original", error_type(&error)))?;
    if bytes != ORIGINAL {
        return Err(failed("read_original", "ContentChanged"));
    }
    passed("read_original");
    Ok(name)
}

fn error_type(error: &object_store::Error) -> &'static str {
    use object_store::Error;
    match error {
        Error::NotFound { .. } => "NotFound",
        Error::AlreadyExists { .. } => "AlreadyExists",
        Error::Precondition { .. } => "Precondition",
        Error::PermissionDenied { .. } => "PermissionDenied",
        Error::Unauthenticated { .. } => "Unauthenticated",
        Error::NotSupported { .. } | Error::NotImplemented { .. } => "NotSupported",
        _ => "RequestFailed",
    }
}

fn presign_put_with_length(
    cfg: &StorageConfig,
    bucket: &str,
    key: &str,
    ttl: Duration,
    size: i64,
    at: SystemTime,
) -> Result<Url> {
    let base =
        Url::parse(&cfg.endpoint).map_err(|error| ArchiveError::Config(error.to_string()))?;
    let host_name = base
        .host_str()
        .ok_or_else(|| ArchiveError::Config(format!("endpoint {} has no host", cfg.endpoint)))?;
    let host = match base.port() {
        Some(port) => format!("{host_name}:{port}"),
        None => host_name.to_owned(),
    };
    let encoded_path = format!(
        "{}/{}/{}",
        base.path().trim_end_matches('/'),
        encode_uri_segment(bucket),
        key.split('/')
            .map(encode_uri_segment)
            .collect::<Vec<_>>()
            .join("/"),
    );
    let raw_url = format!("{}://{host}{encoded_path}", base.scheme());
    let content_length = size.to_string();

    let identity: Identity = Credentials::new(
        &cfg.access_key_id,
        &cfg.secret_access_key,
        None,
        None,
        "daimyo",
    )
    .into();
    let mut settings = SigningSettings::default();
    settings.signature_location = SignatureLocation::QueryParams;
    settings.expires_in = Some(ttl);
    settings.percent_encoding_mode = PercentEncodingMode::Single;
    settings.payload_checksum_kind = PayloadChecksumKind::NoHeader;

    let params = v4::SigningParams::builder()
        .identity(&identity)
        .region(&cfg.region)
        .name("s3")
        .time(at)
        .settings(settings)
        .build()
        .map_err(|error| ArchiveError::Config(error.to_string()))?
        .into();

    let signable = SignableRequest::new(
        Method::PUT.as_str(),
        &raw_url,
        std::iter::once(("content-length", content_length.as_str())),
        SignableBody::UnsignedPayload,
    )
    .map_err(|error| ArchiveError::Config(error.to_string()))?;

    let (instructions, _) = sign(signable, &params)
        .map_err(|error| ArchiveError::Config(error.to_string()))?
        .into_parts();
    let mut request = http::Request::builder()
        .method(Method::PUT)
        .uri(&raw_url)
        .body(())
        .map_err(|error| ArchiveError::Config(error.to_string()))?;
    instructions.apply_to_request_http1x(&mut request);
    Url::parse(&request.uri().to_string()).map_err(|error| ArchiveError::Config(error.to_string()))
}

/// RFC 3986 percent-encoding for a single S3 URI path segment (only unreserved
/// bytes pass unencoded).
fn encode_uri_segment(value: &str) -> String {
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

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> StorageConfig {
        StorageConfig {
            endpoint: "https://s3.example.test:9443".to_owned(),
            access_key_id: "AKIDEXAMPLE".to_owned(),
            secret_access_key: "secret".to_owned(),
            region: "us-east-1".to_owned(),
        }
    }

    #[tokio::test]
    async fn an_exact_put_signs_its_length_and_host_path_style() {
        let stores = ObjectStores::new(&config());
        let url = stores
            .presign_put_exact(
                "daimyo-qa",
                "users/user:ada/n.txt",
                Duration::from_secs(600),
                12,
            )
            .await
            .expect("presigned");
        assert_eq!(url.host_str(), Some("s3.example.test"));
        assert_eq!(url.port(), Some(9443));
        assert_eq!(url.path(), "/daimyo-qa/users/user%3Aada/n.txt", "{url}");
        let query: HashMap<_, _> = url.query_pairs().into_owned().collect();
        assert_eq!(query["X-Amz-SignedHeaders"], "content-length;host");
        assert_eq!(query["X-Amz-Expires"], "600");
        assert!(query["X-Amz-Credential"].starts_with("AKIDEXAMPLE/"));
        assert!(query["X-Amz-Credential"].ends_with("/us-east-1/s3/aws4_request"));
        assert_eq!(query["X-Amz-Signature"].len(), 64);
    }

    #[tokio::test]
    async fn the_signature_depends_on_the_declared_length() {
        let stores = ObjectStores::new(&config());
        let first = stores
            .presign_put_exact("b", "users/x/y", Duration::from_secs(600), 12)
            .await
            .expect("presigned");
        let second = stores
            .presign_put_exact("b", "users/x/y", Duration::from_secs(600), 13)
            .await
            .expect("presigned");
        let sig = |url: &Url| {
            url.query_pairs()
                .find(|(name, _)| name == "X-Amz-Signature")
                .map(|(_, value)| value.into_owned())
                .expect("signed")
        };
        assert_ne!(
            sig(&first),
            sig(&second),
            "a different length must not reuse the signature"
        );
    }

    #[tokio::test]
    async fn presign_put_exact_encodes_spaces_percent_and_reserved_characters() {
        let stores = ObjectStores::new(&config());
        let url = stores
            .presign_put_exact(
                "daimyo-qa",
                "users/user:ada/my report (100%).pdf",
                Duration::from_secs(600),
                42,
            )
            .await
            .expect("presigned");
        assert_eq!(
            url.path(),
            "/daimyo-qa/users/user%3Aada/my%20report%20%28100%25%29.pdf",
            "{url}"
        );
        let query: HashMap<_, _> = url.query_pairs().into_owned().collect();
        assert_eq!(query["X-Amz-SignedHeaders"], "content-length;host");
        assert_eq!(query["X-Amz-Signature"].len(), 64);
    }
}
