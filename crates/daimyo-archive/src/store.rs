//! S3 configuration and the per-bucket store cache.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use hmac::{Hmac, KeyInit, Mac};
use object_store::aws::{AmazonS3, AmazonS3Builder};
use sha2::{Digest, Sha256};
use url::Url;

use crate::error::{ArchiveError, Result};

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
    /// `Content-Length` is a signed header, so the bucket refuses a PUT whose
    /// length is not `size`: the declared size is both the bound and the
    /// exact length of the upload. Path-style, like [`build_store`].
    pub fn presign_put_exact(
        &self,
        bucket: &str,
        key: &str,
        ttl: Duration,
        size: i64,
    ) -> Result<Url> {
        sigv4_put_url(&self.config, bucket, key, ttl, size, Utc::now())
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
        .with_allow_http(true)
        .with_virtual_hosted_style_request(false)
        .build()
        .map_err(|error| ArchiveError::Config(error.to_string()))?;
    Ok(Arc::new(client))
}

/// AWS Signature Version 4 query presign of a PUT with `Content-Length` and
/// `host` signed and an `UNSIGNED-PAYLOAD` body.
fn sigv4_put_url(
    cfg: &StorageConfig,
    bucket: &str,
    key: &str,
    ttl: Duration,
    size: i64,
    now: DateTime<Utc>,
) -> Result<Url> {
    let base = Url::parse(&cfg.endpoint).map_err(|err| ArchiveError::Config(err.to_string()))?;
    let host_name = base
        .host_str()
        .ok_or_else(|| ArchiveError::Config(format!("endpoint {} has no host", cfg.endpoint)))?;
    let host = match base.port() {
        Some(port) => format!("{host_name}:{port}"),
        None => host_name.to_owned(),
    };
    let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
    let date = &amz_date[..8];
    let scope = format!("{date}/{}/s3/aws4_request", cfg.region);
    let canonical_uri = format!(
        "{}/{}/{}",
        base.path().trim_end_matches('/'),
        uri_encode(bucket),
        key.split('/').map(uri_encode).collect::<Vec<_>>().join("/"),
    );
    // Sorted by name, as the canonical query string requires.
    let query = [
        ("X-Amz-Algorithm", "AWS4-HMAC-SHA256".to_owned()),
        ("X-Amz-Credential", format!("{}/{scope}", cfg.access_key_id)),
        ("X-Amz-Date", amz_date.clone()),
        ("X-Amz-Expires", ttl.as_secs().to_string()),
        ("X-Amz-SignedHeaders", "content-length;host".to_owned()),
    ];
    let canonical_query = query
        .iter()
        .map(|(name, value)| format!("{}={}", uri_encode(name), uri_encode(value)))
        .collect::<Vec<_>>()
        .join("&");
    let canonical_request = format!(
        "PUT\n{canonical_uri}\n{canonical_query}\ncontent-length:{size}\nhost:{host}\n\ncontent-length;host\nUNSIGNED-PAYLOAD"
    );
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        hex::encode(Sha256::digest(canonical_request.as_bytes()))
    );
    let signature = hex::encode(hmac(
        &signing_key(&cfg.secret_access_key, date, &cfg.region),
        string_to_sign.as_bytes(),
    ));
    Url::parse(&format!(
        "{}://{host}{canonical_uri}?{canonical_query}&X-Amz-Signature={signature}",
        base.scheme()
    ))
    .map_err(|err| ArchiveError::Config(err.to_string()))
}

/// The SigV4 signing key for one date, region and the S3 service.
fn signing_key(secret: &str, date: &str, region: &str) -> Vec<u8> {
    let date_key = hmac(format!("AWS4{secret}").as_bytes(), date.as_bytes());
    let region_key = hmac(&date_key, region.as_bytes());
    let service_key = hmac(&region_key, b"s3");
    hmac(&service_key, b"aws4_request")
}

fn hmac(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("hmac accepts any key length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

/// RFC 3986 percent-encoding as SigV4 requires: only unreserved bytes pass.
fn uri_encode(value: &str) -> String {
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

    fn at() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-10-11T06:00:00Z")
            .expect("a timestamp")
            .with_timezone(&Utc)
    }

    #[test]
    fn an_exact_put_signs_its_length_and_host_path_style() {
        let url = sigv4_put_url(
            &config(),
            "daimyo-qa",
            "users/user:ada/n.txt",
            Duration::from_secs(600),
            12,
            at(),
        )
        .expect("presigned");
        assert_eq!(url.host_str(), Some("s3.example.test"));
        assert_eq!(url.port(), Some(9443));
        assert_eq!(url.path(), "/daimyo-qa/users/user%3Aada/n.txt", "{url}");
        let query: HashMap<_, _> = url.query_pairs().into_owned().collect();
        assert_eq!(query["X-Amz-SignedHeaders"], "content-length;host");
        assert_eq!(query["X-Amz-Expires"], "600");
        assert_eq!(query["X-Amz-Date"], "20261011T060000Z");
        assert_eq!(
            query["X-Amz-Credential"],
            "AKIDEXAMPLE/20261011/us-east-1/s3/aws4_request"
        );
        assert_eq!(query["X-Amz-Signature"].len(), 64);
    }

    #[test]
    fn the_signature_depends_on_the_declared_length() {
        let sign = |size| {
            sigv4_put_url(
                &config(),
                "b",
                "users/x/y",
                Duration::from_secs(600),
                size,
                at(),
            )
            .expect("presigned")
            .query_pairs()
            .find(|(name, _)| name == "X-Amz-Signature")
            .map(|(_, value)| value.into_owned())
            .expect("signed")
        };
        assert_eq!(sign(12), sign(12));
        assert_ne!(
            sign(12),
            sign(13),
            "a different length must not reuse the signature"
        );
    }

    #[test]
    fn uri_encoding_keeps_only_unreserved_bytes() {
        assert_eq!(uri_encode("a-b_c.d~E9"), "a-b_c.d~E9");
        assert_eq!(uri_encode("user:ada/x y"), "user%3Aada%2Fx%20y");
    }
}
