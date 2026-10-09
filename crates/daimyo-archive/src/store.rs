//! S3 configuration and the per-bucket store cache.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use object_store::aws::{AmazonS3, AmazonS3Builder};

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
