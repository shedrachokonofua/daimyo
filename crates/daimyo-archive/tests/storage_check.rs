//! The create-only storage check the upgrade Job runs (§18.4): it passes on the
//! real store and fails closed on a failing one and on one that overwrites.

use std::fmt;

use daimyo_archive::{ObjectStores, StorageConfig, check_create_only};
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt as _, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};

/// A store that accepts a create-only put and overwrites anyway.
#[derive(Debug)]
struct IgnoresCreate(InMemory);

impl fmt::Display for IgnoresCreate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("IgnoresCreate")
    }
}

#[async_trait::async_trait]
impl ObjectStore for IgnoresCreate {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        mut opts: PutOptions,
    ) -> Result<PutResult> {
        opts.mode = PutMode::Overwrite;
        self.0.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.0.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.0.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.0.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.0.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.0.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.0.copy_opts(from, to, options).await
    }
}

#[tokio::test]
async fn the_check_passes_on_the_real_store() {
    let client = ObjectStores::new(&StorageConfig::from_env())
        .for_bucket("daimyo-dev")
        .expect("bucket");
    let key = check_create_only(client.as_ref()).await.expect("check");
    assert!(key.starts_with("preflight/create-only/"), "{key}");
    client.delete(&Path::from(key)).await.expect("cleanup");
}

#[tokio::test]
async fn the_check_fails_at_the_first_write_when_the_store_refuses_it() {
    let client = ObjectStores::new(&StorageConfig::from_env())
        .for_bucket("daimyo-no-such-bucket")
        .expect("bucket");
    let error = check_create_only(client.as_ref())
        .await
        .expect_err("a missing bucket");
    assert_eq!(error.step, "create", "{error}");
}

#[tokio::test]
async fn the_check_fails_at_the_second_write_when_the_store_ignores_create_mode() {
    let error = check_create_only(&IgnoresCreate(InMemory::new()))
        .await
        .expect_err("an overwrite");
    assert_eq!(
        (error.step, error.error_type),
        ("second_create_refused", "SecondWriteAccepted")
    );
}
