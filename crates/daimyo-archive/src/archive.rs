//! The per-task archive: `task.json`, the event log, input, result and artifacts.

use std::sync::Arc;

use bytes::Bytes;
use daimyo_types::events::CloudEvent;
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::ObjectStore;
use object_store::ObjectStoreExt as _;
use object_store::buffered::BufWriter;
use object_store::path::Path;
use serde::Serialize;
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

use crate::error::{ArchiveError, Result};
use crate::record::{
    ArchiveRef, ArtifactRef, JSONL_ZST, SessionRecord, TaskKey, TaskRecord, VerifiedArtifactRef,
    artifact_key, artifact_version_key, compress_jsonl, events_jsonl, task_prefix,
};
use crate::store::ObjectStores;

/// The largest artifact the archive accepts (§17).
pub const MAX_ARTIFACT_BYTES: u64 = 1024 * 1024 * 1024;

/// The largest dataset the archive accepts (§15.3).
///
/// §17 sets no dataset-specific limit, so datasets share the artifact cap.
pub const MAX_DATASET_BYTES: u64 = 1024 * 1024 * 1024;

/// How much of an artifact is buffered before a multipart upload starts.
///
/// Below this the whole object is written in one request, so aborting before
/// the finish leaves nothing behind; above it the upload is multipart and
/// aborting drops the uncommitted parts.
const ARTIFACT_BUFFER_BYTES: usize = 8 * 1024 * 1024;

/// Writes a task's archive into its org bucket (§15.1).
pub struct TaskArchive {
    stores: ObjectStores,
}

impl TaskArchive {
    /// Builds an archive over `stores`.
    pub fn new(stores: ObjectStores) -> Self {
        Self { stores }
    }

    /// The stores the archive writes through, shared with session signing.
    pub fn stores(&self) -> &ObjectStores {
        &self.stores
    }

    /// Writes the task's archive and returns where it landed.
    ///
    /// Layout: `tasks/<project>/<agent>/<yyyy>/<mm>/<task_id>/` holding
    /// `task.json`, `events.jsonl.zst`, `input.json` and `result.json`.
    pub async fn write(
        &self,
        bucket: &str,
        record: &TaskRecord,
        events: &[CloudEvent],
    ) -> Result<ArchiveRef> {
        let store: Arc<dyn ObjectStore> = self.stores.for_bucket(bucket)?;
        let prefix = task_prefix(&record.key());

        put_json(&store, &format!("{prefix}/task.json"), record).await?;
        put_bytes(
            &store,
            &format!("{prefix}/events.{JSONL_ZST}"),
            compress_jsonl(&events_jsonl(events)?)?,
        )
        .await?;
        put_json(&store, &format!("{prefix}/input.json"), &record.input).await?;
        put_json(
            &store,
            &format!("{prefix}/result.json"),
            record.result.as_ref().unwrap_or(&serde_json::Value::Null),
        )
        .await?;

        Ok(ArchiveRef {
            bucket: bucket.to_owned(),
            prefix,
        })
    }

    /// Writes a closed session's archive and returns where it landed (§15.1).
    ///
    /// Layout: `sessions/<project>/<agent>/<yyyy>/<mm>/<session_id>/` holding
    /// `session.json` (the record) and `transcript.jsonl.zst` (every event
    /// across the turns, in session order). Each turn's own archive stays
    /// under its task prefix.
    pub async fn write_session(
        &self,
        bucket: &str,
        record: &SessionRecord,
        transcript: &[CloudEvent],
    ) -> Result<ArchiveRef> {
        let store: Arc<dyn ObjectStore> = self.stores.for_bucket(bucket)?;
        let prefix = record.prefix();
        put_json(&store, &format!("{prefix}/session.json"), record).await?;
        put_bytes(
            &store,
            &format!("{prefix}/transcript.{JSONL_ZST}"),
            compress_jsonl(&events_jsonl(transcript)?)?,
        )
        .await?;
        Ok(ArchiveRef {
            bucket: bucket.to_owned(),
            prefix,
        })
    }

    /// Stores an artifact under the task's `artifacts/` prefix.
    ///
    /// `name` must match `^[A-Za-z0-9._-]{1,128}$` and the body must stay within
    /// `max` (and within [`MAX_ARTIFACT_BYTES`] either way). A body that
    /// overruns the cap is rejected before the object is committed, so no
    /// partial object is left behind.
    pub async fn put_artifact(
        &self,
        bucket: &str,
        task: &TaskKey,
        name: &str,
        body: impl futures::Stream<Item = std::io::Result<Bytes>> + Send,
        max: u64,
    ) -> Result<ArtifactRef> {
        validate_name(name)?;
        let store: Arc<dyn ObjectStore> = self.stores.for_bucket(bucket)?;
        let key = artifact_key(task, name);
        let size = write_capped(&store, &key, body, max.min(MAX_ARTIFACT_BYTES), None).await?;
        Ok(ArtifactRef {
            bucket: bucket.to_owned(),
            key,
            size,
        })
    }

    /// Stores an artifact under both its logical key and an immutable version
    /// key (`artifacts/.versions/<handle>`), computing `size` and `sha256` on
    /// the stored bytes read back from object storage (§8.6).
    pub async fn put_artifact_versioned(
        &self,
        bucket: &str,
        task: &TaskKey,
        name: &str,
        handle: &str,
        body: impl futures::Stream<Item = std::io::Result<Bytes>> + Send,
        max: u64,
    ) -> Result<VerifiedArtifactRef> {
        validate_name(name)?;
        let cap = max.min(MAX_ARTIFACT_BYTES);
        let store: Arc<dyn ObjectStore> = self.stores.for_bucket(bucket)?;
        let key = artifact_key(task, name);
        let version_key = artifact_version_key(task, handle);
        // Write to the immutable handle-scoped version key FIRST, then hash and
        // copy to the mutable logical key so concurrent PUTs of the same name
        // can never bind this caller's handle to another writer's bytes.
        write_capped(&store, &version_key, body, cap, None).await?;
        let (size, sha256) = match hash_and_copy_on_store(&store, &version_key, &key, cap).await {
            Ok(verified) => verified,
            Err(err) => {
                let _ = store.delete(&Path::from(version_key.as_str())).await;
                return Err(err);
            }
        };
        Ok(VerifiedArtifactRef {
            bucket: bucket.to_owned(),
            key,
            version_key,
            size,
            sha256,
        })
    }

    /// Reads an artifact back as a byte stream.
    pub async fn get_artifact(
        &self,
        bucket: &str,
        task: &TaskKey,
        name: &str,
    ) -> Result<BoxStream<'static, object_store::Result<Bytes>>> {
        validate_name(name)?;
        let store = self.stores.for_bucket(bucket)?;
        let result = store.get(&Path::from(artifact_key(task, name))).await?;
        Ok(result.into_stream())
    }

    /// Deletes a stored artifact; one that is already gone is not an error.
    ///
    /// The engine drops an artifact whose upload finished after its task
    /// ended, so the bucket holds no artifact the archive's events omit.
    pub async fn delete_artifact(&self, bucket: &str, task: &TaskKey, name: &str) -> Result<()> {
        validate_name(name)?;
        let store = self.stores.for_bucket(bucket)?;
        match store.delete(&Path::from(artifact_key(task, name))).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    /// Deletes the object at `key`; one that is already gone is not an error.
    ///
    /// The files API and its expiry sweeper remove org objects by their key
    /// (§11c.2). The caller has already validated the key.
    pub async fn delete_key(&self, bucket: &str, key: &str) -> Result<()> {
        let store = self.stores.for_bucket(bucket)?;
        match store.delete(&Path::from(key)).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    /// Stores a dataset under the org bucket's `datasets/` prefix.
    ///
    /// `name` must match `^[A-Za-z0-9._-]{1,128}$` and the body must stay
    /// within [`MAX_DATASET_BYTES`] and be JSON Lines. A body that overruns
    /// the cap or has an invalid line is rejected before the object is
    /// committed, so no partial object is left behind.
    pub async fn put_dataset(
        &self,
        bucket: &str,
        name: &str,
        body: impl futures::Stream<Item = std::io::Result<Bytes>> + Send,
    ) -> Result<u64> {
        validate_name(name)?;
        let store: Arc<dyn ObjectStore> = self.stores.for_bucket(bucket)?;
        write_capped(
            &store,
            &format!("datasets/{name}"),
            body,
            MAX_DATASET_BYTES,
            Some(crate::jsonl::JsonLines::default()),
        )
        .await
    }

    /// Reads a dataset back as a byte stream.
    pub async fn get_dataset(
        &self,
        bucket: &str,
        name: &str,
    ) -> Result<BoxStream<'static, object_store::Result<Bytes>>> {
        validate_name(name)?;
        let store = self.stores.for_bucket(bucket)?;
        let result = store.get(&Path::from(format!("datasets/{name}"))).await?;
        Ok(result.into_stream())
    }

    /// Lists the org bucket's datasets, sorted by name.
    pub async fn list_datasets(&self, bucket: &str) -> Result<Vec<DatasetMeta>> {
        let store = self.stores.for_bucket(bucket)?;
        let prefix = Path::from("datasets");
        let mut listing = store.list(Some(&prefix));
        let mut datasets = Vec::new();
        while let Some(meta) = listing.next().await {
            let meta = meta?;
            let Some(name) = meta
                .location
                .prefix_match(&prefix)
                .and_then(|mut parts| parts.next().map(|part| part.as_ref().to_owned()))
            else {
                continue;
            };
            datasets.push(DatasetMeta {
                name,
                size: meta.size,
                updated: meta.last_modified,
            });
        }
        datasets.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(datasets)
    }

    /// Reads a JSON document out of a bucket.
    pub async fn read_json(&self, bucket: &str, key: &str) -> Result<serde_json::Value> {
        let store = self.stores.for_bucket(bucket)?;
        let bytes = store.get(&Path::from(key)).await?.bytes().await?;
        Ok(serde_json::from_slice(&bytes)?)
    }
}

/// One stored dataset as listed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DatasetMeta {
    /// Dataset name.
    pub name: String,
    /// Bytes stored.
    pub size: u64,
    /// When the object was last written.
    pub updated: chrono::DateTime<chrono::Utc>,
}

/// Writes `body` to `key`, aborting without committing once `limit` is passed.
async fn write_capped<S>(
    store: &Arc<dyn ObjectStore>,
    key: &str,
    body: S,
    limit: u64,
    mut lines: Option<crate::jsonl::JsonLines>,
) -> Result<u64>
where
    S: futures::Stream<Item = std::io::Result<Bytes>>,
{
    let mut body = std::pin::pin!(body);
    let mut writer =
        BufWriter::with_capacity(Arc::clone(store), Path::from(key), ARTIFACT_BUFFER_BYTES);
    let mut written: u64 = 0;
    while let Some(chunk) = body.next().await {
        let chunk = match chunk {
            Ok(chunk) => chunk,
            Err(error) => {
                abort(&mut writer, key).await;
                return Err(ArchiveError::Body(error));
            }
        };
        written = written.saturating_add(chunk.len() as u64);
        if written > limit {
            abort(&mut writer, key).await;
            return Err(ArchiveError::TooLarge);
        }
        if let Some(lines) = lines.as_mut()
            && let Err(error) = lines.feed(&chunk)
        {
            abort(&mut writer, key).await;
            return Err(error);
        }
        if let Err(error) = writer.write_all(&chunk).await {
            abort(&mut writer, key).await;
            return Err(ArchiveError::Body(error));
        }
    }
    if let Some(lines) = lines
        && let Err(error) = lines.finish()
    {
        abort(&mut writer, key).await;
        return Err(error);
    }
    if let Err(error) = writer.shutdown().await {
        // The object was not committed; drop whatever partial state exists.
        abort(&mut writer, key).await;
        return Err(ArchiveError::Body(error));
    }
    Ok(written)
}

/// Aborts an unfinished upload, logging a failure instead of masking the cause.
async fn abort(writer: &mut BufWriter, key: &str) {
    if let Err(error) = writer.abort().await {
        tracing::warn!(key, %error, "aborting the artifact upload failed");
    }
}

/// Writes a JSON document.
async fn put_json(store: &Arc<dyn ObjectStore>, key: &str, value: &impl Serialize) -> Result<()> {
    put_bytes(store, key, Bytes::from(serde_json::to_vec(value)?)).await
}

/// Writes `bytes` as one object.
async fn put_bytes(store: &Arc<dyn ObjectStore>, key: &str, bytes: Bytes) -> Result<()> {
    store.put(&Path::from(key), bytes.into()).await?;
    Ok(())
}

/// Rejects an artifact name outside `^[A-Za-z0-9._-]{1,128}$`.
///
/// The pattern admits `.` and `..`, which name no artifact and would read as a
/// path segment, so they are rejected on top of it.
pub fn validate_name(name: &str) -> Result<()> {
    let valid = !name.is_empty()
        && name.len() <= 128
        && name != "."
        && name != ".."
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'));
    if valid {
        Ok(())
    } else {
        Err(ArchiveError::InvalidName {
            name: name.to_owned(),
        })
    }
}

/// Reads one object from the org bucket; `None` when it does not exist.
///
/// Used server-side for journal files (§8.7) and storage-backed config
/// bundles; presigned URLs are not needed server-side.
pub async fn read_object(stores: &ObjectStores, bucket: &str, key: &str) -> Result<Option<Bytes>> {
    let store: Arc<dyn ObjectStore> = stores.for_bucket(bucket)?;
    match store.get(&Path::from(key)).await {
        Ok(data) => Ok(Some(data.bytes().await?)),
        Err(error) if matches!(&error, object_store::Error::NotFound { .. }) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// Reads an archived JSON Lines object as plain text; `None` when it does not
/// exist. `key` names the compressed `.jsonl.zst` object; an archive written
/// before compression holds the plain `.jsonl` beside it, read when the
/// compressed one is absent.
pub async fn read_jsonl(stores: &ObjectStores, bucket: &str, key: &str) -> Result<Option<Bytes>> {
    if let Some(compressed) = read_object(stores, bucket, key).await? {
        return Ok(Some(Bytes::from(zstd::stream::decode_all(
            &compressed[..],
        )?)));
    }
    match key.strip_suffix(".zst") {
        Some(plain) => read_object(stores, bucket, plain).await,
        None => Ok(None),
    }
}

/// Presigns a GET of one object, for a journal restore init container (§8.7).
pub async fn presign_get_object(
    stores: &ObjectStores,
    bucket: &str,
    key: &str,
    ttl: std::time::Duration,
) -> Result<url::Url> {
    use object_store::signer::Signer;
    let store = stores.for_bucket(bucket)?;
    let url = store
        .signed_url(http::Method::GET, &Path::from(key), ttl)
        .await?;
    Ok(url)
}

/// Writes one object to the org bucket.
///
/// Used server-side for journal files (§8.7) and storage-backed config
/// bundles.
pub async fn write_object(
    stores: &ObjectStores,
    bucket: &str,
    key: &str,
    bytes: Bytes,
) -> Result<()> {
    let store: Arc<dyn ObjectStore> = stores.for_bucket(bucket)?;
    put_bytes(&store, key, bytes).await
}

/// Streams `src_key` from `bucket`, computes exact `(size, sha256)` on the
/// stored bytes, and writes an immutable copy to `dst_key`.
///
/// Returns `Ok(None)` when `src_key` does not exist in `bucket`.
pub async fn hash_and_copy_object(
    stores: &ObjectStores,
    bucket: &str,
    src_key: &str,
    dst_key: &str,
    max_bytes: u64,
) -> Result<Option<(u64, String)>> {
    let store: Arc<dyn ObjectStore> = stores.for_bucket(bucket)?;
    match hash_and_copy_on_store(&store, src_key, dst_key, max_bytes).await {
        Ok(verified) => Ok(Some(verified)),
        Err(ArchiveError::Store(object_store::Error::NotFound { .. })) => Ok(None),
        Err(err) => Err(err),
    }
}

/// Streams `key` from `bucket` and computes `(size, sha256)` on the stored
/// bytes without writing a copy. Returns `Ok(None)` when `key` is absent.
pub async fn verify_object_sha256(
    stores: &ObjectStores,
    bucket: &str,
    key: &str,
    max_bytes: u64,
) -> Result<Option<(u64, String)>> {
    let store: Arc<dyn ObjectStore> = stores.for_bucket(bucket)?;
    let get = match store.get(&Path::from(key)).await {
        Ok(get) => get,
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    let mut stream = get.into_stream();
    let mut hasher = Sha256::new();
    let mut total: u64 = 0;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        total = total.saturating_add(chunk.len() as u64);
        if total > max_bytes {
            return Err(ArchiveError::TooLarge);
        }
        hasher.update(&chunk);
    }
    Ok(Some((total, hex::encode(hasher.finalize()))))
}

/// Reads an object from `bucket` up to `max_bytes`, returning `None` if absent
/// and `ArchiveError::TooLarge` if its length exceeds `max_bytes`.
pub async fn read_object_capped(
    stores: &ObjectStores,
    bucket: &str,
    key: &str,
    max_bytes: u64,
) -> Result<Option<(Bytes, String)>> {
    let store: Arc<dyn ObjectStore> = stores.for_bucket(bucket)?;
    let get = match store.get(&Path::from(key)).await {
        Ok(get) => get,
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    let mut stream = get.into_stream();
    let mut buf = Vec::new();
    let mut hasher = Sha256::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        if (buf.len() as u64).saturating_add(chunk.len() as u64) > max_bytes {
            return Err(ArchiveError::TooLarge);
        }
        hasher.update(&chunk);
        buf.extend_from_slice(&chunk);
    }
    Ok(Some((Bytes::from(buf), hex::encode(hasher.finalize()))))
}

async fn hash_and_copy_on_store(
    store: &Arc<dyn ObjectStore>,
    src_key: &str,
    dst_key: &str,
    max_bytes: u64,
) -> Result<(u64, String)> {
    let get = store.get(&Path::from(src_key)).await?;
    let mut stream = get.into_stream();
    let mut writer = BufWriter::with_capacity(
        Arc::clone(store),
        Path::from(dst_key),
        ARTIFACT_BUFFER_BYTES,
    );
    let mut hasher = Sha256::new();
    let mut total: u64 = 0;
    while let Some(chunk) = stream.next().await {
        let chunk = match chunk {
            Ok(chunk) => chunk,
            Err(err) => {
                abort(&mut writer, dst_key).await;
                return Err(err.into());
            }
        };
        total = total.saturating_add(chunk.len() as u64);
        if total > max_bytes {
            abort(&mut writer, dst_key).await;
            return Err(ArchiveError::TooLarge);
        }
        hasher.update(&chunk);
        if let Err(err) = writer.write_all(&chunk).await {
            abort(&mut writer, dst_key).await;
            return Err(ArchiveError::Body(err));
        }
    }
    if let Err(err) = writer.shutdown().await {
        abort(&mut writer, dst_key).await;
        return Err(ArchiveError::Body(err));
    }
    Ok((total, hex::encode(hasher.finalize())))
}
