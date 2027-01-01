//! Version cleanup on a table with files under S3 Object Lock.
//!
//! The filer refuses to delete such a file, and Lance ends a cleanup at the
//! first delete that fails, so one locked file would keep every other old
//! file of the table until its lock ends. The cleanup leaves it and goes on;
//! a later one removes it once the lock has ended.

use std::fmt;
use std::ops::Range;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use lance::Dataset;
use lance::dataset::cleanup::{CleanupPolicy, cleanup_old_versions};
use lance::io::WrappingObjectStore;
use object_store::path::Path;
use object_store::{
    CopyOptions, Error, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    RenameOptions, Result,
};

use crate::direct_read::Locked;
use crate::drop_guard::is_manifest;

/// What a cleanup removed.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Removed {
    pub old_versions: u64,
    pub data_files: u64,
    pub bytes: u64,
    /// Files left because they are under Object Lock.
    pub locked: u64,
}

/// [`cleanup_old_versions`], leaving the files under Object Lock. With
/// `hold_versions` the old versions stay listed too while such a file is
/// left, so the caller can tell that it is not done; what only they
/// referenced is removed all the same.
pub async fn cleanup(
    dataset: &Dataset,
    policy: CleanupPolicy,
    hold_versions: bool,
) -> lance::Result<Removed> {
    let keep = Arc::new(KeepLocked {
        hold_versions,
        kept: Default::default(),
    });
    let dataset =
        dataset.with_object_store_wrappers([keep.clone() as Arc<dyn WrappingObjectStore>]);
    let stats = cleanup_old_versions(&dataset, policy).await?;
    let kept = keep.kept.lock().unwrap().clone();
    // Lance counts a file before it deletes it.
    Ok(Removed {
        old_versions: stats.old_versions.saturating_sub(kept.old_versions),
        data_files: stats.data_files_removed.saturating_sub(kept.data_files),
        bytes: stats.bytes_removed.saturating_sub(kept.bytes),
        locked: kept.locked,
    })
}

#[derive(Debug)]
struct KeepLocked {
    hold_versions: bool,
    kept: Arc<Mutex<Removed>>,
}

impl WrappingObjectStore for KeepLocked {
    fn wrap(&self, _prefix: &str, original: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
        Arc::new(KeepLockedStore {
            inner: original,
            hold_versions: self.hold_versions,
            kept: self.kept.clone(),
        })
    }
}

#[derive(Debug, Clone)]
struct KeepLockedStore {
    inner: Arc<dyn ObjectStore>,
    hold_versions: bool,
    kept: Arc<Mutex<Removed>>,
}

/// Whether Lance counts the file as a data file: `data/<id>.lance` or
/// `data/<id>/<blob>.blob`.
fn is_data_file(location: &Path) -> bool {
    match location.extension() {
        Some("blob") => true,
        Some("lance") => location
            .parts()
            .rev()
            .nth(1)
            .is_some_and(|dir| dir.as_ref() == "data"),
        _ => false,
    }
}

impl KeepLockedStore {
    async fn remove(&self, location: &Path) -> Result<()> {
        // Lance removes the manifests after all other files.
        if self.hold_versions && is_manifest(location) && self.kept.lock().unwrap().locked > 0 {
            let size = self.inner.head(location).await.map_or(0, |meta| meta.size);
            self.keep(location, size, false);
            return Ok(());
        }
        match self.inner.delete(location).await {
            Err(Error::PermissionDenied { path, source }) => {
                let Some(locked) = source.downcast_ref::<Locked>() else {
                    return Err(Error::PermissionDenied { path, source });
                };
                tracing::info!("{location} is under S3 Object Lock and stays");
                self.keep(location, locked.size, true);
                Ok(())
            }
            deleted => deleted,
        }
    }

    fn keep(&self, location: &Path, size: u64, locked: bool) {
        let mut kept = self.kept.lock().unwrap();
        kept.old_versions += is_manifest(location) as u64;
        kept.data_files += is_data_file(location) as u64;
        kept.bytes += size;
        kept.locked += locked as u64;
    }
}

impl fmt::Display for KeepLockedStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "KeepLocked({})", self.inner)
    }
}

#[async_trait::async_trait]
#[deny(clippy::missing_trait_methods)]
impl ObjectStore for KeepLockedStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let store = self.clone();
        locations
            .then(move |location| {
                let store = store.clone();
                async move {
                    let location = location?;
                    store.remove(&location).await?;
                    Ok(location)
                }
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    use arrow_array::{Int64Array, RecordBatch, RecordBatchIterator};
    use arrow_schema::{DataType, Field, Schema};
    use lance::dataset::{WriteMode, WriteParams};

    use crate::catalog::TableDescription;
    use crate::dataset::{open_guarded, store_params};
    use crate::direct_read::tests::{Fake, reads};
    use crate::jobs::purge;

    const TABLE: &str = "/buckets/vb/vector/idx";

    fn files(fake: &Fake, dir: &str) -> HashSet<String> {
        let dir = format!("{TABLE}/{dir}/");
        let entries = fake.entries.lock().unwrap();
        entries
            .keys()
            .filter(|path| path.starts_with(&dir))
            .cloned()
            .collect()
    }

    /// A table on `fake` with an old version whose data file nothing newer
    /// references, as a job opens it, and that file.
    async fn overwritten_table(fake: &Arc<Fake>) -> (Dataset, String) {
        let wrapper: Arc<dyn WrappingObjectStore> = Arc::new(reads(fake.clone()));
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let description = TableDescription {
            location: "s3://vb/vector/idx".to_string(),
            storage_options: Default::default(),
            managed_versioning: false,
        };
        let mut old = HashSet::new();
        for start in [0, 100] {
            old = files(fake, "data");
            let ids = Int64Array::from_iter_values(start..start + 50);
            let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(ids)]).unwrap();
            let params = WriteParams {
                mode: WriteMode::Overwrite,
                store_params: Some(store_params(Some(wrapper.clone()))),
                ..Default::default()
            };
            Dataset::write(
                RecordBatchIterator::new(vec![Ok(batch)], schema.clone()),
                description.location.as_str(),
                Some(params),
            )
            .await
            .unwrap();
        }
        let dataset = open_guarded(&description, Some(wrapper)).await.unwrap();
        let [old] = Vec::from_iter(old).try_into().unwrap();
        (dataset, old)
    }

    fn everything_old(dataset: &Dataset) -> CleanupPolicy {
        CleanupPolicy {
            before_timestamp: Some(chrono::Utc::now() + chrono::Duration::hours(1)),
            before_version: Some(dataset.version().version),
            delete_unverified: true,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn a_cleanup_leaves_a_locked_file_and_removes_the_rest() {
        let fake = Arc::new(Fake::default());
        let (dataset, old) = overwritten_table(&fake).await;
        fake.locked.lock().unwrap().insert(old.clone());

        let removed = cleanup(&dataset, everything_old(&dataset), false)
            .await
            .unwrap();
        assert_eq!((removed.old_versions, removed.data_files), (1, 0));
        assert_eq!(removed.locked, 1);
        assert!(files(&fake, "data").contains(&old));
        assert_eq!(dataset.versions().await.unwrap().len(), 1);

        fake.locked.lock().unwrap().clear();
        let removed = cleanup(&dataset, everything_old(&dataset), false)
            .await
            .unwrap();
        assert_eq!((removed.data_files, removed.locked), (1, 0));
        assert!(!files(&fake, "data").contains(&old));
        assert_eq!(dataset.count_rows(None).await.unwrap(), 50);
    }

    #[tokio::test]
    async fn a_cleanup_leaves_a_locked_manifest() {
        let fake = Arc::new(Fake::default());
        let (dataset, old) = overwritten_table(&fake).await;
        let current = format!("/buckets/vb/{}", dataset.manifest_location().path);
        let manifests = files(&fake, "_versions");
        let locked = manifests.iter().find(|path| **path != current).unwrap();
        fake.locked.lock().unwrap().insert(locked.clone());

        for data_files in [1, 0] {
            let removed = cleanup(&dataset, everything_old(&dataset), false)
                .await
                .unwrap();
            assert_eq!((removed.old_versions, removed.locked), (0, 1));
            assert_eq!(removed.data_files, data_files);
        }
        assert_eq!(files(&fake, "_versions"), manifests);
        assert!(!files(&fake, "data").contains(&old));
    }

    /// The rows a purge was asked for are still in the locked file, so it is
    /// served only once that is gone.
    #[tokio::test]
    async fn a_purge_waits_for_a_locked_file() {
        let fake = Arc::new(Fake::default());
        let (mut dataset, old) = overwritten_table(&fake).await;
        fake.locked.lock().unwrap().insert(old.clone());
        let token = purge::request_purge(&mut dataset).await.unwrap();

        for _ in 0..2 {
            let stats = purge::purge(&mut dataset, &token).await.unwrap();
            assert_eq!((stats.files_locked, stats.served), (1, false));
            assert_eq!(stats.old_versions, 0);
            assert!(purge::pending(dataset.config()).is_some());
        }

        fake.locked.lock().unwrap().clear();
        let stats = purge::purge(&mut dataset, &token).await.unwrap();
        assert_eq!((stats.files_locked, stats.served), (0, true));
        assert!(!files(&fake, "data").contains(&old));
        assert!(purge::pending(dataset.config()).is_none());
    }
}
