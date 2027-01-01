//! Version cleanup on a table with files under S3 Object Lock.
//!
//! The filer refuses to delete such a file, and Lance ends a cleanup at the
//! first delete that fails, so one locked file would keep every other old
//! file of the table until its lock ends. The cleanup leaves it and goes on,
//! with an old version that references it, so that a later one still knows the
//! file and removes both once the lock has ended.

use std::collections::HashSet;
use std::fmt;
use std::ops::Range;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use lance::Dataset;
use lance::dataset::cleanup::{CleanupPolicy, cleanup_old_versions};
use lance::io::WrappingObjectStore;
use lance_table::io::commit::ManifestLocation;
use lance_table::io::deletion::deletion_file_path;
use lance_table::io::manifest::{read_manifest, read_manifest_indexes};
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

/// [`cleanup_old_versions`], leaving the files under Object Lock and, for
/// each, one old version that references it. That version is listed but no
/// longer readable: what only it referenced is removed all the same. With
/// `hold_versions` every old version stays listed while such a file is left.
pub async fn cleanup(
    dataset: &Dataset,
    policy: CleanupPolicy,
    hold_versions: bool,
) -> lance::Result<Removed> {
    let keep = Arc::new(KeepLocked {
        dataset: dataset.clone(),
        hold_versions,
        kept: Default::default(),
    });
    let dataset =
        dataset.with_object_store_wrappers([keep.clone() as Arc<dyn WrappingObjectStore>]);
    let stats = cleanup_old_versions(&dataset, policy).await?;
    let kept = keep.kept.lock().unwrap();
    // Lance counts a file before it deletes it.
    Ok(Removed {
        old_versions: stats.old_versions.saturating_sub(kept.files.old_versions),
        data_files: stats
            .data_files_removed
            .saturating_sub(kept.files.data_files),
        bytes: stats.bytes_removed.saturating_sub(kept.files.bytes),
        locked: kept.files.locked,
    })
}

#[derive(Debug, Default)]
struct Kept {
    files: Removed,
    /// The [`reference`]s of locked files no version held so far has.
    unheld: HashSet<Path>,
}

struct KeepLocked {
    dataset: Dataset,
    hold_versions: bool,
    kept: Arc<Mutex<Kept>>,
}

impl fmt::Debug for KeepLocked {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeepLocked").finish_non_exhaustive()
    }
}

impl WrappingObjectStore for KeepLocked {
    fn wrap(&self, _prefix: &str, original: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
        Arc::new(KeepLockedStore {
            inner: original,
            dataset: Arc::new(self.dataset.clone()),
            hold_versions: self.hold_versions,
            kept: self.kept.clone(),
        })
    }
}

#[derive(Clone)]
struct KeepLockedStore {
    inner: Arc<dyn ObjectStore>,
    dataset: Arc<Dataset>,
    hold_versions: bool,
    kept: Arc<Mutex<Kept>>,
}

impl fmt::Debug for KeepLockedStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

/// The directory of the table, two above any of its manifests.
fn table_root(manifest: &Path) -> Path {
    let depth = manifest.parts().count().saturating_sub(2);
    manifest.parts().take(depth).collect()
}

/// What a manifest names to reference `file`: the directory of an index, the
/// data file of a blob, and any other file itself.
fn reference(root: &Path, file: &Path) -> Path {
    let Some(below) = file.prefix_match(root) else {
        return file.clone();
    };
    let below: Vec<_> = below.collect();
    match &below[..] {
        [dir, index, ..] if dir.as_ref() == "_indices" => {
            root.clone().join(dir.clone()).join(index.clone())
        }
        [dir, data_file, _] if dir.as_ref() == "data" => root
            .clone()
            .join(dir.clone())
            .join(format!("{}.lance", data_file.as_ref())),
        _ => file.clone(),
    }
}

/// The [`reference`]s the manifest at `location` has.
async fn references(dataset: &Dataset, location: &Path, size: u64) -> lance::Result<HashSet<Path>> {
    let store = dataset.object_store(None).await?;
    let root = table_root(location);
    let manifest = read_manifest(&store, location, Some(size)).await?;
    let manifest_location = ManifestLocation {
        version: manifest.version,
        path: location.clone(),
        size: Some(size),
        naming_scheme: dataset.manifest_location().naming_scheme,
        e_tag: None,
    };
    let indices = read_manifest_indexes(&store, &manifest_location, &manifest).await?;
    let mut found = HashSet::new();
    for fragment in manifest.fragments.iter() {
        for file in &fragment.files {
            found.insert(root.clone().join("data").join(file.path.as_str()));
        }
        if let Some(deletions) = &fragment.deletion_file {
            found.insert(deletion_file_path(&root, fragment.id, deletions));
        }
    }
    if let Some(transaction) = &manifest.transaction_file {
        found.insert(
            root.clone()
                .join("_transactions")
                .join(transaction.as_str()),
        );
    }
    for index in indices {
        found.insert(root.clone().join("_indices").join(index.uuid.to_string()));
    }
    Ok(found)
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
        if is_manifest(location)
            && let Some(size) = self.held(location).await?
        {
            self.keep(location, size);
            return Ok(());
        }
        match self.inner.delete(location).await {
            Err(Error::PermissionDenied { path, source }) => {
                let Some(locked) = source.downcast_ref::<Locked>() else {
                    return Err(Error::PermissionDenied { path, source });
                };
                tracing::info!("{location} is under S3 Object Lock and stays");
                self.keep(location, locked.size);
                let mut kept = self.kept.lock().unwrap();
                kept.files.locked += 1;
                if !is_manifest(location) {
                    let root = table_root(&self.dataset.manifest_location().path);
                    kept.unheld.insert(reference(&root, location));
                }
                Ok(())
            }
            deleted => deleted,
        }
    }

    /// The size of the manifest at `location` if it has to stay for a locked
    /// file. Lance removes the manifests after all other files, so those that
    /// are locked are known by now.
    async fn held(&self, location: &Path) -> Result<Option<u64>> {
        {
            let kept = self.kept.lock().unwrap();
            if kept.files.locked == 0 || !self.hold_versions && kept.unheld.is_empty() {
                return Ok(None);
            }
        }
        let size = self.inner.head(location).await?.size;
        if self.hold_versions {
            return Ok(Some(size));
        }
        let references = references(&self.dataset, location, size)
            .await
            .map_err(|err| Error::Generic {
                store: "KeepLocked",
                source: Box::new(err),
            })?;
        let mut kept = self.kept.lock().unwrap();
        let unheld = kept.unheld.len();
        kept.unheld.retain(|file| !references.contains(file));
        Ok((kept.unheld.len() < unheld).then_some(size))
    }

    fn keep(&self, location: &Path, size: u64) {
        let files = &mut self.kept.lock().unwrap().files;
        files.old_versions += is_manifest(location) as u64;
        files.data_files += is_data_file(location) as u64;
        files.bytes += size;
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

    /// A table on `fake` whose `versions` each replaced all rows, as a job
    /// opens it, and the data file only the first one references.
    async fn overwritten_table(fake: &Arc<Fake>, versions: i64) -> (Dataset, String) {
        let wrapper: Arc<dyn WrappingObjectStore> = Arc::new(reads(fake.clone()));
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let description = TableDescription {
            location: "s3://vb/vector/idx".to_string(),
            storage_options: Default::default(),
            managed_versioning: false,
        };
        let mut old = HashSet::new();
        for version in 0..versions {
            let start = version * 100;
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
            if version == 0 {
                old = files(fake, "data");
            }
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
        let (dataset, old) = overwritten_table(&fake, 2).await;
        fake.locked.lock().unwrap().insert(old.clone());

        let removed = cleanup(&dataset, everything_old(&dataset), false)
            .await
            .unwrap();
        assert_eq!((removed.old_versions, removed.data_files), (0, 0));
        assert_eq!(removed.locked, 1);
        assert!(files(&fake, "data").contains(&old));
        // The old version stays too, so the table is still over its floor.
        assert_eq!(dataset.versions().await.unwrap().len(), 2);

        fake.locked.lock().unwrap().clear();
        let removed = cleanup(&dataset, everything_old(&dataset), false)
            .await
            .unwrap();
        assert_eq!((removed.data_files, removed.locked), (1, 0));
        assert_eq!(removed.old_versions, 1);
        assert!(!files(&fake, "data").contains(&old));
        assert_eq!(dataset.versions().await.unwrap().len(), 1);
        assert_eq!(dataset.count_rows(None).await.unwrap(), 50);
    }

    #[tokio::test]
    async fn a_cleanup_leaves_a_locked_manifest() {
        let fake = Arc::new(Fake::default());
        let (dataset, old) = overwritten_table(&fake, 2).await;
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
        let (mut dataset, old) = overwritten_table(&fake, 2).await;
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

    /// Only the version that references the locked file stays for it.
    #[tokio::test]
    async fn a_cleanup_removes_the_versions_without_a_locked_file() {
        let fake = Arc::new(Fake::default());
        let (dataset, old) = overwritten_table(&fake, 4).await;
        fake.locked.lock().unwrap().insert(old.clone());

        for old_versions in [2, 0] {
            let removed = cleanup(&dataset, everything_old(&dataset), false)
                .await
                .unwrap();
            assert_eq!((removed.old_versions, removed.locked), (old_versions, 1));
            let left = dataset.versions().await.unwrap();
            let left: Vec<u64> = left.iter().map(|v| v.version).collect();
            assert_eq!(left, [1, 4]);
        }
    }

    /// A cleanup before the purge left a young file under Object Lock: the
    /// purge still finds it.
    #[tokio::test]
    async fn a_purge_waits_for_a_file_an_earlier_cleanup_left() {
        let fake = Arc::new(Fake::default());
        let (mut dataset, old) = overwritten_table(&fake, 2).await;
        fake.locked.lock().unwrap().insert(old.clone());
        let policy = purge_policy(&dataset).await;
        let removed = cleanup(&dataset, policy, false).await.unwrap();
        assert_eq!(removed.locked, 1);

        let token = purge::request_purge(&mut dataset).await.unwrap();
        let stats = purge::purge(&mut dataset, &token).await.unwrap();
        assert_eq!((stats.files_locked, stats.served), (1, false));

        fake.locked.lock().unwrap().clear();
        let stats = purge::purge(&mut dataset, &token).await.unwrap();
        assert_eq!((stats.files_locked, stats.served), (0, true));
        assert!(!files(&fake, "data").contains(&old));
    }

    async fn purge_policy(dataset: &Dataset) -> CleanupPolicy {
        crate::jobs::cleanup::retention_policy(dataset, 0, 1)
            .await
            .unwrap()
            .expect("an old version")
    }

    #[test]
    fn a_manifest_references_an_index_by_its_directory_and_a_blob_by_its_data_file() {
        let root = Path::from("vector/idx");
        for (file, expected) in [
            ("data/a.lance", "data/a.lance"),
            ("data/a/01.blob", "data/a.lance"),
            ("_indices/u1/index.idx", "_indices/u1"),
            ("_indices/u1/part/x.lance", "_indices/u1"),
            ("_deletions/0-1-2.arrow", "_deletions/0-1-2.arrow"),
            ("_transactions/1-x.txn", "_transactions/1-x.txn"),
        ] {
            assert_eq!(
                reference(&root, &Path::from(format!("vector/idx/{file}"))),
                Path::from(format!("vector/idx/{expected}")),
            );
        }
        assert_eq!(
            table_root(&Path::from("vector/idx/_versions/1.manifest")),
            root
        );
    }
}
