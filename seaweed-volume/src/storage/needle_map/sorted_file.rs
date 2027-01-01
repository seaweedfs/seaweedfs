//! Disk-backed needle map for read-only volumes, mirroring Go's
//! `weed/storage/needle_map_sorted_file.go`.
//!
//! A read-only or cloud-tiered volume does not need its index in RAM: `.sdx` is
//! the `.idx` rewritten as a sorted array of live entries, so a lookup is a
//! binary search on disk. Deletes append a tombstone to the tail of `.idx` and
//! mark the `.sdx` record in place.
//!
//! The map holds no descriptor of its own — both files are borrowed per
//! operation from [`file_pool`](super::file_pool) — so a volume nobody is
//! reading costs zero fds and zero index bytes of RAM.

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, RwLock};

use super::file_pool::pooled_index_files;
use crate::storage::idx;
use crate::storage::io::read_exact_at;
use crate::storage::io_error::is_full_disk;
use crate::storage::needle_map::{CompactNeedleMap, NeedleMapMetric, NeedleValue};
use crate::storage::types::*;

/// Entries per positional read when scanning `.sdx` end to end.
const ROWS_TO_READ: u64 = 1024;

/// Byte offset of the `Size` field inside a 17-byte index entry.
const ENTRY_SIZE_OFFSET: u64 = (NEEDLE_ID_SIZE + OFFSET_SIZE) as u64;

/// Appends made since the last sync, plus the tail offset the next tombstone
/// goes to. Seeded from the `.idx` size at open so a delete appends instead of
/// overwriting the front of the file.
struct IndexTail {
    offset: u64,
    needs_sync: bool,
}

pub struct SortedFileNeedleMap {
    metric: NeedleMapMetric,
    index_file_name: String,
    db_file_name: String,
    db_file_size: i64,
    tail: Mutex<IndexTail>,
    /// Needles whose tombstone is durable in `.idx` but whose `.sdx` record
    /// this process could not mark. `.sdx` is only a search accelerator over
    /// `.idx`, so a stale record there would keep serving bytes the volume has
    /// already accepted a delete for, until a reload rebuilds it. Lookups
    /// consult this first and report the needle deleted, which is what the
    /// next reload will conclude too.
    pending_tombstones: RwLock<HashMap<NeedleId, Offset>>,
    /// Test seam: forces the in-place `.sdx` mark to fail so the tests can
    /// exercise the "tombstone durable in `.idx`, mark did not land" path,
    /// which no portable filesystem trick reproduces (a read-only `.sdx`
    /// fails the borrow long before the mark).
    #[cfg(test)]
    fail_sdx_mark: std::sync::atomic::AtomicBool,
    /// Test seam: the disk fails the open of `.sdx`.
    #[cfg(test)]
    pub(crate) fail_sdx_open: std::sync::atomic::AtomicBool,
}

impl SortedFileNeedleMap {
    /// Open the sorted map for the volume whose index files share
    /// `index_base_file_name` (the path with no extension), regenerating `.sdx`
    /// when it is older than `.idx` or torn.
    pub fn open(index_base_file_name: &str, version: Version) -> io::Result<Self> {
        let index_file_name = format!("{index_base_file_name}.idx");
        let db_file_name = format!("{index_base_file_name}.sdx");

        if !is_sorted_file_fresh(&db_file_name, &index_file_name)
            || !holds_whole_entries(&db_file_name)
        {
            tracing::info!(sdx = %db_file_name, idx = %index_file_name, "generating sorted index");
            write_sorted_file_from_idx(&index_file_name, &db_file_name, version)?;
        }

        let db_file_size = std::fs::metadata(&db_file_name)?.len();
        if db_file_size % NEEDLE_MAP_ENTRY_SIZE as u64 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "{db_file_name} is {db_file_size} bytes, not whole {NEEDLE_MAP_ENTRY_SIZE}-byte entries"
                ),
            ));
        }
        let db_file_size = db_file_size as i64;
        let index_file_size = std::fs::metadata(&index_file_name)?.len();
        // Start appends at the last whole entry. A torn tail is overwritten by
        // the next tombstone rather than leaving every later row misaligned; the
        // metric walk below ignores it for the same reason.
        let index_file_size = index_file_size - index_file_size % NEEDLE_MAP_ENTRY_SIZE as u64;

        let metric = index_metric(&index_file_name, &db_file_name, version)?;

        Ok(SortedFileNeedleMap {
            metric,
            index_file_name,
            db_file_name,
            db_file_size,
            tail: Mutex::new(IndexTail {
                offset: index_file_size,
                needs_sync: false,
            }),
            pending_tombstones: RwLock::new(HashMap::new()),
            #[cfg(test)]
            fail_sdx_mark: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            fail_sdx_open: std::sync::atomic::AtomicBool::new(false),
        })
    }

    /// Path of the `.sdx` this map searches.
    pub fn db_file_name(&self) -> &str {
        &self.db_file_name
    }

    /// Path of the `.idx` this map appends tombstones to.
    pub fn index_file_name(&self) -> &str {
        &self.index_file_name
    }

    /// Look up a needle. An unreadable or torn `.sdx` — or a pooled reopen that
    /// fails — is an ERROR, not an absent needle: swallowing it would answer a
    /// read with "not found" and let a delete report success without recording
    /// a tombstone, both of which look like data loss to the caller.
    pub fn get(&self, key: NeedleId) -> io::Result<Option<NeedleValue>> {
        if let Some(offset) = self
            .pending_tombstones
            .read()
            .expect("pending tombstones lock")
            .get(&key)
            .copied()
        {
            return Ok(Some(NeedleValue {
                offset,
                size: TOMBSTONE_FILE_SIZE,
            }));
        }
        // The error is returned as it is: its OS code tells a failing disk.
        let file = self
            .open_sdx()
            .inspect_err(|e| tracing::warn!(sdx = %self.db_file_name, "open sorted index: {e}"))?;
        match search_sorted_index(&file, self.db_file_size, key)? {
            Some((_, offset, size)) => Ok(Some(NeedleValue { offset, size })),
            None => Ok(None),
        }
    }

    fn open_sdx(&self) -> io::Result<Arc<File>> {
        #[cfg(test)]
        if self.fail_sdx_open.load(Ordering::Relaxed) {
            return Err(crate::storage::volume::media_error_for_test());
        }
        pooled_index_files().borrow(&self.db_file_name, false)
    }

    /// Always an error: a volume backed by `.sdx` is read-only. Mirrors Go's
    /// `SortedFileNeedleMap.Put`.
    pub fn put(&mut self, _key: NeedleId, _offset: Offset, _size: Size) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("needle map {} is read only", self.db_file_name),
        ))
    }

    /// Append a tombstone for `key` to `.idx` and mark its `.sdx` record
    /// deleted. A key that is absent or already deleted is a no-op, matching
    /// Go.
    pub fn delete(&self, key: NeedleId, offset: Offset) -> io::Result<Option<Size>> {
        if self
            .pending_tombstones
            .read()
            .expect("pending tombstones lock")
            .contains_key(&key)
        {
            // Already tombstoned in `.idx`; a second tombstone would double
            // count, and the mark this process owes `.sdx` is still pending.
            return Ok(None);
        }
        let file = pooled_index_files().borrow(&self.db_file_name, true)?;
        let Some((entry_index, needle_offset, size)) =
            search_sorted_index(&file, self.db_file_size, key)?
        else {
            return Ok(None);
        };
        if size.is_deleted() {
            return Ok(None);
        }

        // Write to the index file first: .idx is the source of truth a reload
        // rebuilds .sdx from. If the in-place mark below then fails, the delete
        // is still durable and neither shape of failure corrupts the index: a
        // write that lands nothing leaves .sdx older than the .idx we just
        // appended to, so the next load rebuilds it, and a partial write leaves
        // the size field's leading 0xff behind, which reads back negative and so
        // already counts as deleted.
        self.append_to_index_file(key, offset, TOMBSTONE_FILE_SIZE)?;

        // Count against the `.idx` append, not the `.sdx` mark below: the
        // append is what a reload counts, and the retry path returns early
        // once the overlay records it, so a failed mark must not strand the
        // counters at their pre-delete values.
        self.metric.on_delete(&NeedleValue {
            offset: needle_offset,
            size,
        });

        // From here the delete is durable in `.idx`, so no lookup may report
        // this needle live again. Record it before touching `.sdx` and clear
        // the record only once that mark lands: if the mark fails, the entry
        // stays and lookups fail closed until a reload rebuilds `.sdx` from
        // the `.idx` that already carries the tombstone.
        self.pending_tombstones
            .write()
            .expect("pending tombstones lock")
            .insert(key, offset);

        self.mark_deleted_in_sdx(&file, entry_index).map_err(|e| {
            // That error says that the index is as it was, but it has the row.
            if is_full_disk(&e) {
                io::Error::other(e)
            } else {
                e
            }
        })?;
        self.pending_tombstones
            .write()
            .expect("pending tombstones lock")
            .remove(&key);

        Ok(Some(size))
    }

    /// Mark the `.sdx` record for `entry_index` deleted in place.
    fn mark_deleted_in_sdx(&self, file: &File, entry_index: u64) -> io::Result<()> {
        #[cfg(test)]
        if self
            .fail_sdx_mark
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return Err(io::Error::other("injected .sdx mark failure"));
        }
        let mut buf = [0u8; SIZE_SIZE];
        TOMBSTONE_FILE_SIZE.to_bytes(&mut buf);
        write_at(
            file,
            &buf,
            entry_index * NEEDLE_MAP_ENTRY_SIZE as u64 + ENTRY_SIZE_OFFSET,
        )
    }

    fn append_to_index_file(&self, key: NeedleId, offset: Offset, size: Size) -> io::Result<()> {
        let file = pooled_index_files().borrow(&self.index_file_name, true)?;
        let mut buf = [0u8; NEEDLE_MAP_ENTRY_SIZE];
        idx_entry_to_bytes(&mut buf, key, offset, size);

        let mut tail = self.tail.lock().unwrap();
        if let Err(e) = write_at(&file, &buf, tail.offset) {
            // A load refuses an index that ends in part of a row. If that
            // stays, it is no failure that leaves the index as it was.
            if file.metadata().map_err(io::Error::other)?.len() > tail.offset {
                file.set_len(tail.offset).map_err(io::Error::other)?;
            }
            return Err(e);
        }
        tail.offset += NEEDLE_MAP_ENTRY_SIZE as u64;
        tail.needs_sync = true;
        Ok(())
    }

    /// Answers from the offset the appends maintain rather than a stat: the
    /// heartbeat asks every volume for this on every beat, and a read-only
    /// volume's `.idx` only ever grows through `append_to_index_file`.
    pub fn index_file_size(&self) -> u64 {
        self.tail.lock().unwrap().offset
    }

    /// Flushes tombstones appended by [`delete`](Self::delete). A read-only
    /// volume that has never been deleted from — the overwhelming majority —
    /// opens nothing here, so shutting down a server holding hundreds of
    /// thousands of them costs no fsyncs.
    pub fn sync(&self) -> io::Result<()> {
        let mut tail = self.tail.lock().unwrap();
        if !tail.needs_sync {
            return Ok(());
        }
        let file = pooled_index_files().borrow(&self.index_file_name, true)?;
        file.sync_all()?;
        tail.needs_sync = false;
        Ok(())
    }

    /// Drops the pooled handles: the caller may be about to rename or remove
    /// these paths, and a descriptor left behind would keep answering reads
    /// from the old inode.
    pub fn close(&mut self) {
        let _ = self.sync();
        pooled_index_files().discard(&self.index_file_name);
        pooled_index_files().discard(&self.db_file_name);
    }

    /// Visit the live entries in ascending needle-id order, straight off `.sdx`.
    fn visit_live_entries<F>(&self, mut f: F) -> io::Result<()>
    where
        F: FnMut(NeedleId, &NeedleValue) -> io::Result<()>,
    {
        // A needle whose `.sdx` mark failed still reads live off the record.
        // `get` answers it from the overlay and so must every scan, or a
        // compaction would copy a deleted needle forward as live. Snapshot it
        // rather than hold the lock across the whole file.
        let pending = self
            .pending_tombstones
            .read()
            .expect("pending tombstones lock")
            .clone();
        let file = pooled_index_files().borrow(&self.db_file_name, false)?;
        let entry_count = self.db_file_size.max(0) as u64 / NEEDLE_MAP_ENTRY_SIZE as u64;
        // A batch per 1024 entries rather than a syscall per entry, matching
        // idx::walk_index_file. Positional reads, not a cursor: the handle is
        // shared with any other borrower, so a file position would race.
        let rows_per_read = ROWS_TO_READ.min(entry_count.max(1));
        let mut block = vec![0u8; rows_per_read as usize * NEEDLE_MAP_ENTRY_SIZE];
        let mut done: u64 = 0;
        while done < entry_count {
            let rows = rows_per_read.min(entry_count - done) as usize;
            let bytes = &mut block[..rows * NEEDLE_MAP_ENTRY_SIZE];
            read_exact_at(&file, bytes, done * NEEDLE_MAP_ENTRY_SIZE as u64)?;
            for entry in bytes.as_chunks::<NEEDLE_MAP_ENTRY_SIZE>().0 {
                let (key, offset, size) = idx_entry_from_bytes(entry);
                if offset.is_zero() || size.is_deleted() || pending.contains_key(&key) {
                    continue; // deleted in place, or still awaiting that mark
                }
                f(key, &NeedleValue { offset, size })?;
            }
            done += rows as u64;
        }
        Ok(())
    }

    /// Visit all live entries in ascending order by needle ID.
    pub fn ascending_visit<F, E>(&self, mut f: F) -> Result<(), E>
    where
        F: FnMut(NeedleId, &NeedleValue) -> Result<(), E>,
        E: From<String>,
    {
        let mut visit_error = None;
        self.visit_live_entries(|id, nv| {
            if let Err(e) = f(id, nv) {
                visit_error = Some(e);
                return Err(io::Error::other("visit aborted"));
            }
            Ok(())
        })
        .map_err(|e| visit_error.take().unwrap_or_else(|| E::from(e.to_string())))
    }

    pub fn iter_entries(&self) -> io::Result<Vec<(NeedleId, NeedleValue)>> {
        let mut entries = Vec::new();
        self.visit_live_entries(|id, nv| {
            entries.push((id, *nv));
            Ok(())
        })?;
        Ok(entries)
    }

    pub fn save_to_idx(&self, path: &str) -> io::Result<()> {
        let mut out = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)?;
        self.visit_live_entries(|id, nv| idx::write_index_entry(&mut out, id, nv.offset, nv.size))?;
        out.sync_all()
    }

    // ---- Metrics accessors ----

    pub fn content_size(&self) -> u64 {
        self.metric.file_byte_count.load(Ordering::Relaxed)
    }

    pub fn deleted_size(&self) -> u64 {
        self.metric.deletion_byte_count.load(Ordering::Relaxed)
    }

    pub fn file_count(&self) -> i64 {
        self.metric.file_count.load(Ordering::Relaxed)
    }

    pub fn deleted_count(&self) -> i64 {
        self.metric.deletion_count.load(Ordering::Relaxed)
    }

    pub fn max_file_key(&self) -> NeedleId {
        NeedleId(self.metric.max_file_key.load(Ordering::Relaxed))
    }

    pub fn max_needle_end(&self) -> i64 {
        self.metric.max_needle_end.load(Ordering::Relaxed)
    }
}

impl Drop for SortedFileNeedleMap {
    fn drop(&mut self) {
        self.close();
    }
}

/// Whether a sorted index is a whole number of entries. A torn one is treated
/// like a stale one and rebuilt: truncation bumps the mtime, so the staleness
/// check alone would trust it, and flooring the entry count would silently hide
/// the last needle — which a later compaction would then drop for good. Go
/// writes `.sdx` in place, so a crash mid-generation can leave one behind.
fn holds_whole_entries(db_file_name: &str) -> bool {
    std::fs::metadata(db_file_name)
        .map(|m| m.len() % NEEDLE_MAP_ENTRY_SIZE as u64 == 0)
        .unwrap_or(false)
}

/// `.sdx` is stale when it is not newer than `.idx`; writes always land in
/// `.idx` first. Mirrors Go's `isSortedFileFresh`.
fn is_sorted_file_fresh(db_file_name: &str, index_file_name: &str) -> bool {
    let (Ok(db), Ok(index)) = (
        std::fs::metadata(db_file_name),
        std::fs::metadata(index_file_name),
    ) else {
        return false;
    };
    match (db.modified(), index.modified()) {
        (Ok(db_time), Ok(index_time)) => db_time > index_time,
        _ => false,
    }
}

/// Rewrite `.idx` as a sorted array of the entries that are still live, the
/// same file Go's `WriteSortedFileFromIdx` produces: last write wins per key,
/// and a tombstoned key is dropped entirely.
fn write_sorted_file_from_idx(
    index_file_name: &str,
    db_file_name: &str,
    version: Version,
) -> io::Result<()> {
    let mut index_file = File::open(index_file_name)?;
    let nm = CompactNeedleMap::load_from_idx(&mut index_file, version)?;

    let tmp_name = format!("{db_file_name}.tmp");
    let mut out = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&tmp_name)?;
    let write_result = nm
        .ascending_visit(|id, nv| {
            if nv.size.is_deleted() {
                return Ok(());
            }
            idx::write_index_entry(&mut out, id, nv.offset, nv.size).map_err(|e| e.to_string())
        })
        .map_err(io::Error::other)
        .and_then(|()| out.sync_all());
    if let Err(e) = write_result {
        let _ = std::fs::remove_file(&tmp_name);
        return Err(e);
    }
    drop(out);
    // Rename in: a crash mid-generation must not leave a short .sdx that looks
    // fresh and silently hides needles.
    std::fs::rename(&tmp_name, db_file_name)
}

/// Counters equivalent to Go's `needleMapMetricFromIndexFile`, derived without
/// its bloom filter — and so without its false positives or its per-volume
/// allocation.
///
/// Go counts every `.idx` put row in `FileCounter` and tombstones in neither
/// counter, so a key costs one deletion per put that is no longer its live
/// row. The live rows are exactly the unmarked entries `.sdx` holds, so
/// `DeletionCounter = puts - live` and
/// `DeletionByteCounter = put bytes in .idx - live bytes in .sdx`, each
/// computable in one sequential pass with no per-key state.
fn index_metric(
    index_file_name: &str,
    db_file_name: &str,
    version: Version,
) -> io::Result<NeedleMapMetric> {
    let metric = NeedleMapMetric::default();

    let is_put = |offset: Offset, size: Size| !offset.is_zero() && !size.is_deleted();

    let mut puts: i64 = 0;
    let mut put_bytes: u64 = 0;
    let mut index_file = File::open(index_file_name)?;
    idx::walk_index_file(&mut index_file, 0, |key, offset, size| {
        metric.maybe_set_max_file_key(key);
        metric.maybe_set_max_needle_end(offset, size, version);
        if is_put(offset, size) {
            puts += 1;
            put_bytes += size.0 as u64;
        }
        Ok(())
    })?;

    let mut live: i64 = 0;
    let mut live_bytes: u64 = 0;
    let mut db_file = File::open(db_file_name)?;
    idx::walk_index_file(&mut db_file, 0, |_, offset, size| {
        if is_put(offset, size) {
            live += 1;
            live_bytes += size.0 as u64;
        }
        Ok(())
    })?;

    metric.file_count.store(puts, Ordering::Relaxed);
    metric.file_byte_count.store(put_bytes, Ordering::Relaxed);
    metric
        .deletion_count
        .store((puts - live).max(0), Ordering::Relaxed);
    metric
        .deletion_byte_count
        .store(put_bytes.saturating_sub(live_bytes), Ordering::Relaxed);
    Ok(metric)
}

/// Binary search the sorted index for `key`, returning its entry index along
/// with the record. Mirrors Go's `SearchNeedleFromSortedIndex`.
fn search_sorted_index(
    file: &File,
    file_size: i64,
    key: NeedleId,
) -> io::Result<Option<(u64, Offset, Size)>> {
    let mut lo: u64 = 0;
    let mut hi: u64 = file_size.max(0) as u64 / NEEDLE_MAP_ENTRY_SIZE as u64;
    let mut buf = [0u8; NEEDLE_MAP_ENTRY_SIZE];
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        read_exact_at(file, &mut buf, mid * NEEDLE_MAP_ENTRY_SIZE as u64)?;
        let (entry_key, offset, size) = idx_entry_from_bytes(&buf);
        if entry_key == key {
            return Ok(Some((mid, offset, size)));
        }
        if entry_key < key {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    Ok(None)
}

fn write_at(file: &File, buf: &[u8], offset: u64) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.write_all_at(buf, offset)
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        let mut written = 0;
        let mut at = offset;
        while written < buf.len() {
            let n = file.seek_write(&buf[written..], at)?;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "seek_write wrote nothing",
                ));
            }
            written += n;
            at += n as u64;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write as _;

    fn version() -> Version {
        VERSION_3
    }

    /// Write an .idx with the given rows, in order.
    fn write_idx(path: &str, rows: &[(u64, u32, i32)]) {
        let mut f = File::create(path).unwrap();
        for &(key, offset, size) in rows {
            let mut buf = [0u8; NEEDLE_MAP_ENTRY_SIZE];
            idx_entry_to_bytes(
                &mut buf,
                NeedleId(key),
                Offset::from_actual_offset(offset as i64),
                Size(size),
            );
            f.write_all(&buf).unwrap();
        }
        f.sync_all().unwrap();
    }

    fn base(dir: &tempfile::TempDir) -> String {
        dir.path().join("7").to_str().unwrap().to_string()
    }

    #[test]
    fn get_finds_live_needles_and_skips_deleted_ones() {
        let dir = tempfile::tempdir().unwrap();
        let base = base(&dir);
        write_idx(
            &format!("{base}.idx"),
            &[
                (1, 8, 100),
                (2, 16, 200),
                (3, 24, 300),
                (2, 0, -1), // tombstone
            ],
        );

        let m = SortedFileNeedleMap::open(&base, version()).unwrap();
        assert_eq!(m.get(NeedleId(1)).unwrap().unwrap().size, Size(100));
        assert_eq!(m.get(NeedleId(3)).unwrap().unwrap().size, Size(300));
        // A key tombstoned before the .sdx was written is not in it at all.
        assert!(m.get(NeedleId(2)).unwrap().is_none());
        assert!(m.get(NeedleId(99)).unwrap().is_none());
    }

    /// A delete without room for its row leaves the index as it was. Mirrors
    /// Go's TestRowForAFullDiskLeavesTheIndexAsItWas.
    #[cfg(target_os = "linux")]
    #[test]
    fn delete_on_a_full_disk_leaves_the_index_as_it_was() {
        let dir = tempfile::tempdir().unwrap();
        let base = base(&dir);
        write_idx(&format!("{base}.idx"), &[(1, 8, 100)]);
        let mut m = SortedFileNeedleMap::open(&base, version()).unwrap();
        let name = std::mem::replace(&mut m.index_file_name, "/dev/full".into());

        let row = Offset::from_actual_offset(80);
        let e = m.delete(NeedleId(1), row).unwrap_err();
        assert!(is_full_disk(&e), "{e}");
        assert_eq!(m.get(NeedleId(1)).unwrap().unwrap().size, Size(100));
        assert_eq!(m.deleted_count(), 0);

        m.index_file_name = name;
        m.delete(NeedleId(1), row).unwrap();
        assert_eq!(m.deleted_count(), 1);
        assert_eq!(
            std::fs::metadata(&m.index_file_name).unwrap().len(),
            2 * NEEDLE_MAP_ENTRY_SIZE as u64
        );
    }

    #[test]
    fn metrics_match_the_go_counters() {
        let dir = tempfile::tempdir().unwrap();
        let base = base(&dir);
        // key 1 rewritten once, key 2 deleted, key 3 live.
        write_idx(
            &format!("{base}.idx"),
            &[
                (1, 8, 100),
                (2, 16, 200),
                (1, 32, 150),
                (3, 24, 300),
                (2, 0, -1),
            ],
        );

        let m = SortedFileNeedleMap::open(&base, version()).unwrap();
        // Every put row counts, matching Go's FileCounter; the tombstone does not.
        assert_eq!(m.file_count(), 4);
        assert_eq!(m.content_size(), 100 + 200 + 150 + 300);
        // Superseded row for key 1, plus the put of the deleted key 2.
        assert_eq!(m.deleted_count(), 2);
        assert_eq!(m.deleted_size(), 100 + 200);
        assert_eq!(m.max_file_key(), NeedleId(3));
    }

    #[test]
    fn put_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let base = base(&dir);
        write_idx(&format!("{base}.idx"), &[(1, 8, 100)]);

        let mut m = SortedFileNeedleMap::open(&base, version()).unwrap();
        let err = m
            .put(NeedleId(2), Offset::from_actual_offset(16), Size(10))
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn delete_appends_a_tombstone_to_the_idx_tail() {
        let dir = tempfile::tempdir().unwrap();
        let base = base(&dir);
        let idx_path = format!("{base}.idx");
        write_idx(&idx_path, &[(1, 8, 100), (2, 16, 200), (3, 24, 300)]);
        let before = std::fs::metadata(&idx_path).unwrap().len();

        let m = SortedFileNeedleMap::open(&base, version()).unwrap();
        assert_eq!(
            m.delete(NeedleId(2), Offset::from_actual_offset(16))
                .unwrap(),
            Some(Size(200))
        );

        // Appended, not overwritten from the front.
        let after = std::fs::metadata(&idx_path).unwrap().len();
        assert_eq!(after, before + NEEDLE_MAP_ENTRY_SIZE as u64);
        assert_eq!(m.index_file_size(), after);

        let mut rows = Vec::new();
        let mut f = File::open(&idx_path).unwrap();
        idx::walk_index_file(&mut f, 0, |key, _, size| {
            rows.push((key, size));
            Ok(())
        })
        .unwrap();
        assert_eq!(rows[0], (NeedleId(1), Size(100)));
        assert_eq!(rows[1], (NeedleId(2), Size(200)));
        assert_eq!(rows[2], (NeedleId(3), Size(300)));
        assert_eq!(rows[3], (NeedleId(2), TOMBSTONE_FILE_SIZE));

        // .sdx is marked in place, so the needle reads back as a tombstone
        // without a reload — the same contract Go's Get has, where callers
        // check size.is_deleted().
        assert!(m.get(NeedleId(2)).unwrap().unwrap().size.is_deleted());
        assert!(
            m.delete(NeedleId(2), Offset::from_actual_offset(16))
                .unwrap()
                .is_none()
        );
        assert!(!m.get(NeedleId(1)).unwrap().unwrap().size.is_deleted());
    }

    #[test]
    fn delete_moves_the_counters_where_a_reload_would() {
        let dir = tempfile::tempdir().unwrap();
        let base = base(&dir);
        write_idx(
            &format!("{base}.idx"),
            &[(1, 8, 100), (2, 16, 200), (3, 24, 300)],
        );

        let m = SortedFileNeedleMap::open(&base, version()).unwrap();
        assert_eq!(
            (m.file_count(), m.deleted_count(), m.deleted_size()),
            (3, 0, 0)
        );

        m.delete(NeedleId(2), Offset::from_actual_offset(16))
            .unwrap();
        let live = m.file_count() - m.deleted_count();
        assert_eq!(live, 2, "one of the three needles is gone");
        assert_eq!(m.deleted_size(), 200);
        assert_eq!(m.content_size(), 600, "a delete does not shrink .idx bytes");

        // A reload recomputes from .idx and .sdx; the runtime numbers must
        // already agree with it or the heartbeat jumps at every restart.
        drop(m);
        let reloaded = SortedFileNeedleMap::open(&base, version()).unwrap();
        assert_eq!(reloaded.file_count(), 3);
        assert_eq!(reloaded.deleted_count(), 1);
        assert_eq!(reloaded.deleted_size(), 200);
        assert_eq!(reloaded.content_size(), 600);

        // Deleting again is a no-op and must not move them further.
        reloaded
            .delete(NeedleId(2), Offset::from_actual_offset(16))
            .unwrap();
        assert_eq!((reloaded.file_count(), reloaded.deleted_count()), (3, 1));
    }

    #[test]
    fn a_torn_idx_tail_does_not_misalign_appends() {
        let dir = tempfile::tempdir().unwrap();
        let base = base(&dir);
        let idx_path = format!("{base}.idx");
        write_idx(&idx_path, &[(1, 8, 100), (2, 16, 200)]);
        // A short write left half a record behind. Seeding the append offset
        // from the raw file length would put every later row off by five bytes.
        {
            use std::io::Write as _;
            let mut f = OpenOptions::new().append(true).open(&idx_path).unwrap();
            f.write_all(&[0xab; 5]).unwrap();
        }

        let m = SortedFileNeedleMap::open(&base, version()).unwrap();
        assert_eq!(m.index_file_size(), 2 * NEEDLE_MAP_ENTRY_SIZE as u64);
        m.delete(NeedleId(1), Offset::from_actual_offset(8))
            .unwrap();

        let mut rows = Vec::new();
        let mut f = File::open(&idx_path).unwrap();
        idx::walk_index_file(&mut f, 0, |key, _, size| {
            rows.push((key, size));
            Ok(())
        })
        .unwrap();
        assert_eq!(
            std::fs::metadata(&idx_path).unwrap().len(),
            3 * NEEDLE_MAP_ENTRY_SIZE as u64,
            "the tombstone should have overwritten the torn tail"
        );
        assert_eq!(rows[0], (NeedleId(1), Size(100)));
        assert_eq!(rows[1], (NeedleId(2), Size(200)));
        assert_eq!(rows[2], (NeedleId(1), TOMBSTONE_FILE_SIZE));
    }

    #[test]
    fn torn_sdx_is_regenerated() {
        let dir = tempfile::tempdir().unwrap();
        let base = base(&dir);
        write_idx(
            &format!("{base}.idx"),
            &[(1, 8, 100), (2, 16, 200), (3, 24, 300)],
        );

        // Build a good .sdx, then lop off part of its last record. Truncation
        // bumps the mtime, so the staleness check sees a *fresher* file than the
        // .idx — without the whole-entry check the map would trust it and needle
        // 3 would disappear.
        drop(SortedFileNeedleMap::open(&base, version()).unwrap());
        let good = std::fs::metadata(format!("{base}.sdx")).unwrap().len();
        assert_eq!(good, 3 * NEEDLE_MAP_ENTRY_SIZE as u64);
        let sdx = OpenOptions::new()
            .write(true)
            .open(format!("{base}.sdx"))
            .unwrap();
        sdx.set_len(good - 5).unwrap();
        drop(sdx);
        pooled_index_files().discard(&format!("{base}.sdx"));
        // Truncation bumps the .sdx mtime, but "bumps" is only true at the
        // filesystem's timestamp granularity: where both writes land in the
        // same tick the torn file does not look fresher, and the precondition
        // below then fails for a reason the test is not about. Age the .idx the
        // way stale_sdx_is_regenerated does, so freshness is established rather
        // than raced for.
        filetime_backdate(&format!("{base}.idx"));
        assert!(
            std::fs::metadata(format!("{base}.sdx"))
                .unwrap()
                .modified()
                .unwrap()
                > std::fs::metadata(format!("{base}.idx"))
                    .unwrap()
                    .modified()
                    .unwrap(),
            "the torn file must look fresh, or the test proves nothing"
        );

        let m = SortedFileNeedleMap::open(&base, version()).unwrap();
        assert_eq!(
            std::fs::metadata(format!("{base}.sdx")).unwrap().len(),
            good
        );
        assert_eq!(m.get(NeedleId(3)).unwrap().unwrap().size, Size(300));
        assert_eq!(m.iter_entries().unwrap().len(), 3);
    }

    #[test]
    fn stale_sdx_is_regenerated() {
        let dir = tempfile::tempdir().unwrap();
        let base = base(&dir);
        write_idx(&format!("{base}.idx"), &[(1, 8, 100)]);
        // A short, stale .sdx from an older .idx must not be trusted.
        std::fs::write(format!("{base}.sdx"), b"").unwrap();
        filetime_backdate(&format!("{base}.sdx"));

        let m = SortedFileNeedleMap::open(&base, version()).unwrap();
        assert_eq!(m.get(NeedleId(1)).unwrap().unwrap().size, Size(100));
    }

    #[test]
    fn scan_spans_read_batches() {
        let dir = tempfile::tempdir().unwrap();
        let base = base(&dir);
        // Straddles ROWS_TO_READ so the batched scan has to stitch a full
        // batch, a second full batch and a short tail together.
        let total = ROWS_TO_READ as u32 * 2 + 7;
        let rows: Vec<(u64, u32, i32)> = (1..=total)
            .map(|i| (i as u64, i * 8, (i * 10) as i32))
            .collect();
        write_idx(&format!("{base}.idx"), &rows);

        let m = SortedFileNeedleMap::open(&base, version()).unwrap();
        let entries = m.iter_entries().unwrap();
        assert_eq!(entries.len(), total as usize);
        assert_eq!(entries[0].0, NeedleId(1));
        assert_eq!(entries[entries.len() - 1].0, NeedleId(total as u64));
        assert_eq!(entries[entries.len() - 1].1.size, Size((total * 10) as i32));
        // Every id is still reachable through the binary search.
        assert_eq!(
            m.get(NeedleId(total as u64)).unwrap().unwrap().size,
            Size((total * 10) as i32)
        );
    }

    #[test]
    fn iter_entries_reports_a_truncated_sdx() {
        let dir = tempfile::tempdir().unwrap();
        let base = base(&dir);
        write_idx(
            &format!("{base}.idx"),
            &[(1, 8, 100), (2, 16, 200), (3, 24, 300), (4, 32, 400)],
        );

        let m = SortedFileNeedleMap::open(&base, version()).unwrap();
        assert_eq!(m.iter_entries().unwrap().len(), 4);

        // Losing the tail of .sdx must surface as an error, not as a shorter
        // list: compaction takes this vector for the complete live set and would
        // otherwise commit a volume missing the needles it could not read.
        let sdx = OpenOptions::new()
            .write(true)
            .open(format!("{base}.sdx"))
            .unwrap();
        sdx.set_len(2 * NEEDLE_MAP_ENTRY_SIZE as u64).unwrap();
        drop(sdx);
        pooled_index_files().discard(m.db_file_name());

        let err = m.iter_entries().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
        assert!(m.save_to_idx(&format!("{base}.check")).is_err());
    }

    #[test]
    fn holds_no_descriptors_when_idle() {
        let dir = tempfile::tempdir().unwrap();
        let base = base(&dir);
        write_idx(&format!("{base}.idx"), &[(1, 8, 100), (2, 16, 200)]);

        let m = SortedFileNeedleMap::open(&base, version()).unwrap();
        let Some(_) = super::super::file_pool::open_index_fds(dir.path()) else {
            return; // cannot enumerate descriptors here
        };
        drop_pooled(&m);
        assert_eq!(
            super::super::file_pool::open_index_fds(dir.path()),
            Some(0),
            "an idle sorted map must hold no .idx/.sdx descriptor"
        );

        assert!(m.get(NeedleId(1)).unwrap().is_some());
        drop_pooled(&m);
        assert_eq!(
            super::super::file_pool::open_index_fds(dir.path()),
            Some(0),
            "a lookup must give its borrowed handle back"
        );
    }

    fn drop_pooled(m: &SortedFileNeedleMap) {
        pooled_index_files().discard(m.index_file_name());
        pooled_index_files().discard(m.db_file_name());
    }

    fn filetime_backdate(path: &str) {
        // Push the mtime into the past so the freshness check sees it as stale
        // even when both files were written within the same clock tick.
        let past = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1);
        let f = OpenOptions::new().write(true).open(path).unwrap();
        let _ = f.set_times(std::fs::FileTimes::new().set_modified(past));
    }

    /// A `.sdx` that cannot be read is an I/O error, never a lookup miss:
    /// reporting "not found" would answer reads with NotFound and let a delete
    /// acknowledge success without recording a tombstone.
    #[test]
    fn get_reports_io_errors_instead_of_missing() {
        let dir = tempfile::TempDir::new().unwrap();
        let base = base(&dir);
        write_idx(&format!("{base}.idx"), &[(1, 8, 100), (2, 16, 200)]);
        let m = SortedFileNeedleMap::open(&base, version()).unwrap();

        // Tear the .sdx before anything borrows it: the map still believes the
        // file holds the entries it recorded at open, so the binary search
        // reads past the end.
        let f = OpenOptions::new()
            .write(true)
            .open(format!("{base}.sdx"))
            .unwrap();
        f.set_len(3).unwrap();
        drop(f);

        let err = m
            .get(NeedleId(1))
            .expect_err("a torn .sdx must surface as an error, not a miss");
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof, "got {err}");
    }

    /// The deletion counters describe what a reload of `.idx` would count, so
    /// they belong to the durable append — not to the `.sdx` mark that may
    /// fail after it. Leaving them behind would report the volume as
    /// garbage-free while the tombstone already sits in `.idx`, and the
    /// idempotent retry never applies them either.
    #[test]
    fn delete_counts_against_the_durable_idx_append() {
        let dir = tempfile::TempDir::new().unwrap();
        let base = base(&dir);
        write_idx(&format!("{base}.idx"), &[(1, 8, 100), (2, 16, 200)]);
        let m = SortedFileNeedleMap::open(&base, version()).unwrap();
        let deleted_before = m.deleted_count();
        let bytes_before = m.deleted_size();

        m.fail_sdx_mark
            .store(true, std::sync::atomic::Ordering::Relaxed);
        m.delete(NeedleId(1), Offset::from_actual_offset(8))
            .expect_err("the injected mark failure must surface");

        assert_eq!(
            m.deleted_count(),
            deleted_before + 1,
            "a durable tombstone must move the deletion count"
        );
        assert_eq!(
            m.deleted_size(),
            bytes_before + 100,
            "a durable tombstone must move the deleted bytes"
        );
        assert!(
            m.get(NeedleId(1)).unwrap().unwrap().size.is_deleted(),
            "the needle must read as deleted while the mark is outstanding"
        );

        // The retry is a no-op: no second tombstone, no double counting.
        assert_eq!(
            m.delete(NeedleId(1), Offset::from_actual_offset(8))
                .unwrap(),
            None
        );
        assert_eq!(m.deleted_count(), deleted_before + 1);
        assert_eq!(m.deleted_size(), bytes_before + 100);
    }

    /// Once the tombstone is durable in `.idx`, no lookup may report the needle
    /// live again — even when marking the `.sdx` record fails.
    #[test]
    fn failed_sdx_mark_still_reads_deleted() {
        let dir = tempfile::TempDir::new().unwrap();
        let base = base(&dir);
        write_idx(&format!("{base}.idx"), &[(1, 8, 100), (2, 16, 200)]);
        let m = SortedFileNeedleMap::open(&base, version()).unwrap();

        // Simulate the mark failing after the .idx append landed.
        m.pending_tombstones
            .write()
            .unwrap()
            .insert(NeedleId(1), Offset::from_actual_offset(8));

        let nv = m.get(NeedleId(1)).unwrap().expect("entry still resolves");
        assert!(
            nv.size.is_deleted(),
            "a needle whose tombstone is durable must read as deleted, got {:?}",
            nv.size
        );
        // And a retry must not append a second tombstone for it.
        assert_eq!(
            m.delete(NeedleId(1), Offset::from_actual_offset(8))
                .unwrap(),
            None
        );
    }

    /// The scans feed compaction and the rebuilt `.idx`, so a needle the
    /// overlay reports deleted must not come back through them as live.
    #[test]
    fn failed_sdx_mark_is_hidden_from_scans() {
        let dir = tempfile::TempDir::new().unwrap();
        let base = base(&dir);
        write_idx(&format!("{base}.idx"), &[(1, 8, 100), (2, 16, 200)]);
        let m = SortedFileNeedleMap::open(&base, version()).unwrap();

        m.fail_sdx_mark
            .store(true, std::sync::atomic::Ordering::Relaxed);
        m.delete(NeedleId(1), Offset::from_actual_offset(8))
            .expect_err("the injected mark failure must surface");

        let ids: Vec<NeedleId> = m
            .iter_entries()
            .unwrap()
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        assert_eq!(ids, vec![NeedleId(2)], "iter_entries must drop the needle");

        let mut visited = Vec::new();
        m.ascending_visit(|id, _| {
            visited.push(id);
            Ok::<(), String>(())
        })
        .unwrap();
        assert_eq!(visited, vec![NeedleId(2)]);

        let saved = format!("{base}.check");
        m.save_to_idx(&saved).unwrap();
        let mut rows = Vec::new();
        idx::walk_index_file(&mut File::open(&saved).unwrap(), 0, |key, _, size| {
            rows.push((key, size));
            Ok(())
        })
        .unwrap();
        assert_eq!(
            rows,
            vec![(NeedleId(2), Size(200))],
            "save_to_idx must not write the needle back as live"
        );
    }
}

// Only meaningful with 5-byte offsets, which is what production Go builds use.
#[cfg(all(test, feature = "5bytes"))]
mod go_parity_tests {
    use super::*;

    /// The `.sdx` bytes Go's `WriteSortedFileFromIdx` produces for the fixture
    /// below, captured from `weed/storage/erasure_coding` built with
    /// `-tags 5BytesOffset`. A volume moved between a Go and a Rust server reads
    /// whichever `.sdx` is already on disk, so the two generators must agree
    /// byte for byte: sorted by needle id, last write wins, tombstoned keys
    /// dropped entirely.
    const GO_SDX_HEX: &str = "0000000000000001000000200000000096000000000000000300000018000000012c00000000000000040000003000000001900000000000000005000000080000\
0001f4";

    #[test]
    fn sdx_matches_the_bytes_go_writes() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("1").to_str().unwrap().to_string();

        // Rewrites, tombstones and out-of-order keys, matching the Go fixture.
        let rows: &[(u64, u32, i32)] = &[
            (5, 8, 500),
            (1, 16, 100),
            (3, 24, 300),
            (1, 32, 150),
            (2, 40, 200),
            (2, 0, -1),
            (4, 48, 400),
            (9, 56, 900),
            (9, 0, -1),
        ];
        let mut f = std::fs::File::create(format!("{base}.idx")).unwrap();
        for &(key, offset, size) in rows {
            let mut buf = [0u8; NEEDLE_MAP_ENTRY_SIZE];
            // The Go fixture stores raw offsets; scale by the padding so both
            // sides put the same bytes in the entry.
            idx_entry_to_bytes(
                &mut buf,
                NeedleId(key),
                Offset::from_actual_offset(offset as i64 * NEEDLE_PADDING_SIZE as i64),
                Size(size),
            );
            use std::io::Write as _;
            f.write_all(&buf).unwrap();
        }
        drop(f);

        write_sorted_file_from_idx(&format!("{base}.idx"), &format!("{base}.sdx"), VERSION_3)
            .unwrap();
        let sdx = std::fs::read(format!("{base}.sdx")).unwrap();
        let hex: String = sdx.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(hex, GO_SDX_HEX.replace('\n', ""));
    }
}
