//! Distributed EC read path. Mirror of `weed/storage/store_ec.go`'s
//! `readEcShardIntervals` → `readOneEcShardInterval` →
//! `readRemoteEcShardInterval` → `recoverOneRemoteEcShardInterval`
//! chain.
//!
//! The existing `EcVolume::read_ec_shard_needle` reads only locally-
//! mounted shards and returns `NotFound` if any interval requires a
//! shard held on a peer server. In a standard RS(10,4)-across-14
//! deployment each server holds one shard, so every read needs >=9
//! peer fetches. This module fills the gap by:
//!
//!   1. Locating the needle in `.ecx` and computing the per-interval
//!      (shard_id, shard_offset, size).
//!   2. Reading the local-resident intervals.
//!   3. For any remaining intervals, fetching from peer volume servers
//!      via `VolumeEcShardRead`. If the direct peer read fails, fan-out
//!      reads to other shards at the same (shard_offset, size) and
//!      rebuild the missing shard via Reed-Solomon — exactly Go's flow.
//!   4. Refreshing the per-EcVolume `shard_locations` cache from the
//!      master's `LookupEcVolume` RPC when the cached map is stale.
//!
//! All gRPC IO is async; the file IO runs on the blocking pool and
//! without the Store lock, which only resolves the volume: a disk that
//! is slow would otherwise hold up the volumes of the others. The cache
//! write-back briefly reacquires the EcVolume's internal `RwLock` so we
//! do not contend with the Store-level lock at all.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::{self, Seek, Write};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::future::join_all;
use futures::stream::{self, StreamExt};
use reed_solomon_erasure::galois_8::ReedSolomon;
use tokio::sync::{Semaphore, SemaphorePermit};
use tonic::Request;

use crate::pb::master_pb::{self, LookupEcVolumeRequest};
use crate::pb::volume_server_pb::{
    CopyFileRequest, VolumeEcBlobDeleteRequest, VolumeEcShardReadRequest, VolumeEcShardReadResponse,
};
use crate::server::disk_io;
use crate::server::grpc_client::{
    GrpcDialOptions, connect_channel, master_client, parse_grpc_address, volume_server_client,
};
use crate::server::volume_server::{VolumeServerState, to_http_address};
use crate::storage::disk_queue::{self, DiskQueue};
use crate::storage::erasure_coding::EcVolume;
use crate::storage::erasure_coding::ec_decoder::walk_live_needles;
use crate::storage::erasure_coding::ec_locate;
use crate::storage::erasure_coding::ec_shard::{ShardId, shard_id_try_from};
use crate::storage::erasure_coding::ec_volume::{EcIndex, EcJournalAppender, EcShardFile};
use crate::storage::io::read_exact_at;
use crate::storage::needle::needle::{Needle, NeedleError, get_actual_size};
use crate::storage::store::Store;
use crate::storage::store_ec_reconcile::EcVolumeMissingIndex;
use crate::storage::types::*;
use crate::storage::volume::{
    VolumeError, is_skippable_needle_read_error, read_needle_with, volume_file_name,
};

/// Bounds the fan-out of a single needle read. Mirrors Go's
/// `ecIntervalReadConcurrency`.
const INTERVAL_READ_CONCURRENCY: usize = 8;

/// Bounds the bytes EC recovery holds in flight across every concurrent read.
/// Recovery is the one read path that multiplies the served bytes — it keeps an
/// interval-sized buffer per shard alive until Reed-Solomon runs — and a peer
/// that is slow to fail holds each of them for the whole gRPC timeout, so a
/// burst of reads during a network blip walked the server into an OOM. Mirrors
/// Go's `ecRecoverBudget`.
const EC_RECOVER_BUDGET: usize = 256 << 20;
static EC_RECOVER_SEM: Semaphore = Semaphore::const_new(EC_RECOVER_BUDGET);

/// A share of the budget. The reads of local shards hold it as well: they go on
/// when the request is dropped.
type RecoverPermit = Arc<SemaphorePermit<'static>>;

/// One interval's data after Phase A.
enum IntervalResult {
    /// Already read from a locally-mounted shard.
    Local(Vec<u8>),
    /// Shard not local (or local read failed). Must be fetched.
    NeedRemote {
        shard_id: ShardId,
        shard_offset: i64,
        size: usize,
    },
}

/// An interval before Phase A reads it, with the file of its shard if that is
/// mounted here.
struct LocalInterval {
    file: Option<EcShardFile>,
    shard_id: ShardId,
    shard_offset: i64,
    size: usize,
}

impl LocalInterval {
    fn read(self) -> IntervalResult {
        if let Some(file) = &self.file {
            let mut buf = vec![0u8; self.size];
            let read = file.read_at(&mut buf, self.shard_offset as u64);
            if read.is_ok_and(|n| n == self.size) {
                return IntervalResult::Local(buf);
            }
        }
        IntervalResult::NeedRemote {
            shard_id: self.shard_id,
            shard_offset: self.shard_offset,
            size: self.size,
        }
    }
}

/// The intervals of one needle, all of whose local shards are on one disk.
struct LocalIntervals(Vec<LocalInterval>);

impl LocalIntervals {
    fn disk(&self) -> Option<Arc<DiskQueue>> {
        self.0.iter().find_map(|i| Some(i.file.as_ref()?.disk()))
    }

    /// On a disk that hangs the shards count as not local. `metas` are the same
    /// intervals.
    async fn read(
        self,
        state: &Arc<VolumeServerState>,
        metas: &[EcInterval],
    ) -> io::Result<Vec<IntervalResult>> {
        let read = read_blocking(self.disk(), state, |_| {
            Ok(self.0.into_iter().map(LocalInterval::read).collect())
        });
        match read.await {
            Err(e) if disk_queue::is_refused(&e) => Ok(metas
                .iter()
                .map(|iv| IntervalResult::NeedRemote {
                    shard_id: iv.shard_id,
                    shard_offset: iv.shard_offset,
                    size: iv.size,
                })
                .collect()),
            read => read,
        }
    }
}

/// Runs `read`, which waits for `disk`, on the blocking pool.
async fn read_blocking<T: Send + 'static>(
    disk: Option<Arc<DiskQueue>>,
    state: &Arc<VolumeServerState>,
    read: impl FnOnce(&Arc<VolumeServerState>) -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    let state = state.clone();
    disk_io::run(disk, move || read(&state)).await?
}

/// An index to begin a lookup with.
struct EcLookup {
    index: EcIndex,
    /// The needle is deleted, as is known without a read.
    deleted: bool,
}

/// Runs `read`, which begins with a lookup of the needle, on the disk with the
/// index of the EC volume. When that one hangs, another disk can have the index as
/// well, but not every delete. Mirrors Go's `ReadEcShardNeedle`.
async fn read_from_ec_index<T: Send + 'static>(
    state: &Arc<VolumeServerState>,
    vid: VolumeId,
    needle_id: NeedleId,
    read: impl FnOnce(&Arc<VolumeServerState>, Option<EcLookup>) -> io::Result<T>
    + Clone
    + Send
    + 'static,
) -> io::Result<T> {
    'lookup: loop {
        let indexes: Vec<(EcIndex, i64)> = {
            let store = state.store.read().unwrap();
            let volumes = store.find_all_ec_volumes(vid).into_iter();
            volumes.map(|v| (v.index(), v.encode_ts_ns)).collect()
        };
        let mut refused = None;
        for (index, encode_ts_ns) in indexes {
            if matches!(refused, Some((_, run)) if run != encode_ts_ns) {
                continue; // its index is of another encode run
            }
            let (disk, read_here) = (index.disk(), read.clone());
            let lookup = EcLookup {
                index: index.clone(),
                deleted: false,
            };
            let mut done = read_blocking(Some(disk), state, move |state| {
                read_here(state, Some(lookup))
            })
            .await;
            if done.as_ref().is_err_and(disk_queue::is_refused) && index.has_deleted(needle_id) {
                let (deleted, read_here) = (true, read.clone());
                let lookup = EcLookup { index, deleted };
                done = read_blocking(None, state, |state| read_here(state, Some(lookup))).await;
            }
            match done {
                Err(e) if disk_queue::is_refused(&e) => refused = Some((e, encode_ts_ns)),
                Err(e) if is_index_unmounted(&e) => continue 'lookup,
                done => return done,
            }
        }
        if let Some((e, _)) = refused {
            return Err(e);
        }
        let read_here = read.clone();
        match read_blocking(None, state, |state| read_here(state, None)).await {
            Err(e) if is_index_unmounted(&e) => {}
            done => return done,
        }
    }
}

/// The volume has another index than the lookup began with, maybe on another disk,
/// so the lookup begins again there.
#[derive(Debug, thiserror::Error)]
#[error("the index of the ec volume was unmounted")]
struct IndexUnmounted;

fn is_index_unmounted(e: &io::Error) -> bool {
    e.get_ref().is_some_and(|e| e.is::<IndexUnmounted>())
}

/// Hands `then` the EC volume with what its index says of the needle, `None` when
/// the volume is not mounted. The lookup reads without the store lock. `then` has
/// that lock, so it must not read. Fails with `IndexUnmounted` when the volume is
/// mounted, but not with the index of `lookup`.
fn with_ec_index_entry<T>(
    state: &VolumeServerState,
    vid: VolumeId,
    needle_id: NeedleId,
    lookup: Option<EcLookup>,
    then: impl FnOnce(&EcVolume, Option<(Offset, Size)>) -> T,
) -> io::Result<Option<T>> {
    let found = lookup.map(|EcLookup { index, deleted }| {
        let entry = if deleted {
            Ok(Some((Offset::default(), TOMBSTONE_FILE_SIZE)))
        } else {
            index.find(needle_id)
        };
        (index, entry)
    });
    let store = state.store.read().unwrap();
    let volumes = store.find_all_ec_volumes(vid);
    if volumes.is_empty() {
        return Ok(None);
    }
    if let Some((index, entry)) = found
        && let Some(ecv) = volumes.iter().find(|ecv| ecv.has_index(&index))
    {
        return Ok(Some(then(ecv, entry?)));
    }
    Err(io::Error::other(IndexUnmounted))
}

/// Snapshot extracted under the Store read lock so Phases B/C can run
/// without holding any sync lock across `.await`.
struct Snapshot {
    data_shards: u32,
    parity_shards: u32,
    version: Version,
    actual_size: usize,
    offset: Offset,
    size_for_parse: Size,
    intervals: Vec<IntervalResult>,
    /// Per-interval (shard_id, shard_offset, size) for the needle-rebuild
    /// pass: a parse failure retries the suspect ranges through Reed-Solomon.
    metas: Vec<EcInterval>,
    cached_locations: HashMap<ShardId, Vec<String>>,
    cache_refreshed_at: Option<Instant>,
    /// This volume's encode identity, carried to peers on remote shard reads so a
    /// shard from a different encode run is rejected rather than served at a
    /// mismatched offset. 0 for a pre-feature volume (lenient).
    encode_ts_ns: i64,
}

/// Why a distributed EC read has no needle to return.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EcMiss {
    NotFound,
    /// Tombstoned in the local `.ecx`/`.ecj`, or reported deleted by a peer.
    Deleted,
    VolumeNotFound,
}

/// Top-level entry point. Returns `Ok(None)` for any miss — absent,
/// deleted, or volume gone; errors propagate as `io::Error`.
pub async fn read_ec_shard_needle_distributed(
    state: &Arc<VolumeServerState>,
    vid: VolumeId,
    needle_id: NeedleId,
) -> io::Result<Option<Needle>> {
    Ok(read_ec_shard_needle_or_miss(state, vid, needle_id)
        .await?
        .ok())
}

/// Like `read_ec_shard_needle_distributed`, but says why there is no needle,
/// as Go's `ReadEcShardNeedle` tells `ErrorDeleted` from not-found.
pub async fn read_ec_shard_needle_or_miss(
    state: &Arc<VolumeServerState>,
    vid: VolumeId,
    needle_id: NeedleId,
) -> io::Result<Result<Needle, EcMiss>> {
    let read = read_ec_needle_record(state, vid, needle_id).await?;
    Ok(read.map(|(needle, _)| Needle {
        id: needle_id, // a damaged header can have another one
        ..needle
    }))
}

/// The needle, and the bytes of its record as they were encoded: a shard that
/// served corrupt bytes is made up for by the others. The checksum does not cover
/// the header, but a wrong id tells as well. If the others cannot make up for that,
/// the record is returned with it, as its data is right. Mirrors Go's
/// `readEcNeedleRecord`.
async fn read_ec_needle_record(
    state: &Arc<VolumeServerState>,
    vid: VolumeId,
    needle_id: NeedleId,
) -> io::Result<Result<(Needle, Vec<u8>), EcMiss>> {
    // Phase A — locate the needle, compute intervals, and read any
    // locally-mounted shard intervals.
    let phase_a = read_from_ec_index(state, vid, needle_id, move |state, lookup| {
        snapshot_needle(state, vid, needle_id, lookup)
    });
    let mut snapshot = match phase_a.await? {
        Ok((snapshot, None)) => snapshot,
        Ok((mut snapshot, Some(on_other_disk))) => {
            snapshot.intervals = on_other_disk.read(state, &snapshot.metas).await?;
            snapshot
        }
        Err(miss) => return Ok(Err(miss)),
    };

    // Phase B — refresh the shard_locations cache from the master if
    // it is stale. Do this lazily: if every needed interval was read
    // locally we can skip the master RPC entirely.
    let any_remote = snapshot
        .intervals
        .iter()
        .any(|r| matches!(r, IntervalResult::NeedRemote { .. }));
    let mut shard_locations = snapshot.cached_locations.clone();
    if any_remote {
        shard_locations = refresh_shard_locations(state, vid, &snapshot, shard_locations).await;
    }

    // Phase C — fetch missing intervals, reconstructing when the direct peer
    // read fails. Blocks that follow each other in the .dat live on different
    // shards, so a needle spanning several of them costs one round trip per
    // block when fetched in sequence; `buffered` keeps the order while letting
    // INTERVAL_READ_CONCURRENCY of them fly at once.
    let data_shards = snapshot.data_shards as usize;
    let parity_shards = snapshot.parity_shards as usize;
    let encode_ts_ns = snapshot.encode_ts_ns;
    let intervals = std::mem::take(&mut snapshot.intervals);
    let fetched: Vec<io::Result<(Vec<u8>, bool)>> =
        stream::iter(intervals.into_iter().map(|res| {
            let shard_locations = &shard_locations;
            async move {
                match res {
                    IntervalResult::Local(buf) => Ok((buf, false)),
                    IntervalResult::NeedRemote {
                        shard_id,
                        shard_offset,
                        size,
                    } => {
                        fetch_one_interval(
                            state,
                            EcInterval {
                                vid,
                                needle_id,
                                shard_id,
                                shard_offset,
                                size,
                                expected_encode_ts_ns: encode_ts_ns,
                            },
                            EcShardMap {
                                locations: shard_locations,
                                data_shards,
                                parity_shards,
                            },
                        )
                        .await
                    }
                }
            }
        }))
        .buffered(INTERVAL_READ_CONCURRENCY)
        .collect()
        .await;

    // A peer reports the needle deleted (a cross-server window where the
    // local index still shows it live): answer deleted rather than serving zeros.
    let Some(assembled) = gather_intervals(fetched)? else {
        return Ok(Err(EcMiss::Deleted));
    };

    // Phase D — assemble and parse the Needle. Mirrors the tail of
    // `EcVolume::read_ec_shard_needle`.
    let mut bytes = Vec::with_capacity(snapshot.actual_size);
    for chunk in assembled {
        bytes.extend_from_slice(&chunk);
    }
    bytes.truncate(snapshot.actual_size);
    if bytes.len() < snapshot.actual_size {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!(
                "read {} bytes but need {} for needle {}",
                bytes.len(),
                snapshot.actual_size,
                needle_id
            ),
        ));
    }

    let mut n = Needle {
        id: needle_id,
        ..Needle::default()
    };
    let parsed = n.read_bytes(
        &bytes,
        snapshot.offset.to_actual_offset(),
        snapshot.size_for_parse,
        snapshot.version,
    );
    if parsed.is_err() || n.id != needle_id {
        // A shard that served an interval can be silently corrupt: rebuild the
        // suspect ranges from the surviving shards and let a successful parse
        // arbitrate which copy was wrong. Mirrors Go's rebuildEcShardNeedle.
        // Those can be on other servers also when every interval was read here.
        if !any_remote {
            shard_locations = refresh_shard_locations(state, vid, &snapshot, shard_locations).await;
        }
        let mut refused = None;
        let (rebuilt, is_deleted) = rebuild_ec_shard_needle(
            state,
            &snapshot.metas,
            EcShardMap {
                locations: &shard_locations,
                data_shards,
                parity_shards,
            },
            &bytes,
            snapshot.offset.to_actual_offset(),
            snapshot.size_for_parse,
            snapshot.version,
            needle_id,
            &mut refused,
        )
        .await;
        // A holder reporting the needle deleted is authoritative -- deletes are
        // never invented and never undone.
        if is_deleted {
            return Ok(Err(EcMiss::Deleted));
        }
        let Some(rebuilt) = rebuilt else {
            let Err(e) = parsed else {
                return Ok(Ok((n, bytes)));
            };
            let corrupt = || io::Error::new(io::ErrorKind::InvalidData, format!("{}", e));
            return Err(refused.unwrap_or_else(corrupt));
        };
        let mut n = Needle {
            id: needle_id,
            ..Needle::default()
        };
        n.read_bytes(
            &rebuilt,
            snapshot.offset.to_actual_offset(),
            snapshot.size_for_parse,
            snapshot.version,
        )
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("{}", e)))?;
        return Ok(Ok((n, rebuilt)));
    }
    Ok(Ok((n, bytes)))
}

/// `locations`, or what the master answers now if they are stale.
async fn refresh_shard_locations(
    state: &Arc<VolumeServerState>,
    vid: VolumeId,
    snapshot: &Snapshot,
    locations: HashMap<ShardId, Vec<String>>,
) -> HashMap<ShardId, Vec<String>> {
    let data_shards = snapshot.data_shards as usize;
    let total_shards = data_shards + snapshot.parity_shards as usize;
    if !claim_shard_locations_refresh(
        state,
        vid,
        &locations,
        snapshot.cache_refreshed_at,
        data_shards,
        total_shards,
    ) {
        return locations;
    }
    // Lookup failed — proceed with cached values. If cache is empty, the
    // remote fetch will fail and we surface a NotFound (matching Go's
    // behavior when no locations are known).
    lookup_ec_shard_locations(state, vid, data_shards, snapshot.encode_ts_ns)
        .await
        .unwrap_or(locations)
}

/// Reads every live needle of a `.dat` that was written from the data shards of
/// `vid`. One that is damaged there is read from the EC volume, where the other
/// shards make up for it, and written again. The caller deletes the shards
/// next, so this fails when a needle cannot be restored, unless all of its
/// shards match each other: then it was damaged before it was encoded, and is
/// left. Blocks. Mirrors Go's `RestoreDecodedNeedles`.
pub(crate) fn restore_decoded_needles(
    state: &Arc<VolumeServerState>,
    vid: VolumeId,
    version: Version,
    dat_path: &str,
    ecx_path: &str,
    deleted: &HashSet<NeedleId>,
) -> io::Result<()> {
    let dat = fs::File::options().read(true).write(true).open(dat_path)?;
    let read_at = |buf: &mut [u8], at| read_exact_at(&dat, buf, at).map_err(VolumeError::Io);
    let (mut restored, mut lost) = (0, 0);
    walk_live_needles(ecx_path, deleted, |id, offset, size| {
        let offset = offset.to_actual_offset();
        let mut n = Needle {
            id,
            ..Needle::default()
        };
        let damage = match read_needle_with(read_at, &mut n, offset, size, version) {
            Ok(()) if n.id == id => return Ok(()),
            // The checksum does not cover the header.
            Ok(()) => format!("its record has the id {}", n.id),
            Err(e) if is_skippable_needle_read_error(&e) => e.to_string(),
            Err(e) => return Err(io::Error::other(format!("read needle {id}: {e}"))),
        };
        let runtime = tokio::runtime::Handle::current();
        let (record, error) = match runtime.block_on(read_ec_needle_record(state, vid, id)) {
            Ok(Ok((n, record))) if n.id == id => (Some(record), None),
            // The cookie beside the id may be wrong as well.
            Ok(Ok((_, record))) => (Some(record), Some(damage.clone())),
            Ok(Err(EcMiss::Deleted)) => return Ok(()),
            Ok(Err(miss)) => {
                return Err(io::Error::other(format!(
                    "needle {id} is damaged, and the shards are gone: {miss:?}"
                )));
            }
            Err(e) => (None, Some(e.to_string())),
        };
        if let Some(e) = error {
            let checked = runtime.block_on(check_ec_needle_as_encoded(state, vid, id));
            if let Err(why) = checked {
                return Err(io::Error::other(format!(
                    "needle {id} is damaged, and {why}: {e}"
                )));
            }
            tracing::error!(
                "ec volume {vid}: needle {id} was damaged before it was encoded: {damage}"
            );
            lost += 1;
        }
        let Some(mut record) = record else {
            return Ok(());
        };
        id.to_bytes(&mut record[COOKIE_SIZE..COOKIE_SIZE + NEEDLE_ID_SIZE]);
        (&dat).seek(io::SeekFrom::Start(offset as u64))?;
        (&dat).write_all(&record)?;
        tracing::warn!(
            "ec volume {vid}: needle {id} is damaged in a data shard, and restored: {damage}"
        );
        restored += 1;
        Ok(())
    })?;
    if restored == 0 {
        return Ok(());
    }
    tracing::info!("ec volume {vid}: restored {restored} needles, {lost} were damaged before");
    dat.sync_all()
}

/// `Ok` if the bytes that all shards have of a needle match each other, as they
/// did when it was encoded. Mirrors Go's `checkEcNeedleAsEncoded`.
async fn check_ec_needle_as_encoded(
    state: &Arc<VolumeServerState>,
    vid: VolumeId,
    needle_id: NeedleId,
) -> io::Result<()> {
    let located = read_from_ec_index(state, vid, needle_id, move |state, lookup| {
        snapshot_needle(state, vid, needle_id, lookup)
    });
    let (snapshot, _) = located
        .await?
        .map_err(|miss| io::Error::other(format!("the volume has none: {miss:?}")))?;
    let cached = snapshot.cached_locations.clone();
    let locations = refresh_shard_locations(state, vid, &snapshot, cached).await;
    let map = EcShardMap {
        locations: &locations,
        data_shards: snapshot.data_shards as usize,
        parity_shards: snapshot.parity_shards as usize,
    };
    let total_shards = map.data_shards + map.parity_shards;
    let rs = ReedSolomon::new(map.data_shards, map.parity_shards).map_err(io::Error::other)?;
    for iv in &snapshot.metas {
        let permit = EC_RECOVER_SEM
            .acquire_many((iv.size * total_shards).min(EC_RECOVER_BUDGET) as u32)
            .await
            .map(RecoverPermit::new)
            .map_err(io::Error::other)?;
        let (bufs, _, _) =
            gather_ec_shard_intervals(state, *iv, map, &HashSet::new(), total_shards, &permit)
                .await;
        let missing: Vec<_> = (0..total_shards).filter(|&id| bufs[id].is_none()).collect();
        if !missing.is_empty() {
            return Err(io::Error::other(format!(
                "shards {missing:?} cannot be read, which may restore it: run ec.rebuild first, or wait for their servers"
            )));
        }
        let bufs: Vec<_> = bufs.into_iter().flatten().collect();
        if !rs.verify(&bufs).map_err(io::Error::other)? {
            return Err(io::Error::other(
                "its shards do not match each other, but could not restore it: delete the file first if it is to be given up",
            ));
        }
    }
    Ok(())
}

/// `None` when any holder reported the needle deleted. That outranks another
/// interval's error: deletes are never invented, so the needle is gone either way.
fn gather_intervals(fetched: Vec<io::Result<(Vec<u8>, bool)>>) -> io::Result<Option<Vec<Vec<u8>>>> {
    if fetched.iter().any(|r| matches!(r, Ok((_, true)))) {
        return Ok(None);
    }
    let mut bufs = Vec::with_capacity(fetched.len());
    let mut failed = None;
    for read in fetched {
        match read {
            Ok((buf, _)) => bufs.push(buf),
            Err(e) => disk_queue::keep_refusal(&mut failed, e),
        }
    }
    failed.map_or(Ok(Some(bufs)), Err)
}

/// What one EC delete RPC carries — `VolumeEcBlobDeleteRequest` minus tonic.
struct EcDeleteTarget<'a> {
    vid: VolumeId,
    collection: &'a str,
    version: Version,
    needle_id: NeedleId,
}

/// Hands `then` the volume and the first interval of a live needle, under the
/// store lock. `NotFound` when either is gone. Asks only the first index here, as
/// Go does: a delete that failed part way can be in the others, and then it is not
/// over.
async fn locate_for_delete<T: Send + 'static>(
    state: &Arc<VolumeServerState>,
    vid: VolumeId,
    needle_id: NeedleId,
    then: impl FnOnce(&EcVolume, &ec_locate::Interval) -> T + Clone + Send + 'static,
) -> io::Result<T> {
    let not_found = |what: String| io::Error::new(io::ErrorKind::NotFound, what);
    loop {
        let index = {
            let store = state.store.read().unwrap();
            store.find_ec_volume(vid).map(|ecv| ecv.index())
        };
        let lookup = index.map(|index| EcLookup {
            deleted: index.has_deleted(needle_id),
            index,
        });
        let waits_for = lookup.as_ref().filter(|lookup| !lookup.deleted);
        let disk = waits_for.map(|lookup| lookup.index.disk());
        let then = then.clone();
        let located = read_blocking(disk, state, move |state| {
            with_ec_index_entry(state, vid, needle_id, lookup, |ecv, entry| {
                let (_, _, intervals) = ecv.locate_entry(entry).ok_or_else(|| {
                    not_found(format!("needle {} not in ec volume {}", needle_id, vid.0))
                })?;
                let first = intervals
                    .first()
                    .ok_or_else(|| not_found("no intervals for needle".to_string()))?;
                Ok(then(ecv, first))
            })?
            .ok_or_else(|| not_found(format!("ec volume {} not mounted", vid.0)))?
        });
        match located.await {
            Err(e) if is_index_unmounted(&e) => {}
            located => return located,
        }
    }
}

/// `Store.doDeleteNeedleFromAtLeastOneRemoteEcShards` in Go: journal the
/// tombstone on one holder of the needle's primary data shard, falling back
/// to any other shard holder when the primary has none. Exactly one node
/// journals — replicas of a shard hold identical .ecx copies, so journaling
/// on more than one would double the reported delete count.
///
/// `NotFound` means the volume or needle is gone; other errors mean every
/// reachable holder failed or no shard has a holder at all.
pub async fn delete_ec_shard_needle_distributed(
    state: &Arc<VolumeServerState>,
    vid: VolumeId,
    needle_id: NeedleId,
) -> io::Result<()> {
    let (
        primary_shard_id,
        collection,
        version,
        total_shards,
        local_shards,
        data_shards,
        encode_ts_ns,
        lookup_failed,
        cached_locations,
    ) = locate_for_delete(state, vid, needle_id, |ecv, interval| {
        let (shard_id, _) = ecv.interval_to_shard_id_and_offset(interval);
        let (cached_locations, _) = ecv.shard_locations_snapshot();
        (
            shard_id,
            ecv.collection.clone(),
            ecv.version,
            ecv.data_shards + ecv.parity_shards,
            local_shard_ids(ecv),
            ecv.data_shards as usize,
            ecv.encode_ts_ns,
            ecv.delete_lookup_failed_within(EC_SHARD_LOOKUP_TIMEOUT),
            cached_locations,
        )
    })
    .await?;
    let target = EcDeleteTarget {
        vid,
        collection: &collection,
        version,
        needle_id,
    };

    // Reads find a shard that moved, or make up for it. The delete has to reach
    // its holder of today: the former one takes it too while it has other shards.
    let mut locations = cached_locations;
    if !local_shards.contains(&primary_shard_id) && !lookup_failed {
        let lookup = cached_lookup_ec_shard_locations(state, vid);
        let reply = tokio::time::timeout(EC_SHARD_LOOKUP_TIMEOUT, lookup)
            .await
            .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()));
        let answered = match reply {
            Ok(fresh) => {
                let complete = located_shard_count(&fresh) >= data_shards;
                if let Some(merged) =
                    write_back_shard_locations(state, vid, fresh, data_shards, encode_ts_ns)
                {
                    locations = merged;
                }
                complete
            }
            Err(e) => {
                tracing::warn!(
                    "locate ec volume {} for a delete: {} — using cached locations",
                    vid.0,
                    e
                );
                false
            }
        };
        if !answered && let Some(ecv) = state.store.read().unwrap().find_ec_volume(vid) {
            ecv.note_delete_lookup_failed();
        }
    }

    match delete_on_ec_shard_holders(state, &locations, &local_shards, primary_shard_id, &target)
        .await
    {
        Ok(true) => return Ok(()),
        Err(e) => return Err(e),
        Ok(false) => {}
    }

    let mut last_err = None;
    for shard_id in 0..total_shards {
        let Ok(shard_id) = shard_id_try_from(shard_id) else {
            continue;
        };
        if shard_id == primary_shard_id {
            continue;
        }
        match delete_on_ec_shard_holders(state, &locations, &local_shards, shard_id, &target).await
        {
            Ok(true) => return Ok(()),
            Ok(false) => {}
            Err(e) => disk_queue::keep_refusal(&mut last_err, e),
        }
    }

    let refused = last_err.filter(disk_queue::is_refused);
    Err(refused.unwrap_or_else(|| {
        io::Error::other(format!(
            "ec volume {}: no shard holder could journal the delete",
            vid.0
        ))
    }))
}

/// A delete whose read found the needle deleted, best effort. A holder's read
/// checks one disk's deletion set, and a delete that failed part way can leave
/// its other disks live, so the delete goes to the primary shard holders whose
/// read answers deleted, which skip the disks already recording it. Normal
/// routing could stop at another copy instead; it is used only when no holder
/// answers deleted. `forwardEcDeleteOfDeletedNeedle` in Go. An error means that a
/// disk that hangs refused it: the needle is not known to be deleted there.
pub async fn forward_ec_delete_of_deleted_needle(
    state: &Arc<VolumeServerState>,
    vid: VolumeId,
    needle_id: NeedleId,
) -> io::Result<()> {
    match forward_ec_delete_to_holders_reading_deleted(state, vid, needle_id).await {
        Err(e) if disk_queue::is_refused(&e) => Err(e),
        Err(e) => {
            tracing::debug!(
                "re-forward delete of deleted ec needle {}.{}: {}",
                vid.0,
                needle_id,
                e
            );
            Ok(())
        }
        Ok(()) => Ok(()),
    }
}

async fn forward_ec_delete_to_holders_reading_deleted(
    state: &Arc<VolumeServerState>,
    vid: VolumeId,
    needle_id: NeedleId,
) -> io::Result<()> {
    let (probe, holders, collection, version) =
        locate_for_delete(state, vid, needle_id, move |ecv, interval| {
            let (shard_id, shard_offset) = ecv.interval_to_shard_id_and_offset(interval);
            let (locations, _) = ecv.shard_locations_snapshot();
            (
                EcInterval {
                    vid,
                    needle_id,
                    shard_id,
                    shard_offset,
                    size: 1,
                    expected_encode_ts_ns: ecv.encode_ts_ns,
                },
                locations.get(&shard_id).cloned().unwrap_or_default(),
                ecv.collection.clone(),
                ecv.version,
            )
        })
        .await?;
    let target = EcDeleteTarget {
        vid,
        collection: &collection,
        version,
        needle_id,
    };
    let mut reported = false;
    let mut last_err = None;
    let mut unknown = None;
    for addr in &holders {
        let read = do_read_remote_ec_shard_interval(state, addr, probe);
        match tokio::time::timeout(EC_READ_HINT_TIMEOUT, read).await {
            Ok(Ok((_, true))) => {}
            Ok(Err(e)) if disk_queue::is_refused(&e) => {
                unknown = Some(e);
                continue;
            }
            _ => continue,
        }
        reported = true;
        if let Err(e) = delete_on_remote_ec_shard(state, addr, &target).await {
            disk_queue::keep_refusal(&mut last_err, e);
        }
    }
    if !reported {
        return delete_ec_shard_needle_distributed(state, vid, needle_id).await;
    }
    last_err.map_or(Ok(()), |e| Err(unknown.unwrap_or(e)))
}

/// `doDeleteNeedleFromRemoteEcShardServers` in Go. `Ok(false)` is the
/// shard-missing signal — no live holder anywhere — that triggers the
/// caller's fallback walk over the remaining shards.
async fn delete_on_ec_shard_holders(
    state: &Arc<VolumeServerState>,
    locations: &HashMap<ShardId, Vec<String>>,
    local_shards: &HashSet<ShardId>,
    shard_id: ShardId,
    target: &EcDeleteTarget<'_>,
) -> io::Result<bool> {
    let addrs = locations.get(&shard_id);
    if !local_shards.contains(&shard_id) && addrs.is_none_or(|a| a.is_empty()) {
        return Ok(false);
    }

    let mut last_err = None;
    if local_shards.contains(&shard_id) {
        // A decode in its publishing tail must not miss this delete. The
        // tail membership is verified again under the journal lock inside
        // journal_delete_local — WouldBlock means the decode claimed it in
        // the gap after this wait — so wait and retry.
        loop {
            crate::server::grpc_server::wait_ec_decode_tail(state, target.vid).await;
            match journal_delete_local(state, target.vid, target.needle_id).await {
                Ok(()) => return Ok(true),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                // Nothing was committed — the volume unmounted or remounted
                // without the needle — so it is safe to fall back to other
                // shard holders, unlike an RPC failure which may have landed.
                Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
                Err(e) => {
                    last_err = Some(e);
                    break;
                }
            }
        }
    }
    if let Some(addrs) = addrs {
        let self_http = to_http_address(&state.self_url);
        for addr in addrs {
            // A stale self entry: the loopback RPC would journal on this same
            // volume, which the local attempt above already covered.
            if to_http_address(addr).as_ref() == self_http.as_ref() {
                continue;
            }
            match delete_on_remote_ec_shard(state, addr, target).await {
                Ok(()) => return Ok(true),
                Err(e) => disk_queue::keep_refusal(&mut last_err, e),
            }
        }
    }
    match last_err {
        Some(e) => Err(e),
        None => Ok(false),
    }
}

/// `doDeleteNeedleFromRemoteEcShard` in Go — one `VolumeEcBlobDelete` RPC.
async fn delete_on_remote_ec_shard(
    state: &Arc<VolumeServerState>,
    addr: &str,
    target: &EcDeleteTarget<'_>,
) -> io::Result<()> {
    let grpc_addr =
        parse_grpc_address(addr).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    let channel = connect_channel(
        &grpc_addr,
        state.outgoing_grpc_tls.as_ref(),
        GrpcDialOptions::unary(),
    )
    .await
    .map_err(|e| io::Error::other(format!("connect to {}: {}", addr, e)))?;
    let mut client = volume_server_client(channel);
    client
        .volume_ec_blob_delete(Request::new(VolumeEcBlobDeleteRequest {
            volume_id: target.vid.0,
            collection: target.collection.to_string(),
            file_key: target.needle_id.0,
            version: target.version.0 as u32,
        }))
        .await
        .map_err(|e| disk_queue::peer_error(format!("volume_ec_blob_delete on {}: {}", addr, e)))?;
    Ok(())
}

/// Journals on the local volume — what the `VolumeEcBlobDelete` handler runs
/// when this server is the shard holder. An absent needle is an error, not a
/// no-op: `journal_delete` would accept it silently, but here it means the
/// volume remounted as a different generation mid-delete and the tombstone
/// should go to a replica that still has the needle.
pub(crate) async fn journal_delete_local(
    state: &Arc<VolumeServerState>,
    vid: VolumeId,
    needle_id: NeedleId,
) -> io::Result<()> {
    // Every local runtime records the delete, the first last, as in the
    // VolumeEcBlobDelete handler.
    let journals = ec_journals(&state.store.read().unwrap(), vid);
    if journals.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("ec volume {} unmounted", vid.0),
        ));
    }
    match journal_delete(state, vid, needle_id, journals).await? {
        true => Ok(()),
        false => Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("needle {} not in local ecx", needle_id),
        )),
    }
}

/// Journals a delete in each of `journals` that has the needle live, the first one
/// last. `false` when that one does not know the needle. The lookups come first, so a
/// disk that hangs refuses the delete before any has it. Goes on without its caller.
pub(crate) async fn journal_delete(
    state: &Arc<VolumeServerState>,
    vid: VolumeId,
    needle_id: NeedleId,
    journals: Vec<(EcIndex, EcJournalAppender)>,
) -> io::Result<bool> {
    let state = state.clone();
    let delete = async move {
        let Some(appenders) = journals_of_live_needle(journals, needle_id).await? else {
            return Ok(false);
        };
        for (disk, appender) in appenders.into_iter().rev() {
            let state = state.clone();
            // Membership is read under the journal lock: a decode claims the
            // publishing tail before it takes that lock for its catch-up, so a check
            // taken earlier would be stale by commit time.
            let append = move || {
                appender.journal_delete(needle_id, || {
                    crate::server::grpc_server::ec_decode_tail_contains(&state, vid)
                })
            };
            disk_io::run(Some(disk), append).await??;
        }
        Ok(true)
    };
    tokio::spawn(delete).await.map_err(io::Error::other)?
}

/// The index and the journal of each disk's runtime of an EC volume here.
pub(crate) fn ec_journals(store: &Store, vid: VolumeId) -> Vec<(EcIndex, EcJournalAppender)> {
    let volumes = store.find_all_ec_volumes(vid).into_iter();
    volumes
        .map(|ecv| (ecv.index(), ecv.journal_appender()))
        .collect()
}

/// The journals that a delete of the needle goes to: those of the runtimes that
/// have it live. `None` when the first one does not know it. Reads the indexes. A
/// runtime closed meanwhile, whose index can be rewritten, gives `NotFound`:
/// here when it does not have the needle live, else in `journal_delete`.
pub(crate) async fn journals_of_live_needle(
    journals: Vec<(EcIndex, EcJournalAppender)>,
    needle_id: NeedleId,
) -> io::Result<Option<Vec<(Arc<DiskQueue>, EcJournalAppender)>>> {
    let mut appenders = Vec::new();
    for (i, (index, appender)) in journals.into_iter().enumerate() {
        let disk = index.disk();
        let lookup = move || {
            let entry = index.find(needle_id);
            let live = matches!(&entry, Ok(Some((_, size))) if !size.is_deleted());
            if !live && appender.is_closed() {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    "ec volume closed during the lookup",
                ));
            }
            Ok((entry?.is_some(), live.then_some(appender)))
        };
        let (known, live) = disk_io::run(Some(disk.clone()), lookup).await??;
        if !known && i == 0 {
            return Ok(None);
        }
        appenders.extend(live.map(|appender| (disk, appender)));
    }
    Ok(Some(appenders))
}

fn local_shard_ids(ecv: &EcVolume) -> HashSet<ShardId> {
    ecv.shards
        .iter()
        .enumerate()
        .filter_map(|(i, s)| s.as_ref().map(|_| i as ShardId))
        .collect()
}

/// How long a scrub waits before it repeats a read that a disk that hangs refused,
/// which says nothing of the shard.
const SCRUB_RETRY_TIME: Duration = Duration::from_secs(1);

/// Waits before a scrub asks a disk that hangs again. Fails when the volume was
/// unmounted meanwhile.
async fn wait_to_scrub_again(
    state: &Arc<VolumeServerState>,
    vid: VolumeId,
    encode_ts_ns: i64,
) -> io::Result<()> {
    tokio::time::sleep(SCRUB_RETRY_TIME).await;
    let store = state.store.read().unwrap();
    find_scrubbed_ec_volume(&store, vid, encode_ts_ns).map(drop)
}

/// FULL EC scrub: verify every needle's bytes across local AND remote shards,
/// without decoding (so genuine shard faults are reported rather than healed).
/// Mirrors Go's `Store.ScrubEcVolume`. Returns (rows walked, broken shards,
/// errors). `force_deleted_needles_check` disables the benign delete-state
/// size-mismatch suppression. `recover_unreadable` (READS mode) rebuilds an
/// unreadable interval from the surviving shards: the same shards are reported
/// broken, but only needles parity can no longer recover become errors.
///
/// Shard locations are refreshed once up front. Each needle is then processed via
/// `scrub_snapshot` + no-reconstruct `read_remote_ec_shard_interval`.
pub async fn scrub_ec_volume_distributed(
    state: &Arc<VolumeServerState>,
    vid: VolumeId,
    expected_encode_ts_ns: i64,
    force_deleted_needles_check: bool,
    recover_unreadable: bool,
) -> (
    i64,
    Vec<crate::pb::volume_server_pb::EcShardInfo>,
    Vec<String>,
) {
    // Phase A — under the Store read lock, snapshot the index scrub and grab the
    // paths/scalars + shard-location staleness; release the lock before any await.
    let (
        ecx_path,
        collection,
        index_plan,
        ecx_walk,
        encode_ts_ns,
        cached_locations,
        cache_refreshed_at,
        data_shards,
        total_shards,
    ) = {
        let store = state.store.read().unwrap();
        // Resolve the runtime matching the anchor's encode generation, not the
        // first-match find_ec_volume — otherwise the needle walk can scan an
        // older run while the parity half scans the newest.
        let ecv = match find_ec_volume_for_scrub(&store, vid, expected_encode_ts_ns) {
            Some(v) => v,
            None => {
                return (
                    0,
                    Vec::new(),
                    vec![format!("EC volume id {} not found", vid.0)],
                );
            }
        };
        // full scan means verifying the index as well
        let index_plan = ecv.scrub_index_plan();
        // A SECOND .ecx descriptor, opened under the guard for the needle walk
        // below. The index plan's handle is consumed by its own structural walk,
        // and both seek, so a `dup` would race the cursor. Reopening by PATH
        // after the guard is dropped would let a teardown that legitimately
        // unlinks or replaces the .ecx (the heartbeat's
        // delete_expired_ec_volumes, volume_ec_shards_delete) surface an
        // intentional removal as a scrub error or mix index generations within
        // one scrub — the same race the vanished-volume policy exists to hide.
        // The descriptor outlives the name, the same way the checksum plan's
        // shard handles do.
        let ecx_walk = fs::File::open(ecv.ecx_file_name());
        // Encode-run identity of the volume this scrub started against. The
        // per-needle `scrub_snapshot` re-resolves the volume by id
        // under a fresh guard, so a teardown-and-remount of the same vid between
        // two rows would otherwise apply the captured .ecx's offsets to a
        // replacement volume's shards. Bind the walk to this generation: if the
        // mounted volume's encode_ts_ns no longer matches, abort like a
        // mid-scan unmount rather than mixing generations.
        let encode_ts_ns = ecv.encode_ts_ns;
        // One read section, so the map and the refresh time it is aged against
        // describe the same lookup.
        let (cached_locations, cache_refreshed_at) = ecv.shard_locations_snapshot();
        let data_shards = ecv.data_shards as usize;
        let total_shards = (ecv.data_shards + ecv.parity_shards) as usize;
        (
            ecv.ecx_file_name(),
            ecv.collection.clone(),
            index_plan,
            ecx_walk,
            encode_ts_ns,
            cached_locations,
            cache_refreshed_at,
            data_shards,
            total_shards,
        )
    };
    // Lock released: walk the index now, before anything else appends to errs,
    // so the seeded errors keep their position in the reported details.
    //
    // `index_plan.run()` reads the whole .ecx synchronously, so run it in the
    // blocking pool rather than on this async worker — a large index scan would
    // otherwise block unrelated RPC work handled on the same executor. Same
    // treatment as the CHECKSUM/LOCAL plans in the gRPC handler.
    let (_, seed_errs) = match tokio::task::spawn_blocking(move || index_plan.run()).await {
        Ok(v) => v,
        Err(e) => {
            // A panic is evidence about the volume and counts as broken; a
            // cancellation is not — spawn_blocking only reports it when the
            // runtime is going down, the volume was never scanned, and the
            // caller (FULL/READS) would put a false corruption into
            // broken_volume_ids if it reached the errs path. Match the
            // record_scrub_join_failure distinction used by the handler arms.
            if e.is_panic() {
                return (
                    0,
                    Vec::new(),
                    vec![format!(
                        "EC volume {} index scrub task panicked: {}",
                        vid.0, e
                    )],
                );
            }
            // Cancellation: the runtime is shutting down, so this response is
            // unlikely to reach anyone. Return clean rather than inventing a
            // corruption for a volume that was never scanned.
            return (0, Vec::new(), Vec::new());
        }
    };
    let mut errs = seed_errs;

    // Refresh the shard-location cache once up front (mirrors Go's
    // cachedLookupEcShardLocations). A partial reply (< data_shards locations, a
    // master mid-recovery) or a failed lookup is a hard, retryable error — never
    // overwrite a good cache with a partial map or storm a down master per needle.
    if claim_shard_locations_refresh(
        state,
        vid,
        &cached_locations,
        cache_refreshed_at,
        data_shards,
        total_shards,
    ) {
        match cached_lookup_ec_shard_locations(state, vid).await {
            Ok(fresh) => {
                let partial = located_shard_count(&fresh) < data_shards;
                if write_back_shard_locations(state, vid, fresh, data_shards, expected_encode_ts_ns)
                    .is_none()
                    || partial
                {
                    mark_shard_locations_stale(state, vid);
                    return (
                        0,
                        Vec::new(),
                        vec![format!(
                            "failed to locate shard via master grpc: fewer than {} data-shard locations returned",
                            data_shards
                        )],
                    );
                }
            }
            Err(e) => {
                mark_shard_locations_stale(state, vid);
                return (
                    0,
                    Vec::new(),
                    vec![format!("failed to locate shard via master grpc: {}", e)],
                );
            }
        }
    }

    // Hoist the post-refresh shard-location map once; it is stable for the whole
    // walk, so per-needle snapshots no longer clone it.
    let locations: HashMap<ShardId, Vec<String>> = {
        let store = state.store.read().unwrap();
        let ecv = match find_ec_volume_for_scrub(&store, vid, expected_encode_ts_ns) {
            Some(v) => v,
            None => {
                return (
                    0,
                    Vec::new(),
                    vec![format!("EC volume id {} not found", vid.0)],
                );
            }
        };
        ecv.shard_locations_snapshot().0
    };

    // Walk the .ecx (private fd captured under the lock, no lock held) for the
    // row count + live (id, offset, size). Reading through the captured
    // descriptor — not a pathname reopen — keeps a concurrent teardown from
    // surfacing an intentional removal as a scrub error or mixing index
    // generations, the same invariant the vanished-volume policy enforces.
    //
    // `walk_index_file` reads the full .ecx synchronously, so run it in the
    // blocking pool rather than on this async worker — same reason as
    // `index_plan.run()` above.
    let (count, needles, walk_errs) = match tokio::task::spawn_blocking(
        move || -> (i64, Vec<(NeedleId, Offset, Size)>, Vec<String>) {
            let mut count: i64 = 0;
            let mut needles: Vec<(NeedleId, Offset, Size)> = Vec::new();
            let mut walk_errs: Vec<String> = Vec::new();
            match ecx_walk {
                Ok(mut f) => {
                    if let Err(e) =
                        crate::storage::idx::walk_index_file(&mut f, 0, |id, offset, size| {
                            count += 1;
                            // Skip ALL deleted entries: -1 tombstones (runtime delete folded
                            // into .ecx) and -originalSize entries (a needle deleted on the
                            // regular volume before EC encode). get_actual_size uses the raw
                            // signed size, so a negative would yield empty intervals
                            // (false-positive) or an under-16-byte buffer (parse panic).
                            if !size.is_deleted() {
                                needles.push((id, offset, size));
                            }
                            Ok(())
                        })
                    {
                        walk_errs.push(format!("walk ECX file {}: {}", ecx_path, e));
                    }
                }
                Err(e) => walk_errs.push(format!("open ECX file {}: {}", ecx_path, e)),
            }
            (count, needles, walk_errs)
        },
    )
    .await
    {
        Ok(v) => v,
        Err(e) => {
            // A panic is evidence about the volume and counts as broken; a
            // cancellation is not — see the index_plan join above for the
            // same reasoning.
            if e.is_panic() {
                return (
                    0,
                    Vec::new(),
                    vec![format!("EC volume {} ecx walk task panicked: {}", vid.0, e)],
                );
            }
            return (0, Vec::new(), Vec::new());
        }
    };
    errs.extend(walk_errs);

    // reads for EC chunks can hit the same shard repeatedly, so dedupe broken shards
    let mut broken_shards: HashMap<ShardId, crate::pb::volume_server_pb::EcShardInfo> =
        HashMap::new();

    let unmounted = |e: io::Error| format!("EC volume {} unmounted during scrub: {}", vid.0, e);
    'needles: for (id, offset, size) in needles {
        // Per-needle snapshot from the RAW .ecx (offset, size) so
        // logically-deleted needles are still verified.
        // One read at a time, which waits for a disk that hangs: a refusal would
        // pass for a broken shard.
        let snapshot = read_blocking(None, state, move |state| {
            scrub_snapshot(state, vid, offset, size, encode_ts_ns)
        });
        let snapshot = match snapshot.await {
            Ok(s) => s,
            // Volume unmounted (or remounted as a different encode run) mid-scan:
            // abort with an error rather than skipping every remaining needle,
            // which would report a false-CLEAN result.
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                errs.push(unmounted(e));
                break;
            }
            Err(e) => {
                errs.push(format!("needle {} on EC volume {}: {}", id.0, vid.0, e));
                continue;
            }
        };

        // Read each interval local-then-remote. Neither read decodes: the point is to
        // find shards that are themselves broken, not to heal around them. READS then
        // rebuilds what it could not read. Locations refreshed above.
        let n_intervals = snapshot.intervals.len();
        let mut data: Vec<u8> = Vec::with_capacity(snapshot.actual_size);
        for (i, res) in snapshot.intervals.iter().enumerate() {
            match res {
                IntervalResult::Local(buf) => data.extend_from_slice(buf),
                IntervalResult::NeedRemote {
                    shard_id,
                    shard_offset,
                    size: ssize,
                } => {
                    let sources: &[String] =
                        locations.get(shard_id).map(Vec::as_slice).unwrap_or(&[]);
                    let iv = EcInterval {
                        vid,
                        needle_id: id,
                        shard_id: *shard_id,
                        shard_offset: *shard_offset,
                        size: *ssize,
                        expected_encode_ts_ns: snapshot.encode_ts_ns,
                    };
                    let read = loop {
                        match read_remote_ec_shard_interval(state, sources, iv).await {
                            Err(e) if disk_queue::is_refused(&e) => {
                                if let Err(e) = wait_to_scrub_again(state, vid, encode_ts_ns).await
                                {
                                    errs.push(unmounted(e));
                                    break 'needles;
                                }
                            }
                            read => break read,
                        }
                    };
                    match read {
                        // A deleted shard yields no bytes; zero-fill the interval so
                        // the assembled needle reaches read_bytes -> SizeMismatch{0}
                        // -> the delete-state suppression (mirrors Go's pre-zeroed buffer).
                        Ok((_, true)) => data.resize(data.len() + *ssize, 0),
                        Ok((buf, false)) => data.extend_from_slice(&buf),
                        Err(read_err) => {
                            // The shard is broken whether or not the needle survives it,
                            // so report it either way.
                            broken_shards.insert(
                                *shard_id,
                                crate::pb::volume_server_pb::EcShardInfo {
                                    shard_id: *shard_id as u32,
                                    size: *ssize as i64,
                                    collection: collection.clone(),
                                    volume_id: vid.0,
                                    ..Default::default()
                                },
                            );
                            if !recover_unreadable {
                                errs.push(format!(
                                    "failed to read EC shard {} for needle {} on volume {} (interval {}/{}): {}",
                                    shard_id, id.0, vid.0, i + 1, n_intervals, read_err
                                ));
                                break;
                            }
                            let map = EcShardMap {
                                locations: &locations,
                                data_shards,
                                parity_shards: total_shards - data_shards,
                            };
                            let exclude = HashSet::from([iv.shard_id]);
                            let recovered = loop {
                                match recover_one_remote_ec_shard_interval(state, iv, map, &exclude)
                                    .await
                                {
                                    Err(e) if disk_queue::is_refused(&e) => {
                                        if let Err(e) =
                                            wait_to_scrub_again(state, vid, encode_ts_ns).await
                                        {
                                            errs.push(unmounted(e));
                                            break 'needles;
                                        }
                                    }
                                    recovered => break recovered,
                                }
                            };
                            match recovered {
                                // Same as the direct read above: a holder reporting the
                                // needle deleted is authoritative and answers with no
                                // bytes, so zero-fill and let the delete-state
                                // suppression have it.
                                Ok((_, true)) => data.resize(data.len() + *ssize, 0),
                                Ok((buf, false)) => data.extend_from_slice(&buf),
                                Err(e) => {
                                    errs.push(format!(
                                        "failed to recover EC shard {} for needle {} on volume {} (interval {}/{}): {}",
                                        shard_id, id.0, vid.0, i + 1, n_intervals, e
                                    ));
                                    break;
                                }
                            }
                        }
                    }
                }
            }
        }

        // Also fires when a chunk read broke out above (data is short).
        if data.len() != snapshot.actual_size {
            errs.push(format!(
                "expected {} bytes for needle {}, got {}",
                snapshot.actual_size,
                id.0,
                data.len()
            ));
            continue;
        }

        let mut n = Needle::default();
        if let Err(e) = n.read_bytes(&data, 0, snapshot.size_for_parse, snapshot.version) {
            // A delete-state disagreement between the index and the reassembled
            // header (live index vs zero header size) is not corruption.
            let delete_state_disagrees = matches!(
                &e,
                NeedleError::SizeMismatch { found, .. }
                    if snapshot.size_for_parse.is_deleted() != (found.0 == 0)
            );
            if !delete_state_disagrees || force_deleted_needles_check {
                errs.push(format!("needle {} on EC volume {}: {}", id.0, vid.0, e));
            }
        }
    }

    // Mirror Go CmpEcShardInfo: sort by (volume_id, shard_id).
    let mut broken: Vec<crate::pb::volume_server_pb::EcShardInfo> =
        broken_shards.into_values().collect();
    broken.sort_by(|a, b| {
        a.volume_id
            .cmp(&b.volume_id)
            .then(a.shard_id.cmp(&b.shard_id))
    });

    (count, broken, errs)
}

fn snapshot_needle(
    state: &VolumeServerState,
    vid: VolumeId,
    needle_id: NeedleId,
    lookup: Option<EcLookup>,
) -> io::Result<Result<(Snapshot, Option<LocalIntervals>), EcMiss>> {
    let disk = lookup.as_ref().map(|lookup| lookup.index.disk());
    let located = with_ec_index_entry(state, vid, needle_id, lookup, |ecv, entry| {
        // Reuse EcVolume::locate_entry for the per-needle shard-interval
        // math — it's the same routine the local-only read path uses, so we
        // stay byte-identical on the shard-size + interval boundaries. The
        // lookup applied the runtime delete mask, which is correct for
        // serving reads.
        let Some((offset, size, intervals)) = ecv.locate_entry(entry) else {
            // locate_entry folds a tombstone into not-found.
            return Ok(Err(if entry.is_some_and(|(_, size)| size.is_deleted()) {
                EcMiss::Deleted
            } else {
                EcMiss::NotFound
            }));
        };
        build_snapshot(ecv, vid, needle_id, offset, size, &intervals).map(Ok)
    })?;
    match located {
        None => Ok(Err(EcMiss::VolumeNotFound)),
        Some(snapshot) => Ok(snapshot?.map(|(mut snapshot, local)| {
            let local = LocalIntervals(local);
            if local
                .disk()
                .is_some_and(|d| !disk.is_some_and(|of_index| Arc::ptr_eq(&d, &of_index)))
            {
                return (snapshot, Some(local));
            }
            snapshot.intervals = local.0.into_iter().map(LocalInterval::read).collect();
            (snapshot, None)
        })),
    }
}

/// The volume a scrub began with, `NotFound` when it is gone.
fn find_scrubbed_ec_volume(
    store: &crate::storage::store::Store,
    vid: VolumeId,
    expected_encode_ts: i64,
) -> io::Result<&EcVolume> {
    let ecv = match find_ec_volume_for_scrub(store, vid, expected_encode_ts) {
        Some(v) => v,
        // Volume unmounted mid-scan: a distinct NotFound so the caller aborts
        // with an error rather than silently skipping (which would false-CLEAN).
        None => {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("EC volume {} not found (unmounted mid-scan)", vid.0),
            ));
        }
    };
    // The volume was torn down and remounted as a DIFFERENT encode run between
    // two rows. The .ecx offsets captured at the start of the walk belong to
    // the old generation; applying them to the replacement's shards would
    // falsely report corruption. Abort like a mid-scan unmount instead of
    // mixing generations within one scrub.
    //
    // `encode_ts_ns == 0` means the .vif carried no encode-run identity (a
    // legacy or pre-feature volume). Two such volumes are NOT the same mount
    // by this check alone — 0 == 0 would accept a teardown-and-remount and
    // apply the old .ecx's offsets to the replacement's shards. Only treat a
    // match as verified when the identity is non-zero; when it is zero, fall
    // back to the pre-check behavior (no generation binding) rather than
    // aborting a scrub that was already running without the guard.
    if expected_encode_ts != 0 && ecv.encode_ts_ns != expected_encode_ts {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!(
                "EC volume {} remounted as a different encode run during scrub (was {}, now {})",
                vid.0, expected_encode_ts, ecv.encode_ts_ns
            ),
        ));
    }
    Ok(ecv)
}

/// Like `snapshot_needle`, but locates intervals from the RAW .ecx
/// (offset, size) the FULL-scrub walk supplies — NOT `locate_needle`, which
/// masks runtime-deleted needles. EC deletes are logical (the shard bytes stay
/// until re-encode), so the scrub must still byte-verify them, matching Go's
/// `Store.ScrubEcVolume` which walks the unmasked index.
fn scrub_snapshot(
    state: &VolumeServerState,
    vid: VolumeId,
    offset: Offset,
    size: Size,
    expected_encode_ts: i64,
) -> io::Result<ScrubSnapshot> {
    let store = state.store.read().unwrap();
    let ecv = find_scrubbed_ec_volume(&store, vid, expected_encode_ts)?;
    let intervals = ecv.locate_ec_shard_needle_interval(offset.to_actual_offset(), size);
    if intervals.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "no intervals for needle",
        ));
    }
    let local = local_intervals(ecv, &intervals, true);
    let mut snapshot = ScrubSnapshot {
        version: ecv.version,
        actual_size: get_actual_size(size, ecv.version) as usize,
        size_for_parse: size,
        intervals: Vec::new(),
        encode_ts_ns: ecv.encode_ts_ns,
    };
    drop(store);
    snapshot.intervals = local.into_iter().map(LocalInterval::read).collect();
    Ok(snapshot)
}

/// Scalars + locally-read intervals for the FULL scrub. Unlike `Snapshot` it
/// omits the shard-location cache: the scrub hoists the refreshed map once up
/// front instead of cloning it per needle.
struct ScrubSnapshot {
    version: Version,
    actual_size: usize,
    size_for_parse: Size,
    intervals: Vec<IntervalResult>,
    encode_ts_ns: i64,
}

/// Pairs intervals with the files of the shards mounted here. Shared by the
/// read-path `build_snapshot` and the scrub snapshot. Shards on a quarantined
/// disk count as not local unless `allow_quarantined` is set.
fn local_intervals(
    ecv: &EcVolume,
    intervals: &[ec_locate::Interval],
    allow_quarantined: bool,
) -> Vec<LocalInterval> {
    let skip_local = !allow_quarantined && ecv.get_io_error_state().2;
    intervals
        .iter()
        .map(|interval| {
            let (shard_id, shard_offset) = ecv.interval_to_shard_id_and_offset(interval);
            LocalInterval {
                file: ecv.shard_file(shard_id).filter(|_| !skip_local),
                shard_id,
                shard_offset,
                size: interval.size as usize,
            }
        })
        .collect()
}

/// Snapshot the scalars + shard-location cache so the read path can drop the
/// store lock before it reads the intervals, the local ones of which come along.
fn build_snapshot(
    ecv: &EcVolume,
    vid: VolumeId,
    needle_id: NeedleId,
    offset: Offset,
    size: Size,
    intervals: &[ec_locate::Interval],
) -> io::Result<(Snapshot, Vec<LocalInterval>)> {
    if intervals.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "no intervals for needle",
        ));
    }
    let actual = get_actual_size(size, ecv.version);
    let metas = intervals
        .iter()
        .map(|iv| {
            let (shard_id, shard_offset) = ecv.interval_to_shard_id_and_offset(iv);
            EcInterval {
                vid,
                needle_id,
                shard_id,
                shard_offset,
                size: iv.size as usize,
                expected_encode_ts_ns: ecv.encode_ts_ns,
            }
        })
        .collect();
    let (cached_locations, cache_refreshed_at) = ecv.shard_locations_snapshot();

    let snapshot = Snapshot {
        data_shards: ecv.data_shards,
        parity_shards: ecv.parity_shards,
        version: ecv.version,
        actual_size: actual as usize,
        offset,
        size_for_parse: size,
        intervals: Vec::new(),
        metas,
        cached_locations,
        cache_refreshed_at,
        encode_ts_ns: ecv.encode_ts_ns,
    };
    Ok((snapshot, local_intervals(ecv, intervals, false)))
}

/// Master `LookupEcVolume` freshness rules — match Go's
/// `cachedLookupEcShardLocations` thresholds in store_ec.go.
fn needs_refresh(
    locations: &HashMap<ShardId, Vec<String>>,
    refreshed_at: Option<Instant>,
    stale: bool,
    data_shards: usize,
    total_shards: usize,
) -> bool {
    let now = Instant::now();
    let age = match refreshed_at {
        Some(t) => now.saturating_duration_since(t),
        None => return true,
    };
    let shard_count = locations.len();
    // A complete map is trusted longest. One short of data_shards, or one a
    // failed read has just disproved, is re-checked promptly: until it is, reads
    // keep aiming at a location the shard has left.
    let ttl = if stale || shard_count < data_shards {
        Duration::from_secs(11)
    } else if shard_count == total_shards {
        Duration::from_mins(37)
    } else {
        Duration::from_mins(7)
    };
    age >= ttl
}

/// Mark the cached shard map for a prompt re-check after a read failed against
/// one of its locations. Go drops the entry outright in `forgetShardId`, which
/// costs it the direct read until the map is re-learned; here the entry stays
/// (a dead peer just fails fast on the next attempt) and only the freshness
/// window is cut, so a shard that has moved is picked up in seconds either way.
fn mark_shard_locations_stale(state: &Arc<VolumeServerState>, vid: VolumeId) {
    let store = state.store.read().unwrap();
    if let Some(ecv) = store.find_ec_volume(vid) {
        ecv.mark_shard_locations_stale();
    }
}

/// Decide whether the caller's snapshot is due a master lookup and, when it is,
/// consume the cache's stale mark in the same critical section. A mark raised
/// from here on belongs to the next refresh: the read that raised it has
/// disproved the map this lookup is about to install.
fn claim_shard_locations_refresh(
    state: &Arc<VolumeServerState>,
    vid: VolumeId,
    locations: &HashMap<ShardId, Vec<String>>,
    refreshed_at: Option<Instant>,
    data_shards: usize,
    total_shards: usize,
) -> bool {
    let store = state.store.read().unwrap();
    let Some(ecv) = store.find_ec_volume(vid) else {
        return needs_refresh(locations, refreshed_at, false, data_shards, total_shards);
    };
    ecv.claim_shard_locations_refresh(|stale| {
        needs_refresh(locations, refreshed_at, stale, data_shards, total_shards)
    })
}

/// Bounds asking the master from connecting to the end of its answer: reads wait
/// for it, and can go on without one (Go's `ecShardLookupTimeout`).
const EC_SHARD_LOOKUP_TIMEOUT: Duration = Duration::from_secs(10);

/// Look the shards up and merge the reply into the cache: a complete one is the
/// new map, an incomplete one (< data_shards) only puts the holders it names
/// first. `None` leaves the cache as it was, with the stale mark back: nothing
/// answered for it, and the map stays disproved.
async fn lookup_ec_shard_locations(
    state: &Arc<VolumeServerState>,
    vid: VolumeId,
    data_shards: usize,
    expected_encode_ts_ns: i64,
) -> Option<HashMap<ShardId, Vec<String>>> {
    let lookup = cached_lookup_ec_shard_locations(state, vid);
    let reply = tokio::time::timeout(EC_SHARD_LOOKUP_TIMEOUT, lookup)
        .await
        .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()));
    let mut partial = false;
    let merged = match reply {
        Ok(fresh) => {
            partial = located_shard_count(&fresh) < data_shards;
            write_back_shard_locations(state, vid, fresh, data_shards, expected_encode_ts_ns)
        }
        Err(e) => {
            tracing::warn!(
                "ec lookup failed for volume {}: {} — using cached locations",
                vid.0,
                e
            );
            None
        }
    };
    if merged.is_none() || partial {
        mark_shard_locations_stale(state, vid);
    }
    merged
}

/// Lets a read try what another one has just learned about the shards, and then
/// what the master answers itself (Go's `ecRelocateRetries`).
const EC_RELOCATE_RETRIES: usize = 2;

/// Find other holders after a read could not gather enough shards from those in
/// `known`, in the map by now or else by asking the master again, and return the
/// map if there are any. Shards on the move, as while ec.balance spreads a fresh
/// volume, outrun the window of the cached map. Reads that fail together share
/// one lookup. Go's `relocateEcShards`.
async fn relocate_ec_shards(
    state: &Arc<VolumeServerState>,
    iv: EcInterval,
    known: &HashMap<ShardId, Vec<String>>,
    data_shards: usize,
) -> Option<HashMap<ShardId, Vec<String>>> {
    let failed_at = Instant::now();
    let relocate = {
        let store = state.store.read().unwrap();
        find_ec_volume_for_scrub(&store, iv.vid, iv.expected_encode_ts_ns)?
            .shard_relocate
            .clone()
    };
    let mut last_started = relocate.lock().await;
    if let Some(now) = other_ec_holders(state, iv, known) {
        return Some(now);
    }
    if last_started.is_none_or(|at| at <= failed_at) {
        let started = Instant::now();
        {
            let store = state.store.read().unwrap();
            find_ec_volume_for_scrub(&store, iv.vid, iv.expected_encode_ts_ns)?
                .claim_shard_locations_refresh(|_| true);
        }
        lookup_ec_shard_locations(state, iv.vid, data_shards, iv.expected_encode_ts_ns).await;
        *last_started = Some(started);
    }
    other_ec_holders(state, iv, known)
}

/// The cached map, if it names a holder that is not in `known`.
fn other_ec_holders(
    state: &Arc<VolumeServerState>,
    iv: EcInterval,
    known: &HashMap<ShardId, Vec<String>>,
) -> Option<HashMap<ShardId, Vec<String>>> {
    let store = state.store.read().unwrap();
    let (now, _) = find_ec_volume_for_scrub(&store, iv.vid, iv.expected_encode_ts_ns)?
        .shard_locations_snapshot();
    now.iter()
        .any(|(shard_id, holders)| {
            let known = known.get(shard_id).map_or(&[][..], Vec::as_slice);
            holders.iter().any(|holder| !known.contains(holder))
        })
        .then_some(now)
}

async fn cached_lookup_ec_shard_locations(
    state: &Arc<VolumeServerState>,
    vid: VolumeId,
) -> io::Result<HashMap<ShardId, Vec<String>>> {
    let master = state.current_master().await;
    if master.is_empty() {
        return Err(io::Error::other(
            "no master leader known for ec shard lookup",
        ));
    }

    let grpc_addr =
        parse_grpc_address(&master).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    let channel = connect_channel(
        &grpc_addr,
        state.outgoing_grpc_tls.as_ref(),
        GrpcDialOptions::unary(),
    )
    .await
    .map_err(|e| io::Error::other(format!("master connect: {}", e)))?;

    let mut client = master_client(channel);

    let resp = client
        .lookup_ec_volume(Request::new(LookupEcVolumeRequest { volume_id: vid.0 }))
        .await
        .map_err(|e| io::Error::other(format!("lookup_ec_volume: {}", e)))?;
    Ok(shard_locations_from_reply(resp.into_inner()))
}

/// The shard slots of a `LookupEcVolume` reply. The master answers every slot
/// it tracks, so a shard whose holders are all down comes back with no
/// addresses: it does not count toward the reply's completeness, and a complete
/// reply drops it from the cache, as Go's `cachedLookupEcShardLocations` does.
fn shard_locations_from_reply(
    resp: master_pb::LookupEcVolumeResponse,
) -> HashMap<ShardId, Vec<String>> {
    let mut out = HashMap::new();
    for entry in resp.shard_id_locations {
        let Ok(sid) = shard_id_try_from(entry.shard_id) else {
            continue;
        };
        let addrs: Vec<String> = entry
            .locations
            .iter()
            .map(format_location_as_server_address)
            .collect();
        out.insert(sid, addrs);
    }
    out
}

fn located_shard_count(locations: &HashMap<ShardId, Vec<String>>) -> usize {
    locations.values().filter(|addrs| !addrs.is_empty()).count()
}

/// Merge a fresh `LookupEcVolume` reply into the per-EcVolume shard-location
/// cache. Returns the resulting map, or `None` when the volume is gone.
///
/// Completeness guard (mirrors Go's `cachedLookupEcShardLocations`): a reply
/// carrying fewer than `data_shards` shard locations is a master-mid-recovery
/// partial, not ground truth. It only puts the holders it names ahead of the
/// cached ones, and leaves the refresh time unadvanced, so a previously-complete
/// cache is never clobbered with a partial map. Reads mark the map stale then.
/// On a complete reply the write is a per-shard MERGE (see
/// `merge_shard_locations`), not a full replace.
fn write_back_shard_locations(
    state: &Arc<VolumeServerState>,
    vid: VolumeId,
    locations: HashMap<ShardId, Vec<String>>,
    data_shards: usize,
    expected_encode_ts_ns: i64,
) -> Option<HashMap<ShardId, Vec<String>>> {
    let store = state.store.read().unwrap();
    let ecv = find_ec_volume_for_scrub(&store, vid, expected_encode_ts_ns)?;
    if located_shard_count(&locations) < data_shards {
        return Some(ecv.merge_partial_shard_locations(locations));
    }
    Some(ecv.merge_shard_locations(locations))
}

/// Resolve the runtime matching the scrub's anchor encode generation, not the
/// first-match `find_ec_volume`. When `expected_encode_ts_ns` is 0 (legacy or
/// pre-feature), falls back to first-match so existing behavior is preserved.
fn find_ec_volume_for_scrub(
    store: &crate::storage::store::Store,
    vid: VolumeId,
    expected_encode_ts_ns: i64,
) -> Option<&crate::storage::erasure_coding::EcVolume> {
    if expected_encode_ts_ns != 0 {
        store
            .find_all_ec_volumes(vid)
            .into_iter()
            .find(|v| v.encode_ts_ns == expected_encode_ts_ns)
    } else {
        store.find_ec_volume(vid)
    }
}

/// Build a SeaweedFS-style `host:httpPort.grpcPort` address from a
/// master `Location` so the result is what `parse_grpc_address` (and
/// the heartbeat path) already understand.
fn format_location_as_server_address(loc: &master_pb::Location) -> String {
    let raw = loc
        .url
        .trim_start_matches("http://")
        .trim_start_matches("https://");
    if loc.grpc_port > 0
        && let Some((host, http_port)) = raw.rsplit_once(':')
    {
        return format!("{}:{}.{}", host, http_port, loc.grpc_port);
    }
    raw.to_string()
}

/// One shard-relative byte range of a needle on an EC volume, the unit the
/// peer-read and recovery paths work in. Mirrors the argument list of Go's
/// `readOneEcShardInterval`.
#[derive(Clone, Copy, Debug)]
struct EcInterval {
    vid: VolumeId,
    needle_id: NeedleId,
    /// The shard the bytes live on, or the one to rebuild when recovering.
    shard_id: ShardId,
    shard_offset: i64,
    size: usize,
    /// Encode run the caller expects the shard to belong to; 0 accepts any,
    /// for peers that predate the identity check.
    expected_encode_ts_ns: i64,
}

/// Where the shards of one EC volume can be fetched from, and the volume's
/// Reed-Solomon shape, as recovery needs both together.
#[derive(Clone, Copy)]
struct EcShardMap<'a> {
    locations: &'a HashMap<ShardId, Vec<String>>,
    data_shards: usize,
    parity_shards: usize,
}

/// Bounds a one-byte probe of a holder that may have stopped answering: a
/// delisted holder before the read reconstructs the shard, or a holder a
/// delete retry asks (Go's `ecReadHintTimeout`).
const EC_READ_HINT_TIMEOUT: Duration = Duration::from_secs(5);

/// Try direct peer read; on failure, reconstruct via Reed-Solomon
/// from the other shards. Mirrors `readOneEcShardInterval`'s tail.
async fn fetch_one_interval(
    state: &Arc<VolumeServerState>,
    iv: EcInterval,
    map: EcShardMap<'_>,
) -> io::Result<(Vec<u8>, bool)> {
    let EcInterval { vid, shard_id, .. } = iv;
    let mut result = read_or_recover_ec_shard_interval(state, iv, map).await;
    let mut relocated = None;
    let mut refused = None;
    for _ in 0..EC_RELOCATE_RETRIES {
        let Err(e) = &result else { break };
        let known = relocated.as_ref().unwrap_or(map.locations);
        let Some(locations) = relocate_ec_shards(state, iv, known, map.data_shards).await else {
            break;
        };
        tracing::info!(
            "read ec shard {}.{}: {}, trying its shards where they are now",
            vid.0,
            shard_id,
            e
        );
        let map = EcShardMap {
            locations: relocated.insert(locations),
            ..map
        };
        let next = read_or_recover_ec_shard_interval(state, iv, map).await;
        if let Err(e) = std::mem::replace(&mut result, next)
            && disk_queue::is_refused(&e)
        {
            refused = Some(e);
        }
    }
    if result.is_err() {
        note_ec_reconstructed_interval(iv, &result);
        match read_skipped_local_interval(state, iv, None).await {
            Ok(Some(buf)) => {
                tracing::info!(
                    "read ec shard {}.{} from the disk here: no other copy answered",
                    vid.0,
                    shard_id
                );
                return Ok((buf, false));
            }
            Ok(None) => {}
            Err(e) => refused = Some(e),
        }
    }
    result.map_err(|e| refused.unwrap_or(e))
}

async fn read_or_recover_ec_shard_interval(
    state: &Arc<VolumeServerState>,
    iv: EcInterval,
    map: EcShardMap<'_>,
) -> io::Result<(Vec<u8>, bool)> {
    let EcInterval { vid, shard_id, .. } = iv;
    if map.locations.get(&shard_id).is_none_or(Vec::is_empty)
        && let Some((hints, revision)) = shard_read_hints(state, vid, shard_id)
        && ask_ec_shard_read_hints(state, iv, &hints, revision).await
    {
        return Ok((Vec::new(), true));
    }
    let mut refused = None;
    // Direct peer read against the cached locations for this shard.
    if let Some(sources) = map.locations.get(&shard_id)
        && !sources.is_empty()
    {
        match read_remote_ec_shard_interval(state, sources, iv).await {
            // A deleted needle short-circuits: don't reconstruct (every shard
            // would report deleted), let the caller return "deleted".
            Ok((buf, is_deleted)) => return Ok((buf, is_deleted)),
            Err(e) => {
                tracing::debug!(
                    "direct read ec shard {}.{} from {:?} failed: {} — will reconstruct",
                    vid.0,
                    shard_id,
                    sources,
                    e
                );
                // Reconstruction below skips this very shard, so nothing else
                // invalidates the location that just failed.
                mark_shard_locations_stale(state, vid);
                refused = Some(e).filter(disk_queue::is_refused);
            }
        }
    }

    // Reconstruct: fan-out reads to every other shard at the same
    // (shard_offset, size). Mirrors `recoverOneRemoteEcShardInterval`.
    let result =
        recover_one_remote_ec_shard_interval(state, iv, map, &HashSet::from([iv.shard_id])).await;
    if result.is_ok() {
        note_ec_reconstructed_interval(iv, &result);
    }
    result.map_err(|e| refused.unwrap_or(e))
}

/// Last resort once peers and reconstruction failed: the interval from a local
/// shard skipped because its disk is quarantined, or is not the one with the index.
/// Mirrors Go's `readOneEcShardInterval`. An error means that the disk hangs and
/// refused it.
async fn read_skipped_local_interval(
    state: &Arc<VolumeServerState>,
    iv: EcInterval,
    held: Option<RecoverPermit>,
) -> io::Result<Option<Vec<u8>>> {
    let file = {
        let store = state.store.read().unwrap();
        store
            .find_ec_volume_with_shard(iv.vid, iv.shard_id)
            .filter(|ecv| {
                iv.expected_encode_ts_ns == 0 || ecv.encode_ts_ns == iv.expected_encode_ts_ns
            })
            .and_then(|ecv| ecv.shard_file(iv.shard_id))
    };
    let Some(file) = file else {
        return Ok(None);
    };
    let read = read_blocking(Some(file.disk()), state, move |_| {
        let _held = held;
        let mut buf = vec![0u8; iv.size];
        let n = file.read_at(&mut buf, iv.shard_offset as u64)?;
        Ok((n, buf))
    });
    match read.await {
        Ok((n, buf)) if n == iv.size => Ok(Some(buf)),
        Err(e) if disk_queue::is_refused(&e) => Err(e),
        result => {
            tracing::info!(
                "read skipped local ec shard {}.{} offset {}: {:?}",
                iv.vid.0,
                iv.shard_id,
                iv.shard_offset,
                result.map(|(n, _)| n)
            );
            Ok(None)
        }
    }
}

/// Counts one interval that couldn't be read directly and was reconstructed,
/// and at debug logs it with the needle and the encode generation, which the
/// counter can't carry. `success` means the reconstruction produced data; the
/// needle is validated later. A holder's "deleted" answer with too few shards
/// rebuilt nothing, so it is a failure, as Go's reconstruct error makes it there.
fn note_ec_reconstructed_interval(iv: EcInterval, result: &io::Result<(Vec<u8>, bool)>) {
    let outcome = match result {
        Ok((buf, _)) if !buf.is_empty() => "success",
        _ => "failure",
    };
    crate::metrics::EC_RECONSTRUCTED_INTERVAL_COUNTER
        .with_label_values(&[outcome])
        .inc();
    // tracing evaluates these arguments only when debug is enabled.
    tracing::debug!(
        "ec reconstructed interval: volume={} generation={} needle={} shard={} result={} error={}",
        iv.vid.0,
        iv.expected_encode_ts_ns,
        iv.needle_id,
        iv.shard_id,
        outcome,
        match result {
            Ok((buf, _)) if !buf.is_empty() => "<nil>".to_string(),
            Ok(_) => "a holder reported the needle deleted".to_string(),
            Err(e) => e.to_string(),
        }
    );
}

async fn read_remote_ec_shard_interval(
    state: &Arc<VolumeServerState>,
    sources: &[String],
    iv: EcInterval,
) -> io::Result<(Vec<u8>, bool)> {
    let mut last_err: Option<io::Error> = None;
    for src in sources {
        match do_read_remote_ec_shard_interval(state, src, iv).await {
            Ok(res) => return Ok(res),
            Err(e) => disk_queue::keep_refusal(&mut last_err, e),
        }
    }
    Err(last_err.unwrap_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            format!("no source for ec shard {}.{}", iv.vid.0, iv.shard_id),
        )
    }))
}

async fn do_read_remote_ec_shard_interval(
    state: &Arc<VolumeServerState>,
    source: &str,
    iv: EcInterval,
) -> io::Result<(Vec<u8>, bool)> {
    let EcInterval {
        vid,
        needle_id,
        shard_id,
        shard_offset,
        size,
        expected_encode_ts_ns,
    } = iv;
    let grpc_addr =
        parse_grpc_address(source).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    let channel = connect_channel(
        &grpc_addr,
        state.outgoing_grpc_tls.as_ref(),
        GrpcDialOptions::long(),
    )
    .await
    .map_err(|e| io::Error::other(format!("connect to {}: {}", source, e)))?;

    // TODO(grpc-jwt): clusters with `jwt.signing.key` configured will
    // reject peer-to-peer VolumeEcShardRead calls until the Rust
    // crate grows an outgoing-JWT interceptor. The gap is shared
    // with every other peer gRPC call from this binary
    // (`copy_file_from_source`, `batch_delete`, …) — handling it
    // here in isolation would split the credential plumbing across
    // call sites. Re-visit when outgoing JWT signing lands as a
    // server-wide helper.
    let mut client = volume_server_client(channel);

    let req = VolumeEcShardReadRequest {
        volume_id: vid.0,
        shard_id: shard_id as u32,
        offset: shard_offset,
        size: size as i64,
        file_key: needle_id.0,
        encode_ts_ns: expected_encode_ts_ns,
    };
    let resp = client
        .volume_ec_shard_read(Request::new(req))
        .await
        .map_err(|e| {
            disk_queue::peer_error(format!(
                "volume_ec_shard_read {}.{} from {}: {}",
                vid.0, shard_id, source, e
            ))
        })?;
    collect_ec_shard_read(resp.into_inner(), source, iv).await
}

/// Reads one `VolumeEcShardRead` reply into the interval's bytes, or the
/// holder's deleted answer, taken as soon as it arrives so a stream that fails
/// or stalls after it cannot lose it.
async fn collect_ec_shard_read(
    mut stream: tonic::Streaming<VolumeEcShardReadResponse>,
    source: &str,
    iv: EcInterval,
) -> io::Result<(Vec<u8>, bool)> {
    let EcInterval {
        vid,
        shard_id,
        size,
        expected_encode_ts_ns,
        ..
    } = iv;
    let mut out = Vec::with_capacity(size);
    while let Some(msg) = stream
        .message()
        .await
        .map_err(|e| disk_queue::peer_error(format!("recv: {}", e)))?
    {
        // Validate the served shard's identity client-side, so the guard holds even
        // against a pre-upgrade server that ignored the request field (returns 0).
        // A mismatch fails the read; the caller recovers from parity.
        if expected_encode_ts_ns != 0 && msg.encode_ts_ns != expected_encode_ts_ns {
            return Err(io::Error::other(format!(
                "ec shard {}.{} from {} belongs to a different encode run (want {} got {})",
                vid.0, shard_id, source, expected_encode_ts_ns, msg.encode_ts_ns
            )));
        }
        // A runtime EC delete keeps the .ecx size positive; the holder masks the delete
        // at read time and answers is_deleted with no payload. Signal the deletion to
        // the caller (Go's `(bytes, is_deleted)` contract) instead of synthesizing bytes
        // here: the scrub zero-fills the interval (so the assembled needle hits read_bytes
        // -> SizeMismatch{found:0} -> suppression), the serving direct read short-circuits
        // to "deleted", and reconstruction EXCLUDES the shard rather than feeding zeros
        // into Reed-Solomon. Exempt from the short-read guard below.
        if msg.is_deleted {
            return Ok((Vec::new(), true));
        }
        if !msg.data.is_empty() {
            out.extend_from_slice(&msg.data);
        }
    }
    if out.len() < size {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!(
                "short read from {} for ec shard {}.{}: got {} want {}",
                source,
                vid.0,
                shard_id,
                out.len(),
                size
            ),
        ));
    }
    out.truncate(size);
    Ok((out, false))
}

/// Gather `iv`'s interval from every shard outside `exclude`, returning one
/// buffer per shard and `None` where the shard could not be read, plus whether
/// any holder reported the needle deleted and the refusal of a disk that hangs, if
/// any. Stops once `want` buffers are in
/// hand: reconstruction consumes no more than `data_shards`, so callers pass
/// that unless a retry needs the wider set.
/// Mirrors Go's `gatherEcShardIntervals`.
async fn gather_ec_shard_intervals(
    state: &Arc<VolumeServerState>,
    iv: EcInterval,
    map: EcShardMap<'_>,
    exclude: &HashSet<ShardId>,
    want: usize,
    permit: &RecoverPermit,
) -> (Vec<Option<Vec<u8>>>, bool, Option<io::Error>) {
    let EcInterval {
        vid,
        needle_id,
        shard_offset,
        size,
        expected_encode_ts_ns,
        ..
    } = iv;
    let EcShardMap {
        locations: shard_locations,
        data_shards,
        parity_shards,
    } = map;
    let total_shards = data_shards + parity_shards;
    let mut bufs: Vec<Option<Vec<u8>>> = vec![None; total_shards];

    // Phase 0: seed bufs from LOCALLY mounted shards. If this node
    // already holds enough sibling shards, reconstruction completes
    // without any peer fan-out — and even with a cold/incomplete
    // shard_locations cache or a failed master lookup, local
    // survivors still contribute.
    let mut available = 0usize;
    let mut refused = None;
    let mut quarantined = Vec::new();
    let mut local = Vec::new();
    {
        let store = state.store.read().unwrap();
        for sid in 0..bufs.len() {
            // Resolve the shard together with the EcVolume on the disk that owns
            // it: a reconciled volume has its shards split across data dirs. A
            // shard from a different encode run must not be fed to Reed-Solomon;
            // lenient only when the caller carries no identity (pre-upgrade).
            // Mirrors Go's `readLocalEcShardInterval`.
            let Ok(sid) = ShardId::try_from(sid) else {
                continue;
            };
            if exclude.contains(&sid) {
                continue;
            }
            let owner = match store.find_ec_volume_with_shard(vid, sid) {
                Some(ecv)
                    if expected_encode_ts_ns == 0 || ecv.encode_ts_ns == expected_encode_ts_ns =>
                {
                    ecv
                }
                _ => continue,
            };
            if owner.get_io_error_state().2 {
                quarantined.push(sid);
            } else if let Some(file) = owner.shard_file(sid) {
                local.push((sid, file));
            }
        }
    }
    while available < want
        && let Some(disk) = local.first().map(|(_, file)| file.disk())
    {
        let (here, others): (Vec<_>, Vec<_>) = local
            .into_iter()
            .partition(|(_, file)| Arc::ptr_eq(&file.disk(), &disk));
        local = others;
        let (held, missing) = (permit.clone(), want - available);
        let reads = read_blocking(Some(disk), state, move |_| {
            let _held = held;
            let shards = here.into_iter().filter_map(|(sid, file)| {
                let mut buf = vec![0u8; size];
                let read = file.read_at(&mut buf, shard_offset as u64);
                read.is_ok_and(|n| n == size).then_some((sid, buf))
            });
            Ok(shards.take(missing).collect::<Vec<_>>())
        });
        let read = reads.await.unwrap_or_else(|e| {
            if disk_queue::is_refused(&e) {
                refused = Some(e);
            }
            Vec::new()
        });
        for (sid, buf) in read {
            bufs[sid as usize] = Some(buf);
            available += 1;
        }
    }

    // Phase 1: remote fan-out over the shard locations we DON'T already have
    // locally and DON'T need to recover. Reconstruction consumes data_shards
    // shards, so reading every remaining one holds a third more buffers than
    // that and asks a third more of peers that may already be struggling: fetch
    // what is still missing, and widen only if some of those reads fail.
    let mut candidates: Vec<(ShardId, Vec<String>)> = shard_locations
        .iter()
        .filter(|(sid, locs)| {
            !exclude.contains(*sid)
                && (**sid as usize) < total_shards
                && !locs.is_empty()
                && bufs[**sid as usize].is_none()
        })
        .map(|(sid, locs)| (*sid, locs.clone()))
        .collect();

    let mut any_deleted = false;
    while available < want && !candidates.is_empty() {
        let rest = candidates.split_off((want - available).min(candidates.len()));
        let wave = std::mem::replace(&mut candidates, rest);
        let results = join_all(wave.into_iter().map(|(sid, locs)| {
            let state = state.clone();
            async move {
                let res = read_remote_ec_shard_interval(
                    &state,
                    &locs,
                    EcInterval {
                        shard_id: sid,
                        ..iv
                    },
                )
                .await;
                (sid, res)
            }
        }))
        .await;

        for (sid, res) in results {
            match res {
                // Exclude a deleted shard from reconstruction (Go gates on a full
                // read): feeding the empty/zero buffer into Reed-Solomon would
                // corrupt the recovered shard.
                Ok((buf, is_deleted)) => {
                    if is_deleted {
                        any_deleted = true;
                        continue;
                    }
                    bufs[sid as usize] = Some(buf);
                    available += 1;
                }
                Err(e) => {
                    tracing::debug!(
                        "recover: read {}.{} for needle {} failed: {}",
                        vid.0,
                        sid,
                        needle_id,
                        e
                    );
                    mark_shard_locations_stale(state, vid);
                    if disk_queue::is_refused(&e) {
                        refused = Some(e);
                    }
                }
            }
        }
        if any_deleted {
            // every shard of a deleted needle answers deleted, so another wave cannot help
            break;
        }
    }

    // Healthy sources fell short: fill in from the quarantined local disk.
    for sid in quarantined {
        if any_deleted || available >= want {
            break;
        }
        if bufs[sid as usize].is_some() {
            continue;
        }
        let shard = EcInterval {
            shard_id: sid,
            ..iv
        };
        match read_skipped_local_interval(state, shard, Some(permit.clone())).await {
            Ok(Some(buf)) => {
                tracing::debug!(
                    "recover: read ec shard {}.{} from its quarantined disk",
                    vid.0,
                    sid
                );
                bufs[sid as usize] = Some(buf);
                available += 1;
            }
            Ok(None) => {}
            Err(e) => refused = Some(e),
        }
    }

    (bufs, any_deleted, refused)
}

/// Rebuild `iv.shard_id`'s interval from the shards outside `exclude`, which
/// always contains `iv.shard_id` itself. Go's `recoverEcShardInterval`: the
/// needle-level rebuild passes the whole suspect set so a bad copy cannot
/// poison the reconstruction it is being compared against.
async fn recover_one_remote_ec_shard_interval(
    state: &Arc<VolumeServerState>,
    iv: EcInterval,
    map: EcShardMap<'_>,
    exclude: &HashSet<ShardId>,
) -> io::Result<(Vec<u8>, bool)> {
    let EcInterval {
        vid,
        shard_id: shard_id_to_recover,
        size,
        ..
    } = iv;
    let EcShardMap {
        data_shards,
        parity_shards,
        ..
    } = map;
    let rs = ReedSolomon::new(data_shards, parity_shards)
        .map_err(|e| io::Error::other(format!("reed-solomon init: {:?}", e)))?;

    // Charge the buffers this recovery is about to hold against the budget, so a
    // burst of them queues here rather than on the heap. An interval whose
    // fan-out outgrows the whole budget takes all of it and so runs alone,
    // rather than waiting on permits that can never be granted.
    let permit = EC_RECOVER_SEM
        .acquire_many((size * data_shards).min(EC_RECOVER_BUDGET) as u32)
        .await
        .map(RecoverPermit::new)
        .map_err(|e| {
            io::Error::other(format!(
                "ec recover budget for shard {}.{}: {}",
                vid.0, shard_id_to_recover, e
            ))
        })?;

    let (mut bufs, any_deleted, refused) =
        gather_ec_shard_intervals(state, iv, map, exclude, data_shards, &permit).await;
    let available = bufs.iter().filter(|b| b.is_some()).count();

    if available < data_shards {
        // A holder reporting the needle deleted is authoritative -- deletes are
        // never invented and never undone -- so answer that rather than the
        // failure to gather shards of a needle that is gone.
        if any_deleted {
            return Ok((Vec::new(), true));
        }
        if let Some(refused) = refused {
            return Err(refused);
        }
        return Err(io::Error::other(format!(
            "cannot recover ec shard {}.{}: only {} shards available, need at least {}",
            vid.0, shard_id_to_recover, available, data_shards
        )));
    }

    rs.reconstruct(&mut bufs).map_err(|e| {
        io::Error::other(format!(
            "reed-solomon reconstruct ec shard {}.{}: {:?}",
            vid.0, shard_id_to_recover, e
        ))
    })?;

    match bufs.into_iter().nth(shard_id_to_recover as usize).flatten() {
        Some(buf) => Ok((buf, any_deleted)),
        None => Err(io::Error::other(format!(
            "reconstructed buffer for shard {}.{} missing after RS reconstruct",
            vid.0, shard_id_to_recover
        ))),
    }
}

/// Reports whether a delisted holder of the shard journaled the needle's
/// delete (Go's `askEcShardReadHints`). Each holder is asked, since any one of
/// them may hold the delete; only a deleted answer is taken, so one byte is
/// enough. Holders that failed are forgotten, even when a later one answers
/// deleted, unless a lookup changed the hints meanwhile.
async fn ask_ec_shard_read_hints(
    state: &Arc<VolumeServerState>,
    iv: EcInterval,
    hints: &[String],
    revision: u64,
) -> bool {
    let probe = EcInterval { size: 1, ..iv };
    let mut failed = Vec::new();
    let mut deleted = false;
    for hint in hints {
        let err = match tokio::time::timeout(
            EC_READ_HINT_TIMEOUT,
            do_read_remote_ec_shard_interval(state, hint, probe),
        )
        .await
        {
            Ok(Ok((_, true))) => {
                deleted = true;
                break;
            }
            Ok(Ok(_)) => continue,
            Ok(Err(e)) => e.to_string(),
            Err(_) => "timed out".to_string(),
        };
        tracing::debug!(
            "read ec shard {}.{} from delisted holder {} failed: {}",
            iv.vid.0,
            iv.shard_id,
            hint,
            err
        );
        failed.push(hint.clone());
    }
    if !failed.is_empty() {
        let store = state.store.read().unwrap();
        if let Some(ecv) = store.find_ec_volume(iv.vid) {
            ecv.forget_shard_read_hints(iv.shard_id, revision, &failed);
        }
    }
    deleted
}

fn shard_read_hints(
    state: &Arc<VolumeServerState>,
    vid: VolumeId,
    shard_id: ShardId,
) -> Option<(Vec<String>, u64)> {
    let store = state.store.read().unwrap();
    store.find_ec_volume(vid)?.shard_read_hints(shard_id)
}

/// Drop a confirmed-corrupt shard's cached location so later reads go straight
/// to reconstruction — Go's `forgetShardId` reached through the volume.
fn forget_shard_location(state: &Arc<VolumeServerState>, vid: VolumeId, shard_id: ShardId) {
    let store = state.store.read().unwrap();
    if let Some(ecv) = store.find_ec_volume(vid) {
        ecv.forget_shard_location(shard_id);
    }
}

/// Rebuild the `metas` ranges served by shards in `exclude`, keeping the
/// original bytes elsewhere, and return the candidate only when it parses as
/// the needle. On success every shard whose range changed is confirmed corrupt
/// and dropped from the location cache. The flag is a holder's deleted report:
/// deletes are never invented, so it ends the search whatever the local index
/// says.
async fn try_ec_shard_needle_candidate(
    state: &Arc<VolumeServerState>,
    metas: &[EcInterval],
    map: EcShardMap<'_>,
    corrupted: &[u8],
    exclude: &HashSet<ShardId>,
    offset: i64,
    size: Size,
    version: Version,
    needle_id: NeedleId,
    refused: &mut Option<io::Error>,
) -> (Option<Vec<u8>>, bool) {
    let mut candidate = vec![0u8; corrupted.len()];
    let mut pos = 0usize;
    for iv in metas {
        let end = pos + iv.size;
        if exclude.contains(&iv.shard_id) {
            let recovered = recover_one_remote_ec_shard_interval(state, *iv, map, exclude).await;
            let (buf, is_deleted) = match recovered {
                Ok(recovered) => recovered,
                Err(e) => {
                    if disk_queue::is_refused(&e) {
                        *refused = Some(e);
                    }
                    return (None, false);
                }
            };
            if is_deleted {
                return (None, true);
            }
            if buf.len() != end - pos {
                return (None, false);
            }
            candidate[pos..end].copy_from_slice(&buf);
        } else {
            candidate[pos..end].copy_from_slice(&corrupted[pos..end]);
        }
        pos = end;
    }
    let mut check = Needle {
        id: needle_id,
        ..Needle::default()
    };
    // A candidate whose header decodes a different id than was asked for is no
    // proof the bytes are right, whatever the checksum said.
    if check.read_bytes(&candidate, offset, size, version).is_err() || check.id != needle_id {
        return (None, false);
    }
    let mut pos = 0usize;
    for iv in metas {
        let end = pos + iv.size;
        if candidate[pos..end] != corrupted[pos..end] {
            forget_shard_location(state, iv.vid, iv.shard_id);
        }
        pos = end;
    }
    (Some(candidate), false)
}

/// Repair a needle whose reassembled bytes failed to parse — Go's
/// `rebuildEcShardNeedle`. Every interval's source shard is a suspect: rebuild
/// all suspect ranges at once while parity covers the suspect set, then search
/// the sets of shards that may be corrupt, then rebuild one suspect at a time,
/// and let a successful parse arbitrate which copy was corrupt. A holder's
/// deleted report stops the search: the needle is gone whatever the local index
/// says. `refused` is set when a disk that hangs can have what the search lacked.
async fn rebuild_ec_shard_needle(
    state: &Arc<VolumeServerState>,
    metas: &[EcInterval],
    map: EcShardMap<'_>,
    corrupted: &[u8],
    offset: i64,
    size: Size,
    version: Version,
    needle_id: NeedleId,
    refused: &mut Option<io::Error>,
) -> (Option<Vec<u8>>, bool) {
    let suspects: HashSet<ShardId> = metas.iter().map(|iv| iv.shard_id).collect();
    if suspects.len() <= map.parity_shards {
        let (candidate, is_deleted) = try_ec_shard_needle_candidate(
            state, metas, map, corrupted, &suspects, offset, size, version, needle_id, refused,
        )
        .await;
        if is_deleted {
            return (None, true);
        }
        if let Some(candidate) = candidate {
            return (Some(candidate), false);
        }
        // The gather behind a failed candidate can itself have read a second
        // corrupt shard as reconstruction input. With slack left in the parity
        // budget, retry while dropping one gathered input at a time.
        if suspects.len() < map.parity_shards {
            let (candidate, is_deleted) = rebuild_ec_needle_from_dropped_inputs(
                state, metas, map, corrupted, &suspects, offset, size, version, needle_id, refused,
            )
            .await;
            if is_deleted {
                return (None, true);
            }
            if let Some(candidate) = candidate {
                return (Some(candidate), false);
            }
        }
    }
    let (candidate, is_deleted) = rebuild_ec_needle_from_corrupt_sets(
        state, metas, map, corrupted, &suspects, offset, size, version, needle_id, refused,
    )
    .await;
    if is_deleted {
        return (None, true);
    }
    if let Some(candidate) = candidate {
        return (Some(candidate), false);
    }
    if suspects.len() == 1 {
        return (None, false);
    }
    for shard_id in suspects {
        let (candidate, is_deleted) = try_ec_shard_needle_candidate(
            state,
            metas,
            map,
            corrupted,
            &HashSet::from([shard_id]),
            offset,
            size,
            version,
            needle_id,
            refused,
        )
        .await;
        if is_deleted {
            return (None, true);
        }
        if let Some(candidate) = candidate {
            return (Some(candidate), false);
        }
    }
    (None, false)
}

/// Retry a rebuild whose every suspect range was recovered yet the candidate
/// still failed to parse: the gather behind it can itself have read a second
/// corrupt shard as reconstruction input. Each interval is gathered once —
/// every shard that answers, not just the `data_shards` a decode consumes —
/// then the decode is retried with one gathered input dropped at a time and a
/// needle parse arbitrates. The hypotheses tried are the inputs the first
/// decode consumed, the only shards whose corruption can explain the failed
/// candidate. Mirrors Go's `rebuildEcNeedleFromDroppedInputs`.
async fn rebuild_ec_needle_from_dropped_inputs(
    state: &Arc<VolumeServerState>,
    metas: &[EcInterval],
    map: EcShardMap<'_>,
    corrupted: &[u8],
    suspects: &HashSet<ShardId>,
    offset: i64,
    size: Size,
    version: Version,
    needle_id: NeedleId,
    refused: &mut Option<io::Error>,
) -> (Option<Vec<u8>>, bool) {
    let EcShardMap {
        data_shards,
        parity_shards,
        ..
    } = map;
    let total_shards = data_shards + parity_shards;
    let total_size: usize = metas.iter().map(|iv| iv.size).sum();
    let Ok(permit) = EC_RECOVER_SEM
        .acquire_many((total_size * total_shards).min(EC_RECOVER_BUDGET) as u32)
        .await
        .map(RecoverPermit::new)
    else {
        return (None, false);
    };

    let mut gathers: Vec<Vec<Option<Vec<u8>>>> = Vec::with_capacity(metas.len());
    let mut picked: HashSet<ShardId> = HashSet::new();
    for iv in metas {
        let (bufs, is_deleted, e) =
            gather_ec_shard_intervals(state, *iv, map, suspects, total_shards, &permit).await;
        if is_deleted {
            return (None, true);
        }
        *refused = e.or(refused.take());
        let mut taken = 0;
        for (sid, slot) in bufs.iter().enumerate() {
            if taken >= data_shards {
                break;
            }
            if slot.is_some() {
                picked.insert(sid as ShardId);
                taken += 1;
            }
        }
        gathers.push(bufs);
    }

    let Ok(rs) = ReedSolomon::new(data_shards, parity_shards) else {
        return (None, false);
    };
    for drop in 0..total_shards as ShardId {
        if !picked.contains(&drop) {
            continue;
        }
        let mut candidate = corrupted.to_vec();
        let mut pos = 0usize;
        let mut ok = true;
        for (i, iv) in metas.iter().enumerate() {
            let bufs = &mut gathers[i];
            let saved = bufs[drop as usize].take();
            let present: Vec<bool> = bufs.iter().map(|slot| slot.is_some()).collect();
            let out = rs
                .reconstruct(bufs)
                .ok()
                .and_then(|_| bufs[iv.shard_id as usize].take());
            // reconstruct fills every missing slot; keep only what the gather
            // produced so the next variant decodes from the same inputs.
            for (sid, slot) in bufs.iter_mut().enumerate() {
                if !present[sid] {
                    *slot = None;
                }
            }
            bufs[drop as usize] = saved;
            let Some(buf) = out else {
                ok = false;
                break;
            };
            if buf.len() != iv.size {
                ok = false;
                break;
            }
            candidate[pos..pos + iv.size].copy_from_slice(&buf);
            pos += iv.size;
        }
        if !ok {
            continue;
        }
        let mut check = Needle {
            id: needle_id,
            ..Needle::default()
        };
        if check.read_bytes(&candidate, offset, size, version).is_err() || check.id != needle_id {
            continue;
        }
        // The verdict convicts every differing range — and the dropped input,
        // without which the same decode kept failing to parse.
        let mut pos = 0usize;
        for iv in metas {
            let end = pos + iv.size;
            if candidate[pos..end] != corrupted[pos..end] {
                forget_shard_location(state, iv.vid, iv.shard_id);
            }
            pos = end;
        }
        if let Some(first) = metas.first() {
            forget_shard_location(state, first.vid, drop);
        }
        return (Some(candidate), false);
    }
    (None, false)
}

/// Bounds on one needle's corrupt-set search, as Go's `ecRebuildMaxSets` and
/// `ecRebuildMaxBytes`: sets enumerated, and needle bytes rebuilt and parsed
/// past the single-shard sets. 10+4 has 1470 sets of at most four shards.
const EC_REBUILD_MAX_SETS: usize = 4096;
const EC_REBUILD_MAX_BYTES: usize = 1 << 30;

/// Handle a rebuild the retries above could not repair: more shards than one
/// can be corrupt over the same ranges and get read as reconstruction inputs.
/// Each interval is gathered once from every other shard that answers, then
/// `search_ec_corrupt_sets` tries the candidate corrupt sets. `None` when that
/// gather would outgrow the recovery budget. Mirrors Go's
/// `rebuildEcNeedleFromCorruptSets`.
async fn rebuild_ec_needle_from_corrupt_sets(
    state: &Arc<VolumeServerState>,
    metas: &[EcInterval],
    map: EcShardMap<'_>,
    corrupted: &[u8],
    suspects: &HashSet<ShardId>,
    offset: i64,
    size: Size,
    version: Version,
    needle_id: NeedleId,
    refused: &mut Option<io::Error>,
) -> (Option<Vec<u8>>, bool) {
    let EcShardMap {
        data_shards,
        parity_shards,
        ..
    } = map;
    let total_shards = data_shards + parity_shards;
    let total_size: usize = metas.iter().map(|iv| iv.size).sum();
    if total_size * (total_shards - 1) > EC_RECOVER_BUDGET {
        return (None, false);
    }
    let Ok(permit) = EC_RECOVER_SEM
        .acquire_many((total_size * total_shards).min(EC_RECOVER_BUDGET) as u32)
        .await
        .map(RecoverPermit::new)
    else {
        return (None, false);
    };

    let mut gathers: Vec<Vec<Option<Vec<u8>>>> = Vec::with_capacity(metas.len());
    for iv in metas {
        let exclude = HashSet::from([iv.shard_id]);
        let (bufs, is_deleted, e) =
            gather_ec_shard_intervals(state, *iv, map, &exclude, total_shards, &permit).await;
        if is_deleted {
            return (None, true);
        }
        *refused = e.or(refused.take());
        gathers.push(bufs);
    }

    // The search can run hundreds of decodes, so keep it off the runtime. The
    // permit goes with it: a dropped read does not stop a blocking task.
    let (metas_owned, corrupted, suspects) = (metas.to_vec(), corrupted.to_vec(), suspects.clone());
    let search = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let rs = ReedSolomon::new(data_shards, parity_shards).ok()?;
        search_ec_corrupt_sets(
            &mut gathers,
            &metas_owned,
            &rs,
            &corrupted,
            &suspects,
            |candidate| {
                let mut check = Needle {
                    id: needle_id,
                    ..Needle::default()
                };
                check.read_bytes(candidate, offset, size, version).is_ok() && check.id == needle_id
            },
        )
    });
    let Ok(Some((candidate, convicted))) = search.await else {
        return (None, false);
    };
    if let Some(first) = metas.first() {
        for shard_id in convicted {
            forget_shard_location(state, first.vid, shard_id);
        }
    }
    (Some(candidate), false)
}

/// Try each set of up to `parity_shards` shards holding a suspect as the
/// corrupt set, smallest first: suspect ranges inside it are rebuilt from the
/// shards outside it, the rest keep the bytes read, and `parses` arbitrates. A
/// set whose decodes read the same inputs as one already tried is skipped.
/// Returns the candidate with the shards it convicts: every differing range,
/// and every other shard the set kept out of the decodes.
fn search_ec_corrupt_sets(
    gathers: &mut [Vec<Option<Vec<u8>>>],
    metas: &[EcInterval],
    rs: &ReedSolomon,
    corrupted: &[u8],
    suspects: &HashSet<ShardId>,
    parses: impl Fn(&[u8]) -> bool,
) -> Option<(Vec<u8>, Vec<ShardId>)> {
    let data_shards = rs.data_shard_count();
    let total_shards = rs.total_shard_count();
    let mut candidate = corrupted.to_vec();
    let mut scratch: Vec<Vec<u8>> = vec![Vec::new(); data_shards];
    let mut inputs = vec![0u64; metas.len()];
    let mut tried: HashSet<Vec<u64>> = HashSet::new();

    // Records in `inputs` the shards each interval's decode reads when `set`
    // is excluded, 0 for an interval that keeps its bytes. False when an
    // interval has too few shards left, or the same decodes were tried before.
    let mut plan = |set: u64, inputs: &mut [u64], gathers: &[Vec<Option<Vec<u8>>>]| {
        for (i, iv) in metas.iter().enumerate() {
            inputs[i] = 0;
            if set & (1 << iv.shard_id) == 0 {
                continue;
            }
            let mut taken = 0;
            for (sid, slot) in gathers[i].iter().enumerate() {
                if taken == data_shards {
                    break;
                }
                if set & (1 << sid) == 0 && slot.is_some() {
                    inputs[i] |= 1 << sid;
                    taken += 1;
                }
            }
            if taken < data_shards {
                return false;
            }
        }
        tried.insert(inputs.to_vec())
    };

    // Rebuilds the planned intervals into `candidate`; reset on failure.
    let mut decode =
        |inputs: &[u64], candidate: &mut [u8], gathers: &mut [Vec<Option<Vec<u8>>>]| {
            let mut pos = 0usize;
            for (i, iv) in metas.iter().enumerate() {
                let end = pos + iv.size;
                if inputs[i] != 0 {
                    let Some(buf) =
                        decode_ec_interval(rs, &mut gathers[i], inputs[i], &mut scratch, iv)
                    else {
                        candidate.copy_from_slice(corrupted);
                        return false;
                    };
                    candidate[pos..end].copy_from_slice(buf);
                }
                pos = end;
            }
            if parses(candidate) {
                return true;
            }
            candidate.copy_from_slice(corrupted);
            false
        };

    let (mut sets, mut spent) = (0usize, 0usize);
    for k in 1..=rs.parity_shard_count().min(total_shards) {
        let mut members: Vec<usize> = (0..k).collect();
        loop {
            let set = members.iter().fold(0u64, |set, &sid| set | 1 << sid);
            let holds_suspect = members
                .iter()
                .any(|&sid| suspects.contains(&(sid as ShardId)));
            if holds_suspect {
                sets += 1;
                if sets > EC_REBUILD_MAX_SETS {
                    return None;
                }
                if plan(set, &mut inputs, gathers) {
                    if k > 1 {
                        if spent >= EC_REBUILD_MAX_BYTES {
                            return None;
                        }
                        spent += corrupted.len();
                    }
                    if decode(&inputs, &mut candidate, gathers) {
                        let mut convicted: Vec<ShardId> = Vec::new();
                        let mut pos = 0usize;
                        for iv in metas {
                            let end = pos + iv.size;
                            if candidate[pos..end] != corrupted[pos..end] {
                                convicted.push(iv.shard_id);
                            }
                            pos = end;
                        }
                        convicted.extend(
                            members
                                .iter()
                                .map(|&sid| sid as ShardId)
                                .filter(|sid| !suspects.contains(sid)),
                        );
                        return Some((candidate, convicted));
                    }
                }
            }
            let Some(j) = (0..k).rev().find(|&j| members[j] != total_shards - k + j) else {
                break;
            };
            members[j] += 1;
            for m in j + 1..k {
                members[m] = members[m - 1] + 1;
            }
        }
    }
    None
}

/// Decode `iv`'s data shard from the gathered shards in `inputs`, using
/// `scratch`, one buffer per data shard, for every data shard it lacks.
fn decode_ec_interval<'a>(
    rs: &ReedSolomon,
    slots: &mut [Option<Vec<u8>>],
    inputs: u64,
    scratch: &'a mut [Vec<u8>],
    iv: &EcInterval,
) -> Option<&'a [u8]> {
    let mut spare = scratch.iter_mut();
    let mut view: Vec<(&mut [u8], bool)> = slots
        .iter_mut()
        .enumerate()
        .map(|(sid, slot)| match (slot, spare.next()) {
            (Some(shard), _) if inputs & (1 << sid) != 0 => (shard.as_mut_slice(), true),
            (_, Some(buf)) => {
                buf.resize(iv.size, 0);
                (buf.as_mut_slice(), false)
            }
            _ => (&mut [][..], false),
        })
        .collect();
    rs.reconstruct_data(&mut view).ok()?;
    drop(view);
    Some(&scratch[iv.shard_id as usize])
}

// parse_grpc_address lives in `grpc_client.rs` and is re-exported
// here via the use above so this module shares a single
// HTTP↔gRPC port-translation routine with grpc_server.rs.

// ---------------------------------------------------------------------------
// Missing-index recovery (issue #10104).
//
// Mirrors weed/server/volume_grpc_erasure_coding_recover.go. EC shards whose
// .ecx index lives only on a peer server cannot be mounted locally, so the
// master never learns about them. recover_missing_ec_indexes fetches the index
// from a peer and mounts the on-disk shards. Driven on demand by
// VolumeEcShardsMount(recover_missing_index), so an operator triggers it through
// ec.rebuild rather than a background loop.
// ---------------------------------------------------------------------------

/// Recover EC volumes whose shards sit on this server while the index lives only
/// on a peer. `filter_vid` 0 recovers every orphan on this server (including
/// volumes the master never registered); otherwise just that volume. Returns the
/// number of volumes whose index was recovered.
pub(crate) async fn recover_missing_ec_indexes(
    state: &Arc<VolumeServerState>,
    filter_vid: u32,
) -> usize {
    let missing: Vec<EcVolumeMissingIndex> = {
        let store = state.store.read().unwrap();
        store
            .collect_ec_volumes_missing_index()
            .into_iter()
            .filter(|m| filter_vid == 0 || m.vid.0 == filter_vid)
            .collect()
    };
    if missing.is_empty() {
        return 0;
    }

    let self_http = to_http_address(&state.self_url).into_owned();
    let mut recovered = 0usize;
    for m in &missing {
        let peers = match cached_lookup_ec_shard_locations(state, m.vid).await {
            Ok(map) => {
                let mut peers: Vec<String> = Vec::new();
                for addrs in map.values() {
                    for a in addrs {
                        if to_http_address(a).as_ref() == self_http.as_str() {
                            continue;
                        }
                        if !peers.contains(a) {
                            peers.push(a.clone());
                        }
                    }
                }
                peers
            }
            Err(e) => {
                tracing::warn!(
                    volume_id = m.vid.0,
                    "cannot look up peers to recover missing .ecx: {}",
                    e
                );
                Vec::new()
            }
        };
        // Under the volume's lifecycle lock, so an in-flight VolumeEcShardsCopy
        // of it, which may unlink the shards it renamed in, never has them
        // mounted from under it.
        let _lifecycle = state.ec_lifecycle_lock(m.vid).lock_owned().await;
        let current = state
            .store
            .read()
            .unwrap()
            .collect_ec_volumes_missing_index_only(Some(m.vid))
            .into_iter()
            .find(|x| x.vid == m.vid && x.collection == m.collection);
        // A copy holding the lock may have installed the index meanwhile: skip
        // the fetch, but its shards still need the mount.
        if let Some(current) = &current {
            if peers.is_empty() {
                tracing::warn!(
                    volume_id = m.vid.0,
                    "shards present locally but .ecx missing and no peer holds it; leaving shards unloaded"
                );
                continue;
            }
            if !fetch_ec_index_from_peers(state, current, &peers).await {
                continue;
            }
        }
        state
            .store
            .write()
            .unwrap()
            .mount_recovered_ec_shards_only(Some(m.vid));
        if current.is_some() {
            recovered += 1;
        }
    }

    if recovered > 0 {
        tracing::info!(
            "recovered missing EC index for {} volume(s) from peers and mounted their shards",
            recovered
        );
    }
    recovered
}

/// Try each peer in turn, copying the `.ecx` (required) and `.ecj` / `.vif`
/// (best-effort) into m's local dirs. The `.ecx` is an immutable encode-time
/// index, identical on every holder, so any peer's copy serves. The `.ecj` is a
/// per-holder deletion journal that differs across holders; the recovered node
/// adopts the source peer's deletion view, like a balanced or rebuilt shard. The
/// first peer with a non-empty `.ecx` wins.
pub(crate) async fn fetch_ec_index_from_peers(
    state: &Arc<VolumeServerState>,
    m: &EcVolumeMissingIndex,
    peers: &[String],
) -> bool {
    let idx_base = volume_file_name(&m.idx_dir, &m.collection, m.vid);
    let data_base = volume_file_name(&m.data_dir, &m.collection, m.vid);
    let ecx_path = format!("{}.ecx", idx_base);
    let ecj_path = format!("{}.ecj", idx_base);
    let vif_path = format!("{}.vif", data_base);

    for peer in peers {
        match fetch_ec_index_from_one_peer(state, m, peer, &ecx_path, &ecj_path, &vif_path).await {
            Ok(()) => {
                tracing::info!(
                    volume_id = m.vid.0,
                    peer = %peer,
                    "fetched missing .ecx into {}",
                    m.idx_dir
                );
                return true;
            }
            Err(e) => {
                tracing::debug!(
                    volume_id = m.vid.0,
                    peer = %peer,
                    "fetch missing .ecx failed: {}",
                    e
                );
            }
        }
    }
    false
}

async fn fetch_ec_index_from_one_peer(
    state: &Arc<VolumeServerState>,
    m: &EcVolumeMissingIndex,
    peer: &str,
    ecx_path: &str,
    ecj_path: &str,
    vif_path: &str,
) -> io::Result<()> {
    let grpc_addr =
        parse_grpc_address(peer).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    let channel = connect_channel(
        &grpc_addr,
        state.outgoing_grpc_tls.as_ref(),
        GrpcDialOptions::long(),
    )
    .await
    .map_err(|e| io::Error::other(format!("connect {}: {}", peer, e)))?;
    let mut client = volume_server_client(channel);

    let copy_req = |ext: &str, ignore_not_found: bool| CopyFileRequest {
        volume_id: m.vid.0,
        collection: m.collection.clone(),
        is_ec_volume: true,
        ext: ext.to_string(),
        compaction_revision: u32::MAX,
        stop_offset: i64::MAX as u64,
        ignore_source_file_not_found: ignore_not_found,
        ..Default::default()
    };

    // .ecx is mandatory; a peer without it errors and the caller moves on. It is
    // put in place last: a server that stops before would mount the shards with a
    // part of it, and not look for the index again.
    let stream = client
        .copy_file(copy_req(".ecx", false))
        .await
        .map_err(|e| io::Error::other(format!("copy .ecx: {}", e)))?
        .into_inner();
    let staged_ecx = format!("{}.copying", ecx_path);
    let mut incomplete = RemoveIncomplete::new(&staged_ecx);
    drain_copy_stream(stream, &staged_ecx).await?;

    let size = fs::metadata(&staged_ecx)
        .map_err(|e| io::Error::other(format!("stat copied .ecx: {}", e)))?
        .len();
    if size == 0 {
        return Err(io::Error::other(format!(
            "peer {} served an empty .ecx",
            peer
        )));
    }

    // .ecj is the source peer's deletion journal; .vif carries EC params. Both
    // are best-effort: a missing .ecj is recreated at mount and a missing .vif
    // falls back to default EC parameters. The journal is a *set*: merge the
    // peer's ids into any local ones as a union instead of appending, so
    // a volume bounced between servers cannot double its journal. The merge
    // only appends whole records, so a failure leaves nothing to clean up.
    match client.copy_file(copy_req(".ecj", true)).await {
        Ok(resp) => {
            let mut stream = resp.into_inner();
            let merged = match crate::server::grpc_server::receive_ecj_ids(&mut stream).await {
                Ok((ids, true)) => crate::server::grpc_server::merge_ecj_ids(
                    state,
                    m.vid,
                    m.data_dir.clone(),
                    ecj_path.to_string(),
                    ids,
                )
                .await
                .map(|_| ()),
                Ok((_, false)) => Ok(()),
                Err(e) => Err(e),
            };
            if let Err(e) = merged {
                tracing::warn!(volume_id = m.vid.0, peer = %peer, "copy .ecj: {}", e);
            }
        }
        Err(e) => tracing::warn!(volume_id = m.vid.0, peer = %peer, "copy .ecj: {}", e),
    }

    match client.copy_file(copy_req(".vif", true)).await {
        Ok(resp) => {
            if let Err(e) = drain_optional_copy_stream(resp.into_inner(), vif_path).await {
                tracing::warn!(volume_id = m.vid.0, peer = %peer, "copy .vif: {}", e);
            }
        }
        Err(e) => tracing::warn!(volume_id = m.vid.0, peer = %peer, "copy .vif: {}", e),
    }

    fs::rename(&staged_ecx, ecx_path)?;
    incomplete.committed();
    // The index is in place. Without the sync it can be gone after a power loss,
    // and is fetched again then.
    if let Err(e) = crate::server::grpc_server::sync_copied_dirs(&[vif_path, ecx_path]) {
        tracing::warn!(volume_id = m.vid.0, "sync the fetched .ecx: {}", e);
    }

    Ok(())
}

/// Drain an optional CopyFile stream into `<dest_path>.copying` and rename it
/// into place only once the source sent bytes, so a peer without the file or a
/// failed stream leaves an existing destination untouched, as Go's writeToFile
/// does for ignore_source_file_not_found.
pub(crate) async fn drain_optional_copy_stream(
    stream: tonic::Streaming<crate::pb::volume_server_pb::CopyFileResponse>,
    dest_path: &str,
) -> io::Result<()> {
    let staging = format!("{}.copying", dest_path);
    let mut incomplete = RemoveIncomplete::new(&staging);
    let drained = drain_copy_stream(stream, &staging).await;
    let has_bytes = fs::metadata(&staging).is_ok_and(|meta| meta.len() > 0);
    if drained.is_ok() && has_bytes {
        fs::rename(&staging, dest_path)
            .map_err(|e| io::Error::other(format!("commit {}: {}", dest_path, e)))?;
        incomplete.committed();
    }
    drained
}

/// Removes a staged copy unless it was committed, including when the copy is
/// dropped mid-stream because its RPC was cancelled.
pub(crate) struct RemoveIncomplete(Option<String>);

impl RemoveIncomplete {
    pub(crate) fn new(staging: &str) -> Self {
        Self(Some(staging.to_string()))
    }

    pub(crate) fn committed(&mut self) {
        self.0 = None;
    }
}

impl Drop for RemoveIncomplete {
    fn drop(&mut self) {
        if let Some(staging) = self.0.take() {
            let _ = fs::remove_file(staging);
        }
    }
}

/// Drain a CopyFile stream into a local file, truncating it first.
async fn drain_copy_stream(
    mut stream: tonic::Streaming<crate::pb::volume_server_pb::CopyFileResponse>,
    dest_path: &str,
) -> io::Result<()> {
    use std::io::Write;
    let mut file = fs::File::create(dest_path)
        .map_err(|e| io::Error::other(format!("create {}: {}", dest_path, e)))?;
    while let Some(chunk) = stream
        .message()
        .await
        .map_err(|e| io::Error::other(format!("recv {}: {}", dest_path, e)))?
    {
        file.write_all(&chunk.file_content)
            .map_err(|e| io::Error::other(format!("write {}: {}", dest_path, e)))?;
    }
    file.sync_all()
        .map_err(|e| io::Error::other(format!("sync {}: {}", dest_path, e)))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gather_intervals_puts_a_reported_deletion_ahead_of_errors() {
        let failed = || Err(io::Error::other("shard unreachable"));
        assert!(
            gather_intervals(vec![failed(), Ok((Vec::new(), true))])
                .unwrap()
                .is_none()
        );
        assert!(gather_intervals(vec![failed(), Ok((vec![1], false))]).is_err());
        let refused = || {
            let hangs = "the disk does not answer, try again later";
            Err(disk_queue::peer_error(hangs.to_string()))
        };
        for fetched in [vec![failed(), refused()], vec![refused(), failed()]] {
            let e = gather_intervals(fetched).unwrap_err();
            assert!(disk_queue::is_refused(&e), "{e}");
        }
        assert_eq!(
            gather_intervals(vec![Ok((vec![1], false)), Ok((vec![2], false))]).unwrap(),
            Some(vec![vec![1], vec![2]])
        );
    }

    const BLOCK: usize = 4096;

    /// One row of 10+4 shards holding a needle at `dat_offset`, the needle's
    /// intervals, and its bytes.
    fn ec_row_with_needle(
        dat_offset: usize,
        data_len: usize,
    ) -> (Vec<Vec<u8>>, Vec<EcInterval>, Vec<u8>, Needle) {
        let mut n = Needle {
            id: NeedleId(7),
            data: (0..data_len).map(|i| (i * 31 + 7) as u8).collect(),
            ..Needle::default()
        };
        let bytes = n.write_bytes(VERSION_3);
        let mut dat = vec![0u8; 10 * BLOCK];
        dat[dat_offset..dat_offset + bytes.len()].copy_from_slice(&bytes);
        let mut shards: Vec<Vec<u8>> = dat.chunks(BLOCK).map(|c| c.to_vec()).collect();
        shards.resize(14, vec![0u8; BLOCK]);
        ReedSolomon::new(10, 4)
            .unwrap()
            .encode(&mut shards)
            .unwrap();

        let mut metas = Vec::new();
        let (mut pos, end) = (dat_offset, dat_offset + bytes.len());
        while pos < end {
            let size = (BLOCK - pos % BLOCK).min(end - pos);
            metas.push(EcInterval {
                vid: VolumeId(1),
                needle_id: n.id,
                shard_id: (pos / BLOCK) as ShardId,
                shard_offset: (pos % BLOCK) as i64,
                size,
                expected_encode_ts_ns: 0,
            });
            pos += size;
        }
        (shards, metas, bytes, n)
    }

    fn corrupt(shards: &mut [Vec<u8>], shard_ids: &[ShardId], metas: &[EcInterval]) {
        for &sid in shard_ids {
            for iv in metas {
                let start = iv.shard_offset as usize;
                for b in &mut shards[sid as usize][start..start + iv.size] {
                    *b ^= 0xFF;
                }
            }
        }
    }

    fn search(
        shards: &[Vec<u8>],
        metas: &[EcInterval],
        n: &Needle,
        dat_offset: usize,
    ) -> Option<(Vec<u8>, Vec<ShardId>)> {
        let mut corrupted = Vec::new();
        let mut gathers = Vec::new();
        for iv in metas {
            let range = iv.shard_offset as usize..iv.shard_offset as usize + iv.size;
            corrupted.extend_from_slice(&shards[iv.shard_id as usize][range.clone()]);
            gathers.push(
                shards
                    .iter()
                    .enumerate()
                    .map(|(sid, shard)| {
                        (sid != iv.shard_id as usize).then(|| shard[range.clone()].to_vec())
                    })
                    .collect(),
            );
        }
        let suspects: HashSet<ShardId> = metas.iter().map(|iv| iv.shard_id).collect();
        let rs = ReedSolomon::new(10, 4).unwrap();
        search_ec_corrupt_sets(
            &mut gathers,
            metas,
            &rs,
            &corrupted,
            &suspects,
            |candidate| {
                let mut check = Needle {
                    id: n.id,
                    ..Needle::default()
                };
                check
                    .read_bytes(candidate, dat_offset as i64, n.size, VERSION_3)
                    .is_ok()
                    && check.id == n.id
            },
        )
    }

    #[test]
    fn search_ec_corrupt_sets_rebuilds_with_parity_many_shards_corrupt() {
        let dat_offset = 2 * BLOCK + 100;
        let (mut shards, metas, bytes, n) = ec_row_with_needle(dat_offset, 1000);
        assert_eq!(metas.len(), 1);
        // The needle's own shard and the lowest-numbered survivors, which every
        // first decode reads.
        corrupt(&mut shards, &[2, 0, 1, 3], &metas);

        let (rebuilt, mut convicted) = search(&shards, &metas, &n, dat_offset).unwrap();
        assert_eq!(rebuilt, bytes);
        convicted.sort();
        assert_eq!(convicted, vec![0, 1, 2, 3]);
    }

    #[test]
    fn search_ec_corrupt_sets_keeps_a_clean_suspect_as_input() {
        let dat_offset = BLOCK - 300;
        let (mut shards, metas, bytes, n) = ec_row_with_needle(dat_offset, 1000);
        assert_eq!(metas.len(), 2);
        // Shard 0 is corrupt and shard 1 clean; rebuilding both would exceed
        // parity with three other shards corrupt too.
        corrupt(&mut shards, &[0], &metas[..1]);
        corrupt(&mut shards, &[2, 3, 4], &metas);

        let (rebuilt, mut convicted) = search(&shards, &metas, &n, dat_offset).unwrap();
        assert_eq!(rebuilt, bytes);
        convicted.sort();
        assert_eq!(convicted, vec![0, 2, 3, 4]);
    }

    #[test]
    fn search_ec_corrupt_sets_fails_past_parity() {
        let dat_offset = 100;
        let (mut shards, metas, _, n) = ec_row_with_needle(dat_offset, 1000);
        corrupt(&mut shards, &[0, 1, 2, 3, 4], &metas);

        assert!(search(&shards, &metas, &n, dat_offset).is_none());
    }

    // The master answers all 32 shard slots, located or not. While 7 of a 10+4
    // volume's shards have a holder up, the reply must count as 7 shards, short
    // of the data shards.
    #[test]
    fn a_lookup_reply_counts_only_located_shards() {
        use master_pb::lookup_ec_volume_response::EcShardIdLocation;
        let located = [0u32, 3, 4, 6, 7, 9, 12];
        let reply = master_pb::LookupEcVolumeResponse {
            volume_id: 136,
            shard_id_locations: (0..32u32)
                .map(|sid| EcShardIdLocation {
                    shard_id: sid,
                    locations: if located.contains(&sid) {
                        vec![master_pb::Location {
                            url: "10.0.0.5:8180".to_string(),
                            grpc_port: 18180,
                            ..Default::default()
                        }]
                    } else {
                        Vec::new()
                    },
                    ..Default::default()
                })
                .collect(),
        };
        let got = shard_locations_from_reply(reply);
        assert_eq!(got.len(), 32);
        assert_eq!(located_shard_count(&got), 7);
        assert!(got[&1].is_empty());
        assert_eq!(got[&3], vec!["10.0.0.5:8180.18180".to_string()]);
    }

    fn locations(count: usize) -> HashMap<ShardId, Vec<String>> {
        (0..count)
            .map(|sid| (sid as ShardId, vec!["127.0.0.1:8080".to_string()]))
            .collect()
    }

    #[test]
    fn needs_refresh_re_checks_a_map_a_failed_read_disproved() {
        let just_now = Some(Instant::now());
        let aged = Some(Instant::now() - Duration::from_secs(12));

        // A complete map is trusted for a long time, and one shard short still
        // outlasts a 12-second gap.
        assert!(!needs_refresh(&locations(14), aged, false, 10, 14));
        assert!(!needs_refresh(&locations(13), aged, false, 10, 14));
        // Disproved by a read, the same maps are re-checked within seconds.
        assert!(needs_refresh(&locations(14), aged, true, 10, 14));
        assert!(needs_refresh(&locations(13), aged, true, 10, 14));
        // But the mark buys one prompt re-check, not a lookup per read.
        assert!(!needs_refresh(&locations(14), just_now, true, 10, 14));
        // A map short of the data shards is re-checked promptly regardless.
        assert!(needs_refresh(&locations(9), aged, false, 10, 14));
        // An unrefreshed cache always looks up.
        assert!(needs_refresh(&locations(0), None, false, 10, 14));
    }

    /// Serves one frame, then fails the stream or, with `stall`, never ends it.
    struct AfterFrame(Option<bytes::Bytes>, bool);

    impl http_body::Body for AfterFrame {
        type Data = bytes::Bytes;
        type Error = tonic::Status;

        fn poll_frame(
            mut self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Result<http_body::Frame<bytes::Bytes>, tonic::Status>>>
        {
            match self.0.take() {
                Some(frame) => std::task::Poll::Ready(Some(Ok(http_body::Frame::data(frame)))),
                None if self.1 => std::task::Poll::Pending,
                None => std::task::Poll::Ready(Some(Err(tonic::Status::unavailable(
                    "stream failed after the deleted answer",
                )))),
            }
        }
    }

    /// A holder's deleted answer stands even when its stream fails or stalls
    /// afterwards, so a later source or the quarantined shard cannot answer for
    /// the needle.
    #[tokio::test]
    async fn test_collect_ec_shard_read_keeps_deletion_when_the_stream_fails() {
        for stall in [false, true] {
            let message = prost::Message::encode_to_vec(&VolumeEcShardReadResponse {
                is_deleted: true,
                ..Default::default()
            });
            let mut frame = vec![0u8];
            frame.extend_from_slice(&(message.len() as u32).to_be_bytes());
            frame.extend_from_slice(&message);
            let stream = tonic::Streaming::new_response(
                tonic_prost::ProstDecoder::<VolumeEcShardReadResponse>::default(),
                AfterFrame(Some(frame.into()), stall),
                tonic::codegen::http::StatusCode::OK,
                None,
                None,
            );
            let iv = EcInterval {
                vid: VolumeId(7),
                needle_id: NeedleId(42),
                shard_id: 0,
                shard_offset: 0,
                size: 64,
                expected_encode_ts_ns: 0,
            };

            let (buf, is_deleted) = tokio::time::timeout(
                Duration::from_secs(5),
                collect_ec_shard_read(stream, "peer:18080", iv),
            )
            .await
            .expect("the deleted answer waited for the stream to end")
            .unwrap();
            assert!(is_deleted, "stall={stall}");
            assert!(buf.is_empty());
        }
    }
}
