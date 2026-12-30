//! Store: the top-level storage manager for a volume server.
//!
//! A Store manages multiple DiskLocations (one per configured directory).
//! It coordinates volume placement, lookup, and lifecycle operations.
//! Matches Go's storage/store.go.

use std::collections::{HashMap, HashSet};
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::config::MinFreeSpace;
use crate::pb::master_pb;
use crate::storage::disk_location::{DiskLocation, VolumePlace};
use crate::storage::erasure_coding::ec_shard::{EcVolumeShard, MAX_SHARD_COUNT, ShardId};
use crate::storage::erasure_coding::ec_volume::{
    ECJ_COMPACT_TMP_EXT, EcVolume, is_usable_ecx_file, read_ec_shard_config_across_dirs,
};
use crate::storage::needle::needle::{Needle, get_actual_size};
use crate::storage::needle_map::NeedleMapKind;
use crate::storage::super_block::{ReplicaPlacement, SUPER_BLOCK_SIZE, SuperBlock};
use crate::storage::types::*;
use crate::storage::vid_stamp::VidStamps;
use crate::storage::volume::{
    CompactionJob, PREALLOCATE_SUPPORTED, VifVolumeInfo, Volume, VolumeError, VolumeSpec,
};

/// Mirrors Go's ensureCompactVolumeSpace, per filesystem: the new .dat lands
/// next to the old one and the new .idx next to the old index, so when the
/// index directory is on another filesystem each disk answers for its own
/// share, while two directories on one filesystem must cover the sum.
fn ensure_compact_volume_space(v: &Volume, preallocate: u64) -> Result<(), VolumeError> {
    let (data_bytes, index_bytes) = compaction_space_needed(v, preallocate);
    let (dir, dir_idx) = (v.dir(), v.dir_idx());
    let check = |dir: &str, needed: u64| -> Result<(), VolumeError> {
        let (_, free) = crate::storage::disk_location::get_disk_stats(dir);
        if free < needed {
            return Err(VolumeError::InsufficientSpace {
                vid: v.id,
                required: needed,
                free,
            });
        }
        Ok(())
    };

    if dir_idx.is_empty() || dir_idx == dir {
        check(dir, data_bytes + index_bytes)
    } else if !same_filesystem(dir, &dir_idx) {
        check(dir, data_bytes)?;
        check(&dir_idx, index_bytes)
    } else {
        check(dir, data_bytes + index_bytes)?;
        check(&dir_idx, index_bytes)
    }
}

// Create-time metadata a location must still fit after a preallocation: .vif
// always lands beside the data file; the .idx a writable volume keeps
// appending counts only when dir_idx shares the filesystem. Holding these
// back keeps an exact-fit reservation from dipping under the floor once the
// metadata is written.
const VOLUME_CREATE_VIF_BYTES: u64 = 1 << 20;
const VOLUME_CREATE_IDX_BYTES: u64 = 4 << 20;

/// Mirrors Go's hasRoomForNewVolume: a preallocated volume reserves its full
/// size up front, so it must fit in the free space above the min-free-space
/// floor. Reads the disk now rather than the once-a-probe is_disk_space_low
/// flag. A volume without preallocation reserves nothing, as does one on a
/// platform where preallocate_file is a no-op.
fn has_room_for_new_volume(
    location: &DiskLocation,
    preallocate: u64,
    preallocate_supported: bool,
    disk_stats_of: fn(&str) -> (u64, u64),
) -> bool {
    if preallocate == 0 || !preallocate_supported {
        return true;
    }
    let (all, free) = disk_stats_of(&location.directory);
    if location.min_free_space.is_low(free, all) {
        return false;
    }
    let mut need = preallocate + VOLUME_CREATE_VIF_BYTES;
    if same_filesystem(&location.directory, &location.idx_directory) {
        need += VOLUME_CREATE_IDX_BYTES;
    }
    location.min_free_space.available_space(free, all)
        >= need + location.reserved_space.load(Ordering::Relaxed)
}

/// Top-level storage manager containing all disk locations and their volumes.
pub struct Store {
    pub locations: Vec<DiskLocation>,
    pub needle_map_kind: NeedleMapKind,
    preallocate: AtomicBool,
    pub volume_size_limit: AtomicU64,
    pub id: String,
    pub ip: String,
    pub port: u16,
    pub grpc_port: u16,
    pub public_url: String,
    pub data_center: String,
    pub rack: String,
    pub volume_report: crate::storage::volume_report::VolumeReportState,
    /// Collections the last heartbeat set per-collection gauges for. Those
    /// gauges are only ever set for collections still held here, so one whose
    /// last volume leaves - moved away by volume.balance, say - would keep
    /// reporting the heartbeat that saw it.
    pub reported_collections: Mutex<HashSet<String>>,
    pub reported_ec_collections: Mutex<HashSet<String>>,
    pub vid_stamps: Arc<VidStamps>,
    /// Reads (total, free) for a directory; a field so a test can stand in
    /// for a disk that is full or near its floor. Go: diskStatusOf.
    disk_stats_of: fn(&str) -> (u64, u64),
    /// Whether a create actually reserves `preallocate` on this platform; a
    /// field so a test can exercise the guard off Linux. Go:
    /// createVolumeFilePreallocates.
    preallocate_supported: bool,
    /// The copy-claim set installed on every location by
    /// set_volume_load_guard, kept here so a later add_location gets it too.
    load_guard: Option<Arc<Mutex<HashSet<VolumeId>>>>,
    /// The collection of each replica a VolumeCopy took out of the store and
    /// can still put back. Mirrors Go's volumeCopyGuard.replacedCollection.
    pub(crate) replaced_collections: Arc<Mutex<HashMap<VolumeId, String>>>,
    /// The data directory of every disk this server loads, set before the
    /// first `add_location` so a disk's EC mounts can see its siblings.
    pub store_dirs: Vec<String>,
}

impl Store {
    pub fn new(needle_map_kind: NeedleMapKind) -> Self {
        Store {
            locations: Vec::new(),
            needle_map_kind,
            preallocate: AtomicBool::new(false),
            volume_size_limit: AtomicU64::new(0),
            id: String::new(),
            ip: String::new(),
            port: 0,
            grpc_port: 0,
            public_url: String::new(),
            volume_report: Default::default(),
            data_center: String::new(),
            rack: String::new(),
            reported_collections: Mutex::new(HashSet::new()),
            reported_ec_collections: Mutex::new(HashSet::new()),
            vid_stamps: Arc::default(),
            disk_stats_of: super::disk_location::get_disk_stats,
            load_guard: None,
            replaced_collections: Arc::default(),
            preallocate_supported: PREALLOCATE_SUPPORTED,
            store_dirs: Vec::new(),
        }
    }

    /// Add a disk location and load existing volumes from it.
    pub fn add_location(
        &mut self,
        directory: &str,
        idx_directory: &str,
        max_volume_count: i32,
        disk_type: DiskType,
        min_free_space: MinFreeSpace,
        tags: Vec<String>,
    ) -> io::Result<()> {
        let mut loc = DiskLocation::new(
            directory,
            idx_directory,
            max_volume_count,
            disk_type,
            min_free_space,
            tags,
        )?;
        loc.load_guard = self.load_guard.clone();
        loc.store_dirs = self.store_dirs.clone();
        loc.remove_stale_staging_files();
        loc.load_existing_volumes(self.needle_map_kind)?;

        // Check for duplicate volume IDs across existing locations
        for vid in loc.volume_ids() {
            if self.find_volume(vid).is_some() {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    format!(
                        "volume {} already exists in another location, conflicting dir: {}",
                        vid, directory
                    ),
                ));
            }
        }

        self.locations.push(loc);

        // First scrub partial EC artefacts left on one disk by an
        // interrupted encode while the source .dat still lives on a
        // sibling disk of the same store. The per-disk loader cannot
        // see the sibling .dat and so loads the partial shards as if
        // they were a distributed-EC layout, which makes the volume
        // server heartbeat both a regular replica and an EC shard set
        // for the same vid (seaweedfs/seaweedfs#9478). Running before
        // the cross-disk reconcile keeps that pass from later
        // re-loading shards we just cleaned up.
        self.prune_incomplete_ec_with_sibling_dat();

        // Physically mirror EC sidecars onto every shard-bearing disk
        // so each disk mounts self-contained. Must run before the
        // cross-disk reconciler so the orphan pass can prefer the
        // local idx_directory.
        self.mirror_ec_metadata_to_shard_disks();

        // Cross-disk fallback for orphan shards — ec.balance can land
        // shards on one disk while leaving the index on another. Still
        // needed after the mirror pass for volumes whose mirror failed
        // (read-only target, partial copy).
        self.reconcile_ec_shards_across_disks();

        self.fold_location_into_vid_stamp(self.locations.last().unwrap());

        Ok(())
    }

    /// Mirrors Go's `Store.SetVolumeLoadGuard`: installs the copy-claim set
    /// every location consults before scanning a volume from disk, so a
    /// reload cannot sweep or register files out from under an in-flight
    /// VolumeCopy.
    pub fn set_volume_load_guard(&mut self, claims: Arc<Mutex<HashSet<VolumeId>>>) {
        self.load_guard = Some(claims);
        for loc in &mut self.locations {
            loc.load_guard = self.load_guard.clone();
        }
    }

    /// Scan disk locations for new volume files and load them.
    /// Mirrors Go's `Store.LoadNewVolumes()`.
    pub fn load_new_volumes(&mut self) {
        for loc in &mut self.locations {
            if let Err(e) = loc.load_existing_volumes(self.needle_map_kind) {
                tracing::error!("load_new_volumes error in {}: {}", loc.directory, e);
            }
        }
        self.prune_incomplete_ec_with_sibling_dat();
        self.mirror_ec_metadata_to_shard_disks();
        self.reconcile_ec_shards_across_disks();
    }

    /// Forgets what the master was told, so the next heartbeat carries the
    /// whole list, read from the volumes: a status kept from before the
    /// connection misses the writes that landed while no master heard from
    /// this server, and a new leader checks the file ids of a server's first
    /// report against what other masters recorded. Called when a heartbeat
    /// stream starts. Returns the volumes, to wait for their status without
    /// the store. Mirrors Go's Store.ResetVolumeReporting.
    pub fn reset_volume_reporting(&self) -> Vec<Arc<Volume>> {
        self.volume_report.reset();
        let volumes: Vec<Arc<Volume>> = self
            .locations
            .iter()
            .flat_map(|loc| loc.iter_volumes().map(|(_, v)| v.clone()))
            .collect();
        for v in &volumes {
            v.forget_status();
        }
        volumes
    }

    // ---- Volume lookup ----

    /// Find which location contains a volume, returning a shared handle.
    /// Mirroring Go's findVolume: the lookup only borrows the volume map,
    /// so callers can run volume I/O after releasing the store guard.
    pub fn find_volume(
        &self,
        vid: VolumeId,
    ) -> Option<(usize, Arc<crate::storage::volume::Volume>)> {
        for (i, loc) in self.locations.iter().enumerate() {
            if let Some(v) = loc.find_volume(vid) {
                return Some((i, v));
            }
        }
        None
    }

    /// Check if a volume exists.
    pub fn has_volume(&self, vid: VolumeId) -> bool {
        self.find_volume(vid).is_some()
    }

    /// Move a volume's index into the configured `-dir.idx` directory, reloading
    /// the volume in place. A no-op when the location has no separate index
    /// directory. Mirrors Go's `Store::ConsolidateVolumeIndex`.
    pub fn consolidate_volume_index(&mut self, vid: VolumeId) -> Result<(), VolumeError> {
        for loc in self.locations.iter() {
            let idx_dir = loc.idx_directory.clone();
            let data_dir = loc.directory.clone();
            if let Some(v) = loc.find_volume(vid) {
                if idx_dir == data_dir {
                    return Ok(());
                }
                return v.relocate_index_to(&idx_dir);
            }
        }
        Err(VolumeError::Io(io::Error::new(
            io::ErrorKind::NotFound,
            format!("volume {} not found on disk", vid),
        )))
    }

    // ---- Volume lifecycle ----

    /// Find the location with the fewest writable volumes of `collection`, so
    /// they do not share one disk's write bandwidth, then the most free slots
    /// (load-balance) of the given disk type. Matches Go's FindFreeLocation:
    /// accounts for EC shards when computing free slots. A disk where a volume
    /// is still being created comes after the others: it may hang. A stalled disk
    /// is the last choice.
    fn find_free_location(
        &self,
        disk_type: &DiskType,
        collection: &str,
        preallocate: u64,
    ) -> Option<usize> {
        use crate::storage::erasure_coding::ec_shard::DATA_SHARDS_COUNT;

        let volume_size_limit = self.volume_size_limit.load(Ordering::Relaxed);
        let mut best: Option<(usize, (bool, usize, usize), i64)> = None; // (index, load, effective_free)
        for (i, loc) in self.locations.iter().enumerate() {
            if &loc.disk_type != disk_type {
                continue;
            }
            // Go treats MaxVolumeCount == 0 as unlimited (hasFreeDiskLocation)
            let max = loc.max_volume_count.load(Ordering::Relaxed) as i64;
            let effective_free = if max == 0 {
                i64::MAX // unlimited
            } else {
                // Go formula: currentFreeCount = (MaxVolumeCount - VolumesLen()) * DataShardsCount - EcShardCount()
                //             currentFreeCount /= DataShardsCount
                let free_count = (max - loc.slots_taken() as i64) * DATA_SHARDS_COUNT as i64
                    - loc.ec_shard_count() as i64;
                free_count / DATA_SHARDS_COUNT as i64
            };
            if effective_free <= 0 {
                continue;
            }
            if loc.is_disk_space_low.load(Ordering::Relaxed) || loc.read_only_mount {
                continue;
            }
            if !has_room_for_new_volume(
                loc,
                preallocate,
                self.preallocate_supported,
                self.disk_stats_of,
            ) {
                continue;
            }
            let load = (
                loc.write_stalled.load(Ordering::Relaxed),
                loc.volumes_in_creation(),
                loc.writable_collection_volumes_len(collection, volume_size_limit),
            );
            if best.is_none_or(|(_, min_load, max_free)| {
                load < min_load || (load == min_load && effective_free > max_free)
            }) {
                best = Some((i, load, effective_free));
            }
        }
        best.map(|(i, _, _)| i)
    }

    /// Find a free location matching a predicate.
    /// Matches Go's Store.FindFreeLocation: picks the matching location with the
    /// most remaining volume capacity, while skipping low-disk locations.
    /// `replace_vid` names a volume about to be replaced: the slot it holds on
    /// a location counts as free there.
    pub fn find_free_location_predicate<F>(
        &self,
        pred: F,
        replace_vid: Option<VolumeId>,
    ) -> Option<usize>
    where
        F: Fn(&DiskLocation) -> bool,
    {
        use crate::storage::erasure_coding::ec_shard::DATA_SHARDS_COUNT;

        let mut best: Option<(usize, i64)> = None;
        for (i, loc) in self.locations.iter().enumerate() {
            if !pred(loc) || loc.is_disk_space_low.load(Ordering::Relaxed) || loc.read_only_mount {
                continue;
            }

            let max = loc.max_volume_count.load(Ordering::Relaxed) as i64;
            let effective_free = if max == 0 {
                i64::MAX
            } else {
                let mut free_slots = max - loc.slots_taken() as i64;
                if replace_vid.is_some_and(|vid| loc.find_volume(vid).is_some()) {
                    free_slots += 1;
                }
                let free_count =
                    free_slots * DATA_SHARDS_COUNT as i64 - loc.ec_shard_count() as i64;
                free_count / DATA_SHARDS_COUNT as i64
            };
            if effective_free <= 0 {
                continue;
            }

            if best.is_none() || effective_free > best.unwrap().1 {
                best = Some((i, effective_free));
            }
        }
        best.map(|(i, _)| i)
    }

    /// Mirrors Go's Store.ReserveFreeLocation: a copy's pick and its .dat
    /// reservation are separate steps, so verify live space under the store
    /// lock and charge need against the location's pending reservations, or
    /// a second copy can spend the same headroom before the first lands.
    pub fn reserve_free_location<F>(
        &self,
        need: u64,
        pred: F,
        replace_vid: Option<VolumeId>,
    ) -> Option<usize>
    where
        F: Fn(&DiskLocation) -> bool,
    {
        let loc_idx = self.find_free_location_predicate(
            |loc| {
                if loc.available_space.load(Ordering::Relaxed) <= need || !pred(loc) {
                    return false;
                }
                let (all, free) = (self.disk_stats_of)(&loc.directory);
                !loc.min_free_space.is_low(free, all)
                    && loc.min_free_space.available_space(free, all)
                        > loc.reserved_space.load(Ordering::Relaxed) + need
            },
            replace_vid,
        )?;
        self.reserve_space(loc_idx, need);
        Some(loc_idx)
    }

    fn reserve_space(&self, loc_idx: usize, need: u64) {
        let loc = &self.locations[loc_idx];
        let (all, free) = (self.disk_stats_of)(&loc.directory);
        loc.reserved_space.fetch_add(need, Ordering::Relaxed);
        loc.available_space.store(
            loc.min_free_space
                .available_space(free, all)
                .saturating_sub(loc.reserved_space.load(Ordering::Relaxed)),
            Ordering::Relaxed,
        );
    }

    /// Mirrors Go's Store.ReserveReplacedLocation: reserves `need` on the
    /// location where a remote-backed copy can replace the replica of `vid`
    /// although reserve_free_location refuses the disk as low on space. One
    /// .idx takes the place of another and a local .dat goes away, so the
    /// index disk only has to hold `need` bytes until the swap, and the data
    /// disk the .vif and the .note. The caller holds the store write lock, so
    /// check and charge are one step.
    pub fn reserve_replaced_location(
        &self,
        vid: VolumeId,
        disk_type: &DiskType,
        need: u64,
    ) -> Option<usize> {
        let loc_idx = self.locations.iter().position(|loc| {
            loc.disk_type == *disk_type
                && !loc.read_only_mount
                && loc.find_volume(vid).is_some()
                && (self.disk_stats_of)(&loc.directory).1 > VOLUME_CREATE_VIF_BYTES
                && (self.disk_stats_of)(&loc.idx_directory).1
                    > loc.reserved_space.load(Ordering::Relaxed) + need
        })?;
        self.reserve_space(loc_idx, need);
        Some(loc_idx)
    }

    /// Mirrors Go's Store.ReleaseFreeLocation: returns space
    /// reserve_free_location charged when the copy it paid for does not
    /// land. Removing the pending charge first keeps a probe that already
    /// rebased the cache from seeing the refund twice.
    pub fn release_free_location(&self, loc_idx: usize, need: u64) {
        if let Some(loc) = self.locations.get(loc_idx) {
            loc.reserved_space.fetch_sub(need, Ordering::Relaxed);
            loc.available_space.fetch_add(need, Ordering::Relaxed);
        }
    }

    /// Mirrors Go's Store.CommitFreeLocation: settles a reservation whose
    /// copy landed. The bytes are real on disk, so only the pending charge
    /// ends — the cache keeps the charge, which now matches the live usage
    /// the next probe will read.
    pub fn commit_free_location(&self, loc_idx: usize, need: u64) {
        if let Some(loc) = self.locations.get(loc_idx) {
            loc.reserved_space.fetch_sub(need, Ordering::Relaxed);
        }
    }

    /// Returns the index of the disk that should receive a new EC
    /// shard / index file for `(collection, vid)`. Selection order:
    ///
    /// 0. a disk that already owns one of `shard_ids` (in-memory claim),
    /// 1. a disk that already has the EC volume mounted (in-memory state),
    /// 2. a disk that owns the `.ecx` file on disk (volume not yet mounted),
    /// 3. any HDD with free space,
    /// 4. any disk with free space.
    ///
    /// Step 0 keeps the per-server invariant that a shard id is owned by
    /// at most one disk. Steps 1-4 only know the volume, and a multi-disk
    /// server legitimately mounts the same vid on several disks, so the
    /// free-count tie-break alone can send a re-copy of a shard the server
    /// already holds (a retried `ec.balance` / `ec.rebuild` move) to a
    /// sibling disk. Both disks then claim the same (vid, shard) and
    /// report it to the master from two disk ids, and which claimant
    /// serves reads or survives a later unmount/delete of the shard id
    /// becomes an accident of location order. Overwriting in place is what
    /// the caller meant, so an owning disk wins ahead of the space filters
    /// too — a re-copy needs no new shard slot, and a genuinely full disk
    /// fails the write rather than silently splitting the claim.
    ///
    /// Step 2 is the missing primitive that pinned subsequent shards to
    /// the first-shard disk during `ec.rebuild`: rebuild only sets
    /// `CopyEcxFile=true` on the first shard, then relies on auto-select
    /// to land later shards on the same disk. Without an on-disk check,
    /// `has_ec_volume` returns false (no mount yet) and the fallback
    /// picks "any HDD with free space" — which can split shards from
    /// their index files across disks of the same node and lose them at
    /// startup. See seaweedfs/seaweedfs#9212.
    ///
    /// A non-empty `required_disk_type` limits every step to disks of that
    /// type, so a copy meant for one medium never lands beside the volume's
    /// copy on another.
    ///
    /// `data_shard_count` is taken as a parameter rather than read from
    /// `DATA_SHARDS_COUNT` so custom-ratio builds can swap the default
    /// without touching this helper.
    ///
    /// Single pass over `self.locations` with tier scoring; the
    /// highest-tier disk wins, ties broken by free shard-slot count.
    /// Mirrors `Store.FindEcShardTargetLocation` in
    /// `weed/storage/store_ec.go`.
    pub fn find_ec_shard_target_location(
        &self,
        collection: &str,
        vid: VolumeId,
        data_shard_count: u32,
        required_disk_type: &str,
        shard_ids: &[ShardId],
    ) -> Option<usize> {
        const TIER_ANY_DISK: u8 = 1;
        const TIER_HDD: u8 = 2;
        const TIER_ECX_ON_DISK: u8 = 3;
        const TIER_MOUNTED: u8 = 4;
        const TIER_OWNS_SHARD: u8 = 5;

        let required =
            (!required_disk_type.is_empty()).then(|| DiskType::from_string(required_disk_type));
        // (index, tier, owned shard count, free shard slots)
        let mut best: Option<(usize, u8, usize, i64)> = None;
        for (i, loc) in self.locations.iter().enumerate() {
            let owned = owned_ec_shard_count(loc, vid, shard_ids);
            if loc.read_only_mount || required.as_ref().is_some_and(|t| loc.disk_type != *t) {
                // An owner that cannot take the copy still owns the shard:
                // placing another copy on a sibling would register it on two disks.
                // A typed copy also yields to an unmounted file of the shard there,
                // which a later mount would pick ahead of the copy.
                if owned > 0
                    || (required.is_some()
                        && has_ec_shard_file_on_disk(loc, collection, vid, shard_ids))
                {
                    return None;
                }
                continue;
            }
            let free = ec_free_shard_count(loc, data_shard_count);
            if owned == 0 {
                if loc.is_disk_space_low.load(Ordering::Relaxed) {
                    continue;
                }
                if free <= 0 {
                    continue;
                }
            }
            let mut tier = TIER_ANY_DISK;
            if loc.disk_type == DiskType::HardDrive {
                tier = TIER_HDD;
            }
            if loc.has_ecx_file_on_disk(collection, vid) {
                tier = TIER_ECX_ON_DISK;
            }
            if loc.has_ec_volume(vid) {
                tier = TIER_MOUNTED;
            }
            if owned > 0 {
                tier = TIER_OWNS_SHARD;
            }
            let better = match best {
                None => true,
                // owned only separates disks inside TIER_OWNS_SHARD; it is 0
                // everywhere else, so this falls through to the free-count
                // tie-break for the other tiers.
                Some((_, b_tier, b_owned, b_free)) => {
                    tier > b_tier
                        || (tier == b_tier
                            && (owned > b_owned || (owned == b_owned && free > b_free)))
                }
            };
            if better {
                best = Some((i, tier, owned, free));
            }
        }
        best.map(|(i, _, _, _)| i)
    }

    /// Returns the distinct disk indexes that already own one of `shard_ids`
    /// for `vid`, in location order. More than one owner means the batch has
    /// no single correct destination — whichever disk receives it would
    /// duplicate a sibling disk's claim — so batch callers must split by
    /// owner (`volume_ec_shards_copy` refuses such a batch instead of
    /// guessing). Mirrors `Store.EcShardOwnerDisks` in
    /// `weed/storage/store_ec.go`.
    pub fn ec_shard_owner_disks(&self, vid: VolumeId, shard_ids: &[ShardId]) -> Vec<usize> {
        self.locations
            .iter()
            .enumerate()
            .filter(|(_, loc)| owned_ec_shard_count(loc, vid, shard_ids) > 0)
            .map(|(i, _)| i)
            .collect()
    }

    /// Look up the per-volume EC data-shard count, preferring a mounted EC
    /// volume's own config and then the `.vif` on whichever disk holds it.
    /// Falls back to the default when neither exists yet (e.g. before the
    /// first shard streams in during ec.rebuild), so
    /// `find_ec_shard_target_location`'s free-slot maths scores custom-ratio
    /// volumes against their real width instead of the build default.
    pub fn lookup_ec_data_shards(&self, collection: &str, vid: VolumeId) -> u32 {
        use crate::storage::erasure_coding::ec_shard::DATA_SHARDS_COUNT;

        for loc in &self.locations {
            if let Some(ec_vol) = loc.find_ec_volume(vid) {
                return ec_vol.data_shards;
            }
        }
        let Some(first) = self.locations.first() else {
            return DATA_SHARDS_COUNT as u32;
        };
        let other_dirs: Vec<String> = self.locations[1..]
            .iter()
            .flat_map(|loc| [loc.directory.clone(), loc.idx_directory.clone()])
            .filter(|d| !d.is_empty())
            .collect();
        read_ec_shard_config_across_dirs(
            &first.directory,
            &first.idx_directory,
            &other_dirs,
            collection,
            vid,
        )
        .map(|(data_shards, _, _)| data_shards)
        .unwrap_or(DATA_SHARDS_COUNT as u32)
    }

    /// Create a new volume, placing it on the location with the most free space.
    pub fn add_volume(
        &mut self,
        vid: VolumeId,
        disk_type: DiskType,
        spec: &VolumeSpec<'_>,
    ) -> Result<(), VolumeError> {
        self.stamp_allocated_vid(vid);
        let place = self.place_volume(vid, disk_type, spec)?;
        let volume = place.create(vid, spec)?;
        self.add_created_volume(place, vid, volume)
    }

    /// Picks the disk for a new volume. `VolumePlace::create` makes the files
    /// without the store, and `add_created_volume` takes the volume in: a disk
    /// that hangs would keep the lock on the store for as long. With `&mut self`
    /// two volumes cannot both take the last slot.
    pub fn place_volume(
        &mut self,
        vid: VolumeId,
        disk_type: DiskType,
        spec: &VolumeSpec<'_>,
    ) -> Result<VolumePlace, VolumeError> {
        if self.find_volume(vid).is_some() {
            return Err(VolumeError::AlreadyExists);
        }
        let loc_idx = self
            .find_free_location(&disk_type, spec.collection, spec.preallocate)
            .ok_or_else(|| {
                VolumeError::Io(io::Error::other(format!(
                    "no free location for disk type {:?}",
                    disk_type
                )))
            })?;
        Ok(self.locations[loc_idx].place_volume(self.needle_map_kind, spec.preallocate))
    }

    pub fn add_created_volume(
        &mut self,
        place: VolumePlace,
        vid: VolumeId,
        volume: Volume,
    ) -> Result<(), VolumeError> {
        if self.find_volume(vid).is_some() {
            return Err(VolumeError::AlreadyExists);
        }
        self.locations
            .iter_mut()
            .find(|loc| place.is_on(loc))
            .ok_or(VolumeError::NotFound)?
            .add_created_volume(vid, volume);
        Ok(())
    }

    /// Delete a volume from any location. When keep_remote_data is true the
    /// cloud-tier object backing the volume is left intact — used by moves
    /// where another server is taking over the same .vif.
    pub fn delete_volume(
        &mut self,
        vid: VolumeId,
        only_empty: bool,
        only_garbage: bool,
        keep_remote_data: bool,
    ) -> Result<(), VolumeError> {
        let mut deleted = false;
        for loc in &mut self.locations {
            if loc.find_volume(vid).is_some() {
                loc.delete_volume(vid, only_empty, only_garbage, keep_remote_data)?;
                deleted = true;
                break;
            }
        }
        // Also with a loaded copy deleted: another disk can have the source of
        // EC shards beside them.
        if !only_empty && !only_garbage {
            for loc in &self.locations {
                deleted |= loc.delete_source_of_ec_shards(vid)?;
            }
        }
        if deleted {
            Ok(())
        } else {
            Err(VolumeError::NotFound)
        }
    }

    /// Unload (unmount) a volume without deleting its files. Refused while
    /// compacting, since a remount could start a second copy into .cpd.
    pub fn unmount_volume(&mut self, vid: VolumeId) -> Result<bool, VolumeError> {
        if let Some((_, v)) = self.find_volume(vid)
            && v.is_compacting()
        {
            return Err(v.compacting_error());
        }
        for loc in &mut self.locations {
            if loc.unload_volume(vid).is_some() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Reports whether any local volume or EC shard is currently quarantined
    /// due to sustained storage-media EIO. Mirrors Go's Store.HasIoQuarantine.
    pub fn has_io_quarantine(&self) -> bool {
        for loc in &self.locations {
            for (_, vol) in loc.iter_volumes() {
                let (_, _, quarantined) = vol.get_io_error_state();
                if quarantined {
                    return true;
                }
            }
            for (_, ec_vol) in loc.ec_volumes() {
                let (_, _, quarantined) = ec_vol.get_io_error_state();
                if quarantined {
                    return true;
                }
            }
        }
        false
    }

    /// Mount a volume from its files on one disk: another may hold older ones.
    pub fn mount_volume(
        &mut self,
        vid: VolumeId,
        collection: &str,
        loc_idx: usize,
    ) -> Result<(), VolumeError> {
        if self.find_volume(vid).is_some() {
            return Err(VolumeError::AlreadyExists);
        }
        let loc = &mut self.locations[loc_idx];
        let base = crate::storage::volume::volume_file_name(&loc.directory, collection, vid);
        let dat_path = format!("{}.dat", base);
        let vif_path = format!("{}.vif", base);
        if std::path::Path::new(&dat_path).exists() || std::path::Path::new(&vif_path).exists() {
            // A persisting .note means the copy that produced these files
            // never completed; mounting it would expose a truncated volume.
            // Fail the mount so the caller (VolumeCopy) treats it as an error.
            let note_path = format!("{}.note", base);
            if std::path::Path::new(&note_path).exists() {
                return Err(VolumeError::Io(io::Error::other(format!(
                    "volume {} copy incomplete: .note still present",
                    vid
                ))));
            }
            let result = loc.create_volume(
                vid,
                self.needle_map_kind,
                &VolumeSpec {
                    collection,
                    ..Default::default()
                },
            );
            if result.is_ok() {
                self.stamp_allocated_vid(vid);
            }
            return result;
        }
        Err(VolumeError::Io(io::Error::new(
            io::ErrorKind::NotFound,
            format!("volume {} not found on disk", vid),
        )))
    }

    /// Mount a volume by id only (Go's MountVolume behavior).
    /// Scans all locations for a matching .dat file and loads with its collection prefix.
    /// When a collection hint is given, the expected <collection>_<vid>.vif/.idx
    /// path is probed directly before falling back to the directory scan.
    pub fn mount_volume_by_id(
        &mut self,
        vid: VolumeId,
        collection: Option<&str>,
    ) -> Result<(), VolumeError> {
        if self.find_volume(vid).is_some() {
            return Err(VolumeError::AlreadyExists);
        }
        // Remember the last non-NotFound error so a caller gets a useful
        // message when every candidate fails to open, instead of a generic
        // NotFound. A successful mount returns immediately.
        let mut last_err: Option<VolumeError> = None;
        if let Some(collection) = collection {
            // The hint is only an optimization: a collection carrying a path
            // separator could route file creation outside the storage
            // directory, so skip the shortcut and let the safe directory scan
            // resolve the volume instead. Rejecting the exact ".." name is
            // sufficient — a collection like "foo..bar" is a valid name and
            // stays inside the directory (the ".." is part of the filename, not
            // a parent reference, because volume_file_name joins with "_").
            let hint_safe = !collection.is_empty()
                && !collection.contains('/')
                && !collection.contains('\\')
                && collection != "..";
            if hint_safe {
                for loc in &mut self.locations {
                    let base =
                        crate::storage::volume::volume_file_name(&loc.directory, collection, vid);
                    // Confirm a collection-named sidecar exists before using the
                    // hint. A lone .vif/.idx (e.g. an EC sidecar whose .ecx is on
                    // a sibling disk) must NOT mount here: create_volume would
                    // write an empty .dat and register a phantom normal volume
                    // that shadows the real EC volume. Match the guard in
                    // load_existing_volumes: only mount when a real .dat is
                    // present, or the .vif points at a remote-tiered file.
                    let sidecar_present = [".vif", ".idx"].iter().any(|ext| {
                        std::fs::metadata(format!("{}{}", base, ext))
                            .map(|m| !m.is_dir())
                            .unwrap_or(false)
                    });
                    if !sidecar_present {
                        continue;
                    }
                    let dat_path = format!("{}.dat", base);
                    let dat_exists = std::fs::metadata(&dat_path)
                        .map(|m| !m.is_dir())
                        .unwrap_or(false);
                    let idx_base = crate::storage::volume::volume_file_name(
                        &loc.idx_directory,
                        collection,
                        vid,
                    );
                    let has_remote = crate::storage::disk_location::vif_references_remote_file(
                        &format!("{}.vif", base),
                    ) || crate::storage::disk_location::vif_references_remote_file(
                        &format!("{}.vif", idx_base),
                    );
                    if dat_exists || has_remote {
                        // A persisting .note means the copy that produced these
                        // files never completed; mounting it would expose a
                        // truncated volume. Skip this candidate and keep
                        // searching (matches load_existing_volumes).
                        let note_path = format!("{}.note", base);
                        if std::path::Path::new(&note_path).exists() {
                            continue;
                        }
                        // An open failure on one candidate must not block a
                        // valid volume on a later disk — remember the error and
                        // keep scanning (matches open_volumes / Go mountVolume).
                        match loc.create_volume(
                            vid,
                            self.needle_map_kind,
                            &VolumeSpec {
                                collection,
                                ..Default::default()
                            },
                        ) {
                            Ok(()) => {
                                self.stamp_allocated_vid(vid);
                                return Ok(());
                            }
                            Err(e) => {
                                last_err = Some(e);
                                continue;
                            }
                        }
                    }
                    // Lone sidecar: leave it for the directory scan below.
                }
            }
        }
        // Iterate every matching candidate, not just the first. A lone
        // sidecar on an earlier disk must not hide a real .dat on a later
        // disk (the split-disk EC layout the guard above protects against).
        for (loc_idx, base_path, collection) in self.find_volume_file_bases(vid) {
            // The scan matches any volume file (.dat/.vif/.idx). A lone .vif/.idx
            // sidecar (e.g. an EC sidecar whose .ecx is on a sibling disk) must
            // NOT mount here: create_volume would write an empty .dat and
            // register a phantom normal volume that shadows the real EC volume.
            // Match the guard in load_existing_volumes: only mount when a real
            // .dat is present, or the .vif points at a remote-tiered file.
            let dat_exists = std::fs::metadata(format!("{}.dat", base_path))
                .map(|m| !m.is_dir())
                .unwrap_or(false);
            let idx_base = crate::storage::volume::volume_file_name(
                &self.locations[loc_idx].idx_directory,
                &collection,
                vid,
            );
            let has_remote = crate::storage::disk_location::vif_references_remote_file(&format!(
                "{}.vif",
                base_path
            )) || crate::storage::disk_location::vif_references_remote_file(
                &format!("{}.vif", idx_base),
            );
            if dat_exists || has_remote {
                // A persisting .note means the copy that produced these files
                // never completed; mounting it would expose a truncated volume.
                // Skip this candidate and keep searching (matches
                // load_existing_volumes).
                let note_path = format!("{}.note", base_path);
                if std::path::Path::new(&note_path).exists() {
                    continue;
                }
                // An open failure on one candidate must not block a valid
                // volume on a later disk — remember the error and keep
                // scanning (matches open_volumes / Go mountVolume).
                let loc = &mut self.locations[loc_idx];
                match loc.create_volume(
                    vid,
                    self.needle_map_kind,
                    &VolumeSpec {
                        collection: &collection,
                        ..Default::default()
                    },
                ) {
                    Ok(()) => {
                        self.stamp_allocated_vid(vid);
                        return Ok(());
                    }
                    Err(e) => {
                        last_err = Some(e);
                        continue;
                    }
                }
            }
        }
        Err(last_err.unwrap_or_else(|| {
            VolumeError::Io(io::Error::new(
                io::ErrorKind::NotFound,
                format!("volume {} not found on disk", vid),
            ))
        }))
    }

    fn find_volume_file_base(&self, vid: VolumeId) -> Option<(usize, String, String)> {
        self.find_volume_file_bases(vid).into_iter().next()
    }

    /// Collect every location/collection whose directory holds a volume file
    /// (.dat/.vif/.idx) for `vid`, in scan order. Callers that need to skip
    /// lone sidecars (mount_volume_by_id) must see all candidates so a sidecar
    /// on an earlier disk does not hide a real .dat on a later one.
    fn find_volume_file_bases(&self, vid: VolumeId) -> Vec<(usize, String, String)> {
        let mut results = Vec::new();
        for (loc_idx, loc) in self.locations.iter().enumerate() {
            if let Ok(entries) = std::fs::read_dir(&loc.directory) {
                for entry in entries.flatten() {
                    let name = entry.file_name();
                    let name = name.to_string_lossy();
                    if let Some((collection, file_vid)) = parse_volume_filename(&name)
                        && file_vid == vid
                        && let Some(base) = strip_volume_suffix(&name)
                    {
                        let base_path = format!("{}/{}", loc.directory, base);
                        results.push((loc_idx, base_path, collection));
                    }
                }
            }
        }
        results
    }

    /// Configure a volume's replica placement on disk.
    /// The volume must already be unmounted. Rewrites the .vif and the .dat
    /// superblock so both carry the new placement.
    pub fn configure_volume(&self, vid: VolumeId, rp: ReplicaPlacement) -> Result<(), VolumeError> {
        let (_, base_path, _) = self.find_volume_file_base(vid).ok_or_else(|| {
            VolumeError::Io(io::Error::new(
                io::ErrorKind::NotFound,
                format!("volume {} not found on disk", vid),
            ))
        })?;
        let vif_path = format!("{}.vif", base_path);
        let mut vif = load_vif_volume_info(&vif_path)?;
        vif.replication = rp.to_string();
        save_vif_volume_info(&vif_path, &vif)?;
        update_dat_replica_placement(&format!("{}.dat", base_path), vid, rp)
    }

    // ---- Read / Write / Delete ----

    /// Read a needle from a volume.
    pub fn read_volume_needle(&self, vid: VolumeId, n: &mut Needle) -> Result<i32, VolumeError> {
        let (_, vol) = self.find_volume(vid).ok_or(VolumeError::NotFound)?;
        vol.read_needle(n)
    }

    /// Read a needle from a volume using the given read option.
    ///
    /// On return, `read_option.is_meta_only` tells the caller whether the
    /// payload was skipped.
    pub fn read_volume_needle_with_option(
        &self,
        vid: VolumeId,
        n: &mut Needle,
        read_option: &mut ReadOption,
    ) -> Result<i32, VolumeError> {
        let (_, vol) = self.find_volume(vid).ok_or(VolumeError::NotFound)?;
        vol.read_needle_with_option(n, read_option)
    }

    /// Read a needle from a volume, optionally reading deleted needles.
    pub fn read_volume_needle_opt(
        &self,
        vid: VolumeId,
        n: &mut Needle,
        read_deleted: bool,
    ) -> Result<i32, VolumeError> {
        let (_, vol) = self.find_volume(vid).ok_or(VolumeError::NotFound)?;
        vol.read_needle_opt(n, read_deleted)
    }

    /// Resolve a needle read with the store guard held only for the lookup:
    /// the plan can wait on a vacuum commit's data-file lease, and waiting
    /// under the guard would park store writers, and every reader queued
    /// behind them, on that commit. A handle closed while the plan waited is
    /// looked up again, a bounded number of times.
    pub(crate) fn needle_read_plan(
        store: &std::sync::RwLock<Store>,
        vid: VolumeId,
        id: NeedleId,
        read_deleted: bool,
    ) -> Result<crate::storage::volume::NeedleReadPlan, VolumeError> {
        let find = || {
            let store = store.read().unwrap();
            store
                .find_volume(vid)
                .map(|(_, vol)| vol)
                .ok_or(VolumeError::NotFound)
        };
        Self::plan_on_open_handle(find, id, read_deleted)
    }

    fn plan_on_open_handle(
        mut find: impl FnMut() -> Result<Arc<Volume>, VolumeError>,
        id: NeedleId,
        read_deleted: bool,
    ) -> Result<crate::storage::volume::NeedleReadPlan, VolumeError> {
        let mut vol = find()?;
        for _ in 0..3 {
            match vol.needle_read_plan(id, read_deleted) {
                Err(_) if vol.is_closed() => vol = find()?,
                plan => return plan,
            }
        }
        vol.needle_read_plan(id, read_deleted)
    }

    /// Write a needle to a volume. With `fsync` the volume flushes its .dat
    /// before returning, so the caller can ack a durable write.
    pub fn write_volume_needle(
        &self,
        vid: VolumeId,
        n: &mut Needle,
        fsync: bool,
    ) -> Result<(u64, Size, bool), VolumeError> {
        self.writable_volume(vid)?.write_needle(n, true, fsync)
    }

    /// Write a batch of needles to one volume, sharing the syncs of its
    /// durable writes. See `Volume::write_needles_grouped`.
    pub fn write_volume_needles(
        &self,
        vid: VolumeId,
        writes: &mut [(Needle, bool)],
    ) -> Vec<Result<(u64, Size, bool), VolumeError>> {
        match self.writable_volume(vid) {
            Ok(vol) => vol.write_needles_grouped(writes),
            // The lookup fails only with NotFound or the disk-space ReadOnly.
            Err(e) => writes
                .iter()
                .map(|_| match e {
                    VolumeError::ReadOnly(vid) => Err(VolumeError::ReadOnly(vid)),
                    _ => Err(VolumeError::NotFound),
                })
                .collect(),
        }
    }

    /// Resolve a mounted volume handle for writing, checking disk space like
    /// Go's writableVolume. The returned Arc stays valid for I/O after the
    /// store guard is released; if the volume is unmounted meanwhile the I/O
    /// fails on the volume's closed state, not on a stale pointer.
    pub(crate) fn writable_volume(&self, vid: VolumeId) -> Result<Arc<Volume>, VolumeError> {
        // Check disk space on the location containing this volume.
        let loc_idx = self
            .find_volume(vid)
            .map(|(i, _)| i)
            .ok_or(VolumeError::NotFound)?;
        if self.locations[loc_idx]
            .is_disk_space_low
            .load(Ordering::Relaxed)
        {
            return Err(VolumeError::ReadOnly(vid));
        }

        let (_, vol) = self.find_volume(vid).ok_or(VolumeError::NotFound)?;
        Ok(vol)
    }

    /// Delete a needle from a volume.
    pub fn delete_volume_needle(
        &self,
        vid: VolumeId,
        n: &mut Needle,
        fsync: bool,
    ) -> Result<Size, VolumeError> {
        // Match Go's DeleteVolumeNeedle: check noWriteOrDelete before proceeding.
        let (_, vol) = self.find_volume(vid).ok_or(VolumeError::NotFound)?;
        if vol.is_no_write_or_delete() {
            return Err(VolumeError::ReadOnly(vid));
        }
        vol.delete_needle(n, fsync)
    }

    // ---- Collection operations ----

    /// Delete all volumes in a collection.
    pub fn delete_collection(&mut self, collection: &str) -> Result<(), VolumeError> {
        // A disk that cannot remove its volumes must not stop the others.
        let mut first_error = None;
        for loc in &mut self.locations {
            if let Err(e) = loc.delete_collection(collection) {
                first_error.get_or_insert(e);
            }
        }
        if let Some(e) = first_error {
            return Err(e);
        }
        crate::metrics::delete_collection_metrics(collection);
        Ok(())
    }

    // ---- Metrics ----

    /// Total volume count across all locations.
    pub fn total_volume_count(&self) -> usize {
        self.locations.iter().map(|loc| loc.volumes_len()).sum()
    }

    pub fn set_preallocate(&self, preallocate: bool) {
        self.preallocate.store(preallocate, Ordering::Relaxed);
    }

    pub fn get_preallocate(&self) -> bool {
        self.preallocate.load(Ordering::Relaxed)
    }

    /// Total max volumes across all locations.
    pub fn max_volume_count(&self) -> i32 {
        self.locations
            .iter()
            .map(|loc| loc.max_volume_count.load(Ordering::Relaxed))
            .sum()
    }

    /// Every mounted EC shard, for `check_mounted_ec_shards`.
    pub fn ec_shard_disk_checks(
        &self,
    ) -> Vec<crate::storage::erasure_coding::ec_shard::EcShardDiskCheck> {
        self.locations
            .iter()
            .flat_map(|loc| loc.ec_volumes())
            .flat_map(|(_, ecv)| ecv.shards.iter().flatten())
            .map(|shard| shard.disk_check())
            .collect()
    }

    /// Compares mounted EC shards with their files on disk, logs each
    /// mismatch and returns the counts per reason.
    pub fn check_mounted_ec_shards(
        shards: &[crate::storage::erasure_coding::ec_shard::EcShardDiskCheck],
    ) -> std::collections::HashMap<&'static str, usize> {
        use crate::storage::erasure_coding::ec_shard::{EC_SHARD_GHOST, EC_SHARD_STALE_SIZE};
        let mut counts =
            std::collections::HashMap::from([(EC_SHARD_GHOST, 0), (EC_SHARD_STALE_SIZE, 0)]);
        for shard in shards {
            if let Some(reason) = shard.disk_mismatch() {
                *counts.entry(reason).or_default() += 1;
                tracing::warn!(
                    volume_id = shard.volume_id.0,
                    shard_id = shard.shard_id,
                    dir = %shard.dir,
                    mounted_size = shard.mounted_size,
                    reason,
                    "mounted ec shard disagrees with its file on disk"
                );
            }
        }
        for (reason, n) in &counts {
            crate::metrics::EC_SHARD_DISK_MISMATCH_GAUGE
                .with_label_values(&[reason])
                .set(*n as f64);
        }
        counts
    }

    /// Total EC shard count across all locations.
    pub fn ec_shard_count(&self) -> usize {
        self.locations.iter().map(|loc| loc.ec_shard_count()).sum()
    }

    /// Recalculate max volume counts for locations with original_max_volume_count == 0.
    /// Returns true if any max changed (caller should re-send heartbeat).
    pub fn maybe_adjust_volume_max(&self) -> bool {
        let volume_size_limit = self.volume_size_limit.load(Ordering::Relaxed);
        if volume_size_limit == 0 {
            return false;
        }

        let mut has_changes = false;
        let mut new_max_total: i32 = 0;

        for loc in &self.locations {
            if loc.original_max_volume_count == 0 {
                let current = loc.max_volume_count.load(Ordering::Relaxed);
                let (all, free) = (self.disk_stats_of)(&loc.directory);

                let unused_space = loc.unused_space(volume_size_limit);
                // Free space under -volume.minFreeSpace is not available for new volumes.
                let unclaimed =
                    loc.min_free_space.available_space(free, all) as i64 - unused_space as i64;

                let vol_count = loc.volumes_len() as i32;
                let loc_ec_shards = loc.ec_shard_count();
                let ec_equivalent = loc_ec_shards
                    .div_ceil(crate::storage::erasure_coding::ec_shard::DATA_SHARDS_COUNT)
                    as i32;
                let mut max_count = vol_count + ec_equivalent;

                // One slot per full volume that fits in the unclaimed space.
                // A "- 1" here used to zero the count when the disk had room for
                // exactly one volume (free between 1x and 2x the limit), stranding
                // auto-sized disks at max_volume_count 0 with no writable volume.
                if unclaimed > 0 {
                    max_count += (unclaimed as u64 / volume_size_limit) as i32;
                }
                // An auto-sized disk with free space always hosts at least one volume.
                if max_count < 1 {
                    max_count = 1;
                }

                loc.max_volume_count.store(max_count, Ordering::Relaxed);
                new_max_total += max_count;
                has_changes = has_changes || current != max_count;
            } else {
                new_max_total += loc.original_max_volume_count;
            }
        }

        crate::metrics::MAX_VOLUMES.set(new_max_total as i64);
        has_changes
    }

    /// Free volume slots across all locations.
    pub fn free_volume_count(&self) -> i32 {
        self.locations
            .iter()
            .map(|loc| loc.free_volume_count())
            .sum()
    }

    /// All volume IDs across all locations.
    pub fn all_volume_ids(&self) -> Vec<VolumeId> {
        let mut ids: Vec<VolumeId> = self
            .locations
            .iter()
            .flat_map(|loc| loc.volume_ids())
            .collect();
        ids.sort();
        ids.dedup();
        ids
    }

    // ---- EC volume operations ----

    /// Mount EC shards for a volume (batch).
    pub fn mount_ec_shards(
        &mut self,
        vid: VolumeId,
        collection: &str,
        shard_ids: &[ShardId],
    ) -> Result<(), VolumeError> {
        self.stamp_allocated_vid(vid);
        // Find the location where the EC files live
        let loc_idx = self.find_ec_location(vid, collection).ok_or_else(|| {
            VolumeError::Io(io::Error::new(
                io::ErrorKind::NotFound,
                format!("ec volume {} shards not found on disk", vid),
            ))
        })?;

        self.locations[loc_idx].mount_ec_shards(vid, collection, shard_ids, "")
    }

    /// Mount a single EC shard, searching all locations for the shard file.
    /// Matches Go's Store.MountEcShards which mounts one shard at a time.
    /// `source_disk_type` is the source volume's disk type from the
    /// `VolumeEcShardsMount` RPC (#9423); pass `""` for non-RPC paths.
    /// Returns the index of the disk the shard mounted on.
    pub fn mount_ec_shard(
        &mut self,
        vid: VolumeId,
        collection: &str,
        shard_id: ShardId,
        source_disk_type: &str,
    ) -> Result<usize, VolumeError> {
        self.stamp_allocated_vid(vid);
        // The .ecx may live on a different disk than the shard being mounted
        // (ec.balance / ec.rebuild can spread shards across sibling disks), so
        // look up its owner once and point EcVolume::new at the directory that
        // really has it — Go's MountEcShards does the same. Without an index
        // anywhere the mount fails instead of advertising an unreadable shard.
        let ecx_idx_dir = self.find_ecx_idx_dir_for_volume(collection, vid);
        // Keep going past a disk that cannot mount the shard: an interrupted
        // move can leave an unusable copy on one disk and a good one on the
        // next. Like Go, a NotFound just means "not this disk"; anything else
        // is collected so an all-disks-fail error names every disk tried.
        let mut failures: Vec<(String, VolumeError)> = Vec::new();
        for (disk, loc) in self.locations.iter_mut().enumerate() {
            // Check if the shard file exists on this location
            let shard = EcVolumeShard::new(&loc.directory, collection, vid, shard_id);
            if !std::path::Path::new(&shard.file_name()).exists() {
                continue;
            }
            // If this disk owns the .ecx its own idx dir is the right answer;
            // only a disk without a usable .ecx is pointed at the owner's.
            let idx_dir = match &ecx_idx_dir {
                Some(owner_dir)
                    if loc.idx_directory != *owner_dir
                        && loc.directory != *owner_dir
                        && !loc.has_ecx_file_on_disk(collection, vid) =>
                {
                    owner_dir.clone()
                }
                _ => loc.idx_directory.clone(),
            };
            match loc.mount_ec_shards_with_idx_dir(
                vid,
                collection,
                &[shard_id],
                &idx_dir,
                source_disk_type,
            ) {
                Ok(()) => return Ok(disk),
                Err(VolumeError::Io(e)) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => failures.push((loc.directory.clone(), e)),
            }
        }
        if failures.is_empty() {
            let what = if ecx_idx_dir.is_none() {
                ": no .ecx index found on any local disk"
            } else {
                " not found on disk"
            };
            return Err(VolumeError::Io(io::Error::new(
                io::ErrorKind::NotFound,
                format!("MountEcShards {}.{}{}", vid, shard_id, what),
            )));
        }
        let tried = failures
            .iter()
            .map(|(dir, e)| format!("{}: {}", dir, e))
            .collect::<Vec<_>>()
            .join("; ");
        Err(VolumeError::Io(io::Error::other(format!(
            "MountEcShards {}.{} load failures: {}",
            vid, shard_id, tried
        ))))
    }

    /// The directory holding a usable `.ecx` for (collection, vid) on any local
    /// disk, index directory before data directory. A 0-byte `.ecx` is a stub
    /// from a failed copy and counts as absent, so the scan continues to a
    /// sibling disk. Mirrors Go's `Store.findEcxIdxDirForVolume`.
    fn find_ecx_idx_dir_for_volume(&self, collection: &str, vid: VolumeId) -> Option<String> {
        let mut seen = std::collections::HashSet::new();
        for loc in &self.locations {
            for scan in [&loc.idx_directory, &loc.directory] {
                // A shared -dir.idx is only stat'd once per call.
                if scan.is_empty() || !seen.insert(scan.clone()) {
                    continue;
                }
                let base = crate::storage::volume::volume_file_name(scan, collection, vid);
                if is_usable_ecx_file(&format!("{}.ecx", base)) {
                    return Some(scan.clone());
                }
            }
        }
        None
    }

    /// Unmount EC shards for a volume (batch).
    ///
    /// Iterates every location that has an EcVolume for `vid` and
    /// asks it to unmount whatever subset of `shard_ids` it actually
    /// has — required for cross-disk reconciled volumes where the
    /// requested shards may legitimately live on different disks of
    /// the same store (#9252). DiskLocation::unmount_ec_shards
    /// already skips shards that aren't mounted, so this is safe to
    /// fan out blindly.
    pub fn unmount_ec_shards(&mut self, vid: VolumeId, shard_ids: &[ShardId]) {
        for loc in &mut self.locations {
            if loc.has_ec_volume(vid) {
                loc.unmount_ec_shards(vid, shard_ids);
            }
        }
    }

    /// Unmount a single EC shard, searching all locations.
    /// Matches Go's Store.UnmountEcShards which unmounts one shard at a time.
    pub fn unmount_ec_shard(
        &mut self,
        vid: VolumeId,
        shard_id: ShardId,
        req_encode_ts_ns: i64,
    ) -> Result<(), VolumeError> {
        // Walk all locations rather than stopping at the first with the
        // vid — split-disk reconciled volumes can have the same vid on
        // multiple disks, with the target shard on any of them.
        for disk_id in 0..self.locations.len() {
            let ec_vol = self.locations[disk_id].find_ec_volume(vid);
            let has_shard = ec_vol.is_some_and(|ec_vol| ec_vol.has_shard(shard_id));
            if !has_shard {
                continue;
            }
            // Generation fence: when the caller carries a generation (stale-worker
            // cleanup), only unmount a strictly-older generation; preserve a disk
            // whose generation is same-or-newer, 0, or unknown, so a stale run cannot
            // unmount a newer run's live shards. req 0 (legacy/shell) unmounts all.
            let disk_gen = ec_vol.map_or(0, |v| v.encode_ts_ns);
            if req_encode_ts_ns > 0 && !(disk_gen > 0 && disk_gen < req_encode_ts_ns) {
                tracing::info!(
                    volume_id = vid.0,
                    shard_id,
                    disk_id,
                    disk_gen,
                    req = req_encode_ts_ns,
                    "UnmountEcShards skipped: generation not older than request"
                );
                continue;
            }
            tracing::info!(volume_id = vid.0, shard_id, disk_id, "UnmountEcShards");
            self.locations[disk_id].unmount_ec_shards(vid, &[shard_id]);
        }
        // Go returns nil if shard not found (no error)
        Ok(())
    }

    /// Find an EC volume across all locations.
    pub fn find_ec_volume(&self, vid: VolumeId) -> Option<&EcVolume> {
        for loc in &self.locations {
            if let Some(ecv) = loc.find_ec_volume(vid) {
                return Some(ecv);
            }
        }
        None
    }

    /// Takes the journal lock of every runtime of `vid`, in disk order, so no
    /// delete append is in flight while the caller reads the journals.
    pub(crate) fn lock_ec_journals(
        &self,
        vid: VolumeId,
    ) -> Vec<std::sync::MutexGuard<'_, crate::storage::erasure_coding::ec_volume::EcJournal>> {
        self.locations
            .iter()
            .filter_map(|loc| loc.find_ec_volume(vid))
            .map(|ecv| ecv.journal())
            .collect()
    }

    /// Find an EC volume across all locations (mutable).
    /// Every per-disk `EcVolume` this store maps for `vid`. A vid can mount on
    /// N disks as N distinct runtimes, and the first-match `find_ec_volume_mut`
    /// hides the siblings — so anything that has to reach the whole volume,
    /// rather than any one runtime of it, iterates this instead.
    /// Every directory on this server that could hold an EC volume's metadata —
    /// each disk's data and index directory. Startup mirroring gives each
    /// shard-bearing disk its own .ecx/.ecj/.vif, but the checksum sidecar is
    /// not mirrored and a repair delivers exactly one copy, so a runtime looking
    /// only at its own two directories cannot see it. Handing this list to the
    /// sidecar resolution keeps one authoritative copy reachable from every
    /// runtime rather than duplicating a file that is rewritten as shards are
    /// repaired and generations published.
    pub fn ec_metadata_dirs(&self) -> Vec<String> {
        let mut dirs: Vec<String> = Vec::with_capacity(self.locations.len() * 2);
        for loc in &self.locations {
            for dir in [&loc.directory, &loc.idx_directory] {
                if !dir.is_empty() && !dirs.iter().any(|d| d == dir) {
                    dirs.push(dir.clone());
                }
            }
        }
        dirs
    }

    /// Every per-disk `EcVolume` this store maps for `vid`, in location order.
    /// Immutable twin of [`Self::find_all_ec_volumes_mut`].
    ///
    /// Reconciliation can mount one vid as N runtimes holding disjoint shard
    /// subsets, and the first-match `find_ec_volume` hides the siblings. Anything
    /// that has to reach the whole volume, rather than any one runtime of it,
    /// uses this.
    pub fn find_all_ec_volumes(&self, vid: VolumeId) -> Vec<&EcVolume> {
        self.locations
            .iter()
            .filter_map(|loc| loc.find_ec_volume(vid))
            .collect()
    }

    pub fn find_all_ec_volumes_mut(&mut self, vid: VolumeId) -> Vec<&mut EcVolume> {
        self.locations
            .iter_mut()
            .filter_map(|loc| loc.find_ec_volume_mut(vid))
            .collect()
    }

    pub fn find_ec_volume_mut(&mut self, vid: VolumeId) -> Option<&mut EcVolume> {
        for loc in &mut self.locations {
            if let Some(ecv) = loc.find_ec_volume_mut(vid) {
                return Some(ecv);
            }
        }
        None
    }

    /// Check if any location has an EC volume.
    pub fn has_ec_volume(&self, vid: VolumeId) -> bool {
        self.locations.iter().any(|loc| loc.has_ec_volume(vid))
    }

    /// Returns every disk_id on this store that has an EcVolume entry
    /// for `vid`. Useful for diagnostic logging when a single
    /// `has_ec_volume` hit hides which disk is actually holding the
    /// mount (e.g., the ReceiveFile mounted-volume guard).
    /// Mirrors Go's `Store.FindEcVolumeDiskIds`.
    pub fn find_ec_volume_disk_ids(&self, vid: VolumeId) -> Vec<u32> {
        let mut ids = Vec::new();
        for (idx, loc) in self.locations.iter().enumerate() {
            if loc.has_ec_volume(vid) {
                ids.push(idx as u32);
            }
        }
        ids
    }

    /// Returns the index of the disk location that has `(vid, shard_id)`
    /// mounted, if any. Mirrors Go's `Store.findEcShard` and is the
    /// right primitive for read/unmount/delete operations on a single
    /// shard, since reconciliation can mount the same `vid` on multiple
    /// disks (each holding a disjoint subset of the shards). Without
    /// this, callers using `find_ec_volume(vid)` would only see the
    /// first disk and miss shards that live on a sibling.
    pub fn find_ec_shard_location(&self, vid: VolumeId, shard_id: ShardId) -> Option<usize> {
        for (i, loc) in self.locations.iter().enumerate() {
            if let Some(ecv) = loc.find_ec_volume(vid)
                && ecv.has_shard(shard_id)
            {
                return Some(i);
            }
        }
        None
    }

    /// Like [`Self::find_ec_shard_location`] but returns the EcVolume
    /// reference directly. Borrows the store immutably for the
    /// EcVolume's lifetime.
    pub fn find_ec_volume_with_shard(&self, vid: VolumeId, shard_id: ShardId) -> Option<&EcVolume> {
        for loc in &self.locations {
            if let Some(ecv) = loc.find_ec_volume(vid)
                && ecv.has_shard(shard_id)
            {
                return Some(ecv);
            }
        }
        None
    }

    /// Aggregate the data dir of each mounted shard for `vid` across
    /// all locations. Returns the EcVolume to use for metadata
    /// (`.ecx`, `dir_idx`, etc — any per-disk EcVolume for this vid
    /// will do, since they all open the same `.ecx`) and a vector of
    /// per-shard data dirs (`None` when the shard isn't mounted on
    /// any disk).
    ///
    /// Mirrors Go's `Store.CollectEcShards` in
    /// `weed/storage/store_ec.go`. The decoder needs per-shard paths
    /// to support cross-disk reconciled volumes whose shards are
    /// split across data dirs.
    pub fn collect_ec_shard_dirs(
        &self,
        vid: VolumeId,
        max_shard_count: usize,
    ) -> Option<(&EcVolume, Vec<Option<String>>)> {
        let mut found_vol: Option<&EcVolume> = None;
        let mut dirs: Vec<Option<String>> = vec![None; max_shard_count];
        for loc in &self.locations {
            if let Some(ecv) = loc.find_ec_volume(vid) {
                if found_vol.is_none() {
                    found_vol = Some(ecv);
                }
                for (shard_id, dir) in dirs.iter_mut().enumerate() {
                    let Ok(sid) = ShardId::try_from(shard_id) else {
                        continue;
                    };
                    if dir.is_none() && ecv.has_shard(sid) {
                        *dir = Some(loc.directory.clone());
                    }
                }
            }
        }
        found_vol.map(|v| (v, dirs))
    }

    /// The EcVolume of `vid` whose layout the shards on this server are read
    /// with, and the encode-time dat size; see `prefer_recorded_layout`.
    /// Mirrors Go's `Store.EcLayoutVolume`.
    pub fn ec_layout_volume(&self, vid: VolumeId) -> Result<Option<(&EcVolume, i64)>, String> {
        let evs: Vec<&EcVolume> = self
            .locations
            .iter()
            .filter_map(|loc| loc.find_ec_volume(vid))
            .collect();
        crate::storage::erasure_coding::ec_volume::prefer_recorded_layout(&evs)
    }

    #[cfg(test)]
    pub fn delete_expired_ec_volumes(
        &mut self,
    ) -> (
        Vec<master_pb::VolumeEcShardInformationMessage>,
        Vec<master_pb::VolumeEcShardInformationMessage>,
    ) {
        let (mut ec_shards, expired, quarantined) = self.find_expired_ec_volumes();
        let (mut deleted, still_held) = self.remove_expired_ec_volumes(expired);
        ec_shards.extend(still_held);
        deleted.extend(quarantined);
        (ec_shards, deleted)
    }

    /// The read half of `delete_expired_ec_volumes`: the shards to report, the
    /// expired EC volumes, by disk index, for `remove_expired_ec_volumes`, and
    /// the shards of volumes this pass quarantined, which go out as deleted
    /// once so the master drops them before the next full EC heartbeat.
    pub fn find_expired_ec_volumes(
        &self,
    ) -> (
        Vec<master_pb::VolumeEcShardInformationMessage>,
        Vec<(usize, VolumeId)>,
        Vec<master_pb::VolumeEcShardInformationMessage>,
    ) {
        let mut ec_shards = Vec::new();
        let mut expired = Vec::new();
        let mut quarantined_now = Vec::new();

        for (disk_id, loc) in self.locations.iter().enumerate() {
            for (vid, ec_vol) in loc.ec_volumes() {
                if ec_vol.is_time_to_destroy() {
                    expired.push((disk_id, *vid));
                } else if ec_vol.should_quarantine() {
                    let (_, io_count, quarantined) = ec_vol.get_io_error_state();
                    if !quarantined {
                        ec_vol.mark_io_quarantined();
                        tracing::warn!(
                            volume_id = vid.0,
                            io_count,
                            "ec volume quarantined after consecutive IO errors"
                        );
                        quarantined_now
                            .extend(ec_vol.to_volume_ec_shard_information_messages(disk_id as u32));
                    }
                } else {
                    ec_shards
                        .extend(ec_vol.to_volume_ec_shard_information_messages(disk_id as u32));
                }
            }
        }

        (ec_shards, expired, quarantined_now)
    }

    /// The write half of `delete_expired_ec_volumes`: destroys each volume that
    /// is still there and still expired, returning the shards deleted and the
    /// shards of any that no longer qualify.
    pub fn remove_expired_ec_volumes(
        &mut self,
        expired: Vec<(usize, VolumeId)>,
    ) -> (
        Vec<master_pb::VolumeEcShardInformationMessage>,
        Vec<master_pb::VolumeEcShardInformationMessage>,
    ) {
        let mut deleted = Vec::new();
        let mut still_held = Vec::new();
        for (disk_id, vid) in expired {
            let Some(loc) = self.locations.get_mut(disk_id) else {
                continue;
            };
            let Some(ec_vol) = loc.find_ec_volume(vid) else {
                continue;
            };
            let messages = ec_vol.to_volume_ec_shard_information_messages(disk_id as u32);
            if !ec_vol.is_time_to_destroy() {
                still_held.extend(messages);
                continue;
            }
            if let Some(mut ec_vol) = loc.remove_ec_volume(vid) {
                for _ in 0..ec_vol.shard_count() {
                    crate::metrics::VOLUME_GAUGE
                        .with_label_values(&[&ec_vol.collection, "ec_shards"])
                        .dec();
                }
                ec_vol.destroy();
                deleted.extend(messages);
            }
        }
        (deleted, still_held)
    }

    /// Remove an EC volume from whichever location has it.
    #[cfg(test)]
    pub fn remove_ec_volume(&mut self, vid: VolumeId) -> Option<EcVolume> {
        for loc in &mut self.locations {
            if let Some(ecv) = loc.remove_ec_volume(vid) {
                return Some(ecv);
            }
        }
        None
    }

    /// Drop any in-memory EC volume for vid from EVERY disk and close its
    /// descriptors without deleting files. Unlike remove_ec_volume this does not
    /// stop at the first disk: a split-disk volume is registered on each disk
    /// holding a shard. Mirrors Go's Store.UnloadEcVolume.
    pub fn unload_ec_volume(&mut self, vid: VolumeId) {
        for loc in &mut self.locations {
            loc.unload_ec_volume(vid);
        }
    }

    /// Find the location index containing EC files for a volume.
    pub fn find_ec_location(&self, vid: VolumeId, collection: &str) -> Option<usize> {
        for (i, loc) in self.locations.iter().enumerate() {
            let base = crate::storage::volume::volume_file_name(&loc.directory, collection, vid);
            let ecx_path = format!("{}.ecx", base);
            // A 0-byte .ecx is a failed-copy stub, not an index (Go requires
            // Size() > 0); keep looking for a disk with a real one.
            if is_usable_ecx_file(&ecx_path) {
                return Some(i);
            }
        }
        None
    }

    /// Delete EC shard files from disk. Staged-generation removal failures are
    /// retained and returned after every location has been processed, so a
    /// failed sweep never masquerades as a successful delete.
    pub fn delete_ec_shards(
        &mut self,
        vid: VolumeId,
        collection: &str,
        shard_ids: &[ShardId],
    ) -> std::io::Result<()> {
        // Delete shard files from disk, tracking which locations actually held one.
        let mut deleted_at = vec![false; self.locations.len()];
        let mut first_err: Option<std::io::Error> = None;
        for (i, loc) in self.locations.iter().enumerate() {
            for &shard_id in shard_ids {
                let shard = EcVolumeShard::new(&loc.directory, collection, vid, shard_id);
                if std::fs::remove_file(shard.file_name()).is_ok() {
                    deleted_at[i] = true;
                }
                // The shard and every 2PC generation of it (<name>.v<N>) are
                // removed: the shard must not live on this disk at all.
                match crate::storage::erasure_coding::ec_shard::remove_ec_shard_generations(
                    &shard.file_name(),
                ) {
                    Ok(true) => deleted_at[i] = true,
                    Ok(false) => {}
                    Err(e) => {
                        tracing::warn!(
                            "failed to remove staged generations of {}: {}",
                            shard.file_name(),
                            e
                        );
                        if first_err.is_none() {
                            first_err = Some(e);
                        }
                    }
                }
            }
        }

        // Also unmount if mounted
        self.unmount_ec_shards(vid, shard_ids);

        // Per-disk: when this delete removed the location's last shards, the local
        // bitrot sidecar is orphaned — remove it (Go deleteEcShardIdsForEachLocation
        // when found && existingShardCount == 0). The `deleted_at` gate keeps a
        // delete that never touched a disk from stripping a sidecar it does not
        // own: a shared -dir.idx sibling with surviving shards, or an ec.rebuild
        // index-prep copy that lands .ecx/.ecsum before any shard.
        for (i, loc) in self.locations.iter().enumerate() {
            if !deleted_at[i] || Self::location_has_ec_shards(loc, collection, vid) {
                continue;
            }
            let data_base =
                crate::storage::volume::volume_file_name(&loc.directory, collection, vid);
            let _ = crate::storage::erasure_coding::ec_bitrot::remove_bitrot_sidecars(&data_base);
            if loc.idx_directory != loc.directory {
                // A single -dir.idx is shared by every location: leave the idx-base
                // sidecar alone while any sibling still holds shards of this volume.
                let idx_in_use = self.locations.iter().any(|other| {
                    other.idx_directory == loc.idx_directory
                        && Self::location_has_ec_shards(other, collection, vid)
                });
                if !idx_in_use {
                    let idx_base = crate::storage::volume::volume_file_name(
                        &loc.idx_directory,
                        collection,
                        vid,
                    );
                    let _ = crate::storage::erasure_coding::ec_bitrot::remove_bitrot_sidecars(
                        &idx_base,
                    );
                }
            }
        }

        // If all shards are gone, remove .ecx and .ecj files from both idx and data dirs
        let all_gone = self.check_all_ec_shards_deleted(vid, collection);
        if all_gone {
            for loc in &self.locations {
                let idx_base =
                    crate::storage::volume::volume_file_name(&loc.idx_directory, collection, vid);
                let data_base =
                    crate::storage::volume::volume_file_name(&loc.directory, collection, vid);
                let _ = std::fs::remove_file(format!("{}.ecx", idx_base));
                let _ = std::fs::remove_file(format!("{}.ecj", idx_base));
                let _ = std::fs::remove_file(format!("{}{}", idx_base, ECJ_COMPACT_TMP_EXT));
                // Also try data directory in case .ecx/.ecj were created before -dir.idx
                if loc.idx_directory != loc.directory {
                    let _ = std::fs::remove_file(format!("{}.ecx", data_base));
                    let _ = std::fs::remove_file(format!("{}.ecj", data_base));
                    let _ = std::fs::remove_file(format!("{}{}", data_base, ECJ_COMPACT_TMP_EXT));
                }
                // A shard-only disk also drops its stale .vif (Go
                // removeEcSharedIndexFiles): a live .idx means this disk still
                // hosts the source volume and the .vif belongs to it. Unexpected
                // stat errors count as present so a transient failure never
                // strips a live volume's .vif.
                let has_idx = [&idx_base, &data_base].iter().any(|base| {
                    match std::fs::metadata(format!("{}.idx", base)) {
                        Ok(_) => true,
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
                        Err(_) => true,
                    }
                });
                if !has_idx {
                    let _ = std::fs::remove_file(format!("{}.vif", data_base));
                }
            }
        }

        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// True if `loc` still has any on-disk EC shard for this volume. An
    /// unexpected stat error (permission, I/O) counts as "exists" so a
    /// transient failure never classifies live shards as gone and deletes
    /// their sidecar or shared index.
    fn location_has_ec_shards(loc: &DiskLocation, collection: &str, vid: VolumeId) -> bool {
        for shard_id in 0..MAX_SHARD_COUNT as u8 {
            let shard = EcVolumeShard::new(&loc.directory, collection, vid, shard_id);
            match std::fs::metadata(shard.file_name()) {
                Ok(_) => return true,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => return true,
            }
        }
        false
    }

    /// Check if all EC shard files have been deleted for a volume.
    /// Uses MAX_SHARD_COUNT to support non-standard EC configurations.
    fn check_all_ec_shards_deleted(&self, vid: VolumeId, collection: &str) -> bool {
        for loc in &self.locations {
            if Self::location_has_ec_shards(loc, collection, vid) {
                return false;
            }
        }
        true
    }

    /// Find the directory containing EC files for a volume.
    pub fn find_ec_dir(&self, vid: VolumeId, collection: &str) -> Option<String> {
        for loc in &self.locations {
            // Check idx directory first
            let idx_base =
                crate::storage::volume::volume_file_name(&loc.idx_directory, collection, vid);
            if std::path::Path::new(&format!("{}.ecx", idx_base)).exists() {
                return Some(loc.directory.clone());
            }
            // Fall back to data directory if .ecx was created before -dir.idx was configured
            if loc.idx_directory != loc.directory {
                let data_base =
                    crate::storage::volume::volume_file_name(&loc.directory, collection, vid);
                if std::path::Path::new(&format!("{}.ecx", data_base)).exists() {
                    return Some(loc.directory.clone());
                }
            }
        }
        None
    }

    /// Find the directory containing a specific EC shard file.
    pub fn find_ec_shard_dir(
        &self,
        vid: VolumeId,
        collection: &str,
        shard_id: u8,
    ) -> Option<String> {
        for loc in &self.locations {
            let shard = EcVolumeShard::new(&loc.directory, collection, vid, shard_id);
            if std::path::Path::new(&shard.file_name()).exists() {
                return Some(loc.directory.clone());
            }
        }
        None
    }

    // ---- Vacuum / Compaction ----

    /// Compact a volume by rewriting only live needles.
    pub fn compact_volume<F>(
        &mut self,
        vid: VolumeId,
        preallocate: u64,
        _max_bytes_per_second: i64,
        progress_fn: F,
    ) -> Result<(), VolumeError>
    where
        F: Fn(i64) -> bool,
    {
        match self.begin_compact_volume(vid, preallocate)? {
            Some(job) => job.run(progress_fn),
            None => Err(crate::storage::volume::compacting_error(vid)),
        }
    }

    /// The part of `compact_volume` that needs the store: check free space and
    /// start the compaction. The returned job runs without the store lock.
    pub(crate) fn begin_compact_volume(
        &mut self,
        vid: VolumeId,
        preallocate: u64,
    ) -> Result<Option<CompactionJob>, VolumeError> {
        let (_, v) = self
            .find_volume(vid)
            .ok_or(VolumeError::VolumeNotFound(vid))?;
        ensure_compact_volume_space(&v, preallocate)?;

        let (_, v) = self
            .find_volume(vid)
            .ok_or(VolumeError::VolumeNotFound(vid))?;
        v.begin_compact_by_index(preallocate)
    }

    /// Rewrite the volume in `dir`/`dir_idx`, which is not mounted, with its
    /// live needles only. Go's `Store.CompactVolumeFiles`.
    pub fn compact_volume_files(
        dir: &str,
        dir_idx: &str,
        collection: &str,
        vid: VolumeId,
        needle_map_kind: NeedleMapKind,
    ) -> Result<(), VolumeError> {
        let spec = VolumeSpec {
            collection,
            ..VolumeSpec::default()
        };
        let v = Volume::new(dir, dir_idx, vid, needle_map_kind, &spec)?;
        let compact = || -> Result<(), VolumeError> {
            ensure_compact_volume_space(&v, 0)?;
            v.compact_by_index(0, 0, |_| true)?;
            v.commit_compact()
        };
        let result = compact();
        if result.is_err() {
            // A failed commit may have swapped only one of .dat/.idx;
            // reconcile rolls a decided swap forward or removes orphan
            // temp files before this volume can mount a mismatched pair.
            let _ = v.reconcile_compact_state();
            let _ = v.cleanup_compact();
        }
        v.close();
        result
    }

    /// Commit a completed compaction: swap files and reload.
    pub fn commit_compact_volume(&mut self, vid: VolumeId) -> Result<(bool, u64), VolumeError> {
        let (_, v) = self
            .find_volume(vid)
            .ok_or(VolumeError::VolumeNotFound(vid))?;
        let is_read_only = v.is_read_only();
        v.commit_compact()?;
        let volume_size = v.dat_file_size().unwrap_or(0);
        Ok((is_read_only, volume_size))
    }

    /// Clean up leftover compaction files.
    pub fn cleanup_compact_volume(&mut self, vid: VolumeId) -> Result<(), VolumeError> {
        let (_, v) = self
            .find_volume(vid)
            .ok_or(VolumeError::VolumeNotFound(vid))?;
        v.cleanup_compact()
    }

    /// Close all locations and their volumes.
    pub fn close(&mut self) {
        for loc in &mut self.locations {
            loc.close();
        }
    }
}

/// Parse a volume filename like "collection_42.dat" or "42.dat" into (collection, VolumeId).
fn parse_volume_filename(filename: &str) -> Option<(String, VolumeId)> {
    let stem = strip_volume_suffix(filename)?;
    if let Some(pos) = stem.rfind('_') {
        let collection = &stem[..pos];
        let id_str = &stem[pos + 1..];
        let id: u32 = id_str.parse().ok()?;
        Some((collection.to_string(), VolumeId(id)))
    } else {
        let id: u32 = stem.parse().ok()?;
        Some((String::new(), VolumeId(id)))
    }
}

fn strip_volume_suffix(filename: &str) -> Option<&str> {
    filename
        .strip_suffix(".dat")
        .or_else(|| filename.strip_suffix(".vif"))
        .or_else(|| filename.strip_suffix(".idx"))
}

/// Rewrites the replica placement in a .dat header for a volume that is not
/// mounted; a missing .dat means a remote-only volume, where the .vif carries
/// the placement.
fn update_dat_replica_placement(
    dat_path: &str,
    vid: VolumeId,
    rp: ReplicaPlacement,
) -> Result<(), VolumeError> {
    use std::io::{Read, Seek, SeekFrom, Write};

    let mut file = match std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(dat_path)
    {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => {
            return Err(VolumeError::Io(io::Error::new(
                e.kind(),
                format!("volume {} failed to open {}: {}", vid, dat_path, e),
            )));
        }
    };
    let mut header = [0u8; SUPER_BLOCK_SIZE];
    file.read_exact(&mut header).map_err(|e| {
        VolumeError::Io(io::Error::new(
            e.kind(),
            format!("volume {} failed to parse superblock: {}", vid, e),
        ))
    })?;
    let extra_size = u16::from_be_bytes([header[6], header[7]]) as usize;
    let mut block = header.to_vec();
    block.resize(SUPER_BLOCK_SIZE + extra_size, 0);
    if extra_size > 0 {
        file.read_exact(&mut block[SUPER_BLOCK_SIZE..])
            .map_err(|e| {
                VolumeError::Io(io::Error::new(
                    e.kind(),
                    format!("volume {} failed to parse superblock: {}", vid, e),
                ))
            })?;
    }
    let mut super_block = SuperBlock::from_bytes(&block).map_err(|e| {
        VolumeError::Io(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("volume {} failed to parse superblock: {}", vid, e),
        ))
    })?;
    super_block.replica_placement = rp;
    file.seek(SeekFrom::Start(0))?;
    file.write_all(&super_block.to_bytes())?;
    file.sync_all()?;
    Ok(())
}

fn load_vif_volume_info(path: &str) -> Result<VifVolumeInfo, VolumeError> {
    let content = match std::fs::read_to_string(path) {
        Ok(c) => c,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(VifVolumeInfo::default()),
        Err(e) => return Err(VolumeError::Io(e)),
    };
    if content.trim().is_empty() {
        return Ok(VifVolumeInfo::default());
    }
    if let Ok(vif) = serde_json::from_str::<VifVolumeInfo>(&content) {
        return Ok(vif);
    }
    #[derive(serde::Deserialize)]
    struct LegacyVolumeInfo {
        read_only: bool,
    }
    if let Ok(legacy) = serde_json::from_str::<LegacyVolumeInfo>(&content) {
        return Ok(VifVolumeInfo {
            read_only: legacy.read_only,
            ..VifVolumeInfo::default()
        });
    }
    Err(VolumeError::Io(io::Error::new(
        io::ErrorKind::InvalidData,
        format!("invalid volume info file {}", path),
    )))
}

/// Mirrors Go's SaveVolumeInfo: a read-only .vif fails the save, and the
/// file is replaced atomically so a failed write keeps the previous
/// metadata intact.
pub(crate) fn save_vif_volume_info(path: &str, info: &VifVolumeInfo) -> Result<(), VolumeError> {
    if std::fs::metadata(path).is_ok_and(|m| m.permissions().readonly()) {
        return Err(VolumeError::Io(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("failed to check {} not writable", path),
        )));
    }
    let content = serde_json::to_string_pretty(info)
        .map_err(|e| VolumeError::Io(io::Error::other(e.to_string())))?;
    static TMP_SEQ: AtomicU64 = AtomicU64::new(0);
    let tmp = format!(
        "{}.tmp.{}.{}",
        path,
        std::process::id(),
        TMP_SEQ.fetch_add(1, Ordering::Relaxed)
    );
    let write = (|| -> io::Result<()> {
        use std::io::Write;
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(content.as_bytes())?;
        f.sync_all()
    })();
    if let Err(e) = write.and_then(|()| std::fs::rename(&tmp, path)) {
        let _ = std::fs::remove_file(&tmp);
        return Err(e.into());
    }
    // The rename already committed the new content; a failed dir fsync only
    // risks the rename across a crash, so callers keep the new state.
    if let Err(e) = crate::storage::volume::fsync_dir(path) {
        tracing::warn!(path, error = %e, "volume info saved but not crash-durable");
    }
    Ok(())
}

/// Free EC shard capacity of `loc`, expressed in shard slots (not
/// volume-equivalent slots). `find_free_location_predicate` does similar
/// math but divides by `data_shard_count` at the end. That truncation can
/// exclude a disk that still has room for several individual shards
/// (e.g. `MaxVolumeCount=1`, `EcShardCount=1`, `data_shard_count=10` →
/// reports 0 despite 9 free shard slots), which would re-route subsequent
/// shards off the `.ecx`-owning disk and re-introduce the orphan-shard
/// layout this helper is meant to prevent (seaweedfs/seaweedfs#9212).
///
/// `MaxVolumeCount == 0` is the "unlimited" sentinel honoured elsewhere
/// in the store; report a synthetic large free count decremented by
/// current usage so unlimited disks are eligible and tie-breaks still
/// prefer the less-loaded one.
///
/// Mirrors `ecFreeShardCount` in `weed/storage/store_ec.go`.
fn ec_free_shard_count(loc: &DiskLocation, data_shard_count: u32) -> i64 {
    if data_shard_count == 0 {
        return 0;
    }
    let dsc = data_shard_count as i64;
    let max = loc.max_volume_count.load(Ordering::Relaxed) as i64;
    if max <= 0 {
        // Synthetic "unlimited" capacity. Use a large but
        // well-below-overflow base (1 << 60 ≈ 1.15e18) and saturating
        // arithmetic so even pathological usage never wraps and
        // tie-breaks among unlimited disks still meaningfully prefer
        // the less-loaded one. Clamp to ≥ 1 so the disk stays eligible
        // for placement no matter how loaded it is.
        const UNLIMITED_FREE: i64 = 1 << 60;
        let used = (loc.slots_taken() as i64)
            .saturating_mul(dsc)
            .saturating_add(loc.ec_shard_count() as i64);
        return UNLIMITED_FREE.saturating_sub(used).max(1);
    }
    let mut free = (max - loc.slots_taken() as i64) * dsc;
    free -= loc.ec_shard_count() as i64;
    if free < 0 {
        return 0;
    }
    free
}

/// Whether `loc` holds a file for one of `shard_ids` of `vid`, mounted or not.
fn has_ec_shard_file_on_disk(
    loc: &DiskLocation,
    collection: &str,
    vid: VolumeId,
    shard_ids: &[ShardId],
) -> bool {
    let base = crate::storage::volume::volume_file_name(&loc.directory, collection, vid);
    shard_ids
        .iter()
        .any(|shard_id| std::path::Path::new(&format!("{}.ec{:02}", base, shard_id)).exists())
}

/// Reports how many of `shard_ids` this disk already claims for `vid`, per
/// the in-memory registration the read path and heartbeats use.
///
/// Mirrors `ownedEcShardCount` in `weed/storage/store_ec.go`.
fn owned_ec_shard_count(loc: &DiskLocation, vid: VolumeId, shard_ids: &[ShardId]) -> usize {
    let Some(ecv) = loc.find_ec_volume(vid) else {
        return 0;
    };
    shard_ids
        .iter()
        .filter(|&&shard_id| ecv.has_shard(shard_id))
        .count()
}

/// Mirrors Go's compactionSpaceNeeded: what compaction will write, split into
/// the new .dat and rebuilt .idx shares, each capped at its current file.
fn compaction_space_needed(v: &Volume, preallocate: u64) -> (u64, u64) {
    let mut data_bytes = v.current_dat_file_size().unwrap_or(0);
    let mut index_bytes = v.idx_file_size();

    let live_count = v.file_count() - v.deleted_count();
    let live_content = v.content_size() as i64 - v.deleted_size() as i64;
    // Unknown or inconsistent deleted sizes: the whole volume stays the
    // estimate.
    let deleted_size_known = v.deleted_count() == 0 || v.deleted_size() > 0;
    if deleted_size_known && live_count >= 0 && live_content >= 0 {
        // Empty-needle framing plus a padding unit covers the worst case.
        let per_needle =
            (get_actual_size(Size(0), v.version()) + NEEDLE_PADDING_SIZE as i64) as u64;
        let estimate = with_headroom(
            SUPER_BLOCK_SIZE as u64 + live_content as u64 + live_count as u64 * per_needle,
        );
        if estimate < data_bytes {
            data_bytes = estimate;
        }
        let estimate = with_headroom(live_count as u64 * NEEDLE_MAP_ENTRY_SIZE as u64);
        if estimate < index_bytes {
            index_bytes = estimate;
        }
    }
    if preallocate > data_bytes {
        data_bytes = preallocate;
    }
    (data_bytes, index_bytes)
}

/// Headroom for Bloom-filter false positives in the live/deleted counters.
fn with_headroom(estimate: u64) -> u64 {
    estimate + estimate / 16
}

/// Whether two directories draw on the same free-space pool; in doubt, yes.
pub(super) fn same_filesystem(a: &str, b: &str) -> bool {
    if a == b {
        return true;
    }
    same_filesystem_impl(a, b)
}

#[cfg(unix)]
fn same_filesystem_impl(a: &str, b: &str) -> bool {
    use std::os::unix::fs::MetadataExt;
    match (std::fs::metadata(a), std::fs::metadata(b)) {
        (Ok(ma), Ok(mb)) => ma.dev() == mb.dev(),
        _ => true,
    }
}

#[cfg(not(unix))]
fn same_filesystem_impl(_a: &str, _b: &str) -> bool {
    true
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::needle::needle::Needle;
    use crate::storage::volume::volume_file_name;
    use tempfile::TempDir;

    fn make_test_store(dirs: &[&str]) -> Store {
        let mut store = Store::new(NeedleMapKind::InMemory);
        for dir in dirs {
            store
                .add_location(
                    dir,
                    dir,
                    10,
                    DiskType::HardDrive,
                    MinFreeSpace::Percent(1.0),
                    Vec::new(),
                )
                .unwrap();
        }
        store
    }

    #[test]
    fn test_store_add_location() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();

        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                dir,
                10,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();
        assert_eq!(store.locations.len(), 1);
        assert_eq!(store.max_volume_count(), 10);
    }

    #[test]
    fn test_staging_sweep_runs_only_at_add_location() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let staged = tmp.path().join("7.dat.tmp");
        let write_stale = || {
            std::fs::write(&staged, b"x").unwrap();
            std::fs::File::options()
                .write(true)
                .open(&staged)
                .unwrap()
                .set_modified(
                    std::time::SystemTime::now() - std::time::Duration::from_secs(2 * 3600),
                )
                .unwrap();
        };

        write_stale();
        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                dir,
                10,
                DiskType::HardDrive,
                MinFreeSpace::Percent(0.0),
                Vec::new(),
            )
            .unwrap();
        assert!(!staged.exists(), "startup must remove the stale staging file");

        write_stale();
        store.load_new_volumes();
        assert!(
            staged.exists(),
            "a reload must not sweep while operations may be in flight"
        );
    }

    #[test]
    fn test_store_add_volume() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut store = make_test_store(&[dir]);

        store
            .add_volume(VolumeId(1), DiskType::HardDrive, &VolumeSpec::default())
            .unwrap();
        assert!(store.has_volume(VolumeId(1)));
        assert!(!store.has_volume(VolumeId(2)));
        assert_eq!(store.total_volume_count(), 1);
    }

    // fakeDisk stands in for the disk under a location; a preallocating
    // create takes its size out of FAKE_FREE, as fallocate does on Linux.
    const MIB: u64 = 1 << 20;
    static FAKE_ALL: AtomicU64 = AtomicU64::new(0);
    static FAKE_FREE: AtomicU64 = AtomicU64::new(0);
    static FAKE_DISK_LOCK: Mutex<()> = Mutex::new(());

    fn split_disk_stats(dir: &str) -> (u64, u64) {
        let (all, free) = fake_disk_stats(dir);
        (all, if dir.ends_with("idx") { 40 * MIB } else { free })
    }

    fn fake_disk_stats(_: &str) -> (u64, u64) {
        (
            FAKE_ALL.load(Ordering::Relaxed),
            FAKE_FREE.load(Ordering::Relaxed),
        )
    }

    // Store with one location whose fake disk has the given free space and a
    // Bytes floor; the low-disk flag stays false, as between two probes.
    fn headroom_store(dir: &str, free: u64, floor: u64) -> Store {
        FAKE_ALL.store(10 * 1024 * MIB, Ordering::Relaxed);
        FAKE_FREE.store(free, Ordering::Relaxed);
        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                dir,
                10,
                DiskType::HardDrive,
                MinFreeSpace::Bytes(floor),
                Vec::new(),
            )
            .unwrap();
        store.disk_stats_of = fake_disk_stats;
        // The fake disk behaves like fallocate on Linux: pretend creates reserve.
        store.preallocate_supported = true;
        store
    }

    // Mirrors Go's TestAddVolumeRefusesPreallocationThatCrossesFloor: the
    // reservation must fit above the floor even though the once-a-probe
    // is_disk_space_low flag is still false.
    #[test]
    fn test_add_volume_refuses_preallocation_crossing_floor() {
        let _g = FAKE_DISK_LOCK.lock().unwrap();
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let floor = 1000 * MIB;
        // 4 MiB above the floor, so an 8 MiB reservation would cross it.
        let mut store = headroom_store(dir, floor + 4 * MIB, floor);

        let spec = VolumeSpec {
            preallocate: 8 * MIB,
            ..VolumeSpec::default()
        };
        assert!(
            store
                .add_volume(VolumeId(1), DiskType::HardDrive, &spec)
                .is_err()
        );
        assert!(!store.has_volume(VolumeId(1)));
    }

    /// A volume in creation has not taken its space from the disk yet.
    #[test]
    fn test_place_volume_leaves_the_space_of_a_creation_in_progress() {
        let _g = FAKE_DISK_LOCK.lock().unwrap();
        let tmp = TempDir::new().unwrap();
        let floor = 1000 * MIB;
        let mut store = headroom_store(tmp.path().to_str().unwrap(), floor + 20 * MIB, floor);

        let spec = VolumeSpec {
            preallocate: 8 * MIB,
            ..VolumeSpec::default()
        };
        let in_creation = store.place_volume(VolumeId(1), DiskType::HardDrive, &spec);
        assert!(in_creation.is_ok());
        assert!(
            store
                .place_volume(VolumeId(2), DiskType::HardDrive, &spec)
                .is_err()
        );
        drop(in_creation);
        assert!(
            store
                .place_volume(VolumeId(2), DiskType::HardDrive, &spec)
                .is_ok()
        );
    }

    /// The slot of a volume that is being created is taken for copies and EC shards
    /// as well.
    #[test]
    fn test_a_creation_in_progress_takes_its_slot() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                dir,
                1,
                DiskType::HardDrive,
                MinFreeSpace::Bytes(0),
                Vec::new(),
            )
            .unwrap();
        let free = |store: &Store| {
            (
                store.find_free_location_predicate(|_| true, None),
                ec_free_shard_count(&store.locations[0], 10),
            )
        };

        let spec = VolumeSpec::default();
        let in_creation = store.place_volume(VolumeId(1), DiskType::HardDrive, &spec);
        assert!(in_creation.is_ok());
        assert_eq!(free(&store), (None, 0));
        let second = store.place_volume(VolumeId(2), DiskType::HardDrive, &spec);
        assert!(second.is_err());
        drop(in_creation);
        assert_eq!(free(&store), (Some(0), 10));
    }

    // Mirrors Go's TestAddVolumeAllowsPreallocationWhereUnsupported: where
    // preallocate_file is a no-op the reservation never happens, so it must
    // not hold the create back.
    #[test]
    fn test_add_volume_allows_preallocation_where_unsupported() {
        let _g = FAKE_DISK_LOCK.lock().unwrap();
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let floor = 1000 * MIB;
        let mut store = headroom_store(dir, floor + MIB, floor);
        store.preallocate_supported = false;

        let spec = VolumeSpec {
            preallocate: 8 * MIB,
            ..VolumeSpec::default()
        };
        store
            .add_volume(VolumeId(1), DiskType::HardDrive, &spec)
            .unwrap();
    }

    // Mirrors Go's TestAddVolumeAllowsPlainVolumeAboveFloor and
    // TestAddVolumeAllowsMergeVolumeBelowFloor: a volume reserving nothing is
    // created either way, so growth is only held back when it would cross
    // the floor.
    #[test]
    fn test_add_volume_allows_plain_volume_anywhere() {
        let _g = FAKE_DISK_LOCK.lock().unwrap();
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let floor = 1000 * MIB;
        let mut store = headroom_store(dir, floor + MIB, floor);
        store
            .add_volume(VolumeId(1), DiskType::HardDrive, &VolumeSpec::default())
            .unwrap();

        FAKE_FREE.store(floor - MIB, Ordering::Relaxed);
        store
            .add_volume(VolumeId(2), DiskType::HardDrive, &VolumeSpec::default())
            .unwrap();
    }

    // Mirrors Go's TestGrowthLoopStopsAtFloorWhenVolumesPreallocate: the
    // master keeps asking for volumes while the disk sits just above its
    // floor; each created volume reserves its full size, so the disk must
    // not be driven below the floor.
    #[test]
    fn test_growth_loop_stops_at_floor_when_volumes_preallocate() {
        let _g = FAKE_DISK_LOCK.lock().unwrap();
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let floor = 1000 * MIB;
        let preallocate = MIB;
        // Room for 4 preallocated volumes above the floor once each create's
        // metadata allowance is held back.
        let create_cost = preallocate + VOLUME_CREATE_VIF_BYTES + VOLUME_CREATE_IDX_BYTES;
        let mut store = headroom_store(dir, floor + 4 * create_cost, floor);

        let spec = VolumeSpec {
            preallocate,
            ..VolumeSpec::default()
        };
        let mut created = 0;
        for i in 1..=20u32 {
            if store
                .add_volume(VolumeId(i), DiskType::HardDrive, &spec)
                .is_ok()
            {
                created += 1;
                FAKE_FREE.fetch_sub(create_cost, Ordering::Relaxed);
            }
        }

        assert!(
            FAKE_FREE.load(Ordering::Relaxed) >= floor,
            "free space fell below the floor after {created} volumes"
        );
        // Exactly the room above the floor must be used. Checking only an
        // upper bound would also pass when every create fails.
        assert_eq!(created, 4);
    }

    // Mirrors Go's TestReserveFreeLocationChargesPickedReservation: a copy's
    // pick and its .dat reservation are separate steps, so the picked
    // location's cached free space must carry the charge at once or a second
    // copy can spend the same headroom.
    #[test]
    fn test_reserve_free_location_charges_picked_reservation() {
        let _g = FAKE_DISK_LOCK.lock().unwrap();
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let floor = 1000 * MIB;
        let need = 30 * MIB;
        // 40 MiB above the floor: room for one 30 MiB reservation, not two.
        let store = headroom_store(dir, floor + 40 * MIB, floor);
        store.locations[0]
            .available_space
            .store(40 * MIB, Ordering::Relaxed);

        let pred = |loc: &DiskLocation| loc.disk_type == DiskType::HardDrive;
        assert_eq!(store.reserve_free_location(need, pred, None), Some(0));
        assert_eq!(
            store.locations[0].available_space.load(Ordering::Relaxed),
            10 * MIB
        );
        assert_eq!(store.reserve_free_location(need, pred, None), None);
    }

    // Mirrors Go's TestReserveFreeLocationRechecksLiveDisk: the cached free
    // space is refreshed only once a minute, so a stale-high value must not
    // admit a reservation the live disk cannot fit.
    #[test]
    fn test_reserve_free_location_rechecks_live_disk() {
        let _g = FAKE_DISK_LOCK.lock().unwrap();
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let floor = 1000 * MIB;
        let store = headroom_store(dir, floor + 5 * MIB, floor);
        store.locations[0]
            .available_space
            .store(100 * MIB, Ordering::Relaxed);

        let pred = |loc: &DiskLocation| loc.disk_type == DiskType::HardDrive;
        assert_eq!(store.reserve_free_location(30 * MIB, pred, None), None);
    }

    // Mirrors Go's TestReserveReplacedLocation.
    #[test]
    fn test_reserve_replaced_location() {
        let _g = FAKE_DISK_LOCK.lock().unwrap();
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let floor = 1000 * MIB;
        let vid = VolumeId(1);
        let mut store = headroom_store(dir, 2 * floor, floor);
        store
            .add_volume(vid, DiskType::HardDrive, &VolumeSpec::default())
            .unwrap();
        FAKE_FREE.store(40 * MIB, Ordering::Relaxed);

        let hdd = DiskType::HardDrive;
        for (name, vid, disk_type, need, want) in [
            ("more than the disk has", vid, &hdd, 50 * MIB, None),
            ("no replica", VolumeId(2), &hdd, 30 * MIB, None),
            ("other disk type", vid, &DiskType::Ssd, 30 * MIB, None),
            ("under the floor", vid, &hdd, 30 * MIB, Some(0)),
            ("already promised", vid, &hdd, 30 * MIB, None),
        ] {
            assert_eq!(
                store.reserve_replaced_location(vid, disk_type, need),
                want,
                "{name}"
            );
        }
        let reserved = || store.locations[0].reserved_space.load(Ordering::Relaxed);
        assert_eq!(reserved(), 30 * MIB);
        store.release_free_location(0, 30 * MIB);
        assert_eq!(reserved(), 0);

        // The .idx lands in the index directory; the data disk only gets the .vif.
        store.locations[0].idx_directory = format!("{dir}/idx");
        store.disk_stats_of = split_disk_stats;
        for (free, want) in [(2 * MIB, Some(0)), (0, None)] {
            FAKE_FREE.store(free, Ordering::Relaxed);
            assert_eq!(
                store.reserve_replaced_location(vid, &hdd, 30 * MIB),
                want,
                "{free} bytes free on the data disk"
            );
            store.locations[0].reserved_space.store(0, Ordering::Relaxed);
        }
    }

    // Mirrors Go's TestReleaseFreeLocationRestoresReservation: a failed copy
    // must return its reservation, or the headroom stays booked until the
    // next disk probe and blocks retries.
    #[test]
    fn test_release_free_location_restores_reservation() {
        let _g = FAKE_DISK_LOCK.lock().unwrap();
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let floor = 1000 * MIB;
        let need = 30 * MIB;
        // 40 MiB above the floor: room for one 30 MiB reservation, not two.
        let store = headroom_store(dir, floor + 40 * MIB, floor);
        store.locations[0]
            .available_space
            .store(40 * MIB, Ordering::Relaxed);

        let pred = |loc: &DiskLocation| loc.disk_type == DiskType::HardDrive;
        assert_eq!(store.reserve_free_location(need, pred, None), Some(0));
        store.release_free_location(0, need);
        assert_eq!(store.reserve_free_location(need, pred, None), Some(0));
    }

    // Mirrors Go's TestReleaseFreeLocationAfterProbeRefundsOnlyOwnCharge: a
    // probe between reserve and release must not resurrect the charge — the
    // live reading already forgot the failed copy's pending bytes, so
    // refunding them would let two copies spend the same headroom.
    #[test]
    fn test_release_free_location_after_probe_refunds_only_own_charge() {
        let _g = FAKE_DISK_LOCK.lock().unwrap();
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let floor = 1000 * MIB;
        let need = 30 * MIB;
        let store = headroom_store(dir, floor + 40 * MIB, floor);
        store.locations[0]
            .available_space
            .store(40 * MIB, Ordering::Relaxed);

        let pred = |loc: &DiskLocation| loc.disk_type == DiskType::HardDrive;
        assert_eq!(store.reserve_free_location(need, pred, None), Some(0));

        // Mid-copy probe stores live-above-floor minus pending (as
        // check_disk_space does): the charge survives it.
        let loc = &store.locations[0];
        let live_above_floor = loc
            .min_free_space
            .available_space(FAKE_FREE.load(Ordering::Relaxed), FAKE_ALL.load(Ordering::Relaxed));
        loc.available_space.store(
            live_above_floor.saturating_sub(loc.reserved_space.load(Ordering::Relaxed)),
            Ordering::Relaxed,
        );
        assert_eq!(
            loc.available_space.load(Ordering::Relaxed),
            10 * MIB
        );
        assert_eq!(store.reserve_free_location(need, pred, None), None);

        // The failed copy removes only its own charge.
        store.release_free_location(0, need);
        assert_eq!(
            loc.available_space.load(Ordering::Relaxed),
            40 * MIB
        );
        assert_eq!(store.reserve_free_location(need, pred, None), Some(0));
        assert_eq!(store.reserve_free_location(need, pred, None), None);
    }

    // Mirrors Go's TestCommitFreeLocationSettlesLandedReservation: a copy
    // that lands ends its pending charge without refunding the cache — the
    // charge and the landed bytes cancel out.
    #[test]
    fn test_commit_free_location_settles_landed_reservation() {
        let _g = FAKE_DISK_LOCK.lock().unwrap();
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let floor = 1000 * MIB;
        let need = 30 * MIB;
        let store = headroom_store(dir, floor + 40 * MIB, floor);
        store.locations[0]
            .available_space
            .store(40 * MIB, Ordering::Relaxed);

        let pred = |loc: &DiskLocation| loc.disk_type == DiskType::HardDrive;
        assert_eq!(store.reserve_free_location(need, pred, None), Some(0));

        FAKE_FREE.fetch_sub(need, Ordering::Relaxed); // the copied bytes are on disk
        store.commit_free_location(0, need);
        let loc = &store.locations[0];
        assert_eq!(loc.reserved_space.load(Ordering::Relaxed), 0);
        assert_eq!(
            loc.available_space.load(Ordering::Relaxed),
            10 * MIB
        );

        // The next probe reads the landed usage and the ended charge agrees.
        let live_above_floor = loc
            .min_free_space
            .available_space(FAKE_FREE.load(Ordering::Relaxed), FAKE_ALL.load(Ordering::Relaxed));
        loc.available_space.store(
            live_above_floor.saturating_sub(loc.reserved_space.load(Ordering::Relaxed)),
            Ordering::Relaxed,
        );
        assert_eq!(
            loc.available_space.load(Ordering::Relaxed),
            10 * MIB
        );
    }

    // Mirrors Go's TestCommitFreeLocationSettlesAsBytesLand: a running copy
    // settles its charge as its bytes land on disk, so the live-space check
    // sees the written part once — in the disk reading — not again inside
    // the pending charge.
    #[test]
    fn test_commit_free_location_settles_as_bytes_land() {
        let _g = FAKE_DISK_LOCK.lock().unwrap();
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let floor = 1000 * MIB;
        let need = 30 * MIB;
        let store = headroom_store(dir, floor + 70 * MIB, floor);
        store.locations[0]
            .available_space
            .store(70 * MIB, Ordering::Relaxed);

        let pred = |loc: &DiskLocation| loc.disk_type == DiskType::HardDrive;
        assert_eq!(store.reserve_free_location(need, pred, None), Some(0));

        // Half the copy's bytes are on disk now; settling that much charge
        // keeps the second 30 MiB reservation inside the real headroom.
        FAKE_FREE.fetch_sub(15 * MIB, Ordering::Relaxed);
        store.commit_free_location(0, 15 * MIB);

        assert_eq!(store.reserve_free_location(need, pred, None), Some(0));
        let loc = &store.locations[0];
        assert_eq!(loc.reserved_space.load(Ordering::Relaxed), 45 * MIB);
        assert_eq!(loc.available_space.load(Ordering::Relaxed), 10 * MIB);
    }

    // Mirrors Go's TestMaybeAdjustVolumeMaxIgnoresFreeSpaceInsideFloor: space
    // inside the floor adds no slots.
    #[test]
    fn test_maybe_adjust_volume_max_ignores_free_space_inside_floor() {
        let _g = FAKE_DISK_LOCK.lock().unwrap();
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let floor = 1000 * MIB;
        // 90 MiB above the floor is 3 x 30 MiB volumes; the rest is headroom.
        let mut store = headroom_store(dir, floor + 90 * MIB, floor);
        store.volume_size_limit.store(30 * MIB, Ordering::Relaxed);
        store.locations[0].original_max_volume_count = 0;

        store.maybe_adjust_volume_max();

        assert_eq!(
            store.locations[0].max_volume_count.load(Ordering::Relaxed),
            3
        );
    }

    // Mirrors Go's TestConfigureVolumeUpdatesSuperblock: configure must leave
    // the .dat header and the .vif both on the new placement.
    #[test]
    fn test_configure_volume_updates_superblock() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut store = make_test_store(&[dir]);

        store
            .add_volume(VolumeId(1), DiskType::HardDrive, &VolumeSpec::default())
            .unwrap();
        assert!(store.unmount_volume(VolumeId(1)).unwrap());

        let rp = ReplicaPlacement::from_string("010").unwrap();
        store.configure_volume(VolumeId(1), rp).unwrap();

        let base = volume_file_name(dir, "", VolumeId(1));
        let vif = load_vif_volume_info(&format!("{}.vif", base)).unwrap();
        assert_eq!(vif.replication, "010");

        let dat = std::fs::read(format!("{}.dat", base)).unwrap();
        let super_block = SuperBlock::from_bytes(&dat).unwrap();
        assert_eq!(super_block.replica_placement, rp);

        assert!(store.configure_volume(VolumeId(2), rp).is_err());
    }

    #[test]
    fn test_mount_volume_by_id_hint_skips_lone_sidecar() {
        // A lone .vif/.idx sidecar (e.g. an EC sidecar whose .ecx is on a
        // sibling disk) must NOT make the collection hint create a phantom
        // empty .dat. The hint is skipped and the directory scan finds nothing.
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut store = make_test_store(&[dir]);

        let base = volume_file_name(dir, "coll", VolumeId(5));
        std::fs::write(format!("{}.vif", base), "{}").unwrap();
        std::fs::write(format!("{}.idx", base), b"").unwrap();
        // No .dat, and the .vif does not reference a remote file.

        let err = store
            .mount_volume_by_id(VolumeId(5), Some("coll"))
            .unwrap_err();
        assert!(matches!(err, VolumeError::Io(ref e)
            if e.kind() == std::io::ErrorKind::NotFound));
        // No phantom .dat was created.
        assert!(!std::path::Path::new(&format!("{}.dat", base)).exists());
        assert!(store.find_volume(VolumeId(5)).is_none());
    }

    #[test]
    fn test_mount_volume_by_id_hint_rejects_traversal_collection() {
        // A collection carrying a parent reference must not route file
        // creation outside the storage directory; the hint is dropped.
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut store = make_test_store(&[dir]);

        let escaped = format!("{}/../evil_5.dat", dir);
        let err = store
            .mount_volume_by_id(VolumeId(5), Some("../evil"))
            .unwrap_err();
        assert!(matches!(err, VolumeError::Io(ref e)
            if e.kind() == std::io::ErrorKind::NotFound));
        assert!(!std::path::Path::new(&escaped).exists());
        assert!(store.find_volume(VolumeId(5)).is_none());
    }

    #[test]
    fn test_mount_volume_by_id_hint_loads_real_volume() {
        // With a real .dat on disk, the collection hint mounts the volume
        // directly without scanning the directory.
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut store = make_test_store(&[dir]);
        store
            .add_volume(
                VolumeId(7),
                DiskType::HardDrive,
                &VolumeSpec {
                    collection: "coll",
                    ..Default::default()
                },
            )
            .unwrap();
        // Write a needle so the volume has real data, then unmount it so the
        // .dat stays on disk but is no longer registered.
        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(0xaa),
            data: b"hint me".to_vec(),
            data_size: 7,
            ..Needle::default()
        };
        store
            .write_volume_needle(VolumeId(7), &mut n, false)
            .unwrap();
        assert!(store.unmount_volume(VolumeId(7)).unwrap());

        store.mount_volume_by_id(VolumeId(7), Some("coll")).unwrap();
        assert!(store.find_volume(VolumeId(7)).is_some());

        let mut got = Needle {
            id: NeedleId(1),
            ..Needle::default()
        };
        let count = store.read_volume_needle(VolumeId(7), &mut got).unwrap();
        assert_eq!(count, 7);
        assert_eq!(got.data, b"hint me");
    }

    /// A commit that fails after its marker leaves the volume closed. It must
    /// not come back on the files the pending swap will replace; a mount
    /// finishes the swap once it can.
    #[cfg(unix)]
    #[test]
    fn test_pending_swap_keeps_volume_out_until_finished() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut store = make_test_store(&[dir]);
        let vid = VolumeId(7);
        store
            .add_volume(vid, DiskType::HardDrive, &VolumeSpec::default())
            .unwrap();
        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(0xaa),
            data: b"kept".to_vec(),
            data_size: 4,
            ..Needle::default()
        };
        store.write_volume_needle(vid, &mut n, false).unwrap();
        let (_, v) = store.find_volume(vid).unwrap();
        v.compact_by_index(0, 0, |_| true).unwrap();
        let file = |ext: &str| v.file_name(ext);
        let cpd = file(".cpd");
        assert!(store.unmount_volume(vid).unwrap());

        std::fs::write(file(".cpc"), b"").unwrap();
        let lock = |ext: &str, mode| {
            let locked = format!("{}/locked", file(ext));
            std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(mode)).unwrap()
        };
        for ext in [".ldb", ".cpldb"] {
            let locked = format!("{}/locked", file(ext));
            std::fs::create_dir_all(&locked).unwrap();
            std::fs::write(format!("{}/f", locked), b"").unwrap();
            lock(ext, 0o500);
            if std::fs::remove_file(format!("{}/f", locked)).is_ok() {
                return; // root ignores the permission
            }
        }

        assert!(store.mount_volume_by_id(vid, None).is_err());
        assert!(store.find_volume(vid).is_none());
        store.locations[0]
            .load_existing_volumes(NeedleMapKind::InMemory)
            .unwrap();
        assert!(store.find_volume(vid).is_none());
        assert!(std::path::Path::new(&file(".cpc")).exists());

        // a .cpldb that stays does not hold up the swap
        lock(".ldb", 0o700);
        store.mount_volume_by_id(vid, None).unwrap();
        lock(".cpldb", 0o700);
        assert!(!std::path::Path::new(&file(".cpc")).exists());
        assert!(!std::path::Path::new(&cpd).exists());
        let mut got = Needle {
            id: NeedleId(1),
            ..Needle::default()
        };
        store.read_volume_needle(vid, &mut got).unwrap();
        assert_eq!(got.data, b"kept");
    }

    /// An .idx beside the .dat keeps serving after --dir.idx names another
    /// directory, so a pending swap has to finish with the .cpx next to it.
    #[test]
    fn test_pending_swap_follows_index_beside_data() {
        for startup in [true, false] {
            let (tmp, idx_tmp) = (TempDir::new().unwrap(), TempDir::new().unwrap());
            let dir = tmp.path().to_str().unwrap();
            let mut store = make_test_store(&[dir]);
            let vid = VolumeId(7);
            store
                .add_volume(vid, DiskType::HardDrive, &VolumeSpec::default())
                .unwrap();
            let needle = |id: u64, data: &[u8]| Needle {
                id: NeedleId(id),
                cookie: Cookie(0xaa),
                data: data.to_vec(),
                data_size: data.len() as u32,
                ..Needle::default()
            };
            store
                .write_volume_needle(vid, &mut needle(1, b"gone"), false)
                .unwrap();
            store
                .write_volume_needle(vid, &mut needle(2, b"kept"), false)
                .unwrap();
            store
                .delete_volume_needle(vid, &mut needle(1, b""), false)
                .unwrap();
            let (_, v) = store.find_volume(vid).unwrap();
            v.compact_by_index(0, 0, |_| true).unwrap();
            let leftovers = [".cpc", ".cpd", ".cpx"].map(|ext| v.file_name(ext));
            std::fs::write(&leftovers[0], b"").unwrap();
            assert!(store.unmount_volume(vid).unwrap());

            let mut store = Store::new(NeedleMapKind::InMemory);
            store.locations.push(
                DiskLocation::new(
                    dir,
                    idx_tmp.path().to_str().unwrap(),
                    10,
                    DiskType::HardDrive,
                    MinFreeSpace::Percent(1.0),
                    Vec::new(),
                )
                .unwrap(),
            );
            if startup {
                store.locations[0]
                    .load_existing_volumes(NeedleMapKind::InMemory)
                    .unwrap();
            } else {
                store.mount_volume_by_id(vid, None).unwrap();
            }

            let mut got = needle(2, b"");
            store
                .read_volume_needle(vid, &mut got)
                .unwrap_or_else(|e| panic!("startup={startup}: {e}"));
            assert_eq!(got.data, b"kept");
            for path in &leftovers {
                assert!(!std::path::Path::new(path).exists(), "{path} left behind");
            }
        }
    }

    #[test]
    fn test_mount_volume_by_id_hint_accepts_double_dot_collection() {
        // A valid collection like "foo..bar" contains ".." but is not a parent
        // reference — volume_file_name joins with "_" so it stays in the dir.
        // The hint must NOT be rejected for it.
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut store = make_test_store(&[dir]);
        store
            .add_volume(
                VolumeId(9),
                DiskType::HardDrive,
                &VolumeSpec {
                    collection: "foo..bar",
                    ..Default::default()
                },
            )
            .unwrap();
        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(0xaa),
            data: b"dots".to_vec(),
            data_size: 4,
            ..Needle::default()
        };
        store
            .write_volume_needle(VolumeId(9), &mut n, false)
            .unwrap();
        assert!(store.unmount_volume(VolumeId(9)).unwrap());

        // The hint is accepted and mounts the volume.
        store
            .mount_volume_by_id(VolumeId(9), Some("foo..bar"))
            .unwrap();
        assert!(store.find_volume(VolumeId(9)).is_some());

        let mut got = Needle {
            id: NeedleId(1),
            ..Needle::default()
        };
        let count = store.read_volume_needle(VolumeId(9), &mut got).unwrap();
        assert_eq!(count, 4);
        assert_eq!(got.data, b"dots");
    }

    #[test]
    fn test_mount_volume_by_id_skips_incomplete_note() {
        // A persisting .note means a VolumeCopy was interrupted; the volume
        // must not mount as live (would expose truncated data). The candidate
        // is skipped and mount returns NotFound.
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut store = make_test_store(&[dir]);
        store
            .add_volume(
                VolumeId(11),
                DiskType::HardDrive,
                &VolumeSpec {
                    collection: "coll",
                    ..Default::default()
                },
            )
            .unwrap();
        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(0xaa),
            data: b"partial".to_vec(),
            data_size: 7,
            ..Needle::default()
        };
        store
            .write_volume_needle(VolumeId(11), &mut n, false)
            .unwrap();
        assert!(store.unmount_volume(VolumeId(11)).unwrap());

        // Simulate an interrupted copy: drop a .note marker.
        let base = volume_file_name(dir, "coll", VolumeId(11));
        std::fs::write(format!("{}.note", base), "interrupted").unwrap();

        // Hint path: skipped because of .note.
        let err = store
            .mount_volume_by_id(VolumeId(11), Some("coll"))
            .unwrap_err();
        assert!(matches!(err, VolumeError::Io(ref e)
            if e.kind() == std::io::ErrorKind::NotFound));
        assert!(store.find_volume(VolumeId(11)).is_none());

        // Fallback path (no hint): also skipped because of .note.
        let err = store.mount_volume_by_id(VolumeId(11), None).unwrap_err();
        assert!(matches!(err, VolumeError::Io(ref e)
            if e.kind() == std::io::ErrorKind::NotFound));
        assert!(store.find_volume(VolumeId(11)).is_none());
    }

    #[test]
    fn test_mount_volume_by_id_fallback_skips_sidecar_finds_real_dat() {
        // A lone sidecar on disk 0 must not hide a real .dat on disk 1.
        // The fallback now iterates all candidates instead of stopping at
        // the first (sidecar-only) match.
        let tmp1 = TempDir::new().unwrap();
        let tmp2 = TempDir::new().unwrap();
        let dir0 = tmp1.path().to_str().unwrap();
        let dir1 = tmp2.path().to_str().unwrap();

        // disk 0: lone .vif sidecar, no .dat, no remote.
        let base0 = volume_file_name(dir0, "coll", VolumeId(13));
        std::fs::write(format!("{}.vif", base0), "{}").unwrap();

        // disk 1: real volume with data.
        let mut store = make_test_store(&[dir0, dir1]);
        store
            .add_volume(
                VolumeId(13),
                DiskType::HardDrive,
                &VolumeSpec {
                    collection: "coll",
                    ..Default::default()
                },
            )
            .unwrap();
        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(0xaa),
            data: b"real".to_vec(),
            data_size: 4,
            ..Needle::default()
        };
        store
            .write_volume_needle(VolumeId(13), &mut n, false)
            .unwrap();
        assert!(store.unmount_volume(VolumeId(13)).unwrap());

        // No hint: the fallback scan finds the sidecar on disk 0 first (skip,
        // no .dat), then the real .dat on disk 1 (mount).
        store.mount_volume_by_id(VolumeId(13), None).unwrap();
        assert!(store.find_volume(VolumeId(13)).is_some());

        let mut got = Needle {
            id: NeedleId(1),
            ..Needle::default()
        };
        let count = store.read_volume_needle(VolumeId(13), &mut got).unwrap();
        assert_eq!(count, 4);
        assert_eq!(got.data, b"real");
    }

    #[cfg(unix)]
    #[test]
    fn test_mount_volume_by_id_continues_past_open_failure() {
        // A create_volume failure on an earlier candidate must not block a
        // valid volume on a later disk. The scan remembers the error and
        // keeps going (matches open_volumes / Go mountVolume).
        use std::os::unix::fs::PermissionsExt;
        use std::sync::atomic::Ordering;
        let tmp1 = TempDir::new().unwrap();
        let tmp2 = TempDir::new().unwrap();
        let dir0 = tmp1.path().to_str().unwrap();
        let dir1 = tmp2.path().to_str().unwrap();

        let mut store = make_test_store(&[dir0, dir1]);

        // Force add_volume onto disk 1 by marking disk 0 as low on space.
        store.locations[0]
            .is_disk_space_low
            .store(true, Ordering::Relaxed);
        store
            .add_volume(
                VolumeId(15),
                DiskType::HardDrive,
                &VolumeSpec {
                    collection: "coll",
                    ..Default::default()
                },
            )
            .unwrap();
        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(0xaa),
            data: b"later".to_vec(),
            data_size: 5,
            ..Needle::default()
        };
        store
            .write_volume_needle(VolumeId(15), &mut n, false)
            .unwrap();
        assert!(store.unmount_volume(VolumeId(15)).unwrap());
        // Clear the low-space flag so mount_volume_by_id considers disk 0.
        store.locations[0]
            .is_disk_space_low
            .store(false, Ordering::Relaxed);

        // disk 0: a .dat that exists but is unreadable (chmod 000). The guard
        // sees dat_exists=true (metadata succeeds, not a dir), but
        // create_volume -> Volume::new -> load fails opening it.
        let base0 = volume_file_name(dir0, "coll", VolumeId(15));
        std::fs::write(format!("{}.dat", base0), b"").unwrap();
        std::fs::set_permissions(
            format!("{}.dat", base0),
            std::fs::Permissions::from_mode(0o000),
        )
        .unwrap();

        // The fallback scan hits disk 0 first (create_volume fails on the
        // unreadable .dat), then disk 1 (succeeds). Mount succeeds from disk 1.
        store.mount_volume_by_id(VolumeId(15), None).unwrap();
        assert!(store.find_volume(VolumeId(15)).is_some());

        let mut got = Needle {
            id: NeedleId(1),
            ..Needle::default()
        };
        let count = store.read_volume_needle(VolumeId(15), &mut got).unwrap();
        assert_eq!(count, 5);
        assert_eq!(got.data, b"later");

        // Restore permissions so TempDir cleanup can remove the file.
        let _ = std::fs::set_permissions(
            format!("{}.dat", base0),
            std::fs::Permissions::from_mode(0o644),
        );
    }

    /// A heartbeat stream's first report reads the volumes, not a status kept
    /// from before the connection: writes landed while no master heard from
    /// the server, and a new leader checks the file ids of a first report
    /// against the ids other masters recorded.
    #[test]
    fn test_first_report_of_a_stream_waits_for_the_volume() {
        use std::time::Duration;

        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut store = make_test_store(&[dir]);
        store
            .add_volume(VolumeId(1), DiskType::HardDrive, &VolumeSpec::default())
            .unwrap();
        let write = |store: &Store, id: u64| {
            let mut n = Needle {
                id: NeedleId(id),
                cookie: Cookie(0xaa),
                data: b"written".to_vec(),
                data_size: 7,
                ..Needle::default()
            };
            store
                .write_volume_needle(VolumeId(1), &mut n, false)
                .unwrap();
        };
        let (_, v) = store.find_volume(VolumeId(1)).unwrap();
        write(&store, 1);
        assert_eq!(v.collect_status().unwrap().file_count, 1);
        write(&store, 2);

        store.reset_volume_reporting();
        let io = v.io_write_for_test();
        let (reported, read) = std::sync::mpsc::channel();
        let held = v.clone();
        std::thread::spawn(move || {
            let _ = reported.send(held.collect_status().unwrap());
        });
        let waited = read.recv_timeout(Duration::from_millis(100)).is_err();
        drop(io);
        assert!(waited, "the first report of the stream did not wait");
        let status = read
            .recv_timeout(Duration::from_secs(5))
            .expect("the first report of the stream never finished");
        assert_eq!(status.file_count, 2);
    }

    #[test]
    fn test_store_read_write_delete() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut store = make_test_store(&[dir]);
        store
            .add_volume(VolumeId(1), DiskType::HardDrive, &VolumeSpec::default())
            .unwrap();

        // Write
        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(0xaa),
            data: b"hello store".to_vec(),
            data_size: 11,
            ..Needle::default()
        };
        let (offset, _size, unchanged) = store
            .write_volume_needle(VolumeId(1), &mut n, false)
            .unwrap();
        assert!(!unchanged);
        assert!(offset > 0);

        // Read
        let mut read_n = Needle {
            id: NeedleId(1),
            ..Needle::default()
        };
        let count = store.read_volume_needle(VolumeId(1), &mut read_n).unwrap();
        assert_eq!(count, 11);
        assert_eq!(read_n.data, b"hello store");

        // Delete
        let mut del_n = Needle {
            id: NeedleId(1),
            cookie: Cookie(0xaa),
            ..Needle::default()
        };
        let deleted = store
            .delete_volume_needle(VolumeId(1), &mut del_n, false)
            .unwrap();
        assert!(deleted.0 > 0);
    }

    #[test]
    fn test_consolidate_volume_index_not_found() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut store = make_test_store(&[dir]);
        let err = store.consolidate_volume_index(VolumeId(9)).unwrap_err();
        assert!(matches!(err, VolumeError::Io(ref e)
            if e.kind() == std::io::ErrorKind::NotFound));
    }

    #[test]
    fn test_consolidate_volume_index_noop_with_separate_idx_dir() {
        let root = TempDir::new().unwrap();
        let data_dir = root.path().join("data");
        let idx_dir = root.path().join("idx");
        std::fs::create_dir_all(&data_dir).unwrap();
        std::fs::create_dir_all(&idx_dir).unwrap();

        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                data_dir.to_str().unwrap(),
                idx_dir.to_str().unwrap(),
                10,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();
        store
            .add_volume(VolumeId(1), DiskType::HardDrive, &VolumeSpec::default())
            .unwrap();
        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(0xaa),
            data: b"co-located".to_vec(),
            data_size: 10,
            ..Needle::default()
        };
        store
            .write_volume_needle(VolumeId(1), &mut n, false)
            .unwrap();

        // add_volume already placed the index in the -dir.idx directory, so
        // consolidation has nothing to move and leaves the volume readable.
        store.consolidate_volume_index(VolumeId(1)).unwrap();
        let idx_file = format!(
            "{}.idx",
            volume_file_name(idx_dir.to_str().unwrap(), "", VolumeId(1))
        );
        assert!(std::path::Path::new(&idx_file).exists());

        let mut got = Needle {
            id: NeedleId(1),
            ..Needle::default()
        };
        let count = store.read_volume_needle(VolumeId(1), &mut got).unwrap();
        assert_eq!(count, 10);
        assert_eq!(got.data, b"co-located");
    }

    #[test]
    fn test_store_multi_location() {
        let tmp1 = TempDir::new().unwrap();
        let tmp2 = TempDir::new().unwrap();
        let dir1 = tmp1.path().to_str().unwrap();
        let dir2 = tmp2.path().to_str().unwrap();

        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir1,
                dir1,
                5,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();
        store
            .add_location(
                dir2,
                dir2,
                5,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();
        assert_eq!(store.max_volume_count(), 10);

        // Add volumes — should go to location with fewest volumes
        store
            .add_volume(VolumeId(1), DiskType::HardDrive, &VolumeSpec::default())
            .unwrap();
        store
            .add_volume(VolumeId(2), DiskType::HardDrive, &VolumeSpec::default())
            .unwrap();

        assert_eq!(store.total_volume_count(), 2);
        // Both locations should have 1 volume each (load-balanced)
        assert_eq!(store.locations[0].volumes_len(), 1);
        assert_eq!(store.locations[1].volumes_len(), 1);
    }

    fn add_spread_test_volume(store: &mut Store, vid: u32, collection: &str) {
        let spec = VolumeSpec {
            collection,
            ..VolumeSpec::default()
        };
        store
            .add_volume(VolumeId(vid), DiskType::HardDrive, &spec)
            .unwrap();
    }

    fn location_of(store: &Store, vid: u32) -> Option<usize> {
        store
            .locations
            .iter()
            .position(|loc| loc.find_volume(VolumeId(vid)).is_some())
    }

    // Mirrors Go's TestAddVolumeSpreadsCollectionOverDisks.
    #[test]
    fn test_add_volume_spreads_collection_over_disks() {
        let tmp1 = TempDir::new().unwrap();
        let tmp2 = TempDir::new().unwrap();
        let mut store =
            make_test_store(&[tmp1.path().to_str().unwrap(), tmp2.path().to_str().unwrap()]);

        add_spread_test_volume(&mut store, 1, "other");
        add_spread_test_volume(&mut store, 2, "other");
        add_spread_test_volume(&mut store, 3, "spread");
        let first = location_of(&store, 3);
        // Leave the disk with the "spread" volume holding fewer volumes overall.
        let other_on_first = if first == Some(1) { 2 } else { 1 };
        store
            .delete_volume(VolumeId(other_on_first), false, false, false)
            .unwrap();

        add_spread_test_volume(&mut store, 4, "spread");
        assert_ne!(location_of(&store, 4), first);
    }

    /// The disk of a creation that does not end may hang: the others come first.
    #[test]
    fn test_add_volume_prefers_disks_without_a_creation_in_progress() {
        let tmp1 = TempDir::new().unwrap();
        let tmp2 = TempDir::new().unwrap();
        let mut store =
            make_test_store(&[tmp1.path().to_str().unwrap(), tmp2.path().to_str().unwrap()]);
        add_spread_test_volume(&mut store, 1, "spread");
        let first = location_of(&store, 1);

        let spec = VolumeSpec {
            collection: "spread",
            ..VolumeSpec::default()
        };
        let in_creation = store
            .place_volume(VolumeId(2), DiskType::HardDrive, &spec)
            .unwrap();
        let place = store
            .locations
            .iter()
            .position(|loc| in_creation.is_on(loc));
        assert_ne!(place, first);
        add_spread_test_volume(&mut store, 3, "spread");
        assert_eq!(location_of(&store, 3), first);

        drop(in_creation);
        add_spread_test_volume(&mut store, 4, "spread");
        assert_ne!(location_of(&store, 4), first);
    }

    // Mirrors Go's TestAddVolumeIgnoresFullVolumesOfCollection.
    #[test]
    fn test_add_volume_ignores_full_volumes_of_collection() {
        let tmp1 = TempDir::new().unwrap();
        let tmp2 = TempDir::new().unwrap();
        let mut store =
            make_test_store(&[tmp1.path().to_str().unwrap(), tmp2.path().to_str().unwrap()]);
        // Every .dat holds at least its superblock, so all volumes are full.
        store.volume_size_limit.store(1, Ordering::Relaxed);

        add_spread_test_volume(&mut store, 1, "spread");
        let full_disk = location_of(&store, 1);
        add_spread_test_volume(&mut store, 2, "other");
        add_spread_test_volume(&mut store, 3, "spread");
        assert_eq!(location_of(&store, 3), full_disk);
    }

    // Mirrors Go's TestAddVolumeIgnoresReadOnlyVolumesOfCollection.
    #[test]
    fn test_add_volume_ignores_read_only_volumes_of_collection() {
        let tmp1 = TempDir::new().unwrap();
        let tmp2 = TempDir::new().unwrap();
        let mut store =
            make_test_store(&[tmp1.path().to_str().unwrap(), tmp2.path().to_str().unwrap()]);

        add_spread_test_volume(&mut store, 1, "spread");
        let writable_disk = location_of(&store, 1);
        add_spread_test_volume(&mut store, 2, "other");
        add_spread_test_volume(&mut store, 3, "spread");
        assert_ne!(location_of(&store, 3), writable_disk);
        store
            .find_volume(VolumeId(3))
            .unwrap()
            .1
            .set_read_only()
            .unwrap();

        // The other disk holds more volumes, but its "spread" volume is read-only.
        add_spread_test_volume(&mut store, 4, "spread");
        assert_ne!(location_of(&store, 4), writable_disk);
    }

    #[test]
    fn test_store_delete_collection() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut store = make_test_store(&[dir]);

        store
            .add_volume(
                VolumeId(1),
                DiskType::HardDrive,
                &VolumeSpec {
                    collection: "pics",
                    ..Default::default()
                },
            )
            .unwrap();
        store
            .add_volume(
                VolumeId(2),
                DiskType::HardDrive,
                &VolumeSpec {
                    collection: "pics",
                    ..Default::default()
                },
            )
            .unwrap();
        store
            .add_volume(
                VolumeId(3),
                DiskType::HardDrive,
                &VolumeSpec {
                    collection: "docs",
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(store.total_volume_count(), 3);

        store.delete_collection("pics").unwrap();
        assert_eq!(store.total_volume_count(), 1);
        assert!(store.has_volume(VolumeId(3)));
    }

    #[test]
    fn test_maybe_adjust_volume_max_reserves_plain_volumes_while_preallocating() {
        let _g = FAKE_DISK_LOCK.lock().unwrap();
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();

        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                dir,
                5,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();
        store
            .add_volume(
                VolumeId(61),
                DiskType::HardDrive,
                &VolumeSpec {
                    collection: "preallocate_case",
                    ..Default::default()
                },
            )
            .unwrap();

        // Room for 2.5 volumes above the 1% floor: the plain volume claims one,
        // leaving one more slot.
        let limit = 1024 * MIB;
        FAKE_ALL.store(100 * limit, Ordering::Relaxed);
        FAKE_FREE.store(limit + limit * 5 / 2, Ordering::Relaxed);
        store.disk_stats_of = fake_disk_stats;
        store.volume_size_limit.store(limit, Ordering::Relaxed);
        store.locations[0].original_max_volume_count = 0;
        store.set_preallocate(true);

        store.maybe_adjust_volume_max();
        assert_eq!(
            store.locations[0].max_volume_count.load(Ordering::Relaxed),
            2
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_unused_space_counts_preallocated_volumes_as_full() {
        const LIMIT: u64 = 1 << 20;
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();

        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                dir,
                2,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();
        for (vid, preallocate) in [(VolumeId(71), LIMIT), (VolumeId(72), 0)] {
            store
                .add_volume(
                    vid,
                    DiskType::HardDrive,
                    &VolumeSpec {
                        collection: "preallocate_case",
                        preallocate,
                        ..Default::default()
                    },
                )
                .unwrap();
        }
        let preallocated = store.find_volume(VolumeId(71)).unwrap().1;
        if preallocated.dat_allocated_size() < LIMIT {
            return; // the filesystem does not support fallocate
        }

        let plain = store.find_volume(VolumeId(72)).unwrap().1;
        let plain_dat = plain.dat_file_size().unwrap();
        // The filesystem may round a small file up to a larger allocation
        // unit, or past LIMIT under an XFS extent size hint.
        let plain_used = plain_dat.max(plain.dat_allocated_size()) + plain.idx_file_size();
        assert_eq!(
            store.locations[0].unused_space(LIMIT),
            LIMIT.saturating_sub(plain_used)
        );
    }

    #[test]
    fn test_maybe_adjust_volume_max_no_dead_zone() {
        // With auto max (original_max_volume_count == 0) and a large volume size
        // limit, a disk with room for at least one volume must not report 0
        // slots. It once did so for disks sized between 1x and 2x the limit,
        // leaving no writable volume and timing out every assign.
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();

        let (_, free) = crate::storage::disk_location::get_disk_stats(dir);
        if free < 4 {
            return; // cannot determine free disk space
        }

        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                dir,
                0, // auto
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();

        // free disk is 1.5x the limit: room for one full volume, less than two.
        let volume_size_limit = free * 2 / 3;
        store
            .volume_size_limit
            .store(volume_size_limit, Ordering::Relaxed);

        store.maybe_adjust_volume_max();

        let max = store.locations[0].max_volume_count.load(Ordering::Relaxed);
        assert!(
            max >= 1,
            "auto-sized disk with room for one volume reported max_volume_count={max}; want >= 1"
        );
    }

    #[test]
    fn test_find_free_location_predicate_prefers_more_capacity_and_skips_low_disk() {
        let tmp1 = TempDir::new().unwrap();
        let dir1 = tmp1.path().to_str().unwrap();
        let tmp2 = TempDir::new().unwrap();
        let dir2 = tmp2.path().to_str().unwrap();

        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir1,
                dir1,
                3,
                DiskType::HardDrive,
                MinFreeSpace::Percent(0.0),
                Vec::new(),
            )
            .unwrap();
        store
            .add_location(
                dir2,
                dir2,
                5,
                DiskType::HardDrive,
                MinFreeSpace::Percent(0.0),
                Vec::new(),
            )
            .unwrap();

        store
            .add_volume(
                VolumeId(71),
                DiskType::HardDrive,
                &VolumeSpec {
                    collection: "find_free_location_case",
                    ..Default::default()
                },
            )
            .unwrap();

        let selected =
            store.find_free_location_predicate(|loc| loc.disk_type == DiskType::HardDrive, None);
        assert_eq!(selected, Some(1));

        store.locations[1]
            .is_disk_space_low
            .store(true, Ordering::Relaxed);

        let selected =
            store.find_free_location_predicate(|loc| loc.disk_type == DiskType::HardDrive, None);
        assert_eq!(selected, Some(0));
    }

    // VolumeCopy picks a disk before deleting the replica it replaces, so only
    // the location actually holding that replica may count its slot as free.
    #[test]
    fn test_find_free_location_predicate_credits_only_the_holding_location() {
        let tmp1 = TempDir::new().unwrap();
        let dir1 = tmp1.path().to_str().unwrap();
        let tmp2 = TempDir::new().unwrap();
        let dir2 = tmp2.path().to_str().unwrap();

        let mut store = Store::new(NeedleMapKind::InMemory);
        for dir in [dir1, dir2] {
            store
                .add_location(
                    dir,
                    dir,
                    1,
                    DiskType::HardDrive,
                    MinFreeSpace::Percent(0.0),
                    Vec::new(),
                )
                .unwrap();
        }
        for vid in [81, 82] {
            store
                .add_volume(VolumeId(vid), DiskType::HardDrive, &VolumeSpec::default())
                .unwrap();
        }
        let loc_of = |vid| store.find_volume(VolumeId(vid)).unwrap().0;
        assert_ne!(loc_of(81), loc_of(82), "fixture must fill both locations");

        let hdd = |loc: &DiskLocation| loc.disk_type == DiskType::HardDrive;
        assert_eq!(store.find_free_location_predicate(hdd, None), None);
        assert_eq!(
            store.find_free_location_predicate(hdd, Some(VolumeId(99))),
            None
        );
        assert_eq!(
            store.find_free_location_predicate(hdd, Some(VolumeId(81))),
            Some(loc_of(81))
        );
        assert_eq!(
            store.find_free_location_predicate(hdd, Some(VolumeId(82))),
            Some(loc_of(82))
        );
    }

    #[test]
    fn test_delete_expired_ec_volumes_removes_expired_entries() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut store = make_test_store(&[dir]);

        std::fs::write(format!("{}/expired_ec_case_9.ec00", dir), b"expired").unwrap();
        // An EC volume needs its .ecx to mount.
        std::fs::write(format!("{}/expired_ec_case_9.ecx", dir), [0u8; 16]).unwrap();
        store.locations[0]
            .mount_ec_shards(VolumeId(9), "expired_ec_case", &[0], "")
            .unwrap();
        store.find_ec_volume_mut(VolumeId(9)).unwrap().expire_at_sec = 1;

        let (ec_shards, deleted) = store.delete_expired_ec_volumes();

        assert!(ec_shards.is_empty());
        assert_eq!(deleted.len(), 1);
        assert_eq!(deleted[0].id, 9);
        assert!(!store.has_ec_volume(VolumeId(9)));
        assert!(!std::path::Path::new(&format!("{}/expired_ec_case_9.ec00", dir)).exists());
    }

    #[test]
    fn test_check_mounted_ec_shards_finds_ghost_and_stale_size() {
        use crate::storage::erasure_coding::ec_shard::{EC_SHARD_GHOST, EC_SHARD_STALE_SIZE};
        use std::collections::HashMap;
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut store = make_test_store(&[dir]);
        std::fs::write(format!("{}/col_42.ecx", dir), [0u8; 16]).unwrap();
        let shard_path = format!("{}/col_42.ec00", dir);
        std::fs::write(&shard_path, b"shard bytes").unwrap();
        store.mount_ec_shards(VolumeId(42), "col", &[0]).unwrap();
        let counts = |ghost: usize, stale: usize| {
            HashMap::from([(EC_SHARD_GHOST, ghost), (EC_SHARD_STALE_SIZE, stale)])
        };
        let check = |store: &Store| Store::check_mounted_ec_shards(&store.ec_shard_disk_checks());
        assert_eq!(check(&store), counts(0, 0));

        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&shard_path)
            .unwrap();
        std::io::Write::write_all(&mut f, b"grown").unwrap();
        drop(f);
        assert_eq!(check(&store), counts(0, 1));

        let replacement = format!("{}.new", shard_path);
        std::fs::write(&replacement, b"shard bytes").unwrap();
        std::fs::rename(&replacement, &shard_path).unwrap();
        assert_eq!(check(&store), counts(1, 0));

        assert!(store.locations[0].reopen_ec_shard(VolumeId(42), 0).unwrap());
        assert_eq!(check(&store), counts(0, 0));

        std::fs::remove_file(&shard_path).unwrap();
        assert_eq!(check(&store), counts(1, 0));
    }

    #[cfg(unix)]
    #[test]
    fn test_check_mounted_ec_shards_finds_an_unreadable_replacement() {
        use crate::storage::erasure_coding::ec_shard::EC_SHARD_GHOST;
        use std::os::unix::fs::PermissionsExt;
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut store = make_test_store(&[dir]);
        std::fs::write(format!("{}/col_42.ecx", dir), [0u8; 16]).unwrap();
        let shard_path = format!("{}/col_42.ec00", dir);
        std::fs::write(&shard_path, b"shard bytes").unwrap();
        store.mount_ec_shards(VolumeId(42), "col", &[0]).unwrap();

        let replacement = format!("{}.new", shard_path);
        std::fs::write(&replacement, b"shard bytes").unwrap();
        std::fs::set_permissions(&replacement, std::fs::Permissions::from_mode(0o000)).unwrap();
        std::fs::rename(&replacement, &shard_path).unwrap();
        let counts = Store::check_mounted_ec_shards(&store.ec_shard_disk_checks());
        assert_eq!(counts[EC_SHARD_GHOST], 1);
    }

    #[test]
    fn test_check_mounted_ec_shards_runs_while_a_writer_holds_the_store() {
        use crate::storage::erasure_coding::ec_shard::EC_SHARD_GHOST;
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut store = make_test_store(&[dir]);
        std::fs::write(format!("{}/col_42.ecx", dir), [0u8; 16]).unwrap();
        let shard_path = format!("{}/col_42.ec00", dir);
        std::fs::write(&shard_path, b"shard bytes").unwrap();
        store.mount_ec_shards(VolumeId(42), "col", &[0]).unwrap();
        let store = std::sync::RwLock::new(store);

        let shards = store.read().unwrap().ec_shard_disk_checks();
        let writer = store.write().unwrap();
        std::fs::remove_file(&shard_path).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || tx.send(Store::check_mounted_ec_shards(&shards)).unwrap());
        let counts = rx.recv_timeout(std::time::Duration::from_secs(10)).unwrap();
        assert_eq!(counts[EC_SHARD_GHOST], 1);
        drop(writer);
    }

    #[test]
    fn test_store_volume_not_found() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let store = make_test_store(&[dir]);

        let mut n = Needle {
            id: NeedleId(1),
            ..Needle::default()
        };
        let err = store.read_volume_needle(VolumeId(99), &mut n);
        assert!(matches!(err, Err(VolumeError::NotFound)));
    }

    #[test]
    fn test_compaction_of_missing_volume_is_volume_not_found() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut store = make_test_store(&[dir]);

        let missing = VolumeId(4242);

        let compact = store.compact_volume(missing, 0, 0, |_| true);
        assert!(
            matches!(compact, Err(VolumeError::VolumeNotFound(v)) if v == missing),
            "{compact:?}"
        );

        let commit = store.commit_compact_volume(missing);
        assert!(
            matches!(commit, Err(VolumeError::VolumeNotFound(v)) if v == missing),
            "{commit:?}"
        );

        let cleanup = store.cleanup_compact_volume(missing);
        assert!(
            matches!(cleanup, Err(VolumeError::VolumeNotFound(v)) if v == missing),
            "{cleanup:?}"
        );

        assert_eq!(
            VolumeError::VolumeNotFound(missing).to_string(),
            "volume id 4242 is not found"
        );
    }

    #[test]
    fn test_compact_then_commit_reclaims_a_deleted_needle() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut store = make_test_store(&[dir]);

        let vid = VolumeId(1);
        store
            .add_volume(vid, DiskType::HardDrive, &VolumeSpec::default())
            .unwrap();

        for i in 1..=3u64 {
            let payload = format!("data-{i}").into_bytes();
            let mut n = Needle {
                id: NeedleId(i),
                cookie: Cookie(i as u32),
                data_size: payload.len() as u32,
                data: payload,
                ..Needle::default()
            };
            store.write_volume_needle(vid, &mut n, true).unwrap();
        }

        let mut del = Needle {
            id: NeedleId(2),
            cookie: Cookie(2),
            ..Needle::default()
        };
        store.delete_volume_needle(vid, &mut del, false).unwrap();

        let size_before = store.find_volume(vid).unwrap().1.dat_file_size().unwrap();

        // preallocate 0, unthrottled, progress fn that never cancels.
        store.compact_volume(vid, 0, 0, |_| true).unwrap();

        let (is_read_only, volume_size) = store.commit_compact_volume(vid).unwrap();
        assert!(!is_read_only);
        assert!(
            volume_size < size_before,
            "compaction must drop the deleted needle: {volume_size} vs {size_before}"
        );

        let (_, v) = store
            .find_volume(vid)
            .expect("the volume stays mounted across a commit");
        assert_eq!(v.file_count(), 2);
        assert_eq!(v.deleted_count(), 0);
        assert_eq!(v.dat_file_size().unwrap(), volume_size);
    }

    /// A volume `vid` holding needle 1, compacted and ready to commit, behind
    /// the store lock the server's handlers use.
    fn store_ready_to_commit(
        dir: &str,
        vid: VolumeId,
        kind: NeedleMapKind,
    ) -> Arc<std::sync::RwLock<Store>> {
        let mut store = make_test_store(&[dir]);
        store.needle_map_kind = kind;
        store
            .add_volume(vid, DiskType::HardDrive, &VolumeSpec::default())
            .unwrap();
        write_test_needle(&mut store, vid, 1, b"live needle");
        store.compact_volume(vid, 0, 0, |_| true).unwrap();
        Arc::new(std::sync::RwLock::new(store))
    }

    /// Commits as the vacuum-commit RPC does: the volume is looked up under
    /// the store guard, which is dropped before the commit takes its locks.
    /// The result comes back on a channel, so a deadlock fails a test by
    /// timing out instead of hanging it.
    fn commit_like_the_rpc(
        store: Arc<std::sync::RwLock<Store>>,
        vid: VolumeId,
    ) -> std::sync::mpsc::Receiver<Result<(), VolumeError>> {
        let (committed, result) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let (_, vol) = store.read().unwrap().find_volume(vid).unwrap();
            let claim = vol.claim_compaction();
            let _sync_guard = vol.data_file_sync_lock().lock().unwrap();
            let _lease = vol.instance().write_lock();
            let _ = committed.send(claim.and_then(|claim| vol.commit_compact_held(&claim)));
        });
        result
    }

    /// Holds the next commit of `vid` inside its swap window, where the needle
    /// map is closed, until the returned sender is used.
    fn hold_commit_in_swap_window(
        vid: VolumeId,
    ) -> (
        crate::storage::volume::commit_swap_hook::Registration,
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::Sender<()>,
    ) {
        let (entered, in_window) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let released = std::sync::Mutex::new(released);
        let entered = std::sync::Mutex::new(entered);
        let hook = crate::storage::volume::commit_swap_hook::register(vid, move || {
            entered.lock().unwrap().send(()).unwrap();
            released.lock().unwrap().recv().unwrap();
        });
        (hook, in_window, release)
    }

    /// Plans and reads needle 1 of `vid` on another thread, and returns once
    /// the plan holds the volume handle, so a timed check cannot pass on a
    /// late start.
    fn plan_in_background(
        store: &Arc<std::sync::RwLock<Store>>,
        vid: VolumeId,
    ) -> std::sync::mpsc::Receiver<Result<Vec<u8>, VolumeError>> {
        let (_, vol) = store.read().unwrap().find_volume(vid).unwrap();
        let handles = Arc::strong_count(&vol);
        let (planned, plan) = std::sync::mpsc::channel();
        let reader = store.clone();
        std::thread::spawn(move || {
            let mut n = Needle {
                id: NeedleId(1),
                cookie: Cookie(1),
                ..Needle::default()
            };
            let read = Store::needle_read_plan(&reader, vid, NeedleId(1), false)
                .and_then(|mut plan| plan.read_full(&mut n))
                .map(|()| n.data);
            let _ = planned.send(read);
        });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while Arc::strong_count(&vol) == handles {
            assert!(
                std::time::Instant::now() < deadline,
                "the plan never looked up the volume"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        plan
    }

    /// A GET planned while a vacuum commit has the needle map closed waits for
    /// the commit, as Go's readNeedle does, instead of answering NotFound for a
    /// live needle.
    fn check_read_plan_waits_out_a_commit_swap_window(kind: NeedleMapKind, vid: VolumeId) {
        let tmp = TempDir::new().unwrap();
        let store = store_ready_to_commit(tmp.path().to_str().unwrap(), vid, kind);
        let (_hook, in_window, release) = hold_commit_in_swap_window(vid);
        let commit = commit_like_the_rpc(store.clone(), vid);
        in_window
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the commit never reached its swap window");

        let plan = plan_in_background(&store, vid);
        if let Ok(early) = plan.recv_timeout(std::time::Duration::from_millis(300)) {
            release.send(()).unwrap();
            panic!("planned during the swap window instead of waiting: {early:?}");
        }

        release.send(()).unwrap();
        commit
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the commit never finished")
            .unwrap();
        let after = plan
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the plan still waits after the commit finished");
        assert_eq!(after.unwrap(), b"live needle");
    }

    #[test]
    fn test_read_plan_waits_out_a_commit_swap_window_in_memory() {
        check_read_plan_waits_out_a_commit_swap_window(NeedleMapKind::InMemory, VolumeId(81));
    }

    #[test]
    fn test_read_plan_waits_out_a_commit_swap_window_redb() {
        check_read_plan_waits_out_a_commit_swap_window(NeedleMapKind::Redb, VolumeId(83));
    }

    /// The heartbeat reads every volume of the server in turn, so while a
    /// commit holds the volume it reports the status the commit started from,
    /// rather than an empty volume or one it has to wait out the reload for.
    #[test]
    fn test_status_during_a_commit_is_the_status_it_started_from() {
        let vid = VolumeId(1365);
        let tmp = TempDir::new().unwrap();
        let store =
            store_ready_to_commit(tmp.path().to_str().unwrap(), vid, NeedleMapKind::InMemory);
        let (_, vol) = store.read().unwrap().find_volume(vid).unwrap();
        let before = vol.collect_status().unwrap();
        assert_eq!(before.file_count, 1);
        let footprint = vol.disk_footprint().unwrap();
        let (_hook, in_window, release) = hold_commit_in_swap_window(vid);
        let commit = commit_like_the_rpc(store.clone(), vid);
        in_window
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the commit never reached its swap window");

        let during = vol.collect_status().unwrap();
        let footprint_during = vol.disk_footprint().unwrap();
        let size_during = vol.dat_file_size_if_known();
        release.send(()).unwrap();
        commit
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the commit never finished")
            .unwrap();
        assert_eq!(during, before);
        assert_eq!(footprint_during, footprint);
        assert_eq!(size_during, Some(before.dat_file_size));
        let after = vol.collect_status().unwrap();
        assert_eq!(after.file_count, 1);
        assert!(after.dat_file_size > 0);
    }

    /// A plan on a handle an unmount closed looks the volume up again and
    /// reads the remounted volume.
    #[test]
    fn test_read_plan_retries_a_handle_closed_by_a_remount() {
        let tmp = TempDir::new().unwrap();
        let vid = VolumeId(1);
        let mut store = make_test_store(&[tmp.path().to_str().unwrap()]);
        store
            .add_volume(vid, DiskType::HardDrive, &VolumeSpec::default())
            .unwrap();
        write_test_needle(&mut store, vid, 1, b"live needle");
        let (_, stale) = store.find_volume(vid).unwrap();
        assert!(store.unmount_volume(vid).unwrap());
        store.mount_volume(vid, "", 0).unwrap();

        let mut stale = Some(stale);
        let mut plan = Store::plan_on_open_handle(
            || match stale.take() {
                Some(vol) => Ok(vol),
                None => store
                    .find_volume(vid)
                    .map(|(_, vol)| vol)
                    .ok_or(VolumeError::NotFound),
            },
            NeedleId(1),
            false,
        )
        .unwrap();
        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(1),
            ..Needle::default()
        };
        plan.read_full(&mut n).unwrap();
        assert_eq!(n.data, b"live needle");
    }

    /// A plan waiting for a commit holds no store guard, so a store writer
    /// finishes while the commit is still in its swap window.
    #[test]
    fn test_read_plan_waiting_on_a_commit_does_not_block_a_store_writer() {
        let tmp = TempDir::new().unwrap();
        let vid = VolumeId(82);
        let store =
            store_ready_to_commit(tmp.path().to_str().unwrap(), vid, NeedleMapKind::InMemory);
        let (_hook, in_window, release) = hold_commit_in_swap_window(vid);
        let commit = commit_like_the_rpc(store.clone(), vid);
        in_window
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the commit never reached its swap window");

        let plan = plan_in_background(&store, vid);
        let (wrote, written) = std::sync::mpsc::channel();
        let writer = store.clone();
        std::thread::spawn(move || {
            let _guard = writer.write().unwrap();
            let _ = wrote.send(());
        });
        let writer_done = written.recv_timeout(std::time::Duration::from_secs(10));
        let planned_early = plan.try_recv().is_ok();
        release.send(()).unwrap();
        writer_done.expect("a store writer waited on the commit");
        assert!(!planned_early, "planned during the swap window");

        let committed = commit
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the commit never finished");
        assert!(committed.is_ok(), "{committed:?}");
        let after = plan
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the plan still waits after the commit finished");
        assert_eq!(after.unwrap(), b"live needle");
    }

    fn write_test_needle(store: &mut Store, vid: VolumeId, id: u64, data: &[u8]) {
        let mut n = Needle {
            id: NeedleId(id),
            cookie: Cookie(id as u32),
            data_size: data.len() as u32,
            data: data.to_vec(),
            ..Needle::default()
        };
        store.write_volume_needle(vid, &mut n, true).unwrap();
    }

    fn read_test_needle(store: &Store, vid: VolumeId, id: u64) -> Result<Vec<u8>, VolumeError> {
        let mut n = Needle {
            id: NeedleId(id),
            cookie: Cookie(id as u32),
            ..Needle::default()
        };
        store.read_volume_needle(vid, &mut n)?;
        Ok(n.data)
    }

    /// While a compaction copy runs off the store lock, nothing may pull the
    /// volume's files out from under it or start a second copy into .cpd.
    #[test]
    fn test_compaction_in_flight_guards_the_volume() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let other = TempDir::new().unwrap();
        let mut store = make_test_store(&[dir]);
        let vid = VolumeId(1);
        store
            .add_volume(vid, DiskType::HardDrive, &VolumeSpec::default())
            .unwrap();
        for i in 1..=3u64 {
            write_test_needle(&mut store, vid, i, format!("data-{i}").as_bytes());
        }
        let revision = {
            let (_, v) = store.find_volume(vid).unwrap();
            v.super_block().compaction_revision
        };

        let job = store
            .begin_compact_volume(vid, 0)
            .unwrap()
            .expect("the first compaction claims the volume");

        assert!(store.begin_compact_volume(vid, 0).unwrap().is_none());
        assert!(store.unmount_volume(vid).is_err());
        assert!(store.delete_volume(vid, false, false, false).is_err());
        assert!(store.delete_collection("").is_err());
        assert!(store.cleanup_compact_volume(vid).is_err());
        let (_, v) = store.find_volume(vid).unwrap();
        assert!(v.relocate_index_to(other.path().to_str().unwrap()).is_err());
        assert!(store.commit_compact_volume(vid).is_err());
        assert!(store.compact_volume(vid, 0, 0, |_| true).is_err());

        let (_, v) = store.find_volume(vid).expect("still mounted");
        assert!(v.is_compacting());
        assert_eq!(v.super_block().compaction_revision, revision);

        job.run(|_| true).unwrap();
        assert!(!store.find_volume(vid).unwrap().1.is_compacting());
        store.commit_compact_volume(vid).unwrap();
        let (_, v) = store.find_volume(vid).unwrap();
        assert_eq!(v.super_block().compaction_revision, revision + 1);
        assert!(store.unmount_volume(vid).unwrap());
    }

    /// Leaves volume 5 in `dir` as an encode that did not get to delete it
    /// does: shards, and a .dat that is `grown` bytes over what was encoded.
    fn encode_and_keep_the_source(dir: &str, grown: u64) {
        use crate::storage::erasure_coding::ec_encoder::write_ec_files;
        use crate::storage::volume::{VifEcShardConfig, VifVolumeInfo};
        let vid = VolumeId(5);
        let base = crate::storage::volume::volume_file_name(dir, "", vid);
        let mut store = make_test_store(&[dir]);
        store
            .add_volume(vid, DiskType::HardDrive, &VolumeSpec::default())
            .unwrap();
        write_test_needle(&mut store, vid, 1, b"encoded");
        assert!(store.unmount_volume(vid).unwrap());
        let block_size = write_ec_files(dir, dir, "", vid, 10, 4).unwrap();
        let dat = std::fs::OpenOptions::new()
            .write(true)
            .open(format!("{base}.dat"))
            .unwrap();
        let dat_size = dat.metadata().unwrap().len();
        let info = VifVolumeInfo {
            version: 3,
            dat_file_size: dat_size as i64,
            ec_shard_config: Some(VifEcShardConfig {
                data_shards: 10,
                parity_shards: 4,
                encode_ts_ns: 1,
                block_size,
            }),
            ..Default::default()
        };
        save_vif_volume_info(&format!("{base}.vif"), &info).unwrap();
        dat.set_len(dat_size + grown).unwrap();
    }

    /// An encode makes the shards of a volume and deletes the volume at the
    /// end. If the server is started again between the two, it loads the shards
    /// only. A .dat of another size is not the source of the shards.
    #[test]
    fn test_delete_volume_beside_the_shards_made_from_it() {
        for (grown, deleted) in [(0, true), (8, false)] {
            let tmp = TempDir::new().unwrap();
            let dir = tmp.path().to_str().unwrap();
            let vid = VolumeId(5);
            let base = crate::storage::volume::volume_file_name(dir, "", vid);
            encode_and_keep_the_source(dir, grown);

            let mut store = make_test_store(&[dir]);
            assert!(store.find_volume(vid).is_none() && store.find_ec_volume(vid).is_some());
            let result = store.delete_volume(vid, false, false, false);
            assert_eq!(result.is_ok(), deleted, "{result:?}");
            for ext in [".dat", ".idx"] {
                let there = std::path::Path::new(&format!("{base}{ext}")).exists();
                assert_eq!(there, !deleted, "{ext}");
            }
            assert!(std::path::Path::new(&format!("{base}.vif")).exists());
            let ec_volume = store.find_ec_volume(vid).unwrap();
            let needle = ec_volume.read_ec_shard_needle(NeedleId(1)).unwrap();
            assert_eq!(needle.unwrap().data, b"encoded");
        }
    }

    /// The loaded copy on one disk is not all that a delete of the volume
    /// removes.
    #[test]
    fn test_delete_volume_also_removes_the_source_beside_shards_on_another_disk() {
        let loaded = TempDir::new().unwrap();
        let hidden = TempDir::new().unwrap();
        let loaded_dir = loaded.path().to_str().unwrap();
        let hidden_dir = hidden.path().to_str().unwrap();
        let vid = VolumeId(5);
        make_test_store(&[loaded_dir])
            .add_volume(vid, DiskType::HardDrive, &VolumeSpec::default())
            .unwrap();
        encode_and_keep_the_source(hidden_dir, 0);
        let dat = crate::storage::volume::volume_file_name(hidden_dir, "", vid) + ".dat";

        let mut store = make_test_store(&[loaded_dir, hidden_dir]);
        assert!(store.find_volume(vid).is_some() && store.find_ec_volume(vid).is_some());
        store.delete_volume(vid, false, false, false).unwrap();
        assert!(store.find_volume(vid).is_none());
        assert!(!std::path::Path::new(&dat).exists());
        assert!(store.find_ec_volume(vid).is_some());
    }

    /// The .dat stays while the index disk refuses, so that the delete can be
    /// repeated.
    #[cfg(unix)]
    #[test]
    fn test_delete_volume_beside_its_shards_again_after_the_index_disk_refused() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = TempDir::new().unwrap();
        let idx_tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let idx_dir = idx_tmp.path().to_str().unwrap();
        let vid = VolumeId(5);
        let base = crate::storage::volume::volume_file_name(dir, "", vid);
        let idx = crate::storage::volume::volume_file_name(idx_dir, "", vid) + ".idx";
        encode_and_keep_the_source(dir, 0);
        std::fs::rename(format!("{base}.idx"), &idx).unwrap();
        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                idx_dir,
                10,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();
        assert!(store.find_volume(vid).is_none() && store.find_ec_volume(vid).is_some());

        let mode = |mode| {
            std::fs::set_permissions(idx_dir, std::fs::Permissions::from_mode(mode)).unwrap()
        };
        mode(0o555);
        if std::fs::write(idx_tmp.path().join("probe"), b"").is_ok() {
            mode(0o755);
            eprintln!("directory permissions are not enforced here");
            return;
        }
        let refused = store.delete_volume(vid, false, false, false);
        mode(0o755);
        assert!(refused.is_err(), "{refused:?}");
        assert!(std::path::Path::new(&format!("{base}.dat")).exists());

        store.delete_volume(vid, false, false, false).unwrap();
        assert!(!std::path::Path::new(&format!("{base}.dat")).exists());
        assert!(!std::path::Path::new(&idx).exists());
    }

    /// A .dat that cannot be unlinked loads again on restart, so the delete
    /// must fail and leave the volume registered rather than report it gone.
    #[cfg(unix)]
    #[test]
    fn test_delete_volume_fails_when_dat_cannot_be_removed() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut store = make_test_store(&[dir]);
        let vid = VolumeId(5);
        store
            .add_volume(vid, DiskType::HardDrive, &VolumeSpec::default())
            .unwrap();
        write_test_needle(&mut store, vid, 1, b"keep");
        let dat_path = store.find_volume(vid).unwrap().1.file_name(".dat");

        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o555)).unwrap();
        let probe = tmp.path().join("probe");
        if std::fs::write(&probe, b"").is_ok() {
            std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o755)).unwrap();
            eprintln!("directory permissions are not enforced here");
            return;
        }
        let failed = store.delete_volume(vid, false, false, false);
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(
            failed.is_err(),
            "delete reported success with the .dat on disk"
        );
        assert!(std::path::Path::new(&dat_path).exists());
        let (_, v) = store
            .find_volume(vid)
            .expect("failed delete unregistered the volume");
        assert!(v.is_read_only());
        assert!(v.unavailable_error().is_some());
        let mut n = Needle {
            id: NeedleId(2),
            cookie: Cookie(2),
            data_size: 1,
            data: b"x".to_vec(),
            ..Needle::default()
        };
        assert!(store.write_volume_needle(vid, &mut n, true).is_err());
        assert!(read_test_needle(&store, vid, 1).is_err());

        store.delete_volume(vid, false, false, false).unwrap();
        assert!(store.find_volume(vid).is_none());
        for ext in [".dat", ".idx", ".vif"] {
            let base = volume_file_name(dir, "", vid);
            assert!(
                !std::path::Path::new(&format!("{base}{ext}")).exists(),
                "{ext} survived"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn test_delete_collection_goes_on_past_a_disk_it_cannot_remove() {
        use std::os::unix::fs::PermissionsExt;
        let tmp1 = TempDir::new().unwrap();
        let tmp2 = TempDir::new().unwrap();
        let dir1 = tmp1.path().to_str().unwrap();
        let mut store = make_test_store(&[dir1, tmp2.path().to_str().unwrap()]);
        add_spread_test_volume(&mut store, 1, "books");
        add_spread_test_volume(&mut store, 2, "books");
        let (stuck, other) = if location_of(&store, 1) == Some(0) {
            (1, 2)
        } else {
            (2, 1)
        };
        assert_eq!(location_of(&store, other), Some(1));

        std::fs::set_permissions(dir1, std::fs::Permissions::from_mode(0o555)).unwrap();
        if std::fs::write(tmp1.path().join("probe"), b"").is_ok() {
            std::fs::set_permissions(dir1, std::fs::Permissions::from_mode(0o755)).unwrap();
            eprintln!("directory permissions are not enforced here");
            return;
        }
        let failed = store.delete_collection("books");
        std::fs::set_permissions(dir1, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(failed.is_err());
        assert!(store.has_volume(VolumeId(stuck)));
        assert!(
            !store.has_volume(VolumeId(other)),
            "a failing disk stopped the delete on the next one"
        );
    }

    /// Writes, overwrites and deletes that land while the copy is parked
    /// off the store lock must all survive the commit via makeup_diff.
    fn check_writes_during_compaction_survive_commit(kind: NeedleMapKind) {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut store = Store::new(kind);
        store
            .add_location(
                dir,
                dir,
                10,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();
        let vid = VolumeId(1);
        store
            .add_volume(vid, DiskType::HardDrive, &VolumeSpec::default())
            .unwrap();
        let (_, v) = store.find_volume(vid).unwrap();
        assert_eq!(
            v.live_meta_idx_size_for_test().is_some(),
            kind == NeedleMapKind::Redb
        );
        for i in 1..=6u64 {
            write_test_needle(&mut store, vid, i, format!("data-{i}").as_bytes());
        }
        let mut del = Needle {
            id: NeedleId(2),
            cookie: Cookie(2),
            ..Needle::default()
        };
        store.delete_volume_needle(vid, &mut del, false).unwrap();
        let revision = {
            let (_, v) = store.find_volume(vid).unwrap();
            v.super_block().compaction_revision
        };

        let job = store.begin_compact_volume(vid, 0).unwrap().unwrap();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let copy = std::thread::spawn(move || {
            job.run(move |_| {
                let _ = entered_tx.send(());
                let _ = release_rx.recv();
                true
            })
        });
        entered_rx.recv().unwrap();

        write_test_needle(&mut store, vid, 99, b"late-write");
        write_test_needle(&mut store, vid, 3, b"overwritten");
        let mut del = Needle {
            id: NeedleId(4),
            cookie: Cookie(4),
            ..Needle::default()
        };
        store.delete_volume_needle(vid, &mut del, false).unwrap();

        drop(release_tx);
        copy.join().unwrap().unwrap();
        store.commit_compact_volume(vid).unwrap();

        let (_, v) = store.find_volume(vid).unwrap();
        assert_eq!(v.super_block().compaction_revision, revision + 1);
        assert_eq!(read_test_needle(&store, vid, 99).unwrap(), b"late-write");
        assert_eq!(read_test_needle(&store, vid, 3).unwrap(), b"overwritten");
        assert!(read_test_needle(&store, vid, 4).is_err());
        assert!(read_test_needle(&store, vid, 2).is_err());
        for i in [1u64, 5, 6] {
            assert_eq!(
                read_test_needle(&store, vid, i).unwrap(),
                format!("data-{i}").as_bytes()
            );
        }
    }

    #[test]
    fn test_writes_during_compaction_survive_commit_in_memory() {
        check_writes_during_compaction_survive_commit(NeedleMapKind::InMemory);
    }

    #[test]
    fn test_writes_during_compaction_survive_commit_redb() {
        check_writes_during_compaction_survive_commit(NeedleMapKind::Redb);
    }

    /// Build a Store with N HDD disk locations under a single TempDir.
    /// Returns the store and the TempDir guard so callers keep the dirs
    /// alive for the test's lifetime.
    fn make_ec_target_test_store(numdirs: usize) -> (Store, TempDir) {
        let tmp = TempDir::new().unwrap();
        let mut store = Store::new(NeedleMapKind::InMemory);
        for i in 0..numdirs {
            let path = tmp.path().join(format!("data{}", i));
            std::fs::create_dir_all(&path).unwrap();
            store
                .add_location(
                    path.to_str().unwrap(),
                    path.to_str().unwrap(),
                    100,
                    DiskType::HardDrive,
                    MinFreeSpace::Percent(0.0),
                    Vec::new(),
                )
                .unwrap();
        }
        (store, tmp)
    }

    /// Reproduces the placement half of seaweedfs/seaweedfs#9212. After
    /// `ec.rebuild`'s first VolumeEcShardsCopy lands `.ecx` on disk N,
    /// subsequent shards arrive with `CopyEcxFile=false` and rely on
    /// auto-select. Without an on-disk check, `has_ec_volume` returns
    /// false (no mount yet) and the fallback picks "any HDD with free
    /// space" — splitting shards from their index files across disks.
    /// `find_ec_shard_target_location` must pin to the `.ecx`-owning
    /// disk via the on-disk check.
    #[test]
    fn test_find_ec_shard_target_location_pins_to_ecx_on_disk() {
        let (store, _tmp) = make_ec_target_test_store(3);
        let collection = "grafana-loki";
        let vid = VolumeId(1093);

        // Drop a sealed .ecx onto disk 2. Nothing is mounted yet — this
        // is the state right after the first VolumeEcShardsCopy with
        // CopyEcxFile=true and before any VolumeEcShardsMount has run.
        let base = volume_file_name(&store.locations[2].idx_directory, collection, vid);
        std::fs::write(format!("{}.ecx", base), vec![0u8; 20]).unwrap();

        let got = store.find_ec_shard_target_location(collection, vid, 10, "", &[]);
        assert_eq!(
            got,
            Some(2),
            "placement leaked off the .ecx-owning disk; got {:?}",
            got,
        );
    }

    /// A volume whose `.vif` declares a custom EC ratio must feed its own
    /// data-shard count into the free-slot maths — not the build default —
    /// wherever the `.vif` happens to sit. With no `.vif` anywhere (a
    /// brand-new volume mid-ec.rebuild) the answer is the default.
    #[test]
    fn test_lookup_ec_data_shards_reads_vif_on_any_disk() {
        use crate::storage::erasure_coding::ec_shard::DATA_SHARDS_COUNT;

        let (store, _tmp) = make_ec_target_test_store(3);
        let collection = "custom-ratio";
        let vid = VolumeId(4242);

        assert_eq!(
            store.lookup_ec_data_shards(collection, vid),
            DATA_SHARDS_COUNT as u32,
            "no .vif anywhere must answer the default"
        );

        // A 6+2 .vif lands on disk 2 only — the rebuild staging disk.
        let base = volume_file_name(&store.locations[2].directory, collection, vid);
        std::fs::write(
            format!("{}.vif", base),
            br#"{"ecShardConfig":{"dataShards":6,"parityShards":2}}"#,
        )
        .unwrap();

        assert_eq!(store.lookup_ec_data_shards(collection, vid), 6);
    }

    /// Deleting a disk's last shard removes that disk's now-orphaned `.ecsum`;
    /// a disk this delete never changed keeps its sidecar. Disk 0 models
    /// ec.rebuild's index-prep state (`.ecsum` landed, no shards yet) — an
    /// unrelated shard delete must not strip its just-copied protection.
    #[test]
    fn test_delete_ec_shards_sidecar_gated_on_local_delete() {
        let (mut store, _tmp) = make_ec_target_test_store(2);
        let collection = "c";
        let vid = VolumeId(7);

        let base0 = volume_file_name(&store.locations[0].directory, collection, vid);
        let base1 = volume_file_name(&store.locations[1].directory, collection, vid);
        std::fs::write(format!("{}.ecsum", base0), b"x").unwrap();
        std::fs::write(format!("{}.ec00", base1), b"x").unwrap();
        std::fs::write(format!("{}.ec01", base1), b"x").unwrap();
        std::fs::write(format!("{}.ecsum", base1), b"x").unwrap();

        // Disk 1 still has .ec01 afterwards: both sidecars survive.
        store.delete_ec_shards(vid, collection, &[0]).unwrap();
        assert!(std::path::Path::new(&format!("{}.ecsum", base0)).exists());
        assert!(std::path::Path::new(&format!("{}.ecsum", base1)).exists());

        // Disk 1's last shard goes: its sidecar is orphaned and removed, but
        // disk 0 was never touched by either delete and keeps its sidecar.
        store.delete_ec_shards(vid, collection, &[1]).unwrap();
        assert!(!std::path::Path::new(&format!("{}.ec01", base1)).exists());
        assert!(
            !std::path::Path::new(&format!("{}.ecsum", base1)).exists(),
            "orphaned sidecar should be removed with the disk's last shard"
        );
        assert!(
            std::path::Path::new(&format!("{}.ecsum", base0)).exists(),
            "a delete that removed nothing on this disk must not strip its sidecar"
        );
    }

    /// With one -dir.idx shared by every location, emptying disk 0 must not
    /// remove the idx-base sidecar while disk 1 still holds shards; it goes
    /// only when the last location sharing the idx dir is emptied too.
    #[test]
    fn test_delete_ec_shards_preserves_shared_idx_sidecar() {
        let tmp = TempDir::new().unwrap();
        let idx = tmp.path().join("idx");
        std::fs::create_dir_all(&idx).unwrap();
        let mut store = Store::new(NeedleMapKind::InMemory);
        for i in 0..2 {
            let path = tmp.path().join(format!("data{}", i));
            std::fs::create_dir_all(&path).unwrap();
            store
                .add_location(
                    path.to_str().unwrap(),
                    idx.to_str().unwrap(),
                    100,
                    DiskType::HardDrive,
                    MinFreeSpace::Percent(0.0),
                    Vec::new(),
                )
                .unwrap();
        }
        let collection = "c";
        let vid = VolumeId(7);

        let base0 = volume_file_name(&store.locations[0].directory, collection, vid);
        let base1 = volume_file_name(&store.locations[1].directory, collection, vid);
        let idx_base = volume_file_name(&store.locations[0].idx_directory, collection, vid);
        std::fs::write(format!("{}.ec00", base0), b"x").unwrap();
        std::fs::write(format!("{}.ec01", base1), b"x").unwrap();
        std::fs::write(format!("{}.ecsum", idx_base), b"x").unwrap();

        store.delete_ec_shards(vid, collection, &[0]).unwrap();
        assert!(
            std::path::Path::new(&format!("{}.ecsum", idx_base)).exists(),
            "shared idx sidecar must survive while a sibling disk still has shards"
        );

        store.delete_ec_shards(vid, collection, &[1]).unwrap();
        assert!(
            !std::path::Path::new(&format!("{}.ecsum", idx_base)).exists(),
            "shared idx sidecar should go with the last location's last shard"
        );
    }

    /// When the node's last shard goes, a shard-only disk also drops its stale
    /// .vif (Go removeEcSharedIndexFiles); a disk with a live .idx still hosts
    /// the source volume and keeps its .vif.
    #[test]
    fn test_delete_ec_shards_vif_removal_gated_on_idx() {
        let (mut store, _tmp) = make_ec_target_test_store(2);
        let collection = "c";
        let vid = VolumeId(7);
        let base0 = volume_file_name(&store.locations[0].directory, collection, vid);
        let base1 = volume_file_name(&store.locations[1].directory, collection, vid);
        std::fs::write(format!("{}.ec00", base0), b"x").unwrap();
        std::fs::write(format!("{}.vif", base0), b"x").unwrap();
        std::fs::write(format!("{}.ec01", base1), b"x").unwrap();
        std::fs::write(format!("{}.vif", base1), b"x").unwrap();
        std::fs::write(format!("{}.idx", base1), b"x").unwrap();

        store.delete_ec_shards(vid, collection, &[0, 1]).unwrap();

        assert!(
            !std::path::Path::new(&format!("{}.vif", base0)).exists(),
            "shard-only disk should drop its stale .vif with the node's last shard"
        );
        assert!(
            std::path::Path::new(&format!("{}.vif", base1)).exists(),
            "a disk with a live .idx keeps its .vif"
        );
    }

    /// Deleting a shard removes its staged 2PC generations (<name>.v<N>) too:
    /// a shard evicted off a disk leaves nothing (Go
    /// deleteEcShardIdsForEachLocation).
    #[test]
    fn test_delete_ec_shards_removes_staged_generations() {
        let (mut store, _tmp) = make_ec_target_test_store(1);
        let collection = "c";
        let vid = VolumeId(7);
        let base = volume_file_name(&store.locations[0].directory, collection, vid);
        std::fs::write(format!("{}.ec00", base), b"x").unwrap();
        std::fs::write(format!("{}.ec05", base), b"x").unwrap();
        std::fs::write(format!("{}.ec05.v2", base), b"x").unwrap();
        std::fs::write(format!("{}.ecx", base), b"x").unwrap();

        store.delete_ec_shards(vid, collection, &[5]).unwrap();

        assert!(!std::path::Path::new(&format!("{}.ec05", base)).exists());
        assert!(
            !std::path::Path::new(&format!("{}.ec05.v2", base)).exists(),
            "staged generations of a deleted shard must go with it"
        );
        assert!(std::path::Path::new(&format!("{}.ec00", base)).exists());
        assert!(
            std::path::Path::new(&format!("{}.ecx", base)).exists(),
            "index must survive while shards remain"
        );
    }

    /// An already-mounted EC volume on disk 1 must win over a stray
    /// `.ecx` on disk 2. Protects the post-startup steady state from
    /// being perturbed by leftover index files from a prior failed move.
    #[test]
    fn test_find_ec_shard_target_location_prefers_mounted_over_ecx() {
        let (mut store, _tmp) = make_ec_target_test_store(3);
        let collection = "grafana-loki";
        let vid = VolumeId(2222);

        // Mount an EC shard on disk 1 so has_ec_volume returns true.
        std::fs::write(
            format!(
                "{}/{}_{}.ec00",
                store.locations[1].directory, collection, vid.0
            ),
            b"shard data",
        )
        .unwrap();
        std::fs::write(
            format!(
                "{}/{}_{}.ecx",
                store.locations[1].directory, collection, vid.0
            ),
            vec![0u8; 20],
        )
        .unwrap();
        store.locations[1]
            .mount_ec_shards(vid, collection, &[0], "")
            .unwrap();

        // Stray .ecx on disk 2 must not win.
        let base = volume_file_name(&store.locations[2].idx_directory, collection, vid);
        std::fs::write(format!("{}.ecx", base), vec![0u8; 20]).unwrap();

        let got = store.find_ec_shard_target_location(collection, vid, 10, "", &[]);
        assert_eq!(
            got,
            Some(1),
            "expected the mounted disk to win; got {:?}",
            got
        );
    }

    /// Cold-volume case: no mount, no `.ecx` anywhere on this server.
    /// Selection should still fall through to an HDD fallback.
    #[test]
    fn test_find_ec_shard_target_location_falls_through_to_hdd_when_nothing_matches() {
        let (store, _tmp) = make_ec_target_test_store(2);
        let got = store.find_ec_shard_target_location("grafana-loki", VolumeId(3333), 10, "", &[]);
        assert!(got.is_some(), "expected an HDD fallback");
        assert_eq!(store.locations[got.unwrap()].disk_type, DiskType::HardDrive);
    }

    /// `MaxVolumeCount=0` is the "unlimited disk" sentinel. The previous
    /// formula returned a negative free count for unlimited disks,
    /// making placement skip them entirely. The unlimited branch in
    /// `ec_free_shard_count` must report a synthetic large free count.
    #[test]
    fn test_find_ec_shard_target_location_honours_unlimited_disk() {
        let (store, _tmp) = make_ec_target_test_store(1);
        store.locations[0]
            .max_volume_count
            .store(0, Ordering::Relaxed);

        let got = store.find_ec_shard_target_location("grafana-loki", VolumeId(4444), 10, "", &[]);
        assert_eq!(
            got,
            Some(0),
            "expected the only (unlimited) disk to be picked",
        );
    }

    /// Truncation hazard: with `MaxVolumeCount=1, EcShardCount=1,
    /// data_shard_count=10`, the old formula `(1*10 - 1) / 10 = 0`
    /// would have rounded the disk to "full" and routed subsequent
    /// shards elsewhere — the orphan-shard layout this PR exists to
    /// prevent. Accounting in shard slots fixes it.
    #[test]
    fn test_find_ec_shard_target_location_tight_provisioning_keeps_ecx_disk() {
        let (mut store, _tmp) = make_ec_target_test_store(2);
        store.locations[0]
            .max_volume_count
            .store(1, Ordering::Relaxed);
        store.locations[1]
            .max_volume_count
            .store(1, Ordering::Relaxed);

        let collection = "grafana-loki";
        let vid = VolumeId(5555);

        // Seed disk 1 with one EC shard so it owns .ecx and has 9
        // free shard slots remaining; the old formula would have
        // rounded that to 0.
        std::fs::write(
            format!(
                "{}/{}_{}.ec00",
                store.locations[1].directory, collection, vid.0
            ),
            b"shard data",
        )
        .unwrap();
        std::fs::write(
            format!(
                "{}/{}_{}.ecx",
                store.locations[1].directory, collection, vid.0
            ),
            vec![0u8; 20],
        )
        .unwrap();
        store.locations[1]
            .mount_ec_shards(vid, collection, &[0], "")
            .unwrap();

        let got = store.find_ec_shard_target_location(collection, vid, 10, "", &[]);
        assert_eq!(
            got,
            Some(1),
            "expected the .ecx-owning disk (1 shard placed, 9 free shard slots) to be picked; got {:?}",
            got,
        );
    }

    /// Per-server invariant: a shard id is owned by at most one disk.
    ///
    /// A multi-disk server legitimately mounts one vid on several disks, each
    /// holding a disjoint subset of the shards, so the mounted tier ties and
    /// the free-count tie-break decides — and it points at whichever disk
    /// happens to be emptier, not at the disk that already has this shard. A
    /// re-copy of a shard the server already holds (a retried `ec.balance` /
    /// `ec.rebuild` move) then lands a second copy on the sibling disk, and
    /// both disks register the same shard id.
    #[test]
    fn test_find_ec_shard_target_location_pins_to_the_disk_owning_the_shard() {
        let (mut store, _tmp) = make_ec_target_test_store(2);
        let collection = "grafana-loki";
        let vid = VolumeId(8888);

        // Disk 0 owns shards 0 and 1, disk 1 owns shard 2 — so disk 1 is the
        // emptier of the two and wins the free-count tie-break.
        let base0 = volume_file_name(&store.locations[0].directory, collection, vid);
        std::fs::write(format!("{}.ec00", base0), b"x").unwrap();
        std::fs::write(format!("{}.ec01", base0), b"x").unwrap();
        std::fs::write(format!("{}.ecx", base0), vec![0u8; 20]).unwrap();
        store.locations[0]
            .mount_ec_shards(vid, collection, &[0, 1], "")
            .unwrap();

        let base1 = volume_file_name(&store.locations[1].directory, collection, vid);
        std::fs::write(format!("{}.ec02", base1), b"x").unwrap();
        std::fs::write(format!("{}.ecx", base1), vec![0u8; 20]).unwrap();
        store.locations[1]
            .mount_ec_shards(vid, collection, &[2], "")
            .unwrap();

        assert_eq!(
            store.find_ec_shard_target_location(collection, vid, 10, "", &[0]),
            Some(0),
            "a copy of shard 0 left its owning disk",
        );
        assert_eq!(
            store.find_ec_shard_target_location(collection, vid, 10, "", &[2]),
            Some(1),
            "a copy of shard 2 left its owning disk",
        );
        // A shard no disk owns yet is placed by the unchanged waterfall: both
        // disks have it mounted, so the emptier one wins.
        assert_eq!(
            store.find_ec_shard_target_location(collection, vid, 10, "", &[7]),
            Some(1),
            "placement of an unclaimed shard changed",
        );
    }

    /// A copy that names a disk type skips the other medium even when that
    /// disk has the EC volume mounted, and refuses rather than split a shard
    /// another medium already owns.
    #[test]
    fn test_find_ec_shard_target_location_required_disk_type() {
        let (mut store, _tmp) = make_ec_target_test_store(2);
        store.locations[0].disk_type = DiskType::Ssd;
        store.locations[1].disk_type = DiskType::from_string("hdd_ht");
        let collection = "grafana-loki";
        let vid = VolumeId(5555);
        let base0 = volume_file_name(&store.locations[0].directory, collection, vid);
        std::fs::write(format!("{}.ec00", base0), b"x").unwrap();
        std::fs::write(format!("{}.ec01", base0), b"x").unwrap();
        std::fs::write(format!("{}.ecx", base0), vec![0u8; 20]).unwrap();
        store.locations[0]
            .mount_ec_shards(vid, collection, &[0, 1], "")
            .unwrap();

        assert_eq!(
            store.find_ec_shard_target_location(collection, vid, 10, "", &[2]),
            Some(0)
        );
        assert_eq!(
            store.find_ec_shard_target_location(collection, vid, 10, "hdd_ht", &[2]),
            Some(1),
            "a hdd_ht copy landed off the hdd_ht disk",
        );
        assert_eq!(
            store.find_ec_shard_target_location(collection, vid, 10, "hdd_ht", &[1]),
            None,
            "a shard the ssd disk owns must not get a second claim on hdd_ht",
        );
        assert_eq!(
            store.find_ec_shard_target_location(collection, vid, 10, "hdd", &[2]),
            None
        );
        std::fs::write(format!("{}.ec03", base0), b"x").unwrap();
        assert_eq!(
            store.find_ec_shard_target_location(collection, vid, 10, "hdd_ht", &[3]),
            None,
            "an unmounted shard file on ssd would be mounted ahead of a hdd_ht copy",
        );
    }

    /// The second half of the invariant: a disk with no free shard slots
    /// still wins for a shard it already owns. Re-copying that shard
    /// overwrites bytes the disk is already accounted for, while routing to a
    /// sibling splits the claim across two disks.
    #[test]
    fn test_find_ec_shard_target_location_owning_disk_wins_when_full() {
        let (mut store, _tmp) = make_ec_target_test_store(2);
        store.locations[0]
            .max_volume_count
            .store(1, Ordering::Relaxed);

        let collection = "grafana-loki";
        let vid = VolumeId(9999);

        let base = volume_file_name(&store.locations[0].directory, collection, vid);
        std::fs::write(format!("{}.ec00", base), b"x").unwrap();
        std::fs::write(format!("{}.ecx", base), vec![0u8; 20]).unwrap();
        store.locations[0]
            .mount_ec_shards(vid, collection, &[0], "")
            .unwrap();

        // Fill disk 0 past its shard-slot budget so ec_free_shard_count is 0.
        let filler = VolumeId(10000);
        let filler_base = volume_file_name(&store.locations[0].directory, collection, filler);
        let filler_shards: Vec<ShardId> = (0..10).collect();
        for shard_id in &filler_shards {
            std::fs::write(format!("{}.ec{:02}", filler_base, shard_id), b"x").unwrap();
        }
        std::fs::write(format!("{}.ecx", filler_base), vec![0u8; 20]).unwrap();
        store.locations[0]
            .mount_ec_shards(filler, collection, &filler_shards, "")
            .unwrap();

        assert_eq!(
            store.find_ec_shard_target_location(collection, vid, 10, "", &[0]),
            Some(0),
            "a copy of shard 0 left its owning disk when the disk was full",
        );
        // A shard it does not own still respects the space filter.
        assert_eq!(
            store.find_ec_shard_target_location(collection, vid, 10, "", &[7]),
            Some(1),
            "an unclaimed shard should go to the disk with free slots",
        );
    }

    /// Per-shard `VolumeEcShardsMount` with no `.ecx` on any local disk must
    /// fail (Go: "no .ecx index found on any local disk") rather than register
    /// a volume whose every read dies with "ecx file not open".
    #[test]
    fn test_mount_ec_shard_without_ecx_fails_and_advertises_nothing() {
        let (mut store, _tmp) = make_ec_target_test_store(2);
        let collection = "grafana-loki";
        let vid = VolumeId(12121);
        let base = volume_file_name(&store.locations[1].directory, collection, vid);
        std::fs::write(format!("{}.ec00", base), b"x").unwrap();

        let err = store
            .mount_ec_shard(vid, collection, 0, "")
            .expect_err("a shard without an index must not mount");
        assert!(
            matches!(&err, VolumeError::Io(e) if e.kind() == io::ErrorKind::NotFound),
            "got {:?}",
            err
        );
        assert!(store.find_ec_volume(vid).is_none());
    }

    /// An interrupted move can leave a 0-byte shard on one disk and the good
    /// copy on the next. The first disk's failure must not end the scan (Go's
    /// MountEcShards keeps going), and nothing of the failed attempt may stay
    /// registered.
    #[test]
    fn test_mount_ec_shard_continues_past_a_disk_that_cannot_mount() {
        let (mut store, _tmp) = make_ec_target_test_store(2);
        let collection = "grafana-loki";
        let vid = VolumeId(13132);
        for loc in &store.locations {
            let base = volume_file_name(&loc.directory, collection, vid);
            std::fs::write(format!("{}.ecx", base), vec![0u8; 20]).unwrap();
        }
        let bad = volume_file_name(&store.locations[0].directory, collection, vid);
        std::fs::write(format!("{}.ec00", bad), b"").unwrap();
        let good = volume_file_name(&store.locations[1].directory, collection, vid);
        std::fs::write(format!("{}.ec00", good), b"x").unwrap();

        store.mount_ec_shard(vid, collection, 0, "").unwrap();

        assert!(store.locations[0].find_ec_volume(vid).is_none());
        assert!(store.locations[1].find_ec_volume(vid).unwrap().has_shard(0));
    }

    /// When every disk holding the shard fails, the error names each of them.
    #[test]
    fn test_mount_ec_shard_reports_every_failing_disk() {
        let (mut store, _tmp) = make_ec_target_test_store(2);
        let collection = "grafana-loki";
        let vid = VolumeId(13133);
        for loc in &store.locations {
            let base = volume_file_name(&loc.directory, collection, vid);
            std::fs::write(format!("{}.ecx", base), vec![0u8; 20]).unwrap();
            std::fs::write(format!("{}.ec00", base), b"").unwrap();
        }

        let err = store
            .mount_ec_shard(vid, collection, 0, "")
            .unwrap_err()
            .to_string();

        for loc in &store.locations {
            assert!(
                err.contains(&loc.directory),
                "{} missing from: {}",
                loc.directory,
                err
            );
            assert!(loc.find_ec_volume(vid).is_none());
        }
    }

    /// The `.ecx` may sit on a sibling disk of the one holding the shard; the
    /// per-shard mount routes EcVolume::new at the owner's directory, skipping
    /// a 0-byte stub on the way (Go's findEcxIdxDirForVolume).
    #[test]
    fn test_mount_ec_shard_uses_valid_ecx_on_sibling_disk() {
        let (mut store, _tmp) = make_ec_target_test_store(3);
        let collection = "grafana-loki";
        let vid = VolumeId(13131);
        let stub = volume_file_name(&store.locations[0].directory, collection, vid);
        std::fs::write(format!("{}.ecx", stub), b"").unwrap();
        let owner_dir = store.locations[1].directory.clone();
        let owner = volume_file_name(&owner_dir, collection, vid);
        std::fs::write(format!("{}.ecx", owner), vec![0u8; 20]).unwrap();
        let shard = volume_file_name(&store.locations[2].directory, collection, vid);
        std::fs::write(format!("{}.ec00", shard), b"x").unwrap();

        // The stub is not a location for the batch path either.
        assert_eq!(store.find_ec_location(vid, collection), Some(1));

        store.mount_ec_shard(vid, collection, 0, "").unwrap();
        let ec_vol = store.locations[2]
            .find_ec_volume(vid)
            .expect("mounted on the shard's disk");
        assert_eq!(ec_vol.ecx_actual_dir(), owner_dir);
    }

    /// Mixed-owner batch contract: a batch whose requested shards are
    /// already owned by different disks reports every owner, so
    /// `volume_ec_shards_copy` can refuse it rather than rank the owners
    /// into one destination and duplicate the loser's claim.
    #[test]
    fn test_ec_shard_owner_disks() {
        let (mut store, _tmp) = make_ec_target_test_store(3);
        let collection = "grafana-loki";
        let vid = VolumeId(11111);

        let base0 = volume_file_name(&store.locations[0].directory, collection, vid);
        std::fs::write(format!("{}.ec00", base0), b"x").unwrap();
        std::fs::write(format!("{}.ec01", base0), b"x").unwrap();
        std::fs::write(format!("{}.ecx", base0), vec![0u8; 20]).unwrap();
        store.locations[0]
            .mount_ec_shards(vid, collection, &[0, 1], "")
            .unwrap();
        let base1 = volume_file_name(&store.locations[1].directory, collection, vid);
        std::fs::write(format!("{}.ec02", base1), b"x").unwrap();
        std::fs::write(format!("{}.ecx", base1), vec![0u8; 20]).unwrap();
        store.locations[1]
            .mount_ec_shards(vid, collection, &[2], "")
            .unwrap();

        assert_eq!(
            store.ec_shard_owner_disks(vid, &[0, 2]),
            vec![0, 1],
            "a batch owned by two disks must report both owners",
        );
        // A batch on one disk, with or without unowned extras, has one owner.
        assert_eq!(store.ec_shard_owner_disks(vid, &[0, 1, 7]), vec![0]);
        // A wholly unowned batch reports none — fresh placement stays allowed.
        assert!(store.ec_shard_owner_disks(vid, &[7, 8]).is_empty());
    }
}
