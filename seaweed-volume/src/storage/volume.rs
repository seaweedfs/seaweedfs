//! Volume: the core storage unit — a .dat file + .idx index.
//!
//! Each volume contains many needles (files). It manages:
//!   - Reading/writing/deleting needles from the .dat file
//!   - Maintaining the in-memory NeedleMap (NeedleId → Offset+Size)
//!   - SuperBlock at offset 0 of the .dat file
//!   - Metrics (file count, content size, deleted count)
//!
//! Matches Go's storage/volume.go, volume_loading.go, volume_read.go,
//! volume_write.go, volume_super_block.go.

use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::ops::ControlFlow;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, LazyLock, Mutex, RwLock, RwLockReadGuard, TryLockError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tracing::{debug, error, info, warn};

use crate::storage::dat_read_mode::{DatReader, dat_read_mode};
use crate::storage::disk_location::{is_read_only_mount, mark_read_only};
use crate::storage::disk_queue::{self, DiskQueue};
use crate::storage::idx;
use crate::storage::io::{FileHead, read_exact_at};
use crate::storage::io_error::{IoErrorTracker, StreakMark, is_full_disk, is_storage_io_error};
use crate::storage::needle::crc::{CRC, TOMBSTONE_CHECKSUM};
use crate::storage::needle::needle::{self, Needle, NeedleError, get_actual_size};
use crate::storage::needle_map::sorted_file::SortedFileNeedleMap;
use crate::storage::needle_map::{
    CompactNeedleMap, NeedleMap, NeedleMapKind, NeedleValue, RedbNeedleMap, is_redb_without_room,
};
use crate::storage::page_cache::{self, ReadCacheDropper, WriteCacheDropper};
use crate::storage::super_block::{ReplicaPlacement, SUPER_BLOCK_SIZE, SuperBlock};
use crate::storage::types::*;
use crate::storage::volume_open::open_volume_file;
use crate::storage::volume_tail_repair::TailRepairError;

// ============================================================================
// Errors
// ============================================================================

#[derive(Debug, thiserror::Error)]
pub enum VolumeError {
    #[error("not found")]
    NotFound,

    #[error("volume id {0} is not found")]
    VolumeNotFound(VolumeId),

    #[error("already deleted")]
    Deleted,

    #[error("needle size mismatch")]
    SizeMismatch,

    #[error("unsupported version: {0}")]
    UnsupportedVersion(u8),

    #[error("cookie mismatch: {0:#x}")]
    CookieMismatch(u32),

    #[error("local copy diverged from the replica")]
    IncrementalCopyDiverged,

    #[error("volume not empty")]
    NotEmpty,

    #[error("volume already exists")]
    AlreadyExists,

    #[error("volume {0} is read only")]
    ReadOnly(VolumeId),

    #[error("volume is unavailable: {0}")]
    Unavailable(String),

    /// A needle that `repair_needle` leaves as it is. Mirrors Go's ErrNotRepaired.
    #[error("not repaired: {0}")]
    NotRepaired(String),

    #[error("volume {0} is being replaced by a copy")]
    BeingReplaced(VolumeId),

    #[error("volume size limit exceeded: current {current}, limit {limit}")]
    SizeLimitExceeded { current: u64, limit: u64 },

    #[error("not enough free space: required {required}, free {free}")]
    InsufficientSpace {
        vid: VolumeId,
        required: u64,
        free: u64,
    },

    #[error("volume not initialized")]
    NotInitialized,

    #[error("volume {0} has no index until it is loaded again")]
    NoIndex(VolumeId),

    #[error("needle error: {0}")]
    Needle(#[from] NeedleError),

    #[error("super block error: {0}")]
    SuperBlock(#[from] crate::storage::super_block::SuperBlockError),

    #[error("IO error: {0}")]
    Io(#[from] io::Error),

    #[error(transparent)]
    Tier(#[from] crate::remote_storage::s3_tier::TierError),
}

impl VolumeError {
    /// Whether the disk hangs and was not asked.
    pub(crate) fn is_refused(&self) -> bool {
        matches!(self, VolumeError::Io(e) if disk_queue::is_refused(e))
    }
}

/// Returns true when a needle read failed because the on-disk bytes are
/// unreadable in a permanent way (offset past EOF, header corruption, CRC
/// mismatch, malformed v2/v3/v4 fields). Vacuum can safely drop such entries
/// during compaction. Anything else (real disk EIO, ERROR_CRC on Windows,
/// network timeouts, EROFS, etc.) is transient or environmental and must
/// abort the compaction so an operator notices.
pub(crate) fn is_skippable_needle_read_error(e: &VolumeError) -> bool {
    match e {
        VolumeError::Io(io_err) => io_err.kind() == io::ErrorKind::UnexpectedEof,
        VolumeError::Needle(NeedleError::SizeMismatch { .. }) => true,
        VolumeError::Needle(NeedleError::CrcMismatch { .. }) => true,
        VolumeError::Needle(NeedleError::NoData { .. }) => true,
        VolumeError::Needle(NeedleError::IndexOutOfRange(_)) => true,
        VolumeError::Needle(NeedleError::TailTooShort) => true,
        VolumeError::SizeMismatch => true,
        _ => false,
    }
}

/// Whether a compaction keeps the record of a needle whose read failed with `e` as it
/// is on the disk.
///
/// Its data can be wrong in a single bit. As long as the volume has it, a scrub reports
/// the needle, and a replica can repair it. Without it the needle looks like one that
/// was deleted, and nothing brings back the lost copy.
fn keeps_damaged_record(e: &VolumeError, version: Version) -> bool {
    // The older versions check the data of their last needle when they are loaded.
    version == VERSION_3
        && matches!(
            e,
            VolumeError::Needle(
                NeedleError::CrcMismatch { .. }
                    | NeedleError::NoData { .. }
                    | NeedleError::IndexOutOfRange(_)
                    | NeedleError::TailTooShort
            )
        )
}

/// Reports whether the compacted .dat is short of the live bytes that were
/// copied to it.
fn exceeds_expected_compacted_size(expected_live_bytes: u64, dst_dat_size: u64) -> bool {
    expected_live_bytes > dst_dat_size
}

#[derive(Clone, Copy, Debug, Default)]
struct LiveTally {
    count: u64,
    bytes: u64,
}

impl LiveTally {
    fn add(&mut self, size: Size) {
        self.count += 1;
        self.bytes += size.0.max(0) as u64;
    }
}

fn is_live_index_entry(offset: Offset, size: Size) -> bool {
    !offset.is_zero() && !size.is_deleted()
}

/// Fails when the copy did not account for every live entry of the snapshot,
/// or the compacted .dat is short of the needles that were copied, by their
/// sizes in the new index.
fn check_compacted_against_snapshot(
    id: VolumeId,
    snapshot: LiveTally,
    copied: LiveTally,
    expired: LiveTally,
    unreadable: LiveTally,
    dst_dat_size: u64,
) -> Result<(), String> {
    let accounted = copied.count + expired.count + unreadable.count;
    let dropped_bytes = expired.bytes + unreadable.bytes;
    if accounted != snapshot.count || dropped_bytes > snapshot.bytes {
        return Err(format!(
            "volume {} compaction accounted for {} of {} live index entries ({} copied, {} expired, {} unreadable)",
            id.0, accounted, snapshot.count, copied.count, expired.count, unreadable.count
        ));
    }
    if exceeds_expected_compacted_size(copied.bytes, dst_dat_size) {
        return Err(format!(
            "volume {} unexpected new data size: {} does not match the live content size {} that was copied",
            id.0, dst_dat_size, copied.bytes
        ));
    }
    Ok(())
}

/// Read and parse the needle at `offset` through `read_at`.
pub(crate) fn read_needle_with(
    read_at: impl Fn(&mut [u8], u64) -> Result<(), VolumeError>,
    n: &mut Needle,
    offset: i64,
    size: Size,
    version: Version,
) -> Result<(), VolumeError> {
    match parse_needle_at(&read_at, n, offset, size, version) {
        Ok(()) => Ok(()),
        #[cfg(not(feature = "5bytes"))]
        Err(VolumeError::Needle(NeedleError::SizeMismatch { offset: o, .. }))
            if o < MAX_POSSIBLE_VOLUME_SIZE as i64 =>
        {
            // Double-read: in 4-byte offset mode, the actual data may be
            // beyond 32GB due to offset wrapping. Retry at offset + 32GB.
            parse_needle_at(
                &read_at,
                n,
                offset + MAX_POSSIBLE_VOLUME_SIZE as i64,
                size,
                version,
            )
        }
        Err(e) => Err(e),
    }
}

fn parse_needle_at(
    read_at: &impl Fn(&mut [u8], u64) -> Result<(), VolumeError>,
    n: &mut Needle,
    offset: i64,
    size: Size,
    version: Version,
) -> Result<(), VolumeError> {
    // Storage guard: negativity-only (Go parity — storage allocates what the
    // index says). Size(0) and >1GiB map sizes must still read; only
    // negative wraps/panics. Transport cap lives in RPC handlers only.
    if size.0 < 0 {
        return Err(VolumeError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("invalid needle size {}", size.0),
        )));
    }
    let actual_size = get_actual_size(size, version);

    let mut buf = vec![0u8; actual_size as usize];
    #[cfg(test)]
    needle_read_hook::fire(n.id, buf.len());
    read_at(&mut buf, offset as u64)?;

    n.read_bytes(&buf, offset, size, version)?;
    Ok(())
}

// ============================================================================
// VolumeInfo (.vif persistence)
// ============================================================================

/// Legacy simple VolumeInfo for backward compat with old .vif files.
#[derive(serde::Serialize, serde::Deserialize)]
struct VolumeInfo {
    read_only: bool,
}

pub use crate::pb::volume_server_pb::RemoteFile as PbRemoteFile;
/// Protobuf VolumeInfo type alias.
pub use crate::pb::volume_server_pb::VolumeInfo as PbVolumeInfo;

/// Helper module for deserializing protojson uint64 fields that may be strings or numbers.
mod string_or_u64 {
    use serde::{self, Deserialize, Deserializer, Serializer};

    pub fn serialize<S>(value: &u64, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        // Emit as string to match Go's protojson format for uint64
        serializer.serialize_str(&value.to_string())
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<u64, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum StringOrNum {
            Str(String),
            Num(u64),
        }
        match StringOrNum::deserialize(deserializer)? {
            StringOrNum::Str(s) => s.parse::<u64>().map_err(serde::de::Error::custom),
            StringOrNum::Num(n) => Ok(n),
        }
    }
}

mod string_or_i64 {
    use serde::{self, Deserialize, Deserializer, Serializer};

    pub fn serialize<S>(value: &i64, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&value.to_string())
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<i64, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum StringOrNum {
            Str(String),
            Num(i64),
        }
        match StringOrNum::deserialize(deserializer)? {
            StringOrNum::Str(s) => s.parse::<i64>().map_err(serde::de::Error::custom),
            StringOrNum::Num(n) => Ok(n),
        }
    }
}

/// Only the fields that are set are written, like Go's SaveVolumeInfo: Go versions
/// before 4.57 refuse the whole .vif for one field that they do not know.
fn is_unset<T: Default + PartialEq>(value: &T) -> bool {
    *value == T::default()
}

/// Serde-compatible representation of RemoteFile for .vif JSON serialization.
/// Field names use snake_case to match Go's protobuf JSON output (jsonpb).
#[derive(serde::Serialize, serde::Deserialize, Default, Clone)]
pub struct VifRemoteFile {
    #[serde(default, rename = "backendType", skip_serializing_if = "is_unset")]
    pub backend_type: String,
    #[serde(default, rename = "backendId", skip_serializing_if = "is_unset")]
    pub backend_id: String,
    #[serde(default, skip_serializing_if = "is_unset")]
    pub key: String,
    #[serde(default, with = "string_or_u64", skip_serializing_if = "is_unset")]
    pub offset: u64,
    #[serde(
        default,
        rename = "fileSize",
        with = "string_or_u64",
        skip_serializing_if = "is_unset"
    )]
    pub file_size: u64,
    #[serde(
        default,
        rename = "modifiedTime",
        with = "string_or_u64",
        skip_serializing_if = "is_unset"
    )]
    pub modified_time: u64,
    #[serde(default, skip_serializing_if = "is_unset")]
    pub extension: String,
}

#[derive(serde::Serialize, serde::Deserialize, Default, Clone)]
pub struct VifEcShardConfig {
    #[serde(default, rename = "dataShards", skip_serializing_if = "is_unset")]
    pub data_shards: u32,
    #[serde(default, rename = "parityShards", skip_serializing_if = "is_unset")]
    pub parity_shards: u32,
    /// Encode time (unix nanos). Shards and .ecx of one encode run share it,
    /// so a read served from a different run's shard is rejected.
    #[serde(
        default,
        rename = "encodeTsNs",
        with = "string_or_i64",
        skip_serializing_if = "is_unset"
    )]
    pub encode_ts_ns: i64,
    /// Uniform block layout: each shard is a single contiguous block of this
    /// many bytes. 0 = legacy 1GiB/1MiB two-tier layout.
    #[serde(
        default,
        rename = "blockSize",
        with = "string_or_i64",
        skip_serializing_if = "is_unset"
    )]
    pub block_size: i64,
}

/// Serde-compatible representation of OldVersionVolumeInfo for legacy .vif JSON deserialization.
/// Matches Go's protobuf OldVersionVolumeInfo where `DestroyTime` maps to `expire_at_sec`.
#[derive(serde::Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct OldVersionVifVolumeInfo {
    #[serde(default)]
    pub files: Vec<VifRemoteFile>,
    #[serde(default)]
    pub version: u32,
    #[serde(default)]
    pub replication: String,
    #[serde(default, alias = "bytesOffset", alias = "BytesOffset")]
    pub bytes_offset: u32,
    #[serde(
        default,
        alias = "datFileSize",
        alias = "dat_file_size",
        with = "string_or_i64"
    )]
    pub dat_file_size: i64,
    #[serde(
        default,
        alias = "destroyTime",
        alias = "DestroyTime",
        with = "string_or_u64"
    )]
    pub destroy_time: u64,
    #[serde(default, alias = "readOnly", alias = "read_only")]
    pub read_only: bool,
}

impl OldVersionVifVolumeInfo {
    /// Convert to the standard VifVolumeInfo, mapping destroy_time -> expire_at_sec.
    fn into_vif(self) -> VifVolumeInfo {
        VifVolumeInfo {
            files: self.files,
            version: self.version,
            replication: self.replication,
            bytes_offset: self.bytes_offset,
            dat_file_size: self.dat_file_size,
            expire_at_sec: self.destroy_time,
            read_only: self.read_only,
            ec_shard_config: None,
            read_only_can_delete: false,
            vacuumed_max_file_key: 0,
            vacuumed_compaction_revision: 0,
        }
    }
}

/// Serde-compatible representation of VolumeInfo for .vif JSON serialization.
/// Matches Go's protobuf JSON format (jsonpb).
#[derive(serde::Serialize, serde::Deserialize, Default, Clone)]
pub struct VifVolumeInfo {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<VifRemoteFile>,
    #[serde(default, skip_serializing_if = "is_unset")]
    pub version: u32,
    #[serde(default, skip_serializing_if = "is_unset")]
    pub replication: String,
    #[serde(default, rename = "bytesOffset", skip_serializing_if = "is_unset")]
    pub bytes_offset: u32,
    #[serde(
        default,
        rename = "datFileSize",
        with = "string_or_i64",
        skip_serializing_if = "is_unset"
    )]
    pub dat_file_size: i64,
    #[serde(
        default,
        rename = "expireAtSec",
        with = "string_or_u64",
        skip_serializing_if = "is_unset"
    )]
    pub expire_at_sec: u64,
    #[serde(default, rename = "readOnly", skip_serializing_if = "is_unset")]
    pub read_only: bool,
    #[serde(
        default,
        rename = "ecShardConfig",
        skip_serializing_if = "Option::is_none"
    )]
    pub ec_shard_config: Option<VifEcShardConfig>,
    #[serde(
        default,
        rename = "readOnlyCanDelete",
        skip_serializing_if = "is_unset"
    )]
    pub read_only_can_delete: bool,
    #[serde(
        default,
        rename = "vacuumedMaxFileKey",
        with = "string_or_u64",
        skip_serializing_if = "is_unset"
    )]
    pub vacuumed_max_file_key: u64,
    #[serde(
        default,
        rename = "vacuumedCompactionRevision",
        skip_serializing_if = "is_unset"
    )]
    pub vacuumed_compaction_revision: u32,
}

impl VifVolumeInfo {
    /// Convert from protobuf VolumeInfo to the serde-compatible struct.
    pub fn from_pb(pb: &PbVolumeInfo) -> Self {
        Self {
            files: pb
                .files
                .iter()
                .map(|f| VifRemoteFile {
                    backend_type: f.backend_type.clone(),
                    backend_id: f.backend_id.clone(),
                    key: f.key.clone(),
                    offset: f.offset,
                    file_size: f.file_size,
                    modified_time: f.modified_time,
                    extension: f.extension.clone(),
                })
                .collect(),
            version: pb.version,
            replication: pb.replication.clone(),
            bytes_offset: pb.bytes_offset,
            dat_file_size: pb.dat_file_size,
            expire_at_sec: pb.expire_at_sec,
            read_only: pb.read_only,
            ec_shard_config: pb.ec_shard_config.as_ref().map(|c| VifEcShardConfig {
                data_shards: c.data_shards,
                parity_shards: c.parity_shards,
                encode_ts_ns: c.encode_ts_ns,
                block_size: c.block_size,
            }),
            read_only_can_delete: pb.read_only_can_delete,
            vacuumed_max_file_key: pb.vacuumed_max_file_key,
            vacuumed_compaction_revision: pb.vacuumed_compaction_revision,
        }
    }

    /// Convert to protobuf VolumeInfo.
    pub fn to_pb(&self) -> PbVolumeInfo {
        PbVolumeInfo {
            files: self
                .files
                .iter()
                .map(|f| PbRemoteFile {
                    backend_type: f.backend_type.clone(),
                    backend_id: f.backend_id.clone(),
                    key: f.key.clone(),
                    offset: f.offset,
                    file_size: f.file_size,
                    modified_time: f.modified_time,
                    extension: f.extension.clone(),
                })
                .collect(),
            version: self.version,
            replication: self.replication.clone(),
            bytes_offset: self.bytes_offset,
            dat_file_size: self.dat_file_size,
            expire_at_sec: self.expire_at_sec,
            read_only: self.read_only,
            ec_shard_config: self.ec_shard_config.as_ref().map(|c| {
                crate::pb::volume_server_pb::EcShardConfig {
                    data_shards: c.data_shards,
                    parity_shards: c.parity_shards,
                    encode_ts_ns: c.encode_ts_ns,
                    block_size: c.block_size,
                }
            }),
            read_only_can_delete: self.read_only_can_delete,
            vacuumed_max_file_key: self.vacuumed_max_file_key,
            vacuumed_compaction_revision: self.vacuumed_compaction_revision,
        }
    }
}

// ============================================================================
// Streaming read support
// ============================================================================

#[derive(Default)]
struct DataFileAccessState {
    readers: usize,
    writer_active: bool,
    writers_waiting: usize,
    queued_readers: usize,
    queued_admitted: u64,
}

#[derive(Default)]
pub struct DataFileAccessControl {
    state: Mutex<DataFileAccessState>,
    condvar: Condvar,
}

pub struct DataFileReadLease {
    control: Arc<DataFileAccessControl>,
}

pub struct DataFileWriteLease {
    control: Arc<DataFileAccessControl>,
}

impl DataFileAccessControl {
    /// Read lease for callers that may hold the store or other volume locks:
    /// it waits only for an active writer.
    pub fn read_lock(self: &Arc<Self>) -> DataFileReadLease {
        let mut state = self.state.lock().unwrap();
        while state.writer_active {
            state = self.condvar.wait(state).unwrap();
        }
        state.readers += 1;
        drop(state);
        DataFileReadLease {
            control: self.clone(),
        }
    }

    /// Read lease that queues behind a waiting writer, as Go's sync.RWMutex
    /// does, and gets in when that writer is done, before the next one. Only
    /// for callers that hold no other lock (per-chunk streaming reads): their
    /// leases overlap so densely that the readers never drain otherwise.
    pub fn read_lock_queued(self: &Arc<Self>) -> DataFileReadLease {
        let mut state = self.state.lock().unwrap();
        let admitted = state.queued_admitted;
        state.queued_readers += 1;
        while state.queued_admitted == admitted {
            if !state.writer_active && state.writers_waiting == 0 {
                state.queued_readers -= 1;
                state.readers += 1;
                break;
            }
            state = self.condvar.wait(state).unwrap();
        }
        drop(state);
        DataFileReadLease {
            control: self.clone(),
        }
    }

    pub fn write_lock(self: &Arc<Self>) -> DataFileWriteLease {
        let mut state = self.state.lock().unwrap();
        state.writers_waiting += 1;
        while state.writer_active || state.readers > 0 {
            state = self.condvar.wait(state).unwrap();
        }
        state.writers_waiting -= 1;
        state.writer_active = true;
        drop(state);
        DataFileWriteLease {
            control: self.clone(),
        }
    }

    /// Non-blocking write lease. The compaction commit uses this: its caller
    /// holds the store write lock, so blocking behind a slow streaming read
    /// would stall every volume. Refusal is reported as `WouldBlock` with
    /// `COMMIT_WAITS_FOR_READS` so the caller can retry later.
    pub fn try_write_lock(self: &Arc<Self>) -> Option<DataFileWriteLease> {
        let mut state = self.state.lock().unwrap();
        if state.writer_active || state.readers > 0 {
            return None;
        }
        state.writer_active = true;
        drop(state);
        Some(DataFileWriteLease {
            control: self.clone(),
        })
    }
}

/// Error text for a compaction commit refused while streaming reads hold the
/// data file; callers match it to retry instead of blocking the store lock.
pub const COMMIT_WAITS_FOR_READS: &str = "streaming reads hold the data file";

impl Drop for DataFileReadLease {
    fn drop(&mut self) {
        let mut state = self.control.state.lock().unwrap();
        state.readers -= 1;
        if state.readers == 0 {
            self.control.condvar.notify_all();
        }
    }
}

impl Drop for DataFileWriteLease {
    fn drop(&mut self) {
        let mut state = self.control.state.lock().unwrap();
        state.writer_active = false;
        if state.queued_readers > 0 {
            state.readers += state.queued_readers;
            state.queued_readers = 0;
            state.queued_admitted += 1;
        }
        self.control.condvar.notify_all();
    }
}

/// Test seam: a hook sees (and may park) every data read of its needle.
#[cfg(test)]
pub(crate) mod needle_read_hook {
    use super::NeedleId;
    use std::sync::{Arc, Mutex};

    type Hook = Arc<dyn Fn(usize) + Send + Sync>;
    static HOOKS: Mutex<Vec<(NeedleId, Hook)>> = Mutex::new(Vec::new());

    pub(crate) struct Registration(NeedleId);

    impl Drop for Registration {
        fn drop(&mut self) {
            HOOKS.lock().unwrap().retain(|(id, _)| *id != self.0);
        }
    }

    /// Needle ids are the key, so tests running in parallel must use distinct ones.
    pub(crate) fn register(
        id: NeedleId,
        hook: impl Fn(usize) + Send + Sync + 'static,
    ) -> Registration {
        HOOKS.lock().unwrap().push((id, Arc::new(hook)));
        Registration(id)
    }

    pub(crate) fn fire(id: NeedleId, len: usize) {
        let hook = HOOKS
            .lock()
            .unwrap()
            .iter()
            .find(|(hook_id, _)| *hook_id == id)
            .map(|(_, hook)| hook.clone());
        if let Some(hook) = hook {
            hook(len);
        }
    }
}

#[cfg(test)]
pub(crate) mod commit_swap_hook {
    use super::VolumeId;
    use std::sync::{Arc, Mutex};

    type Hook = Arc<dyn Fn() + Send + Sync>;
    static HOOKS: Mutex<Vec<(VolumeId, Hook)>> = Mutex::new(Vec::new());

    pub(crate) struct Registration(VolumeId);

    impl Drop for Registration {
        fn drop(&mut self) {
            HOOKS.lock().unwrap().retain(|(id, _)| *id != self.0);
        }
    }

    /// Runs inside a compaction commit, after the needle map is closed and
    /// before the swap. Volume ids are the key, so parallel tests must use
    /// distinct ones.
    pub(crate) fn register(id: VolumeId, hook: impl Fn() + Send + Sync + 'static) -> Registration {
        HOOKS.lock().unwrap().push((id, Arc::new(hook)));
        Registration(id)
    }

    pub(crate) fn fire(id: VolumeId) {
        let hook = HOOKS
            .lock()
            .unwrap()
            .iter()
            .find(|(hook_id, _)| *hook_id == id)
            .map(|(_, hook)| hook.clone());
        if let Some(hook) = hook {
            hook();
        }
    }
}

/// Test seam: a hook sees, and may hold or replace, every read
/// `check_rewrite` makes of a stored record. It is given the read it stands
/// in for.
#[cfg(test)]
pub(crate) mod rewrite_read_hook {
    use super::DataFileAccessControl;
    use std::io;
    use std::sync::{Arc, Mutex};

    pub(crate) type Read<'a> = &'a dyn Fn(&mut [u8], u64) -> io::Result<()>;
    pub(crate) type Hook = Arc<dyn Fn(Read<'_>, &mut [u8], u64) -> io::Result<()> + Send + Sync>;
    static HOOKS: Mutex<Vec<(usize, Hook)>> = Mutex::new(Vec::new());

    pub(crate) struct Registration(usize);

    impl Drop for Registration {
        fn drop(&mut self) {
            HOOKS.lock().unwrap().retain(|(key, _)| *key != self.0);
        }
    }

    /// Keyed by the volume instance, so parallel tests do not see each other.
    pub(crate) fn register(
        volume: &super::Volume,
        hook: impl Fn(Read<'_>, &mut [u8], u64) -> io::Result<()> + Send + Sync + 'static,
    ) -> Registration {
        let key = Arc::as_ptr(&volume.data_file_access_control) as usize;
        HOOKS.lock().unwrap().push((key, Arc::new(hook)));
        Registration(key)
    }

    pub(crate) fn find(instance: &Arc<DataFileAccessControl>) -> Option<Hook> {
        let key = Arc::as_ptr(instance) as usize;
        HOOKS
            .lock()
            .unwrap()
            .iter()
            .find(|(k, _)| *k == key)
            .map(|(_, hook)| hook.clone())
    }
}

#[cfg(test)]
pub(crate) mod status_read_hook {
    use super::VolumeId;
    use std::sync::{Arc, Mutex};

    type Hook = Arc<dyn Fn() + Send + Sync>;
    static HOOKS: Mutex<Vec<(VolumeId, Hook)>> = Mutex::new(Vec::new());

    pub(crate) struct Registration(VolumeId);

    impl Drop for Registration {
        fn drop(&mut self) {
            HOOKS.lock().unwrap().retain(|(id, _)| *id != self.0);
        }
    }

    /// Runs inside a status read of the live volume, once it has taken its
    /// read time, while it holds `io`.
    /// Volume ids are the key, so parallel tests must use distinct ones.
    pub(crate) fn register(id: VolumeId, hook: impl Fn() + Send + Sync + 'static) -> Registration {
        HOOKS.lock().unwrap().push((id, Arc::new(hook)));
        Registration(id)
    }

    pub(crate) fn fire(id: VolumeId) {
        let hook = HOOKS
            .lock()
            .unwrap()
            .iter()
            .find(|(hook_id, _)| *hook_id == id)
            .map(|(_, hook)| hook.clone());
        if let Some(hook) = hook {
            hook();
        }
    }
}

#[cfg(test)]
pub(crate) mod needle_write_hook {
    use super::NeedleId;
    use std::sync::{Arc, Mutex};

    type Hook = Arc<dyn Fn(usize) + Send + Sync>;
    static HOOKS: Mutex<Vec<(NeedleId, Hook)>> = Mutex::new(Vec::new());

    pub(crate) struct Registration(NeedleId);

    impl Drop for Registration {
        fn drop(&mut self) {
            HOOKS.lock().unwrap().retain(|(id, _)| *id != self.0);
        }
    }

    /// Needle ids are the key, so tests running in parallel must use distinct ones.
    pub(crate) fn register(
        id: NeedleId,
        hook: impl Fn(usize) + Send + Sync + 'static,
    ) -> Registration {
        HOOKS.lock().unwrap().push((id, Arc::new(hook)));
        Registration(id)
    }

    pub(crate) fn fire(id: NeedleId, len: usize) {
        let hook = HOOKS
            .lock()
            .unwrap()
            .iter()
            .find(|(hook_id, _)| *hook_id == id)
            .map(|(_, hook)| hook.clone());
        if let Some(hook) = hook {
            hook(len);
        }
    }
}

/// Information needed to stream needle data directly from the dat file
/// without loading the entire payload into memory.
pub(crate) enum NeedleStreamSource {
    Local(File),
    /// A volume's `.dat` read in its `-dat.readMode`; `read_only` is the
    /// volume state when the stream began.
    Dat {
        file: File,
        reader: Arc<DatReader>,
        read_only: bool,
    },
    Remote(RemoteDatFile),
}

impl NeedleStreamSource {
    pub(crate) fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        match self {
            NeedleStreamSource::Local(file) => read_exact_at(file, buf, offset),
            NeedleStreamSource::Dat {
                file,
                reader,
                read_only,
            } => reader.read_exact_at(file, buf, offset, *read_only),
            NeedleStreamSource::Remote(remote) => remote.read_exact_at(buf, offset),
        }
    }
}

/// Keeps a vacuum waiting for a scrub on Windows, where files that are open cannot
/// be relied on to be replaced or removed. Mirrors Go's scrubHoldsLock.
const SCRUB_HOLDS_LOCK: bool = cfg!(windows);

/// Checks a volume's content and index as they were when it was opened. It takes
/// minutes for a large volume. A write that waited for it would hold up all reads
/// behind it, so it has files of its own and needs no lock: writes append past the
/// sizes it knows, and a vacuum puts other files in the place of these. Mirrors
/// Go's volumeScrub.
struct VolumeScrub {
    volume_id: VolumeId,
    version: Version,
    idx_file: File,
    idx_file_size: i64,
    source: NeedleStreamSource,
    dat_size: u64,
}

/// A needle whose record a scrub found to be damaged. Mirrors Go's DamagedNeedle.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DamagedNeedle {
    pub id: NeedleId,
    pub size: Size,
    offset: Offset,
}

impl VolumeScrub {
    fn run(&self) -> (u64, Vec<String>, Vec<DamagedNeedle>) {
        let (version, dat_size) = (self.version, self.dat_size);
        let mut damaged = Vec::new();
        let mut idx_file = FileHead::new(&self.idx_file, self.idx_file_size as u64);

        // Full scrub also runs the index structural check.
        let (_, mut broken) =
            crate::storage::idx::check_index_file(&mut idx_file, self.idx_file_size, version);

        let mut count: u64 = 0;
        let mut total_read: i64 = 0;
        let dat_file = match &self.source {
            NeedleStreamSource::Local(file) | NeedleStreamSource::Dat { file, .. } => Some(file),
            NeedleStreamSource::Remote(_) => None,
        };
        let mut cache = ReadCacheDropper::new(dat_file, page_cache::OP_SCRUB, false);
        let walk =
            crate::storage::idx::walk_index_file(&mut idx_file, 0, |needle_id, offset, size| {
                count += 1;
                // A remote-tier delete records an offset-0 tombstone with no physical
                // .dat bytes, so it must not contribute to total_read.
                if offset.is_zero() && size.is_deleted() {
                    return Ok(());
                }
                let on_disk_size = Size(size.raw() as i32);
                // compute the actual size of the needle in disk, including needle header, body and alignment padding.
                total_read += get_actual_size(on_disk_size, version);
                let this = DamagedNeedle {
                    id: needle_id,
                    size,
                    offset,
                };
                let actual_offset = offset.to_actual_offset();
                if actual_offset < 0 || actual_offset as u64 >= dat_size {
                    damaged.push(this);
                    broken.push(format!(
                        "needle {} offset {} out of range (dat_size={})",
                        needle_id.0, actual_offset, dat_size
                    ));
                    return Ok(());
                }
                let mut n = Needle {
                    id: needle_id,
                    ..Needle::default()
                };
                let read = read_needle_with(
                    |buf, at| {
                        // the file can have grown since it was opened
                        if at.saturating_add(buf.len() as u64) > dat_size {
                            return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
                        }
                        Ok(self.source.read_exact_at(buf, at)?)
                    },
                    &mut n,
                    actual_offset,
                    on_disk_size,
                    version,
                );
                cache.done(
                    actual_offset as u64,
                    get_actual_size(on_disk_size, version) as u64,
                );
                if let Err(e) = read {
                    damaged.push(this);
                    broken.push(format!(
                        "failed to read needle {} on volume {}: {}",
                        needle_id.0, self.volume_id.0, e
                    ));
                } else if n.id != needle_id {
                    // The data CRC does not cover the header: a damaged needle id
                    // still reads clean while every live-needle lookup on this
                    // replica keeps finding the index key here. (Go parity:
                    // the check covers live needles too, not just tombstones.)
                    damaged.push(this);
                    broken.push(format!(
                        "index key {} does not match needle's Id {} on volume {}",
                        needle_id.0, n.id.0, self.volume_id.0
                    ));
                }
                Ok(())
            });
        drop(cache);
        if let Err(e) = walk {
            broken.push(format!("walk index file: {}", e));
        }

        // Reconcile the physical .dat size against the needles read.
        let want_size = total_read + SUPER_BLOCK_SIZE as i64;
        if (dat_size as i64) < want_size {
            broken.push(format!(
                "data file for volume {} is smaller ({}) than the {} needles it contains ({})",
                self.volume_id.0, dat_size, count, want_size
            ));
        } else if dat_size as i64 != want_size {
            broken.push(format!(
                "data file size for volume {} ({}) doesn't match the size for {} needles read ({})",
                self.volume_id.0, dat_size, count, want_size
            ));
        }

        (count, broken, damaged)
    }
}

/// A `.dat` scan that runs with the store lock released, built by
/// `Volume::dat_scan_plan` while the caller holds a store guard.
///
/// The start offset, the handle and the end bound are captured together
/// while the guard excludes every writer. The handle pins the inode the
/// offset was resolved against: a vacuum commit replaces `.dat` by rename,
/// and unmount or destroy close and unlink it, none of which rewrites the
/// pinned bytes. `.dat` is otherwise append-only and a failed append
/// truncates only its own bytes, so `[from, end)` holds complete records
/// that nothing rewrites while the scan runs. A short read below `end` can
/// therefore only mean the inode was truncated under the plan (an unmount
/// followed by a `VolumeCopy` of the same id reopens `.dat` with
/// `truncate(true)`), and the scan fails rather than ending as if the
/// snapshot had been read. Most fields are private so a plan can only come
/// from this module.
pub(crate) struct DatScanPlan {
    source: NeedleStreamSource,
    pub(crate) version: Version,
    from: u64,
    end: u64,
    /// `end` is where a record the index names ends, so a scan that stops
    /// before it has missed some.
    ends_at_record: bool,
    /// Records appended up to then are skipped, 0 skips none.
    since_ns: u64,
    /// The volume instance and revision the plan was taken from: after a
    /// vacuum or a re-create, the needle map's offsets name another file.
    owner: Arc<DataFileAccessControl>,
    compaction_revision: u16,
}

/// What a tail pass has to send, found by `Volume::search_tail` under a store
/// guard. The index rows are read after it is released: the files only grow,
/// and the handles pin them.
pub(crate) struct TailSearch {
    plan: DatScanPlan,
    idx_file: File,
    rows: std::ops::Range<u64>,
    /// Where the scan starts, if not at the first record of the rows.
    from: Option<u64>,
}

impl TailSearch {
    /// The scan of the records the rows name, or None when they name none.
    pub(crate) fn into_plan(self) -> Result<Option<DatScanPlan>, VolumeError> {
        let mut plan = self.plan;
        let range = dat_range_of_index_rows(self.idx_file, self.rows, plan.version, |buf, at| {
            Ok(plan.source.read_exact_at(buf, at)?)
        })?;
        Ok(range.map(|(first, end)| {
            plan.from = self.from.unwrap_or(first);
            plan.end = end;
            plan.ends_at_record = true;
            plan
        }))
    }
}

/// Where in the .dat the first record named by the index rows starts and where
/// the last one ends, or None when no row names a record. Mirrors Go's
/// datRangeOfIndexRows.
fn dat_range_of_index_rows(
    mut idx_file: File,
    rows: std::ops::Range<u64>,
    version: Version,
    read_dat: impl Fn(&mut [u8], u64) -> Result<(), VolumeError>,
) -> Result<Option<(u64, u64)>, VolumeError> {
    idx_file.seek(SeekFrom::Start(rows.start * NEEDLE_MAP_ENTRY_SIZE as u64))?;
    let mut reader = io::BufReader::new(idx_file);
    let mut range: Option<(u64, u64)> = None;
    let mut buf = [0u8; NEEDLE_MAP_ENTRY_SIZE];
    for _ in rows {
        reader.read_exact(&mut buf)?;
        let (_key, offset, _size) = idx_entry_from_bytes(&buf);
        if !offset.is_zero() {
            let at = offset.to_actual_offset() as u64;
            range = Some(range.map_or((at, at), |(lo, hi)| (lo.min(at), hi.max(at))));
        }
    }
    let Some((start, last)) = range else {
        return Ok(None);
    };
    let mut header = [0u8; NEEDLE_HEADER_SIZE];
    read_dat(&mut header, last)?;
    let (_cookie, _id, size) = Needle::parse_header(&header);
    Ok(Some((start, last + get_actual_size(size, version) as u64)))
}

/// One record visited by `DatScanPlan::scan`: the raw on-disk bytes and the
/// parsed append timestamp.
pub(crate) struct RawNeedle<'a> {
    pub header: &'a [u8],
    pub body: &'a [u8],
    #[cfg_attr(not(test), allow(dead_code))]
    pub append_at_ns: u64,
}

/// One record visited by `DatScanPlan::scan_records`, not yet parsed.
pub(crate) struct DatRecord<'a> {
    pub offset: u64,
    pub id: NeedleId,
    pub size: Size,
    /// Header and body.
    pub bytes: &'a [u8],
    version: Version,
}

impl DatRecord<'_> {
    pub(crate) fn parse(&self) -> Result<Needle, VolumeError> {
        let mut n = Needle::default();
        n.read_bytes(self.bytes, self.offset as i64, self.size, self.version)?;
        Ok(n)
    }
}

impl DatScanPlan {
    /// Visit the records in `[from, end)` in file order, the way Go's
    /// `ScanVolumeFileFrom` feeds a `VolumeFileScanner`: only the record being
    /// visited is in memory. Reads are positional and never touch the
    /// `Volume`. The pass ends `Ok` at the end of the data, at a record that
    /// does not fit before `end` (unless the index names one that ends there),
    /// or when `visit` breaks. A corrupt header
    /// fails the pass: ending early would let a truncated tail look complete.
    /// It also fails on any read error, including a short read below `end`:
    /// every byte below `end` existed when the plan was taken, so a short read
    /// means the file was truncated under the plan and the pass is incomplete.
    /// A break from `proceed`, which is also asked before a skipped record,
    /// ends the pass `Ok` too.
    pub(crate) fn scan(
        &self,
        proceed: impl FnMut() -> ControlFlow<()>,
        mut visit: impl FnMut(RawNeedle<'_>) -> ControlFlow<()>,
    ) -> Result<(), VolumeError> {
        self.scan_records(proceed, |record| {
            let append_at_ns = record.parse()?.append_at_ns;
            Ok(visit(RawNeedle {
                header: &record.bytes[..NEEDLE_HEADER_SIZE],
                body: &record.bytes[NEEDLE_HEADER_SIZE..],
                append_at_ns,
            }))
        })
    }

    /// `scan` without the parse: a visitor that skips a record never fails on
    /// a body it did not need.
    pub(crate) fn scan_records(
        &self,
        mut proceed: impl FnMut() -> ControlFlow<()>,
        mut visit: impl FnMut(DatRecord<'_>) -> Result<ControlFlow<()>, VolumeError>,
    ) -> Result<(), VolumeError> {
        let mut offset = self.from;
        while offset + NEEDLE_HEADER_SIZE as u64 <= self.end {
            let mut header = [0u8; NEEDLE_HEADER_SIZE];
            self.source
                .read_exact_at(&mut header, offset)
                .map_err(|e| self.read_error(e, offset))?;

            let (_cookie, id, size) = Needle::parse_header(&header);
            if size.0 == 0 && id.is_empty() {
                break;
            }
            // A negative size is a corrupt header: the record length it
            // implies cannot advance the scan past it, and stopping quietly
            // would let a truncated tail look complete. Go's scan fails here.
            if size.0 < 0 {
                return Err(VolumeError::Io(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "corrupt needle header at offset {offset}: size {}, record length {}",
                        size.0,
                        get_actual_size(size, self.version)
                    ),
                )));
            }

            // Nothing past `end` was a complete record when the plan was
            // taken. The size is checked against the bytes left, and the
            // whole record after it. Both run before allocating, so a corrupt
            // size cannot size the buffer. (The size check alone does not
            // keep a corrupt size out of the padding arithmetic on a volume
            // with more than 2 GiB left, which is why `padding_length` sums
            // in i64.)
            if size.0 as u64 > self.end - offset - NEEDLE_HEADER_SIZE as u64 {
                break;
            }
            let body_length = needle::needle_body_length(size, self.version) as u64;
            let total_size = NEEDLE_HEADER_SIZE as u64 + body_length;
            if offset + total_size > self.end {
                break;
            }

            if proceed().is_break() {
                return Ok(());
            }
            if self.since_ns > 0
                && read_trailer_append_at_ns(offset, size, self.version, |buf, at| {
                    self.source
                        .read_exact_at(buf, at)
                        .map_err(|e| self.read_error(e, at))
                })? <= self.since_ns
            {
                offset += total_size;
                continue;
            }

            // Match Go's ScanVolumeFileFrom: visit ALL needles including deleted ones.
            // This is critical for incremental copy where tombstones must be propagated.
            let mut record = vec![0u8; total_size as usize];
            record[..NEEDLE_HEADER_SIZE].copy_from_slice(&header);
            self.source
                .read_exact_at(
                    &mut record[NEEDLE_HEADER_SIZE..],
                    offset + NEEDLE_HEADER_SIZE as u64,
                )
                .map_err(|e| self.read_error(e, offset + NEEDLE_HEADER_SIZE as u64))?;

            let record = DatRecord {
                offset,
                id,
                size,
                bytes: &record,
                version: self.version,
            };
            if visit(record)?.is_break() {
                return Ok(());
            }
            offset += total_size;
        }
        if self.ends_at_record && offset < self.end {
            return Err(VolumeError::Io(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "no complete record at offset {offset}, before the snapshot end {}",
                    self.end
                ),
            )));
        }
        Ok(())
    }

    /// Name the snapshot in a read failure. A short read is the truncation
    /// case described on the type; every other error is passed through with
    /// the offset.
    fn read_error(&self, e: io::Error, offset: u64) -> VolumeError {
        let what = if e.kind() == io::ErrorKind::UnexpectedEof {
            "short read below the snapshot end, the dat file was truncated under the scan"
        } else {
            "read failed"
        };
        VolumeError::Io(io::Error::new(
            e.kind(),
            format!(
                "{} (offset {}, snapshot end {}): {}",
                what, offset, self.end, e
            ),
        ))
    }
}

/// Why a volume refuses all I/O, shared with its in-flight needle streams so
/// they see a mark made after they left the store lock. A leaf lock.
#[derive(Debug, Default)]
pub(crate) struct IoUnavailable(Mutex<Option<String>>);

impl IoUnavailable {
    fn set(&self, reason: String) {
        *self.0.lock().unwrap() = Some(reason);
    }

    fn is_set(&self) -> bool {
        self.0.lock().unwrap().is_some()
    }

    pub(crate) fn error(&self) -> Option<VolumeError> {
        self.0
            .lock()
            .unwrap()
            .as_ref()
            .map(|reason| VolumeError::Unavailable(reason.clone()))
    }
}

/// A needle read resolved under the data-file read lease and run after it is
/// released; the handle pins the inode, as for `DatScanPlan`.
pub(crate) struct NeedleReadPlan {
    source: NeedleStreamSource,
    offset: i64,
    size: Size,
    version: Version,
    needle_id: NeedleId,
    data_file_access_control: Arc<DataFileAccessControl>,
    io_errors: Arc<IoErrorTracker>,
    io_unavailable: Arc<IoUnavailable>,
    disk: Option<Arc<DiskQueue>>,
    load_generation: u64,
}

impl NeedleReadPlan {
    /// The needle's size in the index.
    pub(crate) fn size(&self) -> Size {
        self.size
    }

    /// Read the whole needle and verify its checksum.
    pub(crate) fn read_full(&mut self, n: &mut Needle) -> Result<(), VolumeError> {
        let (source, size, version) = (&self.source, self.size, self.version);
        let read_at = |buf: &mut [u8], at: u64| Ok(source.read_exact_at(buf, at)?);
        let result = with_offset_retry(&mut self.offset, |off| {
            parse_needle_at(&read_at, n, off, size, version)
        });
        match &result {
            Ok(()) => self.io_errors.check_read_write_error(None),
            Err(VolumeError::Io(e)) => self.io_errors.check_read_write_error(Some(e)),
            Err(_) => {}
        }
        result?;
        if needle_expired(n) {
            return Err(VolumeError::NotFound);
        }
        Ok(())
    }

    /// Read only the needle's metadata, skipping the payload.
    pub(crate) fn read_meta(&mut self, n: &mut Needle) -> Result<(), VolumeError> {
        let (source, size, version) = (&self.source, self.size, self.version);
        let read_at = |buf: &mut [u8], at: u64| Ok(source.read_exact_at(buf, at)?);
        let result = with_offset_retry(&mut self.offset, |off| {
            if version == VERSION_1 {
                // A V1 body is all data, so its "meta" is the whole record.
                let mut buf = vec![0u8; get_actual_size(size, version) as usize];
                #[cfg(test)]
                needle_read_hook::fire(n.id, buf.len());
                read_at(&mut buf, off as u64)?;
                Ok(n.read_bytes_meta_only(&buf, off, size, version)?)
            } else {
                Volume::read_needle_meta_blob_and_parse(read_at, n, off, size, version)
            }
        });
        // Report failures only: a successful meta read precedes the payload
        // read, so clearing the streak here would reset the count before
        // every failing download and the volume could never reach quarantine.
        if let Err(VolumeError::Io(e)) = &result {
            self.io_errors.check_read_write_error(Some(e));
        }
        result?;
        if n.id != self.needle_id {
            warn!(
                "index entry for needle {} resolves to needle {}; reporting not-found",
                self.needle_id.0, n.id.0
            );
            return Err(VolumeError::NotFound);
        }
        if needle_expired(n) {
            return Err(VolumeError::NotFound);
        }
        Ok(())
    }

    /// A successful meta read ended the request (e.g. HEAD), so it may reset
    /// the streak — unlike a meta read that precedes a payload read.
    pub(crate) fn note_meta_only_success(&self) {
        self.io_errors.check_read_write_error(None);
    }

    /// For a reply served from the data file, after `read_meta` filled `n`.
    pub(crate) fn into_stream_info(self, n: &Needle) -> NeedleStreamInfo {
        // V1 data starts right after the header, V2/V3 after the DataSize field.
        let data_file_offset = if self.version == VERSION_1 {
            self.offset as u64 + NEEDLE_HEADER_SIZE as u64
        } else {
            self.offset as u64 + NEEDLE_HEADER_SIZE as u64 + DATA_SIZE_SIZE as u64
        };
        NeedleStreamInfo {
            source: self.source,
            data_file_offset,
            data_size: n.data_size,
            data_file_access_control: self.data_file_access_control,
            io_unavailable: self.io_unavailable,
            io_errors: self.io_errors,
            disk: self.disk,
            needle_id: self.needle_id,
            checksum: n.checksum.0,
            append_at_ns: n.append_at_ns,
            load_generation: self.load_generation,
        }
    }
}

/// Run `read` at `offset`, retrying past the 32 GiB wrap of 4-byte offsets
/// on a size mismatch, and leave `offset` where the needle parsed.
fn with_offset_retry(
    offset: &mut i64,
    mut read: impl FnMut(i64) -> Result<(), VolumeError>,
) -> Result<(), VolumeError> {
    match read(*offset) {
        #[cfg(not(feature = "5bytes"))]
        Err(VolumeError::Needle(NeedleError::SizeMismatch { offset: o, .. }))
            if o < MAX_POSSIBLE_VOLUME_SIZE as i64 =>
        {
            *offset += MAX_POSSIBLE_VOLUME_SIZE as i64;
            read(*offset)
        }
        result => result,
    }
}

fn needle_expired(n: &Needle) -> bool {
    n.ttl.as_ref().is_some_and(|ttl| needle_outlived(n, ttl))
}

/// Whether `n` is past `ttl`, counted from its append time.
fn needle_outlived(n: &Needle, ttl: &crate::storage::needle::ttl::TTL) -> bool {
    let ttl_minutes = ttl.minutes();
    if !n.has_ttl() || ttl_minutes == 0 || !n.has_last_modified_date() {
        return false;
    }
    let written_at_ns = if n.append_at_ns != 0 {
        n.append_at_ns
    } else if n.last_modified != 0 {
        n.last_modified.saturating_mul(1_000_000_000)
    } else {
        return false;
    };
    let expire_at_ns = written_at_ns.saturating_add((ttl_minutes as u64) * 60 * 1_000_000_000);
    let now_ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64;
    now_ns >= expire_at_ns
}

/// Applies the volume TTL when the volume has one, and otherwise the needle's
/// own TTL, both counted the way reads do.
fn vacuum_ttl_expired(n: &Needle, volume_ttl: &crate::storage::needle::ttl::TTL) -> bool {
    if volume_ttl.minutes() == 0 {
        return needle_expired(n);
    }
    needle_outlived(n, volume_ttl)
}

/// What the heartbeat reports about a loaded volume's files.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct VolumeStatus {
    pub max_file_key: NeedleId,
    pub dat_file_size: u64,
    pub dat_file_mod_time: u64,
    pub content_size: u64,
    pub file_count: i64,
    pub deleted_count: i64,
    pub deleted_size: u64,
    pub compaction_revision: u16,
}

/// The status and disk footprint of a volume, read together.
#[derive(Clone, Copy)]
struct StatusSnapshot {
    status: VolumeStatus,
    disk_footprint: u64,
}

/// What status reads report instead of reading the live volume: the status a
/// compaction commit started from while it holds the volume, and the status
/// last read, for while a write holds it.
#[derive(Default)]
struct StatusState {
    commit: Option<StatusSnapshot>,
    known: Option<StatusSnapshot>,
    known_at: Option<Instant>,
    /// Of the last status read, also when that was dropped.
    max_file_key_read: NeedleId,
}

/// How long after the status of a volume was dropped a status read still waits
/// for a write in progress. On a disk that hangs the write may never be done,
/// and the first report to a master, with the server's other disks, would
/// never go out. Mirrors Go's firstStatusWait.
pub(crate) const FIRST_STATUS_WAIT: Duration = Duration::from_secs(10);

/// What a status read finds without waiting for a write.
enum StatusRead {
    Live(StatusSnapshot),
    /// The one last read: a write holds the volume.
    Earlier(StatusSnapshot),
    /// A write holds the volume and none was read. Wait until then at most.
    Held(Instant),
}

/// Lets `collect_status` read the live volume again once a commit is done.
struct CommitStatusHold<'a>(&'a Mutex<StatusState>);

impl Drop for CommitStatusHold<'_> {
    fn drop(&mut self) {
        let mut state = self.0.lock().unwrap();
        state.commit = None;
        // The status last read is the volume before the commit, read as it
        // started or by a read that ran while `io` was free between its
        // steps. Dropped, and any such read still to be kept refused, so that
        // a write right after the commit does not get the pre-commit size,
        // revision and deleted counts reported. Mirrors Go's
        // holdStatusForCommit release.
        state.known = None;
        state.known_at = Some(Instant::now());
    }
}

/// Holds `Volume::is_compacting` set; dropping it clears the flag.
pub(crate) struct CompactionClaim(Arc<AtomicBool>);

impl CompactionClaim {
    fn try_claim(flag: &Arc<AtomicBool>) -> Option<Self> {
        flag.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .ok()
            .map(|_| CompactionClaim(flag.clone()))
    }
}

impl Drop for CompactionClaim {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// A compaction copy that runs off the store lock: `.dat`/`.idx` are
/// append-only below `idx_size`, and `makeup_diff` replays what lands after.
pub(crate) struct CompactionJob {
    id: VolumeId,
    collection: String,
    src_dat: NeedleStreamSource,
    src_idx: File,
    idx_size: u64,
    cpd_path: String,
    cpx_path: String,
    version: Version,
    super_block: SuperBlock,
    preallocate: u64,
    io_errors: Arc<IoErrorTracker>,
    _claim: CompactionClaim,
}

impl CompactionJob {
    pub(crate) fn run<F>(self, progress_fn: F) -> Result<(), VolumeError>
    where
        F: Fn(i64) -> bool,
    {
        let cpd_path = &self.cpd_path;
        let cpx_path = &self.cpx_path;
        let version = self.version;

        // Write new super block with incremented compaction revision
        let mut new_sb = self.super_block.clone();
        new_sb.compaction_revision += 1;
        let sb_bytes = new_sb.to_bytes();

        let (entries, snapshot) = self.live_entries()?;
        let live: u64 = entries
            .iter()
            .map(|&(_, _, size)| get_actual_size(size, version) as u64)
            .sum();

        let mut dst = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(cpd_path)?;
        let reserved = self.preallocate.max(sb_bytes.len() as u64 + live);
        preallocate_file(&dst, reserved);
        dst.write_all(&sb_bytes)?;
        let mut new_offset = sb_bytes.len() as i64;
        let mut dst_cache =
            WriteCacheDropper::new(Some(&dst), page_cache::OP_VACUUM, new_offset as u64);
        // A fresh open, read in .dat order.
        let mut src_cache = ReadCacheDropper::new(
            match &self.src_dat {
                NeedleStreamSource::Local(f) => Some(f),
                _ => None,
            },
            page_cache::OP_VACUUM,
            true,
        );

        // Build new index in memory
        let mut new_nm = CompactNeedleMap::new();

        let mut copied = LiveTally::default();
        let mut expired = LiveTally::default();
        let mut unreadable = LiveTally::default();
        for (id, offset, size) in entries {
            // Progress callback
            if !progress_fn(offset.to_actual_offset()) {
                // Interrupted
                let _ = fs::remove_file(cpd_path);
                return Err(VolumeError::Io(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "compaction interrupted",
                )));
            }

            // Read needle from source
            let mut n = Needle {
                id,
                ..Needle::default()
            };
            let read = read_needle_with(
                |buf, at| self.src_dat.read_exact_at(buf, at).map_err(VolumeError::Io),
                &mut n,
                offset.to_actual_offset(),
                size,
                version,
            );
            src_cache.done(
                offset.to_actual_offset() as u64,
                get_actual_size(size, version) as u64,
            );
            if let Err(e) = read {
                // Record EIO for health monitoring (parity with Go's checkReadWriteError).
                if let VolumeError::Io(ref io_err) = e {
                    self.io_errors.check_read_write_error(Some(io_err));
                }
                // Only go on past the entry when the failure is one of the
                // well-known permanent-corruption shapes. A transient disk
                // fault, a tiered-read timeout, or a Windows hardware error
                // (which surfaces as a generic Io rather than UnexpectedEof)
                // must abort so an operator notices, rather than silently
                // compacting away data that might come back on retry.
                if !is_skippable_needle_read_error(&e) {
                    return Err(VolumeError::Io(io::Error::other(format!(
                        "cannot hydrate needle from file: {}",
                        e
                    ))));
                }
                if let Some(record) = self.read_damaged_record(id, offset, size, &e)? {
                    error!(
                        volume_id = self.id.0,
                        key = id.0,
                        offset = offset.to_actual_offset(),
                        size = size.0,
                        error = %e,
                        "vacuum: keeping damaged needle as it is"
                    );
                    copied.add(size);
                    dst.write_all(&record)?;
                    dst_cache.wrote(record.len() as u64);
                    new_nm.put(id, Offset::from_actual_offset(new_offset), size)?;
                    new_offset += record.len() as i64;
                    continue;
                }
                unreadable.add(size);
                error!(
                    volume_id = self.id.0,
                    key = id.0,
                    offset = offset.to_actual_offset(),
                    size = size.0,
                    error = %e,
                    "vacuum: dropping unreadable needle"
                );
                continue;
            }

            if vacuum_ttl_expired(&n, &self.super_block.ttl) {
                expired.add(size);
                debug!(
                    volume_id = self.id.0,
                    key = id.0,
                    offset = offset.to_actual_offset(),
                    size = size.0,
                    "vacuum: dropping TTL-expired needle"
                );
                continue;
            }

            if n.id != id {
                // The checksum does not cover the header.
                error!(
                    volume_id = self.id.0,
                    key = id.0,
                    offset = offset.to_actual_offset(),
                    size = size.0,
                    found = n.id.0,
                    "vacuum: the record of the needle has another id, which is put right"
                );
                n.id = id;
            }
            // Write needle to destination
            let bytes = n.write_bytes(version);
            dst.write_all(&bytes)?;
            dst_cache.wrote(bytes.len() as u64);

            // write_bytes sets n.size again: damaged flags, which the checksum
            // does not cover, can make the record shorter than it was.
            copied.add(n.size);
            new_nm.put(id, Offset::from_actual_offset(new_offset), n.size)?;
            new_offset += bytes.len() as i64;
        }

        if unreadable.count > 0 {
            warn!(
                volume_id = self.id.0,
                skipped_needles = unreadable.count,
                skipped_data_bytes = unreadable.bytes,
                "vacuum: dropped unreadable index entries during compaction"
            );
        }
        if expired.count > 0 {
            debug!(
                volume_id = self.id.0,
                expired_needles = expired.count,
                expired_data_bytes = expired.bytes,
                "vacuum: dropped TTL-expired needles"
            );
        }

        // The reservation counted needles the copy then skipped as expired or unreadable.
        trim_preallocation(&dst, self.preallocate, reserved);
        dst.sync_all()?;
        drop(dst_cache);
        drop(src_cache);

        let dst_dat_size = dst.metadata()?.len();
        if let Err(msg) = check_compacted_against_snapshot(
            self.id,
            snapshot,
            copied,
            expired,
            unreadable,
            dst_dat_size,
        ) {
            let _ = fs::remove_file(cpd_path);
            let _ = fs::remove_file(cpx_path);
            return Err(VolumeError::Io(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                msg,
            )));
        }

        // Save new index
        new_nm.save_to_idx(cpx_path)?;
        if unreadable.count > 0 {
            crate::metrics::VACUUMING_DROPPED_NEEDLES_COUNTER
                .with_label_values(&[&self.collection])
                .inc_by(unreadable.count);
        }

        Ok(())
    }

    /// The record of the needle `id` whose read failed with `e` as it is on the disk, but
    /// for the id, or None if there is none to keep. Mirrors Go's readDamagedRecord.
    fn read_damaged_record(
        &self,
        id: NeedleId,
        offset: Offset,
        size: Size,
        e: &VolumeError,
    ) -> Result<Option<Vec<u8>>, VolumeError> {
        if !keeps_damaged_record(e, self.version) {
            return Ok(None);
        }
        let mut record = vec![0u8; get_actual_size(size, self.version) as usize];
        self.src_dat
            .read_exact_at(&mut record, offset.to_actual_offset() as u64)?;
        // The read that failed may have been the one 32GB further on.
        if Size::from_bytes(&record[COOKIE_SIZE + NEEDLE_ID_SIZE..NEEDLE_HEADER_SIZE]) != size {
            return Ok(None);
        }
        // With another id, the last record of a volume makes it read-only when it is loaded.
        id.to_bytes(&mut record[COOKIE_SIZE..COOKIE_SIZE + NEEDLE_ID_SIZE]);
        Ok(Some(record))
    }

    /// Replay `.idx` up to the recorded size, as Go's `LoadFromIdx` does, and
    /// return the live entries in `.dat` order. A short read fails: treating
    /// it as the whole index would compact away every needle past it.
    /// Returns the live entries in offset order, and a tally of them taken
    /// while replaying the rows, independently of the map traversal.
    fn live_entries(&self) -> Result<(Vec<(NeedleId, Offset, Size)>, LiveTally), VolumeError> {
        let rows = self.idx_size / NEEDLE_MAP_ENTRY_SIZE as u64;
        let mut snapshot = CompactNeedleMap::new();
        let mut live = LiveTally::default();
        let mut seen = 0u64;
        // Rows past the recorded size are makeup_diff's; do not read them.
        let mut reader = io::BufReader::new((&self.src_idx).take(self.idx_size));
        let mut buf = [0u8; NEEDLE_MAP_ENTRY_SIZE];
        while seen < rows {
            match reader.read_exact(&mut buf) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
                Err(e) => return Err(e.into()),
            }
            let (key, offset, size) = idx_entry_from_bytes(&buf);
            if let Some(prior) = snapshot.get(key)
                && is_live_index_entry(prior.offset, prior.size)
            {
                live.count -= 1;
                live.bytes -= prior.size.0.max(0) as u64;
            }
            if is_live_index_entry(offset, size) {
                live.add(size);
                snapshot.put(key, offset, size)?;
            } else {
                snapshot.delete(key, offset)?;
            }
            seen += 1;
        }
        if seen < rows {
            return Err(VolumeError::Io(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!(
                    "volume {} index has {} entries, expected {}",
                    self.id.0, seen, rows
                ),
            )));
        }

        let mut entries: Vec<(NeedleId, Offset, Size)> = Vec::new();
        let _ = snapshot.ascending_visit(|id, nv| {
            if is_live_index_entry(nv.offset, nv.size) {
                entries.push((id, nv.offset, nv.size));
            }
            Ok::<(), std::convert::Infallible>(())
        });
        entries.sort_by_key(|(_, offset, _)| offset.to_actual_offset());
        Ok((entries, live))
    }
}

pub struct NeedleStreamInfo {
    /// Stream source for the dat file, local or remote.
    pub(crate) source: NeedleStreamSource,
    /// Absolute byte offset within the dat file where needle data starts.
    pub data_file_offset: u64,
    /// Size of the data payload in bytes.
    pub data_size: u32,
    /// Per-volume file access lock used to match Go's slow-read behavior.
    pub data_file_access_control: Arc<DataFileAccessControl>,
    /// Checked before each chunk: the volume can become unavailable mid-stream.
    pub(crate) io_unavailable: Arc<IoUnavailable>,
    /// Streamed chunks report read failures here and clear the streak when
    /// the whole body has been emitted, mirroring readNeedleDataInto.
    pub(crate) io_errors: Arc<IoErrorTracker>,
    /// `Volume::disk`
    pub(crate) disk: Option<Arc<DiskQueue>>,
    pub needle_id: NeedleId,
    /// Checksum stored in the needle tail, verified once the last chunk has
    /// been read — before that frame is emitted.
    pub checksum: u32,
    pub(crate) append_at_ns: u64,
    pub(crate) load_generation: u64,
}

/// A range carries no checksum of its own, so a ranged read checks the whole
/// needle's CRC the first time any range of it is read, recording the CRC of
/// each block on the way. `VERIFIED_NEEDLES` keeps those block CRCs, and later
/// ranges check just the blocks they cover, so damage that appears after the
/// first check is still caught. Entries are per volume load, so a remounted
/// copy or a compaction is checked again, and concurrent first reads of a
/// needle share one check.
static VERIFIED_NEEDLES: LazyLock<Mutex<lru::LruCache<VerifiedNeedle, Arc<[u32]>>>> =
    LazyLock::new(|| {
        Mutex::new(lru::LruCache::new(
            std::num::NonZeroUsize::new(64 * 1024).unwrap(),
        ))
    });
static VERIFYING_NEEDLES: LazyLock<Mutex<HashMap<VerifiedNeedle, Arc<VerifyingNeedle>>>> =
    LazyLock::new(Default::default);
static VOLUME_LOADS: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct VerifiedNeedle {
    load_generation: u64,
    id: NeedleId,
    append_at_ns: u64,
    checksum: u32,
}

const RANGE_CHECK_BLOCKS: u64 = 64;
const MIN_RANGE_CHECK_BLOCK_SIZE: u64 = 64 * 1024;
const MAX_RANGE_CHECK_BLOCK_SIZE: u64 = 1024 * 1024;

pub(crate) fn compacting_error(id: VolumeId) -> VolumeError {
    VolumeError::Io(io::Error::other(format!("volume {} is compacting", id)))
}

/// Keeps a needle to 64 blocks, each 64 KiB to 1 MiB, as Go's
/// rangeCheckBlockSize.
pub(crate) fn range_check_block_size(data_size: u64) -> u64 {
    let mut block_size = MIN_RANGE_CHECK_BLOCK_SIZE;
    while block_size < MAX_RANGE_CHECK_BLOCK_SIZE && data_size > RANGE_CHECK_BLOCKS * block_size {
        block_size *= 2;
    }
    block_size
}

#[derive(Default)]
struct VerifyingNeedle {
    outcome: Mutex<Option<Result<Arc<[u32]>, (io::ErrorKind, String)>>>,
    done: Condvar,
}

/// Publishes the check's outcome to the readers waiting on it, also when the
/// check unwinds.
struct VerifyingNeedleGuard {
    key: VerifiedNeedle,
    call: Arc<VerifyingNeedle>,
}

impl Drop for VerifyingNeedleGuard {
    fn drop(&mut self) {
        let mut outcome = self.call.outcome.lock().unwrap_or_else(|e| e.into_inner());
        outcome.get_or_insert_with(|| {
            Err((
                io::ErrorKind::Other,
                "needle checksum check did not finish".into(),
            ))
        });
        drop(outcome);
        self.call.done.notify_all();
        VERIFYING_NEEDLES
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.key);
    }
}

impl NeedleStreamInfo {
    /// Whether `data`, the whole payload, matches the checksum in the tail.
    pub(crate) fn checksum_matches(&self, data: &[u8]) -> bool {
        let crc = CRC::new(data);
        self.checksum == crc.0 || self.checksum == crc.legacy_value()
    }

    /// Check the whole needle's CRC before any byte of a range is sent, so a
    /// damaged replica fails the read and the reader tries another copy, and
    /// return the CRC of each block for `read_checked_range`.
    pub(crate) fn verify_checksum(&self, chunk_size: usize) -> io::Result<Arc<[u32]>> {
        let key = VerifiedNeedle {
            load_generation: self.load_generation,
            id: self.needle_id,
            append_at_ns: self.append_at_ns,
            checksum: self.checksum,
        };
        if let Some(crcs) = VERIFIED_NEEDLES
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&key)
        {
            return Ok(crcs.clone());
        }
        let (call, leader) = {
            let mut calls = VERIFYING_NEEDLES.lock().unwrap_or_else(|e| e.into_inner());
            match calls.get(&key) {
                Some(call) => (call.clone(), false),
                None => {
                    let call = Arc::new(VerifyingNeedle::default());
                    calls.insert(key, call.clone());
                    (call, true)
                }
            }
        };
        if !leader {
            let mut outcome = call.outcome.lock().unwrap_or_else(|e| e.into_inner());
            while outcome.is_none() {
                outcome = call.done.wait(outcome).unwrap_or_else(|e| e.into_inner());
            }
            return outcome
                .clone()
                .unwrap()
                .map_err(|(kind, msg)| io::Error::new(kind, msg));
        }
        let guard = VerifyingNeedleGuard { key, call };
        let result = self.read_checksum(chunk_size);
        if let Ok(crcs) = &result {
            VERIFIED_NEEDLES
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .put(key, crcs.clone());
        }
        *guard.call.outcome.lock().unwrap_or_else(|e| e.into_inner()) = Some(
            result
                .as_ref()
                .map(Arc::clone)
                .map_err(|e| (e.kind(), e.to_string())),
        );
        result
    }

    /// Read the whole payload in chunks and compare its CRC, recording the CRC
    /// of each block. A read failure counts toward the io error streak; a pass
    /// leaves the streak to the range read that follows.
    fn read_checksum(&self, chunk_size: usize) -> io::Result<Arc<[u32]>> {
        let total = self.data_size as usize;
        let block_size = range_check_block_size(self.data_size as u64) as usize;
        let mut buf = vec![0u8; chunk_size.clamp(1, total.max(1))];
        let mut crc = CRC(0);
        let mut block_crc = CRC(0);
        let mut crcs = Vec::with_capacity(total.div_ceil(block_size));
        let mut pos = 0;
        while pos < total {
            let len = buf
                .len()
                .min(total - pos)
                .min(block_size - pos % block_size);
            if let Err(e) = self
                .source
                .read_exact_at(&mut buf[..len], self.data_file_offset + pos as u64)
            {
                self.io_errors.check_read_write_error(Some(&e));
                return Err(e);
            }
            crc = crc.update(&buf[..len]);
            block_crc = block_crc.update(&buf[..len]);
            pos += len;
            if pos % block_size == 0 || pos == total {
                crcs.push(block_crc.0);
                block_crc = CRC(0);
            }
        }
        if self.checksum != crc.0 && self.checksum != crc.legacy_value() {
            crate::metrics::HANDLER_COUNTER
                .with_label_values(&[crate::metrics::ERROR_CRC])
                .inc();
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "needle data checksum {} expected {} for needle {}",
                    crc.0, self.checksum, self.needle_id
                ),
            ));
        }
        Ok(crcs.into())
    }

    /// Read whole blocks around `[start, start + length)`, check each against
    /// the CRC `verify_checksum` recorded, and return the range's bytes, so
    /// damage that appears after the needle passed its check is not served.
    pub(crate) fn read_checked_range(
        &self,
        crcs: &[u32],
        start: u64,
        length: u64,
    ) -> io::Result<Vec<u8>> {
        let block_size = range_check_block_size(self.data_size as u64);
        let span_start = start / block_size * block_size;
        let span_end = (start + length).div_ceil(block_size) * block_size;
        let span_end = span_end.min(self.data_size as u64);
        let mut buf = vec![0u8; (span_end - span_start) as usize];
        self.source
            .read_exact_at(&mut buf, self.data_file_offset + span_start)?;
        for (i, block) in buf.chunks(block_size as usize).enumerate() {
            let index = (span_start / block_size) as usize + i;
            if crcs.get(index) != Some(&CRC::new(block).0) {
                crate::metrics::HANDLER_COUNTER
                    .with_label_values(&[crate::metrics::ERROR_CRC])
                    .inc();
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "checksum mismatch in block {} of needle {}",
                        index, self.needle_id
                    ),
                ));
            }
        }
        let from = (start - span_start) as usize;
        buf.truncate(from + length as usize);
        buf.drain(..from);
        Ok(buf)
    }
}

#[derive(Clone)]
pub(crate) struct RemoteDatFile {
    backend: Arc<crate::remote_storage::s3_tier::S3TierBackend>,
    key: String,
    file_size: u64,
    modified_time: u64,
}

impl RemoteDatFile {
    /// Read up to `size` bytes at `offset`, bounded by the remote file size.
    /// Mirrors `Volume::read_dat_slice` for a remote-only backend, but holds no
    /// volume/store lock so callers can stream off the store lock entirely.
    pub(crate) fn read_slice(&self, offset: u64, size: usize) -> io::Result<Vec<u8>> {
        if size == 0 || offset >= self.file_size {
            return Ok(Vec::new());
        }
        let read_len = std::cmp::min(size as u64, self.file_size - offset) as usize;
        let mut buf = vec![0u8; read_len];
        self.read_exact_at(&mut buf, offset)?;
        Ok(buf)
    }

    pub(crate) fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        let data = self
            .backend
            .read_range_blocking(&self.key, offset, buf.len())
            .map_err(io::Error::other)?;
        Self::fill(buf, offset, data)
    }

    fn is(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.backend, &other.backend) && self.key == other.key
    }

    /// Checks that a local .dat has the size and the end of this copy.
    fn same_end(&self, dat: &File) -> io::Result<()> {
        let size = dat.metadata()?.len();
        if size != self.file_size {
            return Err(io::Error::other(format!(
                "it has {} bytes, and the remote copy {}",
                size, self.file_size
            )));
        }
        let mut end = vec![0u8; size.min(4096) as usize];
        let at = size - end.len() as u64;
        read_exact_at(dat, &mut end, at)?;
        if self.read_slice(at, end.len())? != end {
            return Err(io::Error::other("the remote copy is another one"));
        }
        Ok(())
    }

    /// `read_exact_at` that fails with `TimedOut` once `timeout` passes.
    pub(crate) fn read_exact_at_within(
        &self,
        buf: &mut [u8],
        offset: u64,
        timeout: Duration,
    ) -> io::Result<()> {
        match self
            .backend
            .read_range_blocking_within(&self.key, offset, buf.len(), timeout)
            .map_err(io::Error::other)?
        {
            Some(data) => Self::fill(buf, offset, data),
            None => Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "remote read at offset {} got no answer within {:?}",
                    offset, timeout
                ),
            )),
        }
    }

    fn fill(buf: &mut [u8], offset: u64, data: Vec<u8>) -> io::Result<()> {
        if data.len() != buf.len() {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!(
                    "remote read short read at offset {}: got {}, expected {}",
                    offset,
                    data.len(),
                    buf.len()
                ),
            ));
        }
        buf.copy_from_slice(&data);
        Ok(())
    }
}

/// A tiered volume loads without its superblock when the backend cannot serve
/// it; once a read stalls, the backend's other volumes skip it for a while.
/// Matches Go's remoteSuperBlockTimeout and remoteSuperBlockStallPeriod.
const REMOTE_SUPER_BLOCK_TIMEOUT: Duration = Duration::from_secs(10);
const REMOTE_SUPER_BLOCK_STALL_PERIOD: Duration = Duration::from_secs(60);
static REMOTE_SUPER_BLOCK_STALLS: LazyLock<Mutex<HashMap<String, Instant>>> =
    LazyLock::new(Default::default);

fn read_super_block_bytes(
    mut read: impl FnMut(&mut [u8], u64) -> Result<(), VolumeError>,
) -> Result<Vec<u8>, VolumeError> {
    let mut header = [0u8; SUPER_BLOCK_SIZE];
    read(&mut header, 0)?;

    let extra_size = u16::from_be_bytes([header[6], header[7]]);
    let mut full_buf = vec![0u8; SUPER_BLOCK_SIZE + extra_size as usize];
    full_buf[..SUPER_BLOCK_SIZE].copy_from_slice(&header);
    if extra_size > 0 {
        read(&mut full_buf[SUPER_BLOCK_SIZE..], SUPER_BLOCK_SIZE as u64)?;
    }
    Ok(full_buf)
}

fn read_remote_super_block(
    storage_name: &str,
    remote: &RemoteDatFile,
    timeout: Duration,
    stall_period: Duration,
) -> Result<Vec<u8>, VolumeError> {
    if let Some(until) = REMOTE_SUPER_BLOCK_STALLS.lock().unwrap().get(storage_name)
        && Instant::now() < *until
    {
        return Err(VolumeError::Io(io::Error::other(format!(
            "backend {} stalled on a super block read, skipped",
            storage_name
        ))));
    }
    let deadline = Instant::now() + timeout;
    let result = read_super_block_bytes(|buf, offset| {
        remote
            .read_exact_at_within(
                buf,
                offset,
                deadline.saturating_duration_since(Instant::now()),
            )
            .map_err(VolumeError::from)
    });
    match &result {
        Ok(_) => {
            REMOTE_SUPER_BLOCK_STALLS
                .lock()
                .unwrap()
                .remove(storage_name);
        }
        Err(VolumeError::Io(e)) if e.kind() == io::ErrorKind::TimedOut => {
            REMOTE_SUPER_BLOCK_STALLS
                .lock()
                .unwrap()
                .insert(storage_name.to_string(), Instant::now() + stall_period);
        }
        Err(_) => {}
    }
    result
}

// ============================================================================
// Volume
// ============================================================================

/// How much of a volume a tail has sent: the index rows it had then, which
/// count until a vacuum rewrites them or the volume is replaced. Mirrors Go's
/// TailPosition.
#[derive(Clone, Default)]
pub(crate) struct TailPosition {
    rows: u64,
    revision: u16,
    owner: Option<Arc<DataFileAccessControl>>,
}

/// The append time in the trailer of the record at `offset`, or 0 in a version
/// that has none.
fn read_trailer_append_at_ns(
    offset: u64,
    size: Size,
    version: Version,
    read_exact_at: impl FnOnce(&mut [u8], u64) -> Result<(), VolumeError>,
) -> Result<u64, VolumeError> {
    if size.0 < 0 {
        return Err(VolumeError::Io(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("needle at offset {offset} has size {}", size.0),
        )));
    }
    if version == VERSION_1 || version == VERSION_2 {
        return Ok(0);
    }
    let mut buf = [0u8; TIMESTAMP_SIZE];
    let at = offset + (NEEDLE_HEADER_SIZE + NEEDLE_CHECKSUM_SIZE) as u64 + size.0 as u64;
    read_exact_at(&mut buf, at)?;
    Ok(u64::from_be_bytes(buf))
}

/// The fields Go guards with `dataFileAccessLock`: the data and index file
/// handles, the needle map, and the append/compaction cursors that must move
/// with them. Taken briefly by read-plan resolution and held across an op by
/// writes, deletes and lifecycle transitions — the same granularity Go's
/// `*Volume` callers get from `dataFileAccessLock`, so a mounted `Arc<Volume>`
/// is safe to use with no store guard held.
///
/// Lock order when more than one lock is needed: `data_file_access_control`
/// lease first, then `io`, then `volume_info` / `super_block` / `dir_idx`;
/// the atomics have no order. Helpers that receive an `io` guard are named
/// `*_io` or `*_locked` and must never re-lock `self.io`.
pub(crate) struct VolumeIo {
    dat_file: Option<File>,
    /// How `dat_file` is read, per `-dat.readMode`; replaced with it.
    dat_reader: Option<Arc<DatReader>>,
    remote_dat_file: Option<RemoteDatFile>,
    nm: Option<NeedleMap>,
    /// Make the next .dat or .idx flush fail, so tests can exercise the durable
    /// write's failure paths without a real disk fault.
    #[cfg(test)]
    fail_fsync_for_test: bool,
    #[cfg(test)]
    fail_idx_sync_for_test: bool,
    #[cfg(test)]
    fail_truncate_for_test: bool,
    #[cfg(test)]
    fail_redb_load_for_test: bool,
    /// Needle ids whose .dat append fails with a media error.
    #[cfg(test)]
    fail_append_for_test: HashSet<NeedleId>,
    last_append_at_ns: u64,
    last_write_append_at_ns: u64, // AppendAtNs of the newest write; tombstones don't move it
    last_write_needle_key: NeedleId, // the write behind the watermark
    last_write_deleted: bool,     // that write was deleted, so recovery has to rescan
    keep_last_modified_ts_on_load: bool,
    last_compact_index_offset: u64,
    last_compact_revision: u16,
}

impl VolumeIo {
    /// Takes in that a needle was written and indexed.
    fn note_write(&mut self, id: NeedleId, append_at_ns: u64) {
        self.last_write_append_at_ns = append_at_ns;
        self.last_write_needle_key = id;
        self.last_write_deleted = false;
    }

    /// Lets go of what a failed load has opened, as Go's `load` does.
    fn drop_handles(&mut self) {
        self.nm = None;
        self.dat_file = None;
        self.dat_reader = None;
        self.remote_dat_file = None;
    }
}

/// How long a write may take before heartbeats report its disk as stalled, for
/// the master to assign volumes on others.
pub(crate) const STALLED_WRITE_TIME: Duration = Duration::from_secs(5);

fn unix_nanos() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as i64
}

/// Clears `writing_since` when the write is done, however it ends.
struct Writing<'a>(&'a AtomicI64);

impl Drop for Writing<'_> {
    fn drop(&mut self) {
        self.0.store(0, Ordering::Relaxed);
    }
}

pub struct Volume {
    pub id: VolumeId,
    dir: String,
    /// Moves only in load's --dir.idx adopt-back and `relocate_index_to`;
    /// kept off the `io` lock so path building never contends with I/O.
    dir_idx: RwLock<String>,
    pub collection: String,

    io: RwLock<VolumeIo>,

    #[cfg(test)]
    dat_syncs_for_test: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    idx_syncs_for_test: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    on_flush_dat_for_test: Mutex<Option<Box<dyn FnOnce(&Volume) + Send>>>,
    needle_map_kind: NeedleMapKind,
    data_file_access_control: Arc<DataFileAccessControl>,
    /// Serializes a data-file mutation with the sync that makes it durable:
    /// write, delete and lifecycle paths hold it for their whole critical
    /// section, while the fsync itself runs with only the `io` read guard so
    /// readers of this volume do not wait on it. Lock order is
    /// `data_file_sync_lock` -> `data_file_access_control` -> `io`.
    data_file_sync_lock: std::sync::Mutex<()>,
    /// When the write, delete or batch that holds `data_file_sync_lock` began,
    /// in unix nanoseconds, and 0 without one. Mirrors Go's writingSince.
    writing_since: AtomicI64,

    pending_writes: Arc<PendingWrites>,
    replicated_writes: Arc<ReplicatedWrites>,

    /// Go's superBlockAccessLock.
    super_block: RwLock<SuperBlock>,

    /// Go's noWriteLock pair packed atomically: bit0 = no_write_or_delete
    /// (no writes, no deletes), bit1 = no_write_can_delete (no writes, deletes
    /// allowed). Read via `no_write_flags`.
    no_write: AtomicU8,

    /// Set between `stop_writes` and `resume_writes`. Mirrors Go's
    /// writesStopped.
    writes_stopped: AtomicBool,

    /// Set when a failed recovery leaves the .dat/index pair unverified: all
    /// I/O is refused and a `.unavailable` marker keeps the volume quarantined
    /// across restarts. Mirrors Go's ioUnavailable.
    io_unavailable: Arc<IoUnavailable>,

    /// Shared flag from the parent DiskLocation indicating low disk space.
    /// Matches Go's `v.location.isDiskSpaceLow` checked in `IsReadOnly()`.
    pub location_disk_space_low: Arc<AtomicBool>,
    /// Shared flag from the parent DiskLocation: its filesystem turned
    /// read-only. Go's `v.location.turnedReadOnly`.
    pub location_read_only: Arc<AtomicU64>,

    last_modified_ts_seconds: AtomicU64,
    pub last_disk_check_ns: Arc<std::sync::atomic::AtomicI64>, // for phantom volume detection cache

    /// Shared with an in-flight `CompactionJob`, which runs off the store lock.
    is_compacting: Arc<AtomicBool>,

    /// Go's statusLock with commitStatus and known: while a compaction commit
    /// holds the volume, `collect_status` answers with the status it started
    /// from instead of waiting out the reload, and while a write holds `io`,
    /// with the status last read.
    status_state: Mutex<StatusState>,
    /// A background read that replaces the last status read is under way.
    refreshing_status: AtomicBool,
    /// How many status reads asked for that background read, so it reads
    /// again for any asked after it set out.
    refresh_asked: AtomicU64,

    /// Set by `close` under the write lease: the handle is detached from the
    /// store. An `Arc<Volume>` outliving its mount (unmount, delete, or a
    /// remount that published a replacement) must fail closed instead of
    /// touching files the new instance owns.
    closed: AtomicBool,

    /// Compaction speed limit in bytes per second (0 = unlimited).
    pub compaction_byte_per_second: AtomicI64,

    /// Consecutive storage-media errors and the quarantine they lead to,
    /// for volume health monitoring.
    io_errors: Arc<IoErrorTracker>,

    /// Changes on every load, including a compaction commit.
    load_generation: AtomicU64,

    /// Client reads, kept in memory for picking volumes by read recency: the
    /// unix second of the last one, and the second counting started, when the
    /// volume was first loaded. A compaction commit reloads but keeps both.
    last_read_at_second: AtomicI64,
    reads_counted_since: AtomicI64,

    /// Protobuf VolumeInfo for tiered storage (.vif file), Go's
    /// volumeInfoRWLock domain.
    ///
    /// Private: `volume_info.files` and the write mode derived from it are the
    /// same fact, so outside callers edit the list through
    /// [`Volume::update_remote_files`] and read it through
    /// [`Volume::volume_info`].
    volume_info: RwLock<PbVolumeInfo>,
}

const NO_WRITE_OR_DELETE: u8 = 1;
const NO_WRITE_CAN_DELETE: u8 = 2;

#[derive(Default)]
struct PendingWrites(Mutex<HashMap<NeedleId, Vec<Arc<TrackedWrite>>>>);

struct TrackedWrite {
    cookie: Cookie,
    cancelled: AtomicBool,
    /// Set when the write returns, for the writes of its id that entered
    /// after it and wait for it before comparing (see `Volume::check_rewrite`).
    returned: tokio::sync::watch::Sender<bool>,
    /// Whether the write has entered the volume: false for an upload tracked
    /// before its body is read, until it reaches the write path. Only writes
    /// that entered are waited for, since an upload still coming in may itself
    /// be about to wait for this one.
    entered: AtomicBool,
    /// The write of the same id this one still has to wait for: the latest
    /// that had entered when this one did, and None once the wait is over.
    /// Each write waits for its predecessor before it returns, so the chain
    /// orders every write of the id while each holds one link, however many
    /// are queued. A write that returns before its wait is over (an upload
    /// whose client went away) leaves its link here, and its successor
    /// waits for that write instead, as it would have. Mirrors Go's
    /// PendingWrite.earlier, whose writes cannot leave mid-wait.
    waits_for: Mutex<Option<Arc<TrackedWrite>>>,
}

impl PendingWrites {
    /// Sets `flag` as the latest write of its id to enter the volume and
    /// links it to the one that entered before it. `writes` keeps the writes
    /// that entered in the order they did, after the uploads still coming in
    /// that were tracked before them.
    fn enter(writes: &mut Vec<Arc<TrackedWrite>>, flag: &Arc<TrackedWrite>) {
        if let Some(at) = writes.iter().position(|w| Arc::ptr_eq(w, flag)) {
            writes.remove(at);
        }
        *flag.waits_for.lock().unwrap() = writes
            .iter()
            .rev()
            .find(|w| w.entered.load(Ordering::Acquire))
            .cloned();
        flag.entered.store(true, Ordering::Release);
        writes.push(flag.clone());
    }
}

/// A write that has not returned yet, an upload from before its body is read.
/// A delete of its needle in that window cancels it: the write may still be
/// parsed or queued behind the volume locks, and landing after the delete would
/// revive the needle on this copy alone. Dropping it untracks the write.
pub struct PendingWrite {
    writes: Arc<PendingWrites>,
    id: NeedleId,
    flag: Arc<TrackedWrite>,
    /// What the write learned, before the volume locks, about the record of
    /// its id it replaces; see `Volume::check_rewrite`.
    rewrite: Option<RewriteCheck>,
}

impl PendingWrite {
    /// Marks an upload tracked before its body was read as entering the
    /// volume, behind the latest write of its id that had entered. Called by
    /// `wait_for_earlier_writes` if the write has not entered yet.
    pub fn enter(&mut self) {
        if self.flag.entered.load(Ordering::Acquire) {
            return;
        }
        let mut by_id = self.writes.0.lock().unwrap();
        PendingWrites::enter(by_id.entry(self.id).or_default(), &self.flag);
    }

    /// Waits for the writes of the same id that were pending when this one
    /// entered, as the volume locks would make it wait anyway. A write sent
    /// again while its first copy still waits for the locks (a replica
    /// forward whose primary gave up) then compares itself with that copy in
    /// `Volume::check_rewrite` instead of finding no record and comparing
    /// under the locks after the copy landed. Async, so a wait holds no
    /// thread that the earlier write may need to finish.
    pub async fn wait_for_earlier_writes(&mut self) {
        self.enter();
        loop {
            let earlier = self.flag.waits_for.lock().unwrap().clone();
            let Some(earlier) = earlier else {
                return;
            };
            // The sender lives as long as `earlier`, so this ends only when
            // that write has returned.
            let _ = earlier.returned.subscribe().wait_for(|r| *r).await;
            // Whatever it still had to wait for when it returned, this one
            // waits for in its place.
            let rest = earlier.waits_for.lock().unwrap().clone();
            *self.flag.waits_for.lock().unwrap() = rest;
        }
    }
}

/// Mirrors Go's replicatedWrites: one replicated write of a needle at a time.
#[derive(Default)]
struct ReplicatedWrites(Mutex<HashMap<NeedleId, Arc<tokio::sync::Mutex<()>>>>);

/// Holds the turn of a replicated write of its needle until dropped.
pub struct ReplicatedWriteTurn {
    writes: Arc<ReplicatedWrites>,
    id: NeedleId,
    held: Option<tokio::sync::OwnedMutexGuard<()>>,
}

impl Drop for ReplicatedWriteTurn {
    fn drop(&mut self) {
        self.held = None;
        let mut by_id = self.writes.0.lock().unwrap();
        // Only the map still has it: no write holds or waits for the turn.
        if by_id
            .get(&self.id)
            .is_some_and(|turn| Arc::strong_count(turn) == 1)
        {
            by_id.remove(&self.id);
        }
    }
}

/// What a write of a file id the volume already holds learned about the
/// record it replaces before taking the volume's locks: whether the record
/// holds the same cookie, checksum and data (`is_file_unchanged`'s answer)
/// and the record's header for the cookie check. Valid only while the needle
/// map still points at the same offset and size of the same loaded files.
struct RewriteCheck {
    offset: Offset,
    size: Size,
    compaction_revision: u16,
    load_generation: u64,
    /// Cookie, id and size, and the flags when the record was read to its end.
    stored: Needle,
    same: bool,
}

/// The most of a stored record `check_rewrite` holds at a time: every rewrite
/// comparing at once holds one such buffer.
const REWRITE_COMPARE_CHUNK: usize = 256 * 1024;

/// A write cancelled before it appends is refused: its delete may already be
/// durable, and an unsynced row could outlive its tombstone.
fn is_cancelled_write(pending: Option<&PendingWrite>) -> bool {
    pending.is_some_and(PendingWrite::is_cancelled)
}

impl PendingWrite {
    pub fn is_cancelled(&self) -> bool {
        self.flag.cancelled.load(Ordering::Acquire)
    }
}

impl Drop for PendingWrite {
    fn drop(&mut self) {
        let mut by_id = self.writes.0.lock().unwrap();
        self.flag.returned.send_replace(true);
        if let Some(writes) = by_id.get_mut(&self.id) {
            writes.retain(|w| !Arc::ptr_eq(w, &self.flag));
            if writes.is_empty() {
                by_id.remove(&self.id);
            }
        }
    }
}

/// What a volume is created with beyond its id, directories and index kind:
/// the tail of Go's `NewVolume` argument list. The default is an empty
/// collection with no replication, no TTL and no preallocation at the
/// current needle version, which is what most tests want.
#[derive(Clone, Copy, Debug)]
pub struct VolumeSpec<'a> {
    pub collection: &'a str,
    pub replica_placement: Option<ReplicaPlacement>,
    pub ttl: Option<crate::storage::needle::ttl::TTL>,
    /// Bytes to reserve for the .dat up front; 0 grows on demand.
    pub preallocate: u64,
    pub version: Version,
}

impl Default for VolumeSpec<'_> {
    fn default() -> Self {
        VolumeSpec {
            collection: "",
            replica_placement: None,
            ttl: None,
            preallocate: 0,
            version: Version::current(),
        }
    }
}

impl Volume {
    /// Create and load a volume from disk.
    pub fn new(
        dirname: &str,
        dir_idx: &str,
        id: VolumeId,
        needle_map_kind: NeedleMapKind,
        spec: &VolumeSpec<'_>,
    ) -> Result<Self, VolumeError> {
        let VolumeSpec {
            collection,
            replica_placement,
            ttl,
            preallocate,
            version,
        } = *spec;
        let v = Volume {
            id,
            dir: dirname.to_string(),
            dir_idx: RwLock::new(dir_idx.to_string()),
            collection: collection.to_string(),
            io: RwLock::new(VolumeIo {
                dat_file: None,
                dat_reader: None,
                remote_dat_file: None,
                nm: None,
                #[cfg(test)]
                fail_fsync_for_test: false,
                #[cfg(test)]
                fail_idx_sync_for_test: false,
                #[cfg(test)]
                fail_truncate_for_test: false,
                #[cfg(test)]
                fail_redb_load_for_test: false,
                #[cfg(test)]
                fail_append_for_test: HashSet::new(),
                last_append_at_ns: 0,
                last_write_append_at_ns: 0,
                last_write_needle_key: NeedleId(0),
                last_write_deleted: false,
                keep_last_modified_ts_on_load: false,
                last_compact_index_offset: 0,
                last_compact_revision: 0,
            }),
            #[cfg(test)]
            dat_syncs_for_test: Default::default(),
            #[cfg(test)]
            idx_syncs_for_test: Default::default(),
            #[cfg(test)]
            on_flush_dat_for_test: Default::default(),
            needle_map_kind,
            data_file_access_control: Arc::new(DataFileAccessControl::default()),
            data_file_sync_lock: std::sync::Mutex::new(()),
            writing_since: AtomicI64::new(0),
            pending_writes: Arc::default(),
            replicated_writes: Arc::default(),
            super_block: RwLock::new(SuperBlock {
                replica_placement: replica_placement.unwrap_or_default(),
                ttl: ttl.unwrap_or(crate::storage::needle::ttl::TTL::EMPTY),
                ..SuperBlock::default()
            }),
            no_write: AtomicU8::new(0),
            writes_stopped: AtomicBool::new(false),
            io_unavailable: Arc::default(),
            location_disk_space_low: Arc::new(AtomicBool::new(false)),
            location_read_only: Arc::new(AtomicU64::new(0)),
            last_modified_ts_seconds: AtomicU64::new(0),
            last_disk_check_ns: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            is_compacting: Arc::new(AtomicBool::new(false)),
            status_state: Mutex::default(),
            refreshing_status: AtomicBool::new(false),
            refresh_asked: AtomicU64::new(0),
            closed: AtomicBool::new(false),
            compaction_byte_per_second: AtomicI64::new(0),
            io_errors: Arc::default(),
            load_generation: AtomicU64::new(0),
            last_read_at_second: AtomicI64::new(0),
            reads_counted_since: AtomicI64::new(0),
            volume_info: RwLock::new(PbVolumeInfo::default()),
        };

        v.load(true, true, preallocate, version)?;
        Ok(v)
    }

    /// Build a minimal, unloaded Volume holding only the identity/path fields
    /// reconcile_compact_state needs. Used by the disk-location load pre-pass to
    /// recover an interrupted commit before the volume itself is loaded.
    pub fn new_unloaded(dirname: &str, dir_idx: &str, collection: &str, id: VolumeId) -> Self {
        Volume {
            id,
            dir: dirname.to_string(),
            dir_idx: RwLock::new(dir_idx.to_string()),
            collection: collection.to_string(),
            io: RwLock::new(VolumeIo {
                dat_file: None,
                dat_reader: None,
                remote_dat_file: None,
                nm: None,
                #[cfg(test)]
                fail_fsync_for_test: false,
                #[cfg(test)]
                fail_idx_sync_for_test: false,
                #[cfg(test)]
                fail_truncate_for_test: false,
                #[cfg(test)]
                fail_redb_load_for_test: false,
                #[cfg(test)]
                fail_append_for_test: HashSet::new(),
                last_append_at_ns: 0,
                last_write_append_at_ns: 0,
                last_write_needle_key: NeedleId(0),
                last_write_deleted: false,
                keep_last_modified_ts_on_load: false,
                last_compact_index_offset: 0,
                last_compact_revision: 0,
            }),
            #[cfg(test)]
            dat_syncs_for_test: Default::default(),
            #[cfg(test)]
            idx_syncs_for_test: Default::default(),
            #[cfg(test)]
            on_flush_dat_for_test: Default::default(),
            needle_map_kind: NeedleMapKind::InMemory,
            data_file_access_control: Arc::new(DataFileAccessControl::default()),
            data_file_sync_lock: std::sync::Mutex::new(()),
            writing_since: AtomicI64::new(0),
            pending_writes: Arc::default(),
            replicated_writes: Arc::default(),
            super_block: RwLock::new(SuperBlock::default()),
            no_write: AtomicU8::new(0),
            writes_stopped: AtomicBool::new(false),
            io_unavailable: Arc::default(),
            location_disk_space_low: Arc::new(AtomicBool::new(false)),
            location_read_only: Arc::new(AtomicU64::new(0)),
            last_modified_ts_seconds: AtomicU64::new(0),
            last_disk_check_ns: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            is_compacting: Arc::new(AtomicBool::new(false)),
            status_state: Mutex::default(),
            refreshing_status: AtomicBool::new(false),
            refresh_asked: AtomicU64::new(0),
            closed: AtomicBool::new(false),
            compaction_byte_per_second: AtomicI64::new(0),
            io_errors: Arc::default(),
            load_generation: AtomicU64::new(0),
            last_read_at_second: AtomicI64::new(0),
            reads_counted_since: AtomicI64::new(0),
            volume_info: RwLock::new(PbVolumeInfo::default()),
        }
    }

    /// Identifies this volume instance: a re-created or remounted volume gets
    /// a new one, even at the same compaction revision.
    pub(crate) fn instance(&self) -> Arc<DataFileAccessControl> {
        self.data_file_access_control.clone()
    }

    /// The mutation/sync serializer, for callers that manage the access
    /// lease themselves (the `_held` lifecycle paths). Same lock order as
    /// everywhere else: sync lock first, then the write lease, then `io`.
    pub(crate) fn data_file_sync_lock(&self) -> &std::sync::Mutex<()> {
        &self.data_file_sync_lock
    }

    /// Callers hold `data_file_sync_lock` for longer than the result.
    fn begin_writing(&self) -> Writing<'_> {
        self.writing_since.store(unix_nanos(), Ordering::Relaxed);
        Writing(&self.writing_since)
    }

    /// Whether a write has been running for longer than STALLED_WRITE_TIME.
    pub(crate) fn write_stalled(&self) -> bool {
        let since = self.writing_since.load(Ordering::Relaxed);
        since != 0 && unix_nanos() - since > STALLED_WRITE_TIME.as_nanos() as i64
    }

    #[cfg(test)]
    pub(crate) fn age_write_for_test(&self) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while self.writing_since.load(Ordering::Relaxed) == 0 {
            assert!(Instant::now() < deadline, "no write has begun");
            std::thread::yield_now();
        }
        self.writing_since.store(1, Ordering::Relaxed);
    }

    pub(crate) fn is_instance(&self, instance: &Arc<DataFileAccessControl>) -> bool {
        Arc::ptr_eq(instance, &self.data_file_access_control)
    }

    /// Returns true if the volume is currently being compacted.
    pub fn is_compacting(&self) -> bool {
        self.is_compacting.load(Ordering::Acquire)
    }

    /// Confirms a missing `.dat` while holding the compaction claim: a commit
    /// on Windows removes the `.dat` before it renames the compacted one in.
    /// `settled` is false when a compaction holds the claim and the check must
    /// wait. Mirrors Go's dataFileMissing.
    pub fn data_file_missing(&self) -> (bool, bool) {
        let dat = self.file_name(".dat");
        if Path::new(&dat).exists() {
            return (false, true);
        }
        let Some(_claim) = CompactionClaim::try_claim(&self.is_compacting) else {
            return (false, false);
        };
        (!Path::new(&dat).exists(), true)
    }

    /// True once `close` ran: this handle is detached and any operation that
    /// would change files must refuse it. A remounted volume is a different
    /// `Volume`, so a stale `Arc` sees this set.
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Go's noWriteLock pair as one atomic snapshot, so a reader never sees
    /// one flag updated without the other: `(no_write_or_delete,
    /// no_write_can_delete)`.
    fn no_write_flags(&self) -> (bool, bool) {
        let flags = self.no_write.load(Ordering::Acquire);
        (
            flags & NO_WRITE_OR_DELETE != 0,
            flags & NO_WRITE_CAN_DELETE != 0,
        )
    }

    fn set_no_write_flag(&self, flag: u8, on: bool) {
        if on {
            self.no_write.fetch_or(flag, Ordering::AcqRel);
        } else {
            self.no_write.fetch_and(!flag, Ordering::AcqRel);
        }
    }

    /// A snapshot of the superblock (Go's superBlockAccessLock domain).
    pub fn super_block(&self) -> SuperBlock {
        self.super_block.read().unwrap().clone()
    }

    pub(crate) fn compacting_error(&self) -> VolumeError {
        compacting_error(self.id)
    }

    // ---- File naming (matching Go) ----

    /// Base filename: dir/collection_id or dir/id
    pub fn data_file_name(&self) -> String {
        volume_file_name(&self.dir, &self.collection, self.id)
    }

    pub fn index_file_name(&self) -> String {
        volume_file_name(&self.dir_idx.read().unwrap(), &self.collection, self.id)
    }

    /// Adjust for existing volumes with .idx together with .dat files: an index
    /// already beside the data keeps serving after --dir.idx named a different
    /// directory.
    fn use_index_beside_data(&self) {
        if *self.dir_idx.read().unwrap() != self.dir
            && Path::new(&format!("{}.idx", self.data_file_name())).exists()
        {
            *self.dir_idx.write().unwrap() = self.dir.clone();
        }
    }

    pub fn file_name(&self, ext: &str) -> String {
        match ext {
            ".idx" | ".cpx" | ".ldb" | ".cpldb" | ".rdb" => {
                format!("{}{}", self.index_file_name(), ext)
            }
            _ => {
                format!("{}{}", self.data_file_name(), ext)
            }
        }
    }

    pub fn version(&self) -> Version {
        let version = self.volume_info.read().unwrap().version;
        if version != 0 {
            Version(version as u8)
        } else {
            self.super_block.read().unwrap().version
        }
    }

    // ---- Loading ----

    fn load(
        &self,
        also_load_index: bool,
        create_dat_if_missing: bool,
        preallocate: u64,
        version: Version,
    ) -> Result<(), VolumeError> {
        let mut io = self.io.write().unwrap();
        self.load_io(
            &mut io,
            also_load_index,
            create_dat_if_missing,
            preallocate,
            version,
        )
    }

    /// `load` with the `self.io` write guard already held, for callers like
    /// `commit_compact` that swap the data file under the guard.
    fn load_io(
        &self,
        io: &mut VolumeIo,
        also_load_index: bool,
        create_dat_if_missing: bool,
        preallocate: u64,
        version: Version,
    ) -> Result<(), VolumeError> {
        self.load_generation.store(
            VOLUME_LOADS.fetch_add(1, Ordering::Relaxed) + 1,
            Ordering::Relaxed,
        );
        // Count client reads from the first load on; a reload keeps the counts.
        let loaded_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        let _ = self.reads_counted_since.compare_exchange(
            0,
            loaded_at,
            Ordering::Relaxed,
            Ordering::Relaxed,
        );
        let dat_path = self.file_name(".dat");
        let mut already_has_super_block = false;

        let has_volume_info_file = self.load_vif(io)?;

        {
            let vi = self.volume_info.read().unwrap();
            if vi.read_only && vi.files.is_empty() {
                if vi.read_only_can_delete {
                    self.set_no_write_flag(NO_WRITE_CAN_DELETE, true);
                } else {
                    self.set_no_write_flag(NO_WRITE_OR_DELETE, true);
                }
            }
        }

        if self.has_remote_file() {
            self.load_remote_dat_file_io(io)?;
            let modified_time = self
                .volume_info
                .read()
                .unwrap()
                .files
                .first()
                .map(|f| f.modified_time)
                .unwrap_or(0);
            if modified_time > 0 {
                self.last_modified_ts_seconds
                    .store(modified_time, Ordering::Relaxed);
            } else if let Ok(metadata) = fs::metadata(self.vif_path()) {
                self.last_modified_ts_seconds.store(
                    metadata
                        .modified()
                        .unwrap_or(SystemTime::UNIX_EPOCH)
                        .duration_since(UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_secs(),
                    Ordering::Relaxed,
                );
            }
            already_has_super_block = true;
        } else if Path::new(&dat_path).exists() {
            let metadata = fs::metadata(&dat_path)?;

            // Try to open read-write; fall back to read-only
            match open_volume_file(OpenOptions::new().read(true).write(true), &dat_path) {
                Ok(file) => {
                    io.dat_file = Some(file);
                }
                Err(e)
                    if e.kind() == io::ErrorKind::PermissionDenied
                        || e.kind() == io::ErrorKind::ReadOnlyFilesystem =>
                {
                    io.dat_file = Some(open_volume_file(OpenOptions::new().read(true), &dat_path)?);
                    self.set_no_write_flag(NO_WRITE_OR_DELETE, true);
                }
                Err(e) => return Err(e.into()),
            }

            if !io.keep_last_modified_ts_on_load {
                self.last_modified_ts_seconds.store(
                    metadata
                        .modified()
                        .unwrap_or(SystemTime::UNIX_EPOCH)
                        .duration_since(UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_secs(),
                    Ordering::Relaxed,
                );
            }

            if metadata.len() >= SUPER_BLOCK_SIZE as u64 {
                already_has_super_block = true;
            }
        } else if create_dat_if_missing {
            // Create directory if needed
            if let Some(parent) = Path::new(&dat_path).parent() {
                fs::create_dir_all(parent)?;
            }
            let file = open_volume_file(
                OpenOptions::new().read(true).write(true).create(true),
                &dat_path,
            )?;
            preallocate_file(&file, preallocate);
            io.dat_file = Some(file);
        } else {
            return Err(VolumeError::Io(io::Error::new(
                io::ErrorKind::NotFound,
                format!("volume data file {} does not exist", dat_path),
            )));
        }

        io.dat_reader = io
            .dat_file
            .as_ref()
            .map(|f| Arc::new(DatReader::open(f, &dat_path, dat_read_mode())));
        let mut remote_super_block_failed = false;
        if already_has_super_block {
            match self.read_super_block(io) {
                Ok(()) => {
                    let sb_version = self.super_block.read().unwrap().version;
                    if !sb_version.is_supported() {
                        return Err(VolumeError::UnsupportedVersion(sb_version.0));
                    }
                    // Match Go: v.volumeInfo.Version = uint32(v.SuperBlock.Version)
                    self.volume_info.write().unwrap().version = sb_version.0 as u32;
                }
                Err(e) if self.has_remote_file() => {
                    warn!(
                        volume_id = self.id.0,
                        error = %e,
                        "failed to read remote super block during load"
                    );
                    remote_super_block_failed = true;
                    self.apply_vif_replication(false)?;
                }
                Err(e) => return Err(e),
            }
        } else {
            self.maybe_write_super_block(io, version)?;
        }

        if also_load_index {
            self.use_index_beside_data();

            // A changed --dir.idx leaves the new directory without an index.
            // The .dat still holds every row, so rebuild rather than mount the
            // volume with every needle invisible.
            if !self.has_remote_file()
                && !Path::new(&self.file_name(".idx")).exists()
                && self.current_dat_file_size_io(io)? > SUPER_BLOCK_SIZE as u64
            {
                match self.rebuild_idx_file() {
                    Ok(()) => info!(
                        volume_id = self.id.0,
                        idx = %self.file_name(".idx"),
                        "rebuilt the index from the data file"
                    ),
                    // The index dir refuses writes: the in-memory loader
                    // rebuilds the rows to a temp file instead of skipping
                    // the volume (mirrors Go's rebuiltIdx path).
                    Err(e) if is_read_only_mount(&self.dir_idx.read().unwrap()) => {
                        warn!(
                            volume_id = self.id.0,
                            error = %e,
                            "index dir is read-only; indexing .dat in memory"
                        );
                    }
                    Err(e) => return Err(e),
                }
            }

            // Recover rows that deletes on a tiered read-only volume overwrote
            // at the front of .idx. Best effort: a volume that cannot be
            // repaired is still servable for everything the surviving rows
            // index.
            if remote_super_block_failed {
                debug!(
                    volume_id = self.id.0,
                    "remote backend unavailable, not recovering overwritten .idx rows on this load"
                );
            } else {
                match self.repair_idx_head_tombstones(io) {
                    Ok(0) => {}
                    Ok(restored) => info!(
                        volume_id = self.id.0,
                        restored, "recovered overwritten .idx rows from .dat"
                    ),
                    Err(e) => warn!(
                        volume_id = self.id.0,
                        error = %e,
                        "recover overwritten .idx rows"
                    ),
                }
            }

            // The permission bits still allow writing on a read-only mount;
            // a writable .dat beside an index directory that cannot record
            // the index loads as no_write_or_delete, same as Go.
            if !self.no_write_flags().0 && is_read_only_mount(&self.dir_idx.read().unwrap()) {
                self.set_no_write_flag(NO_WRITE_OR_DELETE, true);
            }

            // A crash between the .dat append and the .idx append leaves a
            // .dat tail no index entry covers. Re-index complete needles and
            // cut an incomplete remainder before the index loads, so the
            // recovered rows land in the needle map and inside its append
            // offset. Mirrors Go running repairUnindexedDatTail inside
            // CheckVolumeDataIntegrity ahead of the needle map load. Only a
            // volume about to load writable is repaired.
            // A no_write_can_delete volume still appends tombstone records on
            // delete, so it tears tails the same way and gets the same repair.
            if !self.has_remote_file() && !self.no_write_flags().0 {
                // An empty .idx gets the same repair: every check below
                // skips an empty index on its own, so a tail the repair
                // cannot explain there fails the load like in Go rather
                // than warn and load writable.
                let idx_empty = fs::metadata(self.file_name(".idx"))
                    .map(|m| m.len() == 0)
                    .unwrap_or(false);
                match self.repair_unindexed_dat_tail(io) {
                    Ok(()) => {}
                    Err(e) if e.is_not_torn() && !idx_empty => warn!(
                        volume_id = self.id.0,
                        error = %e,
                        "unindexed .dat tail not repaired"
                    ),
                    // The index refusing a read-write open is the same failure
                    // Go reports opening it ahead of the check: it fails the
                    // load rather than only the repair.
                    Err(TailRepairError::OpenIndex(e)) => return Err(e),
                    Err(e) => {
                        // A repair that could not complete must not load the
                        // volume writable on files it half-fixed: the check
                        // fails as in Go, so the volume loads read-only.
                        self.set_no_write_flag(NO_WRITE_OR_DELETE, true);
                        warn!(
                            volume_id = self.id.0,
                            error = %e,
                            "repair unindexed .dat tail"
                        );
                    }
                }
            }

            self.load_index(io)?;

            // Match Go: CheckVolumeDataIntegrity after loading index (volume_loading.go L154-159)
            // Only for non-remote volumes (remote storage may not have local .dat)
            if !self.has_remote_file() {
                if let Err(e) = self.check_volume_data_integrity(io) {
                    self.set_no_write_flag(NO_WRITE_OR_DELETE, true);
                    warn!(
                        volume_id = self.id.0,
                        error = %e,
                        "volumeDataIntegrityChecking failed"
                    );
                }
                if !io.keep_last_modified_ts_on_load {
                    self.recover_last_modified_ts(io);
                }

                // Structural check: no .idx entry may reference bytes past the
                // end of .dat. The needle map's load walk above already
                // populated max_needle_end, so this is a numeric comparison
                // — no extra disk I/O. A violation marks the volume read-only
                // so vacuum doesn't silently drop reachable data based on a
                // corrupt .idx left over from a crashed batched write.
                if let Some(ref nm) = io.nm
                    && let Ok(dat_size) = self.current_dat_file_size_io(io)
                {
                    let max_end = nm.max_needle_end();
                    if dat_size > 0 && max_end > dat_size as i64 {
                        self.set_no_write_flag(NO_WRITE_OR_DELETE, true);
                        warn!(
                            volume_id = self.id.0,
                            max_needle_end = max_end,
                            dat_size,
                            "idx references bytes past end of .dat; marking volume read-only"
                        );
                    }
                }
            }
        }

        self.restore_unavailable();

        // Match Go: if no .vif file existed, create one with version and bytes_offset
        if !has_volume_info_file {
            {
                let mut vi = self.volume_info.write().unwrap();
                vi.version = self.super_block.read().unwrap().version.0 as u32;
                vi.bytes_offset = OFFSET_SIZE as u32;
            }
            if let Err(e) = self.save_volume_info() {
                warn!(
                    volume_id = self.id.0,
                    error = %e,
                    "failed to save volume info"
                );
            }
        }

        Ok(())
    }

    fn loaded_nm<'a>(&self, io: &'a VolumeIo) -> Result<&'a NeedleMap, VolumeError> {
        io.nm.as_ref().ok_or_else(|| self.no_index_error())
    }

    /// The answer of a volume without an index. A closed volume is gone from this
    /// server, while one that failed to load still has its files.
    fn no_index_error(&self) -> VolumeError {
        if self.is_closed() {
            VolumeError::NotFound
        } else {
            VolumeError::NoIndex(self.id)
        }
    }

    /// `nm.get`, with an I/O error of the index counted for the volume like
    /// one of its .dat. Go's `Volume.lookup`. An error of redb comes without
    /// its OS code (`Other`) and leaves the count as it is.
    fn lookup(&self, nm: &NeedleMap, id: NeedleId) -> io::Result<Option<NeedleValue>> {
        nm.get(id).inspect_err(|e| {
            if e.kind() != io::ErrorKind::Other {
                self.check_read_write_error(Some(e));
            }
        })
    }

    fn load_index(&self, io: &mut VolumeIo) -> Result<(), VolumeError> {
        let use_redb = matches!(
            self.needle_map_kind,
            NeedleMapKind::Redb | NeedleMapKind::RedbMedium | NeedleMapKind::RedbLarge
        );

        let idx_path = self.file_name(".idx");

        // Ensure idx directory exists
        if let Some(parent) = Path::new(&idx_path).parent() {
            fs::create_dir_all(parent)?;
        }

        // Go picks the sorted-file map for both read-only modes, which is every
        // cloud-tiered volume: the index stays on disk in .sdx instead of in
        // RAM, and nothing is held open between lookups.
        if self.use_sorted_index() {
            self.load_index_sorted_file(io, &idx_path)?;
        } else if use_redb {
            match self.load_index_redb(io, &idx_path) {
                // A vacuum has swapped the files by now, and the .idx has every row.
                // The next vacuum or load builds the database again.
                Err(e) if self.is_compacting() => {
                    tracing::error!(
                        "volume {}: indexing {} in memory, as its vacuumed index failed: {}",
                        self.id.0,
                        idx_path,
                        e
                    );
                    let rdb_path = self.file_name(".rdb");
                    if let Err(e) = ignore_not_found(fs::remove_file(&rdb_path)) {
                        warn!("remove {}: {}", rdb_path, e);
                    }
                    self.load_index_inmemory(io, &idx_path)?;
                }
                Err(VolumeError::Io(e)) if is_redb_without_room(&e) => {
                    warn!(
                        volume_id = self.id.0,
                        error = %e,
                        "no room for the index database; keeping this volume's index in memory"
                    );
                    self.load_index_inmemory(io, &idx_path)?;
                }
                result => result?,
            }
        } else {
            self.load_index_inmemory(io, &idx_path)?;
        }

        Ok(())
    }

    /// Whether this volume's index belongs in a `.sdx`. Mirrors Go's
    /// `v.noWriteOrDelete || v.noWriteCanDelete` branch in volume_loading.go —
    /// a tiered volume is always the second of the two.
    fn use_sorted_index(&self) -> bool {
        let (no_write_or_delete, no_write_can_delete) = self.no_write_flags();
        no_write_or_delete || no_write_can_delete
    }

    /// Load the on-disk sorted index for a read-only or cloud-tiered volume.
    fn load_index_sorted_file(&self, io: &mut VolumeIo, idx_path: &str) -> Result<(), VolumeError> {
        if !Path::new(idx_path).exists() {
            // Missing .idx with existing .dat could orphan needles
            let dat_path = self.file_name(".dat");
            if Path::new(&dat_path).exists() {
                let dat_size = fs::metadata(&dat_path).map(|m| m.len()).unwrap_or(0);
                if dat_size > SUPER_BLOCK_SIZE as u64 {
                    warn!(
                        volume_id = self.id.0,
                        ".idx file missing but .dat exists with data; needles may be orphaned"
                    );
                }
            }
            // Go opens .idx with O_CREATE only where deletes are allowed; an
            // empty index yields an empty .sdx and a volume that still mounts.
            // A volume that takes neither writes nor deletes must not write
            // here, since its index directory can sit on a read-only mount.
            if !self.no_write_flags().0 {
                File::create(idx_path)?;
            }
        }
        // Building .sdx writes to the index directory. Where that cannot be
        // done — a read-only mount, a full disk — keep this volume's index in
        // memory rather than failing the load and taking its data offline.
        match SortedFileNeedleMap::open(&self.index_file_name(), self.version()) {
            Ok(nm) => {
                io.nm = Some(NeedleMap::SortedFile(nm));
                Ok(())
            }
            Err(e) => {
                warn!(
                    volume_id = self.id.0,
                    error = %e,
                    "cannot build the sorted index; keeping this volume's index in memory"
                );
                match self.load_index_inmemory(io, idx_path) {
                    Ok(()) => Ok(()),
                    // Where deletes are allowed the in-memory loader opens .idx
                    // read-write, which fails on the same directory that just
                    // refused the .sdx. Give up the deletes rather than the
                    // volume: without a writer no tombstone could be recorded
                    // anyway, so refusing them is the honest answer, and a
                    // remount on a writable directory restores them.
                    Err(retry_err) if !self.no_write_flags().0 => {
                        warn!(
                            volume_id = self.id.0,
                            error = %retry_err,
                            "cannot open the index for write; serving this volume without deletes"
                        );
                        // Deletes are gone with the writer, so stop advertising
                        // them: leaving no_write_can_delete set would report
                        // this volume as delete-capable in metrics and mode
                        // checks while every delete is refused.
                        self.no_write.store(NO_WRITE_OR_DELETE, Ordering::Release);
                        self.load_index_inmemory(io, idx_path)
                    }
                    Err(retry_err) => Err(retry_err),
                }
            }
        }
    }

    /// Load index using in-memory CompactNeedleMap.
    fn load_index_inmemory(&self, io: &mut VolumeIo, idx_path: &str) -> Result<(), VolumeError> {
        if self.no_write_flags().0 {
            // Open read-only
            if Path::new(&idx_path).exists() {
                let mut idx_file = open_volume_file(OpenOptions::new().read(true), idx_path)?;
                let nm = CompactNeedleMap::load_from_idx(&mut idx_file, self.version())?;
                io.nm = Some(NeedleMap::InMemory(nm));
            } else {
                // Missing .idx with existing .dat could orphan needles. On a
                // read-only index dir the rows still come back, from a temp
                // rebuild rather than the lost index (mirrors Go's
                // rebuiltIdx path); writes stay blocked by no_write_or_delete.
                let dat_path = self.file_name(".dat");
                let dat_size = fs::metadata(&dat_path).map(|m| m.len()).unwrap_or(0);
                if dat_size > SUPER_BLOCK_SIZE as u64
                    && is_read_only_mount(&self.dir_idx.read().unwrap())
                {
                    let (mut tmp_file, tmp_path) = self.rebuild_idx_to_temp()?;
                    let result = CompactNeedleMap::load_from_idx(&mut tmp_file, self.version());
                    let _ = fs::remove_file(&tmp_path);
                    io.nm = Some(NeedleMap::InMemory(result?));
                } else {
                    if dat_size > SUPER_BLOCK_SIZE as u64 {
                        warn!(
                            volume_id = self.id.0,
                            ".idx file missing but .dat exists with data; needles may be orphaned"
                        );
                    }
                    io.nm = Some(NeedleMap::InMemory(CompactNeedleMap::new()));
                }
            }
        } else {
            // Open read-write (create if missing)
            let idx_file = open_volume_file(
                OpenOptions::new().read(true).write(true).create(true),
                idx_path,
            )?;

            let idx_size = trim_torn_idx_tail(&idx_file, idx_path)?;
            let mut idx_reader = io::BufReader::new(&idx_file);
            let mut nm = CompactNeedleMap::load_from_idx(&mut idx_reader, self.version())?;

            // Re-open for positioned writes: rows are written at
            // idx_file_offset so a torn tail can be trimmed (an append-mode
            // handle cannot set_len on Windows).
            let write_file = OpenOptions::new().write(true).open(idx_path)?;
            nm.set_idx_file(Box::new(write_file), idx_size);
            io.nm = Some(NeedleMap::InMemory(nm));
        }

        Ok(())
    }

    /// Load index using disk-backed RedbNeedleMap.
    fn load_index_redb(&self, io: &mut VolumeIo, idx_path: &str) -> Result<(), VolumeError> {
        #[cfg(test)]
        if io.fail_redb_load_for_test {
            return Err(VolumeError::Io(media_error_for_test()));
        }
        // The redb database file is stored alongside the volume files
        let rdb_path = self.file_name(".rdb");
        // One redb database per volume: keep its page cache small, or the
        // process grows by up to redb's 1 GiB default per volume (#11179).
        let cache_bytes = self.needle_map_kind.redb_cache_bytes();

        if self.no_write_flags().0 {
            // Open read-only
            if Path::new(&idx_path).exists() {
                let mut idx_file = open_volume_file(OpenOptions::new().read(true), idx_path)?;
                let nm = RedbNeedleMap::load_from_idx(
                    &rdb_path,
                    &mut idx_file,
                    self.version(),
                    cache_bytes,
                )?;
                io.nm = Some(NeedleMap::Redb(nm));
            } else {
                // Missing .idx with existing .dat could orphan needles
                let dat_path = self.file_name(".dat");
                if Path::new(&dat_path).exists() {
                    let dat_size = fs::metadata(&dat_path).map(|m| m.len()).unwrap_or(0);
                    if dat_size > SUPER_BLOCK_SIZE as u64 {
                        warn!(
                            volume_id = self.id.0,
                            ".idx file missing but .dat exists with data; needles may be orphaned"
                        );
                    }
                }
                io.nm = Some(NeedleMap::Redb(RedbNeedleMap::new(&rdb_path, cache_bytes)?));
            }
        } else {
            // Open read-write (create if missing)
            let idx_file = open_volume_file(
                OpenOptions::new().read(true).write(true).create(true),
                idx_path,
            )?;

            let idx_size = trim_torn_idx_tail(&idx_file, idx_path)?;
            let mut idx_reader = io::BufReader::new(&idx_file);
            let mut nm = RedbNeedleMap::load_from_idx(
                &rdb_path,
                &mut idx_reader,
                self.version(),
                cache_bytes,
            )?;

            // Re-open for positioned writes: rows are written at
            // idx_file_offset so a torn tail can be trimmed (an append-mode
            // handle cannot set_len on Windows).
            let write_file = OpenOptions::new().write(true).open(idx_path)?;
            nm.set_idx_file(Box::new(write_file), idx_size);
            io.nm = Some(NeedleMap::Redb(nm));
        }

        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn load_remote_dat_file(&self) -> Result<(), VolumeError> {
        let _sync_guard = self.data_file_sync_lock.lock().unwrap();
        let _guard = self.data_file_access_control.write_lock();
        self.load_remote_dat_file_held()
    }

    /// `load_remote_dat_file` for callers already holding the write lease.
    pub(crate) fn load_remote_dat_file_held(&self) -> Result<(), VolumeError> {
        let mut io = self.io.write().unwrap();
        self.load_remote_dat_file_io(&mut io)
    }

    fn load_remote_dat_file_io(&self, io: &mut VolumeIo) -> Result<(), VolumeError> {
        let (storage_name, storage_key) = self.remote_storage_name_key();
        let backend = crate::remote_storage::s3_tier::global_s3_tier_registry()
            .read()
            .unwrap()
            .get(&storage_name)
            .ok_or_else(|| {
                VolumeError::Io(io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("remote tier backend {} not found", storage_name),
                ))
            })?;

        let (file_size, modified_time) = {
            let vi = self.volume_info.read().unwrap();
            let remote_file = vi.files.first().ok_or_else(|| {
                VolumeError::Io(io::Error::new(
                    io::ErrorKind::NotFound,
                    "remote volume has no remote file entries",
                ))
            })?;

            let file_size = if remote_file.file_size > 0 {
                remote_file.file_size
            } else if vi.dat_file_size > 0 {
                vi.dat_file_size as u64
            } else {
                return Err(VolumeError::Io(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("remote volume {} is missing file size metadata", self.id.0),
                )));
            };
            (file_size, remote_file.modified_time)
        };

        io.dat_file = None;
        io.dat_reader = None;
        io.remote_dat_file = Some(RemoteDatFile {
            backend,
            key: storage_key,
            file_size,
            modified_time,
        });
        Ok(())
    }

    /// Read `buf` from the data backend. The caller must hold the `self.io`
    /// guard (Go's dataFileAccessLock) and pass it through — std RwLock is
    /// not reentrant, so re-acquiring here would deadlock.
    pub(crate) fn read_exact_at_backend(
        &self,
        io: &VolumeIo,
        buf: &mut [u8],
        offset: u64,
    ) -> Result<(), VolumeError> {
        if let Some(dat_file) = io.dat_file.as_ref() {
            match io.dat_reader.as_ref() {
                Some(r) => r.read_exact_at(dat_file, buf, offset, self.is_read_only())?,
                None => read_exact_at(dat_file, buf, offset)?,
            }
            Ok(())
        } else if let Some(remote_dat_file) = io.remote_dat_file.as_ref() {
            remote_dat_file.read_exact_at(buf, offset)?;
            Ok(())
        } else {
            Err(VolumeError::Io(io::Error::other("dat file not open")))
        }
    }

    /// Returns true when the volume has a data backend (local .dat file or
    /// remote tiered storage).  Mirrors Go's `v.DataBackend != nil` check.
    pub fn has_data_backend(&self) -> bool {
        let io = self.io.read().unwrap();
        self.has_data_backend_io(&io)
    }

    pub(crate) fn has_data_backend_io(&self, io: &VolumeIo) -> bool {
        io.dat_file.is_some() || io.remote_dat_file.is_some()
    }

    pub(crate) fn current_dat_file_size(&self) -> io::Result<u64> {
        let io = self.io.read().unwrap();
        self.current_dat_file_size_io(&io)
    }

    pub(crate) fn current_dat_file_size_io(&self, io: &VolumeIo) -> io::Result<u64> {
        if let Some(ref f) = io.dat_file {
            Ok(f.metadata()?.len())
        } else if let Some(ref remote_dat_file) = io.remote_dat_file {
            Ok(remote_dat_file.file_size)
        } else {
            Ok(0)
        }
    }

    /// Read a raw byte range from the current .dat backend.
    ///
    /// This matches Go paths that stream directly from `DataBackend`, including
    /// remote-only tiered volumes whose `.dat` is no longer present locally.
    pub fn read_dat_slice(&self, offset: u64, size: usize) -> Result<Vec<u8>, VolumeError> {
        let _guard = self.data_file_access_control.read_lock();
        if let Some(e) = self.unavailable_error() {
            return Err(e);
        }
        let io = self.io.read().unwrap();
        let dat_size = self.current_dat_file_size_io(&io)?;
        if size == 0 || offset >= dat_size {
            return Ok(Vec::new());
        }

        let read_len = std::cmp::min(size as u64, dat_size - offset) as usize;
        let mut buf = vec![0u8; read_len];
        self.read_exact_at_backend(&io, &mut buf, offset)?;
        Ok(buf)
    }

    /// Clone the remote backend handle (cheap: an `Arc` plus key/size) so a
    /// caller can stream a tiered `.dat` from S3 after dropping the store lock.
    /// Returns `None` for local volumes. `has_remote_file()` implies `dat_file`
    /// is `None`, so this selects the same backend `read_dat_slice` would.
    pub(crate) fn remote_dat_file(&self) -> Option<RemoteDatFile> {
        self.io.read().unwrap().remote_dat_file.clone()
    }

    /// Removes the .dat that an earlier upload left beside the remote copy of a tiered
    /// volume: one that was to keep it, or that failed after the copy was recorded. The
    /// remote copy is the only one then, so its end is read and compared first. Mirrors
    /// Go's Volume.RemoveLeftDat.
    pub(crate) fn remove_left_dat(&self) -> io::Result<()> {
        let path = self.dat_path();
        let dat = match File::open(&path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            dat => dat?,
        };
        let Some(remote) = self.remote_dat_file() else {
            return Err(io::Error::other("the volume does not read a remote copy"));
        };
        remote.same_end(&dat)?;
        drop(dat);
        // While the remote copy was read, the volume can have been deleted, and the
        // file be that of a new one.
        let _guard = self.data_file_access_control.write_lock();
        if !self.remote_dat_file().is_some_and(|now| now.is(&remote)) {
            return Err(io::Error::other(
                "the volume was deleted or loaded again meanwhile",
            ));
        }
        std::fs::remove_file(&path)
    }

    // ---- SuperBlock I/O ----

    fn read_super_block(&self, io: &VolumeIo) -> Result<(), VolumeError> {
        let full_buf = match io.remote_dat_file.as_ref() {
            Some(remote) if self.has_remote_file() => read_remote_super_block(
                &self.remote_storage_name_key().0,
                remote,
                REMOTE_SUPER_BLOCK_TIMEOUT,
                REMOTE_SUPER_BLOCK_STALL_PERIOD,
            )?,
            _ => read_super_block_bytes(|buf, offset| self.read_exact_at_backend(io, buf, offset))?,
        };

        *self.super_block.write().unwrap() = SuperBlock::from_bytes(&full_buf)?;

        self.apply_vif_replication(true)
    }

    /// A .vif replication string overrides the superblock's placement. Older
    /// releases saved strings the parser now refuses: past three characters only
    /// the first three counted, and anything else leaves the superblock's
    /// placement in place, or fails the load when no superblock was read.
    fn apply_vif_replication(&self, super_block_read: bool) -> Result<(), VolumeError> {
        let stored = self.volume_info.read().unwrap().replication.clone();
        if stored.is_empty() {
            return Ok(());
        }
        let mut parsed = ReplicaPlacement::from_string(&stored);
        if parsed.is_err()
            && stored.len() > 3
            && let Some(legacy) = stored
                .get(..3)
                .filter(|p| p.bytes().all(|b| b.is_ascii_digit()))
                .and_then(|p| ReplicaPlacement::from_string(p).ok())
        {
            warn!(
                volume_id = self.id.0,
                "replication {:?} in .vif is too long, using {} as older releases did",
                stored,
                legacy
            );
            parsed = Ok(legacy);
        }
        let mut sb = self.super_block.write().unwrap();
        match parsed {
            Ok(rp) => sb.replica_placement = rp,
            Err(e) if !super_block_read => return Err(e.into()),
            Err(e) => warn!(
                volume_id = self.id.0,
                "ignoring replication {:?} in .vif: {}; keeping {} from the superblock",
                stored,
                e,
                sb.replica_placement
            ),
        }
        Ok(())
    }

    fn maybe_write_super_block(
        &self,
        io: &mut VolumeIo,
        version: Version,
    ) -> Result<(), VolumeError> {
        let dat_file = io
            .dat_file
            .as_mut()
            .ok_or_else(|| VolumeError::Io(io::Error::other("dat file not open")))?;

        let dat_size = dat_file.metadata()?.len();
        if dat_size == 0 {
            if !version.is_supported() {
                return Err(VolumeError::UnsupportedVersion(version.0));
            }
            let bytes = {
                let mut sb = self.super_block.write().unwrap();
                sb.version = version;
                sb.to_bytes()
            };
            // version() prefers the .vif version, which a leftover .vif sets
            self.volume_info.write().unwrap().version = version.0 as u32;
            dat_file.seek(SeekFrom::Start(0))?;
            dat_file.write_all(&bytes)?;
            dat_file.sync_all()?;
        }
        Ok(())
    }

    // ---- Read ----

    /// Read a needle by its ID from the volume.
    pub fn read_needle(&self, n: &mut Needle) -> Result<i32, VolumeError> {
        let mut read_option = ReadOption::default();
        self.read_needle_with_option(n, &mut read_option)
    }

    pub fn read_needle_opt(&self, n: &mut Needle, read_deleted: bool) -> Result<i32, VolumeError> {
        let mut read_option = ReadOption {
            read_deleted,
            ..ReadOption::default()
        };
        self.read_needle_with_option(n, &mut read_option)
    }

    pub fn read_needle_with_option(
        &self,
        n: &mut Needle,
        read_option: &mut ReadOption,
    ) -> Result<i32, VolumeError> {
        let _guard = self.data_file_access_control.read_lock();
        if let Some(e) = self.unavailable_error() {
            return Err(e);
        }
        let io = self.io.read().unwrap();
        let nm = self.loaded_nm(&io)?;
        let nv = self.lookup(nm, n.id)?.ok_or(VolumeError::NotFound)?;

        if nv.offset.is_zero() {
            return Err(VolumeError::NotFound);
        }

        let mut read_size = nv.size;
        if read_size.is_deleted() {
            if read_option.read_deleted && !read_size.is_tombstone() {
                // Negate to get original size
                read_size = Size(-read_size.0);
            } else {
                return Err(VolumeError::Deleted);
            }
        }
        if read_size.0 == 0 {
            // An empty file still has a cookie, which callers compare with theirs.
            n.cookie = self.read_needle_header_of(&io, n.id, nv.offset, read_size)?.cookie;
            self.check_read_write_error(None);
            return Ok(0);
        }

        // With `must_meta_only`, read the header and trailer first. If the
        // needle is a chunk manifest, the caller needs its data, so read the
        // payload as well. A compressed needle is no exception: only a delete
        // sets `must_meta_only`, and of the data it needs only a manifest's.
        //
        // A version 1 needle has no data size field and no metadata after its
        // data, so the metadata reader would treat the whole payload as
        // metadata. It is always read in full.
        let offset = nv.offset.to_actual_offset();
        // `is_meta_only` is a result: clear it in case the option is reused.
        read_option.is_meta_only = false;
        let meta_first = read_option.must_meta_only && self.version() != VERSION_1;
        let mut read = if meta_first {
            self.read_needle_meta_at_unlocked(&io, n, offset, read_size)
        } else {
            Ok(())
        };
        if read.is_ok() && meta_first && !n.is_chunk_manifest() {
            read_option.is_meta_only = true;
        }
        if read.is_ok() && !read_option.is_meta_only {
            read = self.read_needle_data_at_unlocked(&io, n, offset, read_size, read_option);
        }
        match read {
            Ok(()) => self.check_read_write_error(None),
            Err(VolumeError::Io(ref e)) => {
                self.check_read_write_error(Some(e));
                return Err(VolumeError::Io(io::Error::new(e.kind(), e.to_string())));
            }
            Err(e) => return Err(e),
        }

        if needle_expired(n) {
            return Err(VolumeError::NotFound);
        }

        Ok(n.data_size as i32)
    }

    /// Go's Volume.LookupNeedle: the needle map size of `id`, without reading
    /// its record, so a needle past its TTL still counts as present.
    pub fn lookup_needle(&self, id: NeedleId) -> Result<Option<Size>, VolumeError> {
        let _guard = self.data_file_access_control.read_lock();
        if let Some(e) = self.unavailable_error() {
            return Err(e);
        }
        let io = self.io.read().unwrap();
        let nm = self.loaded_nm(&io)?;
        Ok(self
            .lookup(nm, id)?
            .filter(|nv| !nv.offset.is_zero())
            .map(|nv| nv.size))
    }

    /// Go's Volume.ReadNeedleHeader: `id`'s record without its payload,
    /// whatever the needle's flags: the header, and from version 2 on the
    /// fields after the payload, so a needle past its TTL is not found, as
    /// `read_needle_with_option` reports it. With `read_deleted` it reads a
    /// deleted needle's record, as `read_needle_with_option` does.
    pub fn read_needle_header(
        &self,
        id: NeedleId,
        read_deleted: bool,
    ) -> Result<Needle, VolumeError> {
        let _guard = self.data_file_access_control.read_lock();
        if let Some(e) = self.unavailable_error() {
            return Err(e);
        }
        let io = self.io.read().unwrap();
        let nv = self
            .lookup(self.loaded_nm(&io)?, id)?
            .filter(|nv| !nv.offset.is_zero())
            .ok_or(VolumeError::NotFound)?;
        let mut size = nv.size;
        if size.is_deleted() {
            if !read_deleted || size.is_tombstone() {
                return Err(VolumeError::Deleted);
            }
            size = Size(-size.0);
        }
        self.read_needle_header_of(&io, id, nv.offset, size)
    }

    /// Reads `id`'s record at the index entry's offset, for a caller holding
    /// the data file access lock.
    fn read_needle_header_of(
        &self,
        io: &VolumeIo,
        id: NeedleId,
        entry_offset: Offset,
        size: Size,
    ) -> Result<Needle, VolumeError> {
        let mut n = Needle::default();
        let mut offset = entry_offset.to_actual_offset();
        // A version 1 record has no fields after its data, and no TTL.
        let read = if self.version() == VERSION_1 {
            with_offset_retry(&mut offset, |off| {
                self.read_needle_header_at(io, &mut n, off, size)
            })
        } else {
            self.read_needle_meta_at_unlocked(io, &mut n, offset, size)
        };
        if let Err(VolumeError::Io(ref e)) = read {
            self.check_read_write_error(Some(e));
        }
        read?;
        if n.id != id || needle_expired(&n) {
            return Err(VolumeError::NotFound);
        }
        Ok(n)
    }

    fn read_needle_header_at(
        &self,
        io: &VolumeIo,
        n: &mut Needle,
        offset: i64,
        size: Size,
    ) -> Result<(), VolumeError> {
        let mut header = [0u8; NEEDLE_HEADER_SIZE];
        self.read_exact_at_backend(io, &mut header, offset as u64)?;
        n.read_header(&header);
        if n.size != size {
            return Err(VolumeError::Needle(NeedleError::SizeMismatch {
                offset,
                id: n.id,
                found: n.size,
                expected: size,
            }));
        }
        Ok(())
    }

    /// Read needle data from .dat file at given offset.
    pub fn read_needle_data_at(
        &self,
        n: &mut Needle,
        offset: i64,
        size: Size,
    ) -> Result<(), VolumeError> {
        let _guard = self.data_file_access_control.read_lock();
        if let Some(e) = self.unavailable_error() {
            return Err(e);
        }
        let io = self.io.read().unwrap();
        let mut read_option = ReadOption::default();
        self.read_needle_data_at_unlocked(&io, n, offset, size, &mut read_option)
    }

    fn read_needle_data_at_unlocked(
        &self,
        io: &VolumeIo,
        n: &mut Needle,
        offset: i64,
        size: Size,
        _read_option: &mut ReadOption,
    ) -> Result<(), VolumeError> {
        read_needle_with(
            |buf, at| self.read_exact_at_backend(io, buf, at),
            n,
            offset,
            size,
            self.version(),
        )
    }

    /// Read raw needle blob at a specific offset.
    pub fn read_needle_blob(&self, offset: i64, size: Size) -> Result<Vec<u8>, VolumeError> {
        let _guard = self.data_file_access_control.read_lock();
        if let Some(e) = self.unavailable_error() {
            return Err(e);
        }
        let io = self.io.read().unwrap();
        self.read_needle_blob_unlocked(&io, offset, size)
    }

    pub(crate) fn read_needle_blob_unlocked(
        &self,
        io: &VolumeIo,
        offset: i64,
        size: Size,
    ) -> Result<Vec<u8>, VolumeError> {
        let version = self.version();
        // Storage guard: negativity-only (Go parity). See parse_needle_at.
        if size.0 < 0 {
            return Err(VolumeError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("invalid needle size {}", size.0),
            )));
        }
        let actual_size = get_actual_size(size, version);
        let mut buf = vec![0u8; actual_size as usize];
        self.read_exact_at_backend(io, &mut buf, offset as u64)?;

        Ok(buf)
    }

    /// Read needle metadata at a specific offset without loading the data payload.
    ///
    /// Matches Go's `readNeedleMetaAt`, including the tombstone path where a
    /// deleted idx entry passes a negative size and the tombstone record itself
    /// is read as size 0 metadata.
    pub fn read_needle_meta_at(
        &self,
        n: &mut Needle,
        offset: i64,
        size: Size,
    ) -> Result<(), VolumeError> {
        let _guard = self.data_file_access_control.read_lock();
        if let Some(e) = self.unavailable_error() {
            return Err(e);
        }
        let io = self.io.read().unwrap();
        self.read_needle_meta_at_unlocked(&io, n, offset, size)
    }

    fn read_needle_meta_at_unlocked(
        &self,
        io: &VolumeIo,
        n: &mut Needle,
        offset: i64,
        size: Size,
    ) -> Result<(), VolumeError> {
        let normalized_size = if size.is_deleted() { Size(0) } else { size };
        let read_at = |buf: &mut [u8], at: u64| self.read_exact_at_backend(io, buf, at);
        let version = self.version();
        let mut offset = offset;
        with_offset_retry(&mut offset, |off| {
            Self::read_needle_meta_blob_and_parse(read_at, n, off, normalized_size, version)
        })
    }

    fn read_needle_meta_blob_and_parse(
        read_at: impl Fn(&mut [u8], u64) -> Result<(), VolumeError>,
        n: &mut Needle,
        offset: i64,
        size: Size,
        version: Version,
    ) -> Result<(), VolumeError> {
        // Step 1: Read only the first 20 bytes (header + DataSize).
        // Matches Go's ReadNeedleMeta which reads NeedleHeaderSize+DataSizeSize first.
        const HEADER_PREFIX: usize = NEEDLE_HEADER_SIZE + DATA_SIZE_SIZE; // 20
        let mut header_buf = [0u8; HEADER_PREFIX];
        #[cfg(test)]
        needle_read_hook::fire(n.id, header_buf.len());
        read_at(&mut header_buf, offset as u64)?;

        // Parse header to get the needle's Size field for validation
        let (_, _, found_size) = Needle::parse_header(&header_buf);
        if found_size != size {
            return Err(VolumeError::Needle(NeedleError::SizeMismatch {
                offset,
                id: n.id,
                found: found_size,
                expected: size,
            }));
        }

        // Step 2: Calculate how much meta tail to read (skip the data payload)
        let actual_size = get_actual_size(size, version);

        if size.0 == 0 || version == VERSION_1 {
            // Tombstone or V1: no body data section, tail starts right after header
            let meta_size = actual_size - NEEDLE_HEADER_SIZE as i64;
            if !(0..=128 * 1024).contains(&meta_size) {
                return Err(VolumeError::Io(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "invalid needle meta size {}: DataSize=0, size={}, offset={}",
                        meta_size, size.0, offset
                    ),
                )));
            }
            let mut meta_buf = vec![0u8; meta_size as usize];
            #[cfg(test)]
            needle_read_hook::fire(n.id, meta_buf.len());
            read_at(&mut meta_buf, (offset + NEEDLE_HEADER_SIZE as i64) as u64)?;
            n.read_paged_meta(&header_buf, &meta_buf, offset, size, version)?;
        } else {
            // V2/V3: extract DataSize from bytes 16..20
            let data_size = u32::from_be_bytes([
                header_buf[NEEDLE_HEADER_SIZE],
                header_buf[NEEDLE_HEADER_SIZE + 1],
                header_buf[NEEDLE_HEADER_SIZE + 2],
                header_buf[NEEDLE_HEADER_SIZE + 3],
            ]);

            // Skip past: header(16) + DataSize(4) + data(data_size)
            let start_offset =
                offset + NEEDLE_HEADER_SIZE as i64 + DATA_SIZE_SIZE as i64 + data_size as i64;
            let stop_offset = offset + actual_size;
            let meta_size = stop_offset - start_offset;

            // Sanity check: reject metadata sizes > 128KB (matching Go's ReadNeedleMeta guard)
            if !(0..=128 * 1024).contains(&meta_size) {
                return Err(VolumeError::Io(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "invalid needle meta size {}: DataSize={}, size={}, offset={}",
                        meta_size, data_size, size.0, offset
                    ),
                )));
            }

            // Step 3: Read only the meta tail (skip the data payload entirely)
            let mut meta_buf = vec![0u8; meta_size as usize];
            #[cfg(test)]
            needle_read_hook::fire(n.id, meta_buf.len());
            read_at(&mut meta_buf, start_offset as u64)?;
            n.read_paged_meta(&header_buf, &meta_buf, offset, size, version)?;
        }

        Ok(())
    }

    /// Resolve a needle read without data I/O. It takes the data-file read
    /// lease, as `read_needle_with_option` does, so a plan made while a vacuum
    /// commit has the needle map closed waits for the commit, as Go's
    /// readNeedle does, instead of answering NotFound for a live needle.
    /// Callers must not hold the store guard; see `Store::needle_read_plan`.
    pub(crate) fn needle_read_plan(
        &self,
        id: NeedleId,
        read_deleted: bool,
    ) -> Result<NeedleReadPlan, VolumeError> {
        let _guard = self.data_file_access_control.read_lock();
        if let Some(e) = self.unavailable_error() {
            return Err(e);
        }
        let io = self.io.read().unwrap();
        let nm = self.loaded_nm(&io)?;
        let nv = self.lookup(nm, id)?.ok_or(VolumeError::NotFound)?;

        if nv.offset.is_zero() {
            return Err(VolumeError::NotFound);
        }

        let mut size = nv.size;
        if size.is_deleted() {
            if read_deleted && !size.is_tombstone() {
                debug!("reading deleted {}", id);
                crate::metrics::HANDLER_COUNTER
                    .with_label_values(&[crate::metrics::READ_DELETED_NEEDLE])
                    .inc();
                size = Size(-size.0);
            } else {
                return Err(VolumeError::Deleted);
            }
        }

        Ok(NeedleReadPlan {
            source: self.read_source(&io)?,
            offset: nv.offset.to_actual_offset(),
            size,
            version: self.version(),
            needle_id: id,
            data_file_access_control: self.data_file_access_control.clone(),
            io_errors: self.io_errors.clone(),
            io_unavailable: self.io_unavailable.clone(),
            disk: self.disk(),
            load_generation: self.load_generation.load(Ordering::Relaxed),
        })
    }

    /// A read handle on the data backend that stays valid without the guard.
    fn read_source(&self, io: &VolumeIo) -> Result<NeedleStreamSource, VolumeError> {
        if io.dat_file.is_some() {
            // A fresh open, not `try_clone`: a duplicated handle shares the
            // file position, and on Windows `read_exact_at` goes through
            // `seek_read`, which moves it under a concurrent append. Opened
            // while the caller's io guard excludes a vacuum swap, the path
            // names the inode `dat_file` holds.
            let file = open_volume_file(OpenOptions::new().read(true), self.file_name(".dat"))?;
            Ok(match io.dat_reader.clone() {
                Some(reader) => {
                    reader.prepare(&file);
                    NeedleStreamSource::Dat {
                        file,
                        reader,
                        read_only: self.is_read_only(),
                    }
                }
                None => NeedleStreamSource::Local(file),
            })
        } else if let Some(remote) = io.remote_dat_file.clone() {
            Ok(NeedleStreamSource::Remote(remote))
        } else {
            Err(VolumeError::Io(io::Error::other("dat file not open")))
        }
    }

    // ---- Write ----

    /// Write a needle to the volume (synchronous path).
    ///
    /// With `fsync` the write is only reported successful once both the .dat
    /// record and the .idx row that indexes it are on disk, so an ack survives a
    /// crash rather than sitting in the page cache. The two flushes fail
    /// differently: a failed .dat flush happens before anything is published, so
    /// it takes its own append back off the end and nobody else's, while a
    /// failed .idx flush cannot be undone and stops the volume taking writes.
    pub fn write_needle(
        &self,
        n: &mut Needle,
        check_cookie: bool,
        fsync: bool,
    ) -> Result<(u64, Size, bool), VolumeError> {
        // A single write is a one-entry run of the grouped path: identical
        // outcome, and the fsync handling lives in one place.
        debug_assert!(check_cookie, "every write_needle caller checks the cookie");
        let _ = check_cookie;
        let mut writes = [(std::mem::take(n), fsync)];
        let mut results = self.write_needles_grouped(&mut writes);
        *n = std::mem::replace(&mut writes[0].0, Needle::default());
        results.pop().unwrap_or(Err(VolumeError::NotFound))
    }

    /// The inner error proves that no append was attempted.
    pub fn write_needle_unsynced_or_refused(
        &self,
        n: &mut Needle,
    ) -> Result<Result<(u64, Size, bool), VolumeError>, VolumeError> {
        self.write_pending_needle_unsynced(n, None)
    }

    /// write_needle_unsynced_or_refused for a write a delete can cancel.
    pub fn write_pending_needle_unsynced(
        &self,
        n: &mut Needle,
        pending: Option<&PendingWrite>,
    ) -> Result<Result<(u64, Size, bool), VolumeError>, VolumeError> {
        let _sync_guard = self.data_file_sync_lock.lock().unwrap();
        let _writing = self.begin_writing();
        let _guard = self.data_file_access_control.write_lock();
        let mut io = self.io.write().unwrap();
        if is_cancelled_write(pending) {
            return Err(VolumeError::Deleted);
        }
        if let Err(refused) = self.check_writable() {
            return Ok(Err(refused));
        }
        let written = self.do_write_request(&mut io, n, true, false, pending)?;
        self.drop_cancelled_write(&mut io, pending, n, &written)?;
        Ok(Ok(written))
    }

    /// Write a batch of needles the way Go's processBatch does: one .dat
    /// sync and one .idx sync per run of distinct needle ids that holds a
    /// durable write, instead of two per durable needle. Nothing in such a
    /// run is published before its sync, so a failed sync takes the whole
    /// run back off the .dat and fails every entry. An entry without room in
    /// the index is taken back with the entries after it in the run, a durable
    /// one that fails to index otherwise stops the volume taking writes, and
    /// those are refused. A repeated id starts a new run, so its dedup and
    /// cookie checks see the earlier write.
    pub fn write_needles_grouped(
        &self,
        writes: &mut [(Needle, bool)],
    ) -> Vec<Result<(u64, Size, bool), VolumeError>> {
        self.write_pending_needles(writes, &[])
    }

    /// write_needles_grouped for writes a delete can cancel, `pending[i]`
    /// tracking `writes[i]`.
    pub fn write_pending_needles(
        &self,
        writes: &mut [(Needle, bool)],
        pending: &[Option<PendingWrite>],
    ) -> Vec<Result<(u64, Size, bool), VolumeError>> {
        // The sync lock serializes a .dat mutation with the flush that makes
        // it durable: a failed sync's rollback can never clobber an append
        // that slipped in behind it, and a compaction swap or unlink cannot
        // land between the append and its sync. Readers never take it, and
        // the write-side guards are dropped for the sync itself, so reads of
        // this volume do not wait on fsync.
        let _sync_guard = self.data_file_sync_lock.lock().unwrap();
        let _writing = self.begin_writing();
        let mut results = Vec::with_capacity(writes.len());
        let mut rest = writes;
        while !rest.is_empty() {
            let mut ids = HashSet::new();
            let len = rest.iter().take_while(|(n, _)| ids.insert(n.id)).count();
            let (run, tail) = std::mem::take(&mut rest).split_at_mut(len);
            let tracked = pending.get(results.len()..).unwrap_or_default();
            if run.iter().any(|(_, fsync)| *fsync) {
                results.extend(self.write_synced_run(run, tracked));
            } else {
                let _guard = self.data_file_access_control.write_lock();
                let mut io = self.io.write().unwrap();
                for (i, (n, _)) in run.iter_mut().enumerate() {
                    let pending = tracked.get(i).and_then(Option::as_ref);
                    let written = self.check_writable().and_then(|()| {
                        if is_cancelled_write(pending) {
                            return Err(VolumeError::Deleted);
                        }
                        self.do_write_request(&mut io, n, true, false, pending)
                    });
                    results.push(written.and_then(|written| {
                        self.drop_cancelled_write(&mut io, pending, n, &written)
                            .map(|()| written)
                    }));
                }
            }
            rest = tail;
        }
        results
    }

    fn write_synced_run(
        &self,
        run: &mut [(Needle, bool)],
        pending: &[Option<PendingWrite>],
    ) -> Vec<Result<(u64, Size, bool), VolumeError>> {
        // Per entry: Some(offset) once appended, None when it dedups.
        let mut staged = Vec::with_capacity(run.len());
        // Per entry: the I/O error streak once it is staged, where a write
        // sent on its own would have recorded its success.
        let mut marks = Vec::with_capacity(run.len());
        let mut last_append_at_ns;
        let mut run_start = None;
        let mut sync = false;
        {
            // Append under the write guards, then drop them for the flush:
            // readers need only `io`'s read side, while mutators and a
            // compaction swap stay excluded by the caller's sync lock.
            let _guard = self.data_file_access_control.write_lock();
            let mut io = self.io.write().unwrap();
            last_append_at_ns = io.last_append_at_ns;
            for (i, (n, fsync)) in run.iter_mut().enumerate() {
                let tracked = pending.get(i).and_then(Option::as_ref);
                let r = if is_cancelled_write(tracked) {
                    Err(VolumeError::Deleted)
                } else {
                    self.append_unpublished(&mut io, n, &mut last_append_at_ns, tracked)
                };
                marks.push(self.io_errors.mark());
                if let Ok(Some(offset)) = r {
                    run_start.get_or_insert(offset);
                }
                // Only a durable entry that got this far needs the sync.
                sync |= *fsync && r.is_ok();
                staged.push(r);
            }
        }

        if sync {
            let io = self.io.read().unwrap();
            if let Err(e) = self.flush_dat(&io) {
                self.check_read_write_error(Some(&e));
                if let Some(start) = run_start {
                    self.undo_unsynced_append(&io, start);
                }
                let e = VolumeError::Io(e);
                return staged
                    .into_iter()
                    .map(|r| r.and_then(|_| Err(run_error(&e))))
                    .collect();
            }
        }

        let mut took_back = false;
        {
            let _guard = self.data_file_access_control.write_lock();
            let mut io = self.io.write().unwrap();
            // The time of the last append before each entry, for take_back.
            let mut before = io.last_append_at_ns;
            io.last_append_at_ns = last_append_at_ns;

            // An entry that fails to publish for a full disk is taken back
            // with those after it. Another failure of a durable one stops the
            // volume taking writes. So the entries after it are refused the
            // way a lone write would be.
            let mut refused: Option<VolumeError> = None;
            let mut may_take_back = true;
            for (i, ((n, fsync), r)) in run.iter().zip(staged.iter_mut()).enumerate() {
                if let Some(e) = &refused {
                    *r = Err(self.check_writable().err().unwrap_or_else(|| run_error(e)));
                } else if let Ok(Some(offset)) = *r {
                    let back_to = may_take_back.then_some(before);
                    before = n.append_at_ns;
                    if let Err(e) = self.publish_write(&mut io, n, offset, back_to, *fsync) {
                        if *fsync || matches!(&e, VolumeError::Io(e) if is_full_disk(e)) {
                            refused = Some(run_error(&e));
                        }
                        *r = Err(e);
                    } else if let Err(e) = self.drop_cancelled_write(
                        &mut io,
                        pending.get(i).and_then(Option::as_ref),
                        n,
                        &(offset, n.size, false),
                    ) {
                        took_back |= matches!(e, VolumeError::Deleted);
                        // Its tombstone is behind the records of the run, so
                        // those stay.
                        may_take_back = false;
                        *r = Err(e);
                    }
                }
            }
        }

        if sync {
            let io = self.io.read().unwrap();
            let flushed = if took_back {
                self.flush_taken_back(&io)
            } else {
                Ok(())
            };
            if let Err(e) = flushed.and_then(|()| self.flush_idx(&io)) {
                return staged
                    .into_iter()
                    .map(|r| r.and_then(|_| Err(run_error(&e))))
                    .collect();
            }
        }

        let written = run
            .iter()
            .zip(&staged)
            .filter(|(_, r)| matches!(r, Ok(Some(_))))
            .map(|((n, _), _)| n.append_at_ns)
            .max();
        let last = staged.iter().rposition(|r| matches!(r, Ok(Some(_))));
        if let (Some(append_at_ns), Some(last)) = (written, last) {
            // Sent one at a time, the last write to land would have cleared
            // the streak of the appends before it, and the ones after it
            // would have failed on top of that.
            let _guard = self.data_file_access_control.write_lock();
            let mut io = self.io.write().unwrap();
            self.finish_write(&mut io, append_at_ns, sync, marks[last]);
        }

        run.iter()
            .zip(staged)
            .map(|((n, _), r)| {
                let size = Size(n.data_size as i32);
                r.map(|staged| match staged {
                    Some(offset) => (offset, size, false),
                    None => (0, size, true),
                })
            })
            .collect()
    }

    /// The checks and the append for one entry of a synced run, leaving the
    /// publish to the caller. Returns the offset, or None when it dedups.
    fn append_unpublished(
        &self,
        io: &mut VolumeIo,
        n: &mut Needle,
        last_append_at_ns: &mut u64,
        pending: Option<&PendingWrite>,
    ) -> Result<Option<u64>, VolumeError> {
        self.check_writable()?;
        if self.prepare_write(io, n, true, pending)? {
            return Ok(None);
        }
        n.append_at_ns = get_append_at_ns(*last_append_at_ns);
        let (offset, _, _) = self.append_needle(io, n)?;
        *last_append_at_ns = n.append_at_ns;
        Ok(Some(offset))
    }

    pub(crate) fn check_writable(&self) -> Result<(), VolumeError> {
        if self.is_closed() {
            return Err(VolumeError::NotFound);
        }
        if let Some(e) = self.unavailable_error() {
            return Err(e);
        }
        if self.is_read_only() {
            return Err(VolumeError::ReadOnly(self.id));
        }
        Ok(())
    }

    /// Flush the .dat, the first half of a durable write. The .idx is flushed
    /// separately by flush_idx once the row is published; the two are split so
    /// nothing is indexed before the bytes it points at are down.
    pub(crate) fn flush_dat(&self, io: &VolumeIo) -> io::Result<()> {
        #[cfg(test)]
        self.dat_syncs_for_test.fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        {
            let hook = self.on_flush_dat_for_test.lock().unwrap().take();
            if let Some(hook) = hook {
                hook(self);
            }
        }
        let synced = match io.dat_file.as_ref() {
            #[cfg(test)]
            Some(_) if io.fail_fsync_for_test => Err(media_error_for_test()),
            Some(dat_file) => dat_file.sync_all(),
            None => Err(io::Error::other("dat file not open")),
        };
        self.io_errors.check_sync_error(synced.as_ref().err());
        synced
    }

    /// Flush the .idx, the second half of a durable write. load() rebuilds the
    /// map from .idx, not from .dat, so the row has to be down before the write
    /// is acked: lose it and the volume comes back with a .dat tail the
    /// integrity check cannot account for, and loads read only.
    ///
    /// By the time this runs the row is published and cannot be taken back -
    /// undoing it would mean writing to a disk that is already failing, and
    /// would leave an .idx row pointing past a truncated .dat. So a failure
    /// stops the volume taking writes instead: nothing more gets appended past a
    /// record whose index may not survive, and the master routes writes
    /// elsewhere once the volume heartbeats read only.
    fn flush_idx(&self, io: &VolumeIo) -> Result<(), VolumeError> {
        #[cfg(test)]
        self.idx_syncs_for_test.fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        if io.fail_idx_sync_for_test {
            let e = io::Error::other("injected idx sync failure");
            self.set_no_write_flag(NO_WRITE_OR_DELETE, true);
            return Err(VolumeError::Io(e));
        }
        let synced = match io.nm.as_ref() {
            Some(nm) => nm.sync(),
            None => Ok(()),
        };
        if let Err(e) = synced {
            self.check_read_write_error(Some(&e));
            self.set_no_write_flag(NO_WRITE_OR_DELETE, true);
            tracing::error!(
                "volume {}: failed to flush the index after a durable write, \
                 marking read only: {}",
                self.id.0,
                e
            );
            return Err(VolumeError::Io(e));
        }
        Ok(())
    }

    /// Flush the tombstones drop_cancelled_write appended after the .dat sync,
    /// so their .idx rows never outlive them. Like flush_idx, a failure cannot
    /// be undone and stops the volume taking writes.
    fn flush_taken_back(&self, io: &VolumeIo) -> Result<(), VolumeError> {
        self.flush_dat(io).map_err(|e| {
            self.check_read_write_error(Some(&e));
            self.set_no_write_flag(NO_WRITE_OR_DELETE, true);
            VolumeError::Io(e)
        })
    }

    /// Take an unflushed append back off the .dat after its sync failed.
    pub(crate) fn truncate_dat(&self, io: &VolumeIo, len: u64) -> io::Result<()> {
        #[cfg(test)]
        if io.fail_truncate_for_test {
            return Err(io::Error::other("injected truncate failure"));
        }
        match io.dat_file.as_ref() {
            Some(dat_file) => dat_file.set_len(len),
            None => Ok(()),
        }
    }

    fn do_write_request(
        &self,
        io: &mut VolumeIo,
        n: &mut Needle,
        check_cookie: bool,
        fsync: bool,
        pending: Option<&PendingWrite>,
    ) -> Result<(u64, Size, bool), VolumeError> {
        if self.prepare_write(io, n, check_cookie, pending)? {
            // Nothing to append, but the write this matched may have been
            // non-durable, and the caller is asking for the content to be on
            // disk. Its .idx row can be sitting in the page cache too, so both
            // files get flushed exactly as they would for a fresh append.
            if fsync {
                self.flush_dat(io).map_err(|e| {
                    self.check_read_write_error(Some(&e));
                    VolumeError::Io(e)
                })?;
                self.flush_idx(io)?;
            }
            return Ok((0, Size(n.data_size as i32), true));
        }

        // Update append timestamp
        n.append_at_ns = get_append_at_ns(io.last_append_at_ns);

        // Append to .dat file
        let (offset, _body_size, _actual_size) = self.append_needle(io, n)?;

        // Nothing is published until the bytes are down: an index entry for an
        // unflushed append would resolve past the end of the file after a crash,
        // and undoing it afterwards would double-count the volume's metrics.
        if fsync && let Err(e) = self.flush_dat(io) {
            self.check_read_write_error(Some(&e));
            self.undo_unsynced_append(io, offset);
            return Err(VolumeError::Io(e));
        }

        let before = io.last_append_at_ns;
        io.last_append_at_ns = n.append_at_ns;

        self.publish_write(io, n, offset, Some(before), fsync)?;

        if fsync {
            self.flush_idx(io)?;
        }

        self.finish_write(io, n.append_at_ns, fsync, self.io_errors.mark());

        // Return Size(n.DataSize) as the logical size, matching Go's doWriteRequest
        Ok((offset, Size(n.data_size as i32), false))
    }

    /// The checks a write passes before anything is appended: TTL
    /// inheritance, checksum, dedup and cookie. Returns true when the needle
    /// matches the stored copy and there is nothing to append.
    fn prepare_write(
        &self,
        io: &mut VolumeIo,
        n: &mut Needle,
        check_cookie: bool,
        pending: Option<&PendingWrite>,
    ) -> Result<bool, VolumeError> {
        // TTL inheritance from volume (matching Go's writeNeedle2)
        {
            use crate::storage::needle::ttl::TTL;
            let volume_ttl = self.super_block.read().unwrap().ttl;
            let needle_ttl = n.ttl.unwrap_or(TTL::EMPTY);
            if needle_ttl == TTL::EMPTY && volume_ttl != TTL::EMPTY {
                n.set_has_ttl();
                n.ttl = Some(volume_ttl);
            }
        }

        // Ensure checksum is computed before dedup check
        if n.checksum == crate::storage::needle::crc::CRC(0) && !n.data.is_empty() {
            n.checksum = crate::storage::needle::crc::CRC::new(&n.data);
        }

        let indexed = match io.nm.as_mut() {
            Some(nm) => {
                nm.retry_use_memory()?;
                self.lookup(nm, n.id)
            }
            None => Ok(None),
        };
        // The comparison the write made before the locks, if it still
        // describes the record the needle map holds.
        let rewrite = match &indexed {
            Ok(Some(nv)) => self.rewrite_for(pending, nv),
            _ => None,
        };

        // Dedup check (matches Go: n.DataSize = oldNeedle.DataSize on dedup)
        if let Some(check) = rewrite {
            // is_file_unchanged's rule: a needle with a TTL is always rewritten.
            if check.same
                && self.super_block.read().unwrap().ttl == crate::storage::needle::ttl::TTL::EMPTY
                && !n.has_ttl()
                && !check.stored.has_ttl()
            {
                n.data_size = n.data.len() as u32;
                return Ok(true);
            }
        } else if let Some(old_data_size) = self.is_file_unchanged(io, n) {
            n.data_size = old_data_size;
            return Ok(true);
        }

        // Cookie validation for existing needle (matches Go: check whenever nm.Get returns ok)
        if let Some(nv) = indexed?
            && !nv.offset.is_zero()
        {
            let mut existing = Needle::default();
            match rewrite {
                // The header the comparison read: this id and the indexed size.
                Some(check) => {
                    existing.cookie = check.stored.cookie;
                    existing.id = check.stored.id;
                    existing.size = check.stored.size;
                }
                // Read only the header to check cookie
                None => self.read_needle_header_unlocked(
                    io,
                    &mut existing,
                    nv.offset.to_actual_offset(),
                )?,
            }

            if existing.id != n.id && existing.size != nv.size {
                // a 4-byte index entry can index past the 32 GiB wrap: the
                // low offset may hold another needle while the real record
                // sits at the wrapped offset, where reads already retry
                #[cfg(not(feature = "5bytes"))]
                if nv.offset.to_actual_offset() < MAX_POSSIBLE_VOLUME_SIZE as i64 {
                    let mut wrapped = Needle::default();
                    match self.read_needle_header_unlocked(
                        io,
                        &mut wrapped,
                        nv.offset.to_actual_offset() + MAX_POSSIBLE_VOLUME_SIZE as i64,
                    ) {
                        Ok(()) => existing = wrapped,
                        Err(VolumeError::Io(e)) if e.kind() == io::ErrorKind::UnexpectedEof => {}
                        Err(e) => return Err(e),
                    }
                }
            }

            if existing.id != n.id && existing.size != nv.size {
                // the entry resolves to a record that is neither the indexed
                // key nor the indexed size, so it is stale rather than a
                // duplicate — skip the cookie check and let publish_write
                // overwrite it once the append commits
                warn!(
                    "volume {} index entry for needle {} resolves to needle {}; overwriting stale index entry",
                    self.id.0, n.id.0, existing.id.0
                );
            } else {
                if n.cookie.0 == 0 && !check_cookie {
                    n.cookie = existing.cookie;
                }
                if existing.cookie != n.cookie {
                    return Err(VolumeError::CookieMismatch(n.cookie.0));
                }
            }
        }
        Ok(false)
    }

    /// Take an append that failed, or whose sync did, back off the .dat. When
    /// nothing of it was stored, as on a filesystem that turned read-only,
    /// there is nothing to take back.
    fn undo_unsynced_append(&self, io: &VolumeIo, offset: u64) {
        let len = io.dat_file.as_ref().and_then(|f| f.metadata().ok());
        if len.is_some_and(|m| m.len() <= offset) {
            return;
        }
        if let Err(te) = self.truncate_dat(io, offset) {
            // The rejected record is still on the end. A later append
            // would bury it mid-file, where the .dat tail check cannot
            // see it, so the volume fails closed instead.
            self.mark_io_unavailable(format!(
                "failed to truncate back to {} after a failed fsync: {}",
                offset, te
            ));
        }
    }

    /// Cut the record at `offset`, and those after it, off the .dat again
    /// after there was no room for its row in the index: a map then fails with
    /// `is_full_disk` and has nothing of the row. No reader has resolved them,
    /// so the volume goes on as after an append that found no room in the
    /// .dat. `before` is the time of the last append before it, or None if the
    /// record has to stay: then the volume stops taking writes, as when it
    /// cannot be cut off. False for that, and for any other error. Mirrors
    /// Go's takeBack.
    fn take_back(
        &self,
        io: &mut VolumeIo,
        offset: u64,
        before: Option<u64>,
        index_error: &io::Error,
    ) -> bool {
        if !is_full_disk(index_error) {
            return false;
        }
        if let Some(before) = before {
            // A delete has no record in a tiered volume.
            let cut = if self.has_remote_file() {
                Ok(())
            } else {
                self.truncate_dat(io, offset)
            };
            match cut {
                Ok(()) => {
                    io.last_append_at_ns = before;
                    return true;
                }
                Err(e) => error!(
                    volume_id = self.id.0,
                    "failed to truncate the .dat back to {}: {}", offset, e
                ),
            }
        }
        self.set_no_write_flag(NO_WRITE_OR_DELETE, true);
        false
    }

    /// Index an appended needle. `fsync` means its record is already down,
    /// `before` is as in take_back.
    fn publish_write(
        &self,
        io: &mut VolumeIo,
        n: &Needle,
        offset: u64,
        before: Option<u64>,
        fsync: bool,
    ) -> Result<(), VolumeError> {
        // Update needle map (uses n.size = full body size, matching Go's nm.Put)
        let prior = match io.nm.as_ref() {
            Some(nm) => nm.get(n.id),
            None => Ok(None),
        };
        let should_update = match prior {
            Ok(Some(nv)) => (nv.offset.to_actual_offset() as u64) < offset,
            Ok(None) => true,
            Err(e) => {
                if fsync {
                    // Leaves the same durable-but-unindexed record a failed put
                    // below does, so it gets the same treatment.
                    self.set_no_write_flag(NO_WRITE_OR_DELETE, true);
                    tracing::error!(
                        "volume {}: failed to read the prior mapping for a durable write at {}, \
                         marking read only: {}",
                        self.id.0,
                        offset,
                        e
                    );
                }
                return Err(VolumeError::Io(e));
            }
        };

        if should_update {
            let indexed = match io.nm.as_mut() {
                Some(nm) => nm.put(n.id, Offset::from_actual_offset(offset as i64), n.size),
                None => Ok(()),
            };
            if let Err(e) = indexed {
                self.check_read_only_disk(&e);
                if self.take_back(io, offset, before, &e) {
                    return Err(VolumeError::Io(e));
                }
                if fsync {
                    // The record is already down but nothing indexes it, the
                    // same state a failed .idx flush leaves behind, so it gets
                    // the same treatment rather than another write on top.
                    self.set_no_write_flag(NO_WRITE_OR_DELETE, true);
                    tracing::error!(
                        "volume {}: failed to index a durable write at {}, \
                         marking read only: {}",
                        self.id.0,
                        offset,
                        e
                    );
                }
                return Err(VolumeError::Io(e));
            }
        }
        io.note_write(n.id, n.append_at_ns);
        Ok(())
    }

    /// Moves the clock the whole volume expires by. It takes the append time, as
    /// a needle's last_modified is whatever the uploader sent.
    fn advance_last_modified(&self, append_at_ns: u64) {
        self.last_modified_ts_seconds
            .fetch_max(append_at_ns / 1_000_000_000, Ordering::Relaxed);
    }

    /// The bookkeeping after a write is fully down. `landed_at` is the point
    /// in the I/O error streak where the write landed; errors counted after
    /// it, by later appends of the same run, are not cleared.
    fn finish_write(
        &self,
        io: &mut VolumeIo,
        append_at_ns: u64,
        idx_synced: bool,
        landed_at: StreakMark,
    ) {
        self.advance_last_modified(append_at_ns);

        let checkpoint_ok = self.maybe_checkpoint_index(io, idx_synced);

        // Clear the EIO streak only after the full write (data + flush +
        // index + checkpoint) succeeds, so a failed fsync or checkpoint
        // does not get its EIO erased by the success reset.
        if checkpoint_ok {
            self.io_errors.record_success_at(landed_at);
        }
    }

    /// Take the index checkpoint the needle map asked for, data first: the
    /// checkpoint makes the index durable, and an index row that outlives
    /// the bytes it points at loads read-only (see load()). A failed .dat
    /// flush therefore skips the checkpoint; the map keeps asking, so it is
    /// retried on the next write.
    ///
    /// When `idx_already_synced` is true the .idx has already been fsynced by
    /// `flush_idx` on the fsync=true write path, so the checkpoint skips its
    /// own .idx fsync to avoid a redundant one.
    fn maybe_checkpoint_index(&self, io: &mut VolumeIo, idx_already_synced: bool) -> bool {
        let due = io.nm.as_ref().is_some_and(|nm| nm.checkpoint_due());
        if !due {
            return true;
        }
        if let Err(e) = self.flush_dat(io) {
            self.check_read_write_error(Some(&e));
            tracing::warn!(
                "volume {}: skipping index checkpoint, .dat flush failed: {}",
                self.id.0,
                e
            );
            return false;
        }
        let checkpointed = match io.nm.as_mut() {
            Some(nm) => nm.checkpoint(!idx_already_synced),
            None => Ok(()),
        };
        if let Err(e) = checkpointed {
            self.check_read_write_error(Some(&e));
            tracing::warn!("volume {}: index checkpoint failed: {}", self.id.0, e);
            return false;
        }
        true
    }

    fn read_needle_header_unlocked(
        &self,
        io: &VolumeIo,
        n: &mut Needle,
        offset: i64,
    ) -> Result<(), VolumeError> {
        let mut header = [0u8; NEEDLE_HEADER_SIZE];
        self.read_exact_at_backend(io, &mut header, offset as u64)?;

        n.read_header(&header);
        Ok(())
    }

    /// Compares a write of a file id the volume already holds with the
    /// record it replaces, holding no volume lock, and keeps the answer with
    /// the write for `prepare_write`. That record used to be read only under
    /// `data_file_sync_lock` and the write lease: `is_file_unchanged` read it
    /// whole and the cookie check its header. On a disk with a deep read
    /// queue that read waited behind every read queued before it while every
    /// other write and read of the volume waited for the locks. Compared
    /// here, only this write waits for the disk, and it holds at most
    /// `REWRITE_COMPARE_CHUNK` bytes of the record while it does.
    ///
    /// Call it after `PendingWrite::wait_for_earlier_writes`. It compares
    /// nothing when the id is new, the volume is not on a local disk or the
    /// record cannot be compared; the write then checks under the locks as
    /// before. The read goes through the volume's `-dat.readMode` on a handle
    /// of its own, so a compaction commit in the meantime cannot break it:
    /// `prepare_write` then finds another compaction revision and checks
    /// again.
    pub fn check_rewrite(&self, n: &Needle, pending: &mut PendingWrite) {
        pending.rewrite = None;
        if !self.tracks_pending_write(pending) || (n.checksum == CRC(0) && !n.data.is_empty()) {
            // prepare_write computes a missing checksum under the locks.
            return;
        }
        let (source, nv, compaction_revision, load_generation, version, always_rewritten) = {
            let _guard = self.data_file_access_control.read_lock();
            if self.unavailable_error().is_some() {
                return;
            }
            let io = self.io.read().unwrap();
            let Some(Ok(Some(nv))) = io.nm.as_ref().map(|nm| nm.get(n.id)) else {
                return;
            };
            if nv.offset.is_zero() || !nv.size.is_valid() {
                return;
            }
            let source = match self.read_source(&io) {
                Ok(NeedleStreamSource::Remote(_)) | Err(_) => return,
                Ok(source) => source,
            };
            let version = self.version();
            let (compaction_revision, volume_ttl) = {
                let super_block = self.super_block.read().unwrap();
                (super_block.compaction_revision, super_block.ttl)
            };
            (
                source,
                nv,
                compaction_revision,
                self.load_generation.load(Ordering::Relaxed),
                version,
                // is_file_unchanged's rule: a needle with a TTL is always
                // rewritten, so its data need not be compared; the cookie
                // check still needs the header.
                volume_ttl != crate::storage::needle::ttl::TTL::EMPTY || n.has_ttl(),
            )
        };

        #[cfg(test)]
        let hook = rewrite_read_hook::find(&self.data_file_access_control);
        let read_at = |buf: &mut [u8], at: u64| {
            #[cfg(test)]
            if let Some(hook) = &hook {
                return hook(
                    &|buf: &mut [u8], at: u64| source.read_exact_at(buf, at),
                    buf,
                    at,
                );
            }
            source.read_exact_at(buf, at)
        };
        let offset = nv.offset.to_actual_offset() as u64;
        let compared = if always_rewritten {
            n.stored_header(read_at, offset, nv.size)
                .map(|stored| (stored, false))
        } else {
            let mut buf = vec![0u8; n.data.len().clamp(1, REWRITE_COMPARE_CHUNK)];
            n.compare_stored(read_at, offset, nv.size, version, &mut buf)
        };
        if let Ok((stored, same)) = compared {
            pending.rewrite = Some(RewriteCheck {
                offset: nv.offset,
                size: nv.size,
                compaction_revision,
                load_generation,
                stored,
                same,
            });
        }
    }

    /// The write's `check_rewrite` answer if it still describes the record
    /// the needle map holds for its id (`nv`): same offset and size, and the
    /// same files (no compaction commit or reload since). Called under the
    /// volume's write locks.
    fn rewrite_for<'a>(
        &self,
        pending: Option<&'a PendingWrite>,
        nv: &NeedleValue,
    ) -> Option<&'a RewriteCheck> {
        let check = pending?.rewrite.as_ref()?;
        let same_record = check.offset == nv.offset
            && check.size == nv.size
            && check.compaction_revision == self.super_block.read().unwrap().compaction_revision
            && check.load_generation == self.load_generation.load(Ordering::Relaxed);
        same_record.then_some(check)
    }

    /// Check if the needle is unchanged from the existing one on disk.
    /// Returns `Some(old_data_size)` if unchanged, `None` otherwise.
    /// Matches Go's isFileUnchanged which also sets n.DataSize = oldNeedle.DataSize.
    /// A needle with a TTL is always rewritten, so the rewrite restarts its
    /// expiry on every replica.
    fn is_file_unchanged(&self, io: &VolumeIo, n: &Needle) -> Option<u32> {
        if self.super_block.read().unwrap().ttl != crate::storage::needle::ttl::TTL::EMPTY
            || n.has_ttl()
        {
            return None;
        }

        if let Some(nm) = &io.nm {
            let existing = match nm.get(n.id) {
                Ok(existing) => existing,
                Err(e) => {
                    // Not a lookup miss: the index could not be read. Report
                    // "unknown" so the caller writes the needle again rather
                    // than treating an unreadable index as proof of a change.
                    warn!(volume_id = self.id.0, error = %e, "needle map lookup failed");
                    return None;
                }
            };
            if let Some(nv) = existing
                && !nv.offset.is_zero()
                && nv.size.is_valid()
            {
                let mut old = Needle::default();
                let mut ro = ReadOption::default();
                if self
                    .read_needle_data_at_unlocked(
                        io,
                        &mut old,
                        nv.offset.to_actual_offset(),
                        nv.size,
                        &mut ro,
                    )
                    .is_ok()
                    && !old.has_ttl()
                    && old.id == n.id
                    && old.cookie == n.cookie
                    && old.checksum == n.checksum
                    && old.data == n.data
                {
                    return Some(old.data_size);
                }
            }
        }
        None
    }

    /// Append a needle to the .dat file. Returns (offset, size, actual_size).
    fn append_needle(
        &self,
        io: &mut VolumeIo,
        n: &mut Needle,
    ) -> Result<(u64, Size, i64), VolumeError> {
        self.loaded_nm(io)?;
        let version = self.version();
        needle::check_needle_record_size(n, version)
            .map_err(|e| VolumeError::Io(io::Error::new(io::ErrorKind::InvalidInput, e)))?;
        let bytes = n.write_bytes(version);
        let actual_size = bytes.len() as i64;

        let dat_file = io
            .dat_file
            .as_mut()
            .ok_or_else(|| VolumeError::Io(io::Error::other("dat file not open")))?;

        let offset = dat_file.seek(SeekFrom::End(0))?;

        // Check volume size limit before writing (matching Go's Append)
        if offset >= MAX_POSSIBLE_VOLUME_SIZE && !n.data.is_empty() {
            return Err(VolumeError::SizeLimitExceeded {
                current: offset,
                limit: MAX_POSSIBLE_VOLUME_SIZE,
            });
        }

        let written = dat_file.write_all(&bytes);
        #[cfg(test)]
        let written = if io.fail_append_for_test.contains(&n.id) {
            Err(media_error_for_test())
        } else {
            written
        };
        #[cfg(test)]
        needle_write_hook::fire(n.id, actual_size as usize);
        if let Err(e) = written {
            self.undo_unsynced_append(io, offset);
            self.check_read_write_error(Some(&e));
            return Err(VolumeError::Io(e));
        }

        Ok((offset, n.size, actual_size))
    }

    /// Waits until no other replicated write of the needle is under way here.
    /// Held from the write's checks to the last replica's answer, so every copy
    /// stores the writes that came to this server in the same order. A
    /// replica's forwards do not take it.
    pub async fn replicated_write_turn(&self, id: NeedleId) -> ReplicatedWriteTurn {
        // Made before the wait, so that a wait cut short cleans up as well.
        let mut turn = ReplicatedWriteTurn {
            writes: self.replicated_writes.clone(),
            id,
            held: None,
        };
        let lock = {
            let mut by_id = self.replicated_writes.0.lock().unwrap();
            by_id.entry(id).or_default().clone()
        };
        turn.held = Some(lock.lock_owned().await);
        turn
    }

    /// Tracks a write as it enters the volume.
    pub fn track_pending_write(&self, n: &Needle) -> PendingWrite {
        self.track_write(n, true)
    }

    /// Tracks an upload before it waits for budget or its body is read; it
    /// enters the volume when it reaches the write path.
    pub fn track_incoming_write(&self, n: &Needle) -> PendingWrite {
        self.track_write(n, false)
    }

    fn track_write(&self, n: &Needle, entered: bool) -> PendingWrite {
        let flag = Arc::new(TrackedWrite {
            cookie: n.cookie,
            cancelled: AtomicBool::new(false),
            returned: tokio::sync::watch::Sender::new(false),
            entered: AtomicBool::new(false),
            waits_for: Mutex::new(None),
        });
        let mut by_id = self.pending_writes.0.lock().unwrap();
        let writes = by_id.entry(n.id).or_default();
        if entered {
            PendingWrites::enter(writes, &flag);
        } else {
            writes.push(flag.clone());
        }
        PendingWrite {
            writes: self.pending_writes.clone(),
            id: n.id,
            flag,
            rewrite: None,
        }
    }

    /// Whether the write was tracked on this volume rather than on one that
    /// has since been unmounted under the same id.
    pub fn tracks_pending_write(&self, pending: &PendingWrite) -> bool {
        Arc::ptr_eq(&pending.writes, &self.pending_writes)
    }

    /// Cancels the writes of the needle that are in flight. A caller that found
    /// the needle missing must look it up again afterwards: a write that
    /// finished in between is no longer pending.
    pub fn cancel_pending_writes(&self, id: NeedleId, cookie: Cookie) {
        if let Some(writes) = self.pending_writes.0.lock().unwrap().get(&id) {
            for w in writes.iter().filter(|w| w.cookie == cookie) {
                w.cancelled.store(true, Ordering::Release);
            }
        }
    }

    /// Tombstones a cancelled write right after it is published, under the
    /// same lock hold, so no reader, later write or compaction sees it live
    /// in between.
    fn drop_cancelled_write(
        &self,
        io: &mut VolumeIo,
        pending: Option<&PendingWrite>,
        n: &Needle,
        written: &(u64, Size, bool),
    ) -> Result<(), VolumeError> {
        let (offset, _, unchanged) = *written;
        if unchanged || !is_cancelled_write(pending) {
            return Ok(());
        }
        let live = match io.nm.as_ref() {
            Some(nm) => self.lookup(nm, n.id)?.is_some_and(|nv| {
                !nv.size.is_deleted() && nv.offset == Offset::from_actual_offset(offset as i64)
            }),
            None => false,
        };
        if !live {
            return Ok(());
        }
        let mut tombstone = Needle {
            id: n.id,
            cookie: n.cookie,
            ..Needle::default()
        };
        // The delete was answered already, so the tombstone stays in any case.
        self.do_delete_request(io, &mut tombstone, false)?;
        Err(VolumeError::Deleted)
    }

    // ---- Delete ----

    /// Delete a needle from the volume. With `fsync` the delete is only
    /// acknowledged once its tombstone and .idx row are on disk, in the same
    /// order as a durable write; the write guards are dropped for each flush
    /// as in write_synced_run, so reads do not wait on the fsync.
    pub fn delete_needle(&self, n: &mut Needle, fsync: bool) -> Result<Size, VolumeError> {
        self.delete_needle_appended_by(n, 0, fsync)
    }

    /// delete_needle that keeps a needle appended after `appended_by_ns`, unless
    /// that is zero. With `fsync` it syncs in any case, so it also settles
    /// earlier deletes.
    pub fn delete_needle_appended_by(
        &self,
        n: &mut Needle,
        appended_by_ns: u64,
        fsync: bool,
    ) -> Result<Size, VolumeError> {
        // A refused delete must not cancel a write that can still land.
        self.check_deletable()?;
        if appended_by_ns == 0 {
            self.cancel_pending_writes(n.id, n.cookie);
        }
        let _sync_guard = self.data_file_sync_lock.lock().unwrap();
        let _writing = self.begin_writing();
        let staged = {
            let _guard = self.data_file_access_control.write_lock();
            let mut io = self.io.write().unwrap();
            self.check_deletable()?;
            let keep = appended_by_ns > 0 && self.is_appended_after(&io, n.id, appended_by_ns)?;
            match (keep, fsync) {
                (true, false) => return Ok(Size(0)),
                (true, true) => None,
                (false, false) => return self.do_delete_request(&mut io, n, true),
                (false, true) => self.append_delete_request(&mut io, n)?,
            }
        };
        // An already-deleted needle still syncs: an earlier delete may have
        // skipped it.
        if !self.has_remote_file() {
            let io = self.io.read().unwrap();
            if let Err(e) = self.flush_dat(&io) {
                self.check_read_write_error(Some(&e));
                if let Some((offset, _)) = staged {
                    self.undo_unsynced_append(&io, offset);
                }
                return Err(VolumeError::Io(e));
            }
        }
        if let Some((offset, _)) = staged {
            let _guard = self.data_file_access_control.write_lock();
            let mut io = self.io.write().unwrap();
            self.publish_delete_request(&mut io, n, offset, true)?;
        }
        self.flush_idx(&self.io.read().unwrap())?;
        let Some((_, size)) = staged else {
            return Ok(Size(0));
        };
        let _guard = self.data_file_access_control.write_lock();
        let mut io = self.io.write().unwrap();
        if self.maybe_checkpoint_index(&mut io, true) {
            self.check_read_write_error(None);
        }
        Ok(size)
    }

    /// Whether the live needle was appended after `ns`, or may have been: a
    /// version before 3 records no append time.
    fn is_appended_after(&self, io: &VolumeIo, id: NeedleId, ns: u64) -> Result<bool, VolumeError> {
        let Some(nm) = io.nm.as_ref() else {
            return Ok(false);
        };
        let Some(nv) = self.lookup(nm, id)?.filter(|nv| !nv.size.is_deleted()) else {
            return Ok(false);
        };
        if self.version() < VERSION_3 {
            return Ok(true);
        }
        let mut live = Needle::default();
        self.read_needle_meta_at_unlocked(io, &mut live, nv.offset.to_actual_offset(), nv.size)?;
        Ok(live.append_at_ns > ns)
    }

    pub fn check_deletable(&self) -> Result<(), VolumeError> {
        if self.is_closed() {
            // A detached handle has no index; without this check the tombstone
            // would silently no-op as Ok(0) while the needle lives on the
            // remounted volume.
            return Err(VolumeError::NotFound);
        }
        if let Some(e) = self.unavailable_error() {
            return Err(e);
        }
        if self.read_only_reasons().1 {
            return Err(VolumeError::ReadOnly(self.id));
        }
        Ok(())
    }

    fn do_delete_request(
        &self,
        io: &mut VolumeIo,
        n: &mut Needle,
        may_take_back: bool,
    ) -> Result<Size, VolumeError> {
        let Some((offset, size)) = self.append_delete_request(io, n)? else {
            return Ok(Size(0));
        };
        self.publish_delete_request(io, n, offset, may_take_back)?;
        let checkpoint_ok = self.maybe_checkpoint_index(io, false);

        // Clear the EIO streak after a successful delete (tombstone append +
        // index update + checkpoint), mirroring do_write_request.
        if checkpoint_ok {
            self.check_read_write_error(None);
        }

        Ok(size)
    }

    /// do_delete_request through the tombstone append, leaving the index
    /// update to publish_delete_request. None when there is nothing to delete.
    fn append_delete_request(
        &self,
        io: &mut VolumeIo,
        n: &mut Needle,
    ) -> Result<Option<(u64, Size)>, VolumeError> {
        if let Some(nm) = &mut io.nm {
            nm.retry_use_memory()?;
        }
        // Propagate: acknowledging the delete as a no-op because the index
        // could not be read would drop the tombstone on the floor while the
        // caller believes the needle is gone.
        let size = match self.lookup(self.loaded_nm(io)?, n.id)? {
            Some(nv) if !nv.size.is_deleted() => nv.size,
            _ => return Ok(None),
        };

        // Write tombstone: append needle with empty data
        n.data = vec![];
        n.checksum = TOMBSTONE_CHECKSUM;
        n.append_at_ns = get_append_at_ns(io.last_append_at_ns);

        let offset = if !self.has_remote_file() {
            // Normal volume: append tombstone to .dat file
            let (offset, _, _) = self.append_needle(io, n)?;
            offset
        } else {
            // Remote-tiered volume: skip .dat append, use offset 0
            0
        };
        Ok(Some((offset, size)))
    }

    /// Drop the needle from the map. Without `may_take_back` the tombstone has
    /// to stay if it cannot be indexed.
    fn publish_delete_request(
        &self,
        io: &mut VolumeIo,
        n: &Needle,
        offset: u64,
        may_take_back: bool,
    ) -> Result<(), VolumeError> {
        let before = may_take_back.then_some(io.last_append_at_ns);
        io.last_append_at_ns = n.append_at_ns;

        // Update index
        if let Some(nm) = &mut io.nm
            && let Err(e) = nm.delete(n.id, Offset::from_actual_offset(offset as i64))
        {
            self.check_read_only_disk(&e);
            if self.take_back(io, offset, before, &e) {
                return Err(VolumeError::Io(e));
            }
            // The tombstone is down but may not be indexed. Stop taking writes
            // rather than append past it.
            self.set_no_write_flag(NO_WRITE_OR_DELETE, true);
            tracing::error!(
                "volume {}: failed to index a delete at {}, marking read only: {}",
                self.id.0,
                offset,
                e
            );
            return Err(VolumeError::Io(e));
        }
        if n.id == io.last_write_needle_key {
            io.last_write_append_at_ns = 0;
            io.last_write_needle_key = NeedleId(0);
            io.last_write_deleted = true;
        }
        Ok(())
    }

    // ---- Metrics ----

    pub fn content_size(&self) -> u64 {
        self.io
            .read()
            .unwrap()
            .nm
            .as_ref()
            .map_or(0, |nm| nm.content_size())
    }

    pub fn deleted_size(&self) -> u64 {
        self.io
            .read()
            .unwrap()
            .nm
            .as_ref()
            .map_or(0, |nm| nm.deleted_size())
    }

    pub fn file_count(&self) -> i64 {
        self.io
            .read()
            .unwrap()
            .nm
            .as_ref()
            .map_or(0, |nm| nm.file_count())
    }

    pub fn deleted_count(&self) -> i64 {
        self.io
            .read()
            .unwrap()
            .nm
            .as_ref()
            .map_or(0, |nm| nm.deleted_count())
    }

    /// Records a client read of the volume. It runs on every read, so within
    /// the same second it only loads; the time never moves backwards.
    pub fn note_client_read(&self) {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        if self.last_read_at_second.load(Ordering::Relaxed) < now {
            self.last_read_at_second.fetch_max(now, Ordering::Relaxed);
        }
    }

    /// The unix second of the last client read, 0 if none yet, and the
    /// second counting started.
    pub fn read_stats(&self) -> (i64, i64) {
        (
            self.last_read_at_second.load(Ordering::Relaxed),
            self.reads_counted_since.load(Ordering::Relaxed),
        )
    }

    pub fn max_file_key(&self) -> NeedleId {
        self.io
            .read()
            .unwrap()
            .nm
            .as_ref()
            .map_or(NeedleId(0), |nm| nm.max_file_key())
    }

    pub fn is_read_only(&self) -> bool {
        let (no_write_or_delete, no_write_can_delete) = self.no_write_flags();
        no_write_or_delete
            || no_write_can_delete
            || self.writes_stopped.load(Ordering::Acquire)
            || self.io_unavailable.is_set()
            || self.location_disk_space_low.load(Ordering::Relaxed)
            || self.location_read_only.load(Ordering::Relaxed) > 0
    }

    /// Mirrors Go's ReadOnlyReasons: `no_write_or_delete` already covers the
    /// io_unavailable quarantine, stopped writes and a disk that turned
    /// read-only.
    pub fn read_only_reasons(&self) -> (bool, bool, bool, bool) {
        let (flag_or_delete, no_write_can_delete) = self.no_write_flags();
        let no_write_or_delete = flag_or_delete
            || self.writes_stopped.load(Ordering::Acquire)
            || self.io_unavailable.is_set()
            || self.location_read_only.load(Ordering::Relaxed) > 0;
        let disk_space_low = self.location_disk_space_low.load(Ordering::Relaxed);
        (
            no_write_or_delete || no_write_can_delete || disk_space_low,
            no_write_or_delete,
            no_write_can_delete,
            disk_space_low,
        )
    }

    /// The reason the volume refuses all I/O, when a failed recovery left the
    /// .dat/index pair unverified. Mirrors Go's unavailableError.
    pub fn unavailable_error(&self) -> Option<VolumeError> {
        self.io_unavailable.error()
    }

    /// Fail closed after a recovery could not return the volume to a verified
    /// state: refuse all I/O, leave heartbeats out, and record the state so a
    /// reload stays unavailable until an operator verifies the volume.
    fn mark_io_unavailable(&self, reason: String) {
        self.set_no_write_flag(NO_WRITE_OR_DELETE, true);
        self.io_unavailable.set(reason.clone());
        self.mark_io_quarantined();
        if let Err(e) = self.persist_unavailable(&reason) {
            warn!(
                volume_id = self.id.0,
                error = %e,
                "failed to persist unavailable marker"
            );
        }
        if let Err(e) = self.set_read_only_persist_held(false, true) {
            warn!(
                volume_id = self.id.0,
                error = %e,
                "failed to persist unavailable state"
            );
        }
        error!(
            volume_id = self.id.0,
            "volume entered unavailable state after failed recovery: {}", reason
        );
    }

    /// `mark_io_unavailable` for callers outside the volume's locks.
    pub(crate) fn mark_unavailable(&self, reason: String) {
        let _sync_guard = self.data_file_sync_lock.lock().unwrap();
        let _guard = self.data_file_access_control.write_lock();
        self.mark_io_unavailable(reason);
    }

    fn persist_unavailable(&self, reason: &str) -> io::Result<()> {
        let marker = self.file_name(".unavailable");
        let mut f = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&marker)?;
        f.write_all(reason.as_bytes())?;
        f.sync_all()?;
        drop(f);
        fsync_dir(&marker)
    }

    /// Re-arm the state a `.unavailable` marker recorded. The marker is
    /// deleted manually once the .dat/index pair is verified.
    fn restore_unavailable(&self) {
        let Ok(reason) = fs::read_to_string(self.file_name(".unavailable")) else {
            return;
        };
        self.set_no_write_flag(NO_WRITE_OR_DELETE, true);
        self.io_unavailable.set(reason.trim().to_string());
        self.mark_io_quarantined();
        warn!(
            volume_id = self.id.0,
            "volume is unavailable: {}",
            reason.trim()
        );
    }

    pub fn is_no_write_or_delete(&self) -> bool {
        self.no_write_flags().0
    }

    pub fn set_no_write_or_delete(&self, value: bool) {
        self.set_no_write_flag(NO_WRITE_OR_DELETE, value);
    }

    /// Refuses writes, deletes and marks until `resume_writes`. Callers hold
    /// the data file sync lock.
    pub(crate) fn stop_writes(&self) {
        self.writes_stopped.store(true, Ordering::Release);
    }

    pub(crate) fn resume_writes(&self) {
        self.writes_stopped.store(false, Ordering::Release);
    }

    /// A copy that fails mounts the volume again with the marks it had when its
    /// writes were stopped, so one set later would be lost. Callers hold the
    /// data file sync lock.
    fn check_not_being_replaced(&self) -> Result<(), VolumeError> {
        if self.writes_stopped.load(Ordering::Acquire) {
            return Err(VolumeError::BeingReplaced(self.id));
        }
        Ok(())
    }

    pub fn is_no_write_can_delete(&self) -> bool {
        self.no_write_flags().1
    }

    /// What the master is told: low disk space still lets deletes through,
    /// only no_write_or_delete refuses them. Mirrors Go's reportedReadOnly.
    pub fn reported_read_only(&self) -> (bool, bool) {
        let (read_only, no_write_or_delete, _, _) = self.read_only_reasons();
        (read_only, read_only && !no_write_or_delete)
    }

    pub fn last_compact_revision(&self) -> u16 {
        self.io.read().unwrap().last_compact_revision
    }

    pub fn last_modified_ts(&self) -> u64 {
        self.last_modified_ts_seconds.load(Ordering::Relaxed)
    }

    pub fn is_expired(&self, volume_size: u64, volume_size_limit: u64) -> bool {
        if volume_size_limit == 0 {
            return false;
        }
        if volume_size <= SUPER_BLOCK_SIZE as u64 {
            return false;
        }
        let ttl_minutes = self.super_block.read().unwrap().ttl.minutes();
        if ttl_minutes == 0 {
            return false;
        }
        let lived_minutes = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs()
            .saturating_sub(self.last_modified_ts_seconds.load(Ordering::Relaxed))
            / 60;
        (ttl_minutes as u64) < lived_minutes
    }

    /// When this volume's data becomes garbage, counted from its last write.
    /// Counting from the current time instead let every .vif rewrite — a
    /// read-only mark, a tier upload, an EC encode — hand an already expiring
    /// volume another full TTL. Zero when the volume has no TTL. Mirrors Go's
    /// ExpireAtSec.
    pub fn expire_at_sec(&self) -> u64 {
        let ttl_seconds = self.super_block.read().unwrap().ttl.to_seconds();
        if ttl_seconds == 0 {
            return 0;
        }
        let mut last_write_sec = self.last_modified_ts_seconds.load(Ordering::Relaxed);
        if last_write_sec == 0 {
            last_write_sec = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
        }
        last_write_sec + ttl_seconds
    }

    pub fn is_expired_long_enough(&self, max_delay_minutes: u32) -> bool {
        let ttl_minutes = self.super_block.read().unwrap().ttl.minutes();
        if ttl_minutes == 0 {
            return false;
        }
        let removal_delay = std::cmp::min(ttl_minutes / 10, max_delay_minutes);
        ((ttl_minutes + removal_delay) as u64) * 60
            + self.last_modified_ts_seconds.load(Ordering::Relaxed)
            < SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs()
    }

    /// Check volume data integrity by verifying the last index entries against the .dat file.
    /// Matches Go's CheckVolumeDataIntegrity (volume_checking.go L117-141).
    /// Reads the last few index entries, verifies each needle header is readable and
    /// consistent. On failure, marks the volume read-only.
    fn check_volume_data_integrity(&self, io: &mut VolumeIo) -> Result<(), VolumeError> {
        let idx_path = self.file_name(".idx");
        if !Path::new(&idx_path).exists() {
            return Ok(());
        }

        let idx_size = fs::metadata(&idx_path).map(|m| m.len()).unwrap_or(0) as i64;
        if idx_size == 0 {
            return Ok(());
        }
        if idx_size % NEEDLE_MAP_ENTRY_SIZE as i64 != 0 {
            return Err(VolumeError::Io(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("index file's size is {} bytes, maybe corrupted", idx_size),
            )));
        }

        let version = self.version();

        // The deeper-than-tail structural check (every (offset + actual size)
        // fits inside .dat) is now handled in load() via the
        // needle map's max_needle_end accumulator, so we don't pay for a
        // second linear scan of the .idx here.

        // Verify the needle physically last in the .dat (the highest offset)
        // and that the .dat ends exactly at it. The .idx is not always in .dat
        // append order: weed fix and other rebuilds could rewrite it sorted by
        // key, which puts the highest-key needle last instead of the .dat-tail
        // needle. Picking the last file-position entry there compares a
        // mid-file needle's tail against the full .dat size and falsely flips
        // the volume read-only on every load. Mirrors Go's
        // findDatTailEntryOffset + doCheckAndFixVolumeData.
        let mut idx_file = File::open(&idx_path)?;
        let tail_entry_pos =
            self.find_dat_tail_entry_offset(io, &mut idx_file, idx_size, version)?;
        if tail_entry_pos < 0 {
            // pre-allocated / all-zero index, nothing to verify against the .dat
            return Ok(());
        }

        let mut buf = [0u8; NEEDLE_MAP_ENTRY_SIZE];
        idx_file.seek(SeekFrom::Start(tail_entry_pos as u64))?;
        idx_file.read_exact(&mut buf)?;
        let (key, offset, size) = idx_entry_from_bytes(&buf);
        if offset.is_zero() {
            return Ok(());
        }
        if size.is_deleted() {
            // Deletion tombstone: the .idx carries TombstoneFileSize (-1) but
            // the appended needle in .dat carries Size=0, so verify with
            // Size=0 — comparing against -1 would mismatch the on-disk header
            // and send every volume with a trailing deletion read-only.
            self.verify_deleted_needle_integrity(io, offset.to_actual_offset(), key, version)
        } else {
            self.verify_needle_integrity(io, offset.to_actual_offset(), key, size, version)
        }
    }

    /// Bounds the work a vacuumed volume's recovery does, where key order makes
    /// every write a candidate for the newest one. A volume with more live
    /// needles than this keeps the .dat mtime: reading a subset could recover a
    /// timestamp older than the newest write and expire data still inside its
    /// TTL, so a scan that will not fit declines instead of guessing.
    const VACUUMED_LAST_WRITE_SCAN_ENTRIES: usize = 1 << 16;

    /// Point the TTL clock at the newest write recorded in the volume, replacing
    /// the .dat mtime the loader starts from. A delete appends a tombstone and
    /// vacuum rewrites the .dat wholesale, so the mtime moves without any write
    /// ever landing: every restart of a volume taking delete traffic re-armed
    /// is_expired() for another full TTL and the volume was never reclaimed.
    /// Mirrors Go's recoverLastModifiedTs.
    fn recover_last_modified_ts(&self, io: &mut VolumeIo) {
        if self.super_block.read().unwrap().ttl.minutes() == 0 {
            return;
        }
        match self.find_last_write_append_at_ns(io) {
            Ok((0, _)) => {}
            Ok((append_at_ns, key)) => {
                self.last_modified_ts_seconds
                    .store(append_at_ns / 1_000_000_000, Ordering::Relaxed);
                if append_at_ns > io.last_write_append_at_ns {
                    io.last_write_append_at_ns = append_at_ns;
                    io.last_write_needle_key = key;
                    io.last_write_deleted = false;
                }
            }
            Err(e) => warn!(
                volume_id = self.id.0,
                error = %e,
                "recover the last write from the index"
            ),
        }
    }

    /// .idx file position of the entry whose needle is physically last in the
    /// .dat (highest offset). The common case — an append-ordered .idx — is
    /// resolved in O(1): the last entry's on-disk end equals the .dat size. A
    /// key-sorted .idx (e.g. legacy weed fix output) falls back to a single
    /// linear scan for the maximum offset. Returns -1 when no entry has a
    /// non-zero offset (a pre-allocated / all-zero index).
    pub(crate) fn find_dat_tail_entry_offset(
        &self,
        io: &VolumeIo,
        idx_file: &mut File,
        idx_size: i64,
        version: Version,
    ) -> Result<i64, VolumeError> {
        if let Ok(dat_size) = self.current_dat_file_size_io(io)
            && dat_size > 0
        {
            let last_pos = idx_size - NEEDLE_MAP_ENTRY_SIZE as i64;
            let mut buf = [0u8; NEEDLE_MAP_ENTRY_SIZE];
            idx_file.seek(SeekFrom::Start(last_pos as u64))?;
            idx_file.read_exact(&mut buf)?;
            let (_, offset, size) = idx_entry_from_bytes(&buf);
            if !offset.is_zero() && needle_disk_end(offset, size, version) == dat_size as i64 {
                return Ok(last_pos);
            }
        }

        // Slow path: scan the whole .idx for the entry at the maximum offset.
        // Tombstone entries are not skipped: a trailing deletion is a real
        // on-disk record and can be the needle physically last in the .dat.
        let mut max_entry_pos: i64 = -1;
        let mut max_actual_offset: i64 = -1;
        let mut entry_pos: i64 = 0;
        let mut buf = [0u8; NEEDLE_MAP_ENTRY_SIZE];
        idx_file.seek(SeekFrom::Start(0))?;
        let mut reader = io::BufReader::new(idx_file);
        while entry_pos < idx_size {
            reader.read_exact(&mut buf)?;
            let (_, offset, _) = idx_entry_from_bytes(&buf);
            if !offset.is_zero() {
                let ao = offset.to_actual_offset();
                if ao > max_actual_offset {
                    max_actual_offset = ao;
                    max_entry_pos = entry_pos;
                }
            }
            entry_pos += NEEDLE_MAP_ENTRY_SIZE as i64;
        }
        Ok(max_entry_pos)
    }

    /// Scan the .idx backwards for the newest write — an entry that is not a
    /// deletion tombstone — and return that needle's append timestamp and key.
    /// The .idx
    /// and the .dat share an order, so an append-ordered volume answers with the
    /// first write the scan reaches. Vacuum rewrites both in key order, which
    /// tracks write order only because the master issues keys increasing: an
    /// overwrite keeps its original, lower key, so a vacuumed volume has to take
    /// the maximum over every write it indexes. Returns 0 when the .idx holds
    /// nothing but tombstones, when a vacuumed volume holds more needles than
    /// the scan budget, or for a volume older than version 3, whose needles
    /// carry no append timestamp. Mirrors Go's findLastWriteAppendAtNs.
    fn find_last_write_append_at_ns(&self, io: &VolumeIo) -> Result<(u64, NeedleId), VolumeError> {
        let version = self.version();
        if version != VERSION_3 {
            return Ok((0, NeedleId(0)));
        }
        let idx_path = self.file_name(".idx");
        let idx_size = fs::metadata(&idx_path).map(|m| m.len()).unwrap_or(0) as i64;
        if idx_size == 0 || idx_size % NEEDLE_MAP_ENTRY_SIZE as i64 != 0 {
            return Ok((0, NeedleId(0)));
        }
        let scan_every_write = self.super_block.read().unwrap().compaction_revision > 0;
        let mut entry_budget = Self::VACUUMED_LAST_WRITE_SCAN_ENTRIES;
        let mut last_write_append_at_ns = 0u64;
        let mut last_write_key = NeedleId(0);
        let mut dead = HashSet::new();
        let mut idx_file = File::open(&idx_path)?;
        let mut block = vec![0u8; NEEDLE_MAP_ENTRY_SIZE * idx::ROWS_TO_READ];
        let mut end = idx_size;
        while end > 0 {
            let start = (end - block.len() as i64).max(0);
            let entries = &mut block[..(end - start) as usize];
            idx_file.seek(SeekFrom::Start(start as u64))?;
            idx_file.read_exact(entries)?;
            for entry in entries.as_chunks::<NEEDLE_MAP_ENTRY_SIZE>().0.iter().rev() {
                let (key, offset, size) = idx_entry_from_bytes(entry);
                // The first row a key presents is its latest state: a tombstone
                // there retires the write rows beneath it.
                if dead.contains(&key) {
                    continue;
                }
                if offset.is_zero() || size.is_deleted() {
                    dead.insert(key);
                    continue;
                }
                let Some(needle_offset) =
                    self.find_needle_offset(io, offset.to_actual_offset(), key, size)
                else {
                    continue;
                };
                let append_at_ns = self.read_needle_append_at_ns(io, needle_offset, size)?;
                if append_at_ns > last_write_append_at_ns {
                    last_write_append_at_ns = append_at_ns;
                    last_write_key = key;
                }
                if !scan_every_write {
                    return Ok((last_write_append_at_ns, last_write_key));
                }
                entry_budget -= 1;
                if entry_budget == 0 {
                    warn!(
                        volume_id = self.id.0,
                        budget = Self::VACUUMED_LAST_WRITE_SCAN_ENTRIES,
                        "too many needles to scan for the last write, keeping the .dat mtime"
                    );
                    return Ok((0, NeedleId(0)));
                }
            }
            end = start;
        }
        Ok((last_write_append_at_ns, last_write_key))
    }

    /// The .dat offset holding the needle an .idx entry describes, or None when
    /// no needle there matches it. A .dat past MAX_POSSIBLE_VOLUME_SIZE wraps the
    /// offsets in its .idx, so the needle can sit one volume size further in;
    /// verify_needle_integrity retries the same way. Mirrors Go's
    /// findNeedleOffset.
    fn find_needle_offset(
        &self,
        io: &VolumeIo,
        actual_offset: i64,
        key: NeedleId,
        size: Size,
    ) -> Option<i64> {
        for at in [
            actual_offset,
            actual_offset + MAX_POSSIBLE_VOLUME_SIZE as i64,
        ] {
            let mut header = [0u8; NEEDLE_HEADER_SIZE];
            if self
                .read_exact_at_backend(io, &mut header, at as u64)
                .is_err()
            {
                continue;
            }
            let (_, needle_id, needle_size) = Needle::parse_header(&header);
            if needle_id == key && needle_size == size {
                return Some(at);
            }
        }
        None
    }

    /// Read the append timestamp a version 3 needle carries past its checksum.
    fn read_needle_append_at_ns(
        &self,
        io: &VolumeIo,
        actual_offset: i64,
        size: Size,
    ) -> Result<u64, VolumeError> {
        let ts_offset = actual_offset as u64
            + NEEDLE_HEADER_SIZE as u64
            + size.0 as u64
            + NEEDLE_CHECKSUM_SIZE as u64;
        let mut ts = [0u8; TIMESTAMP_SIZE];
        self.read_exact_at_backend(io, &mut ts, ts_offset)?;
        Ok(u64::from_be_bytes(ts))
    }

    /// Verify the live needle at the .dat tail: its header must match the
    /// .idx entry and, on v3, the .dat must end exactly at its on-disk end.
    /// Extra bytes mean an unindexed trailing record (a torn append);
    /// appending after one would place the next needle at an offset the
    /// 8-byte .idx encoding may not represent, so the volume is quarantined
    /// read-only instead. Mirrors Go's verifyNeedleIntegrity, whose tail
    /// check is v3-only -- a v1/v2 volume Go serves read-write must not go
    /// read-only here.
    fn verify_needle_integrity(
        &self,
        io: &mut VolumeIo,
        actual_offset: i64,
        key: NeedleId,
        size: Size,
        version: Version,
    ) -> Result<(), VolumeError> {
        let mut header = [0u8; NEEDLE_HEADER_SIZE];
        self.read_exact_at_backend(io, &mut header, actual_offset as u64)?;
        let (_cookie, needle_id, needle_size) = Needle::parse_header(&header);

        let mut checked_offset = actual_offset;
        let mut checked_id = needle_id;
        if needle_size != size {
            // Go parity: on a size mismatch, retry past the 32GB offset
            // wrap-around before giving up.
            let alt_offset = actual_offset + MAX_POSSIBLE_VOLUME_SIZE as i64;
            let mut alt_header = [0u8; NEEDLE_HEADER_SIZE];
            self.read_exact_at_backend(io, &mut alt_header, alt_offset as u64)
                .map_err(|_| size_mismatch_error(actual_offset, needle_id, needle_size, size))?;
            let (_, alt_id, alt_size) = Needle::parse_header(&alt_header);
            if alt_size != size {
                return Err(size_mismatch_error(
                    actual_offset,
                    needle_id,
                    needle_size,
                    size,
                ));
            }
            checked_offset = alt_offset;
            checked_id = alt_id;
        }

        if !key.is_empty() && checked_id != key {
            return Err(VolumeError::Io(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "index key {:?} does not match needle Id {:?} at offset {}",
                    key, checked_id, checked_offset
                ),
            )));
        }

        if version != VERSION_3 {
            return Ok(());
        }

        let ts = self.read_needle_append_at_ns(io, checked_offset, size)?;
        if ts > 0 {
            io.last_append_at_ns = ts;
        }

        self.verify_dat_ends_at(io, checked_offset + get_actual_size(size, version))
    }

    /// Verify the deletion tombstone at the .dat tail. Tombstones are appended
    /// with DataSize=0, so the on-disk header carries Size=0; verify with that
    /// and then require the .dat to end exactly at the tombstone. Mirrors Go's
    /// verifyDeletedNeedleIntegrity.
    fn verify_deleted_needle_integrity(
        &self,
        io: &mut VolumeIo,
        actual_offset: i64,
        key: NeedleId,
        version: Version,
    ) -> Result<(), VolumeError> {
        let record_size = get_actual_size(Size(0), version) as usize;
        let mut record = vec![0u8; record_size];
        self.read_exact_at_backend(io, &mut record, actual_offset as u64)?;

        let mut n = Needle::default();
        n.read_bytes(&record, actual_offset, Size(0), version)
            .map_err(|e| {
                VolumeError::Io(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("read tombstone at offset {}: {}", actual_offset, e),
                ))
            })?;
        if !key.is_empty() && n.id != key {
            return Err(VolumeError::Io(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "index key {:?} does not match needle Id {:?} at offset {}",
                    key, n.id, actual_offset
                ),
            )));
        }
        if n.append_at_ns > 0 {
            io.last_append_at_ns = n.append_at_ns;
        }

        self.verify_dat_ends_at(io, actual_offset + get_actual_size(Size(0), version))
    }

    /// The checked needle is the one physically last in the .dat, so the file
    /// must end exactly at it; extra bytes mean an unindexed trailing record.
    fn verify_dat_ends_at(&self, io: &VolumeIo, file_tail_offset: i64) -> Result<(), VolumeError> {
        let file_size = self.current_dat_file_size_io(io).map_err(VolumeError::Io)? as i64;
        if file_size == file_tail_offset {
            return Ok(());
        }
        let dat_path = self.file_name(".dat");
        if file_size > file_tail_offset {
            warn!(
                "data file {} actual {} bytes expected {} bytes!",
                dat_path, file_size, file_tail_offset
            );
            return Err(VolumeError::Io(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "data file {} actual {} bytes expected {} bytes",
                    dat_path, file_size, file_tail_offset
                ),
            )));
        }
        warn!(
            "data file {} has {} bytes, less than expected {} bytes!",
            dat_path, file_size, file_tail_offset
        );
        Err(VolumeError::Io(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!(
                "data file {} has {} bytes, less than expected {} bytes",
                dat_path, file_size, file_tail_offset
            ),
        )))
    }

    /// Open the on-disk .idx for scrubbing and apply Go openIndex's zero-size
    /// guard: a zero-size index is only legal for a pre-allocated volume whose
    /// .dat is superblock-only; an empty index over a populated .dat is
    /// corruption. Returns the open file + size, or the messages to report.
    fn open_index_for_scrub(&self) -> Result<(File, i64), Vec<String>> {
        let idx_path = self.file_name(".idx");
        let idx_file = File::open(&idx_path)
            .map_err(|e| vec![format!("open index file {}: {}", idx_path, e)])?;
        let idx_file_size = idx_file
            .metadata()
            .map_err(|e| vec![format!("stat index file {}: {}", idx_path, e)])?
            .len() as i64;
        if idx_file_size == 0 {
            match self.dat_file_size() {
                Ok(dat_size) if dat_size > SUPER_BLOCK_SIZE as u64 => {
                    return Err(vec![format!(
                        "zero-size IDX file for volume {} with store size {}",
                        self.id.0, dat_size
                    )]);
                }
                Ok(_) => {}
                Err(e) => {
                    return Err(vec![format!(
                        "stat data file for volume {}: {}",
                        self.id.0, e
                    )]);
                }
            }
        }
        Ok((idx_file, idx_file_size))
    }

    /// Changes when the volume's files are replaced or read again, as by a vacuum.
    /// Waits for one that is replacing them.
    pub fn load_generation(&self) -> u64 {
        let _guard = self.data_file_access_control.read_lock();
        self.load_generation.load(Ordering::Relaxed)
    }

    /// Scrub the volume index: verify the on-disk .idx for overlapping needles
    /// and a size that is a whole number of entries. Mirrors Go's Volume.ScrubIndex
    /// → idx.CheckIndexFile. Index-only; does not read the .dat.
    pub fn scrub_index(&self) -> Result<(u64, Vec<String>), VolumeError> {
        // declared first, so that the file is closed before the lease ends
        let mut guard = Some(self.data_file_access_control.read_lock());
        let (idx_file, idx_file_size) = match self.open_index_for_scrub() {
            Ok(v) => v,
            Err(msgs) => return Ok((0, msgs)),
        };
        let version = self.version();
        if !SCRUB_HOLDS_LOCK {
            drop(guard.take());
        }
        Ok(crate::storage::idx::check_index_file(
            &mut FileHead::new(&idx_file, idx_file_size as u64),
            idx_file_size,
            version,
        ))
    }

    /// Scrub the volume: walk the on-disk .idx (every physical row, including
    /// superseded and deleted entries), CRC-verify each live needle, and reconcile
    /// the .dat size against the needles it indexes. Mirrors Go's Volume.Scrub.
    /// Returns (rows_walked, broken_needles).
    pub fn scrub(&self) -> Result<(u64, Vec<String>), VolumeError> {
        let (count, broken, _) = self.scrub_needles()?;
        Ok((count, broken))
    }

    /// `scrub` that also returns the needles whose records are damaged.
    pub fn scrub_needles(&self) -> Result<(u64, Vec<String>, Vec<DamagedNeedle>), VolumeError> {
        let sync_guard = self.data_file_sync_lock.lock().unwrap();
        // declared before the scrub, so that its files are closed before the lease ends
        let mut guard = Some(self.data_file_access_control.read_lock());
        let scrub = match self.open_scrub()? {
            Ok(scrub) => scrub,
            Err(msgs) => return Ok((0, msgs, Vec::new())),
        };
        drop(sync_guard);
        // the object of a volume on a remote tier goes with its download
        if !SCRUB_HOLDS_LOCK && !matches!(scrub.source, NeedleStreamSource::Remote(_)) {
            drop(guard.take());
        }
        Ok(scrub.run())
    }

    /// Whether a read of the needle gets the damaged record: it was neither deleted
    /// nor written again since. An error means that this is not known. Mirrors Go's
    /// Volume.ReadsRecordOf.
    pub fn reads_record_of(&self, damaged: &DamagedNeedle) -> Result<bool, VolumeError> {
        let _guard = self.data_file_access_control.read_lock();
        if let Some(e) = self.unavailable_error() {
            return Err(e);
        }
        let io = self.io.read().unwrap();
        let Some(nm) = io.nm.as_ref() else {
            return Ok(false);
        };
        Ok(self.lookup(nm, damaged.id)?.is_some_and(|nv| {
            !nv.size.is_deleted() && nv.offset == damaged.offset && nv.size == damaged.size
        }))
    }

    /// For a caller that holds the sync lock, without which the .dat can have a
    /// record that the index has not yet, and a read lease on the data file. The
    /// inner error is what a scrub reports of an index that it cannot use.
    fn open_scrub(&self) -> Result<Result<VolumeScrub, Vec<String>>, VolumeError> {
        // Matches Go's openScrub: a volume with no data backend can't be
        // scrubbed (and a zero dat_size would flag every needle out of range).
        if !self.has_data_backend() {
            return Err(VolumeError::NotFound);
        }
        let (idx_file, idx_file_size) = match self.open_index_for_scrub() {
            Ok(v) => v,
            Err(msgs) => return Ok(Err(msgs)),
        };
        let io = self.io.read().unwrap();
        Ok(Ok(VolumeScrub {
            volume_id: self.id,
            version: self.version(),
            idx_file,
            idx_file_size,
            source: self.read_source(&io)?,
            dat_size: self
                .current_dat_file_size_io(&io)
                .map_err(VolumeError::Io)?,
        }))
    }

    /// Capture a `.dat` scan from `from_offset` that the caller can run after
    /// dropping its store guard. See `DatScanPlan` for why the offset, the
    /// handle and the end bound must come from the same guard.
    pub(crate) fn dat_scan_plan(&self, from_offset: u64) -> Result<DatScanPlan, VolumeError> {
        if let Some(e) = self.unavailable_error() {
            return Err(e);
        }
        let io = self.io.read().unwrap();
        let end = self.current_dat_file_size_io(&io)?;
        self.dat_scan_plan_in(&io, from_offset, end, 0)
    }

    fn dat_scan_plan_in(
        &self,
        io: &VolumeIo,
        from: u64,
        end: u64,
        since_ns: u64,
    ) -> Result<DatScanPlan, VolumeError> {
        Ok(DatScanPlan {
            source: self.read_source(io)?,
            version: self.version(),
            from,
            end,
            ends_at_record: false,
            since_ns,
            owner: self.data_file_access_control.clone(),
            compaction_revision: self.super_block.read().unwrap().compaction_revision,
        })
    }

    /// Fail unless `plan` was taken from this volume at its current
    /// compaction revision.
    fn check_plan_source(&self, plan: &DatScanPlan) -> Result<(), VolumeError> {
        if let Some(e) = self.unavailable_error() {
            return Err(e);
        }
        if !Arc::ptr_eq(&plan.owner, &self.data_file_access_control)
            || plan.compaction_revision != self.super_block.read().unwrap().compaction_revision
        {
            return Err(VolumeError::Io(io::Error::other(format!(
                "volume {} was compacted or replaced during the scan",
                self.id
            ))));
        }
        Ok(())
    }

    /// Whether the record of `key` at `offset` in `plan` is the one the
    /// needle map points at now.
    pub(crate) fn is_live_in_plan(
        &self,
        plan: &DatScanPlan,
        key: NeedleId,
        offset: u64,
    ) -> Result<bool, VolumeError> {
        self.check_plan_source(plan)?;
        let io = self.io.read().unwrap();
        let nv = self.lookup(self.loaded_nm(&io)?, key)?;
        Ok(nv.is_some_and(|nv| {
            !nv.size.is_deleted() && nv.offset.to_actual_offset() == offset as i64
        }))
    }

    /// A plan for the records appended since `plan` was taken, or `None` when
    /// there are none. `next` is the offset after the last record the pass
    /// visited; a pass that stopped short of its end bound is not continued.
    pub(crate) fn dat_scan_plan_after(
        &self,
        plan: &DatScanPlan,
        next: Option<u64>,
    ) -> Result<Option<DatScanPlan>, VolumeError> {
        self.check_plan_source(plan)?;
        if next.unwrap_or(plan.from) != plan.end || self.current_dat_file_size()? <= plan.end {
            return Ok(None);
        }
        self.dat_scan_plan(plan.end).map(Some)
    }

    /// Insert or update a needle index entry (for low-level blob writes).
    pub fn put_needle_index(
        &self,
        key: NeedleId,
        offset: Offset,
        size: Size,
    ) -> Result<(), VolumeError> {
        let _sync_guard = self.data_file_sync_lock.lock().unwrap();
        let _guard = self.data_file_access_control.write_lock();
        let mut io = self.io.write().unwrap();
        if let Some(ref mut nm) = io.nm {
            nm.retry_use_memory()?;
            nm.put(key, offset, size).map_err(VolumeError::Io)?;
        }
        self.maybe_checkpoint_index(&mut io, false);
        Ok(())
    }

    /// Mark this volume as read-only (no writes or deletes) and persist.
    pub fn set_read_only(&self) -> Result<(), VolumeError> {
        self.set_read_only_persist(false, true)
    }

    /// Mark this volume as read-only, optionally persisting to .vif.
    /// With `can_delete`, deletes still land so expiring data drains the volume.
    pub fn set_read_only_persist(
        &self,
        can_delete: bool,
        persist: bool,
    ) -> Result<(), VolumeError> {
        // The flag flip and the .vif save are one critical section with the idx
        // attach: Go's markVolumeReadonly runs under dataFileAccessLock, so a
        // racing mark-writable cannot interleave a save of half-applied state.
        let _sync_guard = self.data_file_sync_lock.lock().unwrap();
        let _guard = self.data_file_access_control.write_lock();
        self.check_not_being_replaced()?;
        self.set_read_only_persist_held(can_delete, persist)
    }

    /// `set_read_only_persist` for callers already holding the write lease —
    /// mark_io_unavailable reaches this from append paths that hold it.
    fn set_read_only_persist_held(
        &self,
        can_delete: bool,
        persist: bool,
    ) -> Result<(), VolumeError> {
        if self.is_closed() {
            // A detached handle must not write .vif for its replacement.
            return Err(VolumeError::NotFound);
        }
        if can_delete && !persist && self.no_write_flags().0 {
            // a transient canDelete mark (the master's quarantine) must not
            // relax a strict freeze, such as an encode's, that it raced
            return Ok(());
        }
        if can_delete && !self.has_remote_file() {
            // deletes append tombstones to .idx; a read-only boot attached no writer
            // Go's reopenIdxForWrite holds dataFileAccessLock: the idx swap must
            // exclude compaction.
            let mut io = self.io.write().unwrap();
            self.attach_idx_writer_if_missing(&mut io)?;
        }
        let no_write_or_delete = !can_delete;
        let no_write_can_delete = if can_delete {
            true
        } else if !self.has_remote_file() {
            // downgrading a canDelete mark; remote volumes keep their derived flag
            false
        } else {
            self.no_write_flags().1
        };
        let bits = (if no_write_or_delete {
            NO_WRITE_OR_DELETE
        } else {
            0
        }) | (if no_write_can_delete {
            NO_WRITE_CAN_DELETE
        } else {
            0
        });
        self.no_write.store(bits, Ordering::Release);
        if persist {
            self.save_vif()?;
        }
        Ok(())
    }

    /// Attach an append-only .idx writer when missing (read-only boot). Runs
    /// before any flag flips so a failure cannot leave puts silently skipping
    /// the on-disk append.
    fn attach_idx_writer_if_missing(&self, io: &mut VolumeIo) -> Result<(), VolumeError> {
        let needs_idx_writer = io
            .nm
            .as_ref()
            .map(|nm| !nm.has_idx_writer())
            .unwrap_or(false);
        if needs_idx_writer {
            let idx_path = self.file_name(".idx");
            // Positioned writes: an append-mode handle cannot set_len on
            // Windows.
            let write_file = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(false)
                .open(&idx_path)?;
            let idx_size = trim_torn_idx_tail(&write_file, &idx_path)?;
            if let Some(ref mut nm) = io.nm {
                nm.set_idx_file(Box::new(write_file), idx_size);
            }
        }
        Ok(())
    }

    /// Mark this volume as writable (allow writes and deletes).
    ///
    /// If the volume booted with .vif ReadOnly=true, `load_index` built the
    /// needle map without an .idx writer attached, so subsequent puts would
    /// silently skip the on-disk append and only mutate in-memory state —
    /// surviving until the next restart, then vanishing. Re-attach a writer
    /// here so writes persist again.
    ///
    /// With `only_can_delete` a mark that refuses deletes too stays, and the
    /// result is false.
    pub fn set_writable(&self, only_can_delete: bool) -> Result<bool, VolumeError> {
        if let Some(e) = self.unavailable_error() {
            return Err(e);
        }
        let _sync_guard = self.data_file_sync_lock.lock().unwrap();
        let _guard = self.data_file_access_control.write_lock();
        self.check_not_being_replaced()?;
        let (was_no_write_or_delete, was_no_write_can_delete) = self.no_write_flags();
        if only_can_delete && was_no_write_or_delete {
            return Ok(false);
        }
        // A remote-tiered volume keeps the delete-only mode a load derives: its
        // .dat cannot take appends, so "writable" resolves to can-delete rather
        // than advertising writable with no local data file.
        let no_write_can_delete = self.has_remote_file();
        self.no_write.store(
            if no_write_can_delete {
                NO_WRITE_CAN_DELETE
            } else {
                0
            },
            Ordering::Release,
        );

        let mut io = self.io.write().unwrap();

        // Everything below keys off the flags above, so it runs with the volume
        // already marked writable. Any failure has to put them back: a volume
        // advertising writable whose needle map cannot reach .idx acknowledges
        // writes that are gone after a restart.
        if let Err(e) = self.publish_writable(&mut io) {
            let bits = (if was_no_write_or_delete {
                NO_WRITE_OR_DELETE
            } else {
                0
            }) | (if was_no_write_can_delete {
                NO_WRITE_CAN_DELETE
            } else {
                0
            });
            self.no_write.store(bits, Ordering::Release);
            return Err(e);
        }
        self.reset_io_error_state();
        Ok(true)
    }

    /// The steps that must all succeed before a volume can be left marked
    /// writable: swap out the read-only map, attach the .idx writer, persist the
    /// mark. Split out so set_writable has one rollback point rather than three.
    fn publish_writable(&self, io: &mut VolumeIo) -> Result<(), VolumeError> {
        self.reconcile_index_mode(io)?;
        self.attach_idx_writer_if_missing(io)?;
        self.save_vif()
    }

    /// Swap the read-only sorted map for the configured writable one once the
    /// current mode says the volume is no longer read-only. Mirrors Go's
    /// reopenIdxForWrite, and is the reason a volume that stops being read-only
    /// can accept writes at all: SortedFileNeedleMap::put always fails, so
    /// publishing a writable volume without this leaves every write appending to
    /// .dat and then failing to index it. A no-op unless the map is the sorted
    /// one and the flags have already moved.
    fn reconcile_index_mode(&self, io: &mut VolumeIo) -> Result<(), VolumeError> {
        let wants_sorted = self.use_sorted_index();
        let has_sorted = matches!(io.nm, Some(NeedleMap::SortedFile(_)));
        if wants_sorted == has_sorted {
            return Ok(());
        }
        // Both directions matter. Tiering DOWN has to trade the read-only
        // sorted map for a writable one before the volume is published as
        // writable. Tiering UP has to install the sorted map, or a volume
        // tiered while the server runs keeps its whole index in RAM and its
        // .idx descriptor pinned until the next restart — the cost this map
        // exists to avoid.
        //
        // load_index only publishes io.nm once the new map is built, so a
        // failure leaves the previous map in place and the caller can recover.
        self.load_index(io)
    }

    /// The tiered-storage VolumeInfo backing the .vif file. A snapshot clone:
    /// the field lives behind `volume_info`'s RwLock (Go's volumeInfoRWLock).
    pub fn volume_info(&self) -> PbVolumeInfo {
        self.volume_info.read().unwrap().clone()
    }

    /// Whether this volume is backed by a remote file, i.e. whether the .vif
    /// holds a remote reference. Derived rather than mirrored, so it can never
    /// disagree with the reference list it describes.
    pub fn has_remote_file(&self) -> bool {
        !self.volume_info.read().unwrap().files.is_empty()
    }

    /// What the requests of this volume wait in, `None` when its data is remote.
    pub fn disk(&self) -> Option<Arc<DiskQueue>> {
        (!self.has_remote_file()).then(|| DiskQueue::of(&self.dir))
    }

    /// Edit the remote reference list and recompute everything derived from it.
    ///
    /// This is the only way to change `volume_info.files` from outside the
    /// module: the write/delete mode and the needle map follow from whether the
    /// volume is remote, so an edit that skipped the refresh would leave the
    /// volume claiming a mode its .vif contradicts.
    ///
    /// Not transactional: on error `f` has already been applied and the volume
    /// is left pinned read-only, which is the safe end of a half-finished tier
    /// transition. A caller that needs the old list back restores it with a
    /// second call.
    pub fn update_remote_files(
        &self,
        f: impl FnOnce(&mut Vec<PbRemoteFile>),
    ) -> Result<(), VolumeError> {
        let _sync_guard = self.data_file_sync_lock.lock().unwrap();
        let _guard = self.data_file_access_control.write_lock();
        self.update_remote_files_held(f)
    }

    /// `update_remote_files` for callers already holding the write lease —
    /// tier-down spans the reference trim, .vif save and backend swap under
    /// one lease so no write can enter the transition gap.
    pub(crate) fn update_remote_files_held(
        &self,
        f: impl FnOnce(&mut Vec<PbRemoteFile>),
    ) -> Result<(), VolumeError> {
        if self.is_closed() {
            // A detached handle must not rewrite .vif state its remounted
            // replacement owns.
            return Err(VolumeError::NotFound);
        }
        f(&mut self.volume_info.write().unwrap().files);
        let mut io = self.io.write().unwrap();
        self.refresh_remote_write_mode(&mut io, true)
    }

    /// Record an uploaded copy of the .dat and save the .vif. On an error the
    /// old .vif still stands, so the volume info and the write mode go back to
    /// what they were, as in Go's AttachRemoteDatFile. Callers hold the write
    /// lease.
    pub(crate) fn attach_remote_file_held(
        &self,
        remote_file: PbRemoteFile,
    ) -> Result<(), VolumeError> {
        let volume_info = self.volume_info();
        let (was_no_write_or_delete, was_no_write_can_delete) = self.no_write_flags();
        let attached = self
            .update_remote_files_held(|files| files.push(remote_file))
            .and_then(|()| self.save_volume_info());
        if attached.is_err() {
            *self.volume_info.write().unwrap() = volume_info;
            if was_no_write_or_delete {
                self.set_no_write_flag(NO_WRITE_OR_DELETE, true);
            }
            self.set_no_write_flag(NO_WRITE_CAN_DELETE, was_no_write_can_delete);
            if let Err(e) = self.reconcile_index_mode(&mut self.io.write().unwrap()) {
                self.set_no_write_flag(NO_WRITE_OR_DELETE, true);
                warn!(volume_id = self.id.0, error = %e, "volume stays read-only after a failed tier-up");
            }
        }
        attached
    }

    /// Go's MarkTieredDeletable: a live tier-up lifts the upload-time
    /// read-only mark, except on a replicated volume — the shell copies the
    /// uploaded replica's .idx and .vif to the other replicas after the
    /// upload, and a tombstone written before that copy would reach one
    /// replica only — or under an I/O quarantine, which is not the tier
    /// upload's to lift. A refused volume keeps its flags until the next
    /// load, as the Go volume does.
    fn mark_tiered_deletable(&self) -> bool {
        if self
            .super_block
            .read()
            .unwrap()
            .replica_placement
            .has_replication()
        {
            return false;
        }
        if !self.has_remote_file() {
            return false;
        }
        // Go takes noWriteLock around the quarantine check and the flag
        // change; here a compare-exchange gives the same ordering — a
        // heartbeat refusal landing between the check and the swap fails the
        // swap, and the retry sees the quarantine mark the heartbeat set
        // first.
        loop {
            if self.should_quarantine() {
                return false;
            }
            let flags = self.no_write.load(Ordering::Acquire);
            let promoted = (flags & !NO_WRITE_OR_DELETE) | NO_WRITE_CAN_DELETE;
            if self
                .no_write
                .compare_exchange(flags, promoted, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return true;
            }
        }
    }

    /// Recompute the Go-style write/delete mode from the current remote tier
    /// state, and bring the needle map in line with it — a volume that stops
    /// being remote also stops using the read-only sorted index.
    ///
    /// `live` is a tier transition on a running volume: the promotion then
    /// goes through mark_tiered_deletable, Go's MarkTieredDeletable, while a
    /// load promotes every tiered volume unconditionally as Go's load() does.
    ///
    /// If the map cannot be rebuilt the volume is pinned read-only rather than
    /// published as writable with an index that rejects every put; a restart
    /// recovers it.
    fn refresh_remote_write_mode(&self, io: &mut VolumeIo, live: bool) -> Result<(), VolumeError> {
        let has_remote = self.has_remote_file();
        if has_remote {
            // remote-tiered: no writes, deletes allowed
            if !live {
                self.no_write.store(NO_WRITE_CAN_DELETE, Ordering::Release);
            } else if !self.mark_tiered_deletable() && !self.is_no_write_or_delete() {
                // the remote file takes no appends, also when nothing froze
                // the volume before the upload
                self.set_no_write_flag(NO_WRITE_CAN_DELETE, true);
            }
        } else if !self.volume_info.read().unwrap().read_only_can_delete {
            // only clear the remoteness-derived flag, not an operator mark
            self.set_no_write_flag(NO_WRITE_CAN_DELETE, false);
        }
        if let Err(e) = self.reconcile_index_mode(io) {
            self.set_no_write_flag(NO_WRITE_OR_DELETE, true);
            return Err(e);
        }
        Ok(())
    }

    /// Open the local .dat as the data backend, dropping any remote backend, so reads
    /// are served from local disk. Mirrors Go's swapToLocalDatBackend after a
    /// tier-down. Callers hold the write lease: the swap is the last step of a
    /// transition that must not admit a write mid-way.
    pub(crate) fn open_local_dat_backend_held(&self) -> Result<(), VolumeError> {
        let file = open_volume_file(OpenOptions::new().read(true).write(true), self.dat_path())?;
        let mut io = self.io.write().unwrap();
        io.remote_dat_file = None;
        io.dat_reader = Some(Arc::new(DatReader::open(
            &file,
            &self.dat_path(),
            dat_read_mode(),
        )));
        io.dat_file = Some(file);
        Ok(())
    }

    /// Path to .vif file.
    fn vif_path(&self) -> String {
        format!("{}.vif", self.data_file_name())
    }

    /// Load volume info from .vif file.
    /// Supports both the protobuf-JSON format (Go-compatible) and legacy JSON.
    /// Returns true if a .vif file was found and successfully loaded.
    fn load_vif(&self, io: &mut VolumeIo) -> Result<bool, VolumeError> {
        let path = self.vif_path();
        if let Ok(content) = fs::read_to_string(&path) {
            if content.trim().is_empty() {
                return Ok(false);
            }
            // VifVolumeInfo ignores unknown fields, so an old-format file would
            // parse as it too and lose its DestroyTime.
            if serde_json::from_str::<OldVersionVifVolumeInfo>(&content).is_err()
                && let Ok(vif_info) = serde_json::from_str::<VifVolumeInfo>(&content)
            {
                let pb_info = vif_info.to_pb();
                if pb_info.read_only {
                    if pb_info.read_only_can_delete {
                        self.set_no_write_flag(NO_WRITE_CAN_DELETE, true);
                    } else {
                        self.set_no_write_flag(NO_WRITE_OR_DELETE, true);
                    }
                }
                *self.volume_info.write().unwrap() = pb_info;
                self.refresh_remote_write_mode(io, false)?;
                {
                    let mut vi = self.volume_info.write().unwrap();
                    if vi.version == 0 {
                        vi.version = Version::current().0 as u32;
                    }
                    if vi.files.is_empty() && vi.bytes_offset == 0 {
                        vi.bytes_offset = OFFSET_SIZE as u32;
                    }
                    if vi.bytes_offset != 0 && vi.bytes_offset != OFFSET_SIZE as u32 {
                        let found = vi.bytes_offset;
                        return Err(VolumeError::Io(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!(
                                "bytes_offset mismatch in {}: found {}, expected {}",
                                path, found, OFFSET_SIZE
                            ),
                        )));
                    }
                }
                return Ok(true);
            }
            // Fall back to OldVersionVolumeInfo (Go's tryOldVersionVolumeInfo):
            // maps DestroyTime -> expire_at_sec
            if let Ok(old_info) = serde_json::from_str::<OldVersionVifVolumeInfo>(&content) {
                let vif_info = old_info.into_vif();
                let pb_info = vif_info.to_pb();
                if pb_info.read_only {
                    self.set_no_write_flag(NO_WRITE_OR_DELETE, true);
                }
                *self.volume_info.write().unwrap() = pb_info;
                self.refresh_remote_write_mode(io, false)?;
                {
                    let mut vi = self.volume_info.write().unwrap();
                    if vi.version == 0 {
                        vi.version = Version::current().0 as u32;
                    }
                    if vi.files.is_empty() && vi.bytes_offset == 0 {
                        vi.bytes_offset = OFFSET_SIZE as u32;
                    }
                    if vi.bytes_offset != 0 && vi.bytes_offset != OFFSET_SIZE as u32 {
                        let found = vi.bytes_offset;
                        return Err(VolumeError::Io(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!(
                                "bytes_offset mismatch in {}: found {}, expected {}",
                                path, found, OFFSET_SIZE
                            ),
                        )));
                    }
                }
                return Ok(true);
            }
            // Fall back to legacy format
            if let Ok(info) = serde_json::from_str::<VolumeInfo>(&content) {
                if info.read_only {
                    self.set_no_write_flag(NO_WRITE_OR_DELETE, true);
                }
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Save volume info to .vif file in protobuf-JSON format (Go-compatible).
    /// Matches Go's SaveVolumeInfo: checks writability before writing and propagates errors.
    fn save_vif(&self) -> Result<(), VolumeError> {
        let vif_path = self.vif_path();

        // Match Go: if file exists but is not writable, return an error
        let path = std::path::Path::new(&vif_path);
        if path.exists() {
            let metadata = fs::metadata(path)?;
            if metadata.permissions().readonly() {
                return Err(VolumeError::Io(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!("failed to check {} not writable", vif_path),
                )));
            }
        }

        // remoteness-derived no_write_can_delete is not an operator mark; sync
        // volume_info so refresh_remote_write_mode sees a real mark
        let (no_write_or_delete, no_write_can_delete) = self.no_write_flags();
        let marked_can_delete =
            no_write_can_delete && !self.has_remote_file() && !no_write_or_delete;

        // Match Go's SaveVolumeInfo: stamp ExpireAtSec into the live volume_info
        // so read_volume_file_status returns it, not only into the written file.
        let expire_at_sec = self.expire_at_sec();
        let vif = {
            let mut vi = self.volume_info.write().unwrap();
            vi.read_only = no_write_or_delete || marked_can_delete;
            vi.read_only_can_delete = marked_can_delete;
            if expire_at_sec > 0 {
                vi.expire_at_sec = expire_at_sec;
            }
            VifVolumeInfo::from_pb(&vi)
        };

        crate::storage::store::save_vif_volume_info(&vif_path, &vif)
    }

    /// Save full VolumeInfo to .vif file (for tiered storage).
    /// Matches Go's SaveVolumeInfo which computes ExpireAtSec from TTL.
    pub fn save_volume_info(&self) -> Result<(), VolumeError> {
        let (no_write_or_delete, no_write_can_delete) = self.no_write_flags();
        let marked_can_delete =
            no_write_can_delete && !self.has_remote_file() && !no_write_or_delete;

        // Compute ExpireAtSec from TTL (matches Go's SaveVolumeInfo)
        let expire_at_sec = self.expire_at_sec();
        let vif = {
            let mut vi = self.volume_info.write().unwrap();
            vi.read_only = no_write_or_delete || marked_can_delete;
            vi.read_only_can_delete = marked_can_delete;
            if expire_at_sec > 0 {
                vi.expire_at_sec = expire_at_sec;
            }
            VifVolumeInfo::from_pb(&vi)
        };
        crate::storage::store::save_vif_volume_info(&self.vif_path(), &vif)
    }

    /// Get the remote storage backend name and key from this volume .vif.
    pub fn remote_storage_name_key(&self) -> (String, String) {
        let vi = self.volume_info.read().unwrap();
        if vi.files.is_empty() {
            return (String::new(), String::new());
        }
        let rf = &vi.files[0];
        let backend_name = if rf.backend_id.is_empty() {
            rf.backend_type.clone()
        } else {
            format!("{}.{}", rf.backend_type, rf.backend_id)
        };
        (backend_name, rf.key.clone())
    }

    /// Get the dat file path for this volume.
    pub fn dat_path(&self) -> String {
        self.file_name(".dat")
    }

    /// Get the directory this volume is stored in.
    pub fn dir(&self) -> &str {
        &self.dir
    }

    /// Get the directory this volume's index is stored in.
    pub fn dir_idx(&self) -> String {
        self.dir_idx.read().unwrap().clone()
    }

    /// Throttle IO during compaction to avoid saturating disk.
    pub fn maybe_throttle_compaction(&self, bytes_written: u64) {
        let limit = self.compaction_byte_per_second.load(Ordering::Relaxed);
        if limit <= 0 || !self.is_compacting() {
            return;
        }
        // Simple throttle: sleep based on bytes written vs allowed rate
        let sleep_us = (bytes_written as f64 / limit as f64 * 1_000_000.0) as u64;
        if sleep_us > 0 {
            std::thread::sleep(std::time::Duration::from_micros(sleep_us));
        }
    }

    /// Change the replication placement and rewrite the super block.
    pub fn set_replica_placement(&self, rp: ReplicaPlacement) -> Result<(), VolumeError> {
        let _sync_guard = self.data_file_sync_lock.lock().unwrap();
        let _guard = self.data_file_access_control.write_lock();
        let bytes = {
            let mut sb = self.super_block.write().unwrap();
            sb.replica_placement = rp;
            sb.to_bytes()
        };
        let mut io = self.io.write().unwrap();
        let dat_file = io
            .dat_file
            .as_mut()
            .ok_or_else(|| VolumeError::Io(io::Error::other("dat file not open")))?;
        dat_file.seek(SeekFrom::Start(0))?;
        dat_file.write_all(&bytes)?;
        dat_file.sync_all()?;
        Ok(())
    }

    // ---- Binary search for incremental copy ----

    /// Read a single index entry from the .idx file by entry index.
    fn read_index_entry(&self, m: i64) -> Result<(NeedleId, Offset, Size), VolumeError> {
        let idx_path = self.file_name(".idx");
        let idx_file = File::open(&idx_path)?;
        let mut buf = [0u8; NEEDLE_MAP_ENTRY_SIZE];
        let file_offset = m as u64 * NEEDLE_MAP_ENTRY_SIZE as u64;
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt;
            idx_file.read_exact_at(&mut buf, file_offset)?;
        }
        #[cfg(not(unix))]
        {
            let mut f = idx_file;
            f.seek(SeekFrom::Start(file_offset))?;
            std::io::Read::read_exact(&mut f, &mut buf)?;
        }
        Ok(idx_entry_from_bytes(&buf))
    }

    /// Read a single index entry's offset from the .idx file by entry index.
    fn read_offset_from_index(&self, m: i64) -> Result<Offset, VolumeError> {
        let (_key, offset, _size) = self.read_index_entry(m)?;
        Ok(offset)
    }

    /// Read the append time of the record at the given offset in the .dat file,
    /// tombstones included, without its data. Matches Go's readAppendAtNs.
    fn read_append_at_ns(&self, io: &VolumeIo, offset: Offset) -> Result<u64, VolumeError> {
        let actual_offset = offset.to_actual_offset() as u64;
        let mut header = [0u8; NEEDLE_HEADER_SIZE];
        self.read_exact_at_backend(io, &mut header, actual_offset)?;
        let (_cookie, _id, size) = Needle::parse_header(&header);
        read_trailer_append_at_ns(actual_offset, size, self.version(), |buf, at| {
            self.read_exact_at_backend(io, buf, at)
        })
    }

    /// Search right from position m to find the first non-deleted entry.
    fn read_right_ns(
        &self,
        io: &VolumeIo,
        m: i64,
        max: i64,
    ) -> Result<(i64, Offset, u64), VolumeError> {
        let mut index = m;
        loop {
            index += 1;
            if index >= max {
                return Ok((index, Offset::default(), 0));
            }
            let offset = self.read_offset_from_index(index)?;
            if !offset.is_zero() {
                let ts = self.read_append_at_ns(io, offset)?;
                return Ok((index, offset, ts));
            }
        }
    }

    /// Search left from position m to find the first non-deleted entry.
    fn read_left_ns(&self, io: &VolumeIo, m: i64) -> Result<(i64, Offset, u64), VolumeError> {
        let mut index = m;
        loop {
            index -= 1;
            if index < 0 {
                return Ok((index, Offset::default(), 0));
            }
            let offset = self.read_offset_from_index(index)?;
            if !offset.is_zero() {
                let ts = self.read_append_at_ns(io, offset)?;
                return Ok((index, offset, ts));
            }
        }
    }

    /// Returns the records a tail has not sent, or None when there are none, and
    /// moves position to the end of the index. Rows added after position are new
    /// whatever their append time, which is not always in order. A tail without
    /// a position, or whose rows a vacuum has rewritten, starts again from the
    /// records after since_ns. Fails with WouldBlock while a vacuum swaps the
    /// files.
    /// Matches Go's SearchTail in volume_backup.go.
    pub(crate) fn search_tail(
        &self,
        since_ns: u64,
        position: &mut TailPosition,
    ) -> Result<Option<TailSearch>, VolumeError> {
        if let Some(e) = self.unavailable_error() {
            return Err(e);
        }
        let io = self.io.read().unwrap();
        let Some(nm) = io.nm.as_ref() else {
            // The guard on io keeps a vacuum that cleared nm from finishing.
            return Err(if self.is_compacting() {
                io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "a vacuum is swapping the volume files",
                )
                .into()
            } else {
                VolumeError::NotInitialized
            });
        };
        let end = TailPosition {
            rows: nm.index_file_size() / NEEDLE_MAP_ENTRY_SIZE as u64,
            revision: self.super_block.read().unwrap().compaction_revision,
            owner: Some(self.instance()),
        };
        let same_rows = position.owner.as_ref().is_some_and(|o| self.is_instance(o))
            && position.revision == end.revision
            && position.rows <= end.rows;
        let sent = if same_rows { position.rows } else { 0 };
        if sent == end.rows {
            *position = end;
            return Ok(None);
        }
        let mut skip_to_ns = 0;
        let mut from = None;
        if sent == 0 && since_ns > 0 {
            // A vacuum writes records in key order, so a binary search by append
            // time can miss some. A tiered volume takes no writes, and checking
            // each of its records would be a remote read.
            if end.revision > 0 && !self.has_remote_file() {
                skip_to_ns = since_ns;
            } else {
                let (offset, is_last) = self.binary_search_by_append_at_ns_in(&io, since_ns)?;
                if is_last {
                    *position = end;
                    return Ok(None);
                }
                from = Some(offset.to_actual_offset() as u64);
            }
        }
        let search = TailSearch {
            plan: self.dat_scan_plan_in(&io, 0, 0, skip_to_ns)?,
            idx_file: File::open(self.file_name(".idx"))?,
            rows: sent..end.rows,
            from,
        };
        *position = end;
        Ok(Some(search))
    }

    /// Binary search through the .idx file to find the first needle
    /// with append_at_ns > since_ns. Returns (offset, is_last).
    /// Matches Go's BinarySearchByAppendAtNs in volume_backup.go.
    pub fn binary_search_by_append_at_ns(
        &self,
        since_ns: u64,
    ) -> Result<(Offset, bool), VolumeError> {
        self.binary_search_by_append_at_ns_in(&self.io.read().unwrap(), since_ns)
    }

    fn binary_search_by_append_at_ns_in(
        &self,
        io: &VolumeIo,
        since_ns: u64,
    ) -> Result<(Offset, bool), VolumeError> {
        let file_size = io.nm.as_ref().map_or(0, |nm| nm.index_file_size()) as i64;
        if file_size % NEEDLE_MAP_ENTRY_SIZE as i64 != 0 {
            return Err(VolumeError::Io(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unexpected idx file size: {}", file_size),
            )));
        }

        let entry_count = file_size / NEEDLE_MAP_ENTRY_SIZE as i64;
        let mut l: i64 = 0;
        let mut h: i64 = entry_count;

        while l < h {
            let m = (l + h) / 2;

            if m == entry_count {
                return Ok((Offset::default(), true));
            }

            let offset = self.read_offset_from_index(m)?;

            if offset.is_zero() {
                let (left_index, _left_offset, left_ns) = self.read_left_ns(io, m)?;
                let (right_index, right_offset, right_ns) =
                    self.read_right_ns(io, m, entry_count)?;

                if right_ns <= since_ns {
                    l = right_index;
                    if l == entry_count {
                        return Ok((Offset::default(), true));
                    } else {
                        continue;
                    }
                }
                if since_ns < left_ns {
                    h = left_index + 1;
                    continue;
                }
                return Ok((right_offset, false));
            }

            let m_ns = self.read_append_at_ns(io, offset)?;

            if m_ns <= since_ns {
                l = m + 1;
            } else {
                h = m;
            }
        }

        if l == entry_count {
            return Ok((Offset::default(), true));
        }

        let offset = self.read_offset_from_index(l)?;
        Ok((offset, false))
    }

    /// FNV-1a 64 over the (key, size) of the first entry_count index entries.
    /// The offset field is skipped because the same record sits at different
    /// offsets on different replicas. Mirrors hashIndexEntries in
    /// weed/storage/volume_backup.go.
    fn hash_index_entries(&self, entry_count: u64) -> Result<u64, VolumeError> {
        const FNV_OFFSET: u64 = 0xcbf29ce484222325;
        const FNV_PRIME: u64 = 0x100000001b3;

        let idx_path = self.file_name(".idx");
        let mut idx_file = File::open(&idx_path)?;
        let mut h: u64 = FNV_OFFSET;
        let mut buf = vec![0u8; 1 << 20];
        let mut remaining = entry_count * NEEDLE_MAP_ENTRY_SIZE as u64;
        while remaining > 0 {
            let mut want = remaining.min(buf.len() as u64) as usize;
            want -= want % NEEDLE_MAP_ENTRY_SIZE;
            std::io::Read::read_exact(&mut idx_file, &mut buf[..want])?;
            for i in (0..want).step_by(NEEDLE_MAP_ENTRY_SIZE) {
                for &b in &buf[i..i + NEEDLE_ID_SIZE] {
                    h = (h ^ b as u64).wrapping_mul(FNV_PRIME);
                }
                for &b in &buf[i + NEEDLE_ID_SIZE + OFFSET_SIZE..i + NEEDLE_MAP_ENTRY_SIZE] {
                    h = (h ^ b as u64).wrapping_mul(FNV_PRIME);
                }
            }
            remaining -= want as u64;
        }
        Ok(h)
    }

    /// Resume an incremental copy by index position instead of by append_at_ns,
    /// whose stamps differ across replicas for the same needle. The replica's
    /// entry at position entry_count-1 must match the backup's last entry in
    /// key and size — and cookie, unless it is an index-only tombstone
    /// (a remote-tier delete), which has no .dat record to read a cookie
    /// from — and its first entry_count entries must hash the same — a
    /// boundary match alone is not proof, since replicated writes can land
    /// in a different order on this replica. The copy then continues from the
    /// replica's next entry with a .dat record; index-only rows ride the
    /// index stream, so nothing is skipped or appended twice. index_bound
    /// caps the scan to the index size the caller captured, so rows appended
    /// after that point stay out of this copy.
    /// Mirrors Go's ResumeByLastEntry in weed/storage/volume_backup.go.
    /// Returns (offset, up_to_date).
    pub fn resume_by_last_entry(
        &self,
        entry_count: u64,
        key: NeedleId,
        cookie: Cookie,
        size: Size,
        entries_hash: u64,
        index_bound: u64,
    ) -> Result<(Offset, bool), VolumeError> {
        let io = self.io.read().unwrap();
        let file_size = io.nm.as_ref().map_or(0, |nm| nm.index_file_size()) as i64;
        if file_size % NEEDLE_MAP_ENTRY_SIZE as i64 != 0 {
            return Err(VolumeError::Io(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unexpected idx file size: {}", file_size),
            )));
        }
        let server_count = (file_size / NEEDLE_MAP_ENTRY_SIZE as i64) as u64;
        if server_count < entry_count {
            return Err(VolumeError::IncrementalCopyDiverged);
        }

        let (last_key, last_offset, last_size) =
            self.read_index_entry(entry_count as i64 - 1)?;
        if last_key != key || last_size != size {
            return Err(VolumeError::IncrementalCopyDiverged);
        }
        if !last_offset.is_zero() {
            let mut header_buf = [0u8; NEEDLE_HEADER_SIZE];
            self.read_exact_at_backend(&io, &mut header_buf, last_offset.to_actual_offset() as u64)?;
            let (last_cookie, _id, _s) = Needle::parse_header(&header_buf);
            if last_cookie != cookie {
                return Err(VolumeError::IncrementalCopyDiverged);
            }
        }

        if self.hash_index_entries(entry_count)? != entries_hash {
            return Err(VolumeError::IncrementalCopyDiverged);
        }

        if server_count == entry_count {
            return Ok((Offset::default(), true));
        }
        let scan_end = std::cmp::min(
            server_count as i64,
            (index_bound / NEEDLE_MAP_ENTRY_SIZE as u64) as i64,
        );
        for i in entry_count as i64..scan_end {
            let (_k, offset, _s) = self.read_index_entry(i)?;
            if !offset.is_zero() {
                return Ok((offset, false));
            }
        }
        Ok((Offset::default(), false))
    }

    /// Write a raw needle blob at a specific offset in the .dat file.
    pub fn write_needle_blob(&self, offset: i64, needle_blob: &[u8]) -> Result<(), VolumeError> {
        let _sync_guard = self.data_file_sync_lock.lock().unwrap();
        let _guard = self.data_file_access_control.write_lock();
        if self.is_read_only() {
            return Err(VolumeError::ReadOnly(self.id));
        }
        let mut io = self.io.write().unwrap();
        self.write_needle_blob_io(&mut io, offset, needle_blob)
    }

    fn write_needle_blob_io(
        &self,
        io: &mut VolumeIo,
        offset: i64,
        needle_blob: &[u8],
    ) -> Result<(), VolumeError> {
        let dat_file = io
            .dat_file
            .as_mut()
            .ok_or_else(|| VolumeError::Io(io::Error::other("dat file not open")))?;
        dat_file.seek(SeekFrom::Start(offset as u64))?;
        dat_file.write_all(needle_blob)?;
        Ok(())
    }

    /// Write a needle blob and update the needle map index.
    /// Matches Go's Volume.WriteNeedleBlob which appends to dat and calls nm.Put.
    pub fn write_needle_blob_and_index(
        &self,
        needle_id: NeedleId,
        needle_blob: &[u8],
        size: Size,
    ) -> Result<(), VolumeError> {
        self.append_needle_blob(needle_id, needle_blob, size, false)
    }

    /// Write the record that another replica has of a needle, if the one of this volume
    /// is damaged. It leaves a needle alone that was deleted or written again
    /// meanwhile, and one of which the replica may have another version. Mirrors Go's
    /// Volume.RepairNeedle.
    pub fn repair_needle(
        &self,
        needle_id: NeedleId,
        needle_blob: &[u8],
        size: Size,
    ) -> Result<(), VolumeError> {
        self.append_needle_blob(needle_id, needle_blob, size, true)
    }

    /// For a caller that holds the locks of a write.
    fn check_repair(
        &self,
        io: &VolumeIo,
        needle_id: NeedleId,
        needle_blob: &[u8],
        size: Size,
        found: Option<NeedleValue>,
    ) -> Result<(), VolumeError> {
        let refused = |why: &str| Err(VolumeError::NotRepaired(why.to_string()));
        let nv = match found {
            Some(nv) if !nv.size.is_deleted() => nv,
            _ => return refused("it was deleted"),
        };
        if nv.size != size {
            return refused("it was written again");
        }
        let (offset, version) = (nv.offset.to_actual_offset(), self.version());
        let (mut intact, mut damaged) = (Needle::default(), Needle::default());
        if let Err(e) = intact.read_bytes(needle_blob, offset, size, version) {
            return refused(&format!("the other record is damaged, too: {e}"));
        }
        // The time of the write counts for the TTL, so the needle would come back.
        if needle_expired(&intact) {
            return refused("its TTL has passed");
        }
        let record = match self.read_needle_blob_unlocked(io, offset, size) {
            Err(VolumeError::Io(e)) if e.kind() == io::ErrorKind::UnexpectedEof => {
                return refused(
                    "the volume ends before its record, so nothing tells which version it was",
                );
            }
            Err(VolumeError::Io(e)) if is_storage_io_error(&e) => {
                return refused(&format!(
                    "its record cannot be read, so nothing tells which version it was: {e}"
                ));
            }
            record => record?,
        };
        let read = damaged.read_bytes(&record, offset, size, version);
        if read.is_ok() && damaged.id == needle_id {
            return refused("it is not damaged");
        }
        // It is the same needle if the cookie is, and the data or the checksum of it.
        let at = NEEDLE_HEADER_SIZE + size.0 as usize;
        let checksum = record[at..at + NEEDLE_CHECKSUM_SIZE].try_into().unwrap();
        let checksum = u32::from_be_bytes(checksum);
        let same = checksum == intact.checksum.0
            || checksum == intact.checksum.legacy_value()
            || damaged.data == intact.data;
        if damaged.cookie != intact.cookie || !same {
            return refused("the other record may be another version of it");
        }
        Ok(())
    }

    fn append_needle_blob(
        &self,
        needle_id: NeedleId,
        needle_blob: &[u8],
        size: Size,
        repair: bool,
    ) -> Result<(), VolumeError> {
        let _sync_guard = self.data_file_sync_lock.lock().unwrap();
        let _writing = self.begin_writing();
        let _guard = self.data_file_access_control.write_lock();
        // nm.put on a read-only volume fails only after the blob is appended to .dat.
        if self.is_read_only() {
            return Err(VolumeError::ReadOnly(self.id));
        }
        let mut io = self.io.write().unwrap();
        // Storage guard: negativity-only (Go parity). See parse_needle_at.
        if size.0 < 0 {
            return Err(VolumeError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("invalid needle size {}", size.0),
            )));
        }

        // size indexes the needle and places the v3 append timestamp, so a caller using
        // the payload-only DataSize corrupts both, silently until the needle is read back.
        if needle_blob.len() < NEEDLE_HEADER_SIZE {
            return Err(VolumeError::Io(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "needle {} blob of {} bytes is shorter than a needle header",
                    needle_id.0,
                    needle_blob.len()
                ),
            )));
        }
        let (_, header_id, header_size) = Needle::parse_header(needle_blob);
        if header_size != size {
            return Err(VolumeError::Io(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "needle {} size {} does not match its blob header size {}",
                    needle_id.0, size.0, header_size.0
                ),
            )));
        }
        if header_id != needle_id {
            return Err(VolumeError::Io(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "needle {} blob header holds needle {}",
                    needle_id.0, header_id.0
                ),
            )));
        }
        // The blob is appended as is: its length must be the record this size takes in this volume's version.
        let actual_size = get_actual_size(size, self.version());
        if needle_blob.len() as i64 != actual_size {
            return Err(VolumeError::Io(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "needle {} blob of {} bytes does not match the {} bytes size {} takes in a version {} volume",
                    needle_id.0,
                    needle_blob.len(),
                    actual_size,
                    size.0,
                    self.version().0
                ),
            )));
        }

        // Dedup check: if the same needle already exists with matching content, skip the write.
        // Matches Go's WriteNeedleBlob which reads existing needle and compares cookie+checksum+data.
        if let Some(nm) = &mut io.nm {
            nm.retry_use_memory()?;
        }
        let found = self.lookup(self.loaded_nm(&io)?, needle_id)?;
        if repair {
            self.check_repair(&io, needle_id, needle_blob, size, found)?;
        } else if let Some(nv) = found
            && nv.size == size
        {
            let version = self.version();
            // Read existing needle from disk
            let mut old_needle = Needle::default();
            let mut ro = ReadOption::default();
            if self
                .read_needle_data_at_unlocked(
                    &io,
                    &mut old_needle,
                    nv.offset.to_actual_offset(),
                    nv.size,
                    &mut ro,
                )
                .is_ok()
            {
                // Parse the incoming blob into a needle
                let mut new_needle = Needle::default();
                if new_needle
                    .read_bytes(needle_blob, nv.offset.to_actual_offset(), size, version)
                    .is_ok()
                    && !old_needle.has_ttl()
                    && !new_needle.has_ttl()
                    && old_needle.id == new_needle.id
                    && old_needle.cookie == new_needle.cookie
                    && old_needle.checksum == new_needle.checksum
                    && old_needle.data == new_needle.data
                {
                    return Ok(());
                }
            }
        }

        // Check volume size limit
        let content_size = io.nm.as_ref().map_or(0, |nm| nm.content_size());
        if MAX_POSSIBLE_VOLUME_SIZE < content_size + needle_blob.len() as u64 {
            return Err(VolumeError::Io(io::Error::other(format!(
                "volume size limit {} exceeded! current size is {}",
                MAX_POSSIBLE_VOLUME_SIZE, content_size
            ))));
        }

        // Compute monotonic appendAtNs (matches Go: needle.GetAppendAtNs(v.lastAppendAtNs))
        let append_at_ns = get_append_at_ns(io.last_append_at_ns);

        // Patch appendAtNs timestamp into V3 blobs (matches Go WriteNeedleBlob L64-77)
        let mut blob_buf;
        let blob_to_write = if self.version() == VERSION_3 {
            let ts_offset = NEEDLE_HEADER_SIZE + size.0 as usize + NEEDLE_CHECKSUM_SIZE;
            if ts_offset + TIMESTAMP_SIZE > needle_blob.len() {
                return Err(VolumeError::Io(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "needle blob buffer too small: need {} bytes, have {}",
                        ts_offset + TIMESTAMP_SIZE,
                        needle_blob.len()
                    ),
                )));
            }
            blob_buf = needle_blob.to_vec();
            blob_buf[ts_offset..ts_offset + TIMESTAMP_SIZE]
                .copy_from_slice(&append_at_ns.to_be_bytes());
            &blob_buf[..]
        } else {
            needle_blob
        };

        // Append blob at end of dat file
        let dat_size = self.current_dat_file_size_io(&io)? as i64;
        let written = self.write_needle_blob_io(&mut io, dat_size, blob_to_write);
        #[cfg(test)]
        let written = match io.fail_append_for_test.get(&needle_id) {
            Some(_) => Err(VolumeError::Io(media_error_for_test())),
            None => written,
        };
        if let Err(e) = written {
            self.undo_unsynced_append(&io, dat_size as u64);
            if let VolumeError::Io(ioe) = &e {
                self.check_read_write_error(Some(ioe));
            }
            return Err(e);
        }
        let landed_at = self.io_errors.mark();

        // Update lastAppendAtNs (matches Go L352: v.lastAppendAtNs = appendAtNs)
        let before = io.last_append_at_ns;
        io.last_append_at_ns = append_at_ns;

        // Update needle map index
        let offset = Offset::from_actual_offset(dat_size);
        if let Some(ref mut nm) = io.nm
            && let Err(e) = nm.put(needle_id, offset, size)
        {
            self.check_read_only_disk(&e);
            self.take_back(&mut io, dat_size as u64, Some(before), &e);
            return Err(VolumeError::Io(e));
        }
        io.note_write(needle_id, append_at_ns);
        self.advance_last_modified(append_at_ns);
        if self.maybe_checkpoint_index(&mut io, false) {
            self.io_errors.record_success_at(landed_at);
        }

        Ok(())
    }

    pub fn needs_replication(&self) -> bool {
        self.super_block
            .read()
            .unwrap()
            .replica_placement
            .get_copy_count()
            > 1
    }

    /// Garbage ratio: deleted_size / content_size (matching Go's garbageLevel).
    /// content_size is the additive-only FileByteCounter.
    ///
    /// When DeletedCount > 0 but DeletedSize == 0 (e.g. .sdx converted back to
    /// normal .idx where deleted entry sizes are missing), falls back to
    /// computing deleted bytes as (datFileSize - contentSize - SuperBlockSize)
    /// and uses datFileSize as the denominator.
    pub fn garbage_level(&self) -> f64 {
        let content = self.content_size();
        if content == 0 {
            return 0.0;
        }
        let mut deleted = self.deleted_size();
        let mut file_size = content;

        if self.deleted_count() > 0 && deleted == 0 {
            // This happens for .sdx converted back to normal .idx
            // where deleted entry size is missing
            let dat_file_size = self.dat_file_size().unwrap_or(0);
            deleted = dat_file_size
                .saturating_sub(content)
                .saturating_sub(SUPER_BLOCK_SIZE as u64);
            file_size = dat_file_size;
        }

        if file_size == 0 {
            return 0.0;
        }
        deleted as f64 / file_size as f64
    }

    pub fn dat_file_size(&self) -> io::Result<u64> {
        self.current_dat_file_size()
    }

    /// Size of the .idx file in bytes, from the needle map's append offset.
    /// Mirrors Go's Volume.IndexFileSize.
    pub fn index_file_size(&self) -> u64 {
        self.io
            .read()
            .unwrap()
            .nm
            .as_ref()
            .map_or(0, |nm| nm.index_file_size())
    }

    /// The .dat and .idx sizes read while excluding writes, so a row inside
    /// the index bound always has its record inside the data bound.
    /// Mirrors Go's Volume.FileStat.
    pub(crate) fn file_stat(&self) -> io::Result<(u64, u64)> {
        let _guard = self.data_file_access_control.read_lock();
        let io = self.io.read().unwrap();
        let dat_size = self.current_dat_file_size_io(&io)?;
        let idx_size = io.nm.as_ref().map_or(0, |nm| nm.index_file_size());
        Ok((dat_size, idx_size))
    }

    /// .dat end of the last record the index rows before `index_size`
    /// cover, or the superblock size when no row inside the bound names a
    /// record. Rows are not always in .dat order — rebuilds can write the
    /// .idx sorted by key — so the bound comes from the maximum offset:
    /// records do not overlap, so the highest offset names the highest end.
    /// Records appended after the bound — including staged writes whose rows
    /// are not published yet — lie past it, so a copy must not stream them.
    /// Mirrors Go's DatSizeCoveredByIndex in weed/storage/volume_backup.go.
    pub(crate) fn dat_size_covered_by_index(&self, index_size: u64) -> Result<u64, VolumeError> {
        let rows = index_size / NEEDLE_MAP_ENTRY_SIZE as u64;
        let idx_file = File::open(self.file_name(".idx"))?;
        let range = dat_range_of_index_rows(idx_file, 0..rows, self.version(), |buf, at| {
            self.read_exact_at_backend(&self.io.read().unwrap(), buf, at)
        })?;
        Ok(range.map_or(self.super_block().block_size() as u64, |(_, end)| end))
    }

    /// Disk space held by the local .dat file, or 0 when it is unknown. It
    /// exceeds the file size when the file was preallocated with
    /// `FALLOC_FL_KEEP_SIZE`.
    pub fn dat_allocated_size(&self) -> u64 {
        Self::dat_allocated_size_io(&self.io.read().unwrap())
    }

    fn dat_allocated_size_io(io: &VolumeIo) -> u64 {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            io.dat_file
                .as_ref()
                .and_then(|f| f.metadata().ok())
                .map_or(0, |m| m.blocks() * 512)
        }
        #[cfg(not(unix))]
        {
            let _ = io;
            0
        }
    }

    /// Get the modification time of the .dat file as Unix seconds.
    pub fn dat_file_mod_time(&self) -> u64 {
        Self::dat_file_mod_time_io(&self.io.read().unwrap())
    }

    /// Drops the status last read, and refuses any read of the volume made
    /// before, so status reads report the volume as read after this call.
    /// Mirrors Go's forgetStatus.
    pub(crate) fn forget_status(&self) {
        let mut state = self.status_state.lock().unwrap();
        state.known = None;
        state.known_at = Some(Instant::now());
    }

    /// Whether a write holds the volume, which status reads do not wait for.
    /// Such a write renews a TTL volume's modified time only once it is done,
    /// so the volume is not taken for expired meanwhile. A durable write
    /// releases `io` for its fsync but keeps the sync lock. Mirrors Go's
    /// beingWritten.
    pub(crate) fn being_written(&self) -> bool {
        let _sync_guard = match self.data_file_sync_lock.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::WouldBlock) => return true,
            Err(TryLockError::Poisoned(e)) => panic!("{e}"),
        };
        match self.io.try_read() {
            Ok(_) => false,
            Err(TryLockError::WouldBlock) => true,
            Err(TryLockError::Poisoned(e)) => panic!("{e}"),
        }
    }

    /// What the heartbeat reports about the volume's files, or None while a
    /// write holds a volume not read yet for over `FIRST_STATUS_WAIT`. Mirrors
    /// Go's collectStatus.
    pub fn collect_status(self: &Arc<Self>) -> Option<VolumeStatus> {
        self.status_snapshot().map(|snapshot| snapshot.status)
    }

    /// The largest needle id the last status read found, also when that status
    /// was dropped since.
    pub(crate) fn max_file_key_read(&self) -> NeedleId {
        self.status_state.lock().unwrap().max_file_key_read
    }

    /// The .dat and .idx bytes `DiskLocation::unused_space` counts against
    /// the volume, a preallocated .dat in full. While a commit holds the
    /// volume it is the footprint the commit started from. Mirrors Go's
    /// diskFootprint.
    pub fn disk_footprint(self: &Arc<Self>) -> Option<u64> {
        self.status_snapshot()
            .map(|snapshot| snapshot.disk_footprint)
    }

    /// The size of the .dat for a caller that must not wait for a write: while one
    /// holds the volume, the size that the last status read has seen, and `None`
    /// before the first.
    pub fn dat_file_size_if_known(&self) -> Option<u64> {
        // another status read can wait for the write with this lock
        let state = self.status_state.try_lock().ok();
        if let Some(pinned) = state.as_ref().and_then(|state| state.commit) {
            return Some(pinned.status.dat_file_size);
        }
        match self.io.try_read() {
            Ok(io) => Some(self.current_dat_file_size_io(&io).unwrap_or(0)),
            Err(TryLockError::WouldBlock) => Some(state?.known?.status.dat_file_size),
            Err(TryLockError::Poisoned(e)) => panic!("{e}"),
        }
    }

    /// What status reads report about the volume, without waiting for a write
    /// in progress. A write holds `io` for its whole append, and under memory
    /// pressure one append can take seconds. The heartbeat reads every
    /// writable volume in turn, twice per pulse (`maybe_adjust_volume_max`,
    /// then the heartbeat itself), so waiting on each write added up past the
    /// master's timeout, and the master dropped the server with all its
    /// volumes. While a write holds the volume, the last status read from it
    /// is reported, and a read in the background replaces it once the write
    /// is done. Only a volume not read yet, for `FIRST_STATUS_WAIT` at most,
    /// or one closed, is waited for. Mirrors Go's snapshot.
    fn status_snapshot(self: &Arc<Self>) -> Option<StatusSnapshot> {
        match self.read_status() {
            StatusRead::Live(snapshot) => Some(snapshot),
            StatusRead::Earlier(snapshot) => {
                self.refresh_status_snapshot();
                Some(snapshot)
            }
            StatusRead::Held(deadline) => {
                self.refresh_status_snapshot();
                self.await_status_snapshot(deadline)
            }
        }
    }

    /// Reads the status of a volume no write holds, and has that of any other
    /// read once the write is done, so that a volume that hangs is the only
    /// one a first report waits for.
    pub(crate) fn prepare_status(self: &Arc<Self>) {
        if !matches!(self.read_status(), StatusRead::Live(_)) {
            self.refresh_status_snapshot();
        }
    }

    /// Waits for the read that `refresh_status_snapshot` started. Mirrors Go's
    /// awaitSnapshot.
    fn await_status_snapshot(&self, deadline: Instant) -> Option<StatusSnapshot> {
        loop {
            let reading = self.refreshing_status.load(Ordering::SeqCst);
            let known = self.status_state.lock().unwrap().known;
            if known.is_some() || !reading || Instant::now() >= deadline {
                return known;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn read_status(&self) -> StatusRead {
        let mut state = self.status_state.lock().unwrap();
        if let Some(pinned) = state.commit {
            return StatusRead::Live(pinned);
        }
        let io = match self.io.try_read() {
            Ok(io) => io,
            Err(TryLockError::WouldBlock) => {
                if !self.is_closed() {
                    if let Some(known) = state.known {
                        return StatusRead::Earlier(known);
                    }
                    let since = *state.known_at.get_or_insert_with(Instant::now);
                    return StatusRead::Held(since + FIRST_STATUS_WAIT);
                }
                self.io.read().unwrap()
            }
            Err(TryLockError::Poisoned(e)) => panic!("{e}"),
        };
        drop(state);
        StatusRead::Live(self.read_status_snapshot(io))
    }

    /// Reads the volume once the write holding it is done, so the next status
    /// read reports it as of then. One such read per volume waits for `io` at
    /// a time. A write may queue behind that read once it holds `io`, so a
    /// status read asking during that write is not covered by it: the read
    /// goes again for any asked after it set out. Mirrors Go's
    /// refreshSnapshot.
    fn refresh_status_snapshot(self: &Arc<Self>) {
        // SeqCst on both counters: an ask that finds the read under way must
        // be seen by that read's last check, or it is lost.
        self.refresh_asked.fetch_add(1, Ordering::SeqCst);
        if self.refreshing_status.swap(true, Ordering::SeqCst) {
            return;
        }
        let volume = self.clone();
        // A plain thread, not spawn_blocking: it waits out a write that may
        // take seconds, and runtime shutdown waits for blocking tasks.
        let spawned = std::thread::Builder::new()
            .name("volume-status".into())
            .spawn(move || {
                loop {
                    let asked = volume.refresh_asked.load(Ordering::SeqCst);
                    let Ok(io) = volume.io.read() else {
                        volume.refreshing_status.store(false, Ordering::SeqCst);
                        return;
                    };
                    volume.read_status_snapshot(io);
                    if volume.refresh_asked.load(Ordering::SeqCst) != asked {
                        continue;
                    }
                    volume.refreshing_status.store(false, Ordering::SeqCst);
                    // One asked between the check and the store found this
                    // read under way.
                    if volume.refresh_asked.load(Ordering::SeqCst) == asked
                        || volume.refreshing_status.swap(true, Ordering::SeqCst)
                    {
                        return;
                    }
                }
            });
        if spawned.is_err() {
            self.refreshing_status.store(false, Ordering::SeqCst);
        }
    }

    /// Reads the live volume under the `io` guard the caller took, releases
    /// it, and keeps the result for status reads unless a later read was kept
    /// already. A volume with no index or data file is read but not kept, so
    /// it is never reported from an earlier read.
    fn read_status_snapshot(&self, io: RwLockReadGuard<'_, VolumeIo>) -> StatusSnapshot {
        let read_at = Instant::now();
        #[cfg(test)]
        status_read_hook::fire(self.id);
        let nm = io.nm.as_ref();
        let dat_file_size = self.current_dat_file_size_io(&io).unwrap_or(0);
        let snapshot = StatusSnapshot {
            status: VolumeStatus {
                max_file_key: nm.map_or(NeedleId(0), |nm| nm.max_file_key()),
                dat_file_size,
                dat_file_mod_time: Self::dat_file_mod_time_io(&io),
                content_size: nm.map_or(0, |nm| nm.content_size()),
                file_count: nm.map_or(0, |nm| nm.file_count()),
                deleted_count: nm.map_or(0, |nm| nm.deleted_count()),
                deleted_size: nm.map_or(0, |nm| nm.deleted_size()),
                compaction_revision: self.super_block.read().unwrap().compaction_revision,
            },
            disk_footprint: dat_file_size.max(Self::dat_allocated_size_io(&io))
                + nm.map_or(0, |nm| nm.index_file_size()),
        };
        let live = nm.is_some() && self.has_data_backend_io(&io);
        drop(io);

        let mut state = self.status_state.lock().unwrap();
        if state.known_at.is_none_or(|known_at| known_at <= read_at) {
            state.known_at = Some(read_at);
            state.known = live.then_some(snapshot);
            if live {
                state.max_file_key_read = snapshot.status.max_file_key;
            }
        }
        snapshot
    }

    /// Pins what `collect_status` reports to the status a compaction commit
    /// starts from, until the returned guard drops. The commit closes the
    /// files and reloads the compacted ones under the `io` write lock, which
    /// on a large volume outlasts the master's heartbeat timeout, and the
    /// heartbeat reads every volume of the server in turn. Mirrors Go's
    /// holdStatusForCommit.
    fn hold_status_for_commit(&self) -> CommitStatusHold<'_> {
        // The commit holds the volume's sync lock and write lease, so no
        // write holds `io` and this reads the live volume.
        let snapshot = match self.read_status() {
            StatusRead::Live(snapshot) | StatusRead::Earlier(snapshot) => snapshot,
            StatusRead::Held(_) => self.read_status_snapshot(self.io.read().unwrap()),
        };
        self.status_state.lock().unwrap().commit = Some(snapshot);
        CommitStatusHold(&self.status_state)
    }

    fn dat_file_mod_time_io(io: &VolumeIo) -> u64 {
        if let Some(dat_file) = io.dat_file.as_ref() {
            dat_file
                .metadata()
                .ok()
                .and_then(|m| m.modified().ok())
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map(|d| d.as_secs())
                .unwrap_or(0)
        } else {
            io.remote_dat_file
                .as_ref()
                .map(|remote_dat_file| remote_dat_file.modified_time)
                .unwrap_or(0)
        }
    }

    pub fn idx_file_size(&self) -> u64 {
        self.io
            .read()
            .unwrap()
            .nm
            .as_ref()
            .map_or(0, |nm| nm.index_file_size())
    }

    // ---- Compaction / Vacuum ----

    /// Compact the volume by copying only live needles to new .cpd/.cpx files.
    /// This reads from the current .dat/.idx and writes to .cpd/.cpx.
    /// Call `commit_compact()` after to swap the files.
    pub fn compact_by_index<F>(
        &self,
        preallocate: u64,
        _max_bytes_per_second: i64,
        progress_fn: F,
    ) -> Result<(), VolumeError>
    where
        F: Fn(i64) -> bool,
    {
        match self.begin_compact_by_index(preallocate)? {
            Some(job) => job.run(progress_fn),
            None => Err(self.compacting_error()),
        }
    }

    /// Claim the compaction, record the `makeup_diff` watermark, and open the
    /// sources the copy reads, so the caller can run the copy after dropping
    /// its store guard. `None` means a compaction is already running.
    pub(crate) fn begin_compact_by_index(
        &self,
        preallocate: u64,
    ) -> Result<Option<CompactionJob>, VolumeError> {
        let Some(claim) = CompactionClaim::try_claim(&self.is_compacting) else {
            return Ok(None);
        };

        let mut io = self.io.write().unwrap();

        // Guard against nil needle map (matches Go's nil check)
        let idx_size = match io.nm.as_ref() {
            Some(nm) => nm.index_file_size(),
            None => {
                return Err(VolumeError::Io(io::Error::other(format!(
                    "volume {} needle map is nil",
                    self.id
                ))));
            }
        };
        if let Some(e) = self.unavailable_error() {
            return Err(e);
        }
        // The copy would stream the .dat from remote storage for a commit that refuses it.
        if self.has_remote_file() {
            return Err(VolumeError::Io(io::Error::other(format!(
                "volume {} is tiered to remote storage, cannot compact",
                self.id
            ))));
        }

        // Fresh opens, not `try_clone`: see `dat_scan_plan`.
        let src_dat = if io.dat_file.is_some() {
            NeedleStreamSource::Local(open_volume_file(
                OpenOptions::new().read(true),
                self.file_name(".dat"),
            )?)
        } else if let Some(remote) = io.remote_dat_file.clone() {
            NeedleStreamSource::Remote(remote)
        } else {
            return Err(VolumeError::Io(io::Error::other("dat file not open")));
        };
        let src_idx = open_volume_file(OpenOptions::new().read(true), self.file_name(".idx"))?;

        // Record state before compaction for makeupDiff
        let old_super_block = self.super_block.read().unwrap().clone();
        io.last_compact_index_offset = idx_size;
        io.last_compact_revision = old_super_block.compaction_revision;

        Ok(Some(CompactionJob {
            id: self.id,
            collection: self.collection.clone(),
            src_dat,
            src_idx,
            idx_size,
            cpd_path: self.file_name(".cpd"),
            cpx_path: self.file_name(".cpx"),
            version: self.version(),
            super_block: old_super_block,
            preallocate,
            io_errors: self.io_errors.clone(),
            _claim: claim,
        }))
    }

    /// Commit a previously completed compaction: swap .cpd/.cpx to .dat/.idx and reload.
    /// Matches Go's isCompactionInProgress CompareAndSwap guard.
    pub fn commit_compact(&self) -> Result<(), VolumeError> {
        let claim = self.claim_compaction()?;
        // Go parity: CommitCompact holds dataFileAccessLock, so the swap waits
        // out leased readers (a fast-read stream leases for its whole body).
        // Try-lock for callers that hold the store write lock; blocking there
        // would stall every volume behind one slow client. The vacuum-commit
        // RPC uses the lease-holding path instead — it waits with no store
        // guard held, matching Go's blocking commit.
        // The sync lock must come before the lease and be non-blocking like
        // it: a durable write holds it across its fsync, and the commit must
        // not swap files over an unpublished write — nor stall the store
        // behind one.
        let Ok(_sync_guard) = self.data_file_sync_lock.try_lock() else {
            return Err(VolumeError::Io(io::Error::new(
                io::ErrorKind::WouldBlock,
                COMMIT_WAITS_FOR_READS,
            )));
        };
        let Some(_lease) = self.data_file_access_control.try_write_lock() else {
            return Err(VolumeError::Io(io::Error::new(
                io::ErrorKind::WouldBlock,
                COMMIT_WAITS_FOR_READS,
            )));
        };
        self.commit_compact_held(&claim)
    }

    /// Claims the volume for a commit before its locks are taken, as Go's
    /// CommitCompact does, so a delete refuses it instead of waiting it out.
    pub(crate) fn claim_compaction(&self) -> Result<CompactionClaim, VolumeError> {
        CompactionClaim::try_claim(&self.is_compacting).ok_or_else(|| self.compacting_error())
    }

    /// `commit_compact` for callers already holding the claim,
    /// `data_file_sync_lock` and the write lease — the swap must not land
    /// between a durable write's append and its publish.
    pub(crate) fn commit_compact_held(&self, _claim: &CompactionClaim) -> Result<(), VolumeError> {
        // A handle detached between lookup and lease must not swap compacted
        // files over the ones its remounted replacement now owns.
        if self.is_closed() {
            return Err(VolumeError::NotFound);
        }
        // The reload would read the remote object through the compacted .idx.
        if self.has_remote_file() {
            let _ = fs::remove_file(self.file_name(".cpd"));
            let _ = fs::remove_file(self.file_name(".cpx"));
            return Err(VolumeError::Io(io::Error::other(format!(
                "volume {} is tiered to remote storage, cannot commit compaction",
                self.id
            ))));
        }
        self.do_commit_compact()
    }

    fn do_commit_compact(&self) -> Result<(), VolumeError> {
        let _status_hold = self.hold_status_for_commit();
        // A duplicate commit must fail before it closes the live files.
        self.check_compact_files()?;
        // The swap drops these too, but failing there leaves the volume closed.
        // A live redb map still needs its .rdb.
        let redb_live = matches!(self.io.read().unwrap().nm, Some(NeedleMap::Redb(_)));
        if !redb_live {
            ignore_not_found(fs::remove_file(self.file_name(".rdb")))?;
        }
        ignore_not_found(fs::remove_dir_all(self.file_name(".ldb")))?;
        if let Err(e) = self.makeup_diff() {
            warn!("makeup_diff failed: {}", e);
            // Match Go: clean up .cpd/.cpx on makeup_diff failure
            let cpd = self.file_name(".cpd");
            let cpx = self.file_name(".cpx");
            let _ = fs::remove_file(&cpd);
            let _ = fs::remove_file(&cpx);
            return Err(e);
        }

        // Close current files
        let vacuum_record = {
            let mut io = self.io.write().unwrap();
            let vacuum_record = self.vacuum_record_to_keep(io.nm.as_ref());
            if let Some(ref mut nm) = io.nm {
                nm.close();
            }
            io.nm = None;
            if let Some(ref dat_file) = io.dat_file {
                let _ = dat_file.sync_all();
            }
            io.dat_file = None;
            io.dat_reader = None;
            io.remote_dat_file = None;
            vacuum_record
        };
        #[cfg(test)]
        commit_swap_hook::fire(self.id);

        // makeup_diff has fsynced the .cpd/.cpx contents. Persist a durable .cpc
        // commit marker BEFORE the renames so the two-rename swap is atomic
        // across a crash: a marker on disk means the swap is decided and
        // reconcile rolls forward; no marker means roll back. Without it, a
        // crash between the two renames leaves a stale .idx that a later vacuum
        // compacts to empty.
        self.write_compact_commit_marker()?;
        self.apply_compact_swap()?;
        if let Some((max_key, revision)) = vacuum_record {
            self.record_vacuumed_max_file_key(max_key, revision);
        }

        // The write watermark already equals what recover_last_modified_ts
        // would rescan, so keep the clock instead of paying for the scan
        // under the lock. If its write was itself deleted, the reload
        // recovers the newest surviving write instead.
        let mut io = self.io.write().unwrap();
        if io.last_write_append_at_ns != 0 {
            self.last_modified_ts_seconds.store(
                io.last_write_append_at_ns / 1_000_000_000,
                Ordering::Relaxed,
            );
        }
        io.keep_last_modified_ts_on_load =
            self.last_modified_ts_seconds.load(Ordering::Relaxed) != 0 && !io.last_write_deleted;
        let load_result = self.load_io(&mut io, true, false, 0, self.version());
        io.keep_last_modified_ts_on_load = false;
        if load_result.is_err() {
            io.drop_handles();
        }
        load_result?;

        Ok(())
    }

    /// Loads a volume again, in the background, whose commit failed after its files
    /// were closed, as when the process is out of open files. Until then the volume
    /// serves nothing, though its files are whole. Mirrors Go's
    /// `reopenAfterFailedCommit`.
    pub(crate) fn reopen_after_failed_commit(self: &Arc<Self>) {
        if self.io.read().unwrap().nm.is_some() {
            return;
        }
        let volume = Arc::downgrade(self);
        let retry = move || {
            let mut wait = Duration::from_millis(100);
            loop {
                std::thread::sleep(wait);
                // Gone once the volume is unmounted or deleted.
                let Some(v) = volume.upgrade() else { return };
                let Err(e) = v.reopen() else { return };
                warn!(
                    "volume {} is still closed after a failed vacuum commit: {}",
                    v.id, e
                );
                if wait < Duration::from_secs(60) {
                    wait *= 2;
                }
            }
        };
        if let Err(e) = std::thread::Builder::new()
            .name(format!("reopen-{}", self.id))
            .spawn(retry)
        {
            warn!("volume {} stays closed: {}", self.id, e);
        }
    }

    fn reopen(&self) -> Result<(), VolumeError> {
        let _claim = self.claim_compaction()?;
        let _sync_guard = self.data_file_sync_lock.lock().unwrap();
        let _lease = self.data_file_access_control.write_lock();
        // A delete that failed half way leaves the volume unavailable.
        if self.is_closed() || self.io_unavailable.is_set() || self.io.read().unwrap().nm.is_some()
        {
            return Ok(());
        }
        self.reconcile_compact_state()?;
        let mut io = self.io.write().unwrap();
        let loaded = self.load_io(&mut io, true, false, 0, self.version());
        if loaded.is_err() {
            io.drop_handles();
        }
        loaded
    }

    /// The largest needle id this vacuum could erase, live or deleted, and the
    /// compaction revision it produces. None once a vacuum of the volume went
    /// unrecorded: its erased ids are unknown.
    fn vacuum_record_to_keep(&self, nm: Option<&NeedleMap>) -> Option<(u64, u32)> {
        let nm = nm?;
        let revision = self.super_block.read().unwrap().compaction_revision;
        let vi = self.volume_info.read().unwrap();
        let mut max_key: u64 = nm.max_file_key().into();
        if revision > 0 {
            if vi.vacuumed_compaction_revision != revision as u32 {
                return None;
            }
            max_key = max_key.max(vi.vacuumed_max_file_key);
        }
        Some((max_key, revision.wrapping_add(1) as u32))
    }

    /// Saved after the swap: a record that misses the swap keeps the old
    /// revision, and volume.check.disk trusts it only at the live one.
    fn record_vacuumed_max_file_key(&self, max_key: u64, revision: u32) {
        {
            let mut vi = self.volume_info.write().unwrap();
            vi.vacuumed_max_file_key = max_key;
            vi.vacuumed_compaction_revision = revision;
        }
        if let Err(e) = self.save_vif() {
            warn!(
                "volume {}: record the vacuumed needle ids in {}: {}",
                self.id,
                self.vif_path(),
                e
            );
        }
    }

    /// Write and fsync the .cpc marker, then fsync the directory so the marker
    /// survives a crash before apply_compact_swap.
    fn write_compact_commit_marker(&self) -> Result<(), VolumeError> {
        let marker_path = self.file_name(".cpc");
        let f = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&marker_path)?;
        f.sync_all()?;
        drop(f);
        fsync_dir_if_openable(&marker_path)?;
        Ok(())
    }

    /// Perform the durable two-rename compaction commit. Idempotent: run both at
    /// the tail of commit and by reconcile rolling forward after a crash. It
    /// requires BOTH .cpd/.cpx to be present, so a stale or duplicate commit
    /// returns an error without deleting the live .dat/.idx.
    fn apply_compact_swap(&self) -> Result<(), VolumeError> {
        self.check_compact_files()?;
        self.finish_compact_swap()
    }

    /// Both temp files of a normal commit must be present, or a stale or
    /// duplicate commit could clobber the live .dat/.idx.
    fn check_compact_files(&self) -> Result<(), VolumeError> {
        if !Path::new(&self.file_name(".cpd")).exists()
            || !Path::new(&self.file_name(".cpx")).exists()
        {
            return Err(VolumeError::Io(io::Error::new(
                io::ErrorKind::NotFound,
                "compact files (.cpd/.cpx) not found",
            )));
        }
        Ok(())
    }

    /// Renames whichever compaction temp file is still present (.cpd->.dat,
    /// .cpx->.idx), fsyncs, drops the stale .ldb/.rdb, then clears the .cpc
    /// marker. Tolerates a partial state: a crash after the .dat rename but
    /// before the .idx rename leaves only .cpx, which must still be applied --
    /// not abandoned, which would pair a fresh .dat with a stale .idx. Existence
    /// is checked robustly so a transient error never silently skips the swap.
    fn finish_compact_swap(&self) -> Result<(), VolumeError> {
        let exists = |p: String| match fs::metadata(&p) {
            Ok(_) => true,
            Err(e) if e.kind() == io::ErrorKind::NotFound => false,
            Err(_) => true,
        };
        let dat_path = self.file_name(".dat");
        let idx_path = self.file_name(".idx");
        let cpd_exists = exists(self.file_name(".cpd"));
        let cpx_exists = exists(self.file_name(".cpx"));

        if cpd_exists {
            #[cfg(windows)]
            {
                let _ = fs::remove_file(&dat_path);
            }
            fs::rename(self.file_name(".cpd"), &dat_path)?;
        }
        if cpx_exists {
            #[cfg(windows)]
            {
                let _ = fs::remove_file(&idx_path);
            }
            fs::rename(self.file_name(".cpx"), &idx_path)?;
        }
        if cpd_exists || cpx_exists {
            fsync_dir_if_openable(&dat_path)?;
            if self.dir != *self.dir_idx.read().unwrap() {
                fsync_dir_if_openable(&idx_path)?;
            }
        }
        // A crash can leave only the marker after both renames. The old derived
        // indexes must still be removed before clearing that marker.
        ignore_not_found(fs::remove_dir_all(self.file_name(".ldb")))?;
        ignore_not_found(fs::remove_file(self.file_name(".rdb")))?;
        fsync_dir_if_openable(&idx_path)?;

        // Clear the marker last and fsync the dir so a restart does not re-run a
        // completed swap.
        let marker_path = self.file_name(".cpc");
        match fs::remove_file(&marker_path) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        fsync_dir_if_openable(&marker_path)?;
        Ok(())
    }

    /// Recover an interrupted compaction commit on load. When the .cpc marker is
    /// present the swap was decided, so roll FORWARD by finishing the renames;
    /// when it is absent any leftover .cpd/.cpx are an abandoned generation, so
    /// roll BACK by deleting them (and any stale .ldb beside a healthy .idx).
    pub fn reconcile_compact_state(&self) -> Result<(), VolumeError> {
        self.use_index_beside_data();
        // Left by a Go volume server; the reload builds its map from .idx, so
        // one that stays must not hold up a decided swap.
        if let Err(e) = ignore_not_found(fs::remove_dir_all(self.file_name(".cpldb"))) {
            warn!("remove {}: {}", self.file_name(".cpldb"), e);
        }
        let cpc_path = self.file_name(".cpc");
        if Path::new(&cpc_path).exists() {
            // Marker present: the swap was decided. Finish whichever rename is
            // still pending -- a crash may have completed only the .dat rename,
            // so the lone remaining .cpx must still be applied, not abandoned.
            // If neither temp file remains, the stale derived indexes must still go.
            tracing::info!(
                volume_id = self.id.0,
                "rolling forward interrupted compaction commit"
            );
            return self.finish_compact_swap();
        }

        // No marker: roll back any orphan compaction temp files.
        let mut rolled_back = false;
        for ext in &[".cpd", ".cpx"] {
            let p = self.file_name(ext);
            if Path::new(&p).exists() {
                tracing::info!(
                    volume_id = self.id.0,
                    "rolling back orphan compaction file {}",
                    ext
                );
                match fs::remove_file(&p) {
                    Ok(()) => {}
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
                rolled_back = true;
            }
        }
        if rolled_back {
            let _ = fs::remove_dir_all(self.file_name(".ldb"));
            let _ = fs::remove_file(self.file_name(".rdb"));
        }
        Ok(())
    }

    /// Clean up leftover compaction files (.cpd, .cpx).
    pub fn cleanup_compact(&self) -> Result<(), VolumeError> {
        // An in-flight copy is still writing .cpd/.cpx; claim the volume so
        // none starts while the files are removed.
        let Some(_claim) = CompactionClaim::try_claim(&self.is_compacting) else {
            return Err(self.compacting_error());
        };
        // Refuse to unlink .cpd/.cpx while a .cpc marker exists: those temp files
        // are the only inputs reconcile can roll forward to, so removing them
        // mid-commit would strand a decided swap.
        if Path::new(&self.file_name(".cpc")).exists() {
            return Err(VolumeError::Io(io::Error::other(format!(
                "volume {}: refusing cleanup while commit marker present",
                self.id
            ))));
        }

        let cpd_path = self.file_name(".cpd");
        let cpx_path = self.file_name(".cpx");
        let cpldb_path = self.file_name(".cpldb");
        let cpc_path = self.file_name(".cpc");

        let e1 = fs::remove_file(&cpd_path);
        let e2 = fs::remove_file(&cpx_path);
        let e3 = fs::remove_dir_all(&cpldb_path);
        let e4 = fs::remove_file(&cpc_path);

        // Ignore NotFound errors
        for e in [e1, e2, e3, e4] {
            if let Err(e) = e
                && e.kind() != io::ErrorKind::NotFound
            {
                return Err(e.into());
            }
        }

        Ok(())
    }

    /// Read any new needles appended during compaction and append them to .cpd/.cpx
    fn makeup_diff(&self) -> Result<(), VolumeError> {
        let (old_idx_size, last_compact_index_offset, last_compact_revision) = {
            let io = self.io.read().unwrap();
            (
                io.nm.as_ref().map_or(0, |nm| nm.index_file_size()),
                io.last_compact_index_offset,
                io.last_compact_revision,
            )
        };
        if old_idx_size == 0 || old_idx_size <= last_compact_index_offset {
            return Ok(());
        }

        let old_super_block = self.super_block.read().unwrap().clone();
        if old_super_block.compaction_revision != last_compact_revision {
            return Err(VolumeError::Io(io::Error::other(format!(
                "current old dat file's compact revision {} is not the expected one {}",
                old_super_block.compaction_revision, last_compact_revision
            ))));
        }

        // Read the new .cpd file's super block and verify its compaction revision is old + 1
        let cpd_path_check = self.file_name(".cpd");
        let mut cpd_file_check = File::open(&cpd_path_check)?;
        let mut sb_buf = [0u8; SUPER_BLOCK_SIZE];
        cpd_file_check.read_exact(&mut sb_buf)?;
        let new_super_block = SuperBlock::from_bytes(&sb_buf)?;
        let old_compact_revision = old_super_block.compaction_revision;
        let new_compact_revision = new_super_block.compaction_revision;
        if old_compact_revision + 1 != new_compact_revision {
            return Err(VolumeError::Io(io::Error::other(format!(
                "old dat file's compact revision {} + 1 does not equal new dat file's compact revision {}",
                old_compact_revision, new_compact_revision
            ))));
        }

        let old_idx_path = self.file_name(".idx");
        let mut old_idx_file = File::open(&old_idx_path)?;

        // Read new entries from .idx
        let mut incremented_entries = std::collections::HashMap::new();
        let offset = last_compact_index_offset;

        old_idx_file.seek(SeekFrom::Start(offset))?;
        let entry_count = (old_idx_size - offset) / NEEDLE_MAP_ENTRY_SIZE as u64;
        for _ in 0..entry_count {
            let mut buf = [0u8; NEEDLE_MAP_ENTRY_SIZE];
            old_idx_file.read_exact(&mut buf)?;
            let (key, needle_offset, size) = crate::storage::types::idx_entry_from_bytes(&buf);
            incremented_entries.insert(key, (needle_offset, size));
        }

        if incremented_entries.is_empty() {
            return Ok(());
        }

        let cpd_path = self.file_name(".cpd");
        let cpx_path = self.file_name(".cpx");

        let mut dst_dat = OpenOptions::new().read(true).write(true).open(&cpd_path)?;
        let mut dst_idx = OpenOptions::new().append(true).open(&cpx_path)?;

        let mut dat_offset = dst_dat.seek(SeekFrom::End(0))?;
        let padding_rem = dat_offset % NEEDLE_PADDING_SIZE as u64;
        if padding_rem != 0 {
            dat_offset += NEEDLE_PADDING_SIZE as u64 - padding_rem;
            dst_dat.seek(SeekFrom::Start(dat_offset))?;
        }

        let version = self.version();
        let old_dat_path = self.file_name(".dat");
        let old_dat_file = File::open(&old_dat_path)?;

        for (key, (needle_offset, size)) in incremented_entries {
            if !needle_offset.is_zero() && !size.is_deleted() {
                let actual_size = crate::storage::needle::needle::get_actual_size(size, version);
                let mut blob = vec![0u8; actual_size as usize];

                read_exact_at(
                    &old_dat_file,
                    &mut blob,
                    needle_offset.to_actual_offset() as u64,
                )?;

                dst_dat.write_all(&blob)?;

                let mut idx_entry_buf = [0u8; NEEDLE_MAP_ENTRY_SIZE];
                crate::storage::types::idx_entry_to_bytes(
                    &mut idx_entry_buf,
                    key,
                    Offset::from_actual_offset(dat_offset as i64),
                    size,
                );
                dst_idx.write_all(&idx_entry_buf)?;

                dat_offset += actual_size as u64;
            } else {
                let mut fake_del_needle = Needle {
                    id: key,
                    cookie: Cookie(0x12345678),
                    checksum: TOMBSTONE_CHECKSUM,
                    append_at_ns: SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap()
                        .as_nanos() as u64,
                    ..Needle::default()
                };
                let bytes = fake_del_needle.write_bytes(version);
                dst_dat.write_all(&bytes)?;

                // Record the tombstone's real .dat offset, like the normal delete path,
                // so a deletion left at the .dat tail stays visible to the integrity
                // check on reload. Offset 0 hid the trailing tombstone and falsely
                // flipped the volume read-only.
                let mut idx_entry_buf = [0u8; NEEDLE_MAP_ENTRY_SIZE];
                crate::storage::types::idx_entry_to_bytes(
                    &mut idx_entry_buf,
                    key,
                    Offset::from_actual_offset(dat_offset as i64),
                    Size(crate::storage::types::TOMBSTONE_FILE_SIZE.into()),
                );
                dst_idx.write_all(&idx_entry_buf)?;

                dat_offset += bytes.len() as u64;
            }
        }

        dst_dat.sync_all()?;
        dst_idx.sync_all()?;

        Ok(())
    }

    // ---- Sync / Close ----

    /// Syncs the index and the data; a failure of one does not keep the other
    /// from being synced. It waits for a write or a commit in progress, so the
    /// caller must not hold the store guard.
    pub fn sync_to_disk(&self) -> io::Result<()> {
        let _sync_guard = self.data_file_sync_lock.lock().unwrap();
        let io = self.io.read().unwrap();
        let mut result =
            if io.nm.is_none() || (io.dat_file.is_none() && io.remote_dat_file.is_none()) {
                Err(io::Error::other(format!("volume {} is closed", self.id)))
            } else {
                Ok(())
            };
        if let Some(ref nm) = io.nm
            && let Err(e) = nm.sync()
        {
            self.check_read_only_disk(&e);
            result = result.and(Err(e));
        }
        if let Some(ref dat_file) = io.dat_file {
            match dat_file.sync_all() {
                Ok(()) => self.io_errors.check_sync_error(None),
                Err(e) => {
                    self.check_read_only_disk(&e);
                    result = result.and(Err(e));
                }
            }
        }
        result
    }

    /// Go's `Volume.Close`: the write lease excludes in-flight I/O — with a
    /// shared handle, `&mut self` no longer provides that exclusion.
    pub fn close(&self) {
        let _sync_guard = self.data_file_sync_lock.lock().unwrap();
        let _guard = self.data_file_access_control.write_lock();
        self.closed.store(true, Ordering::Release);
        self.close_locked();
    }

    /// `close` for callers already holding the write lease (Go's `doClose`).
    fn close_locked(&self) {
        let mut io = self.io.write().unwrap();
        let dat_synced = if let Some(ref dat_file) = io.dat_file {
            dat_file.sync_all().is_ok()
        } else {
            true
        };
        io.dat_file = None;
        io.dat_reader = None;
        io.remote_dat_file = None;
        // When the .dat flushed, checkpoint the index so the next load starts
        // from the recorded .idx size. When it did not, skip the checkpoint:
        // a durable index pointing past an unflushed .dat tail would make the
        // reload's max_needle_end check mark the volume read-only. Without the
        // checkpoint, META_IDX_SIZE stays at the last successful one and the
        // reload replays the uncheckpointed tail (redb flushes on drop).
        if let Some(ref mut nm) = io.nm {
            if dat_synced {
                nm.close();
            } else {
                tracing::warn!(
                    "volume {}: .dat sync failed on close, skipping index checkpoint",
                    self.id.0
                );
                nm.close_without_checkpoint();
            }
        }
        io.nm = None;
    }

    /// Move this volume's `.idx` (and `.sdx` when present) from its current
    /// index directory into `new_idx_dir`, then reload in place. Mirrors Go's
    /// `Volume::RelocateIndexTo`: it is a no-op when the index is already there
    /// or nothing is co-located to move, and is used to pull an index a decode
    /// or reconstruct left beside the data back into the configured `-dir.idx`.
    pub fn relocate_index_to(&self, new_idx_dir: &str) -> Result<(), VolumeError> {
        // Moving .idx would strand the .cpx an in-flight copy writes beside it.
        if self.is_compacting() {
            return Err(self.compacting_error());
        }
        let _sync_guard = self.data_file_sync_lock.lock().unwrap();
        let _guard = self.data_file_access_control.write_lock();

        if self.dir_idx() == new_idx_dir {
            return Ok(());
        }
        let old_base = volume_file_name(&self.dir_idx(), &self.collection, self.id);
        let old_idx = format!("{old_base}.idx");
        if !Path::new(&old_idx).exists() {
            return Ok(()); // nothing co-located to move
        }
        let new_base = volume_file_name(new_idx_dir, &self.collection, self.id);
        let new_idx = format!("{new_base}.idx");

        // Close the index and data handles before moving the index file.
        let version = self.version();
        self.close_locked();

        if let Err(e) = rename_or_copy(&old_idx, &new_idx) {
            // Reopen against the old dir so the volume is not left down; surface
            // a failed reopen since it leaves the volume unusable until reload.
            if let Err(reopen) = self.load(true, false, 0, version) {
                error!(
                    "relocate volume {}: reopen after failed .idx move: {}",
                    self.id, reopen
                );
            }
            return Err(VolumeError::Io(io::Error::other(format!(
                "relocate index for volume {}: move .idx: {e}",
                self.id
            ))));
        }

        // The .sdx is a derived sorted index; move it when present, but a
        // failure is not fatal — drop the stale copy so a reload rebuilds it.
        let old_sdx = format!("{old_base}.sdx");
        if Path::new(&old_sdx).exists() {
            let new_sdx = format!("{new_base}.sdx");
            if let Err(e) = rename_or_copy(&old_sdx, &new_sdx) {
                warn!(
                    "relocate volume {}: move .sdx: {} (will rebuild)",
                    self.id, e
                );
                let _ = fs::remove_file(&old_sdx);
            }
        }

        *self.dir_idx.write().unwrap() = new_idx_dir.to_string();
        self.load(true, false, 0, version)
    }

    /// Remove all volume files from disk.
    /// Destroy removes everything related to this volume. When keep_remote_data
    /// is true the cloud-tier object backing the volume is left intact — used
    /// by moves where another server is taking over the same .vif.
    pub fn destroy(
        &self,
        only_empty: bool,
        only_garbage: bool,
        keep_remote_data: bool,
    ) -> Result<(), VolumeError> {
        // Go's Destroy holds dataFileAccessLock: file unlinking must exclude
        // in-flight I/O from a shared handle, not just borrow exclusivity.
        // Callers hold the store write guard and a commit claims the volume
        // before it waits out leased readers, so claim first and refuse it.
        let claim = self.claim_compaction()?;
        let _sync_guard = self.data_file_sync_lock.lock().unwrap();
        let _guard = self.data_file_access_control.write_lock();
        drop(claim);
        self.destroy_locked(only_empty, only_garbage, keep_remote_data)
    }

    /// `destroy` for a TTL volume the heartbeat found expired and past its
    /// removal delay. The heartbeat decides from the status last read, which
    /// does not wait for a write in progress, and from the modified time,
    /// which that write renews only in `finish_write`. So the volume is
    /// checked again here, under the sync lock a write holds until it is
    /// done: a write that landed first keeps the volume, and none can land
    /// after. A write still in progress keeps the volume for this heartbeat
    /// instead of being waited for, since the caller holds the store's write
    /// lock; the next heartbeat decides with the time that write renews.
    /// Ok(false) when the volume is kept. Mirrors Go's destroyIfExpired.
    pub fn destroy_if_expired(
        &self,
        volume_size_limit: u64,
        max_delay_minutes: u32,
    ) -> Result<bool, VolumeError> {
        // Claimed and locked as `destroy` does, the claim released on return.
        let claim = self.claim_compaction()?;
        let _sync_guard = match self.data_file_sync_lock.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::WouldBlock) => {
                info!(
                    "volume {} is expired but being written, keeping it for now",
                    self.id
                );
                return Ok(false);
            }
            Err(TryLockError::Poisoned(e)) => panic!("{e}"),
        };
        let _guard = self.data_file_access_control.write_lock();
        drop(claim);
        // The live size: a status read reports the one read before while
        // `io` is busy, and no write can hold `io` behind the sync lock.
        let dat_file_size = self.current_dat_file_size().unwrap_or(0);
        if !self.is_expired(dat_file_size, volume_size_limit)
            || !self.is_expired_long_enough(max_delay_minutes)
        {
            info!(
                "volume {} was written since it expired, keeping it",
                self.id
            );
            return Ok(false);
        }
        self.destroy_locked(false, false, false).map(|()| true)
    }

    /// `destroy` for callers holding the sync lock and the write lease.
    fn destroy_locked(
        &self,
        only_empty: bool,
        only_garbage: bool,
        keep_remote_data: bool,
    ) -> Result<(), VolumeError> {
        // Either enabled check may pass: a volume with no live data qualifies
        // whether it reads empty or as all garbage. Byte counters, not counts:
        // index rows and live tallies drift apart on reload.
        let empty_ok = only_empty && self.file_count() == 0;
        let garbage_ok =
            only_garbage && self.content_size() > 0 && self.deleted_size() >= self.content_size();
        if (only_empty || only_garbage) && !empty_ok && !garbage_ok {
            return Err(VolumeError::NotEmpty);
        }
        if self.is_compacting() {
            return Err(self.compacting_error());
        }

        let (storage_name, storage_key) = self.remote_storage_name_key();
        if !keep_remote_data
            && self.has_remote_file()
            && !storage_name.is_empty()
            && !storage_key.is_empty()
        {
            let backend = crate::remote_storage::s3_tier::global_s3_tier_registry()
                .read()
                .unwrap()
                .get(&storage_name);
            if let Some(backend) = backend {
                if let Err(e) = backend.delete_file_blocking(&storage_key) {
                    // Stop short of local cleanup: a failed remote delete must
                    // not strand a registered replica with no local files.
                    return Err(VolumeError::Io(io::Error::other(format!(
                        "volume {} remote object {}/{} delete failed: {}",
                        self.id, storage_name, storage_key, e
                    ))));
                }
            } else {
                warn!(
                    volume_id = self.id.0,
                    storage_name, storage_key, "remote tier backend not found during destroy"
                );
            }
        }

        // A regular volume and an EC volume for the same id share <base>.vif.
        // When EC artefacts coexist on this disk (e.g. shards distributed onto
        // a source replica before it is deleted), keep the .vif so removing the
        // regular volume does not strip the EC volume's info file.
        let keep_vif = self.shares_vif_with_ec_volume();
        self.close_locked();
        let removed = remove_volume_files(&self.data_file_name(), keep_vif)
            .and_then(|()| remove_volume_files(&self.index_file_name(), keep_vif));
        if let Err(e) = removed {
            // What is left can load again on restart, so the volume stays
            // registered: closed, refusing I/O, and open to a retried delete.
            self.set_no_write_flag(NO_WRITE_OR_DELETE, true);
            self.io_unavailable.set(e.to_string());
            return Err(VolumeError::Io(e));
        }
        Ok(())
    }

    /// Reports whether an EC volume for this id has a sealed .ecx on the same
    /// disk, in which case its .vif is the same file as the regular volume's
    /// and must outlive the regular volume's deletion. Mirrors the on-disk
    /// portion of Go's Volume.sharesVifWithEcVolume / HasEcxFileOnDisk.
    fn shares_vif_with_ec_volume(&self) -> bool {
        let has_ecx = |base: &str| -> bool {
            fs::metadata(format!("{}.ecx", base))
                .map(|m| !m.is_dir() && m.len() > 0)
                .unwrap_or(false)
        };
        let dir_idx = self.dir_idx();
        if has_ecx(&volume_file_name(&dir_idx, &self.collection, self.id)) {
            return true;
        }
        self.dir != dir_idx && has_ecx(&volume_file_name(&self.dir, &self.collection, self.id))
    }

    /// Matches Go's `Volume.checkReadWriteError`: it counts the errors that
    /// tell of a failing disk.
    fn check_read_write_error(&self, err: Option<&io::Error>) {
        self.io_errors.check_read_write_error(err);
        if let Some(e) = err {
            self.check_read_only_disk(e);
        }
    }

    /// Stop the writes to all volumes of a disk when one finds the filesystem
    /// read-only. Go's `Volume.checkReadOnlyDisk`.
    fn check_read_only_disk(&self, e: &io::Error) {
        if e.kind() == io::ErrorKind::ReadOnlyFilesystem && mark_read_only(&self.location_read_only)
        {
            error!(
                volume_id = self.id.0,
                "{} turned read-only: its volumes take no writes", self.dir
            );
        }
    }

    pub fn get_io_error_state(&self) -> (Option<String>, i32, bool) {
        self.io_errors.get_io_error_state()
    }

    pub fn should_quarantine(&self) -> bool {
        self.io_errors.should_quarantine()
    }

    pub fn mark_io_quarantined(&self) {
        self.io_errors.mark_io_quarantined();
    }

    pub fn reset_io_error_state(&self) {
        self.io_errors.reset_io_error_state();
    }

    #[cfg(test)]
    pub(crate) fn set_last_io_error_for_test(&self, err: Option<&str>) {
        self.io_errors.set_last_io_error_for_test(err);
    }

    /// Test-only `io` read guard for sibling-module tests that need to call
    /// `VolumeIo`-parameterized helpers.
    #[cfg(test)]
    pub(crate) fn io_read_for_test(&self) -> std::sync::RwLockReadGuard<'_, VolumeIo> {
        self.io.read().unwrap()
    }

    /// Holds `io` the way a compaction commit's reload does.
    #[cfg(test)]
    pub(crate) fn io_write_for_test(&self) -> std::sync::RwLockWriteGuard<'_, VolumeIo> {
        self.io.write().unwrap()
    }

    /// Puts the last `forget_status` so far back that no status read waits.
    #[cfg(test)]
    pub(crate) fn end_first_status_wait_for_test(&self) {
        self.status_state.lock().unwrap().known_at = Instant::now().checked_sub(FIRST_STATUS_WAIT);
    }

    /// Holds the lock a write waits on behind another write's fsync.
    #[cfg(test)]
    pub(crate) fn sync_lock_for_test(&self) -> std::sync::MutexGuard<'_, ()> {
        self.data_file_sync_lock.lock().unwrap()
    }

    #[cfg(test)]
    pub(crate) fn replicated_writes_for_test(&self) -> usize {
        self.replicated_writes.0.lock().unwrap().len()
    }

    #[cfg(test)]
    pub(crate) fn pending_writes_for_test(&self, id: NeedleId) -> usize {
        self.pending_writes
            .0
            .lock()
            .unwrap()
            .get(&id)
            .map_or(0, Vec::len)
    }

    #[cfg(test)]
    pub(crate) fn fail_next_fsync_for_test(&self, fail: bool) {
        self.io.write().unwrap().fail_fsync_for_test = fail;
    }

    /// Test-only read of the redb META `.idx` size through the live handle.
    /// See `needle_map::test_support::live_meta_idx_size` for why durability
    /// tests read this live instead of copying the open `.rdb` (Windows
    /// mandatory file locking rejects reads of the locked file).
    #[cfg(test)]
    pub(crate) fn live_meta_idx_size_for_test(&self) -> Option<u64> {
        match self.io.read().unwrap().nm.as_ref() {
            Some(NeedleMap::Redb(nm)) => nm.live_meta_idx_size(),
            _ => None,
        }
    }

    #[cfg(test)]
    pub(crate) fn fail_next_idx_sync_for_test(&self, fail: bool) {
        self.io.write().unwrap().fail_idx_sync_for_test = fail;
    }

    #[cfg(test)]
    pub(crate) fn fail_next_truncate_for_test(&self, fail: bool) {
        self.io.write().unwrap().fail_truncate_for_test = fail;
    }

    #[cfg(test)]
    pub(crate) fn fail_append_for_test(&self, ids: &[NeedleId]) {
        self.io.write().unwrap().fail_append_for_test = ids.iter().copied().collect();
    }

    /// (.dat syncs, .idx syncs) attempted since the volume was opened.
    #[cfg(test)]
    pub(crate) fn sync_counts_for_test(&self) -> (usize, usize) {
        (
            self.dat_syncs_for_test.load(Ordering::Relaxed),
            self.idx_syncs_for_test.load(Ordering::Relaxed),
        )
    }

    #[cfg(test)]
    pub(crate) fn set_last_modified_ts_for_test(&self, ts_seconds: u64) {
        self.last_modified_ts_seconds
            .store(ts_seconds, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn add_file_count_for_test(&self, delta: i64) {
        if let Some(nm) = self.io.read().unwrap().nm.as_ref() {
            nm.add_file_count_for_test(delta);
        }
    }

    #[cfg(test)]
    pub(crate) fn add_deletion_count_for_test(&self, delta: i64) {
        if let Some(nm) = self.io.read().unwrap().nm.as_ref() {
            nm.add_deletion_count_for_test(delta);
        }
    }
}

// ============================================================================
// Helpers
// ============================================================================

/// A copy of a run-wide failure for each entry it fails.
fn run_error(e: &VolumeError) -> VolumeError {
    match e {
        VolumeError::Io(e) => VolumeError::Io(io::Error::new(e.kind(), e.to_string())),
        e => VolumeError::Io(io::Error::other(e.to_string())),
    }
}

/// Generate volume file base name: dir/collection_id or dir/id
/// Byte offset just past the needle's on-disk record. Mirrors Go's
/// needleDiskEnd.
pub(crate) fn needle_disk_end(offset: Offset, size: Size, version: Version) -> i64 {
    offset.to_actual_offset() + get_actual_size(Size(size.raw() as i32), version)
}

fn size_mismatch_error(offset: i64, id: NeedleId, found: Size, expected: Size) -> VolumeError {
    VolumeError::Io(io::Error::new(
        io::ErrorKind::InvalidData,
        format!(
            "entry not found: offset {} found id {:?} size {}, expected size {}",
            offset, id, found.0, expected.0
        ),
    ))
}

/// Drop a partial row from the end of `.idx` and return the remaining length.
///
/// `.idx` is a run of fixed-size rows, and writers append at EOF: a short write
/// leaves a partial row behind, and every row appended after it lands off
/// alignment, so the next load parses the rest of the file as garbage. The
/// partial row is unrecoverable either way — every loader already skips it — so
/// removing it before anything can append is what keeps the file parseable.
/// Go instead refuses to load a volume whose `.idx` is not a whole number of
/// rows; trimming keeps it mountable, and the rows before the tear are intact.
fn trim_torn_idx_tail(idx_file: &File, idx_path: &str) -> Result<u64, VolumeError> {
    let size = idx_file.metadata()?.len();
    let aligned = size - size % NEEDLE_MAP_ENTRY_SIZE as u64;
    if aligned != size {
        warn!(
            idx = %idx_path,
            size, aligned, "dropping a partial row from the end of the index"
        );
        idx_file.set_len(aligned)?;
        idx_file.sync_all()?;
    }
    Ok(aligned)
}

pub fn volume_file_name(dir: &str, collection: &str, id: VolumeId) -> String {
    if collection.is_empty() {
        format!("{}/{}", dir, id.0)
    } else {
        format!("{}/{}_{}", dir, collection, id.0)
    }
}

/// Move `src` to `dst`, falling back to copy+remove when the two live on
/// different filesystems (a real `-dir.idx` split). Mirrors Go's
/// `RenameOrCopyFile`: any rename error other than cross-device is fatal, and a
/// failed copy or a source that cannot be removed rolls the copy back so a
/// failure never leaves two divergent files.
fn rename_or_copy(src: &str, dst: &str) -> io::Result<()> {
    match fs::rename(src, dst) {
        Ok(()) => return Ok(()),
        Err(e) if e.raw_os_error() != Some(libc::EXDEV) => return Err(e),
        Err(_) => {}
    }
    // Copy under a temp name so a crash never leaves a partial dst. Any
    // failure also drops an older dst, so only src remains.
    let tmp = format!("{}.tmp", dst);
    let moved = fs::copy(src, &tmp)
        .and_then(|_| OpenOptions::new().write(true).open(&tmp))
        .and_then(|f| f.sync_all())
        .and_then(|()| fs::rename(&tmp, dst))
        .and_then(|()| fsync_dir(dst))
        .and_then(|()| fs::remove_file(src));
    if let Err(e) = moved {
        let _ = fs::remove_file(&tmp);
        return match fs::remove_file(dst) {
            Err(rm) if rm.kind() != io::ErrorKind::NotFound => {
                Err(io::Error::new(e.kind(), format!("{e}; remove {dst}: {rm}")))
            }
            _ => Err(e),
        };
    }
    Ok(())
}

/// Generate a monotonically increasing append timestamp.
fn get_append_at_ns(last: u64) -> u64 {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64;
    if now <= last { last + 1 } else { now }
}

/// fsync the directory holding `path` so a rename, create or unlink in it is
/// durable. A directory that cannot be opened is an error: a rename needs only
/// write and search permission, so it can succeed where the open fails. A
/// no-op on Windows, like Go's `util.FsyncDir`.
pub(crate) fn fsync_dir(path: &str) -> io::Result<()> {
    #[cfg(windows)]
    {
        let _ = path;
        Ok(())
    }
    #[cfg(not(windows))]
    {
        let dir = match Path::new(path).parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        File::open(dir)?.sync_all()
    }
}

fn ignore_not_found(result: io::Result<()>) -> io::Result<()> {
    match result {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        other => other,
    }
}

/// `fsync_dir` that skips a directory it cannot open, like Go's storage
/// `fsyncDir`: the compaction commit calls it after closing the needle map,
/// and failing there would leave the volume without its files.
pub(crate) fn fsync_dir_if_openable(path: &str) -> io::Result<()> {
    #[cfg(windows)]
    {
        let _ = path;
        Ok(())
    }
    #[cfg(not(windows))]
    {
        if let Some(parent) = Path::new(path).parent()
            && let Ok(d) = File::open(parent)
        {
            return d.sync_all();
        }
        Ok(())
    }
}

/// Remove all files associated with a volume, stopping at the first .dat,
/// .idx or .vif that cannot be removed: a reload finds a volume by those, and
/// stopping in order leaves either the whole volume or no .dat, never a .dat
/// stripped of its index. The other files are derived or temporary, so a
/// failed removal there is ignored.
/// .dat/.idx removals log at info level so destructive calls are traceable.
pub(crate) fn remove_volume_files(base: &str, keep_vif: bool) -> io::Result<()> {
    for ext in &[
        ".dat",
        ".idx",
        ".vif",
        ".sdx",
        ".cpd",
        ".cpx",
        ".cpc",
        ".note",
        ".rdb",
        ".unavailable",
    ] {
        if *ext == ".vif" && keep_vif {
            continue;
        }
        let path = format!("{}{}", base, ext);
        let size = fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
        match fs::remove_file(&path) {
            Ok(()) => {
                if *ext == ".dat" || *ext == ".idx" {
                    tracing::info!("removed volume file {} (size={})", path, size);
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => {
                tracing::info!("failed to remove volume file {}: {}", path, e);
                if matches!(*ext, ".dat" | ".idx" | ".vif") {
                    return Err(io::Error::new(
                        e.kind(),
                        format!("remove volume file {path}: {e}"),
                    ));
                }
            }
        }
    }
    // leveldb uses a directory
    let _ = fs::remove_dir_all(format!("{}.ldb", base));
    Ok(())
}

// ============================================================================
// ScanVolumeFile — iterate all needles in a .dat file
// ============================================================================

/// Callback for scanning needles in a volume file.
pub trait VolumeFileVisitor {
    fn visit_super_block(&mut self, sb: &SuperBlock) -> Result<(), VolumeError>;
    fn read_needle_body(&self) -> bool;
    fn visit_needle(&mut self, n: &Needle, offset: i64) -> Result<(), VolumeError>;
}

/// Scan all needles in a volume's .dat file.
pub fn scan_volume_file(
    dat_path: &str,
    visitor: &mut dyn VolumeFileVisitor,
) -> Result<(), VolumeError> {
    let mut file = File::open(dat_path)?;

    // Read super block
    let mut sb_buf = [0u8; SUPER_BLOCK_SIZE];
    file.read_exact(&mut sb_buf)?;
    let sb = SuperBlock::from_bytes(&sb_buf)?;
    visitor.visit_super_block(&sb)?;

    let version = sb.version;
    let mut offset = sb.block_size() as i64;

    loop {
        // Read needle header
        let mut header = [0u8; NEEDLE_HEADER_SIZE];
        file.seek(SeekFrom::Start(offset as u64))?;
        match file.read_exact(&mut header) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(e.into()),
        }

        let (_cookie, _id, size) = Needle::parse_header(&header);

        if size.0 == 0 && _id.is_empty() {
            break; // end of valid data
        }
        // A negative size is a corrupt header, and body_length would advance the
        // walk backwards from it. The index rebuild this feeds salvages the
        // records before it, like Go's rebuild scanner stopping on io.EOF.
        if size.0 < 0 {
            break;
        }

        let body_length = needle::needle_body_length(size, version);
        let total_size = NEEDLE_HEADER_SIZE as i64 + body_length;

        // Skip full body parsing for deleted needles (tombstone or negative size)
        if size.is_deleted() || size.0 <= 0 {
            let mut n = Needle::default();
            n.read_header(&header);
            visitor.visit_needle(&n, offset)?;
        } else if visitor.read_needle_body() {
            let mut buf = vec![0u8; total_size as usize];
            file.seek(SeekFrom::Start(offset as u64))?;
            file.read_exact(&mut buf)?;

            let mut n = Needle::default();
            n.read_bytes(&buf, offset, size, version)?;
            visitor.visit_needle(&n, offset)?;
        } else {
            let mut n = Needle::default();
            n.read_header(&header);
            visitor.visit_needle(&n, offset)?;
        }

        offset += total_size;
    }

    Ok(())
}

/// Whether `preallocate_file` reserves blocks on this platform; off Linux it
/// is a no-op, so a create must not be charged for space it will not reserve.
pub(crate) const PREALLOCATE_SUPPORTED: bool = cfg!(target_os = "linux");

#[cfg(target_os = "linux")]
pub(crate) const DAT_LAYOUT_OP_PREALLOC: &str = "prealloc";
#[cfg(target_os = "linux")]
pub(crate) const DAT_LAYOUT_OP_EXTENT_HINT: &str = "extent_hint";

#[cfg(target_os = "linux")]
/// The XFS extent size hint set on each new .dat, so volumes growing side by
/// side on one disk do not interleave their extents.
pub(crate) const EXTENT_SIZE_HINT: u32 = 64 << 20;

/// Lay out a new, empty .dat: set the XFS extent size hint, then reserve
/// `size` bytes without changing its visible size. Failures only log and
/// count. Off Linux this is a no-op.
pub(crate) fn preallocate_file(file: &File, size: u64) {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::io::AsRawFd;
        static HINT_WARNED: AtomicBool = AtomicBool::new(false);
        if let Err(e) = set_extent_size_hint(file) {
            crate::metrics::DAT_LAYOUT_FAILURES
                .with_label_values(&[DAT_LAYOUT_OP_EXTENT_HINT])
                .inc();
            if !HINT_WARNED.swap(true, Ordering::Relaxed) {
                warn!(error = %e, "set extent size hint");
            } else {
                debug!(error = %e, "set extent size hint");
            }
        }
        if size == 0 {
            return;
        }
        let fd = file.as_raw_fd();
        // FALLOC_FL_KEEP_SIZE = 1: allocate blocks without changing file size.
        //
        // SAFETY: `fd` is borrowed from the live `&File` the caller owns, so
        // it stays open for the call; the remaining arguments are plain
        // scalars; and failure is reported in the return value, which is
        // checked below before `last_os_error()` reads errno.
        let ret = unsafe { libc::fallocate(fd, 1, 0, size as libc::off_t) };
        if ret == 0 {
            tracing::info!(bytes = size, "preallocated disk space");
        } else {
            crate::metrics::DAT_LAYOUT_FAILURES
                .with_label_values(&[DAT_LAYOUT_OP_PREALLOC])
                .inc();
            tracing::warn!(
                bytes = size,
                error = %io::Error::last_os_error(),
                "fallocate failed"
            );
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (file, size);
        tracing::debug!(bytes = size, "preallocation not supported on this platform");
    }
}

/// Frees what `preallocate_file` reserved past the end of a file that came out
/// shorter than `reserved`, keeping at least `keep` bytes.
pub(crate) fn trim_preallocation(file: &File, keep: u64, reserved: u64) {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::io::AsRawFd;
        let Ok(meta) = file.metadata() else {
            return;
        };
        let size = meta.len();
        if size.max(keep) >= reserved {
            return;
        }
        // Truncating to the current size frees blocks past EOF; ext4 ignores
        // a hole punched there.
        let mut res = file.set_len(size);
        if res.is_ok() && keep > size {
            // SAFETY: `fd` is borrowed from the live `&File`; the rest are scalars.
            let ret = unsafe {
                libc::fallocate(
                    file.as_raw_fd(),
                    libc::FALLOC_FL_KEEP_SIZE,
                    0,
                    keep as libc::off_t,
                )
            };
            if ret != 0 {
                res = Err(io::Error::last_os_error());
            }
        }
        if let Err(e) = res {
            crate::metrics::DAT_LAYOUT_FAILURES
                .with_label_values(&[DAT_LAYOUT_OP_PREALLOC])
                .inc();
            debug!(error = %e, "trim preallocation");
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = (file, keep, reserved);
}

/// struct fsxattr from linux/fs.h.
#[cfg(target_os = "linux")]
#[repr(C)]
#[derive(Default)]
struct FsXattr {
    xflags: u32,
    extsize: u32,
    nextents: u32,
    projid: u32,
    cowextsize: u32,
    pad: [u8; 8],
}

#[cfg(target_os = "linux")]
const FS_XFLAG_EXTSIZE: u32 = 0x0000_0800;

// _IOR('X', 31, struct fsxattr) and _IOW('X', 32, struct fsxattr).
#[cfg(all(
    target_os = "linux",
    not(any(
        target_arch = "mips",
        target_arch = "mips64",
        target_arch = "powerpc",
        target_arch = "powerpc64",
        target_arch = "sparc64"
    ))
))]
const FS_IOC_FSXATTR: (u32, u32) = (0x801c_581f, 0x401c_5820);
#[cfg(all(
    target_os = "linux",
    any(
        target_arch = "mips",
        target_arch = "mips64",
        target_arch = "powerpc",
        target_arch = "powerpc64",
        target_arch = "sparc64"
    )
))]
const FS_IOC_FSXATTR: (u32, u32) = (0x401c_581f, 0x801c_5820);

#[cfg(target_os = "linux")]
fn fsxattr_ioctl(fd: libc::c_int, req: u32, attr: &mut FsXattr) -> io::Result<()> {
    // SAFETY: `attr` is a live, exclusively borrowed struct fsxattr of the
    // size the request encodes.
    if unsafe { libc::ioctl(fd, req as _, attr as *mut FsXattr) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Set EXTENT_SIZE_HINT on an empty file on XFS. Other filesystems are
/// skipped and report Ok(false).
#[cfg(target_os = "linux")]
pub(crate) fn set_extent_size_hint(file: &File) -> io::Result<bool> {
    use std::os::unix::io::AsRawFd;
    const XFS_SUPER_MAGIC: i64 = 0x5846_5342;
    let fd = file.as_raw_fd();
    // SAFETY: an all-zero statfs is a valid value of the plain C struct.
    let mut st: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: fd is borrowed from the live File and st is a valid out-parameter.
    if unsafe { libc::fstatfs(fd, &mut st) } != 0 {
        return Err(io::Error::last_os_error());
    }
    if st.f_type as i64 != XFS_SUPER_MAGIC {
        return Ok(false);
    }
    let mut attr = FsXattr::default();
    fsxattr_ioctl(fd, FS_IOC_FSXATTR.0, &mut attr)?;
    attr.xflags |= FS_XFLAG_EXTSIZE;
    attr.extsize = EXTENT_SIZE_HINT;
    fsxattr_ioctl(fd, FS_IOC_FSXATTR.1, &mut attr)?;
    Ok(true)
}

/// Bytes the filesystem holds for the file, which exceeds its size after a
/// FALLOC_FL_KEEP_SIZE preallocate — Go's AllocatedSize.
pub(crate) fn allocated_file_size(file: &File) -> u64 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        return file.metadata().map(|m| m.blocks() * 512).unwrap_or(0);
    }
    #[cfg(not(unix))]
    {
        let _ = file;
        0
    }
}

// ============================================================================
// Tests
// ============================================================================

/// An OS error the platform reports for failing storage media, which is
/// what counts toward the I/O error streak.
#[cfg(test)]
pub(crate) fn media_error_for_test() -> io::Error {
    #[cfg(unix)]
    {
        io::Error::from_raw_os_error(libc::EIO)
    }
    #[cfg(windows)]
    {
        const ERROR_IO_DEVICE: i32 = 1117;
        io::Error::from_raw_os_error(ERROR_IO_DEVICE)
    }
    #[cfg(not(any(unix, windows)))]
    {
        io::Error::other("injected media error")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::needle::crc::CRC;
    use crate::storage::needle_map::test_support::RedbDisk;
    use tempfile::TempDir;

    fn spawn_fake_s3_server(body: Vec<u8>) -> (String, tokio::sync::oneshot::Sender<()>) {
        use axum::Router;
        use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
        use axum::routing::any;

        let body = Arc::new(body);
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel::<()>();

        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let app = Router::new().fallback(any(move |headers: HeaderMap| {
                    let body = body.clone();
                    async move {
                        let bytes = body.as_ref();
                        if let Some(range) = headers
                            .get(header::RANGE)
                            .and_then(|value| value.to_str().ok())
                            && let Some(spec) = range.strip_prefix("bytes=")
                        {
                            let (start, end) = spec.split_once('-').unwrap();
                            let start = start.parse::<usize>().unwrap();
                            let end = if end.is_empty() {
                                bytes.len().saturating_sub(1)
                            } else {
                                end.parse::<usize>().unwrap()
                            }
                            .min(bytes.len().saturating_sub(1));
                            let chunk = bytes[start..=end].to_vec();
                            let mut response_headers = HeaderMap::new();
                            response_headers.insert(
                                header::CONTENT_LENGTH,
                                HeaderValue::from_str(&chunk.len().to_string()).unwrap(),
                            );
                            response_headers.insert(
                                header::CONTENT_RANGE,
                                HeaderValue::from_str(&format!(
                                    "bytes {}-{}/{}",
                                    start,
                                    end,
                                    bytes.len()
                                ))
                                .unwrap(),
                            );
                            return (StatusCode::PARTIAL_CONTENT, response_headers, chunk);
                        }

                        let mut response_headers = HeaderMap::new();
                        response_headers.insert(
                            header::CONTENT_LENGTH,
                            HeaderValue::from_str(&bytes.len().to_string()).unwrap(),
                        );
                        (StatusCode::OK, response_headers, bytes.to_vec())
                    }
                }));

                let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                let _ = ready_tx.send(());
                axum::serve(listener, app)
                    .with_graceful_shutdown(async move {
                        let _ = shutdown_rx.await;
                    })
                    .await
                    .unwrap();
            });
        });

        // Wait for the server thread to be ready before returning.
        ready_rx.recv().unwrap();
        (format!("http://{}", addr), shutdown_tx)
    }

    #[test]
    fn a_sealed_volume_refuses_before_append_and_a_write_error_does_not() {
        let tmp = TempDir::new().unwrap();
        let v = make_test_volume(tmp.path().to_str().unwrap());
        let needle = |id: u64, cookie: u32| Needle {
            id: NeedleId(id),
            cookie: Cookie(cookie),
            data: b"uploaded bytes".to_vec(),
            data_size: 14,
            ..Needle::default()
        };

        let mut n = needle(1, 7);
        assert!(matches!(
            v.write_needle_unsynced_or_refused(&mut n),
            Ok(Ok(_))
        ));

        let mut wrong = needle(1, 8);
        assert!(v.write_needle_unsynced_or_refused(&mut wrong).is_err());

        v.fail_append_for_test(&[NeedleId(3)]);
        let mut torn = needle(3, 10);
        assert!(matches!(
            v.write_needle_unsynced_or_refused(&mut torn),
            Err(VolumeError::Io(_))
        ));
        v.fail_append_for_test(&[]);

        v.set_read_only().unwrap();
        let before = v.dat_file_size().unwrap();
        let mut late = needle(2, 9);
        assert!(matches!(
            v.write_needle_unsynced_or_refused(&mut late),
            Ok(Err(VolumeError::ReadOnly(_)))
        ));
        assert_eq!(
            v.dat_file_size().unwrap(),
            before,
            "a refused write appended bytes"
        );
    }

    /// Mirrors Go's TestDiskThatTurnsReadOnlyStopsTheWritesToItsVolumes: the
    /// first write that finds the filesystem read-only stops the writes to all
    /// volumes there, which stay readable, until it takes writes again.
    #[cfg(unix)]
    #[test]
    fn test_disk_that_turns_read_only_stops_the_writes_to_its_volumes() {
        use crate::config::MinFreeSpace;
        use crate::storage::disk_location::DiskLocation;

        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut loc = DiskLocation::new(
            dir,
            dir,
            10,
            DiskType::HardDrive,
            MinFreeSpace::Percent(0.0),
            Vec::new(),
        )
        .unwrap();
        for vid in [1, 2] {
            loc.create_volume(VolumeId(vid), NeedleMapKind::InMemory, &VolumeSpec::default())
                .unwrap();
        }
        let first = loc.find_volume(VolumeId(1)).unwrap().clone();
        let second = loc.find_volume(VolumeId(2)).unwrap().clone();
        let needle = |id: u64| Needle {
            id: NeedleId(id),
            cookie: Cookie(7),
            data: b"uploaded bytes".to_vec(),
            data_size: 14,
            ..Needle::default()
        };
        first.write_needle(&mut needle(1), true, false).unwrap();

        first.check_read_write_error(Some(&io::Error::from_raw_os_error(libc::EROFS)));
        for v in [&first, &second] {
            assert!(v.is_read_only());
            assert!(v.read_only_reasons().1, "no deletes either");
            assert!(matches!(
                v.write_needle(&mut needle(2), true, false),
                Err(VolumeError::ReadOnly(_))
            ));
            assert!(matches!(
                v.delete_needle(&mut needle(1), false),
                Err(VolumeError::ReadOnly(_))
            ));
        }
        assert_eq!(loc.free_volume_count(), 0);
        let mut read = needle(1);
        read.data.clear();
        first.read_needle(&mut read).unwrap();
        assert_eq!(read.data, b"uploaded bytes");

        // the folder takes writes, which the regular check finds out
        loc.check_disk_space();
        assert!(!first.is_read_only() && !second.is_read_only());
        assert_eq!(loc.free_volume_count(), 8);
    }

    /// The index can be on a filesystem of its own, and that one turns
    /// read-only. Mirrors Go's TestIndexThatTurnsReadOnlyStopsTheWrites.
    #[cfg(unix)]
    #[test]
    fn test_index_that_turns_read_only_stops_the_writes() {
        struct ReadOnlyIdx;
        impl io::Write for ReadOnlyIdx {
            fn write(&mut self, _: &[u8]) -> io::Result<usize> {
                Err(io::Error::from_raw_os_error(libc::EROFS))
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        impl io::Seek for ReadOnlyIdx {
            fn seek(&mut self, _: SeekFrom) -> io::Result<u64> {
                Ok(0)
            }
        }
        impl crate::storage::needle_map::IdxFileWriter for ReadOnlyIdx {
            fn sync_all(&self) -> io::Result<()> {
                Err(io::Error::from_raw_os_error(libc::EROFS))
            }
            fn truncate_to(&mut self, _: u64) -> io::Result<()> {
                Ok(())
            }
        }

        for change in ["write", "delete", "sync"] {
            let tmp = TempDir::new().unwrap();
            let v = make_test_volume(tmp.path().to_str().unwrap());
            let mut n = batch_needle(1, 0xaa, b"landed");
            v.write_needle(&mut n, true, false).unwrap();

            let mut io = v.io.write().unwrap();
            io.nm.as_mut().unwrap().set_idx_file(Box::new(ReadOnlyIdx), 0);
            drop(io);
            match change {
                "delete" => drop(v.delete_needle(&mut n, false).unwrap_err()),
                "sync" => drop(v.sync_to_disk().unwrap_err()),
                _ => {
                    let mut other = batch_needle(2, 0xbb, b"not-indexed");
                    drop(v.write_needle(&mut other, true, false).unwrap_err());
                }
            }
            assert!(v.location_read_only.load(Ordering::Relaxed) > 0, "{change}");
        }
    }

    /// On a filesystem that turned read-only a failed append stores nothing and
    /// a truncate fails too, which is no reason to refuse reads.
    #[test]
    fn test_failed_append_that_stored_nothing_keeps_the_volume_available() {
        let tmp = TempDir::new().unwrap();
        let v = make_test_volume(tmp.path().to_str().unwrap());
        let end = v.dat_file_size().unwrap();
        v.fail_next_truncate_for_test(true);
        v.undo_unsynced_append(&v.io.read().unwrap(), end);
        assert!(v.unavailable_error().is_none());
        v.undo_unsynced_append(&v.io.read().unwrap(), end - 1);
        assert!(v.unavailable_error().is_some());
    }

    fn make_test_volume(dir: &str) -> Volume {
        Volume::new(
            dir,
            dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        )
        .unwrap()
    }

    fn write_test_needle(v: &mut Volume, id: u64, data: &[u8]) -> u64 {
        let mut n = Needle {
            id: NeedleId(id),
            cookie: Cookie(0x12345678),
            data: data.to_vec(),
            data_size: data.len() as u32,
            flags: 0,
            ..Needle::default()
        };
        v.write_needle(&mut n, true, false).unwrap();
        n.append_at_ns
    }

    /// Run a plan to completion, keeping owned copies of every record.
    fn scan_all(plan: &DatScanPlan) -> Vec<(Vec<u8>, Vec<u8>, u64)> {
        let mut records = Vec::new();
        plan.scan(|| ControlFlow::Continue(()), |needle| {
            records.push((
                needle.header.to_vec(),
                needle.body.to_vec(),
                needle.append_at_ns,
            ));
            ControlFlow::Continue(())
        })
        .unwrap();
        records
    }

    #[test]
    fn test_data_file_access_control_blocks_writer_until_reader_releases() {
        let control = Arc::new(DataFileAccessControl::default());
        let read_lease = control.read_lock();
        let writer_control = control.clone();
        let acquired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let acquired_clone = acquired.clone();

        let writer = std::thread::spawn(move || {
            let _write_lease = writer_control.write_lock();
            acquired_clone.store(true, std::sync::atomic::Ordering::Relaxed);
        });

        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(!acquired.load(std::sync::atomic::Ordering::Relaxed));

        drop(read_lease);
        writer.join().unwrap();

        assert!(acquired.load(std::sync::atomic::Ordering::Relaxed));
    }

    fn wait_for_access_state(
        control: &DataFileAccessControl,
        ready: impl Fn(&DataFileAccessState) -> bool,
    ) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !ready(&control.state.lock().unwrap()) {
            assert!(Instant::now() < deadline, "lease waiters never queued");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn take_lease_on_a_thread(
        control: &Arc<DataFileAccessControl>,
        write: bool,
        order: &Arc<Mutex<Vec<&'static str>>>,
    ) -> std::thread::JoinHandle<()> {
        let (control, order) = (control.clone(), order.clone());
        std::thread::spawn(move || {
            if write {
                let _lease = control.write_lock();
                order.lock().unwrap().push("write");
            } else {
                let _lease = control.read_lock_queued();
                order.lock().unwrap().push("read");
            }
        })
    }

    /// Streaming reads take a lease per chunk; with hundreds of them in
    /// flight the reader count rarely drops to zero, so a write that let new
    /// readers pass waited for a lull that did not come.
    #[test]
    fn test_data_file_access_control_waiting_writer_holds_off_new_readers() {
        let control = Arc::new(DataFileAccessControl::default());
        let order = Arc::new(Mutex::new(Vec::new()));
        let read_lease = control.read_lock();

        let writer = take_lease_on_a_thread(&control, true, &order);
        wait_for_access_state(&control, |s| s.writers_waiting == 1);
        let reader = take_lease_on_a_thread(&control, false, &order);
        wait_for_access_state(&control, |s| s.queued_readers == 1);

        drop(read_lease);
        writer.join().unwrap();
        reader.join().unwrap();
        assert_eq!(*order.lock().unwrap(), vec!["write", "read"]);
    }

    #[test]
    fn test_data_file_access_control_plain_read_passes_a_waiting_writer() {
        let control = Arc::new(DataFileAccessControl::default());
        let order = Arc::new(Mutex::new(Vec::new()));
        let read_lease = control.read_lock();
        let writer = take_lease_on_a_thread(&control, true, &order);
        wait_for_access_state(&control, |s| s.writers_waiting == 1);

        drop(control.read_lock());
        drop(read_lease);
        writer.join().unwrap();
    }

    #[test]
    fn test_data_file_access_control_admits_queued_readers_before_the_next_writer() {
        let control = Arc::new(DataFileAccessControl::default());
        let order = Arc::new(Mutex::new(Vec::new()));
        let read_lease = control.read_lock();

        let first_writer = take_lease_on_a_thread(&control, true, &order);
        wait_for_access_state(&control, |s| s.writers_waiting == 1);
        let reader = take_lease_on_a_thread(&control, false, &order);
        wait_for_access_state(&control, |s| s.queued_readers == 1);
        let second_writer = take_lease_on_a_thread(&control, true, &order);
        wait_for_access_state(&control, |s| s.writers_waiting == 2);

        drop(read_lease);
        for t in [first_writer, reader, second_writer] {
            t.join().unwrap();
        }
        assert_eq!(*order.lock().unwrap(), vec!["write", "read", "write"]);
    }

    fn status_test_needle(id: u64) -> Needle {
        Needle {
            id: NeedleId(id),
            cookie: Cookie(0x12345678),
            data: vec![b'x'; 1024],
            data_size: 1024,
            ..Needle::default()
        }
    }

    /// What a status read on its own thread reports, once it does.
    fn read_status_on_a_thread(v: &Arc<Volume>) -> std::sync::mpsc::Receiver<(VolumeStatus, u64)> {
        let (reported, read) = std::sync::mpsc::channel();
        let v = v.clone();
        std::thread::spawn(move || {
            let _ = reported.send((v.collect_status().unwrap(), v.disk_footprint().unwrap()));
        });
        read
    }

    /// The heartbeat reads every writable volume twice per pulse. A write
    /// holds `io` for its whole append, which under memory pressure takes
    /// seconds, so a heartbeat that waited for each write in turn went silent
    /// past the master's timeout and the master dropped the server.
    #[test]
    fn test_status_reads_do_not_wait_for_a_write_in_progress() {
        let tmp = TempDir::new().unwrap();
        let v = Arc::new(make_test_volume(tmp.path().to_str().unwrap()));
        for id in 1..=3 {
            v.write_needle(&mut status_test_needle(id), true, false)
                .unwrap();
        }
        // before the first status read there is nothing to report
        let io = v.io_write_for_test();
        assert!(v.dat_file_size_if_known().is_none());
        drop(io);
        let before = (v.collect_status().unwrap(), v.disk_footprint().unwrap());
        assert_eq!(before.0.file_count, 3);
        assert_eq!(v.dat_file_size_if_known(), Some(before.0.dat_file_size));

        // A write in progress: the locks a write holds while it appends.
        let sync_guard = v.sync_lock_for_test();
        let lease = v.data_file_access_control.write_lock();
        let mut io = v.io_write_for_test();
        v.do_write_request(&mut io, &mut status_test_needle(4), true, false, None)
            .unwrap();
        let during = read_status_on_a_thread(&v)
            .recv_timeout(Duration::from_secs(5))
            .expect("the status read waited for the write in progress");
        assert_eq!(during, before, "not the volume as last read");
        assert_eq!(v.dat_file_size_if_known(), Some(before.0.dat_file_size));
        drop(io);
        drop(lease);
        drop(sync_guard);

        // The read skipped during the write runs once the write is done, so a
        // later write in progress reports the volume as that read found it.
        let deadline = Instant::now() + Duration::from_secs(5);
        let (status, footprint) = loop {
            let io = v.io_write_for_test();
            let during = read_status_on_a_thread(&v)
                .recv_timeout(Duration::from_secs(5))
                .expect("the status read waited for the write in progress");
            drop(io);
            if during.0.file_count != 3 || Instant::now() > deadline {
                break during;
            }
            std::thread::sleep(Duration::from_millis(1));
        };
        assert_eq!(status.file_count, 4, "the write was never read");
        assert!(status.dat_file_size > before.0.dat_file_size);
        assert!(footprint > before.1);
    }

    /// A write can queue for `io` while the background status read holds
    /// it. A status read during that write found that read under way and
    /// started none, though it came before the write, so nothing read the
    /// volume once the write was done, and status reads during later writes
    /// reported the volume from before it. The read it starts may get `io`
    /// ahead of the queued write, which std's RwLock allows; the next status
    /// read during the write then starts another. So the check is that the
    /// volume is read after the status read asked for it.
    #[test]
    fn test_status_read_during_a_write_queued_behind_a_refresh_is_refreshed_after_it() {
        use std::sync::mpsc::channel;

        let tmp = TempDir::new().unwrap();
        let vid = VolumeId(1371);
        let v = Arc::new(
            Volume::new(
                tmp.path().to_str().unwrap(),
                tmp.path().to_str().unwrap(),
                vid,
                NeedleMapKind::InMemory,
                &VolumeSpec::default(),
            )
            .unwrap(),
        );
        v.write_needle(&mut status_test_needle(1), true, false)
            .unwrap();
        assert_eq!(v.collect_status().unwrap().file_count, 1);

        // A status read during a write starts a background read, which holds
        // `io` once the write is done.
        let (entered, read_entered) = channel();
        let (open_gate, gate) = channel::<()>();
        let gate = Mutex::new(gate);
        let armed = Arc::new(AtomicBool::new(false));
        let hook_armed = armed.clone();
        let _hook = status_read_hook::register(vid, move || {
            if hook_armed.swap(false, Ordering::AcqRel) {
                let _ = entered.send(());
                let _ = gate.lock().unwrap().recv();
            }
        });
        let io = v.io_write_for_test();
        read_status_on_a_thread(&v)
            .recv_timeout(Duration::from_secs(5))
            .expect("the status read waited for the first write");
        armed.store(true, Ordering::Release);
        drop(io);
        read_entered
            .recv_timeout(Duration::from_secs(5))
            .expect("the background read never ran");

        // The next write queues for `io` behind that read.
        let (locked, write_locked) = channel();
        let (release, write_released) = channel::<()>();
        let writer = {
            let v = v.clone();
            std::thread::spawn(move || {
                let _io = v.io_write_for_test();
                let _ = locked.send(());
                let _ = write_released.recv();
            })
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while v.io.try_read().is_ok() {
            assert!(Instant::now() < deadline, "the second write never queued");
            std::thread::sleep(Duration::from_millis(1));
        }
        let asked = Instant::now();
        read_status_on_a_thread(&v)
            .recv_timeout(Duration::from_secs(5))
            .expect("the status read waited for the second write");

        drop(open_gate);
        write_locked
            .recv_timeout(Duration::from_secs(5))
            .expect("the second write never got the volume");
        drop(release);
        writer.join().unwrap();

        // The volume is read again, after that status read.
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let read_at = v.status_state.lock().unwrap().known_at;
            if read_at.is_some_and(|read_at| read_at > asked) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the volume was last read at {read_at:?}, before the status read at {asked:?}"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// A compaction commit reads the volume before it starts, and that read
    /// is the one a write right after the commit would get reported: the
    /// size, revision and deleted counts from before the commit.
    #[test]
    fn test_status_after_commit_is_not_the_one_read_before_it() {
        let tmp = TempDir::new().unwrap();
        let v = Arc::new(make_test_volume(tmp.path().to_str().unwrap()));
        for id in 1..=3 {
            v.write_needle(&mut status_test_needle(id), true, false)
                .unwrap();
        }
        v.delete_needle(
            &mut Needle {
                id: NeedleId(2),
                cookie: Cookie(0x12345678),
                ..Needle::default()
            },
            false,
        )
        .unwrap();
        let before = v.collect_status().unwrap();
        assert_eq!((before.deleted_count, before.compaction_revision), (1, 0));
        v.compact_by_index(0, 0, |_| true).unwrap();
        v.commit_compact().unwrap();

        // A write right after the commit.
        let io = v.io_write_for_test();
        let reported = read_status_on_a_thread(&v);
        let waited = reported.recv_timeout(Duration::from_millis(100)).is_err();
        drop(io);
        assert!(
            waited,
            "the status read reported the volume as read before the commit"
        );
        let (status, _) = reported
            .recv_timeout(Duration::from_secs(5))
            .expect("the status read after the commit never finished");
        assert_eq!((status.deleted_count, status.compaction_revision), (0, 1));
        assert!(status.dat_file_size < before.dat_file_size);
    }

    /// A volume nothing has read yet has no status to report but its own, so
    /// the first read waits for the write in progress.
    #[test]
    fn test_first_status_read_waits_for_the_volume() {
        let tmp = TempDir::new().unwrap();
        let v = Arc::new(make_test_volume(tmp.path().to_str().unwrap()));

        let io = v.io_write_for_test();
        let reported = read_status_on_a_thread(&v);
        let waited = reported.recv_timeout(Duration::from_millis(100)).is_err();
        drop(io);
        assert!(waited, "the first status read did not wait");
        let (status, footprint) = reported
            .recv_timeout(Duration::from_secs(5))
            .expect("the first status read never finished");
        assert_eq!(status.file_count, 0);
        assert!(status.dat_file_size >= SUPER_BLOCK_SIZE as u64);
        assert!(footprint >= status.dat_file_size);
    }

    #[test]
    fn test_sync_to_disk_fails_for_a_closed_volume() {
        let tmp = TempDir::new().unwrap();
        let v = make_test_volume(tmp.path().to_str().unwrap());
        v.sync_to_disk().unwrap();
        v.close();
        assert!(v.sync_to_disk().is_err());
    }

    /// A closed volume is not reported from what was read before it closed.
    #[test]
    fn test_closed_volume_is_not_reported_from_an_earlier_read() {
        let tmp = TempDir::new().unwrap();
        let v = Arc::new(make_test_volume(tmp.path().to_str().unwrap()));
        v.write_needle(&mut status_test_needle(1), true, false)
            .unwrap();
        assert_eq!(v.collect_status().unwrap().file_count, 1);
        v.close();

        // Held, the closed volume is waited for, not reported as last read.
        let io = v.io_write_for_test();
        let reported = read_status_on_a_thread(&v);
        let waited = reported.recv_timeout(Duration::from_millis(100)).is_err();
        drop(io);
        assert!(
            waited,
            "the closed volume was reported from an earlier read"
        );
        let (status, footprint) = reported
            .recv_timeout(Duration::from_secs(5))
            .expect("the status read never finished");
        assert_eq!(status, VolumeStatus::default());
        assert_eq!(footprint, 0);

        // Nor once that read found it closed.
        let io = v.io_write_for_test();
        let reported = read_status_on_a_thread(&v);
        let waited = reported.recv_timeout(Duration::from_millis(100)).is_err();
        drop(io);
        assert!(
            waited,
            "the closed volume was reported from an earlier read"
        );
        assert!(reported.recv_timeout(Duration::from_secs(5)).is_ok());
    }

    #[test]
    fn test_volume_file_name() {
        assert_eq!(volume_file_name("/data", "", VolumeId(1)), "/data/1");
        assert_eq!(
            volume_file_name("/data", "pics", VolumeId(42)),
            "/data/pics_42"
        );
    }

    #[test]
    fn test_volume_create_and_load() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();

        let v = make_test_volume(dir);
        assert_eq!(v.version(), VERSION_3);
        assert_eq!(v.file_count(), 0);
        assert_eq!(v.content_size(), 0);

        // .dat and .idx files should exist
        assert!(Path::new(&v.file_name(".dat")).exists());
        assert!(Path::new(&v.file_name(".idx")).exists());
    }

    #[test]
    fn binary_search_reports_is_last_when_caller_is_caught_up() {
        // is_last drives the caught-up heartbeat; if it stops reporting true
        // for an up-to-date caller, the tail sender re-reads the whole volume.
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        let mut newest_ns = 0u64;
        for id in 1..=3u64 {
            let mut n = Needle {
                id: NeedleId(id),
                cookie: Cookie(0x12345678),
                data: vec![b'x'; 64],
                data_size: 64,
                flags: 0,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();
            newest_ns = n.append_at_ns;
        }
        assert!(newest_ns > 0, "needles must carry an append timestamp");

        // Caught up: asking from the newest timestamp has nothing newer.
        let (_offset, is_last) = v.binary_search_by_append_at_ns(newest_ns).unwrap();
        assert!(
            is_last,
            "a caller at the newest append_at_ns must be reported as caught up"
        );

        // And from beyond the newest, likewise.
        let (_offset, is_last_future) = v
            .binary_search_by_append_at_ns(newest_ns + 1_000_000_000)
            .unwrap();
        assert!(
            is_last_future,
            "a caller ahead of the newest needle must be reported as caught up"
        );
    }

    #[test]
    fn search_tail_sends_each_record_after_the_position() {
        // Records are not always in the order of their append times: a vacuum
        // writes them in key order, and a repair copies them with their
        // original time. Mirrors Go's TestSearchTail.
        let tmp = TempDir::new().unwrap();
        let v = make_test_volume(tmp.path().to_str().unwrap());
        let write_to = |v: &Volume, id: u64, fill: u8| {
            let mut n = Needle {
                id: NeedleId(id),
                cookie: Cookie(0x12345678),
                data: vec![fill; 64],
                data_size: 64,
                flags: 0,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();
            n.append_at_ns
        };
        let write = |id: u64, fill: u8| write_to(&v, id, fill);
        let vacuum = || {
            v.compact_by_index(0, 0, |_| true).unwrap();
            v.commit_compact().unwrap();
        };
        let ids = |plan: Option<DatScanPlan>| -> Vec<u64> {
            plan.iter()
                .flat_map(scan_all)
                .map(|(header, _, _)| Needle::parse_header(&header).1.0)
                .collect()
        };
        let plan_of = |search: Result<Option<TailSearch>, VolumeError>| {
            search.unwrap().and_then(|s| s.into_plan().unwrap())
        };
        let mut position = TailPosition::default();
        let mut search = |since_ns: u64| plan_of(v.search_tail(since_ns, &mut position));

        write(1, b'a');
        let since = write(2, b'a');
        write(3, b'a');
        assert_eq!(ids(search(since)), [3], "append order");
        assert!(search(since).is_none(), "nothing new");

        let since = write(2, b'b');
        let nv = {
            let io = v.io.read().unwrap();
            io.nm.as_ref().unwrap().get(NeedleId(1)).unwrap().unwrap()
        };
        let old_record = v
            .read_needle_blob(nv.offset.to_actual_offset(), nv.size)
            .unwrap();
        write(1, b'b');
        assert_eq!(ids(search(since)), [2, 1], "overwrites");
        v.write_needle_blob_and_index(NeedleId(1), &old_record, nv.size)
            .unwrap();
        assert_eq!(ids(search(since)), [1], "a record with an old append time");

        let since = write(4, b'a');
        write(2, b'c');
        write(5, b'a');
        vacuum();
        let first = v.search_tail(since, &mut TailPosition::default());
        assert_eq!(ids(plan_of(first)), [2, 5], "the first pass after a vacuum");
        assert_eq!(ids(search(since)), [2, 5], "a tail from before the vacuum");
        assert!(search(since).is_none(), "nothing new after it");
        let latest = write(5, b'b');
        let skips_all = v.search_tail(latest, &mut TailPosition::default());
        let mut asked = 0;
        let proceed = || {
            asked += 1;
            ControlFlow::Break(())
        };
        let visit = |_: RawNeedle<'_>| panic!("a record the caller has");
        plan_of(skips_all).unwrap().scan(proceed, visit).unwrap();
        assert_eq!(asked, 1, "a scan ends before a record it skips");
        assert_eq!(ids(search(since)), [5], "the overwrite");
        write(6, b'a');
        let found = v.search_tail(since, &mut position);
        write(7, b'a');
        assert_eq!(
            ids(plan_of(found)),
            [6],
            "only what was there at the search"
        );
        let found = v.search_tail(since, &mut position);
        assert_eq!(ids(plan_of(found)), [7], "a write during the pass");

        let tmp = TempDir::new().unwrap();
        let replaced = make_test_volume(tmp.path().to_str().unwrap());
        let mut position = TailPosition::default();
        let since = write_to(&replaced, 1, b'a');
        assert!(
            replaced
                .search_tail(since, &mut position)
                .unwrap()
                .is_none()
        );
        let tmp = TempDir::new().unwrap();
        let replacement = make_test_volume(tmp.path().to_str().unwrap());
        write_to(&replacement, 2, b'a');
        let found = replacement.search_tail(since, &mut position);
        assert_eq!(ids(plan_of(found)), [2], "a volume that took its place");
    }

    #[test]
    fn tail_search_fails_on_a_short_index() {
        let tmp = TempDir::new().unwrap();
        let mut v = make_test_volume(tmp.path().to_str().unwrap());
        write_test_needle(&mut v, 1, b"lacks");
        write_test_needle(&mut v, 2, b"lacks");
        let found = v.search_tail(0, &mut TailPosition::default());
        let idx_file = OpenOptions::new()
            .write(true)
            .open(v.file_name(".idx"))
            .unwrap();
        idx_file.set_len(NEEDLE_MAP_ENTRY_SIZE as u64).unwrap();
        assert!(found.unwrap().unwrap().into_plan().is_err());
    }

    #[test]
    fn tail_scan_fails_on_a_record_that_passes_its_end() {
        let tmp = TempDir::new().unwrap();
        let mut v = make_test_volume(tmp.path().to_str().unwrap());
        write_test_needle(&mut v, 1, b"lacks");
        write_test_needle(&mut v, 2, b"lacks");
        let found = v.search_tail(0, &mut TailPosition::default());
        let plan = found.unwrap().unwrap().into_plan().unwrap().unwrap();
        let mut dat_file = OpenOptions::new()
            .write(true)
            .open(v.file_name(".dat"))
            .unwrap();
        let size_at = plan.from + (NEEDLE_HEADER_SIZE - SIZE_SIZE) as u64;
        dat_file.seek(SeekFrom::Start(size_at)).unwrap();
        dat_file.write_all(&i32::MAX.to_be_bytes()).unwrap();
        let scanned = plan.scan(|| ControlFlow::Continue(()), |_| ControlFlow::Continue(()));
        assert!(scanned.is_err());
    }

    #[cfg(unix)]
    #[test]
    fn tail_search_outlives_a_vacuum_commit() {
        // The index rows are read with the store guard released, so a vacuum
        // commit can land first. They must come from the index that was searched.
        let tmp = TempDir::new().unwrap();
        let mut v = make_test_volume(tmp.path().to_str().unwrap());
        let since = write_test_needle(&mut v, 1, b"has");
        write_test_needle(&mut v, 2, b"lacks");
        write_test_needle(&mut v, 2, b"lacks, overwritten");
        let found = v.search_tail(since, &mut TailPosition::default());
        v.compact_by_index(0, 0, |_| true).unwrap();
        v.commit_compact().unwrap();

        let plan = found.unwrap().unwrap().into_plan().unwrap().unwrap();
        let ids: Vec<NeedleId> = scan_all(&plan)
            .iter()
            .map(|(header, _, _)| Needle::parse_header(header).1)
            .collect();
        assert_eq!(ids, [NeedleId(2), NeedleId(2)]);
    }

    #[test]
    fn binary_search_does_not_report_is_last_when_data_is_newer() {
        // Complement: a behind caller must NOT be caught up, or tailing loses data.
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        let mut first_ns = 0u64;
        for id in 1..=3u64 {
            let mut n = Needle {
                id: NeedleId(id),
                cookie: Cookie(0x12345678),
                data: vec![b'y'; 64],
                data_size: 64,
                flags: 0,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();
            if id == 1 {
                first_ns = n.append_at_ns;
            }
        }

        let (_offset, is_last) = v.binary_search_by_append_at_ns(first_ns).unwrap();
        assert!(
            !is_last,
            "a caller behind the newest needle must NOT be reported as caught up"
        );
    }

    #[test]
    fn binary_search_does_not_report_is_last_when_only_a_delete_is_newer() {
        // A delete is data the tail must ship. A caught-up caller before the
        // delete must be sent to scan from the tombstone, not handed a heartbeat.
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        let mut newest_ns = 0u64;
        for id in 1..=3u64 {
            let mut n = Needle {
                id: NeedleId(id),
                cookie: Cookie(0x12345678),
                data: vec![b'z'; 64],
                data_size: 64,
                flags: 0,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();
            newest_ns = n.append_at_ns;
        }
        let (_offset, is_last) = v.binary_search_by_append_at_ns(newest_ns).unwrap();
        assert!(is_last, "precondition: the caller starts caught up");

        v.delete_needle(
            &mut Needle {
                id: NeedleId(2),
                cookie: Cookie(0x12345678),
                ..Needle::default()
            },
            false,
        )
        .unwrap();

        let (offset, is_last) = v.binary_search_by_append_at_ns(newest_ns).unwrap();
        assert!(
            !is_last,
            "a caller older than a trailing delete must NOT be reported as caught up"
        );

        // Scan and filter exactly as volume_tail_sender does: the tombstone,
        // and only the tombstone, is newer than the caller.
        let shipped: Vec<u64> =
            scan_all(&v.dat_scan_plan(offset.to_actual_offset() as u64).unwrap())
                .into_iter()
                .map(|(_, _, append_at_ns)| append_at_ns)
                .filter(|&append_at_ns| append_at_ns > newest_ns)
                .collect();
        assert_eq!(shipped.len(), 1, "the tail must ship the tombstone");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn compact_preallocates_cpd() {
        use std::os::unix::fs::MetadataExt;
        use std::os::unix::io::AsRawFd;
        const PREALLOCATE: u64 = 1 << 20;
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let probe = File::create(tmp.path().join("probe")).unwrap();
        // SAFETY: fd is borrowed from the live probe File.
        if unsafe { libc::fallocate(probe.as_raw_fd(), 1, 0, PREALLOCATE as libc::off_t) } != 0 {
            eprintln!("fallocate unsupported here, skipping");
            return;
        }
        let v = make_test_volume(dir);
        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(0x12345678),
            data: vec![7; 64],
            data_size: 64,
            ..Needle::default()
        };
        v.write_needle(&mut n, true, false).unwrap();
        v.compact_by_index(PREALLOCATE, 0, |_| true).unwrap();
        let md = fs::metadata(v.file_name(".cpd")).unwrap();
        assert!(md.len() < PREALLOCATE, ".cpd size {}", md.len());
        assert!(
            md.blocks() * 512 >= PREALLOCATE,
            "allocated {}",
            md.blocks() * 512
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn trim_preallocation_keeps_written_and_keep() {
        use std::os::unix::fs::{FileExt, MetadataExt};
        use std::os::unix::io::AsRawFd;
        const MIB: u64 = 1 << 20;
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("1.cpd");
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)
            .unwrap();
        // SAFETY: an all-zero statfs is a valid value of the plain C struct.
        let mut st: libc::statfs = unsafe { std::mem::zeroed() };
        // SAFETY: fd is borrowed from f and st is a valid out-parameter.
        assert_eq!(unsafe { libc::fstatfs(f.as_raw_fd(), &mut st) }, 0);
        // SAFETY: fd is borrowed from the live f.
        if st.f_type as i64 == 0x5846_5342
            || unsafe { libc::fallocate(f.as_raw_fd(), 1, 0, (8 * MIB) as libc::off_t) } != 0
        {
            eprintln!("XFS rounds allocation or fallocate is unsupported, skipping");
            return;
        }
        f.write_all_at(&vec![0u8; MIB as usize], 0).unwrap();
        let allocated = || fs::metadata(&path).unwrap().blocks() * 512;

        trim_preallocation(&f, 3 * MIB, 8 * MIB);
        assert!(
            (3 * MIB..=4 * MIB).contains(&allocated()),
            "{}",
            allocated()
        );
        trim_preallocation(&f, 0, 8 * MIB);
        assert!((MIB..=2 * MIB).contains(&allocated()), "{}", allocated());
        assert_eq!(fs::metadata(&path).unwrap().len(), MIB);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn extent_size_hint_skips_other_filesystems() {
        use std::os::unix::io::AsRawFd;
        assert_eq!(std::mem::size_of::<FsXattr>(), 28);
        let tmp = TempDir::new().unwrap();
        let f = File::create(tmp.path().join("1.dat")).unwrap();
        // SAFETY: an all-zero statfs is a valid value of the plain C struct.
        let mut st: libc::statfs = unsafe { std::mem::zeroed() };
        // SAFETY: fd is borrowed from f and st is a valid out-parameter.
        assert_eq!(unsafe { libc::fstatfs(f.as_raw_fd(), &mut st) }, 0);
        let applied = set_extent_size_hint(&f).unwrap();
        assert_eq!(applied, st.f_type as i64 == 0x5846_5342);
    }

    #[test]
    fn binary_search_on_compacted_volume_still_reports_a_later_write() {
        // Compaction rewrites .idx in needle-id order, so append_at_ns is no
        // longer monotonic by row: an overwritten key can sit before an older
        // one. The caller's since_ns is the last row's timestamp, so such rows
        // were already in the files it copied. A write made afterwards is
        // appended as the final row, which the search cannot step past.
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut v = make_test_volume(dir);

        let write = |v: &mut Volume, id: u64, byte: u8| {
            let mut n = Needle {
                id: NeedleId(id),
                cookie: Cookie(0x12345678),
                data: vec![byte; 64],
                data_size: 64,
                flags: 0,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();
            n.append_at_ns
        };
        write(&mut v, 1, b'c');
        let key2_ns = write(&mut v, 2, b'c');
        let key1_ns = write(&mut v, 1, b'd'); // genuine overwrite: different data
        assert!(
            key1_ns > key2_ns,
            "precondition: the overwrite must append a newer record, not dedup"
        );
        v.compact_by_index(0, 0, |_| true).unwrap();
        v.commit_compact().unwrap();

        let (_offset, is_last) = v.binary_search_by_append_at_ns(key2_ns).unwrap();
        assert!(
            is_last,
            "precondition: compaction ordered .idx by key, so key 2 is the final row"
        );

        let key3_ns = write(&mut v, 3, b'c');
        let (offset, is_last) = v.binary_search_by_append_at_ns(key2_ns).unwrap();
        assert!(
            !is_last,
            "a write after compaction is the final row and must not be hidden"
        );
        let shipped: Vec<u64> =
            scan_all(&v.dat_scan_plan(offset.to_actual_offset() as u64).unwrap())
                .into_iter()
                .map(|(_, _, append_at_ns)| append_at_ns)
                .filter(|&append_at_ns| append_at_ns > key2_ns)
                .collect();
        assert!(
            shipped.contains(&key3_ns),
            "the tail must ship the write made after compaction"
        );
    }

    #[test]
    fn resume_by_last_entry_carries_index_only_tombstones() {
        // A remote-tier delete leaves an offset-0 tombstone in .idx with no
        // .dat record: the row still names a position a copy can end on or
        // resume past, so it is matched by key and size rather than diverging.
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut v = make_test_volume(dir);
        for id in 1..=5u64 {
            write_test_needle(&mut v, id, &[id as u8; 64]);
        }

        let entry_at = |v: &Volume, m: i64| {
            let (key, offset, size) = v.read_index_entry(m).unwrap();
            let io = v.io.read().unwrap();
            let mut header = [0u8; NEEDLE_HEADER_SIZE];
            v.read_exact_at_backend(&io, &mut header, offset.to_actual_offset() as u64)
                .unwrap();
            let (cookie, _id, _s) = Needle::parse_header(&header);
            (key, cookie, size)
        };

        // a copy whose tail is the replica's tail is already up to date
        let (key, cookie, size) = entry_at(&v, 4);
        let (_offset, up_to_date) = v
            .resume_by_last_entry(
                5,
                key,
                cookie,
                size,
                v.hash_index_entries(5).unwrap(),
                v.index_file_size(),
            )
            .unwrap();
        assert!(up_to_date);

        // a remote-tier tombstone is a valid boundary matched on key and size
        v.io.write()
            .unwrap()
            .nm
            .as_mut()
            .unwrap()
            .delete(NeedleId(4), Offset::default())
            .unwrap();
        let (_offset, up_to_date) = v
            .resume_by_last_entry(
                6,
                NeedleId(4),
                Cookie(0),
                TOMBSTONE_FILE_SIZE,
                v.hash_index_entries(6).unwrap(),
                v.index_file_size(),
            )
            .unwrap();
        assert!(up_to_date);

        // a resume past it keeps going to the next record with .dat bytes
        write_test_needle(&mut v, 6, b"x");
        let (key, cookie, size) = entry_at(&v, 4);
        let (offset, up_to_date) = v
            .resume_by_last_entry(
                5,
                key,
                cookie,
                size,
                v.hash_index_entries(5).unwrap(),
                v.index_file_size(),
            )
            .unwrap();
        assert!(!up_to_date);
        let (_k, want, _s) = v.read_index_entry(6).unwrap();
        assert_eq!(offset, want);

        // a copy ahead of only tombstones resumes with no .dat left to send
        v.io.write()
            .unwrap()
            .nm
            .as_mut()
            .unwrap()
            .delete(NeedleId(5), Offset::default())
            .unwrap();
        let (key, cookie, size) = entry_at(&v, 6);
        let (offset, up_to_date) = v
            .resume_by_last_entry(
                7,
                key,
                cookie,
                size,
                v.hash_index_entries(7).unwrap(),
                v.index_file_size(),
            )
            .unwrap();
        assert!(!up_to_date);
        assert!(offset.is_zero());
    }

    #[test]
    fn dat_size_covered_by_index_ends_at_last_record() {
        // A copy must not stream past the last record the index rows cover:
        // bytes appended after the bound have no row to carry them.
        // Mirrors Go's TestDatSizeCoveredByIndex.
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut v = make_test_volume(dir);
        for id in 1..=3u64 {
            write_test_needle(&mut v, id, &[id as u8; 64]);
        }
        let dat_size = v.dat_file_size().unwrap();
        let idx_size = v.index_file_size();
        assert_eq!(v.dat_size_covered_by_index(idx_size).unwrap(), dat_size);

        // a bound partway through ends where the next record begins
        let (_k, next, _s) = v.read_index_entry(2).unwrap();
        assert_eq!(
            v.dat_size_covered_by_index(2 * NEEDLE_MAP_ENTRY_SIZE as u64)
                .unwrap(),
            next.to_actual_offset() as u64
        );

        // index-only tombstones past the bound still resolve to the last record
        v.io.write()
            .unwrap()
            .nm
            .as_mut()
            .unwrap()
            .delete(NeedleId(3), Offset::default())
            .unwrap();
        assert_eq!(
            v.dat_size_covered_by_index(v.index_file_size()).unwrap(),
            dat_size
        );
    }

    #[test]
    fn dat_size_covered_by_index_key_sorted() {
        // A key-sorted .idx ends on the highest-key row, which need not be
        // the record physically last in .dat — the bound must still cover
        // the whole covered tail. Mirrors Go's
        // TestDatSizeCoveredByIndexKeySorted.
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut v = make_test_volume(dir);
        for id in [2u64, 3, 1] {
            write_test_needle(&mut v, id, &[id as u8; 64]);
        }
        let dat_size = v.dat_file_size().unwrap();
        let idx_size = v.index_file_size();

        // rewrite the .idx sorted by key, as rebuilds do
        let idx_path = v.file_name(".idx");
        let content = fs::read(&idx_path).unwrap();
        let mut rows: Vec<&[u8]> = content.chunks(NEEDLE_MAP_ENTRY_SIZE).collect();
        rows.sort_by_key(|row| idx_entry_from_bytes(row).0);
        let sorted: Vec<u8> = rows.concat();
        fs::write(&idx_path, sorted).unwrap();

        assert_eq!(v.dat_size_covered_by_index(idx_size).unwrap(), dat_size);
    }

    #[test]
    fn dat_scan_plan_visits_needles_and_tombstones_in_file_order() {
        // The tail ships exactly what the scan visits, so the scan must cover
        // the file record by record: the on-disk bytes, in file order,
        // tombstones included.
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut v = make_test_volume(dir);
        let written: Vec<u64> = (1..=3u64)
            .map(|id| write_test_needle(&mut v, id, b"scan"))
            .collect();
        v.delete_needle(
            &mut Needle {
                id: NeedleId(2),
                cookie: Cookie(0x12345678),
                ..Needle::default()
            },
            false,
        )
        .unwrap();

        let sb_size = v.super_block().block_size() as u64;
        let records = scan_all(&v.dat_scan_plan(sb_size).unwrap());
        let dat = std::fs::read(v.file_name(".dat")).unwrap();

        assert_eq!(records.len(), 4, "three writes and one tombstone");
        let mut offset = sb_size as usize;
        for (header, body, _) in &records {
            assert_eq!(&dat[offset..offset + header.len()], header.as_slice());
            offset += header.len();
            assert_eq!(&dat[offset..offset + body.len()], body.as_slice());
            offset += body.len();
        }
        assert_eq!(offset, dat.len(), "the scan must reach the end of the file");

        let ids: Vec<NeedleId> = records
            .iter()
            .map(|(header, _, _)| Needle::parse_header(header).1)
            .collect();
        assert_eq!(
            ids,
            vec![NeedleId(1), NeedleId(2), NeedleId(3), NeedleId(2)]
        );
        let stamps: Vec<u64> = records.iter().map(|r| r.2).collect();
        assert_eq!(&stamps[..3], written.as_slice());
        assert!(stamps[3] > stamps[2], "the tombstone is the newest record");
    }

    #[cfg(unix)]
    #[test]
    fn dat_scan_plan_outlives_a_vacuum_commit() {
        // The tail sender drops the store guard before scanning, so a vacuum
        // commit can land mid-scan. The commit renames .cpd over .dat; a plan
        // taken before it must keep reading the file its offset was resolved
        // against, not the compacted one.
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut v = make_test_volume(dir);
        write_test_needle(&mut v, 1, b"first");
        write_test_needle(&mut v, 2, b"second");
        write_test_needle(&mut v, 1, b"first, overwritten");

        let sb_size = v.super_block().block_size() as u64;
        let before = scan_all(&v.dat_scan_plan(sb_size).unwrap());
        let plan = v.dat_scan_plan(sb_size).unwrap();
        let old_len = std::fs::metadata(v.file_name(".dat")).unwrap().len();

        v.compact_by_index(0, 0, |_| true).unwrap();
        v.commit_compact().unwrap();
        let new_len = std::fs::metadata(v.file_name(".dat")).unwrap().len();
        assert!(
            new_len < old_len,
            "precondition: the commit swapped in a smaller .dat"
        );

        assert_eq!(scan_all(&plan), before);
    }

    #[cfg(unix)]
    #[test]
    fn dat_scan_plan_outlives_volume_destroy() {
        // Unmount or delete can land mid-scan too. The plan holds a handle,
        // not a path, so it finishes reading what was there.
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut v = make_test_volume(dir);
        write_test_needle(&mut v, 1, b"going");
        write_test_needle(&mut v, 2, b"gone");

        let sb_size = v.super_block().block_size() as u64;
        let before = scan_all(&v.dat_scan_plan(sb_size).unwrap());
        let plan = v.dat_scan_plan(sb_size).unwrap();
        let dat_path = v.file_name(".dat");

        v.destroy(false, false, false).unwrap();
        assert!(
            !Path::new(&dat_path).exists(),
            "precondition: destroy removed .dat"
        );

        assert_eq!(scan_all(&plan), before);
    }

    #[test]
    fn dat_scan_plan_fails_when_the_snapshot_is_truncated() {
        // Unmount followed by a VolumeCopy of the same id reopens .dat with
        // truncate(true) on the inode a running plan holds. Every byte below
        // the captured end existed when the plan was taken, so a short read
        // there is an incomplete pass, not the end of the data: the stream
        // must fail rather than let volume.move take a partial tail as
        // complete.
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut v = make_test_volume(dir);
        write_test_needle(&mut v, 1, b"kept");
        write_test_needle(&mut v, 2, b"cut off");

        let sb_size = v.super_block().block_size() as u64;
        let first_record_len = {
            let records = scan_all(&v.dat_scan_plan(sb_size).unwrap());
            assert_eq!(records.len(), 2, "precondition: two records on disk");
            (records[0].0.len() + records[0].1.len()) as u64
        };
        let plan = v.dat_scan_plan(sb_size).unwrap();
        let end = plan.end;

        // Truncate through the header of the second record.
        let second = sb_size + first_record_len;
        OpenOptions::new()
            .write(true)
            .open(v.file_name(".dat"))
            .unwrap()
            .set_len(second + NEEDLE_HEADER_SIZE as u64 / 2)
            .unwrap();

        let mut visited = Vec::new();
        let err = plan
            .scan(|| ControlFlow::Continue(()), |n| {
                visited.push(n.append_at_ns);
                ControlFlow::Continue(())
            })
            .unwrap_err();
        assert_eq!(visited.len(), 1, "the intact first record is still visited");
        match err {
            VolumeError::Io(e) => {
                assert_eq!(e.kind(), io::ErrorKind::UnexpectedEof);
                let msg = e.to_string();
                assert!(msg.contains("truncated"), "{msg}");
                assert!(msg.contains(&format!("snapshot end {end}")), "{msg}");
            }
            other => panic!("expected an I/O error, got {other:?}"),
        }
    }

    #[test]
    fn dat_scan_plan_stops_at_the_snapshot_end() {
        // The end bound is read under the guard, while no append can be in
        // flight. A record appended after the plan belongs to the next pass.
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut v = make_test_volume(dir);
        let first_ns = write_test_needle(&mut v, 1, b"before");

        let plan = v
            .dat_scan_plan(v.super_block().block_size() as u64)
            .unwrap();
        write_test_needle(&mut v, 2, b"after");

        let stamps: Vec<u64> = scan_all(&plan).into_iter().map(|r| r.2).collect();
        assert_eq!(stamps, vec![first_ns]);
    }

    #[test]
    fn dat_scan_plan_stops_when_the_visitor_breaks() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut v = make_test_volume(dir);
        for id in 1..=3u64 {
            write_test_needle(&mut v, id, b"brk");
        }

        let mut visited = 0;
        v.dat_scan_plan(v.super_block().block_size() as u64)
            .unwrap()
            .scan(|| ControlFlow::Continue(()), |_| {
                visited += 1;
                ControlFlow::Break(())
            })
            .unwrap();
        assert_eq!(visited, 1);
    }

    #[test]
    fn dat_scan_plan_ends_the_pass_at_a_corrupt_header() {
        // A negative size is a corrupt header: the record length it implies
        // cannot advance the scan past it, so the pass fails. A size running
        // past the end bound, like one near i32::MAX, cannot be a complete
        // record and ends the pass after the records before it, without
        // reading or allocating the bogus body.
        for bad_size in [-1000, i32::MAX] {
            let tmp = TempDir::new().unwrap();
            let dir = tmp.path().to_str().unwrap();
            let mut v = make_test_volume(dir);
            write_test_needle(&mut v, 1, b"good");

            let sb_size = v.super_block().block_size() as u64;
            let dat_path = v.file_name(".dat");
            let start = sb_size as usize;
            let mut bad =
                std::fs::read(&dat_path).unwrap()[start..start + NEEDLE_HEADER_SIZE].to_vec();
            Size(bad_size).to_bytes(&mut bad[COOKIE_SIZE + NEEDLE_ID_SIZE..NEEDLE_HEADER_SIZE]);
            // Bytes after the header, so the size check stops the walk, not EOF.
            bad.extend_from_slice(&[0u8; 64]);
            OpenOptions::new()
                .append(true)
                .open(&dat_path)
                .unwrap()
                .write_all(&bad)
                .unwrap();

            let mut visited = 0;
            let result = v.dat_scan_plan(sb_size).unwrap().scan(|| ControlFlow::Continue(()), |_| {
                visited += 1;
                ControlFlow::Continue(())
            });
            if bad_size < 0 {
                let err = result.unwrap_err();
                assert!(
                    matches!(&err, VolumeError::Io(e) if e.kind() == io::ErrorKind::InvalidData),
                    "size {bad_size}: expected a corrupt-data error, got {err:?}"
                );
            } else {
                result.unwrap();
            }
            assert_eq!(visited, 1, "size {bad_size}: only the good record");
        }
    }

    #[test]
    fn dat_scan_plan_fails_when_the_record_body_is_corrupt() {
        // A record can fit inside the captured snapshot and still fail needle
        // parsing. The tail must surface that failure instead of emitting a
        // raw record with a zero append timestamp and reporting a clean pass.
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut v = make_test_volume(dir);
        write_test_needle(&mut v, 1, b"good");

        let sb_size = v.super_block().block_size() as u64;
        let plan = v.dat_scan_plan(sb_size).unwrap();

        let mut dat = OpenOptions::new()
            .write(true)
            .open(v.file_name(".dat"))
            .unwrap();
        dat.seek(SeekFrom::Start(sb_size + NEEDLE_HEADER_SIZE as u64))
            .unwrap();
        dat.write_all(&u32::MAX.to_be_bytes()).unwrap();
        drop(dat);

        let mut visited = 0;
        let err = plan
            .scan(|| ControlFlow::Continue(()), |_| {
                visited += 1;
                ControlFlow::Continue(())
            })
            .unwrap_err();

        assert_eq!(visited, 0, "the corrupt record must not be emitted");
        assert!(
            matches!(err, VolumeError::Needle(_)),
            "expected a needle parse error, got {err:?}"
        );
    }

    fn append_corrupt_header(v: &Volume, size: i32) {
        let mut dat = OpenOptions::new()
            .append(true)
            .open(v.file_name(".dat"))
            .unwrap();
        let mut corrupt = [0u8; NEEDLE_HEADER_SIZE];
        NeedleId(99).to_bytes(&mut corrupt[4..12]);
        Size(size).to_bytes(&mut corrupt[12..16]);
        dat.write_all(&corrupt).unwrap();
    }

    #[test]
    fn dat_scan_plan_fails_at_a_header_it_cannot_advance_past() {
        // A size so negative the record length is zero or less cannot be
        // advanced past; the pass must fail rather than end early and let a
        // truncated tail look complete.
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut v = make_test_volume(dir);
        write_test_needle(&mut v, 1, b"good");
        append_corrupt_header(&v, -100);

        let plan = v
            .dat_scan_plan(v.super_block().block_size() as u64)
            .unwrap();
        let mut visited = 0;
        let err = plan
            .scan(|| ControlFlow::Continue(()), |_| {
                visited += 1;
                ControlFlow::Continue(())
            })
            .unwrap_err();

        assert_eq!(
            visited, 1,
            "the record before the corrupt header is visited"
        );
        assert!(
            matches!(&err, VolumeError::Io(e) if e.kind() == io::ErrorKind::InvalidData),
            "expected a corrupt-data error, got {err:?}"
        );
    }

    #[test]
    fn test_volume_write_read() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        // Write a needle
        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(0x12345678),
            data: b"hello world".to_vec(),
            data_size: 11,
            flags: 0,
            ..Needle::default()
        };
        let (offset, size, unchanged) = v.write_needle(&mut n, true, false).unwrap();
        assert!(!unchanged);
        assert!(offset > 0); // after superblock
        assert!(size.0 > 0);
        assert_eq!(v.file_count(), 1);

        // Read it back
        let mut read_n = Needle {
            id: NeedleId(1),
            ..Needle::default()
        };
        let count = v.read_needle(&mut read_n).unwrap();
        assert_eq!(count, 11);
        assert_eq!(read_n.data, b"hello world");
        assert_eq!(read_n.cookie, Cookie(0x12345678));
    }

    /// With `must_meta_only` set, the payload is skipped whatever the needle's
    /// size and whether it is compressed. This is the option a delete uses. A
    /// chunk manifest is the exception: its data is still read, because a
    /// delete needs it to find the chunks. Mirrors Go's
    /// TestReadNeedleMustMetaOnly.
    #[test]
    fn test_read_needle_must_meta_only() {
        let tmp = TempDir::new().unwrap();
        let v = make_test_volume(tmp.path().to_str().unwrap());
        let data = vec![7u8; 8192];
        let mut plain = Needle {
            id: NeedleId(1),
            cookie: Cookie(0x1234),
            data: data.clone(),
            data_size: data.len() as u32,
            ..Needle::default()
        };
        v.write_needle(&mut plain, true, false).unwrap();
        let mut manifest = Needle {
            id: NeedleId(2),
            data: b"{}".to_vec(),
            data_size: 2,
            ..Needle::default()
        };
        manifest.set_is_chunk_manifest();
        v.write_needle(&mut manifest, true, false).unwrap();

        let read = |id: u64, read_option: &mut ReadOption| {
            let mut n = Needle {
                id: NeedleId(id),
                ..Needle::default()
            };
            v.read_needle_with_option(&mut n, read_option).unwrap();
            n
        };
        let meta_only = || ReadOption {
            attempt_meta_only: true,
            must_meta_only: true,
            ..ReadOption::default()
        };

        let mut read_option = meta_only();
        let n = read(1, &mut read_option);
        assert!(read_option.is_meta_only);
        assert!(n.data.is_empty(), "{} bytes of data read", n.data.len());
        assert_eq!(n.cookie, Cookie(0x1234));
        assert_eq!(n.data_size as usize, data.len());

        // Without `must_meta_only`, the needle is read in full.
        let mut read_option = ReadOption::default();
        let n = read(1, &mut read_option);
        assert!(!read_option.is_meta_only);
        assert_eq!(n.data, data);

        let mut read_option = meta_only();
        let n = read(2, &mut read_option);
        assert!(!read_option.is_meta_only);
        assert_eq!(n.data, b"{}");

        // The option is reused: a metadata-only result from the first read
        // must not carry over and skip the chunk manifest's data.
        let mut read_option = meta_only();
        read(1, &mut read_option);
        assert!(read_option.is_meta_only);
        let n = read(2, &mut read_option);
        assert!(!read_option.is_meta_only);
        assert_eq!(n.data, b"{}");

        // A compressed needle is no exception: a delete needs none of its data
        // either. One whose data is damaged can be deleted, and a vacuum then
        // leaves it out.
        let mut compressed = Needle {
            id: NeedleId(3),
            cookie: Cookie(0x5678),
            data: data.clone(),
            data_size: data.len() as u32,
            ..Needle::default()
        };
        compressed.set_is_compressed();
        v.write_needle(&mut compressed, true, false).unwrap();
        let offset = {
            let io = v.io.read().unwrap();
            let nv = io.nm.as_ref().unwrap().get(NeedleId(3)).unwrap();
            nv.expect("the needle is in the index")
                .offset
                .to_actual_offset()
        };
        let mut dat = OpenOptions::new()
            .write(true)
            .open(v.file_name(".dat"))
            .unwrap();
        dat.seek(SeekFrom::Start(
            offset as u64 + (NEEDLE_HEADER_SIZE + DATA_SIZE_SIZE) as u64,
        ))
        .unwrap();
        dat.write_all(&[!data[0]]).unwrap();
        v.sync_to_disk().unwrap();

        let mut read_option = meta_only();
        let mut n = read(3, &mut read_option);
        assert!(read_option.is_meta_only);
        assert!(n.is_compressed());
        assert_eq!(n.cookie, Cookie(0x5678));
        v.delete_needle(&mut n, false).unwrap();
        vacuum(&v);
        let mut n = Needle {
            id: NeedleId(3),
            ..Needle::default()
        };
        let err = v.read_needle(&mut n).unwrap_err();
        assert!(matches!(err, VolumeError::NotFound), "{err}");
    }

    /// A version 1 needle is a header, the data and a checksum: it has no data
    /// size field and no metadata after the data, so the metadata reader would
    /// take the whole payload for metadata and reject anything over 128 KiB.
    /// A read with `must_meta_only` must fall back to a full read.
    #[test]
    fn test_read_needle_must_meta_only_version_1() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let spec = VolumeSpec {
            version: VERSION_1,
            ..VolumeSpec::default()
        };
        let v = Volume::new(dir, dir, VolumeId(1), NeedleMapKind::InMemory, &spec).unwrap();
        assert_eq!(v.version(), VERSION_1);

        for (id, len) in [(1u64, 11usize), (2, 256 * 1024)] {
            let data: Vec<u8> = b"hello world".iter().copied().cycle().take(len).collect();
            // The server only writes version 2 and 3 records, so build the
            // version 1 record by hand.
            let size = Size(len as i32);
            let mut blob = vec![0u8; NEEDLE_HEADER_SIZE];
            Cookie(0x1234).to_bytes(&mut blob[0..COOKIE_SIZE]);
            NeedleId(id).to_bytes(&mut blob[COOKIE_SIZE..COOKIE_SIZE + NEEDLE_ID_SIZE]);
            size.to_bytes(&mut blob[COOKIE_SIZE + NEEDLE_ID_SIZE..NEEDLE_HEADER_SIZE]);
            blob.extend_from_slice(&data);
            blob.extend_from_slice(&CRC::new(&data).0.to_be_bytes());
            blob.resize(get_actual_size(size, VERSION_1) as usize, 0);
            v.write_needle_blob_and_index(NeedleId(id), &blob, size)
                .unwrap();

            let mut n = Needle {
                id: NeedleId(id),
                ..Needle::default()
            };
            let mut read_option = ReadOption {
                attempt_meta_only: true,
                must_meta_only: true,
                ..ReadOption::default()
            };
            v.read_needle_with_option(&mut n, &mut read_option).unwrap();
            assert!(!read_option.is_meta_only);
            assert_eq!(n.cookie, Cookie(0x1234));
            assert_eq!(n.data, data, "{len} byte needle");
        }
    }

    /// A durable write goes down the same path and lands the same data; the
    /// flush is extra work, not different work.
    #[test]
    fn test_volume_write_needle_fsync() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(0x12345678),
            data: b"durable payload".to_vec(),
            data_size: 15,
            flags: 0,
            ..Needle::default()
        };
        let (offset, _, unchanged) = v.write_needle(&mut n, true, true).unwrap();
        assert!(!unchanged);
        assert!(offset > 0);

        let mut read_n = Needle {
            id: NeedleId(1),
            ..Needle::default()
        };
        assert_eq!(v.read_needle(&mut read_n).unwrap(), 15);
        assert_eq!(read_n.data, b"durable payload");

        // rewriting the same content still dedups, so there is nothing to flush
        let mut same = Needle {
            id: NeedleId(1),
            cookie: Cookie(0x12345678),
            data: b"durable payload".to_vec(),
            data_size: 15,
            flags: 0,
            ..Needle::default()
        };
        let (_, _, unchanged) = v.write_needle(&mut same, true, true).unwrap();
        assert!(unchanged);
    }

    /// A durable write whose flush fails must leave nothing behind: the append
    /// comes off the .dat and the mapping it would have replaced still stands,
    /// with the volume's own accounting untouched.
    #[test]
    fn test_write_needle_failed_fsync_keeps_prior_mapping() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        let mut kept = Needle {
            id: NeedleId(1),
            cookie: Cookie(0xaa),
            data: b"first-copy".to_vec(),
            data_size: 10,
            ..Needle::default()
        };
        v.write_needle(&mut kept, true, true).unwrap();
        let prior =
            v.io.read()
                .unwrap()
                .nm
                .as_ref()
                .unwrap()
                .get(NeedleId(1))
                .unwrap()
                .unwrap();
        let dat_len_before = std::fs::metadata(v.file_name(".dat")).unwrap().len();
        let file_count_before = v.file_count();
        let content_size_before = v.content_size();

        v.fail_next_fsync_for_test(true);
        let mut replacement = Needle {
            id: NeedleId(1),
            cookie: Cookie(0xaa),
            data: b"second-copy".to_vec(),
            data_size: 11,
            ..Needle::default()
        };
        v.write_needle(&mut replacement, true, true).unwrap_err();
        v.fail_next_fsync_for_test(false);

        assert_eq!(
            std::fs::metadata(v.file_name(".dat")).unwrap().len(),
            dat_len_before,
            "the unflushed append should be off the .dat"
        );
        let now =
            v.io.read()
                .unwrap()
                .nm
                .as_ref()
                .unwrap()
                .get(NeedleId(1))
                .unwrap()
                .unwrap();
        assert_eq!(
            now.offset, prior.offset,
            "the mapping should never have moved"
        );
        assert_eq!(now.size, prior.size);
        assert_eq!(
            v.file_count(),
            file_count_before,
            "a rejected write must not count towards the volume"
        );
        assert_eq!(v.content_size(), content_size_before);

        let mut read_n = Needle {
            id: NeedleId(1),
            ..Needle::default()
        };
        assert_eq!(v.read_needle(&mut read_n).unwrap(), 10);
        assert_eq!(read_n.data, b"first-copy");
    }

    /// A durable write that dedups against an earlier non-durable one still has
    /// to flush the index. The row that earlier write left behind can be sitting
    /// in the page cache, so acking without flushing is the same false promise
    /// as skipping the flush on a fresh append.
    #[test]
    fn test_dedup_durable_write_flushes_the_index() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        let mut first = Needle {
            id: NeedleId(1),
            cookie: Cookie(0xaa),
            data: b"same-content".to_vec(),
            data_size: 12,
            ..Needle::default()
        };
        v.write_needle(&mut first, true, false).unwrap();

        v.fail_next_idx_sync_for_test(true);
        let mut same = Needle {
            id: NeedleId(1),
            cookie: Cookie(0xaa),
            data: b"same-content".to_vec(),
            data_size: 12,
            ..Needle::default()
        };
        let result = v.write_needle(&mut same, true, true);
        v.fail_next_idx_sync_for_test(false);

        assert!(
            result.is_err(),
            "a dedup hit must not be acked without flushing the index"
        );
        assert!(
            v.is_read_only(),
            "and the failed index flush quarantines the volume, dedup or not"
        );
    }

    /// A durable write whose index flush fails leaves the .dat record down and
    /// its row published but not guaranteed to come back. The volume stops
    /// taking writes rather than appending more past a record whose index may
    /// not survive a restart.
    #[test]
    fn test_write_needle_failed_idx_sync_quarantines_volume() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        v.fail_next_idx_sync_for_test(true);
        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(0xaa),
            data: b"index-never-flushed".to_vec(),
            data_size: 19,
            ..Needle::default()
        };
        v.write_needle(&mut n, true, true).unwrap_err();
        v.fail_next_idx_sync_for_test(false);

        assert!(
            v.is_read_only(),
            "a volume whose index flush failed must stop taking writes"
        );
        let mut later = Needle {
            id: NeedleId(2),
            cookie: Cookie(0xbb),
            data: b"should-be-refused".to_vec(),
            data_size: 17,
            ..Needle::default()
        };
        assert!(
            matches!(
                v.write_needle(&mut later, true, false),
                Err(VolumeError::ReadOnly(_))
            ),
            "later writes must not append past the record whose index is in doubt"
        );
    }

    /// A failed fsync whose .dat rollback cannot complete leaves the tail
    /// unverified, so the volume fails closed: reads and writes are refused,
    /// the state is persisted, and a reload stays quarantined.
    #[test]
    fn test_failed_rollback_marks_volume_unavailable() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        v.fail_next_fsync_for_test(true);
        v.fail_next_truncate_for_test(true);
        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(0xaa),
            data: b"never-landed".to_vec(),
            data_size: 12,
            ..Needle::default()
        };
        v.write_needle(&mut n, true, true).unwrap_err();
        v.fail_next_fsync_for_test(false);
        v.fail_next_truncate_for_test(false);

        assert!(v.is_read_only());
        assert!(v.unavailable_error().is_some());
        assert!(
            v.should_quarantine(),
            "an unavailable volume must stay out of heartbeats"
        );
        assert!(Path::new(&v.file_name(".unavailable")).exists());

        let mut read_n = Needle {
            id: NeedleId(1),
            ..Needle::default()
        };
        assert!(matches!(
            v.read_needle(&mut read_n),
            Err(VolumeError::Unavailable(_))
        ));
        let mut later = Needle {
            id: NeedleId(2),
            cookie: Cookie(0xbb),
            data: b"should-be-refused".to_vec(),
            data_size: 17,
            ..Needle::default()
        };
        assert!(matches!(
            v.write_needle(&mut later, true, true),
            Err(VolumeError::Unavailable(_))
        ));
        assert!(
            v.set_writable(false).is_err(),
            "a manual writable transition must not bypass quarantine"
        );
        assert!(v.unavailable_error().is_some());

        let reloaded = reload_volume(dir);
        assert!(reloaded.unavailable_error().is_some());
        assert!(reloaded.is_read_only());
        assert!(reloaded.should_quarantine());
        let mut read_n = Needle {
            id: NeedleId(1),
            ..Needle::default()
        };
        assert!(reloaded.read_needle(&mut read_n).is_err());
    }

    /// Same for a needle the failed write introduced: it never becomes visible,
    /// rather than being published and then tombstoned back out.
    #[test]
    fn test_write_needle_failed_fsync_publishes_nothing() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        let dat_len_before = std::fs::metadata(v.file_name(".dat")).unwrap().len();
        let file_count_before = v.file_count();

        v.fail_next_fsync_for_test(true);
        let mut fresh = Needle {
            id: NeedleId(7),
            cookie: Cookie(0x77),
            data: b"never-landed".to_vec(),
            data_size: 12,
            ..Needle::default()
        };
        v.write_needle(&mut fresh, true, true).unwrap_err();
        v.fail_next_fsync_for_test(false);

        assert_eq!(
            std::fs::metadata(v.file_name(".dat")).unwrap().len(),
            dat_len_before
        );
        assert!(
            v.io.read()
                .unwrap()
                .nm
                .as_ref()
                .unwrap()
                .get(NeedleId(7))
                .unwrap()
                .is_none(),
            "a needle that never reached the disk must not be indexed at all"
        );
        assert_eq!(v.file_count(), file_count_before);
        assert_eq!(
            v.deleted_count(),
            0,
            "nothing was written, so nothing was deleted"
        );

        let mut read_n = Needle {
            id: NeedleId(7),
            ..Needle::default()
        };
        assert!(v.read_needle(&mut read_n).is_err());
    }

    fn batch_needle(id: u64, cookie: u32, data: &[u8]) -> Needle {
        Needle {
            id: NeedleId(id),
            cookie: Cookie(cookie),
            data: data.to_vec(),
            data_size: data.len() as u32,
            ..Needle::default()
        }
    }

    fn dat_len(v: &Volume) -> u64 {
        std::fs::metadata(v.file_name(".dat")).unwrap().len()
    }

    #[test]
    fn test_durable_delete_syncs_tombstone() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        let mut writes: Vec<_> = (1..=2u64)
            .map(|id| (batch_needle(id, 0xaa, b"payload"), false))
            .collect();
        assert!(
            v.write_needles_grouped(&mut writes)
                .iter()
                .all(|r| r.is_ok())
        );
        assert_eq!(v.sync_counts_for_test(), (0, 0));

        v.delete_needle(&mut batch_needle(1, 0xaa, b""), false)
            .unwrap();
        assert_eq!(v.sync_counts_for_test(), (0, 0));

        let size = v
            .delete_needle(&mut batch_needle(2, 0xaa, b""), true)
            .unwrap();
        assert!(size.0 > 0);
        assert_eq!(v.sync_counts_for_test(), (1, 1));
    }

    #[test]
    fn test_delete_needle_failed_fsync_keeps_needle() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        let mut writes = vec![(batch_needle(1, 0xaa, b"payload"), false)];
        assert!(
            v.write_needles_grouped(&mut writes)
                .iter()
                .all(|r| r.is_ok())
        );

        v.fail_next_fsync_for_test(true);
        assert!(
            v.delete_needle(&mut batch_needle(1, 0xaa, b""), true)
                .is_err()
        );
        v.fail_next_fsync_for_test(false);

        let mut n = Needle {
            id: NeedleId(1),
            ..Needle::default()
        };
        v.read_needle(&mut n).unwrap();
        assert_eq!(n.data, b"payload");
    }

    #[test]
    fn test_durable_delete_syncs_after_unsynced_delete() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        let mut writes = vec![(batch_needle(1, 0xaa, b"payload"), false)];
        assert!(
            v.write_needles_grouped(&mut writes)
                .iter()
                .all(|r| r.is_ok())
        );
        v.delete_needle(&mut batch_needle(1, 0xaa, b""), false)
            .unwrap();
        assert_eq!(v.sync_counts_for_test(), (0, 0));

        let size = v
            .delete_needle(&mut batch_needle(1, 0xaa, b""), true)
            .unwrap();
        assert_eq!(size.0, 0);
        assert_eq!(v.sync_counts_for_test(), (1, 1));
    }

    #[test]
    fn test_delete_needle_appended_by_keeps_a_needle_without_append_time() {
        for version in [VERSION_1, VERSION_2] {
            let tmp = TempDir::new().unwrap();
            let dir = tmp.path().to_str().unwrap();
            let v = Volume::new(
                dir,
                dir,
                VolumeId(1),
                NeedleMapKind::InMemory,
                &VolumeSpec {
                    version,
                    ..VolumeSpec::default()
                },
            )
            .unwrap();
            v.write_needle(&mut batch_needle(1, 0xaa, b"payload"), true, false)
                .unwrap();

            let delete = |appended_by_ns| {
                v.delete_needle_appended_by(&mut batch_needle(1, 0xaa, b""), appended_by_ns, false)
                    .unwrap()
                    .0
            };
            assert_eq!(delete(u64::MAX), 0);
            assert!(delete(0) > 0);
        }
    }

    #[test]
    fn test_delete_needle_appended_by_keeps_a_later_write() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);
        let write = |data: &[u8]| {
            let mut writes = vec![(batch_needle(1, 0xaa, data), false)];
            assert!(
                v.write_needles_grouped(&mut writes)
                    .iter()
                    .all(|r| r.is_ok())
            );
            v.io.read().unwrap().last_append_at_ns
        };
        let compared = write(b"payload");
        let rewritten = write(b"rewritten");
        let delete = |appended_by_ns, fsync| {
            v.delete_needle_appended_by(&mut batch_needle(1, 0xaa, b""), appended_by_ns, fsync)
                .unwrap()
                .0
        };

        assert_eq!(delete(compared, false), 0);
        assert_eq!(v.sync_counts_for_test(), (0, 0));
        assert_eq!(delete(compared, true), 0);
        assert_eq!(v.sync_counts_for_test(), (1, 1));
        let mut n = batch_needle(1, 0xaa, b"");
        v.read_needle(&mut n).unwrap();
        assert_eq!(n.data, b"rewritten");

        assert!(delete(rewritten, false) > 0);
        assert!(v.read_needle(&mut batch_needle(1, 0xaa, b"")).is_err());
    }

    /// A durable delete flushes with the write guards dropped, so a read of
    /// the volume does not wait on its fsync.
    #[test]
    fn test_durable_delete_reads_during_flush() {
        let tmp = TempDir::new().unwrap();
        let v = Arc::new(make_test_volume(tmp.path().to_str().unwrap()));
        let mut writes: Vec<_> = (1..=2u64)
            .map(|id| (batch_needle(id, 0xaa, b"payload"), false))
            .collect();
        assert!(
            v.write_needles_grouped(&mut writes)
                .iter()
                .all(|r| r.is_ok())
        );

        let read_during_flush = Arc::new(AtomicBool::new(false));
        let (reader, flag) = (v.clone(), read_during_flush.clone());
        *v.on_flush_dat_for_test.lock().unwrap() = Some(Box::new(move |_: &Volume| {
            let (tx, rx) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                let mut n = batch_needle(2, 0xaa, b"");
                let _ = tx.send(reader.read_needle(&mut n).is_ok());
            });
            let read = rx.recv_timeout(std::time::Duration::from_secs(5));
            flag.store(read == Ok(true), Ordering::Release);
        }));
        v.delete_needle(&mut batch_needle(1, 0xaa, b""), true)
            .unwrap();
        assert!(read_during_flush.load(Ordering::Acquire));
    }

    /// A batch of durable writes shares one .dat sync and one .idx sync,
    /// where writing them one at a time syncs both files per needle.
    #[test]
    fn test_grouped_fsync_writes_share_one_sync() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        let mut writes: Vec<_> = (1..=10u64)
            .map(|id| {
                (
                    batch_needle(id, 0xaa, format!("body-{id}").as_bytes()),
                    true,
                )
            })
            .collect();
        let results = v.write_needles_grouped(&mut writes);
        assert!(results.iter().all(|r| matches!(r, Ok((_, _, false)))));
        assert_eq!(v.sync_counts_for_test(), (1, 1));
        for id in 1..=10u64 {
            let mut n = Needle {
                id: NeedleId(id),
                ..Needle::default()
            };
            v.read_needle(&mut n).unwrap();
            assert_eq!(n.data, format!("body-{id}").as_bytes());
        }

        // A batch with no durable write syncs nothing, as before.
        let mut writes: Vec<_> = (11..=20u64)
            .map(|id| (batch_needle(id, 0xaa, b"lazy"), false))
            .collect();
        let results = v.write_needles_grouped(&mut writes);
        assert!(results.iter().all(|r| r.is_ok()));
        assert_eq!(v.sync_counts_for_test(), (1, 1));

        // The per-needle path pays both syncs for every durable write.
        let tmp2 = TempDir::new().unwrap();
        let one_by_one = make_test_volume(tmp2.path().to_str().unwrap());
        for id in 1..=10u64 {
            let mut n = batch_needle(id, 0xaa, format!("body-{id}").as_bytes());
            one_by_one.write_needle(&mut n, true, true).unwrap();
        }
        assert_eq!(one_by_one.sync_counts_for_test(), (10, 10));
    }

    /// A failed shared sync fails every entry of the run, durable or not,
    /// and leaves the volume as it was before the run: the .dat back at the
    /// run start, the clocks where they were, nothing published.
    #[test]
    fn test_grouped_failed_sync_rolls_back_the_run() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        let mut kept = batch_needle(1, 0xaa, b"first-copy");
        v.write_needle(&mut kept, true, true).unwrap();
        let prior =
            v.io.read()
                .unwrap()
                .nm
                .as_ref()
                .unwrap()
                .get(NeedleId(1))
                .unwrap()
                .unwrap();
        let dat_len_before = dat_len(&v);
        let last_append_before = v.io.read().unwrap().last_append_at_ns;
        let last_write_append_before = v.io.read().unwrap().last_write_append_at_ns;
        let last_modified_before = v.last_modified_ts() - 1000;
        v.set_last_modified_ts_for_test(last_modified_before);
        let file_count_before = v.file_count();

        let mut writes = vec![
            (batch_needle(1, 0xaa, b"second-copy"), false),
            (batch_needle(2, 0xbb, b"durable"), true),
            (batch_needle(3, 0xcc, b"lazy"), false),
        ];
        v.fail_next_fsync_for_test(true);
        let results = v.write_needles_grouped(&mut writes);
        v.fail_next_fsync_for_test(false);

        assert!(
            results.iter().all(|r| matches!(r, Err(VolumeError::Io(_)))),
            "every entry of the run shares its failed sync: {results:?}"
        );
        assert_eq!(dat_len(&v), dat_len_before, "the run is off the .dat");
        assert_eq!(v.io.read().unwrap().last_append_at_ns, last_append_before);
        assert_eq!(
            v.io.read().unwrap().last_write_append_at_ns,
            last_write_append_before
        );
        assert_eq!(v.last_modified_ts(), last_modified_before);
        let now =
            v.io.read()
                .unwrap()
                .nm
                .as_ref()
                .unwrap()
                .get(NeedleId(1))
                .unwrap()
                .unwrap();
        assert_eq!((now.offset, now.size), (prior.offset, prior.size));
        assert!(
            v.io.read()
                .unwrap()
                .nm
                .as_ref()
                .unwrap()
                .get(NeedleId(2))
                .unwrap()
                .is_none()
        );
        assert!(
            v.io.read()
                .unwrap()
                .nm
                .as_ref()
                .unwrap()
                .get(NeedleId(3))
                .unwrap()
                .is_none()
        );
        assert_eq!(v.file_count(), file_count_before);
        assert!(
            !v.is_read_only(),
            "a rolled-back run keeps the volume writable"
        );

        let mut read_n = Needle {
            id: NeedleId(1),
            ..Needle::default()
        };
        v.read_needle(&mut read_n).unwrap();
        assert_eq!(read_n.data, b"first-copy");

        // The same run goes through once the disk recovers.
        let results = v.write_needles_grouped(&mut writes);
        assert!(results.iter().all(|r| r.is_ok()));
        assert!(v.io.read().unwrap().last_append_at_ns > last_append_before);
    }

    /// A repeated id starts a new run, so the second write sees the first
    /// one published: a different cookie is refused and the same content
    /// dedups, exactly as two sequential writes would.
    #[test]
    fn test_grouped_repeated_id_behaves_as_sequential_writes() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        let mut writes = vec![
            (batch_needle(1, 0xaa, b"one"), true),
            (batch_needle(1, 0xbb, b"imposter"), true),
            (batch_needle(2, 0xcc, b"two"), true),
            (batch_needle(2, 0xcc, b"two"), true),
        ];
        let results = v.write_needles_grouped(&mut writes);

        assert!(matches!(results[0], Ok((_, _, false))));
        assert!(matches!(results[1], Err(VolumeError::CookieMismatch(0xbb))));
        assert!(matches!(results[2], Ok((_, _, false))));
        assert!(
            matches!(results[3], Ok((0, _, true))),
            "the same content dedups against the write just before it"
        );
        // Runs [1], [1, 2], [2]: one pair of syncs each.
        assert_eq!(v.sync_counts_for_test(), (3, 3));

        let mut read_n = Needle {
            id: NeedleId(1),
            ..Needle::default()
        };
        v.read_needle(&mut read_n).unwrap();
        assert_eq!(read_n.data, b"one");
    }

    /// A failed shared .idx sync fails every published entry and stops the
    /// volume taking writes, as it does for a single durable write.
    #[test]
    fn test_grouped_failed_idx_sync_quarantines_volume() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        let mut writes = vec![
            (batch_needle(1, 0xaa, b"durable"), true),
            (batch_needle(2, 0xbb, b"lazy"), false),
        ];
        v.fail_next_idx_sync_for_test(true);
        let results = v.write_needles_grouped(&mut writes);
        v.fail_next_idx_sync_for_test(false);

        assert!(results.iter().all(|r| matches!(r, Err(VolumeError::Io(_)))));
        assert_eq!(v.sync_counts_for_test(), (1, 1));
        assert!(v.is_read_only());
    }

    /// A failed shared sync whose truncate also fails leaves an unverified
    /// tail, so the volume fails closed exactly as a single write does.
    #[test]
    fn test_grouped_failed_rollback_marks_volume_unavailable() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        let mut writes = vec![
            (batch_needle(1, 0xaa, b"never"), true),
            (batch_needle(2, 0xbb, b"landed"), false),
        ];
        v.fail_next_fsync_for_test(true);
        v.fail_next_truncate_for_test(true);
        let results = v.write_needles_grouped(&mut writes);
        v.fail_next_fsync_for_test(false);
        v.fail_next_truncate_for_test(false);

        assert!(results.iter().all(|r| r.is_err()));
        assert!(v.unavailable_error().is_some());
        assert!(v.is_read_only());
        assert!(v.should_quarantine());
        assert!(
            v.io.read()
                .unwrap()
                .nm
                .as_ref()
                .unwrap()
                .get(NeedleId(1))
                .unwrap()
                .is_none()
        );

        let mut later = vec![(batch_needle(3, 0xcc, b"refused"), true)];
        let results = v.write_needles_grouped(&mut later);
        assert!(matches!(results[0], Err(VolumeError::Unavailable(_))));
    }

    /// The appends before the syncs succeed, and so do reads. Neither may hide
    /// the failed syncs of durable writes and deletes, or the volume is never
    /// quarantined.
    #[test]
    #[cfg(any(unix, windows))]
    fn test_failed_syncs_add_up() {
        let tmp = TempDir::new().unwrap();
        let v = make_test_volume(tmp.path().to_str().unwrap());
        for id in 1..=2 {
            v.write_needle(&mut batch_needle(id, 0xaa, b"stored"), true, true)
                .unwrap();
        }
        let read = || {
            v.read_needle(&mut batch_needle(2, 0xaa, b"")).unwrap();
        };

        v.fail_next_fsync_for_test(true);
        let ops: [&dyn Fn() -> bool; 3] = [
            &|| {
                let mut run = vec![(batch_needle(11, 0xaa, b"batch"), true)];
                v.write_needles_grouped(&mut run)[0].is_err()
            },
            &|| {
                v.write_needle(&mut batch_needle(12, 0xaa, b"single"), true, true)
                    .is_err()
            },
            &|| {
                v.delete_needle(&mut batch_needle(1, 0xaa, b""), true)
                    .is_err()
            },
        ];
        for (i, op) in ops.iter().enumerate() {
            assert!(!v.should_quarantine());
            assert!(op(), "sync {i} did not fail");
            read();
            assert_eq!(v.get_io_error_state().1, i as i32 + 1);
        }
        assert!(v.should_quarantine());

        v.fail_next_fsync_for_test(false);
        v.write_needle(&mut batch_needle(13, 0xaa, b"durable"), true, true)
            .unwrap();
        assert_eq!(v.get_io_error_state(), (None, 0, false));

        v.io_errors.check_sync_error(Some(&media_error_for_test()));
        read();
        v.sync_to_disk().unwrap();
        assert_eq!(v.get_io_error_state(), (None, 0, false));
    }

    /// A sync that succeeds before a durable write's fails must not end the
    /// count after it.
    #[test]
    fn test_sync_to_disk_holds_the_sync_lock() {
        let tmp = TempDir::new().unwrap();
        let v = make_test_volume(tmp.path().to_str().unwrap());
        std::thread::scope(|s| {
            let io = v.io_write_for_test();
            let sync = s.spawn(|| v.sync_to_disk());
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            let mut held = false;
            while !held && std::time::Instant::now() < deadline {
                std::thread::sleep(std::time::Duration::from_millis(1));
                held = v.data_file_sync_lock.try_lock().is_err();
            }
            drop(io);
            sync.join().unwrap().unwrap();
            assert!(held);
        });
    }

    /// An .idx writer that tears its `tear_at`-th row: half of the row
    /// reaches the file, then the write fails.
    struct TornIdxWriter {
        file: File,
        writes: usize,
        tear_at: usize,
        fail_truncates: bool,
    }

    impl Write for TornIdxWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.writes += 1;
            if self.writes == self.tear_at {
                self.file.write_all(&buf[..buf.len() / 2])?;
                return Err(io::Error::other("injected torn .idx write"));
            }
            self.file.write(buf)
        }

        fn flush(&mut self) -> io::Result<()> {
            self.file.flush()
        }
    }

    impl Seek for TornIdxWriter {
        fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
            self.file.seek(pos)
        }
    }

    impl crate::storage::needle_map::IdxFileWriter for TornIdxWriter {
        fn sync_all(&self) -> io::Result<()> {
            self.file.sync_all()
        }

        fn truncate_to(&mut self, len: u64) -> io::Result<()> {
            if self.fail_truncates {
                return Err(io::Error::other("injected trim failure"));
            }
            self.file.set_len(len)
        }
    }

    /// An .idx writer on a disk that takes `room` more rows and half of the
    /// next one. The next `failed_trims` trims fail.
    struct FullDiskIdxWriter {
        file: File,
        room: usize,
        failed_trims: usize,
    }

    impl Write for FullDiskIdxWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            if self.room == 0 {
                self.file.write_all(&buf[..buf.len() / 2])?;
                return Err(io::ErrorKind::StorageFull.into());
            }
            self.room -= 1;
            self.file.write(buf)
        }

        fn flush(&mut self) -> io::Result<()> {
            self.file.flush()
        }
    }

    impl Seek for FullDiskIdxWriter {
        fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
            self.file.seek(pos)
        }
    }

    impl crate::storage::needle_map::IdxFileWriter for FullDiskIdxWriter {
        fn sync_all(&self) -> io::Result<()> {
            self.file.sync_all()
        }

        fn truncate_to(&mut self, len: u64) -> io::Result<()> {
            if self.failed_trims > 0 {
                self.failed_trims -= 1;
                return Err(io::Error::other("injected trim failure"));
            }
            self.file.set_len(len)
        }
    }

    /// Lets the disk of the index take `room` more rows.
    fn set_index_room(v: &Volume, room: usize) {
        set_index_disk(v, room, 0);
    }

    fn set_index_disk(v: &Volume, room: usize, failed_trims: usize) {
        let file = OpenOptions::new()
            .write(true)
            .open(v.file_name(".idx"))
            .unwrap();
        let mut io = v.io.write().unwrap();
        let nm = io.nm.as_mut().unwrap();
        let idx_len = nm.index_file_size();
        nm.set_idx_file(
            Box::new(FullDiskIdxWriter {
                file,
                room,
                failed_trims,
            }),
            idx_len,
        );
    }

    /// Needles 1, 2, ... read as `want`, an empty one is not there.
    fn assert_contents(v: &Volume, want: &[&str], when: &str) {
        for (i, data) in want.iter().enumerate() {
            let mut n = batch_needle(i as u64 + 1, 0, b"");
            let read = v.read_needle(&mut n).is_ok();
            assert_eq!(read, !data.is_empty(), "needle {} {when}", i + 1);
            assert_eq!(n.data, data.as_bytes(), "needle {} {when}", i + 1);
        }
    }

    fn is_disk_full_error<T>(r: &Result<T, VolumeError>) -> bool {
        matches!(r, Err(VolumeError::Io(e)) if is_full_disk(e))
    }

    /// What finds no room in the index fails and leaves nothing behind in the
    /// .dat. It works once there is room, without a restart. Mirrors Go's
    /// TestVolumeGoesOnAfterAFullIndexDisk.
    #[test]
    fn test_volume_goes_on_after_a_full_index_disk() {
        type Change = fn(&Volume) -> Result<(), VolumeError>;
        fn write(v: &Volume, id: u64, fsync: bool) -> Result<(), VolumeError> {
            v.write_needle(&mut batch_needle(id, 7, b"new"), true, fsync)
                .map(|_| ())
        }
        fn delete(v: &Volume, fsync: bool) -> Result<(), VolumeError> {
            v.delete_needle(&mut batch_needle(1, 7, b""), fsync)
                .map(|_| ())
        }
        let changes: [(&str, Change, [&str; 3]); 7] = [
            ("write", |v| write(v, 3, false), ["one", "two", "new"]),
            ("durable write", |v| write(v, 3, true), ["one", "two", "new"]),
            (
                "durable write in a run",
                |v| {
                    v.write_needles_grouped(&mut [(batch_needle(3, 7, b"new"), true)])
                        .remove(0)
                        .map(|_| ())
                },
                ["one", "two", "new"],
            ),
            ("overwrite", |v| write(v, 1, false), ["new", "two", ""]),
            (
                "copy from a replica",
                |v| {
                    let mut n = batch_needle(3, 7, b"new");
                    let blob = n.write_bytes(v.version());
                    v.write_needle_blob_and_index(n.id, &blob, n.size)
                },
                ["one", "two", "new"],
            ),
            ("delete", |v| delete(v, false), ["", "two", ""]),
            ("durable delete", |v| delete(v, true), ["", "two", ""]),
        ];
        for (name, change, want) in changes {
            let tmp = TempDir::new().unwrap();
            let dir = tmp.path().to_str().unwrap();
            let v = make_test_volume(dir);
            for (id, data) in [(1, b"one"), (2, b"two")] {
                v.write_needle(&mut batch_needle(id, 7, data), true, false)
                    .unwrap();
            }
            let size = dat_len(&v);
            let appended = v.io.read().unwrap().last_append_at_ns;

            set_index_room(&v, 0);
            assert!(is_disk_full_error(&change(&v)), "{name}");
            assert_eq!(dat_len(&v), size, "{name}: size of the .dat");
            assert_eq!(v.io.read().unwrap().last_append_at_ns, appended, "{name}");
            assert_contents(&v, &["one", "two", ""], name);

            set_index_room(&v, 9);
            change(&v).unwrap_or_else(|e| panic!("{name} with room again: {e}"));
            assert_contents(&v, &want, name);
            drop(v);
            let v = make_test_volume(dir);
            assert!(!v.is_read_only(), "{name}");
            assert_contents(&v, &want, name);
        }
    }

    fn redb_volume(dir: &str) -> Result<Volume, VolumeError> {
        let spec = VolumeSpec::default();
        Volume::new(dir, dir, VolumeId(1), NeedleMapKind::Redb, &spec)
    }

    fn write_all(v: &Volume, needles: &[(u64, &[u8])]) {
        for (id, data) in needles {
            v.write_needle(&mut batch_needle(*id, 7, data), true, false)
                .unwrap();
        }
    }

    fn delete(v: &Volume, id: u64) {
        v.delete_needle(&mut batch_needle(id, 7, b""), false)
            .unwrap();
    }

    /// The counters are those of a load into memory, and the needles read as `want`.
    fn assert_index(v: &Volume, in_memory: bool, want: &[&str]) {
        assert_contents(v, want, if in_memory { "in memory" } else { "in redb" });
        assert!(!v.is_read_only());
        assert_eq!(Path::new(&v.file_name(".rdb")).exists(), !in_memory);
        let io = v.io.read().unwrap();
        let nm = io.nm.as_ref().unwrap();
        assert_eq!(matches!(nm, NeedleMap::InMemory(_)), in_memory);
        let mut idx = File::open(v.file_name(".idx")).unwrap();
        let loaded = CompactNeedleMap::load_from_idx(&mut idx, v.version()).unwrap();
        assert_eq!(nm.file_count(), loaded.file_count());
        assert_eq!(nm.content_size(), loaded.content_size());
        assert_eq!(nm.deleted_count(), loaded.deleted_count());
        assert_eq!(nm.deleted_size(), loaded.deleted_size());
        assert_eq!(nm.max_file_key(), loaded.max_file_key());
        assert_eq!(nm.index_file_size(), loaded.index_file_size());
    }

    fn assert_deleted_two(v: &Volume) {
        let mut n = batch_needle(2, 7, b"");
        v.read_needle_opt(&mut n, true).unwrap();
        assert_eq!(n.data, b"two");
    }

    /// redb refuses everything after a write that failed. The .idx still takes its rows,
    /// so the volume goes on, and the next load builds the database again. Mirrors Go's
    /// TestLevelDbIndexWithoutRoomGoesOnInMemory.
    #[test]
    fn test_redb_index_without_room_goes_on_in_memory() {
        type Change = fn(&Volume);
        let changes: [(Change, [&str; 4]); 3] = [
            (|v| delete(v, 1), ["", "", "three", ""]),
            (
                |v| write_all(v, &[(4, b"four")]),
                ["one", "", "three", "four"],
            ),
            (
                |v| {
                    let mut io = v.io.write().unwrap();
                    io.nm.as_mut().unwrap().checkpoint(true).unwrap();
                },
                ["one", "", "three", ""],
            ),
        ];
        for (change, want) in changes {
            for kind in [io::ErrorKind::StorageFull, io::ErrorKind::QuotaExceeded] {
                let tmp = TempDir::new().unwrap();
                let dir = tmp.path().to_str().unwrap();
                let disk = RedbDisk::new();
                let v = redb_volume(dir).unwrap();
                write_all(&v, &[(1, b"one"), (2, b"two"), (3, b"three")]);
                delete(&v, 2);
                assert_index(&v, false, &["one", "", "three", ""]);

                disk.fail(kind);
                change(&v);
                assert_index(&v, true, &want);
                assert_deleted_two(&v);
                write_all(&v, &[(1, b"new"), (4, b"new")]);
                delete(&v, 3);
                assert_index(&v, true, &["new", "", "", "new"]);

                disk.fail(None);
                write_all(&v, &[(5, b"five")]);
                assert_index(&v, true, &["new", "", "", "new", "five"]);
                drop(v);
                let v = redb_volume(dir).unwrap();
                assert_index(&v, false, &["new", "", "", "new", "five"]);
            }
        }
    }

    /// Mirrors Go's TestLevelDbIndexLoadsInMemoryWithoutRoom.
    #[test]
    fn test_redb_index_loads_in_memory_without_room() {
        for keep_rdb in [true, false] {
            let tmp = TempDir::new().unwrap();
            let dir = tmp.path().to_str().unwrap();
            let disk = RedbDisk::new();
            let v = redb_volume(dir).unwrap();
            write_all(&v, &[(1, b"one"), (2, b"two"), (3, b"three")]);
            delete(&v, 2);
            let rdb = v.file_name(".rdb");
            drop(v);
            if !keep_rdb {
                fs::remove_file(rdb).unwrap();
            }

            disk.fail(io::ErrorKind::StorageFull);
            let v = redb_volume(dir).unwrap();
            assert_index(&v, true, &["one", "", "three", ""]);
            assert_deleted_two(&v);
            write_all(&v, &[(4, b"four")]);
            delete(&v, 1);
            assert_index(&v, true, &["", "", "three", "four"]);
            drop(v);

            disk.fail(None);
            let v = redb_volume(dir).unwrap();
            assert_index(&v, false, &["", "", "three", "four"]);
        }
    }

    /// Without room for its row in the .idx either, a write fails and leaves nothing behind.
    #[test]
    fn test_redb_index_and_idx_without_room() {
        let tmp = TempDir::new().unwrap();
        let disk = RedbDisk::new();
        let v = redb_volume(tmp.path().to_str().unwrap()).unwrap();
        write_all(&v, &[(1, b"one")]);
        let size = dat_len(&v);
        set_index_room(&v, 1);
        disk.fail(io::ErrorKind::StorageFull);
        let r = v.write_needle(&mut batch_needle(2, 7, b"two"), true, false);
        assert!(is_disk_full_error(&r));
        assert_eq!(dat_len(&v), size);
        assert_index(&v, true, &["one", ""]);

        set_index_room(&v, 9);
        write_all(&v, &[(2, b"two")]);
        assert_index(&v, true, &["one", "two"]);
    }

    fn write_or_delete(v: &Volume, write: bool) -> Result<(), VolumeError> {
        if write {
            v.write_needle(&mut batch_needle(3, 7, b"three"), true, false)
                .map(|_| ())
        } else {
            v.delete_needle(&mut batch_needle(1, 7, b""), false)
                .map(|_| ())
        }
    }

    /// The row of the write without room stays in the .idx while trims fail. Nothing lands
    /// behind it, and the volume goes on once it is gone.
    #[test]
    fn test_redb_index_without_room_and_failed_trims() {
        for failed_trims in 1..=3 {
            for write in [true, false] {
                let tmp = TempDir::new().unwrap();
                let dir = tmp.path().to_str().unwrap();
                let disk = RedbDisk::new();
                let v = redb_volume(dir).unwrap();
                write_all(&v, &[(1, b"one"), (2, b"two")]);
                let idx_len = v.index_file_size();
                set_index_disk(&v, 9, failed_trims);
                disk.fail(io::ErrorKind::StorageFull);

                // Each of these tries a trim, the first one two.
                for _ in 1..failed_trims {
                    let r = v.write_needle(&mut batch_needle(3, 7, b"lost"), true, false);
                    assert!(r.is_err() && !is_disk_full_error(&r));
                    assert_contents(&v, &["one", "two", ""], "with a torn row");
                    let on_disk = fs::metadata(v.file_name(".idx")).unwrap().len();
                    assert_eq!(on_disk, idx_len + NEEDLE_MAP_ENTRY_SIZE as u64);
                }
                write_or_delete(&v, write).unwrap();
                let want = if write {
                    ["one", "two", "three"]
                } else {
                    ["", "two", ""]
                };
                assert_index(&v, true, &want);
                drop(v);
                disk.fail(None);
                assert_index(&redb_volume(dir).unwrap(), false, &want);
            }
        }
    }

    /// A move to memory that failed comes again with the next write or delete.
    #[test]
    fn test_redb_index_without_room_moves_to_memory_later() {
        for checkpoint in [true, false] {
            for write in [true, false] {
                let tmp = TempDir::new().unwrap();
                let dir = tmp.path().to_str().unwrap();
                let disk = RedbDisk::new();
                let v = redb_volume(dir).unwrap();
                write_all(&v, &[(1, b"one"), (2, b"two")]);
                let (idx, hidden) = (v.file_name(".idx"), v.file_name(".hidden"));
                fs::rename(&idx, &hidden).unwrap();
                disk.fail(io::ErrorKind::StorageFull);
                if checkpoint {
                    let mut io = v.io.write().unwrap();
                    io.nm.as_mut().unwrap().checkpoint(true).unwrap_err();
                } else {
                    v.write_needle(&mut batch_needle(3, 7, b"lost"), true, false)
                        .unwrap_err();
                }
                let size = dat_len(&v);
                write_or_delete(&v, write).unwrap_err();
                assert_eq!(dat_len(&v), size);
                assert!(!v.is_read_only());

                fs::rename(&hidden, &idx).unwrap();
                write_or_delete(&v, write).unwrap();
                let want = if write {
                    ["one", "two", "three"]
                } else {
                    ["", "two", ""]
                };
                assert_index(&v, true, &want);
                drop(v);
                disk.fail(None);
                assert_index(&redb_volume(dir).unwrap(), false, &want);
            }
        }
    }

    /// Any other failure of the database is one of the volume.
    #[test]
    fn test_redb_index_on_a_broken_disk() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let disk = RedbDisk::new();
        let v = redb_volume(dir).unwrap();
        write_all(&v, &[(1, b"one")]);
        disk.fail(io::ErrorKind::PermissionDenied);
        let r = v.write_needle(&mut batch_needle(2, 7, b"two"), true, false);
        assert!(r.is_err() && !is_disk_full_error(&r));
        drop(v);
        assert!(redb_volume(dir).is_err());
    }

    /// In a run, the entries before the one without room are done, and those
    /// after it fail with it. Mirrors Go's TestBatchThatFillsTheIndexDisk.
    #[test]
    fn test_grouped_writes_that_fill_the_index_disk() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        for fsync in [true, false] {
            let v = make_test_volume(dir);
            let first = if fsync { 1 } else { 4 };
            let mut writes: Vec<_> = (first..first + 3)
                .map(|id| (batch_needle(id, 7, b"some data"), fsync))
                .collect();
            // one durable write makes the run a synced one
            writes[0].1 = true;
            set_index_room(&v, 1);
            let results = v.write_needles_grouped(&mut writes);
            assert!(results[0].is_ok());
            assert!(is_disk_full_error(&results[1]));
            assert!(is_disk_full_error(&results[2]));
            assert!(!v.is_read_only());
            set_index_room(&v, 9);
            for r in v.write_needles_grouped(&mut writes) {
                r.unwrap();
            }
        }
        let v = make_test_volume(dir);
        assert!(!v.is_read_only());
        assert_contents(&v, &["some data"; 6], "at the end");
    }

    /// A delete that came before the write was done is answered already. Its
    /// tombstone stays, for the next load to index it, and the volume stops.
    /// Mirrors Go's TestCancelledWriteFillsTheIndexDisk.
    #[test]
    fn test_cancelled_write_fills_the_index_disk() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);
        let n = pending_needle(1, b"one");
        let pending = v.track_pending_write(&n);
        let (id, cookie) = (n.id, n.cookie);
        *v.on_flush_dat_for_test.lock().unwrap() = Some(Box::new(move |v: &Volume| {
            v.cancel_pending_writes(id, cookie);
        }));
        set_index_room(&v, 1);
        let results = v.write_pending_needles(&mut [(n, true)], &[Some(pending)]);
        assert!(is_disk_full_error(&results[0]));
        assert!(v.is_no_write_or_delete());
        drop(v);

        let v = make_test_volume(dir);
        let mut got = pending_needle(1, b"");
        assert!(v.read_needle(&mut got).is_err() || got.data.is_empty());
    }

    /// The tombstone of a write cancelled in a run is behind the records of
    /// that, and its row must not outlive it. So a later entry without room
    /// does not cut anything off. Mirrors Go's
    /// TestBatchWithACancelledWriteFillsTheIndexDisk.
    #[test]
    fn test_run_with_a_cancelled_write_fills_the_index_disk() {
        for room in [2, 1] {
            let tmp = TempDir::new().unwrap();
            let dir = tmp.path().to_str().unwrap();
            let v = make_test_volume(dir);
            let n = pending_needle(1, b"one");
            let pending = v.track_pending_write(&n);
            let (id, cookie) = (n.id, n.cookie);
            *v.on_flush_dat_for_test.lock().unwrap() = Some(Box::new(move |v: &Volume| {
                v.cancel_pending_writes(id, cookie);
            }));
            set_index_room(&v, room);
            let results = v.write_pending_needles(
                &mut [(n, true), (pending_needle(2, b"two"), false)],
                &[Some(pending)],
            );
            if room == 2 {
                assert!(matches!(results[0], Err(VolumeError::Deleted)));
            } else {
                assert!(is_disk_full_error(&results[0]));
            }
            assert!(results[1].is_err());
            assert!(v.is_no_write_or_delete());
            drop(v);

            let v = make_test_volume(dir);
            assert!(!v.is_read_only());
            let mut got = pending_needle(1, b"");
            assert!(v.read_needle(&mut got).is_err() || got.data.is_empty());
        }
    }

    /// A record that cannot be cut off again, or a row that cannot be trimmed,
    /// stops the volume. Mirrors Go's TestFullIndexDiskWhenTheRecordStays.
    #[test]
    fn test_full_index_disk_when_something_stays() {
        type Change = fn(&Volume) -> Result<(), VolumeError>;
        let changes: [Change; 3] = [
            |v| {
                v.write_needle(&mut batch_needle(2, 7, b"two"), true, false)
                    .map(|_| ())
            },
            |v| {
                v.delete_needle(&mut batch_needle(1, 7, b""), false)
                    .map(|_| ())
            },
            |v| {
                let mut n = batch_needle(2, 7, b"two");
                let blob = n.write_bytes(v.version());
                v.write_needle_blob_and_index(n.id, &blob, n.size)
            },
        ];
        for change in changes {
            let tmp = TempDir::new().unwrap();
            let v = make_test_volume(tmp.path().to_str().unwrap());
            v.write_needle(&mut batch_needle(1, 7, b"one"), true, false)
                .unwrap();
            v.io.write().unwrap().fail_truncate_for_test = true;
            set_index_room(&v, 0);
            assert!(is_disk_full_error(&change(&v)));
            assert!(v.is_no_write_or_delete());
        }

        let tmp = TempDir::new().unwrap();
        let v = make_test_volume(tmp.path().to_str().unwrap());
        set_index_disk(&v, 0, usize::MAX);
        let written = v.write_needle(&mut batch_needle(1, 7, b"one"), true, true);
        assert!(written.is_err() && !is_disk_full_error(&written));
        assert!(v.is_no_write_or_delete());
    }

    /// A delete in a tiered volume has no record, so nothing is cut off.
    #[test]
    fn test_delete_in_a_tiered_volume_on_a_full_index_disk() {
        let tmp = TempDir::new().unwrap();
        let v = make_test_volume(tmp.path().to_str().unwrap());
        v.write_needle(&mut batch_needle(1, 7, b"one"), true, false)
            .unwrap();
        v.io.write().unwrap().fail_truncate_for_test = true;
        v.volume_info
            .write()
            .unwrap()
            .files
            .push(Default::default());
        set_index_room(&v, 0);
        let deleted = v.delete_needle(&mut batch_needle(1, 7, b""), false);
        assert!(is_disk_full_error(&deleted));
        assert!(!v.is_no_write_or_delete());
    }

    /// A durable entry whose index update fails stops the volume taking
    /// writes, as it does when sent on its own, so the entries after it in
    /// the run are refused instead of indexed behind a row that may be
    /// torn. Entries before it stay acked.
    #[test]
    fn test_grouped_failed_durable_index_refuses_rest_of_run() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);
        let mut kept = batch_needle(4, 0xdd, b"kept");
        v.write_needle(&mut kept, true, true).unwrap();
        let mut other = batch_needle(5, 0xee, b"other");
        v.write_needle(&mut other, true, true).unwrap();

        {
            let mut io = v.io.write().unwrap();
            let nm = io.nm.as_mut().unwrap();
            let idx_len = nm.index_file_size();
            let file = OpenOptions::new()
                .write(true)
                .open(format!("{dir}/1.idx"))
                .unwrap();
            nm.set_idx_file(
                Box::new(TornIdxWriter {
                    file,
                    writes: 0,
                    tear_at: 2,
                    fail_truncates: false,
                }),
                idx_len,
            );
        }

        let mut writes = vec![
            (batch_needle(1, 0xaa, b"before"), true),
            (batch_needle(2, 0xbb, b"torn"), true),
            (batch_needle(3, 0xcc, b"after"), true),
            (batch_needle(4, 0xdd, b"kept"), true),
            (batch_needle(5, 0xef, b"wrong cookie"), true),
        ];
        let results = v.write_needles_grouped(&mut writes);
        // Two setup writes, then the run's one sync of each file.
        assert_eq!(v.sync_counts_for_test(), (3, 3));
        assert!(v.is_read_only());
        drop(v);

        let reopened = match Volume::new(
            dir,
            dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        ) {
            Ok(v) => v,
            Err(e) => panic!("the volume does not reload: {e}"),
        };
        for ((n, _), r) in writes.iter().zip(&results) {
            if r.is_ok() {
                let mut got = Needle {
                    id: n.id,
                    ..Needle::default()
                };
                let read = reopened.read_needle(&mut got);
                assert!(
                    read.is_ok() && got.data == n.data,
                    "acked write {} lost on reload: {read:?}",
                    n.id.0
                );
            }
        }

        assert!(matches!(results[0], Ok((_, _, false))), "{results:?}");
        assert!(matches!(results[1], Err(VolumeError::Io(_))), "{results:?}");
        for r in &results[2..] {
            assert!(
                matches!(r, Err(VolumeError::ReadOnly(VolumeId(1)))),
                "refused as it would be sent on its own: {results:?}"
            );
        }
    }

    /// A torn .idx row is trimmed back, so the row a later write appends
    /// still lands aligned and survives a reload.
    #[test]
    fn test_failed_index_write_is_trimmed() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        {
            let mut io = v.io.write().unwrap();
            let nm = io.nm.as_mut().unwrap();
            let idx_len = nm.index_file_size();
            let file = OpenOptions::new()
                .write(true)
                .open(format!("{dir}/1.idx"))
                .unwrap();
            nm.set_idx_file(
                Box::new(TornIdxWriter {
                    file,
                    writes: 0,
                    tear_at: 1,
                    fail_truncates: false,
                }),
                idx_len,
            );
        }

        let mut writes = vec![
            (batch_needle(1, 0xaa, b"torn"), false),
            (batch_needle(2, 0xbb, b"after"), true),
        ];
        let results = v.write_needles_grouped(&mut writes);
        assert!(matches!(results[0], Err(VolumeError::Io(_))), "{results:?}");
        assert!(matches!(results[1], Ok((_, _, false))), "{results:?}");
        drop(v);

        let reopened = match Volume::new(
            dir,
            dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        ) {
            Ok(v) => v,
            Err(e) => panic!("the volume does not reload: {e}"),
        };
        let mut got = Needle {
            id: NeedleId(2),
            ..Needle::default()
        };
        reopened.read_needle(&mut got).unwrap();
        assert_eq!(got.data, b"after");
    }

    /// When the trim of a torn .idx row itself fails, no later row is
    /// appended after the torn bytes.
    #[test]
    fn test_untrimmed_torn_row_refuses_later_appends() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        let idx_len = {
            let mut io = v.io.write().unwrap();
            let nm = io.nm.as_mut().unwrap();
            let idx_len = nm.index_file_size();
            let file = OpenOptions::new()
                .write(true)
                .open(format!("{dir}/1.idx"))
                .unwrap();
            nm.set_idx_file(
                Box::new(TornIdxWriter {
                    file,
                    writes: 0,
                    tear_at: 1,
                    fail_truncates: true,
                }),
                idx_len,
            );
            idx_len
        };

        let mut writes = vec![
            (batch_needle(1, 0xaa, b"torn"), false),
            (batch_needle(2, 0xbb, b"after"), false),
        ];
        let results = v.write_needles_grouped(&mut writes);
        assert!(matches!(results[0], Err(VolumeError::Io(_))), "{results:?}");
        assert!(results[1].is_err(), "{results:?}");

        // The second row was never appended behind the torn bytes.
        let size = std::fs::metadata(format!("{dir}/1.idx")).unwrap().len();
        assert_eq!(size, idx_len + 8);
    }

    /// A delete whose .idx row fails leaves the needle in the map. The
    /// volume stops taking writes: nothing is appended past the
    /// tombstone, so a reload re-indexes it from the .dat tail rather than
    /// resurrect the needle.
    #[test]
    fn test_durable_delete_index_failure_refuses_writes() {
        for first_fsync in [true, false] {
            let tmp = TempDir::new().unwrap();
            let dir = tmp.path().to_str().unwrap();
            let v = make_test_volume(dir);
            v.write_needle(&mut batch_needle(1, 0xaa, b"payload"), true, true)
                .unwrap();

            {
                let mut io = v.io.write().unwrap();
                let nm = io.nm.as_mut().unwrap();
                let idx_len = nm.index_file_size();
                let file = OpenOptions::new()
                    .write(true)
                    .open(format!("{dir}/1.idx"))
                    .unwrap();
                nm.set_idx_file(
                    Box::new(TornIdxWriter {
                        file,
                        writes: 0,
                        tear_at: 1,
                        fail_truncates: false,
                    }),
                    idx_len,
                );
            }

            assert!(
                v.delete_needle(&mut batch_needle(1, 0xaa, b""), first_fsync)
                    .is_err()
            );
            {
                let io = v.io.read().unwrap();
                let nm = io.nm.as_ref().unwrap();
                let nv = nm.get(NeedleId(1)).unwrap();
                assert!(
                    nv.is_some_and(|nv| !nv.size.is_deleted()),
                    "the map dropped a needle the .idx still has"
                );
                assert_eq!(nm.deleted_count(), 0);
            }
            assert!(
                v.write_needle(&mut batch_needle(2, 0xbb, b"later"), true, true)
                    .is_err(),
                "nothing may be appended past the unindexed tombstone"
            );
            assert!(
                v.delete_needle(&mut batch_needle(1, 0xaa, b""), true)
                    .is_err(),
                "a retry must not ack a delete whose .idx row never landed"
            );
            drop(v);

            let reopened = match Volume::new(
                dir,
                dir,
                VolumeId(1),
                NeedleMapKind::InMemory,
                &VolumeSpec::default(),
            ) {
                Ok(v) => v,
                Err(e) => panic!("the volume does not reload: {e}"),
            };
            let mut got = Needle {
                id: NeedleId(1),
                ..Needle::default()
            };
            let read = reopened.read_needle(&mut got);
            assert!(
                !(read.is_ok() && got.data == b"payload"),
                "the deleted needle must not come back on reload"
            );
        }
    }

    /// The I/O error streak after writing four durable needles, the ones in
    /// `failing` with a media error on their append, first one at a time and
    /// then as one grouped run. Also returns which grouped writes landed.
    #[cfg(any(unix, windows))]
    fn io_error_streaks(failing: &[u64]) -> (i32, i32, Vec<bool>) {
        let writes = || -> Vec<_> {
            (1..=4u64)
                .map(|id| {
                    (
                        batch_needle(id, 0xaa, format!("body-{id}").as_bytes()),
                        true,
                    )
                })
                .collect()
        };
        let failing: Vec<_> = failing.iter().map(|&id| NeedleId(id)).collect();

        let tmp = TempDir::new().unwrap();
        let one_by_one = make_test_volume(tmp.path().to_str().unwrap());
        one_by_one.fail_append_for_test(&failing);
        for (mut n, fsync) in writes() {
            let _ = one_by_one.write_needle(&mut n, true, fsync);
        }

        let tmp2 = TempDir::new().unwrap();
        let v = make_test_volume(tmp2.path().to_str().unwrap());
        v.fail_append_for_test(&failing);
        let mut grouped = writes();
        let results = v.write_needles_grouped(&mut grouped);
        assert!(!v.is_read_only(), "the failed appends were truncated back");

        let landed = results
            .iter()
            .map(|r| matches!(r, Ok((_, _, false))))
            .collect();
        (
            one_by_one.get_io_error_state().1,
            v.get_io_error_state().1,
            landed,
        )
    }

    /// A run counts I/O errors as the same writes sent one at a time would:
    /// a success early in the run must not wipe out the streak that the
    /// failed appends after it built up, or the volume escapes quarantine.
    #[cfg(any(unix, windows))]
    #[test]
    fn test_grouped_run_keeps_the_io_error_streak_of_later_appends() {
        use crate::storage::io_error::IO_ERROR_TOLERANCE;

        let (one_by_one, grouped, landed) = io_error_streaks(&[2, 3, 4]);

        assert_eq!(landed, [true, false, false, false]);
        assert_eq!(one_by_one, IO_ERROR_TOLERANCE);
        assert_eq!(grouped, IO_ERROR_TOLERANCE);
    }

    /// The other half: a write that lands clears the errors of the appends
    /// queued before it, even when another append after it fails, or the
    /// run reaches a quarantine that the same writes one at a time do not.
    #[cfg(any(unix, windows))]
    #[test]
    fn test_grouped_run_clears_the_io_error_streak_of_earlier_appends() {
        let (one_by_one, grouped, landed) = io_error_streaks(&[1, 2, 4]);

        assert_eq!(landed, [false, false, true, false]);
        assert_eq!(one_by_one, 1);
        assert_eq!(grouped, 1);
    }

    /// An append whose partial bytes cannot be truncated back leaves the .dat
    /// tail unverified, so the volume fails closed rather than let a later
    /// append bury them mid-file.
    #[test]
    fn test_failed_append_rollback_marks_volume_unavailable() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        let mut first = batch_needle(1, 0xaa, b"landed");
        v.write_needle(&mut first, true, true).unwrap();

        // The append fails with its bytes on the .dat, and so does the truncate.
        v.fail_append_for_test(&[NeedleId(2)]);
        v.fail_next_truncate_for_test(true);
        let mut n = batch_needle(2, 0xbb, b"never-lands");
        v.write_needle(&mut n, true, false).unwrap_err();

        assert!(v.unavailable_error().is_some());
        assert!(v.is_read_only());
        assert!(v.should_quarantine());
        assert!(
            v.io.read()
                .unwrap()
                .nm
                .as_ref()
                .unwrap()
                .get(NeedleId(2))
                .unwrap()
                .is_none()
        );

        let mut later = batch_needle(3, 0xcc, b"refused");
        assert!(matches!(
            v.write_needle(&mut later, true, true),
            Err(VolumeError::Unavailable(_))
        ));
    }

    #[test]
    fn test_volume_write_dedup() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(0xaa),
            data: b"same data".to_vec(),
            data_size: 9,
            ..Needle::default()
        };
        v.write_needle(&mut n, true, false).unwrap();

        // Write same needle again — should be unchanged
        let mut n2 = Needle {
            id: NeedleId(1),
            cookie: Cookie(0xaa),
            data: b"same data".to_vec(),
            data_size: 9,
            ..Needle::default()
        };
        n2.checksum = CRC::new(&n2.data);
        let (_, _, unchanged) = v.write_needle(&mut n2, true, false).unwrap();
        assert!(unchanged);
    }

    #[test]
    fn test_volume_write_rewrites_ttl_needle() {
        use crate::storage::needle::ttl::TTL;
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        let ttl = TTL::read("1m").unwrap();
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let new_needle = |id: u64, with_ttl: bool| {
            let data = format!("payload {}", id).into_bytes();
            let mut n = Needle {
                id: NeedleId(id),
                cookie: Cookie(0x1234),
                data_size: data.len() as u32,
                checksum: CRC::new(&data),
                data,
                last_modified: now.as_secs(),
                ..Needle::default()
            };
            n.set_has_last_modified_date();
            if with_ttl {
                n.ttl = Some(ttl);
                n.set_has_ttl();
            }
            n
        };
        let cases = [
            ("same ttl", true, true, false),
            ("ttl added", false, true, false),
            ("ttl dropped", true, false, false),
            ("no ttl", false, false, true),
        ];
        for (i, (name, first, second, want_unchanged)) in cases.into_iter().enumerate() {
            let id = i as u64 + 1;
            let (first_offset, _, _) = v
                .write_needle(&mut new_needle(id, first), true, false)
                .unwrap();
            let (second_offset, _, unchanged) = v
                .write_needle(&mut new_needle(id, second), true, false)
                .unwrap();
            assert_eq!(unchanged, want_unchanged, "{}", name);
            if !want_unchanged {
                assert_ne!(
                    second_offset, first_offset,
                    "{}: rewrite did not append",
                    name
                );
            }
            let mut got = Needle {
                id: NeedleId(id),
                cookie: Cookie(0x1234),
                ..Needle::default()
            };
            v.read_needle(&mut got).unwrap();
            assert_eq!(got.has_ttl(), second, "{}: stored ttl flag", name);
        }
    }

    #[test]
    fn test_volume_delete() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(0xbb),
            data: b"delete me".to_vec(),
            data_size: 9,
            ..Needle::default()
        };
        v.write_needle(&mut n, true, false).unwrap();
        assert_eq!(v.file_count(), 1);

        let deleted_size = v
            .delete_needle(
                &mut Needle {
                    id: NeedleId(1),
                    cookie: Cookie(0xbb),
                    ..Needle::default()
                },
                false,
            )
            .unwrap();
        assert!(deleted_size.0 > 0);
        // Additive-only: file_count stays at 1 after delete
        assert_eq!(v.file_count(), 1);
        assert_eq!(v.deleted_count(), 1);

        // Read should fail with Deleted
        let mut read_n = Needle {
            id: NeedleId(1),
            ..Needle::default()
        };
        let err = v.read_needle(&mut read_n).unwrap_err();
        assert!(matches!(err, VolumeError::Deleted));
    }

    fn pending_needle(id: u64, data: &[u8]) -> Needle {
        Needle {
            id: NeedleId(id),
            cookie: Cookie(0xcc),
            data: data.to_vec(),
            data_size: data.len() as u32,
            ..Needle::default()
        }
    }

    fn write_pending(
        v: &Volume,
        n: Needle,
        fsync: bool,
        pending: PendingWrite,
    ) -> Result<(u64, Size, bool), VolumeError> {
        v.write_pending_needles(&mut [(n, fsync)], &[Some(pending)])
            .pop()
            .unwrap()
    }

    /// A delete that finds nothing can still have the write it undoes in
    /// flight. That write must not land live afterwards.
    #[test]
    fn test_delete_of_missing_needle_cancels_pending_write() {
        for fsync in [false, true] {
            let tmp = TempDir::new().unwrap();
            let dir = tmp.path().to_str().unwrap();
            let v = make_test_volume(dir);

            let n = pending_needle(1, b"late write");
            let pending = v.track_pending_write(&n);
            v.delete_needle(&mut pending_needle(1, b""), false).unwrap();
            let err = write_pending(&v, n, fsync, pending).unwrap_err();
            assert!(matches!(err, VolumeError::Deleted));

            let err = v.read_needle(&mut pending_needle(1, b"")).unwrap_err();
            assert!(matches!(err, VolumeError::NotFound));
            assert!(v.pending_writes.0.lock().unwrap().is_empty());

            v.close();
            let v = Volume::new(
                dir,
                dir,
                VolumeId(1),
                NeedleMapKind::InMemory,
                &VolumeSpec::default(),
            )
            .unwrap();
            assert!(v.read_needle(&mut pending_needle(1, b"")).is_err());
        }
    }

    #[test]
    fn test_refused_delete_keeps_pending_write() {
        for fsync in [false, true] {
            let tmp = TempDir::new().unwrap();
            let v = make_test_volume(tmp.path().to_str().unwrap());

            let n = pending_needle(1, b"late write");
            let pending = v.track_pending_write(&n);
            v.stop_writes();
            let err = v
                .delete_needle(&mut pending_needle(1, b""), fsync)
                .unwrap_err();
            assert!(matches!(err, VolumeError::ReadOnly(_)));
            v.resume_writes();
            write_pending(&v, n, fsync, pending).unwrap();
            v.read_needle(&mut pending_needle(1, b"")).unwrap();
        }
    }

    /// The unsynced write path refuses a cancelled write the same way.
    #[test]
    fn test_unsynced_write_cancelled_by_delete() {
        let tmp = TempDir::new().unwrap();
        let v = make_test_volume(tmp.path().to_str().unwrap());

        let mut n = pending_needle(1, b"late write");
        let pending = v.track_pending_write(&n);
        v.cancel_pending_writes(n.id, n.cookie);
        let err = v
            .write_pending_needle_unsynced(&mut n, Some(&pending))
            .unwrap_err();
        assert!(matches!(err, VolumeError::Deleted));
        let err = v.read_needle(&mut pending_needle(1, b"")).unwrap_err();
        assert!(matches!(err, VolumeError::NotFound));
    }

    /// A delete that finds a copy also cancels a retry of the same write that
    /// is still in flight, so the retry does not bring the needle back.
    #[test]
    fn test_delete_cancels_pending_rewrite() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        v.write_needle(&mut pending_needle(1, b"first"), true, false)
            .unwrap();
        let rewrite = pending_needle(1, b"retry");
        let pending = v.track_pending_write(&rewrite);
        v.delete_needle(&mut pending_needle(1, b""), false).unwrap();
        let err = write_pending(&v, rewrite, false, pending).unwrap_err();
        assert!(matches!(err, VolumeError::Deleted));
        let err = v.read_needle(&mut pending_needle(1, b"")).unwrap_err();
        assert!(matches!(err, VolumeError::Deleted));
    }

    /// A rewrite cancelled before it takes the volume locks appends nothing,
    /// so no unsynced row of it can outlive a durable delete after a crash.
    #[test]
    fn test_cancelled_rewrite_does_not_append() {
        let tmp = TempDir::new().unwrap();
        let v = make_test_volume(tmp.path().to_str().unwrap());

        v.write_needle(&mut pending_needle(1, b"first"), true, false)
            .unwrap();
        let before = std::fs::metadata(v.file_name(".dat")).unwrap().len();
        let rewrite = pending_needle(1, b"retry");
        let pending = v.track_pending_write(&rewrite);
        v.cancel_pending_writes(rewrite.id, rewrite.cookie);
        let err = write_pending(&v, rewrite, false, pending).unwrap_err();
        assert!(matches!(err, VolumeError::Deleted));
        assert_eq!(
            std::fs::metadata(v.file_name(".dat")).unwrap().len(),
            before
        );

        v.delete_needle(&mut pending_needle(1, b""), true).unwrap();
        let err = v.read_needle(&mut pending_needle(1, b"")).unwrap_err();
        assert!(matches!(err, VolumeError::Deleted));
    }

    /// Only writes already in flight and carrying the delete's cookie are
    /// cancelled.
    #[test]
    fn test_pending_write_cancel_leaves_later_writes() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        v.delete_needle(&mut pending_needle(1, b""), false).unwrap();
        let n = pending_needle(1, b"after the delete");
        let pending = v.track_pending_write(&n);
        write_pending(&v, n, false, pending).unwrap();
        let mut got = pending_needle(1, b"");
        v.read_needle(&mut got).unwrap();
        assert_eq!(got.data, b"after the delete");

        let n = pending_needle(2, b"other cookie");
        let pending = v.track_pending_write(&n);
        v.cancel_pending_writes(n.id, Cookie(n.cookie.0 + 1));
        write_pending(&v, n, false, pending).unwrap();
        let mut got = pending_needle(2, b"");
        v.read_needle(&mut got).unwrap();
        assert_eq!(got.data, b"other cookie");
    }

    /// The cancelled write is taken back before the next write of the needle
    /// runs, so an identical write sent after the delete appends its own copy
    /// instead of matching the record about to be deleted.
    #[test]
    fn test_write_after_cancelled_write_stays_live() {
        for fsync in [false, true] {
            let tmp = TempDir::new().unwrap();
            let v = make_test_volume(tmp.path().to_str().unwrap());

            let first = pending_needle(1, b"same bytes");
            let first_pending = v.track_pending_write(&first);
            v.cancel_pending_writes(first.id, first.cookie);
            let retry = pending_needle(1, b"same bytes");
            let retry_pending = v.track_pending_write(&retry);
            let mut results = v.write_pending_needles(
                &mut [(first, fsync), (retry, fsync)],
                &[Some(first_pending), Some(retry_pending)],
            );
            let retried = results.pop().unwrap().unwrap();
            assert!(
                !retried.2,
                "fsync={fsync}: the retry matched the cancelled write"
            );
            assert!(matches!(results.pop().unwrap(), Err(VolumeError::Deleted)));

            let mut got = pending_needle(1, b"");
            v.read_needle(&mut got).unwrap();
            assert_eq!(got.data, b"same bytes");
        }
    }

    /// An upload is tracked before its body is read, and may wait to enter the
    /// volume behind a write of the same id. A write entering the volume waits
    /// only for the writes that entered before it, never for such an upload;
    /// the upload, once it enters, waits for the writes that entered before it.
    #[test]
    fn test_write_does_not_wait_for_an_upload_still_coming_in() {
        let tmp = TempDir::new().unwrap();
        let v = make_test_volume(tmp.path().to_str().unwrap());

        let mut incoming = v.track_incoming_write(&pending_needle(1, b""));
        let mut entered = v.track_pending_write(&pending_needle(1, b"payload"));
        assert!(
            waits_for(&entered).is_none(),
            "a write entering the volume waits for an upload still coming in"
        );
        futures::executor::block_on(entered.wait_for_earlier_writes());

        incoming.enter();
        assert!(
            links(waits_for(&incoming), &entered),
            "an upload entering the volume does not wait for the write that entered before it"
        );
        drop(entered);
        futures::executor::block_on(incoming.wait_for_earlier_writes());
    }

    /// The write a pending write still has to wait for.
    fn waits_for(w: &PendingWrite) -> Option<Arc<TrackedWrite>> {
        w.flag.waits_for.lock().unwrap().clone()
    }

    fn links(link: Option<Arc<TrackedWrite>>, to: &PendingWrite) -> bool {
        link.is_some_and(|link| Arc::ptr_eq(&link, &to.flag))
    }

    /// A write entering the volume keeps one link, to the latest write of
    /// its id that entered before it, so however many rewrites of an id are
    /// queued each holds one; an upload still coming in is skipped, and goes
    /// behind the latest once it enters. A write that returns before its own
    /// wait is over (its client went away) leaves what it still waited for to
    /// the write behind it.
    #[test]
    fn test_writes_of_an_id_wait_in_a_chain() {
        use futures::FutureExt;
        let tmp = TempDir::new().unwrap();
        let v = make_test_volume(tmp.path().to_str().unwrap());
        let n = || pending_needle(1, b"payload");

        let mut incoming = v.track_incoming_write(&n());
        let first = v.track_pending_write(&n());
        let mut second = v.track_pending_write(&n());
        let mut third = v.track_pending_write(&n());
        assert!(waits_for(&first).is_none());
        assert!(links(waits_for(&second), &first));
        assert!(links(waits_for(&third), &second));
        incoming.enter();
        assert!(
            links(waits_for(&incoming), &third),
            "an upload entering the volume goes behind the latest write that entered"
        );

        assert!(second.wait_for_earlier_writes().now_or_never().is_none());
        drop(second);
        assert!(
            third.wait_for_earlier_writes().now_or_never().is_none(),
            "a write behind one that left mid-wait went ahead of the write before that"
        );
        assert!(links(waits_for(&third), &first));
        drop(first);
        futures::executor::block_on(third.wait_for_earlier_writes());
        assert!(waits_for(&third).is_none());
        drop(third);
        futures::executor::block_on(incoming.wait_for_earlier_writes());
        assert!(waits_for(&incoming).is_none());
    }

    /// A durable write taken back appends its tombstone after the .dat sync;
    /// the tombstone is flushed before the .idx row that points at it.
    #[test]
    fn test_taken_back_tombstone_is_synced() {
        let tmp = TempDir::new().unwrap();
        let v = make_test_volume(tmp.path().to_str().unwrap());

        let n = pending_needle(1, b"late write");
        let pending = v.track_pending_write(&n);
        let (id, cookie) = (n.id, n.cookie);
        *v.on_flush_dat_for_test.lock().unwrap() = Some(Box::new(move |v: &Volume| {
            v.cancel_pending_writes(id, cookie)
        }));
        let err = write_pending(&v, n, true, pending).unwrap_err();
        assert!(matches!(err, VolumeError::Deleted));
        assert_eq!(v.sync_counts_for_test(), (2, 1));

        let n = pending_needle(2, b"kept");
        let pending = v.track_pending_write(&n);
        write_pending(&v, n, true, pending).unwrap();
        assert_eq!(v.sync_counts_for_test(), (3, 2));
    }

    /// A write as the upload handler sends it, with its checksum.
    fn rewrite_needle(id: u64, cookie: u32, data: &[u8]) -> Needle {
        let mut n = batch_needle(id, cookie, data);
        n.checksum = CRC::new(&n.data);
        n
    }

    /// A write the way the upload paths make it: tracked, compared with the
    /// record it replaces before the volume locks, then written.
    fn write_compared(
        v: &Volume,
        mut n: Needle,
        fsync: bool,
    ) -> Result<(u64, Size, bool), VolumeError> {
        let mut pending = v.track_pending_write(&n);
        futures::executor::block_on(pending.wait_for_earlier_writes());
        v.check_rewrite(&n, &mut pending);
        if fsync {
            write_pending(v, n, true, pending)
        } else {
            v.write_pending_needle_unsynced(&mut n, Some(&pending))
                .and_then(|written| written)
        }
    }

    /// Makes check_rewrite read through `read`, and counts the reads.
    fn read_rewrites_through(
        v: &Volume,
        read: impl Fn(rewrite_read_hook::Read<'_>, &mut [u8], u64) -> io::Result<()>
        + Send
        + Sync
        + 'static,
    ) -> (
        rewrite_read_hook::Registration,
        Arc<std::sync::atomic::AtomicUsize>,
    ) {
        let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = reads.clone();
        let hook = rewrite_read_hook::register(v, move |real, buf, at| {
            counted.fetch_add(1, Ordering::SeqCst);
            read(real, buf, at)
        });
        (hook, reads)
    }

    /// Holds whoever passes it until it is opened, and tells when the first
    /// one arrived.
    #[derive(Default)]
    struct Gate {
        state: Mutex<(bool, bool)>, // (reached, open)
        changed: Condvar,
    }

    impl Gate {
        fn pass(&self) {
            let mut state = self.state.lock().unwrap();
            state.0 = true;
            self.changed.notify_all();
            while !state.1 {
                state = self.changed.wait(state).unwrap();
            }
        }

        fn reached_within(&self, timeout: Duration) -> bool {
            let state = self.state.lock().unwrap();
            let (state, _) = self
                .changed
                .wait_timeout_while(state, timeout, |state| !state.0)
                .unwrap();
            state.0
        }

        fn open(&self) {
            self.state.lock().unwrap().1 = true;
            self.changed.notify_all();
        }
    }

    fn pending_count(v: &Volume, id: NeedleId) -> usize {
        v.pending_writes
            .0
            .lock()
            .unwrap()
            .get(&id)
            .map_or(0, Vec::len)
    }

    /// A rewrite compares itself with the record it replaces holding no
    /// volume lock: while that read waits for the disk, other writes and
    /// reads of the volume go on, and the rewrite then finds itself
    /// unchanged.
    #[test]
    fn test_rewrite_compares_without_the_volume_locks() {
        for fsync in [false, true] {
            let tmp = TempDir::new().unwrap();
            let v = Arc::new(make_test_volume(tmp.path().to_str().unwrap()));
            let payload = vec![b'a'; 600 * 1024];
            write_compared(&v, rewrite_needle(1, 0xaa, &payload), fsync).unwrap();
            let before = dat_len(&v);

            let gate = Arc::new(Gate::default());
            let (_hook, reads) = read_rewrites_through(&v, {
                let gate = gate.clone();
                move |read, buf, at| {
                    gate.pass();
                    read(buf, at)
                }
            });
            let rewrite = {
                let v = v.clone();
                let n = rewrite_needle(1, 0xaa, &payload);
                std::thread::spawn(move || write_compared(&v, n, fsync))
            };
            assert!(
                gate.reached_within(Duration::from_secs(5)),
                "fsync={fsync}: the rewrite never read the record it replaces"
            );

            let (done_tx, done_rx) = std::sync::mpsc::channel();
            {
                let v = v.clone();
                std::thread::spawn(move || {
                    let mut other = rewrite_needle(2, 0xbb, b"another file");
                    let written = v.write_needle(&mut other, true, fsync).and_then(|_| {
                        let mut got = batch_needle(1, 0xaa, b"");
                        v.read_needle(&mut got).map(|_| got.data.len())
                    });
                    let _ = done_tx.send(written);
                });
            }
            let read_len = done_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("another write or read of the volume waited for the rewrite's disk read")
                .unwrap();
            assert_eq!(read_len, payload.len());
            let after_other = dat_len(&v);

            gate.open();
            let (_, _, unchanged) = rewrite.join().unwrap().unwrap();
            assert!(
                unchanged,
                "fsync={fsync}: the rewrite was not found unchanged"
            );
            assert!(after_other > before);
            assert_eq!(dat_len(&v), after_other, "the unchanged rewrite appended");
            // the header, the data in chunks of at most REWRITE_COMPARE_CHUNK, the tail
            let want_reads = 2 + payload.len().div_ceil(REWRITE_COMPARE_CHUNK);
            assert_eq!(
                reads.load(Ordering::SeqCst),
                want_reads,
                "reads of a 600 KiB record"
            );
        }
    }

    /// Under the locks the write takes the comparison's answer instead of
    /// reading the record again. The comparison here reads an intact copy of
    /// the record while the .dat holds a damaged one: a second read under
    /// the locks would find a CRC error and append.
    #[test]
    fn test_rewrite_uses_the_comparison_under_the_locks() {
        let tmp = TempDir::new().unwrap();
        let v = make_test_volume(tmp.path().to_str().unwrap());
        let payload = vec![b'a'; 4096];
        write_compared(&v, rewrite_needle(1, 0xaa, &payload), false).unwrap();
        let nv =
            v.io.read()
                .unwrap()
                .nm
                .as_ref()
                .unwrap()
                .get(NeedleId(1))
                .unwrap()
                .unwrap();

        let intact = std::fs::read(v.file_name(".dat")).unwrap();
        let mut damaged = intact.clone();
        let at = nv.offset.to_actual_offset() as usize + NEEDLE_HEADER_SIZE + DATA_SIZE_SIZE + 10;
        damaged[at] = b'b';
        std::fs::write(v.file_name(".dat"), &damaged).unwrap();
        let (_hook, reads) = read_rewrites_through(&v, move |_, buf, at| {
            let at = at as usize;
            buf.copy_from_slice(&intact[at..at + buf.len()]);
            Ok(())
        });

        let before = dat_len(&v);
        let (_, _, unchanged) =
            write_compared(&v, rewrite_needle(1, 0xaa, &payload), false).unwrap();
        assert!(unchanged, "the locks read the record again");
        assert!(reads.load(Ordering::SeqCst) > 0);
        assert_eq!(dat_len(&v), before, "the unchanged rewrite appended");
    }

    /// A comparison made before a compaction commit describes the volume's
    /// old files: the write checks under the locks as before. The comparison
    /// here reads a copy in which the record differs, so it answers
    /// "changed"; used after the commit it would append a record the volume
    /// already holds.
    #[test]
    fn test_rewrite_compared_before_a_compaction_checks_again() {
        let tmp = TempDir::new().unwrap();
        let v = Arc::new(make_test_volume(tmp.path().to_str().unwrap()));
        write_compared(&v, rewrite_needle(1, 0xaa, b"payload"), false).unwrap();
        let nv =
            v.io.read()
                .unwrap()
                .nm
                .as_ref()
                .unwrap()
                .get(NeedleId(1))
                .unwrap()
                .unwrap();
        let mut other = std::fs::read(v.file_name(".dat")).unwrap();
        other[nv.offset.to_actual_offset() as usize + NEEDLE_HEADER_SIZE + DATA_SIZE_SIZE] ^= 0xff;

        let gate = Arc::new(Gate::default());
        let (_hook, _) = read_rewrites_through(&v, {
            let gate = gate.clone();
            move |_, buf, at| {
                gate.pass();
                let at = at as usize;
                buf.copy_from_slice(&other[at..at + buf.len()]);
                Ok(())
            }
        });
        let rewrite = {
            let v = v.clone();
            std::thread::spawn(move || {
                write_compared(&v, rewrite_needle(1, 0xaa, b"payload"), false)
            })
        };
        assert!(
            gate.reached_within(Duration::from_secs(5)),
            "the rewrite never read the record it replaces"
        );
        v.compact_by_index(0, 0, |_| true).unwrap();
        v.commit_compact().unwrap();
        let after_commit =
            v.io.read()
                .unwrap()
                .nm
                .as_ref()
                .unwrap()
                .get(NeedleId(1))
                .unwrap()
                .unwrap();
        // the record sits where it was: only the revision tells the files apart
        assert_eq!(
            (after_commit.offset, after_commit.size),
            (nv.offset, nv.size)
        );
        let before = dat_len(&v);

        gate.open();
        let (_, _, unchanged) = rewrite.join().unwrap().unwrap();
        assert!(unchanged, "the stale comparison was used after the commit");
        assert_eq!(dat_len(&v), before, "the unchanged rewrite appended");
    }

    /// A write of a file id the volume does not hold compares nothing.
    #[test]
    fn test_fresh_write_compares_nothing() {
        let tmp = TempDir::new().unwrap();
        let v = make_test_volume(tmp.path().to_str().unwrap());
        let (_hook, reads) = read_rewrites_through(&v, |read, buf, at| read(buf, at));
        write_compared(&v, rewrite_needle(1, 0xaa, b"first"), false).unwrap();
        write_compared(&v, rewrite_needle(2, 0xaa, b"second"), true).unwrap();
        assert_eq!(reads.load(Ordering::SeqCst), 0);
        // a rewrite does compare, so the hook is in place
        write_compared(&v, rewrite_needle(2, 0xaa, b"second"), false).unwrap();
        assert!(reads.load(Ordering::SeqCst) > 0);
    }

    /// When the comparison cannot be made (a compaction commit swapped the
    /// file, a read error), the locked checks decide as before: an unchanged
    /// rewrite, a changed one, a wrong cookie.
    #[test]
    fn test_rewrite_without_a_comparison_checks_under_the_locks() {
        for fsync in [false, true] {
            let tmp = TempDir::new().unwrap();
            let v = make_test_volume(tmp.path().to_str().unwrap());
            write_compared(&v, rewrite_needle(1, 7, b"original"), fsync).unwrap();
            let (_hook, reads) =
                read_rewrites_through(&v, |_, _, _| Err(io::Error::other("file closed")));

            let (_, _, unchanged) =
                write_compared(&v, rewrite_needle(1, 7, b"original"), fsync).unwrap();
            assert!(unchanged, "fsync={fsync}: same data");
            let (_, _, unchanged) =
                write_compared(&v, rewrite_needle(1, 7, b"changed"), fsync).unwrap();
            assert!(!unchanged, "fsync={fsync}: changed data");
            let mut got = batch_needle(1, 7, b"");
            v.read_needle(&mut got).unwrap();
            assert_eq!(got.data, b"changed");
            let err = write_compared(&v, rewrite_needle(1, 8, b"changed"), fsync).unwrap_err();
            assert!(matches!(err, VolumeError::CookieMismatch(8)), "{err}");
            assert_eq!(
                reads.load(Ordering::SeqCst),
                3,
                "one comparison read per rewrite"
            );
        }
    }

    /// With a comparison that succeeds, the cookie check still refuses a
    /// write of an existing id under another cookie, from the stored header
    /// the comparison read.
    #[test]
    fn test_rewrite_comparison_keeps_the_cookie_check() {
        let tmp = TempDir::new().unwrap();
        let v = make_test_volume(tmp.path().to_str().unwrap());
        write_compared(&v, rewrite_needle(1, 7, b"original"), false).unwrap();
        let (_hook, reads) = read_rewrites_through(&v, |read, buf, at| read(buf, at));
        let err = write_compared(&v, rewrite_needle(1, 8, b"original"), false).unwrap_err();
        assert!(matches!(err, VolumeError::CookieMismatch(8)), "{err}");
        assert!(
            reads.load(Ordering::SeqCst) > 0,
            "the rewrite made no comparison"
        );
        let mut got = batch_needle(1, 7, b"");
        v.read_needle(&mut got).unwrap();
        assert_eq!(got.data, b"original");
    }

    /// The comparison keeps is_file_unchanged's rule: a needle with a TTL,
    /// stored or arriving, is always rewritten, so the rewrite restarts its
    /// expiry on every replica.
    #[test]
    fn test_rewrite_comparison_keeps_the_ttl_rule() {
        use crate::storage::needle::ttl::TTL;
        let tmp = TempDir::new().unwrap();
        let v = make_test_volume(tmp.path().to_str().unwrap());
        let (_hook, reads) = read_rewrites_through(&v, |read, buf, at| read(buf, at));
        let ttl_needle = |id: u64, with_ttl: bool| {
            let mut n = rewrite_needle(id, 0x1234, format!("payload {id}").as_bytes());
            if with_ttl {
                n.ttl = Some(TTL::read("1m").unwrap());
                n.set_has_ttl();
            }
            n
        };
        let cases = [
            ("same ttl", true, true, false),
            ("ttl added", false, true, false),
            ("ttl dropped", true, false, false),
            ("no ttl", false, false, true),
        ];
        for (i, (name, first, second, want_unchanged)) in cases.into_iter().enumerate() {
            let id = i as u64 + 1;
            write_compared(&v, ttl_needle(id, first), false).unwrap();
            let reads_before = reads.load(Ordering::SeqCst);
            let dat_before = dat_len(&v);
            let (_, _, unchanged) = write_compared(&v, ttl_needle(id, second), false).unwrap();
            // an arriving TTL is known before the read: the header alone, for
            // the cookie check; otherwise the header, the data and the tail
            let want_reads = if second { 1 } else { 3 };
            assert_eq!(
                reads.load(Ordering::SeqCst) - reads_before,
                want_reads,
                "{name}: reads of the stored record"
            );
            assert_eq!(unchanged, want_unchanged, "{name}");
            assert_eq!(dat_len(&v) > dat_before, !want_unchanged, "{name}: append");
            let mut got = batch_needle(id, 0x1234, b"");
            v.read_needle(&mut got).unwrap();
            assert_eq!(got.has_ttl(), second, "{name}: stored ttl flag");
        }
    }

    /// A needle with a TTL is always rewritten, so the comparison before the
    /// locks reads only the stored header, for the cookie check, not the
    /// whole record: an identical resend with a TTL, arriving or from the
    /// volume, appends after one header read, and another cookie is still
    /// refused. Mirrors Go's TestTtlRewriteReadsOnlyTheStoredHeader.
    #[test]
    fn test_ttl_rewrite_reads_only_the_stored_header() {
        use crate::storage::needle::ttl::TTL;
        let ttl = TTL::read("1m").unwrap();
        let payload = vec![b'a'; 600 * 1024];
        for (name, volume_ttl, needle_ttl) in [
            ("arriving ttl", None, true),
            ("volume ttl", Some(ttl), false),
        ] {
            let tmp = TempDir::new().unwrap();
            let dir = tmp.path().to_str().unwrap();
            let v = Volume::new(
                dir,
                dir,
                VolumeId(1),
                NeedleMapKind::InMemory,
                &VolumeSpec {
                    ttl: volume_ttl,
                    ..VolumeSpec::default()
                },
            )
            .unwrap();
            let needle = |cookie: u32| {
                let mut n = rewrite_needle(1, cookie, &payload);
                if needle_ttl {
                    n.ttl = Some(ttl);
                    n.set_has_ttl();
                }
                n
            };
            write_compared(&v, needle(0xaa), false).unwrap();
            let (_hook, reads) = read_rewrites_through(&v, |read, buf, at| read(buf, at));

            let before = dat_len(&v);
            let (_, _, unchanged) = write_compared(&v, needle(0xaa), false).unwrap();
            assert!(!unchanged, "{name}: the resend was not appended");
            assert!(dat_len(&v) > before, "{name}: the resend did not append");
            assert_eq!(
                reads.load(Ordering::SeqCst),
                1,
                "{name}: reads of the stored record"
            );

            let err = write_compared(&v, needle(0xbb), false).unwrap_err();
            assert!(
                matches!(err, VolumeError::CookieMismatch(0xbb)),
                "{name}: {err}"
            );
            assert_eq!(
                reads.load(Ordering::SeqCst),
                2,
                "{name}: reads after the refused write"
            );
            let mut got = batch_needle(1, 0xaa, b"");
            v.read_needle(&mut got).unwrap();
            assert_eq!(got.data.len(), payload.len(), "{name}");
        }
    }

    /// A write sent again while its first copy still waits for the volume
    /// locks (a replica forward whose primary gave up) compares itself with
    /// the first copy once that has landed, instead of finding no record and
    /// comparing under the locks afterwards.
    #[test]
    fn test_resent_write_compares_with_the_copy_still_queued() {
        let tmp = TempDir::new().unwrap();
        let v = Arc::new(make_test_volume(tmp.path().to_str().unwrap()));
        let (_hook, reads) = read_rewrites_through(&v, |read, buf, at| read(buf, at));

        let held = v.data_file_sync_lock.lock().unwrap(); // the first copy queues for the locks
        let send = || {
            let v = v.clone();
            std::thread::spawn(move || {
                write_compared(&v, rewrite_needle(1, 0xaa, b"payload"), false)
            })
        };
        let wait_pending = |count: usize| {
            let deadline = Instant::now() + Duration::from_secs(5);
            while pending_count(&v, NeedleId(1)) < count {
                assert!(
                    Instant::now() < deadline,
                    "{count} writes never became pending"
                );
                std::thread::sleep(Duration::from_millis(5));
            }
        };
        let first = send();
        wait_pending(1);
        let resent = send();
        wait_pending(2);
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(
            reads.load(Ordering::SeqCst),
            0,
            "the resent write compared before the first copy landed"
        );
        drop(held);

        let (_, _, unchanged) = first.join().unwrap().unwrap();
        assert!(!unchanged, "first copy");
        let (_, _, unchanged) = resent.join().unwrap().unwrap();
        assert!(unchanged, "resent copy");
        assert!(
            reads.load(Ordering::SeqCst) > 0,
            "the resent write did not compare itself with the first copy before the locks"
        );
    }

    /// Compared before the locks or under them, every rewrite gets the same
    /// answer: two volumes with the same history, one taking every rewrite
    /// through check_rewrite and one through the locked check alone.
    #[test]
    fn test_rewrite_comparison_answers_as_the_locked_check() {
        use crate::storage::needle::ttl::TTL;
        let tmp_a = TempDir::new().unwrap();
        let tmp_b = TempDir::new().unwrap();
        let compared = make_test_volume(tmp_a.path().to_str().unwrap());
        let locked = make_test_volume(tmp_b.path().to_str().unwrap());
        let (_hook, reads) = read_rewrites_through(&compared, |read, buf, at| read(buf, at));
        let needle = |id: u64, cookie: u32, data: &[u8], ttl: bool| {
            let mut n = rewrite_needle(id, cookie, data);
            if ttl {
                n.ttl = Some(TTL::read("3d").unwrap());
                n.set_has_ttl();
            }
            n
        };
        let mut expected_reads = 0;
        for id in 1..=60u64 {
            let data: Vec<u8> = (0..(id * 997 % 5000)).map(|i| (i * id) as u8).collect();
            let ttl = id % 5 == 0;
            for v in [&compared, &locked] {
                v.write_needle(&mut needle(id, 0x10, &data, ttl), true, false)
                    .unwrap();
            }
            let mut changed = data.clone();
            if let Some(b) = changed.get_mut(data.len() / 2) {
                *b ^= 1;
            }
            let variants = [
                needle(id, 0x10, &data, ttl),
                needle(id, 0x10, &data, !ttl),
                needle(id, 0x11, &data, ttl),
                needle(id, 0x10, &changed, ttl),
                needle(id, 0x10, &[&data[..], b"x"].concat(), ttl),
                needle(id, 0x10, &data, ttl),
            ];
            for (variant, n) in variants.into_iter().enumerate() {
                let mut twin = n.clone();
                let got = write_compared(&compared, n, variant % 2 == 0);
                let want = locked.write_needle(&mut twin, true, variant % 2 == 0);
                assert_eq!(
                    format!("{:?}", got.map(|(_, size, unchanged)| (size, unchanged))),
                    format!("{:?}", want.map(|(_, size, unchanged)| (size, unchanged))),
                    "id {id} variant {variant}"
                );
                expected_reads += 1;
            }
        }
        assert!(
            reads.load(Ordering::SeqCst) >= expected_reads,
            "rewrites made no comparison"
        );
        assert_eq!(dat_len(&compared), dat_len(&locked));
    }

    // Guard the Rust integrity-check tombstone path against the Go regression
    // where verifyDeletedNeedleIntegrity forwarded TombstoneFileSize into the
    // needle-size check, mismatched against the on-disk Size=0 header, and
    // sent every volume with a trailing deletion read-only on load. The Rust
    // check guards its size comparison with !size.is_deleted(); this test
    // keeps that guarantee from silently regressing.
    #[test]
    fn test_check_volume_data_integrity_with_deletion_tombstone() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();

        {
            let v = make_test_volume(dir);
            for i in 1..=3 {
                let data = format!("data {}", i);
                let mut n = Needle {
                    id: NeedleId(i),
                    cookie: Cookie(i as u32),
                    data: data.as_bytes().to_vec(),
                    data_size: data.len() as u32,
                    ..Needle::default()
                };
                v.write_needle(&mut n, true, false).unwrap();
            }
            v.delete_needle(
                &mut Needle {
                    id: NeedleId(2),
                    cookie: Cookie(2),
                    ..Needle::default()
                },
                false,
            )
            .unwrap();
            v.sync_to_disk().unwrap();
        }

        let v = Volume::new(
            dir,
            dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        )
        .unwrap();
        assert!(
            !v.is_no_write_or_delete(),
            "volume should not be read-only after reload with trailing deletion tombstone"
        );
    }

    // Reproduce the delete-traffic TTL bug: deletes append a tombstone to the
    // .dat, which moves the file's mtime, and the loader read the TTL clock
    // back from that mtime. A volume taking delete traffic therefore had
    // is_expired() re-armed for another full TTL on every restart and was
    // never reclaimed.
    #[test]
    fn test_ttl_clock_survives_deletes() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let ttl = crate::storage::needle::ttl::TTL::read("5m").unwrap();
        let last_write_ns = (SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
            - 2 * 60 * 60)
            * 1_000_000_000;

        let content_size = {
            let v = make_ttl_volume(dir, ttl);
            let mut written = Vec::new();
            for i in 1..=3u64 {
                let data = format!("data {}", i);
                let mut n = Needle {
                    id: NeedleId(i),
                    cookie: Cookie(i as u32),
                    data: data.as_bytes().to_vec(),
                    data_size: data.len() as u32,
                    ..Needle::default()
                };
                let (offset, _, _) = v.write_needle(&mut n, true, false).unwrap();
                written.push((offset, n.size));
            }
            // More than one tombstone: the scan has to walk back over the whole
            // run of them to reach a write.
            for i in [2u64, 3] {
                v.delete_needle(
                    &mut Needle {
                        id: NeedleId(i),
                        cookie: Cookie(i as u32),
                        ..Needle::default()
                    },
                    false,
                )
                .unwrap();
            }
            v.sync_to_disk().unwrap();
            // Backdate the writes on disk so the last one sits well outside the
            // TTL, while the tombstones leave the .dat mtime at now.
            for (offset, size) in written {
                backdate_append_at_ns(&v.dat_path(), offset, size, last_write_ns);
            }
            v.content_size()
        };

        let v = make_ttl_volume(dir, ttl);
        assert_eq!(v.last_modified_ts(), last_write_ns / 1_000_000_000);
        assert!(
            v.is_expired(content_size, 1024 * 1024),
            "a TTL volume whose last write is 2h old must be expired after a reload"
        );
    }

    // The one layout where a .dat's order does not track its write order:
    // vacuum rewrites it by key, and an overwrite keeps its original, lower key.
    // Reading the position rather than the timestamps would recover the
    // highest-key needle's older write time and expire the volume before the
    // overwrite has lived out its TTL.
    #[test]
    fn test_ttl_clock_after_vacuum_takes_newest_write() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let ttl = crate::storage::needle::ttl::TTL::read("5m").unwrap();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let old_write_ns = (now - 2 * 60 * 60) * 1_000_000_000;
        let new_write_ns = (now - 60) * 1_000_000_000;

        let content_size = {
            let v = make_ttl_volume(dir, ttl);
            // Needle 1 is overwritten last but sorts first, so vacuum leaves it
            // at the head of the .dat with the newest timestamp of the three.
            for (id, append_at_ns) in [(2u64, old_write_ns), (3, old_write_ns), (1, new_write_ns)] {
                let data = format!("data {}", id);
                let mut n = Needle {
                    id: NeedleId(id),
                    cookie: Cookie(id as u32),
                    data: data.as_bytes().to_vec(),
                    data_size: data.len() as u32,
                    ..Needle::default()
                };
                let (offset, _, _) = v.write_needle(&mut n, true, false).unwrap();
                v.sync_to_disk().unwrap();
                backdate_append_at_ns(&v.dat_path(), offset, n.size, append_at_ns);
            }
            v.compact_by_index(0, 0, |_| true).unwrap();
            v.commit_compact().unwrap();
            v.content_size()
        };

        let v = make_ttl_volume(dir, ttl);
        assert_eq!(v.last_modified_ts(), new_write_ns / 1_000_000_000);
        assert!(
            !v.is_expired(content_size, 1024 * 1024),
            "a volume overwritten a minute ago must not be expired after a vacuum and reload"
        );
    }

    // Covers the reload that ends a vacuum commit: the clock must keep the
    // last write's append time rather than be re-derived, and the intervening
    // delete's tombstone must not freshen it.
    #[test]
    fn test_ttl_clock_carried_across_vacuum_commit() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let ttl = crate::storage::needle::ttl::TTL::read("5m").unwrap();
        let last_write_ns = (SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
            - 2 * 60 * 60)
            * 1_000_000_000;

        let v = make_ttl_volume(dir, ttl);
        let mut written = Vec::new();
        for i in 1..=3u64 {
            let data = format!("data {}", i);
            let mut n = Needle {
                id: NeedleId(i),
                cookie: Cookie(i as u32),
                data: data.as_bytes().to_vec(),
                data_size: data.len() as u32,
                ..Needle::default()
            };
            let (offset, _, _) = v.write_needle(&mut n, true, false).unwrap();
            written.push((offset, n.size));
        }
        v.delete_needle(
            &mut Needle {
                id: NeedleId(2),
                cookie: Cookie(2),
                ..Needle::default()
            },
            false,
        )
        .unwrap();
        v.sync_to_disk().unwrap();
        for (offset, size) in written {
            backdate_append_at_ns(&v.dat_path(), offset, size, last_write_ns);
        }
        // Where a restart's recovery would have left the clock. The delete
        // above pushed last_append_at_ns to ~now; the commit must not use it.
        v.set_last_modified_ts_for_test(last_write_ns / 1_000_000_000);
        v.io.write().unwrap().last_write_append_at_ns = last_write_ns;

        v.compact_by_index(0, 0, |_| true).unwrap();
        v.commit_compact().unwrap();

        assert_eq!(v.last_modified_ts(), last_write_ns / 1_000_000_000);
        assert!(
            v.is_expired(v.content_size(), 1024 * 1024),
            "a TTL volume whose last write is 2h old must stay expired across a vacuum commit"
        );
    }

    // The clock can have drifted ahead of or behind when the last write was
    // appended; the commit keeps the server-side write watermark the recovery
    // scan would recompute.
    #[test]
    fn test_ttl_clock_at_commit_uses_append_time() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let ttl = crate::storage::needle::ttl::TTL::read("5m").unwrap();
        let future = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
            + 24 * 60 * 60;

        let v = make_ttl_volume(dir, ttl);
        let data = b"data".to_vec();
        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(1),
            data,
            data_size: 4,
            ..Needle::default()
        };
        v.write_needle(&mut n, true, false).unwrap();
        v.set_last_modified_ts_for_test(future);
        let append_watermark_sec = v.io.read().unwrap().last_write_append_at_ns / 1_000_000_000;

        v.compact_by_index(0, 0, |_| true).unwrap();
        v.commit_compact().unwrap();

        assert_eq!(v.last_modified_ts(), append_watermark_sec);
    }

    // The expiry of a volume counts from when its last needle was appended,
    // not from the modified time that came with the upload.
    #[test]
    fn test_ttl_clock_ignores_client_modified_time() {
        let ttl = crate::storage::needle::ttl::TTL::read("1y").unwrap();
        for fsync in [false, true] {
            for last_modified in [1, u64::MAX] {
                let tmp = TempDir::new().unwrap();
                let v = make_ttl_volume(tmp.path().to_str().unwrap(), ttl);
                let mut writes = vec![(batch_needle(1, 0xaa, b"data"), fsync)];
                writes[0].0.last_modified = last_modified;
                assert!(v.write_needles_grouped(&mut writes)[0].is_ok());

                let append_at_sec = writes[0].0.append_at_ns / 1_000_000_000;
                assert_eq!(v.expire_at_sec(), append_at_sec + ttl.to_seconds());
            }
        }
    }

    // volume.merge fills a new volume with copied needles only.
    #[test]
    fn test_ttl_clock_follows_copied_needles() {
        let ttl = crate::storage::needle::ttl::TTL::read("5m").unwrap();
        let (source_dir, target_dir) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let source = make_ttl_volume(source_dir.path().to_str().unwrap(), ttl);
        let target = make_ttl_volume(target_dir.path().to_str().unwrap(), ttl);
        let mut n = batch_needle(1, 0xaa, b"data");
        let (offset, _, _) = source.write_needle(&mut n, true, false).unwrap();
        let blob = source.read_needle_blob(offset as i64, n.size).unwrap();

        target
            .write_needle_blob_and_index(NeedleId(1), &blob, n.size)
            .unwrap();

        let append_at_sec = target.io.read().unwrap().last_write_append_at_ns / 1_000_000_000;
        assert_eq!(target.expire_at_sec(), append_at_sec + ttl.to_seconds());
        assert!(!target.is_expired(target.content_size(), 1024 * 1024));
        assert!(!target.is_expired_long_enough(10));
    }

    // A vacuum commit whose newest write was deleted first: the carried
    // watermark belonged to that write, so the commit has to let the reload
    // rescan and land on the newest surviving write rather than keep the
    // volume alive on a deleted write's time.
    #[test]
    fn test_ttl_clock_at_commit_skips_deleted_write() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let ttl = crate::storage::needle::ttl::TTL::read("5m").unwrap();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let old_write_ns = (now - 2 * 60 * 60) * 1_000_000_000;
        let new_write_ns = (now - 60 * 60) * 1_000_000_000;

        let v = make_ttl_volume(dir, ttl);
        for (id, append_at_ns) in [(1u64, old_write_ns), (2, new_write_ns)] {
            let data = format!("data {}", id);
            let mut n = Needle {
                id: NeedleId(id),
                cookie: Cookie(id as u32),
                data: data.as_bytes().to_vec(),
                data_size: data.len() as u32,
                ..Needle::default()
            };
            let (offset, _, _) = v.write_needle(&mut n, true, false).unwrap();
            v.sync_to_disk().unwrap();
            backdate_append_at_ns(&v.dat_path(), offset, n.size, append_at_ns);
        }
        // The delete lands inside the commit window: makeup_diff replays its
        // tombstone into the new .idx behind the write row the copy carried.
        v.compact_by_index(0, 0, |_| true).unwrap();
        v.delete_needle(
            &mut Needle {
                id: NeedleId(2),
                cookie: Cookie(2),
                ..Needle::default()
            },
            false,
        )
        .unwrap();
        assert!(
            v.io.read().unwrap().last_write_deleted,
            "deleting the newest write must mark the watermark dead"
        );
        v.commit_compact().unwrap();

        assert_eq!(v.last_modified_ts(), old_write_ns / 1_000_000_000);
        assert!(
            !v.io.read().unwrap().last_write_deleted,
            "the reload's rescan must reseed the watermark off the surviving write"
        );
    }

    // Guard the destroy time an EC volume is reclaimed on: it was recomputed as
    // now+TTL every time the .vif was written, so a read-only mark, a tier
    // upload or an EC encode handed an already expiring volume another full TTL.
    #[test]
    fn test_expire_at_sec_counts_from_last_write() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let ttl = crate::storage::needle::ttl::TTL::read("5m").unwrap();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();

        let v = make_ttl_volume(dir, ttl);
        // A volume with nothing written yet has no last write to count from, and
        // must not land in 1970 with its data due for destruction on sight.
        assert!(v.expire_at_sec() >= now);

        v.set_last_modified_ts_for_test(now - 3600);
        let want = now - 3600 + ttl.to_seconds();
        for pass in 0..2 {
            v.save_volume_info().unwrap();
            assert_eq!(
                v.volume_info().expire_at_sec,
                want,
                ".vif save {} moved the destroy time off the last write",
                pass
            );
        }
    }

    fn make_ttl_volume(dir: &str, ttl: crate::storage::needle::ttl::TTL) -> Volume {
        Volume::new(
            dir,
            dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec {
                ttl: Some(ttl),
                ..Default::default()
            },
        )
        .unwrap()
    }

    fn backdate_append_at_ns(dat_path: &str, offset: u64, size: Size, append_at_ns: u64) {
        let ts_offset =
            offset + NEEDLE_HEADER_SIZE as u64 + size.0 as u64 + NEEDLE_CHECKSUM_SIZE as u64;
        let mut f = OpenOptions::new().write(true).open(dat_path).unwrap();
        f.seek(SeekFrom::Start(ts_offset)).unwrap();
        f.write_all(&append_at_ns.to_be_bytes()).unwrap();
    }

    fn write_three_needles(dir: &str) {
        let v = make_test_volume(dir);
        for i in 1..=3u64 {
            let data = format!("data {}", i);
            let mut n = Needle {
                id: NeedleId(i),
                cookie: Cookie(i as u32),
                data: data.as_bytes().to_vec(),
                data_size: data.len() as u32,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();
        }
        v.sync_to_disk().unwrap();
    }

    fn reload_volume(dir: &str) -> Volume {
        Volume::new(
            dir,
            dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        )
        .unwrap()
    }

    // A torn shutdown can leave bytes in the .dat past the last indexed
    // needle. Appending after such a tail would place the next needle at an
    // offset the 8-byte-unit .idx encoding may not represent, so the load
    // check must quarantine the volume read-only, matching Go's
    // verifyNeedleIntegrity "actual N bytes expected M bytes" behavior.
    #[test]
    fn test_integrity_detects_unindexed_dat_tail() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        write_three_needles(dir);

        let dat_path = volume_file_name(dir, "", VolumeId(1)) + ".dat";
        let mut f = OpenOptions::new().append(true).open(&dat_path).unwrap();
        f.write_all(&[0xFFu8; 100]).unwrap();
        f.sync_all().unwrap();
        drop(f);

        let v = reload_volume(dir);
        assert!(
            v.is_no_write_or_delete(),
            "volume with unindexed .dat tail must load read-only"
        );
    }

    // Go's tail check is v3-only, so it serves a v1/v2 volume with an
    // unindexed tail read-write. Checking it here flipped whole legacy disks
    // read-only on their first boot under this server.
    #[test]
    fn test_integrity_skips_dat_tail_check_before_v3() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        {
            let v = Volume::new(
                dir,
                dir,
                VolumeId(1),
                NeedleMapKind::InMemory,
                &VolumeSpec {
                    version: VERSION_2,
                    ..Default::default()
                },
            )
            .unwrap();
            for i in 1..=3u64 {
                let data = format!("data {}", i);
                let mut n = Needle {
                    id: NeedleId(i),
                    cookie: Cookie(i as u32),
                    data: data.as_bytes().to_vec(),
                    data_size: data.len() as u32,
                    ..Needle::default()
                };
                v.write_needle(&mut n, true, false).unwrap();
            }
            v.sync_to_disk().unwrap();
        }

        let dat_path = volume_file_name(dir, "", VolumeId(1)) + ".dat";
        let mut f = OpenOptions::new().append(true).open(&dat_path).unwrap();
        f.write_all(&[0xFFu8; 96]).unwrap();
        f.sync_all().unwrap();
        drop(f);

        let v = reload_volume(dir);
        assert_eq!(v.version(), VERSION_2, "volume should reload as v2");
        assert!(
            !v.is_no_write_or_delete(),
            "v2 volume with unindexed .dat tail must stay writable, as in Go"
        );
    }

    // Same torn tail, but with a deletion tombstone as the last indexed
    // record — the tombstone path must also verify the .dat ends at it.
    #[test]
    fn test_integrity_detects_tail_after_tombstone() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        {
            let v = make_test_volume(dir);
            let data = b"data 1".to_vec();
            let mut n = Needle {
                id: NeedleId(1),
                cookie: Cookie(1),
                data: data.clone(),
                data_size: data.len() as u32,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();
            v.delete_needle(
                &mut Needle {
                    id: NeedleId(1),
                    cookie: Cookie(1),
                    ..Needle::default()
                },
                false,
            )
            .unwrap();
            v.sync_to_disk().unwrap();
        }

        let dat_path = volume_file_name(dir, "", VolumeId(1)) + ".dat";
        let mut f = OpenOptions::new().append(true).open(&dat_path).unwrap();
        f.write_all(&[0xFFu8; 64]).unwrap();
        f.sync_all().unwrap();
        drop(f);

        let v = reload_volume(dir);
        assert!(
            v.is_no_write_or_delete(),
            "volume with unindexed tail after tombstone must load read-only"
        );
    }

    // A key-sorted .idx (legacy weed fix output) puts the highest-key needle
    // last by file position, not the .dat-tail needle. The check must find
    // the true tail entry via the max-offset scan instead of falsely flipping
    // a healthy volume read-only.
    #[test]
    fn test_integrity_key_sorted_idx_no_false_readonly() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        write_three_needles(dir);

        // Swap the last two .idx entries so the file-position-last entry
        // references a mid-file needle.
        let idx_path = volume_file_name(dir, "", VolumeId(1)) + ".idx";
        let content = fs::read(&idx_path).unwrap();
        assert_eq!(content.len(), 3 * NEEDLE_MAP_ENTRY_SIZE);
        let mut swapped = content.clone();
        swapped[NEEDLE_MAP_ENTRY_SIZE..2 * NEEDLE_MAP_ENTRY_SIZE]
            .copy_from_slice(&content[2 * NEEDLE_MAP_ENTRY_SIZE..]);
        swapped[2 * NEEDLE_MAP_ENTRY_SIZE..]
            .copy_from_slice(&content[NEEDLE_MAP_ENTRY_SIZE..2 * NEEDLE_MAP_ENTRY_SIZE]);
        fs::write(&idx_path, swapped).unwrap();

        let v = reload_volume(dir);
        assert!(
            !v.is_no_write_or_delete(),
            "healthy volume with key-sorted .idx must not load read-only"
        );
    }

    // A .dat truncated mid-needle (crash during append) must quarantine.
    #[test]
    fn test_integrity_detects_truncated_dat_tail() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        write_three_needles(dir);

        let dat_path = volume_file_name(dir, "", VolumeId(1)) + ".dat";
        let len = fs::metadata(&dat_path).unwrap().len();
        let f = OpenOptions::new().write(true).open(&dat_path).unwrap();
        f.set_len(len - 5).unwrap();
        f.sync_all().unwrap();
        drop(f);

        let v = reload_volume(dir);
        assert!(
            v.is_no_write_or_delete(),
            "volume with truncated .dat tail must load read-only"
        );
    }

    /// A scrub leaves the volume to writes, deletes and a vacuum, and checks it as
    /// it was when the scrub began. Mirrors Go's test of the same name.
    #[cfg(not(windows))]
    #[test]
    fn test_scrub_goes_on_while_the_volume_changes() {
        let tmp = TempDir::new().unwrap();
        let v = make_test_volume(tmp.path().to_str().unwrap());
        let write = |id| {
            let mut n = status_test_needle(id);
            v.write_needle(&mut n, true, false).unwrap();
        };
        (1..=10).for_each(write);

        let scrub = v.open_scrub().unwrap().unwrap();
        assert_eq!(scrub.run(), (10, vec![], vec![]));
        write(11);
        v.delete_needle(&mut status_test_needle(5), false).unwrap();
        assert_eq!(
            scrub.run(),
            (10, vec![], vec![]),
            "after a write and a delete"
        );
        v.compact_by_index(0, 0, |_| true).unwrap();
        v.commit_compact().unwrap();
        assert_eq!(scrub.run(), (10, vec![], vec![]), "after a vacuum");
        assert_eq!(v.scrub().unwrap(), (10, Vec::new()), "a new scrub");
    }

    /// A write that is synced is in the .dat before it is in the index. Mirrors
    /// Go's test of the same name.
    #[test]
    fn test_scrub_waits_for_a_write_that_is_synced() {
        let tmp = TempDir::new().unwrap();
        let v = Arc::new(make_test_volume(tmp.path().to_str().unwrap()));
        let (tx, rx) = std::sync::mpsc::channel();
        let scrubbed = v.clone();
        *v.on_flush_dat_for_test.lock().unwrap() = Some(Box::new(move |_| {
            let scrub = std::thread::spawn(move || scrubbed.scrub().unwrap());
            for _ in 0..30 {
                if scrub.is_finished() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            tx.send(scrub).unwrap();
        }));
        v.write_needle(&mut status_test_needle(1), true, true)
            .unwrap();
        let scrub = rx.recv().unwrap();
        assert_eq!(scrub.join().unwrap(), (1, Vec::new()));
    }

    /// What was appended since does not complete a record that was cut short when
    /// the scrub began. Mirrors Go's test of the same name.
    #[test]
    fn test_scrub_does_not_read_past_the_data_it_opened() {
        let tmp = TempDir::new().unwrap();
        let v = make_test_volume(tmp.path().to_str().unwrap());
        for id in 1..=2 {
            v.write_needle(&mut status_test_needle(id), true, false)
                .unwrap();
        }

        let mut scrub = v.open_scrub().unwrap().unwrap();
        scrub.dat_size -= NEEDLE_PADDING_SIZE as u64;
        let (_, broken, _) = scrub.run();
        assert_eq!(broken.len(), 2, "{broken:?}");
        assert!(
            broken[0].starts_with("failed to read needle 2 on volume 1"),
            "{broken:?}"
        );
    }

    #[test]
    fn test_scrub_empty_volume() {
        // Mirror of Go's TestScrubVolumeData "zero-size volume without index"
        // case (weed/storage/volume_checking_test.go): a freshly created /
        // pre-allocated volume has a superblock-only .dat and a zero-size .idx,
        // and must scrub clean instead of being flagged as corrupt.
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        // .dat holds only the superblock; .idx is empty.
        assert_eq!(v.dat_file_size().unwrap(), SUPER_BLOCK_SIZE as u64);

        let (files_checked, broken) = v.scrub().unwrap();
        assert_eq!(files_checked, 0);
        assert!(
            broken.is_empty(),
            "empty volume should scrub clean, got {:?}",
            broken
        );

        // The index-only mode must agree.
        let (idx_checked, idx_broken) = v.scrub_index().unwrap();
        assert_eq!(idx_checked, 0);
        assert!(
            idx_broken.is_empty(),
            "empty volume should scrub_index clean, got {:?}",
            idx_broken
        );
    }

    #[test]
    fn test_scrub_overwritten_volume_scrubs_clean() {
        // An overwrite/delete appends a second .dat record + .idx row. Walking
        // the on-disk .idx (not the deduped map) makes total_read match the
        // physical .dat, so a healthy overwritten volume is NOT flagged broken.
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        for (id, body) in [(1u64, "first version"), (1, "second version"), (2, "other")] {
            let mut n = Needle {
                id: NeedleId(id),
                cookie: Cookie(id as u32),
                data: body.as_bytes().to_vec(),
                data_size: body.len() as u32,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();
        }
        v.sync_to_disk().unwrap();

        let (count, broken) = v.scrub().unwrap();
        assert!(
            broken.is_empty(),
            "overwritten volume should scrub clean, got {:?}",
            broken
        );
        assert_eq!(count, 3, "scrub must count every .idx row");
    }

    #[test]
    fn test_scrub_ignores_offset0_tombstone() {
        // A remote-tier delete appends an offset-0 tombstone to the .idx with no
        // physical .dat bytes; it must not flag the volume (neither the size
        // reconcile nor the structural overlap check).
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        let data = b"needle data".to_vec();
        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(1),
            data: data.clone(),
            data_size: data.len() as u32,
            ..Needle::default()
        };
        v.write_needle(&mut n, true, false).unwrap();
        v.sync_to_disk().unwrap();

        // Append an offset-0 logical tombstone to the on-disk .idx.
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(v.file_name(".idx"))
            .unwrap();
        crate::storage::idx::write_index_entry(
            &mut f,
            NeedleId(2),
            Offset::from_actual_offset(0),
            Size(-1),
        )
        .unwrap();
        f.sync_all().unwrap();
        drop(f);

        let (count, broken) = v.scrub().unwrap();
        assert!(
            broken.is_empty(),
            "offset-0 tombstone must not flag the volume, got {:?}",
            broken
        );
        assert_eq!(count, 2, "both .idx rows are walked");
    }

    /// A damaged needle that was deleted or written again since is not one whose reads
    /// fail. The others are read again once the record of an intact replica is
    /// written. Mirrors Go's TestScrubTellsWhichDamagedNeedlesAreRead.
    #[test]
    fn test_scrub_tells_which_damaged_needles_are_read() {
        let tmp = TempDir::new().unwrap();
        let v = make_test_volume(tmp.path().to_str().unwrap());
        for id in 1..=5 {
            v.write_needle(&mut status_test_needle(id), true, false)
                .unwrap();
        }
        let mut blobs = HashMap::new();
        for (id, at) in [
            (1, NEEDLE_HEADER_SIZE + 4),
            (2, COOKIE_SIZE),
            (3, NEEDLE_HEADER_SIZE + 4),
            (4, NEEDLE_HEADER_SIZE + 4),
        ] {
            let nv = {
                let io = v.io.read().unwrap();
                v.lookup(io.nm.as_ref().unwrap(), NeedleId(id))
                    .unwrap()
                    .unwrap()
            };
            let offset = nv.offset.to_actual_offset();
            let blob = v.read_needle_blob(offset, nv.size).unwrap();
            let mut dat = OpenOptions::new()
                .write(true)
                .open(v.file_name(".dat"))
                .unwrap();
            dat.seek(SeekFrom::Start(offset as u64 + at as u64))
                .unwrap();
            dat.write_all(&[!blob[at]]).unwrap();
            blobs.insert(id, (blob, nv.size));
        }
        let mut again = status_test_needle(3);
        again.data = vec![b'y'; 1024];
        v.write_needle(&mut again, true, false).unwrap();
        v.delete_needle(&mut status_test_needle(4), false).unwrap();

        let scrub = || {
            let (_, broken, damaged) = v.scrub_needles().unwrap();
            assert_eq!(broken.len(), damaged.len(), "{broken:?}");
            let read = damaged.iter().filter(|d| v.reads_record_of(d).unwrap());
            let read: Vec<u64> = read.map(|d| d.id.0).collect();
            (damaged.iter().map(|d| d.id.0).collect::<Vec<_>>(), read)
        };
        assert_eq!(scrub(), (vec![1, 2, 3, 4], vec![1, 2]));

        for id in [1, 2] {
            let (blob, size) = &blobs[&id];
            v.repair_needle(NeedleId(id), blob, *size).unwrap();
            let mut n = Needle {
                id: NeedleId(id),
                ..Needle::default()
            };
            v.read_needle(&mut n).unwrap();
            assert_eq!(n.data, status_test_needle(id).data, "needle {id}");
        }
        // the old records are still there, and no read gets them
        assert_eq!(scrub(), (vec![1, 2, 3, 4], vec![]));
    }

    /// A repair is asked for some time after the scrub that found the damage. It takes
    /// the place of the damaged record of the same needle only. Mirrors Go's
    /// TestRepairNeedle.
    #[test]
    fn test_repair_needle() {
        let needle = |data: &[u8]| Needle {
            id: NeedleId(1),
            cookie: Cookie(7),
            data: data.to_vec(),
            data_size: data.len() as u32,
            ..Needle::default()
        };
        let content = b"the content of the needle";
        let as_long = b"the CONTENT of the needle";
        let longer = b"other content of another length";
        type Prepare<'a> = &'a dyn Fn(&Volume, &mut Vec<u8>, &dyn Fn(usize));
        const DATA_AT: usize = NEEDLE_HEADER_SIZE + 4;
        let cases: &[(&str, Prepare, &str)] = &[
            ("data", &|_, _, flip| flip(DATA_AT), ""),
            (
                "checksum",
                &|_, record, flip| {
                    flip(NEEDLE_HEADER_SIZE + Needle::parse_header(record).2.0 as usize)
                },
                "",
            ),
            ("id", &|_, _, flip| flip(COOKIE_SIZE), ""),
            ("size", &|_, _, flip| flip(NEEDLE_HEADER_SIZE - 1), ""),
            ("not damaged", &|_, _, _| {}, "it is not damaged"),
            (
                "deleted",
                &|v, _, flip| {
                    flip(DATA_AT);
                    v.delete_needle(&mut needle(b""), false).unwrap();
                },
                "it was deleted",
            ),
            (
                "written again",
                &|v, _, flip| {
                    flip(DATA_AT);
                    v.write_needle(&mut needle(longer), true, false).unwrap();
                },
                "it was written again",
            ),
            (
                "another version",
                &|v, _, flip| {
                    v.write_needle(&mut needle(as_long), true, false).unwrap();
                    flip(DATA_AT);
                },
                "may be another version",
            ),
            (
                "both damaged",
                &|_, record, flip| {
                    flip(DATA_AT);
                    record[DATA_AT + 1] ^= 1;
                },
                "the other record is damaged, too",
            ),
            (
                "no record",
                &|v, record, _| {
                    let past_the_end = Offset::from_actual_offset(1024 * 1024);
                    let size = Needle::parse_header(record).2;
                    let mut io = v.io.write().unwrap();
                    let nm = io.nm.as_mut().unwrap();
                    nm.put(NeedleId(1), past_the_end, size).unwrap();
                },
                "the volume ends before its record",
            ),
            // a read of the unmapped start of the address space is an EIO
            #[cfg(target_os = "linux")]
            (
                "unreadable",
                &|v, _, _| {
                    let mut io = v.io.write().unwrap();
                    io.dat_file = Some(File::open("/proc/self/mem").unwrap());
                    io.dat_reader = None;
                },
                "its record cannot be read",
            ),
        ];
        for &(name, prepare, refused) in cases {
            let tmp = TempDir::new().unwrap();
            let v = make_test_volume(tmp.path().to_str().unwrap());
            v.write_needle(&mut needle(content), true, false).unwrap();
            let indexed = || {
                let io = v.io.read().unwrap();
                let nv = io.nm.as_ref().unwrap().get(NeedleId(1)).unwrap().unwrap();
                (nv.offset.to_actual_offset(), nv.size)
            };
            let (offset, size) = indexed();
            let mut record = v.read_needle_blob(offset, size).unwrap();
            let flip = |at| {
                let at = indexed().0 as usize + at;
                let dat = v.file_name(".dat");
                let byte = std::fs::read(&dat).unwrap()[at];
                let mut dat = OpenOptions::new().write(true).open(dat).unwrap();
                dat.seek(SeekFrom::Start(at as u64)).unwrap();
                dat.write_all(&[byte ^ 1]).unwrap();
            };
            if refused.is_empty() {
                let upload = |v: &Volume, _: NeedleId, _: &[u8], _: Size| {
                    v.write_needle(&mut needle(content), true, false).map(|_| ())
                };
                type Write<'a> =
                    &'a dyn Fn(&Volume, NeedleId, &[u8], Size) -> Result<(), VolumeError>;
                let writes: [Write; 3] = [
                    &Volume::repair_needle,
                    &Volume::write_needle_blob_and_index,
                    &upload,
                ];
                for write in writes {
                    prepare(&v, &mut record, &flip);
                    write(&v, NeedleId(1), &record, size).unwrap_or_else(|e| panic!("{name}: {e}"));
                    let (offset, size) = indexed();
                    let written = v.read_needle_blob(offset, size).unwrap();
                    let mut n = Needle::default();
                    n.read_bytes(&written, offset, size, v.version()).unwrap();
                    assert_eq!((n.id, &n.data[..]), (NeedleId(1), &content[..]), "{name}");
                }
                continue;
            }
            prepare(&v, &mut record, &flip);
            let before = indexed();
            match v.repair_needle(NeedleId(1), &record, size) {
                Err(VolumeError::NotRepaired(why)) if why.contains(refused) => {}
                other => panic!("{name}: got {other:?}, want it refused: {refused}"),
            }
            assert_eq!(indexed(), before, "{name}: the index changed");
        }
    }

    #[test]
    fn test_repair_needle_with_ttl() {
        use crate::storage::needle::TTL;
        for (age, refused) in [(30u64, false), (90, true)] {
            let tmp = TempDir::new().unwrap();
            let v = make_test_volume(tmp.path().to_str().unwrap());
            let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
            let written = now.as_secs() - age;
            let mut n = status_test_needle(1);
            n.last_modified = written;
            n.set_has_last_modified_date();
            n.ttl = Some(TTL::read("1m").unwrap());
            n.set_has_ttl();
            v.write_needle(&mut n, true, false).unwrap();
            let nv = {
                let io = v.io.read().unwrap();
                io.nm.as_ref().unwrap().get(NeedleId(1)).unwrap().unwrap()
            };
            let offset = nv.offset.to_actual_offset();
            let mut record = v.read_needle_blob(offset, nv.size).unwrap();
            let at = NEEDLE_HEADER_SIZE + nv.size.0 as usize + NEEDLE_CHECKSUM_SIZE;
            let written_ns = written * 1_000_000_000;
            record[at..at + TIMESTAMP_SIZE].copy_from_slice(&written_ns.to_be_bytes());
            let mut dat = OpenOptions::new()
                .write(true)
                .open(v.file_name(".dat"))
                .unwrap();
            let data_at = offset as u64 + NEEDLE_HEADER_SIZE as u64 + 4;
            dat.seek(SeekFrom::Start(data_at)).unwrap();
            dat.write_all(&[!n.data[0]]).unwrap();

            match v.repair_needle(NeedleId(1), &record, nv.size) {
                Ok(()) if !refused => {}
                Err(VolumeError::NotRepaired(why)) if refused && why == "its TTL has passed" => {}
                other => panic!("written {age} s ago: {other:?}, want refused: {refused}"),
            }
        }
    }

    /// The .dat offset a local delete's .idx row points at: the physical
    /// tombstone record. Mirrors the Go test helper localTombstoneOffset.
    fn local_tombstone_offset(v: &Volume, id: u64) -> Offset {
        let mut idx_file = File::open(v.file_name(".idx")).unwrap();
        let mut found = Offset::default();
        idx::walk_index_file(&mut idx_file, 0, |key, offset, size| {
            if key == NeedleId(id) && !offset.is_zero() && size.is_deleted() {
                found = offset;
            }
            Ok(())
        })
        .unwrap();
        assert!(
            !found.is_zero(),
            "expected a local deletion tombstone for needle {} in .idx",
            id
        );
        found
    }

    #[test]
    fn test_scrub_checks_local_deletion_tombstone() {
        // Mirror of Go's TestScrubVolumeDataChecksLocalDeletionTombstone: a
        // local delete's tombstone record is read and its needle id checked
        // against the .idx key.
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut v = make_test_volume(dir);

        write_test_needle(&mut v, 1, b"needle data");
        v.delete_needle(
            &mut Needle {
                id: NeedleId(1),
                cookie: Cookie(0x12345678),
                ..Needle::default()
            },
            false,
        )
        .unwrap();
        // A later record keeps the tombstone mid-file rather than at the tail.
        write_test_needle(&mut v, 2, b"needle data");
        v.sync_to_disk().unwrap();

        let tombstone_offset = local_tombstone_offset(&v, 1);
        let (_count, broken) = v.scrub().unwrap();
        assert!(
            broken.is_empty(),
            "healthy local deletion tombstone must pass scrub, got {:?}",
            broken
        );

        let mut id_bytes = [0u8; NEEDLE_ID_SIZE];
        NeedleId(99).to_bytes(&mut id_bytes);
        let mut dat = OpenOptions::new()
            .write(true)
            .open(v.file_name(".dat"))
            .unwrap();
        dat.seek(SeekFrom::Start(
            tombstone_offset.to_actual_offset() as u64 + COOKIE_SIZE as u64,
        ))
        .unwrap();
        dat.write_all(&id_bytes).unwrap();
        dat.sync_all().unwrap();

        let (_count, broken) = v.scrub().unwrap();
        assert!(
            broken
                .iter()
                .any(|e| e.contains("does not match needle's Id")),
            "scrub should report the corrupted tombstone's Id, got {:?}",
            broken
        );
    }

    #[test]
    fn test_scrub_checks_live_needle_id() {
        // Mirror of Go's TestScrubVolumeDataChecksLiveNeedleId: a live needle
        // whose stored id is damaged still reads clean — the data CRC does not
        // cover the header — so the scrub must catch it via the index key.
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut v = make_test_volume(dir);

        write_test_needle(&mut v, 1, b"needle data");
        v.sync_to_disk().unwrap();

        let mut idx_file = File::open(v.file_name(".idx")).unwrap();
        let mut live_offset = Offset::default();
        idx::walk_index_file(&mut idx_file, 0, |key, offset, size| {
            if key == NeedleId(1) && !offset.is_zero() && !size.is_deleted() {
                live_offset = offset;
            }
            Ok(())
        })
        .unwrap();

        let (_count, broken) = v.scrub().unwrap();
        assert!(
            broken.is_empty(),
            "healthy needle must pass, got {:?}",
            broken
        );

        let mut id_bytes = [0u8; NEEDLE_ID_SIZE];
        NeedleId(99).to_bytes(&mut id_bytes);
        let mut dat = OpenOptions::new()
            .write(true)
            .open(v.file_name(".dat"))
            .unwrap();
        dat.seek(SeekFrom::Start(
            live_offset.to_actual_offset() as u64 + COOKIE_SIZE as u64,
        ))
        .unwrap();
        dat.write_all(&id_bytes).unwrap();
        dat.sync_all().unwrap();

        let (_count, broken) = v.scrub().unwrap();
        assert!(
            broken
                .iter()
                .any(|e| e.contains("does not match needle's Id")),
            "scrub should report the corrupted live needle's Id, got {:?}",
            broken
        );
    }

    #[test]
    fn test_scrub_reports_truncated_local_deletion_tombstone() {
        // Mirror of Go's TestScrubVolumeDataReportsTruncatedLocalDeletionTombstone.
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut v = make_test_volume(dir);

        write_test_needle(&mut v, 1, b"needle data");
        v.delete_needle(
            &mut Needle {
                id: NeedleId(1),
                cookie: Cookie(0x12345678),
                ..Needle::default()
            },
            false,
        )
        .unwrap();
        v.sync_to_disk().unwrap();

        let tombstone_offset = local_tombstone_offset(&v, 1);
        let dat = OpenOptions::new()
            .write(true)
            .open(v.file_name(".dat"))
            .unwrap();
        dat.set_len(tombstone_offset.to_actual_offset() as u64 + NEEDLE_HEADER_SIZE as u64)
            .unwrap();
        dat.sync_all().unwrap();

        let (_count, broken) = v.scrub().unwrap();
        assert!(
            broken
                .iter()
                .any(|e| e.contains("failed to read needle 1 on volume 1")),
            "scrub should report the truncated tombstone read, got {:?}",
            broken
        );
    }

    #[test]
    fn test_scrub_index_flags_zero_size_idx_with_data() {
        // A populated .dat with an empty .idx is corruption — the pre-allocated
        // exception only covers a superblock-only .dat.
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        let data = b"needle data".to_vec();
        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(1),
            data: data.clone(),
            data_size: data.len() as u32,
            ..Needle::default()
        };
        v.write_needle(&mut n, true, false).unwrap();
        v.sync_to_disk().unwrap();
        assert!(v.dat_file_size().unwrap() > SUPER_BLOCK_SIZE as u64);

        // Truncate the .idx to zero while the .dat keeps its needle.
        std::fs::File::create(v.file_name(".idx")).unwrap();

        let (count, broken) = v.scrub_index().unwrap();
        assert_eq!(count, 0);
        assert!(
            broken.iter().any(|e| e.contains("zero-size IDX file")),
            "expected zero-size IDX error, got {:?}",
            broken
        );
    }

    #[test]
    fn test_scrub_healthy_volume() {
        // Mirror of Go's TestScrubVolumeData "healthy volume" case: a volume
        // with live needles scrubs clean and the .dat size accounting matches.
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        for i in 1..=5 {
            let data = format!("needle data {}", i);
            let mut n = Needle {
                id: NeedleId(i),
                cookie: Cookie(i as u32),
                data: data.as_bytes().to_vec(),
                data_size: data.len() as u32,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();
        }
        v.sync_to_disk().unwrap();

        let (files_checked, broken) = v.scrub().unwrap();
        assert_eq!(files_checked, 5);
        assert!(
            broken.is_empty(),
            "healthy volume should scrub clean, got {:?}",
            broken
        );
    }

    #[test]
    fn test_volume_multiple_needles() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        for i in 1..=10 {
            let data = format!("needle data {}", i);
            let mut n = Needle {
                id: NeedleId(i),
                cookie: Cookie(i as u32),
                data: data.as_bytes().to_vec(),
                data_size: data.len() as u32,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();
        }

        assert_eq!(v.file_count(), 10);
        assert_eq!(v.max_file_key(), NeedleId(10));

        // Read back needle 5
        let mut n = Needle {
            id: NeedleId(5),
            ..Needle::default()
        };
        v.read_needle(&mut n).unwrap();
        assert_eq!(n.data, b"needle data 5");
    }

    #[test]
    fn test_volume_reload_from_disk() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();

        // Write some needles
        {
            let v = make_test_volume(dir);
            for i in 1..=3 {
                let data = format!("data {}", i);
                let mut n = Needle {
                    id: NeedleId(i),
                    cookie: Cookie(i as u32),
                    data: data.as_bytes().to_vec(),
                    data_size: data.len() as u32,
                    ..Needle::default()
                };
                v.write_needle(&mut n, true, false).unwrap();
            }
            v.sync_to_disk().unwrap();
        }

        // Reload and verify
        let v = Volume::new(
            dir,
            dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        )
        .unwrap();
        assert_eq!(v.file_count(), 3);

        let mut n = Needle {
            id: NeedleId(2),
            ..Needle::default()
        };
        v.read_needle(&mut n).unwrap();
        assert_eq!(std::str::from_utf8(&n.data).unwrap(), "data 2");
    }

    #[test]
    fn test_redb_volume_close_then_reload_keeps_counters_exact() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let open = || {
            Volume::new(
                dir,
                dir,
                VolumeId(1),
                NeedleMapKind::Redb,
                &VolumeSpec::default(),
            )
            .unwrap()
        };

        {
            let v = open();
            for i in 1..=3 {
                let data = format!("data {}", i);
                let mut n = Needle {
                    id: NeedleId(i),
                    cookie: Cookie(i as u32),
                    data: data.as_bytes().to_vec(),
                    data_size: data.len() as u32,
                    ..Needle::default()
                };
                v.write_needle(&mut n, true, false).unwrap();
            }
            // Volume::close is the shutdown path (store -> disk location ->
            // volume). It must checkpoint the redb index, or the reload
            // replays rows the table already holds and inflates the counters.
            v.close();
        }

        let v = open();
        assert_eq!(v.file_count(), 3);
        assert_eq!(v.deleted_count(), 0);
        let mut n = Needle {
            id: NeedleId(2),
            ..Needle::default()
        };
        v.read_needle(&mut n).unwrap();
        assert_eq!(std::str::from_utf8(&n.data).unwrap(), "data 2");
    }

    #[test]
    fn test_redb_volume_checkpoint_flushes_dat_before_index() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut v = Volume::new(
            dir,
            dir,
            VolumeId(1),
            NeedleMapKind::Redb,
            &VolumeSpec::default(),
        )
        .unwrap();
        let write = |v: &mut Volume, i: u64| {
            let mut n = Needle {
                id: NeedleId(i),
                cookie: Cookie(1),
                data: b"x".to_vec(),
                data_size: 1,
                ..Needle::default()
            };
            // fsync=false: the .dat append is not flushed by the write itself.
            v.write_needle(&mut n, true, false).unwrap();
        };
        for i in 1..1000 {
            write(&mut v, i);
        }
        // No checkpoint due yet, so META still holds the load-time .idx
        // size. Read live: copying the open .rdb fails on Windows, where
        // redb's file lock is mandatory (see live_meta_idx_size).
        assert_eq!(v.live_meta_idx_size_for_test(), Some(0));

        // The 1000th write makes an index checkpoint due. A checkpoint makes
        // the index durable, so the volume has to flush the .dat first, and
        // when that flush fails nothing may be checkpointed: a durable index
        // row pointing past the end of an unflushed .dat loads read-only.
        v.fail_next_fsync_for_test(true);
        write(&mut v, 1000);
        assert_eq!(
            v.live_meta_idx_size_for_test(),
            Some(0),
            "skipped checkpoint must not record progress"
        );

        v.fail_next_fsync_for_test(false);
        write(&mut v, 1001);
        assert_eq!(
            v.live_meta_idx_size_for_test(),
            Some(1001 * NEEDLE_MAP_ENTRY_SIZE as u64)
        );
    }

    /// A temp dir and a /dev/shm dir on another filesystem, if the host has one.
    #[cfg(unix)]
    fn cross_device_dirs() -> Option<(TempDir, TempDir)> {
        let shm = tempfile::Builder::new()
            .prefix("rename-or-copy-")
            .tempdir_in("/dev/shm")
            .ok()?;
        let dir = TempDir::new().unwrap();
        let probe = dir.path().join("probe");
        fs::write(&probe, b"").unwrap();
        if fs::rename(&probe, shm.path().join("probe")).is_ok() {
            return None;
        }
        Some((dir, shm))
    }

    #[cfg(unix)]
    #[test]
    fn test_rename_or_copy_across_filesystems_failure_drops_dst() {
        let Some((dir, shm)) = cross_device_dirs() else {
            return;
        };
        let src = dir.path().join("a.idx");
        let dst = shm.path().join("a.idx");
        fs::write(&src, b"index-bytes").unwrap();
        fs::write(&dst, b"stale").unwrap();
        fs::create_dir(shm.path().join("a.idx.tmp")).unwrap();

        assert!(rename_or_copy(src.to_str().unwrap(), dst.to_str().unwrap()).is_err());

        assert_eq!(fs::read(&src).unwrap(), b"index-bytes");
        assert!(!dst.exists(), "stale dst survived a failed move");
    }

    #[cfg(unix)]
    #[test]
    fn test_rename_or_copy_across_filesystems_reports_unremovable_dst() {
        use std::os::unix::fs::PermissionsExt;
        if unsafe { libc::geteuid() } == 0 {
            return; // root ignores directory permissions
        }
        let Some((dir, shm)) = cross_device_dirs() else {
            return;
        };
        let src = dir.path().join("a.idx");
        let dst_dir = shm.path().join("ro");
        let dst = dst_dir.join("a.idx");
        fs::write(&src, b"index-bytes").unwrap();
        fs::create_dir(&dst_dir).unwrap();
        fs::write(&dst, b"stale").unwrap();
        fs::set_permissions(&dst_dir, fs::Permissions::from_mode(0o555)).unwrap();

        let err = rename_or_copy(src.to_str().unwrap(), dst.to_str().unwrap()).unwrap_err();
        fs::set_permissions(&dst_dir, fs::Permissions::from_mode(0o755)).unwrap();

        assert!(
            err.to_string()
                .contains(&format!("remove {}", dst.display())),
            "{err}"
        );
        assert_eq!(fs::read(&src).unwrap(), b"index-bytes");
    }

    #[cfg(unix)]
    #[test]
    fn test_rename_or_copy_across_filesystems_replaces_dst() {
        use std::os::unix::fs::MetadataExt;
        let Some((dir, shm)) = cross_device_dirs() else {
            return;
        };
        let src = dir.path().join("a.idx");
        let dst = shm.path().join("a.idx");
        fs::write(&src, b"index-bytes").unwrap();
        fs::write(&dst, b"stale").unwrap();
        let before = fs::metadata(&dst).unwrap().ino();

        rename_or_copy(src.to_str().unwrap(), dst.to_str().unwrap()).unwrap();

        assert!(!src.exists());
        assert_eq!(fs::read(&dst).unwrap(), b"index-bytes");
        assert_ne!(
            fs::metadata(&dst).unwrap().ino(),
            before,
            "dst rewritten in place"
        );
        assert!(!shm.path().join("a.idx.tmp").exists());
    }

    #[test]
    fn test_relocate_index_to_moves_index_and_serves_reads() {
        let root = TempDir::new().unwrap();
        let data_dir = root.path().join("data");
        let idx_dir = root.path().join("idx");
        fs::create_dir_all(&data_dir).unwrap();
        fs::create_dir_all(&idx_dir).unwrap();
        let data = data_dir.to_str().unwrap();
        let idx = idx_dir.to_str().unwrap();

        // Create the volume with its index co-located in the data dir (the state
        // an EC reconstruct leaves), write a needle, and flush.
        let v = Volume::new(
            data,
            data,
            VolumeId(7),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        )
        .unwrap();
        let payload = b"payload-across-relocate".to_vec();
        let mut n = Needle {
            id: NeedleId(42),
            cookie: Cookie(0x55),
            data: payload.clone(),
            data_size: payload.len() as u32,
            ..Needle::default()
        };
        v.write_needle(&mut n, true, false).unwrap();
        v.sync_to_disk().unwrap();

        let data_idx = format!("{data}/7.idx");
        let idx_dir_idx = format!("{idx}/7.idx");
        assert!(
            Path::new(&data_idx).exists(),
            "precondition: index co-located with the data"
        );

        v.relocate_index_to(idx).unwrap();

        assert!(
            Path::new(&idx_dir_idx).exists(),
            "index moved to the idx dir"
        );
        assert!(
            !Path::new(&data_idx).exists(),
            "index gone from the data dir"
        );
        assert_eq!(v.file_count(), 1);

        // The volume reloaded in place, so the needle still reads back.
        let mut got = Needle {
            id: NeedleId(42),
            ..Needle::default()
        };
        v.read_needle(&mut got).unwrap();
        assert_eq!(got.data, payload, "needle content survives the relocate");

        // Relocating again is a no-op: the index is already where asked.
        v.relocate_index_to(idx).unwrap();
        assert!(Path::new(&idx_dir_idx).exists());
    }

    #[test]
    fn test_load_keeps_index_co_located_with_the_data() {
        let root = TempDir::new().unwrap();
        let data_dir = root.path().join("data");
        let idx_dir = root.path().join("idx");
        fs::create_dir_all(&data_dir).unwrap();
        fs::create_dir_all(&idx_dir).unwrap();
        let data = data_dir.to_str().unwrap();
        let idx = idx_dir.to_str().unwrap();

        let v = Volume::new(
            data,
            data,
            VolumeId(7),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        )
        .unwrap();
        let payload = b"payload-beside-the-data".to_vec();
        let mut n = Needle {
            id: NeedleId(42),
            cookie: Cookie(0x55),
            data: payload.clone(),
            data_size: payload.len() as u32,
            ..Needle::default()
        };
        v.write_needle(&mut n, true, false).unwrap();
        v.sync_to_disk().unwrap();
        drop(v);

        // --dir.idx now names an empty directory: the index already beside the
        // data keeps serving, and nothing lands in the new directory.
        let reopened = Volume::new(
            data,
            idx,
            VolumeId(7),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        )
        .unwrap();
        assert!(
            Path::new(&format!("{data}/7.idx")).exists(),
            "index stays with the data"
        );
        assert!(
            !Path::new(&format!("{idx}/7.idx")).exists(),
            "nothing written to the new idx dir"
        );

        let mut got = Needle {
            id: NeedleId(42),
            ..Needle::default()
        };
        reopened.read_needle(&mut got).unwrap();
        assert_eq!(got.data, payload);
    }

    #[test]
    fn test_relocate_index_to_noop_when_already_in_place() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);
        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(1),
            data: b"x".to_vec(),
            data_size: 1,
            ..Needle::default()
        };
        v.write_needle(&mut n, true, false).unwrap();
        v.sync_to_disk().unwrap();

        // Data and index share a directory, so there is nothing to move.
        v.relocate_index_to(dir).unwrap();
        assert!(Path::new(&format!("{dir}/1.idx")).exists());
        let mut got = Needle {
            id: NeedleId(1),
            ..Needle::default()
        };
        v.read_needle(&mut got).unwrap();
        assert_eq!(got.data, b"x");
    }

    #[test]
    fn test_volume_cookie_mismatch() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(0xaa),
            data: b"original".to_vec(),
            data_size: 8,
            ..Needle::default()
        };
        v.write_needle(&mut n, true, false).unwrap();

        // Write with wrong cookie
        let mut n2 = Needle {
            id: NeedleId(1),
            cookie: Cookie(0xbb),
            data: b"overwrite".to_vec(),
            data_size: 9,
            ..Needle::default()
        };
        let err = v.write_needle(&mut n2, true, false).unwrap_err();
        assert!(matches!(err, VolumeError::CookieMismatch(_)));
    }

    /// A damaged index entry resolving to a different needle must miss on
    /// reads and be dropped by the next write for the key, not rejected as a
    /// cookie conflict.
    #[test]
    fn test_stale_index_entry_heals_on_write() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        let mut first = Needle {
            id: NeedleId(2),
            cookie: Cookie(0x2222),
            data: b"second".to_vec(),
            data_size: 6,
            ..Needle::default()
        };
        v.write_needle(&mut first, true, false).unwrap();

        // point key 9 at needle 2's record with a size that does not match
        // the record, as a corrupt index entry would look
        {
            let mut io = v.io.write().unwrap();
            let nm = io.nm.as_mut().unwrap();
            let nv = nm.get(NeedleId(2)).unwrap().unwrap();
            nm.put(NeedleId(9), nv.offset, Size(nv.size.0 + 1)).unwrap();
        }

        let mut probe = Needle {
            id: NeedleId(9),
            ..Needle::default()
        };
        assert!(v.read_needle(&mut probe).is_err());

        let mut n = Needle {
            id: NeedleId(9),
            cookie: Cookie(0xabcd),
            data: b"ninth".to_vec(),
            data_size: 5,
            ..Needle::default()
        };
        v.write_needle(&mut n, true, false).unwrap();

        let mut back = Needle {
            id: NeedleId(9),
            ..Needle::default()
        };
        v.read_needle(&mut back).unwrap();
        assert_eq!(back.data, b"ninth");
        assert_eq!(back.cookie, Cookie(0xabcd));
    }

    /// A stale index entry is only replaced once the new record commits: a
    /// durable write rolled back by a failed fsync leaves the index exactly
    /// as it found it.
    #[test]
    fn test_stale_index_entry_survives_failed_write() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        let mut existing = Needle {
            id: NeedleId(2),
            cookie: Cookie(0x2222),
            data: b"second".to_vec(),
            data_size: 6,
            ..Needle::default()
        };
        v.write_needle(&mut existing, true, false).unwrap();

        let stale_nv = {
            let mut io = v.io.write().unwrap();
            let nm = io.nm.as_mut().unwrap();
            let nv = nm.get(NeedleId(2)).unwrap().unwrap();
            nm.put(NeedleId(9), nv.offset, Size(nv.size.0 + 1)).unwrap();
            nm.get(NeedleId(9)).unwrap().unwrap()
        };

        v.fail_next_fsync_for_test(true);
        let mut replacement = Needle {
            id: NeedleId(9),
            cookie: Cookie(0xabcd),
            data: b"ninth".to_vec(),
            data_size: 5,
            ..Needle::default()
        };
        assert!(v.write_needle(&mut replacement, true, true).is_err());
        v.fail_next_fsync_for_test(false);

        let now = {
            let io = v.io.read().unwrap();
            io.nm
                .as_ref()
                .unwrap()
                .get(NeedleId(9))
                .unwrap()
                .expect("a failed write must not drop the index entry it meant to replace")
        };
        assert_eq!(now.offset, stale_nv.offset);
        assert_eq!(now.size, stale_nv.size);
    }

    // Past the largest record the i32 record size wraps negative, so the needle
    // would be acked and then read as deleted.
    #[test]
    fn test_write_needle_refuses_a_record_its_size_cannot_hold() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);
        let dat_size_before = v.dat_file_size().unwrap();

        let mut fixed = NEEDLE_HEADER_SIZE + NEEDLE_CHECKSUM_SIZE;
        if v.version() == VERSION_3 {
            fixed += TIMESTAMP_SIZE;
        }
        let largest_record =
            i32::MAX as usize - fixed - (4 + 1 + needle::LAST_MODIFIED_BYTES_LENGTH);
        for data_size in [largest_record + 1, i32::MAX as usize] {
            let mut n = Needle {
                id: NeedleId(1),
                cookie: Cookie(0x12345678),
                data: vec![0u8; data_size],
                data_size: data_size as u32,
                ..Needle::default()
            };
            n.set_has_last_modified_date();
            let err = v.write_needle(&mut n, true, false).unwrap_err();
            assert!(matches!(err, VolumeError::Io(_)), "got {err:?}");
            assert_eq!(v.dat_file_size().unwrap(), dat_size_before);
        }
        assert_eq!(v.file_count(), 0);
    }

    // A size disagreeing with the blob's own header indexes the needle at the wrong
    // length and, on v3, stamps the append timestamp into the middle of the needle.
    #[test]
    fn test_write_needle_blob_rejects_size_mismatch() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(0x12345678),
            data: b"the merged payload".to_vec(),
            data_size: 18,
            ..Needle::default()
        };
        n.checksum = CRC::new(&n.data);
        let (offset, _, _) = v.write_needle(&mut n, true, false).unwrap();
        let blob = v.read_needle_blob(offset as i64, n.size).unwrap();

        let dat_size_before = v.dat_file_size().unwrap();

        // Size(n.data_size) is what append reports, and what a caller following the
        // payload-size convention would send.
        let err = v
            .write_needle_blob_and_index(NeedleId(2), &blob, Size(n.data_size as i32))
            .unwrap_err();
        assert!(matches!(err, VolumeError::Io(_)), "got {err:?}");
        assert_eq!(v.dat_file_size().unwrap(), dat_size_before);

        // needle 1's blob is not stored under key 2
        let err = v
            .write_needle_blob_and_index(NeedleId(2), &blob, n.size)
            .unwrap_err();
        assert!(matches!(err, VolumeError::Io(_)), "got {err:?}");
        assert_eq!(v.dat_file_size().unwrap(), dat_size_before);

        let mut blob = blob;
        NeedleId(2).to_bytes(&mut blob[COOKIE_SIZE..COOKIE_SIZE + NEEDLE_ID_SIZE]);
        v.write_needle_blob_and_index(NeedleId(2), &blob, n.size)
            .unwrap();
    }

    #[test]
    fn test_write_needle_blob_appends_ttl_change() {
        use crate::storage::needle::ttl::TTL;
        let src_dir = TempDir::new().unwrap();
        let dst_dir = TempDir::new().unwrap();
        let src = make_test_volume(src_dir.path().to_str().unwrap());
        let dst = make_test_volume(dst_dir.path().to_str().unwrap());

        let data = b"payload".to_vec();
        for ttl in ["1m", "1h"] {
            let mut n = Needle {
                id: NeedleId(1),
                cookie: Cookie(0x1234),
                data_size: data.len() as u32,
                checksum: CRC::new(&data),
                data: data.clone(),
                ttl: Some(TTL::read(ttl).unwrap()),
                last_modified: SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_secs(),
                ..Needle::default()
            };
            n.set_has_ttl();
            n.set_has_last_modified_date();
            let (offset, _, _) = src.write_needle(&mut n, true, false).unwrap();
            let blob = src.read_needle_blob(offset as i64, n.size).unwrap();
            dst.write_needle_blob_and_index(NeedleId(1), &blob, n.size)
                .unwrap();
        }

        let mut got = Needle {
            id: NeedleId(1),
            ..Needle::default()
        };
        dst.read_needle(&mut got).unwrap();
        assert_eq!(got.ttl, Some(TTL::read("1h").unwrap()));
    }

    #[test]
    fn test_write_needle_blob_failed_append_truncates() {
        let src_dir = TempDir::new().unwrap();
        let dst_dir = TempDir::new().unwrap();
        let src = make_test_volume(src_dir.path().to_str().unwrap());
        let dst = make_test_volume(dst_dir.path().to_str().unwrap());

        let data = b"payload".to_vec();
        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(0x1234),
            data_size: data.len() as u32,
            checksum: CRC::new(&data),
            data: data.clone(),
            ..Needle::default()
        };
        let (offset, _, _) = src.write_needle(&mut n, true, false).unwrap();
        let blob = src.read_needle_blob(offset as i64, n.size).unwrap();

        let before = dst.dat_file_size().unwrap();
        dst.fail_append_for_test(&[NeedleId(1)]);
        assert!(
            dst.write_needle_blob_and_index(NeedleId(1), &blob, n.size)
                .is_err()
        );
        assert_eq!(dst.dat_file_size().unwrap(), before);
        assert_eq!(dst.get_io_error_state().1, 1);

        dst.fail_append_for_test(&[]);
        dst.write_needle_blob_and_index(NeedleId(1), &blob, n.size)
            .unwrap();
        assert_eq!(dst.get_io_error_state().1, 0);
        let mut got = Needle {
            id: NeedleId(1),
            ..Needle::default()
        };
        dst.read_needle(&mut got).unwrap();
        assert_eq!(got.data, data);
    }

    // A blob shorter or longer than its record size leaves .dat off the record
    // grid: later writes index at truncated offsets, or a scan reads the leftover
    // bytes as the next record.
    #[test]
    fn test_write_needle_blob_rejects_length_mismatch() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(0x12345678),
            data: b"the merged payload".to_vec(),
            data_size: 18,
            ..Needle::default()
        };
        n.checksum = CRC::new(&n.data);
        let (offset, _, _) = v.write_needle(&mut n, true, false).unwrap();
        let mut blob = v.read_needle_blob(offset as i64, n.size).unwrap();
        NeedleId(2).to_bytes(&mut blob[COOKIE_SIZE..COOKIE_SIZE + NEEDLE_ID_SIZE]);

        let dat_size_before = v.dat_file_size().unwrap();

        let mut too_long = blob.clone();
        too_long.push(0);
        let too_short = blob[..blob.len() - 1].to_vec();
        let mut eight_long = blob.clone();
        eight_long.extend_from_slice(&[0u8; 8]);
        for mutated in [&too_long, &too_short, &eight_long] {
            let err = v
                .write_needle_blob_and_index(NeedleId(2), mutated, n.size)
                .unwrap_err();
            assert!(matches!(err, VolumeError::Io(_)), "got {err:?}");
            assert_eq!(v.dat_file_size().unwrap(), dat_size_before);
        }

        // Later ordinary writes still read back correctly.
        let mut next = Needle {
            id: NeedleId(3),
            cookie: Cookie(2),
            data: b"next".to_vec(),
            data_size: 4,
            ..Needle::default()
        };
        next.checksum = CRC::new(&next.data);
        v.write_needle(&mut next, true, false).unwrap();
        let mut got = Needle {
            id: NeedleId(3),
            ..Needle::default()
        };
        v.read_needle(&mut got).unwrap();
        assert_eq!(got.data, b"next");
    }

    #[test]
    fn test_read_blob_negative_does_not_panic() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);
        let res = v.read_needle_blob(0, Size(-100));
        assert!(res.is_err(), "negative size must return Err, not panic");
        match res.unwrap_err() {
            VolumeError::Io(e) => assert_eq!(e.kind(), std::io::ErrorKind::InvalidData),
            e => panic!("expected Io InvalidData, got {e:?}"),
        }
    }

    #[test]
    fn test_read_blob_zero_size_not_rejected_by_validation() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);
        // Size(0) must not be rejected by the negativity guard: the read may
        // Ok or fail on empty-volume IO, but never with our validation message.
        match v.read_needle_blob(0, Size(0)) {
            Ok(_) => {}
            Err(VolumeError::Io(e)) => {
                assert!(
                    !e.to_string().contains("invalid needle size"),
                    "Size(0) must pass validation, got {e}"
                );
            }
            Err(e) => panic!("unexpected error kind for Size(0): {e:?}"),
        }
    }

    #[test]
    fn test_volume_destroy() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let dat_path;
        let idx_path;

        {
            let v = make_test_volume(dir);
            dat_path = v.file_name(".dat");
            idx_path = v.file_name(".idx");
            assert!(Path::new(&dat_path).exists());
            v.destroy(false, false, false).unwrap();
        }

        assert!(!Path::new(&dat_path).exists());
        assert!(!Path::new(&idx_path).exists());
    }

    #[test]
    fn test_get_append_at_ns() {
        let t1 = get_append_at_ns(0);
        assert!(t1 > 0);
        let t2 = get_append_at_ns(t1);
        assert!(t2 > t1);
        // If we pass a future timestamp, should return last+1
        let future = u64::MAX - 1;
        let t3 = get_append_at_ns(future);
        assert_eq!(t3, future + 1);
    }

    #[test]
    fn test_volume_compact() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        // Write 3 needles
        for i in 1..=3u64 {
            let mut n = Needle {
                id: NeedleId(i),
                cookie: Cookie(i as u32),
                data: format!("data-{}", i).into_bytes(),
                data_size: format!("data-{}", i).len() as u32,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();
        }
        assert_eq!(v.file_count(), 3);

        // Delete needle 2
        let mut del = Needle {
            id: NeedleId(2),
            cookie: Cookie(2),
            ..Needle::default()
        };
        v.delete_needle(&mut del, false).unwrap();
        // Additive-only: file_count stays at 3 after delete
        assert_eq!(v.file_count(), 3);
        assert_eq!(v.deleted_count(), 1);

        let dat_size_before = v.dat_file_size().unwrap();

        // Compact
        v.compact_by_index(0, 0, |_| true).unwrap();

        // Verify compact files exist
        assert!(Path::new(&v.file_name(".cpd")).exists());
        assert!(Path::new(&v.file_name(".cpx")).exists());

        // Commit: swap files and reload
        v.commit_compact().unwrap();

        // After compaction: 2 live needles, 0 deleted
        assert_eq!(v.file_count(), 2);
        assert_eq!(v.deleted_count(), 0);

        // Dat should be smaller (deleted needle removed)
        let dat_size_after = v.dat_file_size().unwrap();
        assert!(
            dat_size_after < dat_size_before,
            "dat should shrink after compact"
        );

        // Read back live needles
        let mut n1 = Needle {
            id: NeedleId(1),
            ..Needle::default()
        };
        v.read_needle(&mut n1).unwrap();
        assert_eq!(n1.data, b"data-1");

        let mut n3 = Needle {
            id: NeedleId(3),
            ..Needle::default()
        };
        v.read_needle(&mut n3).unwrap();
        assert_eq!(n3.data, b"data-3");

        // Needle 2 should not exist
        let mut n2 = Needle {
            id: NeedleId(2),
            ..Needle::default()
        };
        assert!(v.read_needle(&mut n2).is_err());

        // Compact files should not exist after commit
        assert!(!Path::new(&v.file_name(".cpd")).exists());
        assert!(!Path::new(&v.file_name(".cpx")).exists());

        // Cleanup should be a no-op
        v.cleanup_compact().unwrap();
    }

    fn unix_now() -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64
    }

    #[test]
    fn test_read_stats_start_at_the_first_load() {
        let tmp = TempDir::new().unwrap();
        let before = unix_now();
        let v = make_test_volume(tmp.path().to_str().unwrap());
        let after = unix_now();

        let (last, since) = v.read_stats();
        assert_eq!(last, 0, "last read of a volume nobody read");
        assert!(
            since >= before && since <= after,
            "reads counted since {since}, want the load time in [{before}, {after}]"
        );

        v.note_client_read();
        let (last, _) = v.read_stats();
        let now = unix_now();
        assert!(
            last >= since && last <= now,
            "last read after a read = {last}, want in [{since}, {now}]"
        );
    }

    #[test]
    fn test_note_client_read_never_moves_back() {
        let tmp = TempDir::new().unwrap();
        let v = make_test_volume(tmp.path().to_str().unwrap());
        let later = unix_now() + 3600;
        v.last_read_at_second.store(later, Ordering::Relaxed);

        v.note_client_read();

        assert_eq!(v.read_stats().0, later);
    }

    #[test]
    fn test_commit_compact_keeps_read_stats() {
        let tmp = TempDir::new().unwrap();
        let v = make_test_volume(tmp.path().to_str().unwrap());
        write_ids(&v, &[1, 2, 3]);
        let mut del = Needle {
            id: NeedleId(2),
            cookie: Cookie(2),
            ..Needle::default()
        };
        v.delete_needle(&mut del, false).unwrap();
        // As if the volume had been open, and read, for a while.
        let (opened_at, read_at) = (1000, 2000);
        v.reads_counted_since.store(opened_at, Ordering::Relaxed);
        v.last_read_at_second.store(read_at, Ordering::Relaxed);

        v.compact_by_index(0, 0, |_| true).unwrap();
        v.commit_compact().unwrap();

        assert_eq!(
            v.read_stats(),
            (read_at, opened_at),
            "read stats after the compaction reload"
        );
    }

    fn write_ids(v: &Volume, ids: &[u64]) {
        for &id in ids {
            let mut n = Needle {
                id: NeedleId(id),
                cookie: Cookie(id as u32),
                data: format!("data-{}", id).into_bytes(),
                data_size: format!("data-{}", id).len() as u32,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();
        }
    }

    fn delete_ids(v: &Volume, ids: &[u64]) {
        for &id in ids {
            let mut n = Needle {
                id: NeedleId(id),
                cookie: Cookie(id as u32),
                ..Needle::default()
            };
            v.delete_needle(&mut n, false).unwrap();
        }
    }

    fn vacuum(v: &Volume) {
        v.compact_by_index(0, 0, |_| true).unwrap();
        v.commit_compact().unwrap();
    }

    fn vacuum_record_on_disk(v: &Volume) -> (u64, u32) {
        let vif: VifVolumeInfo =
            serde_json::from_str(&fs::read_to_string(v.vif_path()).unwrap()).unwrap();
        (vif.vacuumed_max_file_key, vif.vacuumed_compaction_revision)
    }

    fn assert_vacuum_record(v: &Volume, want: (u64, u32), when: &str) {
        let vi = v.volume_info();
        assert_eq!(
            (vi.vacuumed_max_file_key, vi.vacuumed_compaction_revision),
            want,
            "{}: in memory",
            when
        );
        assert_eq!(vacuum_record_on_disk(v), want, "{}: in the .vif", when);
    }

    #[test]
    fn test_vacuum_records_largest_needle_id_it_could_have_erased() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);
        assert_eq!(v.volume_info().vacuumed_max_file_key, 0);

        write_ids(&v, &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
        delete_ids(&v, &[8, 9, 10]);
        vacuum(&v);
        for id in 8..=10u64 {
            let mut n = Needle {
                id: NeedleId(id),
                ..Needle::default()
            };
            assert!(v.read_needle(&mut n).is_err(), "id {} survived", id);
        }
        assert_vacuum_record(&v, (10, 1), "after the first vacuum");

        write_ids(&v, &[11, 12]);
        delete_ids(&v, &[12]);
        vacuum(&v);
        assert_vacuum_record(&v, (12, 2), "after the second vacuum");

        delete_ids(&v, &[11]);
        vacuum(&v);
        assert_vacuum_record(&v, (12, 3), "after a vacuum of smaller ids");

        v.close();
        drop(v);
        let v = make_test_volume(dir);
        assert_vacuum_record(&v, (12, 3), "after a reload");
    }

    #[test]
    fn test_vacuum_after_unrecorded_vacuum_records_nothing() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);
        write_ids(&v, &[1, 2, 3, 4, 5, 6, 7, 8, 9]);
        delete_ids(&v, &[9]);
        vacuum(&v);
        assert_vacuum_record(&v, (9, 1), "after the first vacuum");

        // as a vacuum that kept no record leaves it: the revision moved on
        v.volume_info.write().unwrap().vacuumed_compaction_revision = 0;
        v.save_vif().unwrap();

        delete_ids(&v, &[8]);
        vacuum(&v);
        assert_eq!(v.super_block().compaction_revision, 2);
        assert_vacuum_record(&v, (9, 0), "after a vacuum past an unrecorded one");
    }

    #[test]
    fn test_vif_saves_replace_the_file_instead_of_rewriting_it() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);
        v.save_vif().unwrap();
        let vif = v.vif_path();
        let before = format!("{}.before", vif);

        let check = |key: u64, save: &dyn Fn(&Volume) -> Result<(), VolumeError>| {
            let _ = std::fs::remove_file(&before);
            std::fs::hard_link(&vif, &before).unwrap();
            let old = std::fs::read(&before).unwrap();
            v.volume_info.write().unwrap().vacuumed_max_file_key = key;
            save(&v).unwrap();

            assert_eq!(std::fs::read(&before).unwrap(), old, "key {}", key);
            let saved = std::fs::read_to_string(&vif).unwrap();
            let want = format!("\"vacuumedMaxFileKey\": \"{}\"", key);
            assert!(saved.contains(&want), "{}", saved);
        };
        check(7, &|v| v.save_vif());
        check(8, &|v| v.save_volume_info());
        let leftovers: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.contains(".vif.tmp"))
            .collect();
        assert!(leftovers.is_empty(), "{:?}", leftovers);
    }

    #[cfg(not(windows))]
    #[test]
    fn test_fsync_dir_fails_when_directory_cannot_be_opened() {
        let tmp = TempDir::new().unwrap();
        let file = tmp.path().join("1.vif");
        assert!(fsync_dir(file.to_str().unwrap()).is_ok());
        let missing = tmp.path().join("gone").join("1.vif");
        assert!(fsync_dir(missing.to_str().unwrap()).is_err());
    }

    /// Go versions before 4.57 refuse a .vif with a field that they do not know,
    /// so it names only the fields that are set.
    #[test]
    fn test_vif_names_only_the_fields_that_are_set() {
        let vif = VifVolumeInfo {
            version: 3,
            read_only: true,
            ec_shard_config: Some(VifEcShardConfig {
                data_shards: 10,
                parity_shards: 4,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(
            serde_json::to_value(&vif).unwrap(),
            serde_json::json!({
                "version": 3,
                "readOnly": true,
                "ecShardConfig": {"dataShards": 10, "parityShards": 4},
            })
        );
    }

    #[test]
    fn test_vif_vacuum_record_round_trips_go_json() {
        let go = r#"{"files":[],"version":3,"replication":"000","bytesOffset":4,"datFileSize":"0","expireAtSec":"0","readOnly":false,"readOnlyCanDelete":false,"vacuumedMaxFileKey":"12","vacuumedCompactionRevision":3}"#;
        let pb = serde_json::from_str::<VifVolumeInfo>(go).unwrap().to_pb();
        assert_eq!(pb.vacuumed_max_file_key, 12);
        assert_eq!(pb.vacuumed_compaction_revision, 3);
        let back = serde_json::to_string(&VifVolumeInfo::from_pb(&pb)).unwrap();
        assert!(back.contains(r#""vacuumedMaxFileKey":"12""#), "{}", back);
        assert!(
            back.contains(r#""vacuumedCompactionRevision":3"#),
            "{}",
            back
        );
    }

    /// Guards the copy-phase integrity check against regressing into
    /// double-subtracting skipped bytes: expected_live_bytes already excludes
    /// needles dropped as unreadable (they continue before the tally), so the
    /// check must compare it directly against the compacted .dat size.
    #[test]
    fn test_exceeds_expected_compacted_size() {
        assert!(!exceeds_expected_compacted_size(100, 100));
        assert!(!exceeds_expected_compacted_size(100, 150));
        assert!(exceeds_expected_compacted_size(100, 90));
    }

    /// A write that lands on the live volume mid-copy must not trip the
    /// post-copy integrity check. The Rust port snapshots the index entries
    /// before the copy loop (equivalent to Go's frozen oldNm), so a concurrent
    /// write is invisible to the tally and the check stays quiet. The write
    /// is then replayed by makeup_diff during commit_compact.
    #[test]
    fn test_compact_by_index_tolerates_concurrent_write() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        for i in 1..=8u64 {
            let mut n = Needle {
                id: NeedleId(i),
                cookie: Cookie(i as u32),
                data: format!("data-{}", i).into_bytes(),
                data_size: format!("data-{}", i).len() as u32,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();
        }

        v.compact_by_index(0, 0, |_| true).unwrap();
        assert!(Path::new(&v.file_name(".cpd")).exists());

        // A write arriving after the snapshot but before commit must survive
        // via makeup_diff, exactly like a concurrent write in the Go server.
        let mut late = Needle {
            id: NeedleId(99),
            cookie: Cookie(99),
            data: b"late-write".to_vec(),
            data_size: 10,
            ..Needle::default()
        };
        v.write_needle(&mut late, true, false).unwrap();

        v.commit_compact().unwrap();

        let mut got = Needle {
            id: NeedleId(99),
            cookie: Cookie(99),
            ..Needle::default()
        };
        v.read_needle(&mut got).unwrap();
        assert_eq!(got.data, b"late-write");
    }

    #[test]
    fn test_compact_by_index_keeps_unexpired_needle_ttl_on_plain_volume() {
        use crate::storage::needle::ttl::TTL;
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        for i in 1..=8u64 {
            let mut n = Needle {
                id: NeedleId(i),
                cookie: Cookie(i as u32),
                data: format!("data-{}", i).into_bytes(),
                data_size: format!("data-{}", i).len() as u32,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();
        }
        let mut n = Needle {
            id: NeedleId(100),
            cookie: Cookie(100),
            data: b"own-ttl".to_vec(),
            data_size: 7,
            ttl: Some(TTL::read("7d").unwrap()),
            last_modified: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs(),
            ..Needle::default()
        };
        n.set_has_ttl();
        n.set_has_last_modified_date();
        v.write_needle(&mut n, true, false).unwrap();

        v.compact_by_index(0, 0, |_| true).unwrap();
        v.commit_compact().unwrap();

        let mut got = Needle {
            id: NeedleId(100),
            cookie: Cookie(100),
            ..Needle::default()
        };
        v.read_needle(&mut got).unwrap();
        assert_eq!(got.data, b"own-ttl");
    }

    #[test]
    fn test_vacuum_ttl_expired() {
        use crate::storage::needle::ttl::TTL;
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let ttl_7d = TTL::read("7d").unwrap();
        let ttl_1h = TTL::read("1h").unwrap();
        let ttl_needle = |ttl: TTL, age_secs: u64| {
            let mut n = Needle {
                ttl: Some(ttl),
                last_modified: now.as_secs() - age_secs,
                append_at_ns: (now.as_nanos() as u64) - age_secs * 1_000_000_000,
                ..Needle::default()
            };
            n.set_has_ttl();
            n.set_has_last_modified_date();
            n
        };
        assert!(!vacuum_ttl_expired(&Needle::default(), &ttl_1h));
        assert!(!vacuum_ttl_expired(&ttl_needle(ttl_7d, 3600), &TTL::EMPTY));
        assert!(vacuum_ttl_expired(&ttl_needle(ttl_1h, 7200), &TTL::EMPTY));
        assert!(!vacuum_ttl_expired(
            &ttl_needle(TTL::EMPTY, 172800),
            &TTL::EMPTY
        ));
        assert!(!vacuum_ttl_expired(&ttl_needle(ttl_1h, 1800), &ttl_1h));
        assert!(vacuum_ttl_expired(&ttl_needle(ttl_7d, 7200), &ttl_1h));
        let without_append_time = |mut n: Needle| {
            n.append_at_ns = 0;
            n
        };
        assert!(!vacuum_ttl_expired(
            &without_append_time(ttl_needle(ttl_7d, 3600)),
            &TTL::EMPTY
        ));
        assert!(vacuum_ttl_expired(
            &without_append_time(ttl_needle(ttl_1h, 7200)),
            &TTL::EMPTY
        ));
        let mut far_future = without_append_time(ttl_needle(ttl_1h, 0));
        far_future.last_modified = (1 << 40) - 1;
        assert!(!vacuum_ttl_expired(&far_future, &TTL::EMPTY));
        let mut old_modified_time = ttl_needle(ttl_1h, 1800);
        old_modified_time.last_modified -= 7200;
        assert!(!vacuum_ttl_expired(&old_modified_time, &ttl_1h));
    }

    #[test]
    #[cfg(not(feature = "5bytes"))]
    fn test_read_needle_header_reports_the_wrapped_read_error() {
        let tmp = TempDir::new().unwrap();
        let mut v = make_test_volume(tmp.path().to_str().unwrap());
        write_test_needle(&mut v, 1, b"small");
        write_test_needle(&mut v, 2, &[b'l'; 64]);
        {
            let mut io = v.io.write().unwrap();
            let nm = io.nm.as_mut().unwrap();
            let small = nm.get(NeedleId(1)).unwrap().unwrap();
            let large = nm.get(NeedleId(2)).unwrap().unwrap();
            nm.put(NeedleId(1), large.offset, small.size).unwrap();
        }
        let eio = media_error_for_test();
        v.io_errors.check_read_write_error(Some(&eio));

        let read = v.read_needle_header(NeedleId(1), false);
        assert!(matches!(read, Err(VolumeError::Io(_))), "{read:?}");
        assert_eq!(
            v.get_io_error_state().1,
            0,
            "the failed read reaches the I/O error tracker"
        );
    }

    #[test]
    fn test_an_index_that_cannot_be_read_reaches_the_io_error_tracker() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        {
            let mut v = make_test_volume(dir);
            write_test_needle(&mut v, 1, b"stored");
            v.set_read_only_persist(true, true).unwrap();
            v.sync_to_disk().unwrap();
        }
        let v = Volume::new(
            dir,
            dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        )
        .unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .open(v.file_name(".sdx"))
            .unwrap()
            .set_len(0)
            .unwrap();

        let stored = || Needle {
            id: NeedleId(1),
            ..Needle::default()
        };
        let lookups: [(&str, &dyn Fn() -> Option<VolumeError>); 5] = [
            ("read", &|| v.read_needle(&mut stored()).err()),
            ("plan", &|| v.needle_read_plan(NeedleId(1), false).err()),
            ("header", &|| v.read_needle_header(NeedleId(1), false).err()),
            ("lookup", &|| v.lookup_needle(NeedleId(1)).err()),
            ("delete", &|| v.delete_needle(&mut stored(), false).err()),
        ];
        for (name, lookup) in lookups {
            // An error that is not the disk's ends the streak of those that are.
            v.io_errors
                .check_read_write_error(Some(&media_error_for_test()));
            let err = lookup();
            assert!(matches!(err, Some(VolumeError::Io(_))), "{name}: {err:?}");
            assert_eq!(v.get_io_error_state().1, 0, "{name}");
        }

        match &v.io.read().unwrap().nm {
            Some(NeedleMap::SortedFile(nm)) => nm.fail_sdx_open.store(true, Ordering::Relaxed),
            _ => panic!("not a sorted index"),
        }
        for (failed, (name, lookup)) in (1..).zip(lookups) {
            let err = lookup();
            assert!(matches!(err, Some(VolumeError::Io(_))), "{name}: {err:?}");
            assert_eq!(v.get_io_error_state().1, failed, "{name}");
        }
    }

    #[test]
    fn test_a_redb_error_without_an_os_code_keeps_the_io_error_count() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut v = Volume::new(
            dir,
            dir,
            VolumeId(1),
            NeedleMapKind::Redb,
            &VolumeSpec::default(),
        )
        .unwrap();
        write_test_needle(&mut v, 1, b"stored");
        match &mut v.io.write().unwrap().nm {
            Some(NeedleMap::Redb(nm)) => nm.close_db_for_test(),
            _ => panic!("not a redb index"),
        }

        v.io_errors
            .check_read_write_error(Some(&media_error_for_test()));
        let err = v.lookup_needle(NeedleId(1)).err();
        assert!(matches!(err, Some(VolumeError::Io(_))), "{err:?}");
        assert_eq!(v.get_io_error_state().1, 1);
    }

    /// An empty file's read returns the stored cookie, which callers compare
    /// with the one they were given.
    #[test]
    fn test_read_needle_returns_the_cookie_of_an_empty_file() {
        for version in [VERSION_1, VERSION_2, VERSION_3] {
            let tmp = TempDir::new().unwrap();
            let dir = tmp.path().to_str().unwrap();
            let v = Volume::new(
                dir,
                dir,
                VolumeId(1),
                NeedleMapKind::InMemory,
                &VolumeSpec {
                    version,
                    ..Default::default()
                },
            )
            .unwrap();
            assert_eq!(v.version(), version);
            let mut empty = Needle {
                id: NeedleId(1),
                cookie: Cookie(0x1234),
                ..Needle::default()
            };
            v.write_needle(&mut empty, true, false).unwrap();

            for must_meta_only in [false, true] {
                let mut got = Needle {
                    id: NeedleId(1),
                    cookie: Cookie(0x5678),
                    ..Needle::default()
                };
                let mut option = ReadOption {
                    must_meta_only,
                    ..ReadOption::default()
                };
                let eio = media_error_for_test();
                v.io_errors.check_read_write_error(Some(&eio));
                assert_eq!(v.read_needle_with_option(&mut got, &mut option).unwrap(), 0);
                assert_eq!(got.cookie, empty.cookie, "version {version:?}");
                assert_eq!(v.get_io_error_state().1, 0, "version {version:?}");
            }
        }
    }

    #[test]
    fn test_new_volume_runs_as_its_super_block_version() {
        for version in [VERSION_1, VERSION_2, VERSION_3] {
            for leftover_vif in [false, true] {
                let tmp = TempDir::new().unwrap();
                let dir = tmp.path().to_str().unwrap();
                if leftover_vif {
                    fs::write(tmp.path().join("1.vif"), "{}").unwrap();
                }
                let open = || {
                    Volume::new(
                        dir,
                        dir,
                        VolumeId(1),
                        NeedleMapKind::InMemory,
                        &VolumeSpec {
                            version,
                            ..Default::default()
                        },
                    )
                    .unwrap()
                };
                let v = open();
                assert_eq!(v.version(), version, "leftover .vif {leftover_vif}");
                let mut n = Needle {
                    id: NeedleId(1),
                    cookie: Cookie(0x1234),
                    data: b"payload".to_vec(),
                    data_size: 7,
                    ..Needle::default()
                };
                v.write_needle(&mut n, true, false).unwrap();
                drop(v);

                let v = open();
                assert_eq!(v.version(), version, "leftover .vif {leftover_vif}");
                let read = || {
                    let mut got = Needle {
                        id: NeedleId(1),
                        ..Needle::default()
                    };
                    let count = v
                        .read_needle(&mut got)
                        .unwrap_or_else(|e| panic!("version {version:?}: {e}"));
                    assert_eq!(count, 7, "version {version:?}");
                    got.data
                };
                assert_eq!(read(), b"payload");
                v.compact_by_index(0, 0, |_| true).unwrap();
                v.commit_compact().unwrap();
                assert_eq!(read(), b"payload", "version {version:?} after a vacuum");
            }
        }
    }

    #[test]
    fn test_read_version2_needle_with_own_ttl() {
        use crate::storage::needle::ttl::TTL;
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = Volume::new(
            dir,
            dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec {
                version: VERSION_2,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(v.version(), VERSION_2);

        let ttl = TTL::read("1h").unwrap();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        for (id, age_secs) in [(1u64, 0u64), (2, 7200)] {
            let data = format!("payload {}", id).into_bytes();
            let mut n = Needle {
                id: NeedleId(id),
                cookie: Cookie(0x1234),
                data_size: data.len() as u32,
                data,
                ttl: Some(ttl),
                last_modified: now - age_secs,
                ..Needle::default()
            };
            n.set_has_ttl();
            n.set_has_last_modified_date();
            v.write_needle(&mut n, true, false).unwrap();
        }

        let mut fresh = Needle {
            id: NeedleId(1),
            cookie: Cookie(0x1234),
            ..Needle::default()
        };
        assert!(
            v.read_needle(&mut fresh).is_ok(),
            "unexpired needle on a version 2 volume"
        );
        let mut expired = Needle {
            id: NeedleId(2),
            cookie: Cookie(0x1234),
            ..Needle::default()
        };
        assert!(matches!(
            v.read_needle(&mut expired),
            Err(VolumeError::NotFound)
        ));
        assert!(
            v.read_needle_header(NeedleId(1), false).is_ok(),
            "header of an unexpired needle on a version 2 volume"
        );
        assert!(matches!(
            v.read_needle_header(NeedleId(2), false),
            Err(VolumeError::NotFound)
        ));
    }

    #[test]
    fn test_compact_by_index_checks_ttl_volume() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let ttl = crate::storage::needle::ttl::TTL::read("1h").unwrap();
        let v = make_ttl_volume(dir, ttl);
        for i in 1..=8u64 {
            let mut n = Needle {
                id: NeedleId(i),
                cookie: Cookie(i as u32),
                data: format!("data-{}", i).into_bytes(),
                data_size: format!("data-{}", i).len() as u32,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();
        }

        v.compact_by_index(0, 0, |_| true).unwrap();
        v.commit_compact().unwrap();

        for i in 1..=8u64 {
            let mut got = Needle {
                id: NeedleId(i),
                cookie: Cookie(i as u32),
                ..Needle::default()
            };
            v.read_needle(&mut got).unwrap();
            assert_eq!(got.data, format!("data-{}", i).into_bytes());
        }
    }

    #[test]
    fn test_check_compacted_against_snapshot() {
        let tally = |count, bytes| LiveTally { count, bytes };
        let none = LiveTally::default();
        let snapshot = tally(4, 400);
        let check = |copied, expired, unreadable, dst| {
            check_compacted_against_snapshot(
                VolumeId(1),
                snapshot,
                copied,
                expired,
                unreadable,
                dst,
            )
        };
        assert!(check(tally(4, 400), none, none, 500).is_ok());
        assert!(check(tally(2, 200), tally(1, 100), tally(1, 100), 260).is_ok());
        // A traversal that skipped entries.
        assert!(check(tally(2, 200), none, none, 260).is_err());
        // A short write.
        assert!(check(tally(4, 400), none, none, 300).is_err());
        assert!(check(none, tally(2, 300), tally(2, 300), 8).is_err());
    }

    /// Needles are copied in the order they have in the .dat, also once their
    /// stored offsets take more than one byte.
    #[test]
    fn test_vacuum_copies_in_dat_order() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut v = Volume::new(
            dir,
            dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        )
        .unwrap();
        for id in (1..=100).rev() {
            write_test_needle(&mut v, id, b"data");
        }
        let job = v.begin_compact_by_index(0).unwrap().unwrap();
        let (entries, _) = job.live_entries().unwrap();
        let ids: Vec<u64> = entries.iter().map(|(id, _, _)| id.0).collect();
        assert_eq!(ids, (1..=100).rev().collect::<Vec<u64>>());
    }

    /// Empty needles before and after one with data stay readable through a
    /// vacuum, and a deleted one stays deleted.
    #[test]
    fn test_vacuum_keeps_empty_needles() {
        for kind in [NeedleMapKind::InMemory, NeedleMapKind::Redb] {
            let tmp = TempDir::new().unwrap();
            let dir = tmp.path().to_str().unwrap();
            let open = || Volume::new(dir, dir, VolumeId(1), kind, &VolumeSpec::default()).unwrap();
            let is_live = |v: &Volume, id: u64| {
                v.lookup_needle(NeedleId(id))
                    .unwrap()
                    .is_some_and(|size| !size.is_deleted())
            };

            let mut v = open();
            for (id, data) in [(1, ""), (2, ""), (3, "data"), (4, "")] {
                write_test_needle(&mut v, id, data.as_bytes());
            }
            let mut deleted = Needle {
                id: NeedleId(2),
                cookie: Cookie(0x12345678),
                ..Needle::default()
            };
            v.delete_needle(&mut deleted, false).unwrap();
            assert!(!is_live(&v, 2), "{kind:?}: deleted needle is live");

            v.compact_by_index(0, 0, |_| true).unwrap();
            v.commit_compact().unwrap();
            for reloaded in [false, true] {
                if reloaded {
                    drop(v);
                    v = open();
                }
                let live: Vec<u64> = (1..=4).filter(|&id| is_live(&v, id)).collect();
                assert_eq!(live, [1, 3, 4], "{kind:?}, reloaded: {reloaded}");
            }
        }
    }

    /// A vacuum has swapped the files when the index database fails. The volume goes on
    /// with its index in memory, and the next vacuum builds the database again.
    #[test]
    fn test_vacuum_whose_index_fails_after_the_swap() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let open = || {
            let spec = VolumeSpec::default();
            Volume::new(dir, dir, VolumeId(1), NeedleMapKind::Redb, &spec).unwrap()
        };
        let live = |v: &Volume| -> Vec<u64> {
            let read = |id: &u64| {
                let mut n = Needle {
                    id: NeedleId(*id),
                    ..Needle::default()
                };
                v.read_needle(&mut n).is_ok()
            };
            (1..=5).filter(read).collect()
        };
        let remove = |v: &Volume, id: u64| {
            let mut n = Needle {
                id: NeedleId(id),
                cookie: Cookie(0x12345678),
                ..Needle::default()
            };
            v.delete_needle(&mut n, false).unwrap();
        };
        let in_memory =
            |v: &Volume| matches!(v.io.read().unwrap().nm, Some(NeedleMap::InMemory(_)));

        let mut v = open();
        for id in 1..=3 {
            write_test_needle(&mut v, id, b"data");
        }
        remove(&v, 1);
        v.compact_by_index(0, 0, |_| true).unwrap();
        v.io.write().unwrap().fail_redb_load_for_test = true;
        v.commit_compact().unwrap();
        v.io.write().unwrap().fail_redb_load_for_test = false;

        assert!(in_memory(&v));
        assert!(!v.is_read_only());
        assert_eq!(live(&v), [2, 3]);
        write_test_needle(&mut v, 4, b"data");
        remove(&v, 2);
        assert_eq!(live(&v), [3, 4]);

        v.compact_by_index(0, 0, |_| true).unwrap();
        v.commit_compact().unwrap();
        assert!(!in_memory(&v));
        write_test_needle(&mut v, 5, b"data");
        assert_eq!(live(&v), [3, 4, 5]);
        drop(v);
        assert_eq!(live(&open()), [3, 4, 5]);
    }

    /// A volume that lost its index still has its files: no answer may say otherwise.
    #[test]
    fn test_volume_without_an_index() {
        let tmp = TempDir::new().unwrap();
        let mut v = make_test_volume(tmp.path().to_str().unwrap());
        write_test_needle(&mut v, 1, b"data");
        let size = v.dat_file_size().unwrap();
        v.io.write().unwrap().nm = None;

        let needle = || Needle {
            id: NeedleId(1),
            cookie: Cookie(0x12345678),
            data: b"new".to_vec(),
            data_size: 3,
            ..Needle::default()
        };
        let errors = || {
            [
                v.read_needle(&mut needle()).err(),
                v.lookup_needle(NeedleId(1)).err(),
                v.delete_needle(&mut needle(), false).err(),
                v.write_needle(&mut needle(), true, false).err(),
                v.write_needle(&mut needle(), true, true).err(),
            ]
        };
        for (i, err) in errors().into_iter().enumerate() {
            assert!(matches!(err, Some(VolumeError::NoIndex(_))), "{i}: {err:?}");
        }
        assert_eq!(v.dat_file_size().unwrap(), size);
        v.close();
        for (i, err) in errors().into_iter().enumerate() {
            assert!(matches!(err, Some(VolumeError::NotFound)), "{i}: {err:?}");
        }
    }

    #[test]
    fn test_commit_compact_keeps_empty_needle_written_during_compaction() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        for i in 1..=3u64 {
            let mut n = Needle {
                id: NeedleId(i),
                cookie: Cookie(i as u32),
                data: format!("data-{}", i).into_bytes(),
                data_size: format!("data-{}", i).len() as u32,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();
        }

        v.compact_by_index(0, 0, |_| true).unwrap();

        let mut empty = Needle {
            id: NeedleId(10),
            cookie: Cookie(0x0abc_def0),
            ..Needle::default()
        };
        v.write_needle(&mut empty, true, false).unwrap();

        v.commit_compact().unwrap();

        let nv = {
            let io = v.io.read().unwrap();
            io.nm.as_ref().unwrap().get(NeedleId(10)).unwrap().unwrap()
        };
        assert_eq!(nv.size, Size(0));
        let mut record = Needle::default();
        v.read_needle_data_at(&mut record, nv.offset.to_actual_offset(), nv.size)
            .unwrap();
        assert_eq!(record.id, NeedleId(10));
        assert_eq!(record.cookie, Cookie(0x0abc_def0));
        assert!(record.data.is_empty());
    }

    /// Mirrors Go's TestConcurrentWriteCrossesOffsetBoundary (issue #11410):
    /// a replayed write's index entry must encode all offset bytes even when
    /// old and new offsets sit in different 32 GiB ranges. Unix-only: Windows
    /// set_len eagerly allocates the 64 GiB extension.
    #[test]
    #[cfg(all(unix, feature = "5bytes"))]
    fn test_makeup_diff_replay_crosses_offset_boundary() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut v = make_test_volume(dir);

        write_test_needle(&mut v, 1, &[b'x'; 32]);
        v.io.read()
            .unwrap()
            .dat_file
            .as_ref()
            .unwrap()
            .set_len(64u64 << 30)
            .unwrap();
        v.compact_by_index(0, 0, |_| true).unwrap();

        let late_data = vec![b'x'; 113];
        write_test_needle(&mut v, 342511246, &late_data);

        let mut before = Needle {
            id: NeedleId(342511246),
            ..Needle::default()
        };
        v.read_needle(&mut before).unwrap();
        assert_eq!(before.data, late_data);

        let expected_offset = fs::metadata(v.file_name(".cpd")).unwrap().len() as i64;
        v.commit_compact().unwrap();

        let mut idx_file = File::open(v.file_name(".idx")).unwrap();
        let mut actual_offset = 0i64;
        crate::storage::idx::walk_index_file(&mut idx_file, 0, |key, offset, _size| {
            if key == NeedleId(342511246) {
                actual_offset = offset.to_actual_offset();
            }
            Ok(())
        })
        .unwrap();
        assert_eq!(actual_offset, expected_offset);

        let mut after = Needle {
            id: NeedleId(342511246),
            ..Needle::default()
        };
        v.read_needle(&mut after).unwrap();
        assert_eq!(after.data, late_data);

        v.compact_by_index(0, 0, |_| true).unwrap();
        v.commit_compact().unwrap();
        let mut third = Needle {
            id: NeedleId(342511246),
            ..Needle::default()
        };
        v.read_needle(&mut third).unwrap();
        assert_eq!(third.data, late_data);
    }

    /// Vacuum compaction must tolerate an .idx entry whose offset points past
    /// the end of the .dat file. The bad
    /// entry is silently dropped from the resulting .cpx; healthy needles
    /// survive untouched.
    #[test]
    fn test_compact_by_index_drops_dangling_needle() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        // Write a handful of healthy needles to establish a baseline .dat/.idx.
        for i in 1..=5u64 {
            let mut n = Needle {
                id: NeedleId(i),
                cookie: Cookie(i as u32),
                data: format!("payload-{}", i).into_bytes(),
                data_size: format!("payload-{}", i).len() as u32,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();
        }
        v.sync_to_disk().unwrap();

        let dat_size = v.dat_file_size().unwrap();
        let bad_key = NeedleId(9999);
        let bad_offset = Offset::from_actual_offset((dat_size + 1024 * 1024) as i64);
        let bad_size = Size(2048);
        v.io.write()
            .unwrap()
            .nm
            .as_mut()
            .expect("needle map present")
            .put(bad_key, bad_offset, bad_size)
            .unwrap();
        v.io.read().unwrap().nm.as_ref().unwrap().sync().unwrap();

        // Vacuum must succeed in spite of the dangling entry.
        v.compact_by_index(0, 0, |_| true)
            .expect("compact_by_index should tolerate dangling entries");

        // Walk the resulting .cpx and confirm the bad key was dropped while
        // every healthy key made it through.
        let cpx_path = v.file_name(".cpx");
        let mut cpx = File::open(&cpx_path).unwrap();
        let mut kept: Vec<u64> = Vec::new();
        idx::walk_index_file(&mut cpx, 0, |key, _, size| {
            if !size.is_deleted() {
                kept.push(key.0);
            }
            Ok(())
        })
        .unwrap();

        assert!(
            !kept.contains(&bad_key.0),
            "dangling key {} should have been dropped from .cpx, got {:?}",
            bad_key.0,
            kept
        );
        for i in 1..=5u64 {
            assert!(
                kept.contains(&i),
                "healthy key {} missing from compacted .cpx, got {:?}",
                i,
                kept
            );
        }
    }

    /// A needle that the volume does not have is dropped from the compacted index,
    /// and the drop is counted per collection.
    #[test]
    fn test_compact_by_index_counts_dropped_needle() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let collection = "vacuum_drop";
        let v = Volume::new(
            dir,
            dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec {
                collection,
                ..VolumeSpec::default()
            },
        )
        .unwrap();
        v.write_needle(&mut status_test_needle(1), true, false)
            .unwrap();
        let past_the_end = Offset::from_actual_offset(1024 * 1024);
        let mut io = v.io.write().unwrap();
        let nm = io.nm.as_mut().unwrap();
        nm.put(NeedleId(2), past_the_end, Size(2048)).unwrap();
        drop(io);
        v.sync_to_disk().unwrap();

        let dropped =
            crate::metrics::VACUUMING_DROPPED_NEEDLES_COUNTER.with_label_values(&[collection]);
        let before = dropped.get();
        v.compact_by_index(0, 0, |_| true).unwrap();
        assert_eq!(dropped.get() - before, 1);
    }

    /// A needle that fails its checksum stays in the volume as it is: a scrub goes on
    /// reporting it, and it can be repaired from another replica. One whose id in the
    /// header is damaged keeps the id that the index has. Mirrors Go's
    /// TestCompactKeepsDamagedNeedles.
    #[test]
    fn test_compact_keeps_damaged_needles() {
        let tmp = TempDir::new().unwrap();
        let v = make_test_volume(tmp.path().to_str().unwrap());
        for id in 1..=5 {
            v.write_needle(&mut status_test_needle(id), true, false)
                .unwrap();
        }
        v.delete_needle(&mut status_test_needle(1), false).unwrap();
        let record = |id: u64| {
            let nv = {
                let io = v.io.read().unwrap();
                io.nm.as_ref().unwrap().get(NeedleId(id)).unwrap()
            };
            let nv = nv.expect("the needle is in the index");
            let offset = nv.offset.to_actual_offset();
            (
                v.read_needle_blob(offset, nv.size).unwrap(),
                offset,
                nv.size,
            )
        };
        let damage = |id: u64, at: usize| {
            let (record, offset, _) = record(id);
            let mut dat = OpenOptions::new()
                .write(true)
                .open(v.file_name(".dat"))
                .unwrap();
            dat.seek(SeekFrom::Start(offset as u64 + at as u64))
                .unwrap();
            dat.write_all(&[!record[at]]).unwrap();
        };
        let (intact, _, size) = record(5);
        damage(5, NEEDLE_HEADER_SIZE + 4); // the last one, which is checked when a volume is loaded
        damage(3, COOKIE_SIZE + NEEDLE_ID_SIZE - 1);
        let (damaged, _, _) = record(5);
        damage(5, COOKIE_SIZE);
        v.sync_to_disk().unwrap();

        vacuum(&v);
        assert!(!v.is_read_only());
        let read = |id: u64| {
            let mut n = Needle {
                id: NeedleId(id),
                ..Needle::default()
            };
            v.read_needle(&mut n).map(|_| n.data)
        };
        for id in 2..=4 {
            assert_eq!(read(id).unwrap(), status_test_needle(id).data, "{id}");
        }
        let err = read(5).unwrap_err();
        assert!(
            matches!(err, VolumeError::Needle(NeedleError::CrcMismatch { .. })),
            "{err}"
        );
        assert!(record(5).0 == damaged, "the record is not the same");
        let (_, broken) = v.scrub().unwrap();
        assert!(
            broken.len() == 1 && broken[0].starts_with("failed to read needle 5"),
            "{broken:?}"
        );
        v.write_needle_blob_and_index(NeedleId(5), &intact, size)
            .unwrap();
        assert_eq!(read(5).unwrap(), status_test_needle(5).data);
    }

    /// The checksum does not cover the flags. Without the one for its name, a needle is
    /// written shorter than it was, and with one for a TTL that it does not have,
    /// longer: the index has to point to it, and to all after it. Mirrors Go's
    /// TestCompactNeedleWithDamagedFlags.
    #[test]
    fn test_compact_needle_with_damaged_flags() {
        use crate::storage::needle::needle::{FLAG_HAS_NAME, FLAG_HAS_TTL};
        for flags in [0, FLAG_HAS_NAME | FLAG_HAS_TTL] {
            let tmp = TempDir::new().unwrap();
            let v = make_test_volume(tmp.path().to_str().unwrap());
            for id in 1..=4 {
                let mut n = status_test_needle(id);
                n.name = b"a name that takes more than the padding".to_vec();
                n.set_has_name();
                v.write_needle(&mut n, true, false).unwrap();
            }
            let nv = {
                let io = v.io.read().unwrap();
                io.nm.as_ref().unwrap().get(NeedleId(2)).unwrap().unwrap()
            };
            let offset = nv.offset.to_actual_offset() as u64;
            let flags_at = offset + NEEDLE_HEADER_SIZE as u64 + 4 + 1024;
            let mut dat = OpenOptions::new()
                .write(true)
                .open(v.file_name(".dat"))
                .unwrap();
            dat.seek(SeekFrom::Start(flags_at)).unwrap();
            dat.write_all(&[flags]).unwrap();
            v.sync_to_disk().unwrap();

            vacuum(&v);
            for id in 1..=4 {
                let mut n = Needle {
                    id: NeedleId(id),
                    ..Needle::default()
                };
                v.read_needle(&mut n).unwrap();
                assert_eq!(n.data, status_test_needle(id).data, "{flags:#x} {id}");
            }
        }
    }

    /// Without its name the record of the only needle is shorter than the size that the
    /// old index has for it. That is no short copy. Mirrors Go's
    /// TestCompactOnlyNeedleWithDamagedFlags.
    #[test]
    fn test_compact_only_needle_with_damaged_flags() {
        let tmp = TempDir::new().unwrap();
        let v = make_test_volume(tmp.path().to_str().unwrap());
        let mut n = status_test_needle(1);
        n.data = b"x".to_vec();
        n.data_size = 1;
        n.name = vec![b'n'; 255];
        n.set_has_name();
        v.write_needle(&mut n, true, false).unwrap();
        let nv = {
            let io = v.io.read().unwrap();
            io.nm.as_ref().unwrap().get(NeedleId(1)).unwrap().unwrap()
        };
        let mut dat = OpenOptions::new()
            .write(true)
            .open(v.file_name(".dat"))
            .unwrap();
        let offset = nv.offset.to_actual_offset() as u64;
        dat.seek(SeekFrom::Start(offset + NEEDLE_HEADER_SIZE as u64 + 4 + 1))
            .unwrap();
        dat.write_all(&[0]).unwrap();
        v.sync_to_disk().unwrap();

        vacuum(&v);
        let mut read = Needle {
            id: NeedleId(1),
            ..Needle::default()
        };
        v.read_needle(&mut read).unwrap();
        assert_eq!(read.data, b"x");
    }

    /// The checksum does not cover the data size either: a needle whose data size is
    /// damaged to 0 does not become an empty one, it stays damaged. Mirrors Go's
    /// TestCompactNeedleWithDamagedDataSize.
    #[test]
    fn test_compact_needle_with_damaged_data_size() {
        let tmp = TempDir::new().unwrap();
        let v = make_test_volume(tmp.path().to_str().unwrap());
        for id in 1..=20 {
            let mut n = status_test_needle(id);
            // The first byte of the data is read as the flags then: 0 is what goes unnoticed.
            n.data.fill(0);
            v.write_needle(&mut n, true, false).unwrap();
        }
        let entry = || {
            let io = v.io.read().unwrap();
            io.nm.as_ref().unwrap().get(NeedleId(2)).unwrap().unwrap()
        };
        let mut dat = OpenOptions::new()
            .write(true)
            .open(v.file_name(".dat"))
            .unwrap();
        dat.seek(SeekFrom::Start(
            entry().offset.to_actual_offset() as u64 + NEEDLE_HEADER_SIZE as u64,
        ))
        .unwrap();
        dat.write_all(&[0; DATA_SIZE_SIZE]).unwrap();
        v.sync_to_disk().unwrap();
        let check = || {
            let mut n = Needle {
                id: NeedleId(2),
                ..Needle::default()
            };
            let err = v.read_needle(&mut n).unwrap_err();
            assert!(
                matches!(err, VolumeError::Needle(NeedleError::NoData { .. })),
                "{err}"
            );
            let (_, broken) = v.scrub().unwrap();
            assert!(
                broken.len() == 1 && broken[0].starts_with("failed to read needle 2 "),
                "{broken:?}"
            );
            let nv = entry();
            v.read_needle_blob(nv.offset.to_actual_offset(), nv.size)
                .unwrap()
        };
        let damaged = check();
        vacuum(&v);
        assert!(check() == damaged, "the record is not the same");
    }

    /// The needle map's max_needle_end accumulator must let volume.load
    /// detect an .idx whose entries point past the end of the .dat — the
    /// deeper-than-tail corruption shape that the existing
    /// last-10-entries scan cannot see. The check is populated by the load
    /// walk and read in volume.load() to flip the volume read-only.
    #[test]
    fn test_max_needle_end_detects_dangling_entry() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        for i in 1..=4u64 {
            let mut n = Needle {
                id: NeedleId(i),
                cookie: Cookie(i as u32),
                data: format!("data-{}", i).into_bytes(),
                data_size: format!("data-{}", i).len() as u32,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();
        }
        v.sync_to_disk().unwrap();

        let dat_size = v.dat_file_size().unwrap() as i64;
        let idx_path = v.file_name(".idx");
        let version = v.version();

        // Sanity: a fresh load walk over the healthy .idx puts max_needle_end
        // somewhere inside the .dat.
        let mut idx_reader = File::open(&idx_path).unwrap();
        let healthy_nm = CompactNeedleMap::load_from_idx(&mut idx_reader, version).unwrap();
        let healthy_end = healthy_nm.max_needle_end();
        assert!(
            healthy_end > 0 && healthy_end <= dat_size,
            "healthy volume should have max_needle_end ({}) in [1, dat_size={}]",
            healthy_end,
            dat_size
        );

        // Inject a dangling entry by appending a bogus 16/17-byte record
        // directly to the .idx, then reload. The load walk should observe
        // max_needle_end past dat_size — which is exactly the signal
        // volume.load uses to mark the volume read-only.
        let bad_offset = Offset::from_actual_offset(dat_size + 4 * 1024 * 1024);
        let mut idx_append = OpenOptions::new().append(true).open(&idx_path).unwrap();
        idx::write_index_entry(&mut idx_append, NeedleId(9999), bad_offset, Size(1024)).unwrap();
        idx_append.sync_all().unwrap();

        let mut idx_reread = File::open(&idx_path).unwrap();
        let bad_nm = CompactNeedleMap::load_from_idx(&mut idx_reread, version).unwrap();
        let bad_end = bad_nm.max_needle_end();
        assert!(
            bad_end > dat_size,
            "after dangling-entry inject max_needle_end ({}) should exceed dat_size ({})",
            bad_end,
            dat_size
        );
    }

    #[test]
    fn test_read_meta_rejects_index_entry_naming_another_needle() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        for id in [1u64, 2] {
            let mut n = Needle {
                id: NeedleId(id),
                cookie: Cookie(0xDEADBEEF),
                data: vec![id as u8; 2048],
                data_size: 2048,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();
        }
        // point key 9 at needle 2's record with the record's own size
        {
            let mut io = v.io.write().unwrap();
            let nm = io.nm.as_mut().unwrap();
            let nv = nm.get(NeedleId(2)).unwrap().unwrap();
            nm.put(NeedleId(9), nv.offset, nv.size).unwrap();
        }

        let mut read_n = Needle {
            id: NeedleId(9),
            cookie: Cookie(0xDEADBEEF),
            ..Needle::default()
        };
        let mut plan = v.needle_read_plan(NeedleId(9), false).unwrap();
        assert!(matches!(
            plan.read_meta(&mut read_n),
            Err(VolumeError::NotFound)
        ));
    }

    #[test]
    fn test_stream_info_locates_needle_data() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        // Write a needle large enough to have meaningful data
        let data = vec![0xABu8; 2048];
        let mut n = Needle {
            id: NeedleId(42),
            cookie: Cookie(0xDEADBEEF),
            data: data.clone(),
            data_size: data.len() as u32,
            ..Needle::default()
        };
        v.write_needle(&mut n, true, false).unwrap();

        // Read stream info
        let mut read_n = Needle {
            id: NeedleId(42),
            cookie: Cookie(0xDEADBEEF),
            ..Needle::default()
        };
        let mut plan = v.needle_read_plan(NeedleId(42), false).unwrap();
        plan.read_meta(&mut read_n).unwrap();
        let info = plan.into_stream_info(&read_n);

        assert_eq!(info.needle_id, NeedleId(42));
        assert_eq!(info.data_size, data.len() as u32);
        assert!(info.data_file_offset > 0);
    }

    #[test]
    fn test_remote_vif_load_blocks_writes_but_allows_delete() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();

        let dat_size_before_reload = {
            let v = make_test_volume(dir);
            let mut n = Needle {
                id: NeedleId(1),
                cookie: Cookie(0x1234),
                data: b"remote".to_vec(),
                data_size: 6,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();

            let vif = VifVolumeInfo {
                files: vec![VifRemoteFile {
                    backend_type: "s3".to_string(),
                    backend_id: "vif_rw_test".to_string(),
                    key: "remote-key".to_string(),
                    offset: 0,
                    file_size: v.dat_file_size().unwrap(),
                    modified_time: 123,
                    extension: ".dat".to_string(),
                }],
                version: v.version().0 as u32,
                ..VifVolumeInfo::default()
            };
            std::fs::write(
                format!("{}/1.vif", dir),
                serde_json::to_string_pretty(&vif).unwrap(),
            )
            .unwrap();

            // Register a dummy S3 backend so load_remote_dat_file can look it
            // up.  This test never reads remote data, so a dead endpoint is fine.
            // Use a test-specific backend_id to avoid racing with other tests
            // that share the global registry.
            let tier_config = crate::remote_storage::s3_tier::S3TierConfig {
                access_key: "access".to_string(),
                secret_key: "secret".to_string(),
                region: "us-east-1".to_string(),
                bucket: "bucket-a".to_string(),
                endpoint: "http://127.0.0.1:1".to_string(),
                storage_class: "STANDARD".to_string(),
                force_path_style: true,
            };
            crate::remote_storage::s3_tier::global_s3_tier_registry()
                .write()
                .unwrap()
                .register(
                    "s3.vif_rw_test".to_string(),
                    crate::remote_storage::s3_tier::S3TierBackend::new(&tier_config),
                );

            v.dat_file_size().unwrap()
        };

        let v = Volume::new(
            dir,
            dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        )
        .unwrap();

        assert!(v.is_read_only());
        assert!(!v.no_write_flags().0);
        assert!(v.no_write_flags().1);

        let err = v
            .write_needle(
                &mut Needle {
                    id: NeedleId(2),
                    cookie: Cookie(0x5678),
                    data: b"blocked".to_vec(),
                    data_size: 7,
                    ..Needle::default()
                },
                true,
                false,
            )
            .unwrap_err();
        assert!(matches!(err, VolumeError::ReadOnly(_)));

        let deleted_size = v
            .delete_needle(
                &mut Needle {
                    id: NeedleId(1),
                    cookie: Cookie(0x1234),
                    ..Needle::default()
                },
                false,
            )
            .unwrap();
        assert!(deleted_size.0 > 0);
        assert_eq!(v.dat_file_size().unwrap(), dat_size_before_reload);

        crate::remote_storage::s3_tier::global_s3_tier_registry()
            .write()
            .unwrap()
            .remove("s3.vif_rw_test");
    }

    /// Build a volume with `needles` needles, tier it to a fake remote backend,
    /// and reload it the way a restart would — so it comes back read-only with
    /// its index on disk. The local .dat is left in place, matching the state a
    /// completed tier-down download leaves behind.
    fn reload_as_tiered(dir: &str, backend_id: &str, needles: u64) -> Volume {
        {
            let v = make_test_volume(dir);
            for i in 1..=needles {
                let mut n = Needle {
                    id: NeedleId(i),
                    cookie: Cookie(0x1234),
                    data: format!("needle-{i}").into_bytes(),
                    data_size: format!("needle-{i}").len() as u32,
                    ..Needle::default()
                };
                v.write_needle(&mut n, true, false).unwrap();
            }

            let vif = VifVolumeInfo {
                files: vec![VifRemoteFile {
                    backend_type: "s3".to_string(),
                    backend_id: backend_id.to_string(),
                    key: "remote-key".to_string(),
                    offset: 0,
                    file_size: v.dat_file_size().unwrap(),
                    modified_time: 123,
                    extension: ".dat".to_string(),
                }],
                version: v.version().0 as u32,
                ..VifVolumeInfo::default()
            };
            std::fs::write(
                format!("{}/1.vif", dir),
                serde_json::to_string_pretty(&vif).unwrap(),
            )
            .unwrap();

            let tier_config = crate::remote_storage::s3_tier::S3TierConfig {
                access_key: "access".to_string(),
                secret_key: "secret".to_string(),
                region: "us-east-1".to_string(),
                bucket: "bucket-a".to_string(),
                endpoint: "http://127.0.0.1:1".to_string(),
                storage_class: "STANDARD".to_string(),
                force_path_style: true,
            };
            crate::remote_storage::s3_tier::global_s3_tier_registry()
                .write()
                .unwrap()
                .register(
                    format!("s3.{backend_id}"),
                    crate::remote_storage::s3_tier::S3TierBackend::new(&tier_config),
                );
        }

        Volume::new(
            dir,
            dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        )
        .unwrap()
    }

    /// The remote reference and the derived write mode are the same fact, so a
    /// caller must not be able to move one without the other. Every edit goes
    /// through update_remote_files, which refreshes the mode on the way out.
    #[test]
    fn test_update_remote_files_refreshes_the_derived_write_mode() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);
        let file_size = v.dat_file_size().unwrap();

        assert!(!v.has_remote_file());
        assert!(!v.is_no_write_can_delete());
        assert!(!v.is_no_write_or_delete());

        v.update_remote_files(|files| {
            files.push(PbRemoteFile {
                backend_type: "s3".to_string(),
                backend_id: "default".to_string(),
                key: "remote-key".to_string(),
                offset: 0,
                file_size,
                modified_time: 123,
                extension: ".dat".to_string(),
            })
        })
        .unwrap();

        assert!(v.has_remote_file());
        assert!(
            v.is_no_write_can_delete(),
            "a remote-backed volume only serves deletes"
        );
        assert!(!v.is_no_write_or_delete());

        v.update_remote_files(|files| {
            files.remove(0);
        })
        .unwrap();

        assert!(!v.has_remote_file());
        assert!(
            !v.is_no_write_can_delete(),
            "dropping the last remote reference publishes the volume as writable"
        );
        assert!(!v.is_no_write_or_delete());
    }

    /// Go's MarkTieredDeletable leaves a replicated volume's upload-time
    /// read-only mark alone: the shell still has to copy the uploaded
    /// replica's .idx to the others, and a tombstone written before that copy
    /// would reach one replica only.
    #[test]
    fn test_update_remote_files_keeps_a_replicated_volume_refusing_deletes() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);
        v.super_block.write().unwrap().replica_placement =
            crate::storage::super_block::ReplicaPlacement::from_string("001").unwrap();
        v.set_no_write_or_delete(true); // the shell's pre-upload mark

        v.update_remote_files(|files| files.push(Default::default()))
            .unwrap();

        assert!(v.has_remote_file());
        assert!(
            v.is_no_write_or_delete(),
            "a replicated volume keeps refusing deletes until its next load"
        );
        assert!(!v.is_no_write_can_delete());
    }

    /// The remote file takes no appends, so a replicated volume that was not
    /// frozen before the upload refuses writes too, and still accepts deletes.
    #[test]
    fn test_update_remote_files_refuses_writes_on_an_unfrozen_replicated_volume() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);
        v.super_block.write().unwrap().replica_placement =
            crate::storage::super_block::ReplicaPlacement::from_string("001").unwrap();

        v.update_remote_files(|files| files.push(Default::default()))
            .unwrap();

        let mut n = Needle {
            id: NeedleId(7),
            cookie: Cookie(0x1234),
            data: b"late".to_vec(),
            data_size: 4,
            ..Needle::default()
        };
        for fsync in [false, true] {
            let written = v.write_needle(&mut n, true, fsync);
            assert!(
                matches!(written, Err(VolumeError::ReadOnly(_))),
                "fsync={fsync}: {written:?}"
            );
        }
        assert!(!v.is_no_write_or_delete());
    }

    /// An I/O quarantine is not the tier upload's to lift: a live tier-up
    /// leaves a quarantined volume's read-only mark alone, as Go's
    /// MarkTieredDeletable does.
    #[test]
    fn test_update_remote_files_keeps_an_io_quarantine() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);
        v.set_no_write_or_delete(true);
        v.mark_io_quarantined();

        v.update_remote_files(|files| files.push(Default::default()))
            .unwrap();

        assert!(v.has_remote_file());
        assert!(v.is_no_write_or_delete());
        assert!(!v.is_no_write_can_delete());
    }

    /// A refused tiered volume keeps OR_DELETE without CAN_DELETE; marking it
    /// writable must resolve to the delete-only mode a load derives — the
    /// remote .dat cannot take appends — not drop every protection.
    #[test]
    fn test_set_writable_on_a_refused_tiered_volume_stays_delete_only() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);
        v.super_block.write().unwrap().replica_placement =
            crate::storage::super_block::ReplicaPlacement::from_string("001").unwrap();
        v.set_no_write_or_delete(true);

        v.update_remote_files(|files| files.push(Default::default()))
            .unwrap();
        assert!(v.is_no_write_or_delete());

        v.set_writable(false).unwrap();

        assert!(v.is_read_only());
        assert!(!v.no_write_flags().0);
        assert!(v.no_write_flags().1);
    }

    // Tier-down clears the remote mode and publishes the volume as writable. The
    // map it booted with is the read-only sorted one, whose put always fails, so
    // without a rebuild the first write appends to .dat and then cannot be
    // indexed — leaving bytes nothing references.
    /// A volume tiered while the server runs must install the sorted map right
    /// then. Reconciling only on the way down left it holding the whole index
    /// in RAM and its .idx descriptor pinned until the next restart — the cost
    /// the sorted map exists to avoid.
    #[test]
    fn test_tier_up_installs_the_sorted_needle_map() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);
        for i in 1..=2u64 {
            let mut n = Needle {
                id: NeedleId(i),
                cookie: Cookie(0x1234),
                data: format!("needle-{i}").into_bytes(),
                data_size: format!("needle-{i}").len() as u32,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();
        }
        v.sync_to_disk().unwrap();
        assert!(
            !matches!(v.io.read().unwrap().nm, Some(NeedleMap::SortedFile(_))),
            "a local volume starts with a writable in-memory map"
        );

        // What the tier-up handler does once the .dat is uploaded: record the
        // remote reference and reconcile the mode.
        let file_size = v.dat_file_size().unwrap();
        v.update_remote_files(|files| {
            files.push(PbRemoteFile {
                backend_type: "s3".to_string(),
                backend_id: "vif_tierup_test".to_string(),
                key: "remote-key".to_string(),
                offset: 0,
                file_size,
                modified_time: 123,
                extension: ".dat".to_string(),
            })
        })
        .unwrap();

        assert!(v.has_remote_file());
        assert!(
            matches!(v.io.read().unwrap().nm, Some(NeedleMap::SortedFile(_))),
            "tier-up must install the sorted map without waiting for a restart"
        );
        // The index still answers, now off .sdx.
        let nv =
            v.io.read()
                .unwrap()
                .nm
                .as_ref()
                .unwrap()
                .get(NeedleId(1))
                .unwrap()
                .expect("needle 1 still resolves through the sorted index");
        assert!(!nv.size.is_deleted());
    }

    #[test]
    fn test_tier_down_swaps_in_a_writable_needle_map() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = reload_as_tiered(dir, "vif_tierdown_test", 2);
        assert!(matches!(
            v.io.read().unwrap().nm,
            Some(NeedleMap::SortedFile(_))
        ));

        // The tail of the tier-down handler, once the .dat is back on disk —
        // one write lease spans the reference trim, .vif save and backend swap.
        {
            let _lease = v.instance().write_lock();
            v.update_remote_files_held(|files| {
                files.remove(0);
            })
            .unwrap();
            v.save_volume_info().unwrap();
            v.open_local_dat_backend_held().unwrap();
        }

        assert!(!v.has_remote_file());
        assert!(
            !v.is_read_only(),
            "tier-down should publish a writable volume"
        );
        assert!(
            !matches!(v.io.read().unwrap().nm, Some(NeedleMap::SortedFile(_))),
            "tier-down must swap the read-only map out before writes are allowed"
        );

        let mut n = Needle {
            id: NeedleId(7),
            cookie: Cookie(0x5678),
            data: b"after-tier-down".to_vec(),
            data_size: 15,
            ..Needle::default()
        };
        v.write_needle(&mut n, true, true).unwrap();
        v.sync_to_disk().unwrap();
        drop(v);

        // Reload: the needle must come back from .idx, not just have landed in
        // .dat as unreferenced bytes.
        let v = Volume::new(
            dir,
            dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        )
        .unwrap();
        let mut probe = Needle {
            id: NeedleId(7),
            ..Needle::default()
        };
        v.read_needle(&mut probe).unwrap();
        assert_eq!(probe.data, b"after-tier-down");

        crate::remote_storage::s3_tier::global_s3_tier_registry()
            .write()
            .unwrap()
            .remove("s3.vif_tierdown_test");
    }

    // An .idx that cannot be read up to the recorded size must abort
    // compaction. Treating the short scan as the complete live set would
    // commit a volume missing every needle past the truncation.
    #[test]
    fn test_compaction_aborts_on_truncated_index() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        {
            let mut v = make_test_volume(dir);
            for i in 1..=4u64 {
                write_test_needle(&mut v, i, format!("needle-{i}").as_bytes());
            }
            v.set_read_only_persist(false, true).unwrap();
            v.sync_to_disk().unwrap();
        }
        let v = make_test_volume(dir);
        if !matches!(v.io.read().unwrap().nm, Some(NeedleMap::SortedFile(_))) {
            panic!("read-only volume should search the on-disk .sdx");
        }

        let idx = OpenOptions::new()
            .write(true)
            .open(v.file_name(".idx"))
            .unwrap();
        idx.set_len(NEEDLE_MAP_ENTRY_SIZE as u64).unwrap();
        drop(idx);

        let err = v
            .compact_by_index(0, 0, |_| true)
            .expect_err("compaction must not commit a partially scanned index");
        assert!(
            matches!(err, VolumeError::Io(ref e) if e.kind() == io::ErrorKind::UnexpectedEof),
            "unexpected error: {err:?}"
        );
    }

    // Building .sdx writes to the index directory, which a read-only volume's
    // may not allow. Before the sorted map that volume mounted and served reads
    // off an in-memory index; it must still do so rather than going offline.
    #[test]
    #[cfg(unix)]
    fn test_read_only_volume_mounts_when_the_index_dir_is_not_writable() {
        use std::os::unix::fs::PermissionsExt;

        // root ignores the directory mode, so there is nothing to simulate.
        // SAFETY: `geteuid` takes no arguments, reads no memory and cannot fail.
        if unsafe { libc::geteuid() } == 0 {
            return;
        }

        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();
        {
            let v = make_test_volume(&dir);
            let mut n = Needle {
                id: NeedleId(1),
                cookie: Cookie(0x1234),
                data: b"still-readable".to_vec(),
                data_size: 14,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();
            v.set_read_only_persist(false, true).unwrap();
            v.sync_to_disk().unwrap();
        }

        let set_mode = |mode: u32| {
            let mut perms = std::fs::metadata(tmp.path()).unwrap().permissions();
            perms.set_mode(mode);
            std::fs::set_permissions(tmp.path(), perms).unwrap();
        };
        set_mode(0o555);

        let loaded = Volume::new(
            &dir,
            &dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        );
        set_mode(0o755); // restore before any assertion, so cleanup works

        let v = loaded.expect("a read-only volume must mount without writing its index dir");
        assert!(
            !matches!(v.io.read().unwrap().nm, Some(NeedleMap::SortedFile(_))),
            "the .sdx could not be built, so the index should have fallen back to memory"
        );
        let mut probe = Needle {
            id: NeedleId(1),
            ..Needle::default()
        };
        v.read_needle(&mut probe).unwrap();
        assert_eq!(probe.data, b"still-readable");
    }

    // Compaction copies the .idx prefix index_file_size() reports. A read-only
    // volume's map has no writer, so that must still be the loaded size, or the
    // copy is empty and the commit drops every needle.
    #[cfg(unix)]
    fn check_read_only_compaction_keeps_needles(index_dir_writable: bool) {
        use std::os::unix::fs::PermissionsExt;

        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();
        {
            let mut v = make_test_volume(&dir);
            for i in 1..=3u64 {
                write_test_needle(&mut v, i, format!("data-{i}").as_bytes());
            }
            v.set_read_only_persist(false, true).unwrap();
            v.sync_to_disk().unwrap();
        }
        let idx_len = fs::metadata(format!("{dir}/1.idx")).unwrap().len();

        let set_mode = |mode: u32| {
            let mut perms = std::fs::metadata(tmp.path()).unwrap().permissions();
            perms.set_mode(mode);
            std::fs::set_permissions(tmp.path(), perms).unwrap();
        };
        if !index_dir_writable {
            set_mode(0o555);
        }
        let loaded = Volume::new(
            &dir,
            &dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        );
        set_mode(0o755);

        let v = loaded.unwrap();
        assert_eq!(
            matches!(v.io.read().unwrap().nm, Some(NeedleMap::SortedFile(_))),
            index_dir_writable
        );
        assert_eq!(v.idx_file_size(), idx_len);

        v.compact_by_index(0, 0, |_| true).unwrap();
        v.commit_compact().unwrap();
        for i in 1..=3u64 {
            let mut n = Needle {
                id: NeedleId(i),
                ..Needle::default()
            };
            v.read_needle(&mut n).unwrap();
            assert_eq!(n.data, format!("data-{i}").as_bytes());
        }
    }

    #[test]
    #[cfg(unix)]
    fn test_compacting_a_read_only_volume_keeps_its_needles_sorted_index() {
        check_read_only_compaction_keeps_needles(true);
    }

    // The .sdx could not be built, so the index fell back to memory.
    #[test]
    #[cfg(unix)]
    fn test_compacting_a_read_only_volume_keeps_its_needles_in_memory_fallback() {
        // root ignores the directory mode, so there is nothing to simulate.
        // SAFETY: `geteuid` takes no arguments, reads no memory and cannot fail.
        if unsafe { libc::geteuid() } == 0 {
            return;
        }
        check_read_only_compaction_keeps_needles(false);
    }

    // set_writable clears the read-only flags before it can know the .idx writer
    // will attach. If attaching fails the flags have to go back: a volume that
    // advertises writable while its map has no writer takes puts into memory and
    // loses them at the next restart.
    #[test]
    #[cfg(unix)]
    fn test_set_writable_rolls_back_when_the_idx_writer_cannot_attach() {
        use std::os::unix::fs::PermissionsExt;

        // root ignores the directory mode, so there is nothing to simulate.
        // SAFETY: `geteuid` takes no arguments, reads no memory and cannot fail.
        if unsafe { libc::geteuid() } == 0 {
            return;
        }

        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();
        {
            let v = make_test_volume(&dir);
            let mut n = Needle {
                id: NeedleId(1),
                cookie: Cookie(0x1234),
                data: b"before".to_vec(),
                data_size: 6,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();
            v.set_read_only_persist(false, true).unwrap();
            v.sync_to_disk().unwrap();
        }

        // A read-only mount, both halves of it: nothing new can be created in the
        // directory, so .sdx generation fails and the index falls back to memory,
        // and the .idx itself cannot be opened for write, so no writer attaches.
        let set_mode = |path: &std::path::Path, mode: u32| {
            let mut perms = std::fs::metadata(path).unwrap().permissions();
            perms.set_mode(mode);
            std::fs::set_permissions(path, perms).unwrap();
        };
        let idx_path = tmp.path().join("1.idx");
        set_mode(&idx_path, 0o444);
        set_mode(tmp.path(), 0o555);

        let loaded = Volume::new(
            &dir,
            &dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        );
        let marked = loaded.map(|v| {
            let r = v.set_writable(false);
            (
                v.no_write_flags().0,
                v.is_read_only(),
                v.io.read().unwrap().nm.as_ref().unwrap().has_idx_writer(),
                r,
            )
        });
        // Restore before any assertion, so cleanup works.
        set_mode(tmp.path(), 0o755);
        set_mode(&idx_path, 0o644);

        let (no_write_or_delete, read_only, has_writer, result) = marked.unwrap();
        assert!(
            result.is_err(),
            "set_writable cannot succeed without an .idx writer"
        );
        assert!(!has_writer, "the writer is what failed to attach");
        assert!(
            no_write_or_delete && read_only,
            "a failed mark must leave the volume read-only, not writable with an index it cannot append to"
        );
    }

    // .idx is a run of fixed-size rows and writers append at EOF, so a partial
    // row left by a short write puts every row appended after it off alignment
    // and the next load parses the rest as garbage. The tail has to go before
    // anything writable attaches.
    #[test]
    fn test_writable_load_trims_a_torn_idx_tail() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();
        {
            let v = make_test_volume(&dir);
            let mut n = Needle {
                id: NeedleId(1),
                cookie: Cookie(0x1234),
                data: b"first".to_vec(),
                data_size: 5,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, true).unwrap();
            v.sync_to_disk().unwrap();
        }

        let idx_path = tmp.path().join("1.idx");
        let whole = std::fs::metadata(&idx_path).unwrap().len();
        {
            use std::io::Write as _;
            let mut f = OpenOptions::new().append(true).open(&idx_path).unwrap();
            f.write_all(&[0xcd; 5]).unwrap();
        }

        let v = Volume::new(
            &dir,
            &dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        )
        .unwrap();
        assert_eq!(
            std::fs::metadata(&idx_path).unwrap().len(),
            whole,
            "the partial row should be gone before any writer attaches"
        );

        let mut n = Needle {
            id: NeedleId(2),
            cookie: Cookie(0x5678),
            data: b"second".to_vec(),
            data_size: 6,
            ..Needle::default()
        };
        v.write_needle(&mut n, true, true).unwrap();
        v.sync_to_disk().unwrap();
        drop(v);

        // Both rows have to survive the round trip; a misaligned append loses
        // the second one and garbles whatever follows it.
        let v = Volume::new(
            &dir,
            &dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        )
        .unwrap();
        for (id, want) in [(1u64, &b"first"[..]), (2u64, &b"second"[..])] {
            let mut probe = Needle {
                id: NeedleId(id),
                ..Needle::default()
            };
            v.read_needle(&mut probe).unwrap();
            assert_eq!(probe.data, want);
        }
    }

    // A delete-capable read-only volume — every tiered one — takes the in-memory
    // loader's read-write branch, which fails on the same unwritable directory
    // that refused the .sdx. It has to end up read-only rather than offline.
    #[test]
    #[cfg(unix)]
    fn test_delete_capable_volume_falls_all_the_way_back_to_read_only() {
        use std::os::unix::fs::PermissionsExt;

        // root ignores the directory mode, so there is nothing to simulate.
        // SAFETY: `geteuid` takes no arguments, reads no memory and cannot fail.
        if unsafe { libc::geteuid() } == 0 {
            return;
        }

        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();
        {
            let v = make_test_volume(&dir);
            let mut n = Needle {
                id: NeedleId(1),
                cookie: Cookie(0x1234),
                data: b"still-readable".to_vec(),
                data_size: 14,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();
            v.set_read_only_persist(true, true).unwrap();
            v.sync_to_disk().unwrap();
        }

        let set_mode = |path: &std::path::Path, mode: u32| {
            let mut perms = std::fs::metadata(path).unwrap().permissions();
            perms.set_mode(mode);
            std::fs::set_permissions(path, perms).unwrap();
        };
        let idx_path = tmp.path().join("1.idx");
        set_mode(&idx_path, 0o444);
        set_mode(tmp.path(), 0o555);

        let loaded = Volume::new(
            &dir,
            &dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        );
        set_mode(tmp.path(), 0o755);
        set_mode(&idx_path, 0o644);

        let v = loaded.expect("a delete-capable volume must mount without a writable index dir");
        assert!(
            v.no_write_flags().0,
            "with no writer for tombstones, deletes have to be refused outright"
        );
        let mut probe = Needle {
            id: NeedleId(1),
            ..Needle::default()
        };
        v.read_needle(&mut probe).unwrap();
        assert_eq!(probe.data, b"still-readable");
    }

    // Issue #10937: a volume server holding hundreds of thousands of cloud-tiered
    // volumes ran out of descriptors because every one of them pinned its index
    // for the life of the process. A tiered volume must search the on-disk .sdx
    // and hold nothing open while it sits idle.
    #[test]
    fn test_remote_volume_index_is_on_disk_and_holds_no_descriptors() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();

        {
            let v = make_test_volume(dir);
            for i in 1..=4u64 {
                let mut n = Needle {
                    id: NeedleId(i),
                    cookie: Cookie(0x1234),
                    data: format!("needle-{i}").into_bytes(),
                    data_size: format!("needle-{i}").len() as u32,
                    ..Needle::default()
                };
                v.write_needle(&mut n, true, false).unwrap();
            }

            // A writable volume does pin its .idx, which is also what proves the
            // descriptor probe below is looking at something real.
            if let Some(count) = crate::storage::needle_map::file_pool::open_index_fds(tmp.path()) {
                assert!(count > 0, "a writable volume should hold its .idx open");
            }

            let vif = VifVolumeInfo {
                files: vec![VifRemoteFile {
                    backend_type: "s3".to_string(),
                    backend_id: "vif_fd_test".to_string(),
                    key: "remote-key".to_string(),
                    offset: 0,
                    file_size: v.dat_file_size().unwrap(),
                    modified_time: 123,
                    extension: ".dat".to_string(),
                }],
                version: v.version().0 as u32,
                ..VifVolumeInfo::default()
            };
            std::fs::write(
                format!("{}/1.vif", dir),
                serde_json::to_string_pretty(&vif).unwrap(),
            )
            .unwrap();

            let tier_config = crate::remote_storage::s3_tier::S3TierConfig {
                access_key: "access".to_string(),
                secret_key: "secret".to_string(),
                region: "us-east-1".to_string(),
                bucket: "bucket-a".to_string(),
                endpoint: "http://127.0.0.1:1".to_string(),
                storage_class: "STANDARD".to_string(),
                force_path_style: true,
            };
            crate::remote_storage::s3_tier::global_s3_tier_registry()
                .write()
                .unwrap()
                .register(
                    "s3.vif_fd_test".to_string(),
                    crate::remote_storage::s3_tier::S3TierBackend::new(&tier_config),
                );
        }

        let v = Volume::new(
            dir,
            dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        )
        .unwrap();

        assert!(v.has_remote_file());
        let (idx_path, sdx_path) = {
            let io = v.io.read().unwrap();
            let Some(NeedleMap::SortedFile(ref nm)) = io.nm else {
                panic!(
                    "tiered volume should search the on-disk .sdx, got {:?}",
                    io.nm.is_some()
                );
            };
            (
                nm.index_file_name().to_string(),
                nm.db_file_name().to_string(),
            )
        };
        assert!(Path::new(&sdx_path).exists(), "load should build the .sdx");

        let drop_pooled = || {
            crate::storage::needle_map::file_pool::pooled_index_files().discard(&idx_path);
            crate::storage::needle_map::file_pool::pooled_index_files().discard(&sdx_path);
        };

        if crate::storage::needle_map::file_pool::open_index_fds(tmp.path()).is_some() {
            drop_pooled();
            assert_eq!(
                crate::storage::needle_map::file_pool::open_index_fds(tmp.path()),
                Some(0),
                "a loaded tiered volume must hold no .idx/.sdx descriptor"
            );
        }

        // Lookups still resolve, straight off .sdx.
        assert!(
            !v.io
                .read()
                .unwrap()
                .nm
                .as_ref()
                .unwrap()
                .get(NeedleId(3))
                .unwrap()
                .unwrap()
                .size
                .is_deleted()
        );
        assert!(
            v.io.read()
                .unwrap()
                .nm
                .as_ref()
                .unwrap()
                .get(NeedleId(9))
                .unwrap()
                .is_none()
        );

        // Deletes are still allowed on a tiered volume and land in .idx.
        let idx_before = std::fs::metadata(&idx_path).unwrap().len();
        let deleted = v
            .delete_needle(
                &mut Needle {
                    id: NeedleId(3),
                    cookie: Cookie(0x1234),
                    ..Needle::default()
                },
                false,
            )
            .unwrap();
        assert!(deleted.0 > 0);
        assert_eq!(
            std::fs::metadata(&idx_path).unwrap().len(),
            idx_before + NEEDLE_MAP_ENTRY_SIZE as u64,
            "the tombstone must be appended to the .idx tail"
        );
        assert!(
            v.io.read()
                .unwrap()
                .nm
                .as_ref()
                .unwrap()
                .get(NeedleId(3))
                .unwrap()
                .unwrap()
                .size
                .is_deleted()
        );

        if crate::storage::needle_map::file_pool::open_index_fds(tmp.path()).is_some() {
            drop_pooled();
            assert_eq!(
                crate::storage::needle_map::file_pool::open_index_fds(tmp.path()),
                Some(0),
                "reads and deletes must give their borrowed handles back"
            );
        }

        crate::remote_storage::s3_tier::global_s3_tier_registry()
            .write()
            .unwrap()
            .remove("s3.vif_fd_test");
    }

    #[test]
    fn test_set_writable_keeps_remote_delete_only_mode() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        let file_size = v.dat_file_size().unwrap();
        v.update_remote_files(|files| {
            files.push(PbRemoteFile {
                backend_type: "s3".to_string(),
                backend_id: "default".to_string(),
                key: "remote-key".to_string(),
                offset: 0,
                file_size,
                modified_time: 123,
                extension: ".dat".to_string(),
            })
        })
        .unwrap();
        v.set_writable(false).unwrap();

        assert!(v.is_read_only());
        assert!(!v.no_write_flags().0);
        assert!(v.no_write_flags().1);
    }

    // A volume booted with .vif ReadOnly=true used to come back stuck —
    // load_index_inmemory built the CompactNeedleMap without an .idx writer
    // attached, and set_writable only flipped the flag and rewrote .vif.
    // The next put silently skipped the .idx append, so the write landed in
    // memory only and was lost on the next restart.
    #[test]
    fn test_set_writable_reattaches_idx_writer_after_persisted_readonly() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();

        {
            let v = make_test_volume(dir);
            let mut n = Needle {
                id: NeedleId(1),
                cookie: Cookie(1),
                data: b"initial".to_vec(),
                data_size: 7,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();
            v.set_read_only_persist(false, true).unwrap();
            v.sync_to_disk().unwrap();
        }

        let v = Volume::new(
            dir,
            dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        )
        .unwrap();
        assert!(
            v.no_write_flags().0,
            "reloaded volume should be read-only from .vif"
        );
        assert!(
            matches!(v.io.read().unwrap().nm, Some(NeedleMap::SortedFile(_))),
            "read-only load should search the on-disk .sdx"
        );

        v.set_writable(false).unwrap();
        assert!(!v.is_read_only());
        assert!(
            !matches!(v.io.read().unwrap().nm, Some(NeedleMap::SortedFile(_))),
            "set_writable must swap out the read-only map, whose put always fails"
        );
        assert!(
            v.io.read().unwrap().nm.as_ref().unwrap().has_idx_writer(),
            "set_writable must reattach the .idx writer or post-restart writes vanish"
        );

        let mut n = Needle {
            id: NeedleId(2),
            cookie: Cookie(2),
            data: b"after-mark-writable".to_vec(),
            data_size: 19,
            ..Needle::default()
        };
        v.write_needle(&mut n, true, false).unwrap();
        v.sync_to_disk().unwrap();

        // Reload one more time — the .idx must contain the post-mark-writable
        // entry, not just have it in memory.
        drop(v);
        let v = Volume::new(
            dir,
            dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        )
        .unwrap();
        let mut probe = Needle {
            id: NeedleId(2),
            ..Needle::default()
        };
        v.read_needle(&mut probe).unwrap();
        assert_eq!(
            std::str::from_utf8(&probe.data).unwrap(),
            "after-mark-writable"
        );
    }

    // readOnlyCanDelete rejects writes, keeps accepting deletes, and survives
    // a restart.
    #[test]
    fn test_read_only_can_delete_persists_and_keeps_deletes_working() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();

        {
            let v = make_test_volume(dir);
            for id in 1..=2u64 {
                let mut n = Needle {
                    id: NeedleId(id),
                    cookie: Cookie(id as u32),
                    data: b"payload".to_vec(),
                    data_size: 7,
                    ..Needle::default()
                };
                v.write_needle(&mut n, true, false).unwrap();
            }
            v.set_read_only_persist(true, true).unwrap();
            assert!(v.no_write_flags().1);
            assert!(!v.no_write_flags().0);
            assert!(v.is_read_only());

            let err = v
                .write_needle(
                    &mut Needle {
                        id: NeedleId(3),
                        cookie: Cookie(3),
                        data: b"blocked".to_vec(),
                        data_size: 7,
                        ..Needle::default()
                    },
                    true,
                    false,
                )
                .unwrap_err();
            assert!(matches!(err, VolumeError::ReadOnly(_)));

            let deleted = v
                .delete_needle(
                    &mut Needle {
                        id: NeedleId(1),
                        cookie: Cookie(1),
                        ..Needle::default()
                    },
                    false,
                )
                .unwrap();
            assert!(deleted.0 > 0, "deletes must still land");
            v.sync_to_disk().unwrap();
        }

        let v = Volume::new(
            dir,
            dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        )
        .unwrap();
        assert!(v.no_write_flags().1, "state must survive a restart");
        assert!(!v.no_write_flags().0);
        assert!(
            v.io.read().unwrap().nm.as_ref().unwrap().has_idx_writer(),
            "canDelete boot must attach an .idx writer for delete tombstones"
        );

        let err = v
            .write_needle(
                &mut Needle {
                    id: NeedleId(4),
                    cookie: Cookie(4),
                    data: b"blocked".to_vec(),
                    data_size: 7,
                    ..Needle::default()
                },
                true,
                false,
            )
            .unwrap_err();
        assert!(matches!(err, VolumeError::ReadOnly(_)));

        let deleted = v
            .delete_needle(
                &mut Needle {
                    id: NeedleId(2),
                    cookie: Cookie(2),
                    ..Needle::default()
                },
                false,
            )
            .unwrap();
        assert!(deleted.0 > 0, "deletes must still land after restart");

        // downgrading to plain readonly clears the canDelete flag
        v.set_read_only_persist(false, true).unwrap();
        assert!(v.no_write_flags().0);
        assert!(!v.no_write_flags().1);

        // -writable clears the state again.
        v.set_writable(false).unwrap();
        assert!(!v.is_read_only());
        let mut n = Needle {
            id: NeedleId(5),
            cookie: Cookie(5),
            data: b"writable-again".to_vec(),
            data_size: 14,
            ..Needle::default()
        };
        v.write_needle(&mut n, true, false).unwrap();
    }

    // After a restart a canDelete volume is served from .sdx; its deletes must
    // still move the counters volume.deleteEmpty and vacuum read, and land them
    // where the next reload would.
    #[test]
    fn test_read_only_can_delete_counts_deletes_after_restart() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let ids = 1..=3u64;
        {
            let v = make_test_volume(dir);
            for id in ids.clone() {
                let mut n = Needle {
                    id: NeedleId(id),
                    cookie: Cookie(id as u32),
                    data: b"payload".to_vec(),
                    data_size: 7,
                    ..Needle::default()
                };
                v.write_needle(&mut n, true, false).unwrap();
            }
            v.set_read_only_persist(true, true).unwrap();
            v.close();
        }
        let reopen = || {
            Volume::new(
                dir,
                dir,
                VolumeId(1),
                NeedleMapKind::InMemory,
                &VolumeSpec::default(),
            )
            .unwrap()
        };
        let counters = |v: &Volume| {
            (
                v.file_count(),
                v.deleted_count(),
                v.content_size(),
                v.deleted_size(),
            )
        };

        let v = reopen();
        assert!(matches!(
            v.io.read().unwrap().nm,
            Some(NeedleMap::SortedFile(_))
        ));
        for id in ids.clone() {
            v.delete_needle(
                &mut Needle {
                    id: NeedleId(id),
                    cookie: Cookie(id as u32),
                    ..Needle::default()
                },
                false,
            )
            .unwrap();
        }
        let after_deletes = counters(&v);
        assert_eq!(after_deletes.0, 3);
        assert_eq!(
            after_deletes.0, after_deletes.1,
            "an emptied volume must report every file deleted"
        );
        assert_eq!(after_deletes.2, after_deletes.3);
        v.close();
        drop(v);

        let v = reopen();
        assert_eq!(counters(&v), after_deletes);
    }

    // The master's transient canDelete mark arriving after a strict freeze
    // keeps the freeze; a persisted canDelete mark still relaxes it.
    #[test]
    fn test_transient_can_delete_keeps_strict_freeze() {
        let tmp = TempDir::new().unwrap();
        let v = make_test_volume(tmp.path().to_str().unwrap());

        v.set_read_only_persist(false, false).unwrap();
        v.set_read_only_persist(true, false).unwrap();
        assert_eq!(v.no_write_flags(), (true, false));

        v.set_read_only_persist(true, true).unwrap();
        assert_eq!(v.no_write_flags(), (false, true));

        v.set_writable(false).unwrap();
        v.set_read_only_persist(true, false).unwrap();
        assert_eq!(
            v.no_write_flags(),
            (false, true),
            "a transient canDelete mark still applies to a writable volume"
        );

        v.set_read_only_persist(false, false).unwrap();
        assert!(
            !v.set_writable(true).unwrap(),
            "the master's quarantine lift keeps a strict freeze"
        );
        assert_eq!(v.no_write_flags(), (true, false));
        v.set_read_only_persist(true, false).unwrap();
        v.set_read_only_persist(true, true).unwrap();
        assert!(v.set_writable(true).unwrap());
        assert_eq!(v.no_write_flags(), (false, false));
    }

    // Upgrading a volume that booted plain persisted-readonly to canDelete
    // must attach the missing .idx writer, or delete tombstones cannot append.
    #[test]
    fn test_read_only_can_delete_upgrade_after_readonly_boot() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();

        {
            let v = make_test_volume(dir);
            let mut n = Needle {
                id: NeedleId(1),
                cookie: Cookie(1),
                data: b"payload".to_vec(),
                data_size: 7,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();
            v.set_read_only_persist(false, true).unwrap();
            v.sync_to_disk().unwrap();
        }

        let v = Volume::new(
            dir,
            dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        )
        .unwrap();
        assert!(v.no_write_flags().0);
        let err = v
            .delete_needle(
                &mut Needle {
                    id: NeedleId(1),
                    cookie: Cookie(1),
                    ..Needle::default()
                },
                false,
            )
            .unwrap_err();
        assert!(
            matches!(err, VolumeError::ReadOnly(_)),
            "plain readonly must reject deletes"
        );

        v.set_read_only_persist(true, true).unwrap();
        assert!(!v.no_write_flags().0);
        assert!(v.no_write_flags().1);
        assert!(
            v.io.read().unwrap().nm.as_ref().unwrap().has_idx_writer(),
            "upgrade to canDelete must attach the .idx writer"
        );
        let deleted = v
            .delete_needle(
                &mut Needle {
                    id: NeedleId(1),
                    cookie: Cookie(1),
                    ..Needle::default()
                },
                false,
            )
            .unwrap();
        assert!(deleted.0 > 0, "deletes must land once canDelete is set");
    }

    #[test]
    fn test_load_vif_defaults_local_version_and_bytes_offset() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();

        {
            let _v = make_test_volume(dir);
            let vif = VifVolumeInfo::default();
            std::fs::write(
                format!("{}/1.vif", dir),
                serde_json::to_string_pretty(&vif).unwrap(),
            )
            .unwrap();
        }

        let v = Volume::new(
            dir,
            dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        )
        .unwrap();

        assert_eq!(v.volume_info().version, Version::current().0 as u32);
        assert_eq!(v.volume_info().bytes_offset, OFFSET_SIZE as u32);
        assert_eq!(v.version(), Version::current());
    }

    #[test]
    fn test_version_superblock_overrides_vif_version() {
        // Go behavior: after reading the superblock, volumeInfo.Version is set
        // to SuperBlock.Version, overriding whatever was in the .vif file.
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();

        {
            let _v = make_test_volume(dir);
            // Write a .vif with version=2, but the .dat superblock is version=3
            let vif = VifVolumeInfo {
                version: VERSION_2.0 as u32,
                bytes_offset: OFFSET_SIZE as u32,
                ..VifVolumeInfo::default()
            };
            std::fs::write(
                format!("{}/1.vif", dir),
                serde_json::to_string_pretty(&vif).unwrap(),
            )
            .unwrap();
        }

        let v = Volume::new(
            dir,
            dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        )
        .unwrap();

        // Superblock version (3) overrides the .vif version (2)
        assert_eq!(v.volume_info().version, VERSION_3.0 as u32);
        assert_eq!(v.version(), VERSION_3);
    }

    #[test]
    fn test_vif_replication_from_older_releases_still_loads() {
        for (stored, want) in [
            ("0011", "001"),
            ("00a", "010"),
            ("0a01", "010"),
            ("00 a", "010"),
        ] {
            let tmp = TempDir::new().unwrap();
            let dir = tmp.path().to_str().unwrap();
            {
                let _v = Volume::new(
                    dir,
                    dir,
                    VolumeId(1),
                    NeedleMapKind::InMemory,
                    &VolumeSpec {
                        replica_placement: Some(ReplicaPlacement::from_string("010").unwrap()),
                        ..VolumeSpec::default()
                    },
                )
                .unwrap();
            }
            let vif = VifVolumeInfo {
                version: Version::current().0 as u32,
                bytes_offset: OFFSET_SIZE as u32,
                replication: stored.to_string(),
                ..VifVolumeInfo::default()
            };
            std::fs::write(
                format!("{}/1.vif", dir),
                serde_json::to_string_pretty(&vif).unwrap(),
            )
            .unwrap();

            let v = Volume::new(
                dir,
                dir,
                VolumeId(1),
                NeedleMapKind::InMemory,
                &VolumeSpec::default(),
            )
            .unwrap_or_else(|e| panic!("replication {stored:?} in .vif failed to load: {e}"));
            assert_eq!(
                v.super_block().replica_placement.to_string(),
                want,
                "replication {stored:?} in .vif"
            );
        }
    }

    #[test]
    fn test_load_vif_rejects_bytes_offset_mismatch() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();

        {
            let _v = make_test_volume(dir);
            let vif = VifVolumeInfo {
                version: Version::current().0 as u32,
                bytes_offset: (OFFSET_SIZE as u32) + 1,
                ..VifVolumeInfo::default()
            };
            std::fs::write(
                format!("{}/1.vif", dir),
                serde_json::to_string_pretty(&vif).unwrap(),
            )
            .unwrap();
        }

        let result = Volume::new(
            dir,
            dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        );

        match result {
            Ok(_) => panic!("expected bytes_offset mismatch to fail"),
            Err(VolumeError::Io(io_err)) => {
                assert_eq!(io_err.kind(), io::ErrorKind::InvalidData);
                assert!(io_err.to_string().contains("bytes_offset mismatch"));
            }
            Err(other) => panic!("unexpected error: {other:?}"),
        }
    }

    // A directory occupying the .dat path fails open even as root; load must
    // return the error. Mirrors Go's TestLoad_DatOpenFail_NoNilPanic.
    #[test]
    fn test_load_dat_open_fail_returns_error() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();

        {
            let _v = make_test_volume(dir);
        }

        let dat_path = format!("{dir}/1.dat");
        std::fs::remove_file(&dat_path).unwrap();
        std::fs::create_dir(&dat_path).unwrap();

        let result = Volume::new(
            dir,
            dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        );
        assert!(result.is_err(), "unopenable .dat must fail load");
    }

    fn silent_tier_backend() -> (
        std::net::TcpListener,
        Arc<crate::remote_storage::s3_tier::S3TierBackend>,
    ) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let backend = crate::remote_storage::s3_tier::S3TierBackend::new(
            &crate::remote_storage::s3_tier::S3TierConfig {
                access_key: "access".to_string(),
                secret_key: "secret".to_string(),
                region: "us-east-1".to_string(),
                bucket: "bucket-a".to_string(),
                endpoint: format!("http://{}", listener.local_addr().unwrap()),
                storage_class: "STANDARD".to_string(),
                force_path_style: true,
            },
        );
        (listener, Arc::new(backend))
    }

    #[test]
    fn remote_super_block_read_gives_up_on_a_silent_backend_and_skips_it() {
        let name = "s3.super_block_stall_test";
        let (_listener, backend) = silent_tier_backend();
        let silent = RemoteDatFile {
            backend,
            key: "remote-key".to_string(),
            file_size: 1024,
            modified_time: 0,
        };

        let start = Instant::now();
        let err = read_remote_super_block(
            name,
            &silent,
            Duration::from_millis(200),
            Duration::from_secs(3600),
        )
        .unwrap_err();
        assert!(
            matches!(&err, VolumeError::Io(e) if e.kind() == io::ErrorKind::TimedOut),
            "{err:?}"
        );
        assert!(start.elapsed() < Duration::from_secs(5));

        let start = Instant::now();
        assert!(
            read_remote_super_block(
                name,
                &silent,
                Duration::from_secs(30),
                Duration::from_secs(3600)
            )
            .is_err()
        );
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "a stalled backend must not be asked again within the stall period"
        );

        let sb = SuperBlock {
            version: Version::current(),
            ..SuperBlock::default()
        };
        let (endpoint, shutdown_tx) = spawn_fake_s3_server(sb.to_bytes());
        let answering = RemoteDatFile {
            backend: Arc::new(crate::remote_storage::s3_tier::S3TierBackend::new(
                &crate::remote_storage::s3_tier::S3TierConfig {
                    access_key: "access".to_string(),
                    secret_key: "secret".to_string(),
                    region: "us-east-1".to_string(),
                    bucket: "bucket-a".to_string(),
                    endpoint,
                    storage_class: "STANDARD".to_string(),
                    force_path_style: true,
                },
            )),
            key: "remote-key".to_string(),
            file_size: SUPER_BLOCK_SIZE as u64,
            modified_time: 0,
        };
        REMOTE_SUPER_BLOCK_STALLS
            .lock()
            .unwrap()
            .insert(name.to_string(), Instant::now());
        let bytes = read_remote_super_block(
            name,
            &answering,
            Duration::from_secs(10),
            Duration::from_secs(3600),
        )
        .unwrap();
        assert_eq!(
            SuperBlock::from_bytes(&bytes).unwrap().version,
            Version::current()
        );
        assert!(
            !REMOTE_SUPER_BLOCK_STALLS.lock().unwrap().contains_key(name),
            "a successful read clears the stall"
        );
        let _ = shutdown_tx.send(());
    }

    #[test]
    fn remote_volume_loads_without_waiting_on_a_stalled_backend() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let dat_len = {
            let v = make_test_volume(dir);
            v.dat_file_size().unwrap()
        };
        std::fs::remove_file(format!("{}/1.dat", dir)).unwrap();

        let (_listener, backend) = silent_tier_backend();
        let name = "s3.load_stall_test";
        crate::remote_storage::s3_tier::global_s3_tier_registry()
            .write()
            .unwrap()
            .register(name.to_string(), Arc::try_unwrap(backend).ok().unwrap());
        REMOTE_SUPER_BLOCK_STALLS
            .lock()
            .unwrap()
            .insert(name.to_string(), Instant::now() + Duration::from_secs(3600));

        let vif = VifVolumeInfo {
            files: vec![VifRemoteFile {
                backend_type: "s3".to_string(),
                backend_id: "load_stall_test".to_string(),
                key: "remote-key".to_string(),
                offset: 0,
                file_size: dat_len,
                modified_time: 123,
                extension: ".dat".to_string(),
            }],
            version: Version::current().0 as u32,
            replication: "001".to_string(),
            ..VifVolumeInfo::default()
        };
        std::fs::write(
            format!("{}/1.vif", dir),
            serde_json::to_string_pretty(&vif).unwrap(),
        )
        .unwrap();

        let start = Instant::now();
        let v = Volume::new(
            dir,
            dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        )
        .unwrap();
        assert!(start.elapsed() < Duration::from_secs(5));
        assert!(v.has_remote_file());
        assert_eq!(v.version(), Version::current());
        assert_eq!(
            v.super_block.read().unwrap().replica_placement,
            ReplicaPlacement::from_string("001").unwrap()
        );

        crate::remote_storage::s3_tier::global_s3_tier_registry()
            .write()
            .unwrap()
            .remove(name);
        REMOTE_SUPER_BLOCK_STALLS.lock().unwrap().remove(name);
    }

    #[test]
    fn remote_volume_load_skips_idx_repair_on_a_stalled_backend() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let dat_len = {
            let v = make_test_volume(dir);
            for i in 1..=3u64 {
                let mut n = Needle {
                    id: NeedleId(i),
                    cookie: Cookie(0x1234),
                    data: format!("needle-{i}").into_bytes(),
                    data_size: format!("needle-{i}").len() as u32,
                    ..Needle::default()
                };
                v.write_needle(&mut n, true, false).unwrap();
            }
            v.dat_file_size().unwrap()
        };
        std::fs::remove_file(format!("{}/1.dat", dir)).unwrap();
        let idx_path = format!("{}/1.idx", dir);
        crate::storage::volume_idx_repair::tests::clobber_idx_head(&idx_path, &[4, 5]);
        let idx_before = std::fs::read(&idx_path).unwrap();

        let (_listener, backend) = silent_tier_backend();
        let name = "s3.idx_repair_stall_test";
        crate::remote_storage::s3_tier::global_s3_tier_registry()
            .write()
            .unwrap()
            .register(name.to_string(), Arc::try_unwrap(backend).ok().unwrap());
        REMOTE_SUPER_BLOCK_STALLS
            .lock()
            .unwrap()
            .insert(name.to_string(), Instant::now() + Duration::from_secs(3600));

        let vif = VifVolumeInfo {
            files: vec![VifRemoteFile {
                backend_type: "s3".to_string(),
                backend_id: "idx_repair_stall_test".to_string(),
                key: "remote-key".to_string(),
                offset: 0,
                file_size: dat_len,
                modified_time: 123,
                extension: ".dat".to_string(),
            }],
            version: Version::current().0 as u32,
            ..VifVolumeInfo::default()
        };
        std::fs::write(
            format!("{}/1.vif", dir),
            serde_json::to_string_pretty(&vif).unwrap(),
        )
        .unwrap();

        let start = Instant::now();
        let v = Volume::new(
            dir,
            dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        )
        .unwrap();
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "the load waited on the stalled backend"
        );
        assert!(v.has_remote_file());
        drop(v);
        assert_eq!(
            std::fs::read(&idx_path).unwrap(),
            idx_before,
            "the repair ran against an unreachable backend"
        );

        crate::remote_storage::s3_tier::global_s3_tier_registry()
            .write()
            .unwrap()
            .remove(name);
        REMOTE_SUPER_BLOCK_STALLS.lock().unwrap().remove(name);
    }

    #[test]
    fn test_remote_only_volume_load_reads_from_tier_backend() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();

        let dat_bytes = {
            let v = make_test_volume(dir);
            let mut n = Needle {
                id: NeedleId(7),
                cookie: Cookie(0x7788),
                data: b"remote-only".to_vec(),
                data_size: 11,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();
            v.sync_to_disk().unwrap();
            std::fs::read(v.file_name(".dat")).unwrap()
        };

        let dat_path = format!("{}/1.dat", dir);
        std::fs::remove_file(&dat_path).unwrap();

        let (endpoint, shutdown_tx) = spawn_fake_s3_server(dat_bytes.clone());
        // Use a test-specific backend_id to avoid racing with other tests
        // that share the global registry.  Never call clear() — only
        // register/remove our own entries.
        let tier_config = crate::remote_storage::s3_tier::S3TierConfig {
            access_key: "access".to_string(),
            secret_key: "secret".to_string(),
            region: "us-east-1".to_string(),
            bucket: "bucket-a".to_string(),
            endpoint,
            storage_class: "STANDARD".to_string(),
            force_path_style: true,
        };
        {
            let mut registry = crate::remote_storage::s3_tier::global_s3_tier_registry()
                .write()
                .unwrap();
            registry.register(
                "s3.remote_only_rw".to_string(),
                crate::remote_storage::s3_tier::S3TierBackend::new(&tier_config),
            );
        }

        let vif = VifVolumeInfo {
            files: vec![VifRemoteFile {
                backend_type: "s3".to_string(),
                backend_id: "remote_only_rw".to_string(),
                key: "remote-key".to_string(),
                offset: 0,
                file_size: dat_bytes.len() as u64,
                modified_time: 123,
                extension: ".dat".to_string(),
            }],
            version: Version::current().0 as u32,
            bytes_offset: OFFSET_SIZE as u32,
            dat_file_size: dat_bytes.len() as i64,
            ..VifVolumeInfo::default()
        };
        std::fs::write(
            format!("{}/1.vif", dir),
            serde_json::to_string_pretty(&vif).unwrap(),
        )
        .unwrap();

        let v = Volume::new(
            dir,
            dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        )
        .unwrap();

        assert!(v.has_remote_file());
        assert!(v.io.read().unwrap().dat_file.is_none());
        assert!(v.remote_dat_file().is_some());

        let mut n = Needle {
            id: NeedleId(7),
            ..Needle::default()
        };
        let size = v.read_needle(&mut n).unwrap();
        assert_eq!(size, 11);
        assert_eq!(n.data, b"remote-only");

        let mut meta = Needle {
            id: NeedleId(7),
            ..Needle::default()
        };
        let mut plan = v.needle_read_plan(NeedleId(7), false).unwrap();
        plan.read_meta(&mut meta).unwrap();
        let info = plan.into_stream_info(&meta);
        assert!(matches!(info.source, NeedleStreamSource::Remote(_)));
        let mut streamed = vec![0u8; info.data_size as usize];
        info.source
            .read_exact_at(&mut streamed, info.data_file_offset)
            .unwrap();
        assert_eq!(streamed, b"remote-only");
        assert_eq!(meta.data_size, 11);

        let _ = shutdown_tx.send(());
        crate::remote_storage::s3_tier::global_s3_tier_registry()
            .write()
            .unwrap()
            .remove("s3.remote_only_rw");
    }

    /// Volume destroy removes .vif alongside the primary data files.
    #[test]
    fn test_destroy_removes_vif() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();

        let v = make_test_volume(dir);
        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(1),
            data: b"test".to_vec(),
            data_size: 4,
            ..Needle::default()
        };
        v.write_needle(&mut n, true, false).unwrap();

        // Write a .vif file (as EC encode would)
        let vif_path = format!("{}/1.vif", dir);
        std::fs::write(&vif_path, r#"{"version":3}"#).unwrap();
        assert!(std::path::Path::new(&vif_path).exists());

        // .dat and .idx should exist
        let dat_path = format!("{}/1.dat", dir);
        let idx_path = format!("{}/1.idx", dir);
        assert!(std::path::Path::new(&dat_path).exists());
        assert!(std::path::Path::new(&idx_path).exists());

        // Destroy the volume
        v.destroy(false, false, false).unwrap();

        // .dat and .idx should be gone
        assert!(
            !std::path::Path::new(&dat_path).exists(),
            ".dat should be removed"
        );
        assert!(
            !std::path::Path::new(&idx_path).exists(),
            ".idx should be removed"
        );

        assert!(
            !std::path::Path::new(&vif_path).exists(),
            ".vif should be removed"
        );
    }

    /// Volume destroy with separate idx directory must clean up both dirs and .vif.
    #[test]
    fn test_destroy_with_separate_idx_dir() {
        let dat_tmp = TempDir::new().unwrap();
        let idx_tmp = TempDir::new().unwrap();
        let dat_dir = dat_tmp.path().to_str().unwrap();
        let idx_dir = idx_tmp.path().to_str().unwrap();

        let v = Volume::new(
            dat_dir,
            idx_dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        )
        .unwrap();

        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(1),
            data: b"hello".to_vec(),
            data_size: 5,
            ..Needle::default()
        };
        v.write_needle(&mut n, true, false).unwrap();

        // Write .vif in data dir (as EC encode would)
        let vif_path = format!("{}/1.vif", dat_dir);
        std::fs::write(&vif_path, r#"{"version":3}"#).unwrap();

        let dat_path = format!("{}/1.dat", dat_dir);
        let idx_path = format!("{}/1.idx", idx_dir);
        assert!(std::path::Path::new(&dat_path).exists());
        assert!(std::path::Path::new(&idx_path).exists());

        v.destroy(false, false, false).unwrap();

        assert!(
            !std::path::Path::new(&dat_path).exists(),
            ".dat removed from data dir"
        );
        assert!(
            !std::path::Path::new(&idx_path).exists(),
            ".idx removed from idx dir"
        );
        assert!(
            !std::path::Path::new(&vif_path).exists(),
            ".vif removed from data dir"
        );
    }

    /// When an EC volume for the same id has a sealed .ecx on the same disk, the
    /// .vif is shared with it and must survive the regular volume's deletion.
    #[test]
    fn test_destroy_keeps_vif_when_ec_coexists() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();

        let v = make_test_volume(dir);
        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(1),
            data: b"test".to_vec(),
            data_size: 4,
            ..Needle::default()
        };
        v.write_needle(&mut n, true, false).unwrap();

        let vif_path = format!("{}/1.vif", dir);
        std::fs::write(&vif_path, r#"{"version":3}"#).unwrap();
        // A sealed .ecx marks a coexisting EC volume for the same id.
        let ecx_path = format!("{}/1.ecx", dir);
        std::fs::write(&ecx_path, b"ec-index").unwrap();

        v.destroy(false, false, false).unwrap();

        let dat_path = format!("{}/1.dat", dir);
        let idx_path = format!("{}/1.idx", dir);
        assert!(!std::path::Path::new(&dat_path).exists(), ".dat removed");
        assert!(!std::path::Path::new(&idx_path).exists(), ".idx removed");
        assert!(
            std::path::Path::new(&vif_path).exists(),
            ".vif kept: shared with the coexisting EC volume"
        );
        assert!(
            std::path::Path::new(&ecx_path).exists(),
            ".ecx is an EC sidecar, never touched here"
        );
    }

    /// A crash after the .idx/.dat were consumed but before the .cpx->.idx
    /// rename committed leaves only .cpd + .cpx + .cpc. reconcile_compact_state
    /// must roll the swap FORWARD and produce a loadable, writable volume
    /// holding the compacted needle count.
    #[test]
    fn test_reconcile_roll_forward_marker_only() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        for i in 1..=6u64 {
            let mut n = Needle {
                id: NeedleId(i),
                cookie: Cookie(i as u32),
                data: format!("data-{}", i).into_bytes(),
                data_size: format!("data-{}", i).len() as u32,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();
        }
        for id in [2u64, 5u64] {
            let mut del = Needle {
                id: NeedleId(id),
                cookie: Cookie(id as u32),
                ..Needle::default()
            };
            v.delete_needle(&mut del, false).unwrap();
        }
        let expected_live = v.file_count() - v.deleted_count();

        v.compact_by_index(0, 0, |_| true).unwrap();
        v.close();

        let cpd = v.file_name(".cpd");
        let cpx = v.file_name(".cpx");
        let cpc = v.file_name(".cpc");
        let dat = v.file_name(".dat");
        let idx = v.file_name(".idx");
        assert!(Path::new(&cpd).exists());
        assert!(Path::new(&cpx).exists());

        // Simulate the mid-commit crash: original .dat/.idx are gone and only
        // the compacted temp files plus the commit marker survive.
        fs::remove_file(&dat).unwrap();
        fs::remove_file(&idx).unwrap();
        let _ = fs::remove_dir_all(v.file_name(".ldb"));
        fs::write(&cpc, b"").unwrap();

        v.reconcile_compact_state().unwrap();

        assert!(!Path::new(&cpd).exists(), ".cpd consumed by roll-forward");
        assert!(!Path::new(&cpx).exists(), ".cpx consumed by roll-forward");
        assert!(!Path::new(&cpc).exists(), ".cpc cleared after swap");
        assert!(Path::new(&dat).exists(), ".dat restored by roll-forward");
        assert!(Path::new(&idx).exists(), ".idx restored by roll-forward");

        // The rolled-forward files must load as a writable volume with the
        // compacted needle count.
        let reloaded = make_test_volume(dir);
        assert!(!reloaded.is_read_only(), "rolled-forward volume read-only");
        assert_eq!(
            reloaded.file_count(),
            expected_live,
            "rolled-forward volume needle count"
        );
    }

    /// A crash after both renames leaves only the marker; the previous
    /// generation's .rdb/.ldb must still go before the marker does.
    #[test]
    fn test_reconcile_marker_after_both_renames_drops_stale_indexes() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);
        v.close();

        fs::write(v.file_name(".rdb"), b"stale").unwrap();
        for ext in [".ldb", ".cpldb"] {
            fs::create_dir(v.file_name(ext)).unwrap();
            fs::write(format!("{}/LOG", v.file_name(ext)), b"stale").unwrap();
        }
        fs::write(v.file_name(".cpc"), b"").unwrap();

        v.reconcile_compact_state().unwrap();

        for ext in [".cpc", ".rdb", ".ldb", ".cpldb"] {
            assert!(!Path::new(&v.file_name(ext)).exists(), "{} kept", ext);
        }
        for ext in [".dat", ".idx"] {
            assert!(Path::new(&v.file_name(ext)).exists(), "{} removed", ext);
        }
    }

    #[test]
    fn test_commit_compact_keeps_serving_when_stale_index_stays() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut v = make_test_volume(dir);
        write_test_needle(&mut v, 1, b"data");
        v.compact_by_index(0, 0, |_| true).unwrap();
        // a directory cannot be unlinked as a file
        fs::create_dir(v.file_name(".rdb")).unwrap();

        assert!(v.commit_compact().is_err());
        assert!(!Path::new(&v.file_name(".cpc")).exists());
        let read = |v: &Volume| {
            let mut n = Needle {
                id: NeedleId(1),
                ..Needle::default()
            };
            v.read_needle(&mut n).unwrap();
            n.data
        };
        assert_eq!(read(&v), b"data");

        fs::remove_dir(v.file_name(".rdb")).unwrap();
        v.commit_compact().unwrap();
        assert_eq!(read(&v), b"data");
    }

    /// A commit that fails after it closed the files leaves a volume that serves
    /// again once the cause is gone, without a restart.
    #[test]
    fn test_volume_reopens_after_failed_vacuum_commit() {
        for kind in [NeedleMapKind::InMemory, NeedleMapKind::Redb] {
            let tmp = TempDir::new().unwrap();
            let dir = tmp.path().to_str().unwrap();
            let mut v = Volume::new(dir, dir, VolumeId(1), kind, &VolumeSpec::default()).unwrap();
            for id in 1..=3 {
                write_test_needle(&mut v, id, b"data");
            }
            let needle = |id: u64| Needle {
                id: NeedleId(id),
                cookie: Cookie(0x12345678),
                ..Needle::default()
            };
            v.delete_needle(&mut needle(1), false).unwrap();
            v.compact_by_index(0, 0, |_| true).unwrap();
            // the commit marker cannot be written
            fs::create_dir(v.file_name(".cpc")).unwrap();
            let v = Arc::new(v);
            assert!(v.commit_compact().is_err());
            assert!(matches!(
                v.read_needle(&mut needle(3)),
                Err(VolumeError::NoIndex(_))
            ));

            v.reopen_after_failed_commit();
            fs::remove_dir(v.file_name(".cpc")).unwrap();

            let deadline = Instant::now() + Duration::from_secs(10);
            while v.read_needle(&mut needle(3)).is_err() {
                assert!(Instant::now() < deadline, "{kind:?}: still closed");
                std::thread::sleep(Duration::from_millis(20));
            }
            assert!(v.read_needle(&mut needle(1)).is_err());
            v.read_needle(&mut needle(2)).unwrap();
            let mut added = Needle {
                data: b"more".to_vec(),
                data_size: 4,
                ..needle(4)
            };
            v.write_needle(&mut added, true, false).unwrap();
            v.read_needle(&mut needle(4)).unwrap();
            assert!(!v.is_compacting());
        }
    }

    /// The load of a read-only volume opens the index before the .dat. One that fails
    /// in between leaves no volume that passes for loaded.
    #[test]
    fn test_read_only_volume_reopens_after_failed_reload() {
        const ID: VolumeId = VolumeId(9187);
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let spec = VolumeSpec::default();
        let mut v = Volume::new(dir, dir, ID, NeedleMapKind::InMemory, &spec).unwrap();
        write_test_needle(&mut v, 1, b"data");
        v.set_read_only_persist(false, true).unwrap();
        v.compact_by_index(0, 0, |_| true).unwrap();
        let (cpd, kept) = (v.file_name(".cpd"), v.file_name(".kept"));
        let _hook = commit_swap_hook::register(ID, {
            let kept = kept.clone();
            move || {
                fs::copy(&cpd, &kept).unwrap();
                fs::write(&cpd, [0xff; 64]).unwrap(); // no super block
            }
        });
        let v = Arc::new(v);
        assert!(v.commit_compact().is_err());
        assert!(v.io.read().unwrap().nm.is_none());

        fs::rename(&kept, v.file_name(".dat")).unwrap();
        v.reopen_after_failed_commit();

        let mut needle = Needle {
            id: NeedleId(1),
            ..Needle::default()
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        while v.read_needle(&mut needle).is_err() {
            assert!(Instant::now() < deadline, "still closed");
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(needle.data, b"data");
        assert!(v.is_read_only());
    }

    /// With no .cpc marker, leftover .cpd/.cpx are an abandoned generation;
    /// reconcile must roll BACK by deleting them and leave the live .dat/.idx.
    #[test]
    fn test_reconcile_roll_back_no_marker() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        for i in 1..=4u64 {
            let mut n = Needle {
                id: NeedleId(i),
                cookie: Cookie(i as u32),
                data: format!("data-{}", i).into_bytes(),
                data_size: format!("data-{}", i).len() as u32,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();
        }
        v.compact_by_index(0, 0, |_| true).unwrap();

        let cpd = v.file_name(".cpd");
        let cpx = v.file_name(".cpx");
        let dat = v.file_name(".dat");
        let idx = v.file_name(".idx");
        assert!(Path::new(&cpd).exists());
        assert!(Path::new(&cpx).exists());
        // No .cpc marker exists.
        let cpldb = v.file_name(".cpldb");
        fs::create_dir(&cpldb).unwrap();

        v.reconcile_compact_state().unwrap();

        assert!(!Path::new(&cpldb).exists(), ".cpldb rolled back");
        assert!(!Path::new(&cpd).exists(), ".cpd rolled back");
        assert!(!Path::new(&cpx).exists(), ".cpx rolled back");
        assert!(Path::new(&dat).exists(), "live .dat kept");
        assert!(Path::new(&idx).exists(), "live .idx kept");
    }

    /// apply_compact_swap must abort without touching the live .dat/.idx when
    /// the .cpd/.cpx temp files are missing (a stale or duplicate commit).
    #[test]
    fn test_apply_compact_swap_missing_temp_files_preserves_live() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);

        for i in 1..=3u64 {
            let mut n = Needle {
                id: NeedleId(i),
                cookie: Cookie(i as u32),
                data: format!("data-{}", i).into_bytes(),
                data_size: format!("data-{}", i).len() as u32,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();
        }
        v.sync_to_disk().unwrap();

        let dat = v.file_name(".dat");
        let idx = v.file_name(".idx");
        let dat_len_before = fs::metadata(&dat).unwrap().len();

        // No .cpd/.cpx present: the swap must refuse.
        assert!(
            v.apply_compact_swap().is_err(),
            "swap should error when .cpd/.cpx are missing"
        );
        assert!(Path::new(&dat).exists(), "live .dat preserved");
        assert!(Path::new(&idx).exists(), "live .idx preserved");
        assert_eq!(
            fs::metadata(&dat).unwrap().len(),
            dat_len_before,
            "live .dat unchanged"
        );
    }

    /// A commit that finds no .cpd/.cpx (another vacuum already committed
    /// them) must leave the volume loaded and writable.
    #[test]
    fn test_commit_compact_without_temp_files_keeps_volume_loaded() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let v = make_test_volume(dir);
        let needle = |i: u64| Needle {
            id: NeedleId(i),
            cookie: Cookie(i as u32),
            data: format!("data-{}", i).into_bytes(),
            data_size: format!("data-{}", i).len() as u32,
            ..Needle::default()
        };
        for i in 1..=3u64 {
            v.write_needle(&mut needle(i), true, false).unwrap();
        }
        v.compact_by_index(0, 0, |_| true).unwrap();
        v.commit_compact().unwrap();

        assert!(v.commit_compact().is_err());
        assert!(!Path::new(&v.file_name(".cpc")).exists());
        v.write_needle(&mut needle(4), true, false).unwrap();
        let mut n1 = Needle {
            id: NeedleId(1),
            ..Needle::default()
        };
        v.read_needle(&mut n1).unwrap();
        assert_eq!(n1.data, b"data-1");
    }

    /// A directory it may write and search but not read: the commit closes the
    /// needle map before the marker's directory sync, so that sync must not
    /// fail the commit and strand the volume without its files.
    #[cfg(unix)]
    #[test]
    fn test_commit_compact_in_unreadable_directory_keeps_volume_loaded() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let set_mode =
            |mode| fs::set_permissions(tmp.path(), fs::Permissions::from_mode(mode)).unwrap();
        set_mode(0o300);
        let readable = File::open(tmp.path()).is_ok();
        set_mode(0o755);
        if readable {
            // Root opens it regardless; nothing to test.
            return;
        }
        let v = make_test_volume(dir);
        let needle = |i: u64| Needle {
            id: NeedleId(i),
            cookie: Cookie(i as u32),
            data: format!("data-{}", i).into_bytes(),
            data_size: format!("data-{}", i).len() as u32,
            ..Needle::default()
        };
        for i in 1..=3u64 {
            v.write_needle(&mut needle(i), true, false).unwrap();
        }
        v.compact_by_index(0, 0, |_| true).unwrap();

        set_mode(0o300);
        let committed = v.commit_compact();
        set_mode(0o755);

        committed.unwrap();
        assert!(!Path::new(&v.file_name(".cpc")).exists());
        let mut n1 = Needle {
            id: NeedleId(1),
            ..Needle::default()
        };
        v.read_needle(&mut n1).unwrap();
        assert_eq!(n1.data, b"data-1");
    }

    #[test]
    fn test_load_vif_reads_the_old_format_destroy_time() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        {
            let _v = make_test_volume(dir);
            std::fs::write(
                format!("{}/1.vif", dir),
                format!(
                    r#"{{"files":[],"version":3,"replication":"000","BytesOffset":{},"datFileSize":"0","DestroyTime":"4102444800","readOnly":true}}"#,
                    OFFSET_SIZE
                ),
            )
            .unwrap();
        }

        let v = Volume::new(
            dir,
            dir,
            VolumeId(1),
            NeedleMapKind::InMemory,
            &VolumeSpec::default(),
        )
        .unwrap();

        assert_eq!(v.volume_info().expire_at_sec, 4102444800);
        assert!(v.volume_info().read_only);
    }
}
