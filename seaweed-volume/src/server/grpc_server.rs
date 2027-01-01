//! gRPC service implementation for the volume server.
//!
//! Implements the VolumeServer trait generated from volume_server.proto.
//! 48 RPCs: core volume operations are fully implemented, streaming and
//! EC operations are stubbed with appropriate error messages.

use std::ops::ControlFlow;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use tokio_stream::Stream;
use tonic::{Request, Response, Status, Streaming};

use crate::pb::filer_pb;
use crate::pb::master_pb;
use crate::pb::volume_server_pb;
use crate::pb::volume_server_pb::volume_server_server::VolumeServer;
use crate::storage::erasure_coding::ec_bitrot;
use crate::storage::erasure_coding::ec_shard::{ShardId, shard_id_try_from};
use crate::storage::erasure_coding::ecj_merge::EcjIdDecoder;
use crate::storage::needle::needle::{self, Needle};
use crate::storage::types::*;
use crate::storage::volume::{
    PREALLOCATE_SUPPORTED, VolumeSpec, allocated_file_size, preallocate_file,
};
use crate::storage::volume::{TailPosition, TailSearch, Volume, VolumeError};

use super::disk_io;
use super::grpc_client::{
    GrpcDialOptions, VolumeServerGrpcClient, connect_channel, connect_channel_guarded,
    filer_client, master_client, volume_server_client,
};
use super::store_ec::{ec_journals, journal_delete};
use super::volume_server::VolumeServerState;

type BoxStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

/// Map a numeric `VolumeScrubMode` to its proto enum name, matching Go's
/// `req.GetMode().String()` used for the Prometheus `mode` label.
fn scrub_mode_label(mode: i32) -> &'static str {
    match mode {
        0 => "UNKNOWN",
        1 => "INDEX",
        2 => "FULL",
        3 => "LOCAL",
        4 => "CHECKSUM",
        5 => "READS",
        _ => "UNKNOWN",
    }
}

/// Maps a failed EC shard copy to a bounded reason label. Errors from the
/// source arrive as gRPC text, so it matches messages. Mirrors Go's
/// ecShardCopyFailureReason.
fn ec_shard_copy_failure_reason(status: &Status) -> &'static str {
    use crate::metrics as m;
    let code = status.code();
    let msg = status.message().to_lowercase();
    if msg.contains(".ecx is 0 bytes") {
        m::EC_SHARD_COPY_EMPTY_INDEX
    } else if code == tonic::Code::ResourceExhausted || msg.contains("no space left") {
        m::EC_SHARD_COPY_NO_SPACE
    } else if code == tonic::Code::DeadlineExceeded
        || msg.contains("deadline exceeded")
        || msg.contains("deadlineexceeded")
        || msg.contains("deadline expired")
        || msg.contains("deadline has elapsed")
        || msg.contains("timeout")
        || msg.contains("timed out")
    {
        m::EC_SHARD_COPY_TIMEOUT
    } else if code == tonic::Code::NotFound || msg.contains("not found") || msg.contains("notfound")
    {
        m::EC_SHARD_COPY_SOURCE_NOT_FOUND
    } else if msg.contains("input/output error") {
        m::EC_SHARD_COPY_IO_ERROR
    } else {
        m::EC_SHARD_COPY_OTHER
    }
}

/// Go formats the id in decimal; fs.verify matches the "needle not found " prefix.
fn needle_not_found(needle_id: NeedleId) -> Status {
    Status::not_found(format!("needle not found {}", needle_id.0))
}

/// The disks holding `shard_id` of `vid`.
fn ec_shard_disks(
    store: &crate::storage::store::Store,
    vid: VolumeId,
    shard_id: ShardId,
) -> Vec<usize> {
    store
        .locations
        .iter()
        .enumerate()
        .filter(|(_, loc)| {
            loc.find_ec_volume(vid)
                .is_some_and(|ecv| ecv.has_shard(shard_id))
        })
        .map(|(disk, _)| disk)
        .collect()
}

/// Mirrors Go's `isNotLeaderErr`: the master returns raft's NotLeaderError,
/// which arrives as an Unknown-status message.
fn is_not_leader_status(e: &Status) -> bool {
    e.message().contains("Not current leader")
}

/// A gRPC error that still carries the ids of shards the rebuild wrote before
/// failing. The Go shell pulls VolumeEcShardsRebuildResponse out of the status
/// details so its deferred cleanup keeps the copies the rebuild regenerated
/// in place instead of deleting them as orphans — a plain error drops the
/// response holding them. `details` is the serialized google.rpc.Status that
/// the grpc-status-details-bin trailer carries.
fn status_internal_with_rebuild_ids(message: String, rebuilt_shard_ids: &[u32]) -> Status {
    #[derive(Clone, PartialEq, prost::Message)]
    struct RpcStatus {
        #[prost(int32, tag = "1")]
        code: i32,
        #[prost(string, tag = "2")]
        message: String,
        #[prost(message, repeated, tag = "3")]
        details: Vec<prost_types::Any>,
    }
    use prost::Message;
    let resp = volume_server_pb::VolumeEcShardsRebuildResponse {
        rebuilt_shard_ids: rebuilt_shard_ids.to_vec(),
    };
    let status = RpcStatus {
        code: tonic::Code::Internal as i32,
        message: message.clone(),
        details: vec![prost_types::Any {
            type_url: "type.googleapis.com/volume_server_pb.VolumeEcShardsRebuildResponse"
                .to_string(),
            value: resp.encode_to_vec(),
        }],
    };
    Status::with_details(
        tonic::Code::Internal,
        message,
        status.encode_to_vec().into(),
    )
}

/// Deadline from the caller's `grpc-timeout` header (TimeoutValue +
/// H|M|S|m|u|n unit, per the gRPC-over-HTTP2 spec). Tonic's GrpcTimeout layer
/// drops an over-deadline handler future anyway; parsing it here lets a queued
/// vacuum commit refuse politely instead of being dropped mid-wait.
fn grpc_timeout_deadline<T>(request: &Request<T>) -> Option<tokio::time::Instant> {
    let value = request.metadata().get("grpc-timeout")?.to_str().ok()?;
    let (digits, unit) = value.split_at(value.len().checked_sub(1)?);
    if digits.len() > 8 {
        return None;
    }
    let n: u64 = digits.parse().ok()?;
    let dur = match unit {
        "H" => std::time::Duration::from_secs(n * 60 * 60),
        "M" => std::time::Duration::from_secs(n * 60),
        "S" => std::time::Duration::from_secs(n),
        "m" => std::time::Duration::from_millis(n),
        "u" => std::time::Duration::from_micros(n),
        "n" => std::time::Duration::from_nanos(n),
        _ => return None,
    };
    Some(tokio::time::Instant::now() + dur)
}

fn unix_now_seconds() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as f64)
        .unwrap_or(0.0)
}

/// Record scrub metrics. `broken_shards` is `Some` only for EC scrubs so the
/// shard-failures family stays untouched on regular volume scrubs (matching Go).
/// How a scrub reacts to a volume that is not in the store when its turn comes.
///
/// Nothing is held across the scan, so the volume set is free to change under a
/// node-wide scrub: the heartbeat drops a volume that reported an I/O error and
/// expires an EC volume whose destroy time passed, and a delete or an unmount
/// can land between any two volumes. Failing there would discard every result
/// gathered so far and leave every later volume unscrubbed.
///
/// `Some(status)` means fail the request; `None` means skip this volume and
/// keep going. A volume the caller NAMED is always the former — that one is a
/// caller mistake, not a concurrent change, and callers match on the message.
fn scrub_vanished_volume(explicit: bool, kind: &str, vid: VolumeId) -> Option<Status> {
    if explicit {
        return Some(Status::not_found(format!(
            "{} id {} not found",
            kind, vid.0
        )));
    }
    tracing::info!(
        volume_id = vid.0,
        "scrub: {} {} is no longer mounted, skipping",
        kind,
        vid.0
    );
    None
}

/// How a scrub reacts to a `spawn_blocking` scan that failed to join.
///
/// The scan runs on the blocking pool, so a panic in it reaches the loop as a
/// `JoinError` instead of unwinding here. Propagating it would discard every
/// volume already scanned AND skip `emit_scrub_metrics`: a panic scrubbing one
/// volume would hide real corruption found on the others and leave the
/// staleness alert firing with nothing recorded to explain it. Record it
/// against this volume and let the loop finish, the same way `scrub_volumes`
/// treats a per-volume scrub error.
///
/// A panic is evidence about the volume, so it counts as broken. A join error
/// from runtime shutdown is not -- the volume was never scanned, and counting
/// it would put a false corruption into SCRUB_VOLUME_FAILURES.
fn record_scrub_join_failure(
    e: &tokio::task::JoinError,
    vid: VolumeId,
    what: &str,
    broken_volume_ids: &mut Vec<u32>,
    details: &mut Vec<String>,
) {
    if e.is_panic() {
        tracing::error!(
            volume_id = vid.0,
            "scrub: {} task for EC volume {} panicked: {}",
            what,
            vid.0,
            e
        );
        broken_volume_ids.push(vid.0);
        details.push(format!("ecvol {}: {} task panicked: {}", vid.0, what, e));
    } else {
        tracing::info!(
            volume_id = vid.0,
            "scrub: {} task for EC volume {} was cancelled, skipping",
            what,
            vid.0
        );
        details.push(format!("ecvol {}: {} task cancelled; skipped", vid.0, what));
    }
}

fn emit_scrub_metrics(mode: i32, broken_volumes: usize, broken_shards: Option<usize>) {
    let mode_label = scrub_mode_label(mode);
    crate::metrics::SCRUB_LAST_TIME_SECONDS
        .with_label_values(&[mode_label])
        .set(unix_now_seconds());
    crate::metrics::SCRUB_VOLUME_FAILURES
        .with_label_values(&[mode_label])
        .inc_by(broken_volumes as u64);
    if let Some(n) = broken_shards {
        crate::metrics::SCRUB_SHARD_FAILURES
            .with_label_values(&[mode_label])
            .inc_by(n as u64);
    }
}

/// Persist VolumeServerState to a state.pb file (matches Go's State.save).
fn save_state_file(
    path: &str,
    state: &volume_server_pb::VolumeServerState,
) -> Result<(), std::io::Error> {
    if path.is_empty() {
        return Ok(());
    }
    use prost::Message;
    let buf = state.encode_to_vec();
    // Written beside it first: a write in place that is cut short loses the state.
    let tmp = format!("{}.tmp", path);
    let saved = std::fs::File::create(&tmp)
        .and_then(|mut f| {
            std::io::Write::write_all(&mut f, &buf)?;
            f.sync_all()
        })
        .and_then(|()| std::fs::rename(&tmp, path));
    if let Err(e) = saved {
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    if let Err(e) = crate::storage::volume::fsync_dir(path) {
        tracing::warn!("store state in {}: {}", path, e);
    }
    Ok(())
}

/// Load VolumeServerState from a state.pb file (matches Go's State.Load).
pub fn load_state_file(path: &str) -> Option<volume_server_pb::VolumeServerState> {
    if path.is_empty() || !std::path::Path::new(path).exists() {
        return None;
    }
    let data = std::fs::read(path).ok()?;
    use prost::Message;
    volume_server_pb::VolumeServerState::decode(data.as_slice()).ok()
}

/// One disk location's stake in an EC volume, as seen by the rebuild handler.
struct LocInfo {
    dir: String,
    idx_dir: String,
    shard_count: usize,
    has_ecx: bool,
}

/// Picks the location a rebuild should write into — the one holding an `.ecx`
/// and the most shards — and returns every other directory it may have to read
/// from. Shards are only half of what the rebuild needs: a split
/// `-dir`/`-dir.idx` layout keeps `.ecx`/`.ecj`/`.vif` with the INDEX, and on a
/// multi-disk server the chosen disk may hold nothing but shards while this
/// volume's `.vif` or generation-0 `.ecsum` sits on a sibling. Miss those and
/// the layout resolution falls back to 10+4 with the legacy striping and
/// reconstructs through the wrong matrix, so both directories of every other
/// location are listed. The rebuild's own two are passed separately by the
/// caller and dropped here, along with empties and duplicates.
///
/// Returns `None` when no location holds an `.ecx`, i.e. there is nothing to
/// rebuild from.
fn select_rebuild_location(loc_infos: &[LocInfo]) -> Option<(usize, Vec<String>)> {
    let mut rebuild_loc_idx: Option<usize> = None;
    let mut other_dirs: Vec<String> = Vec::new();

    for (i, info) in loc_infos.iter().enumerate() {
        let better = info.has_ecx
            && rebuild_loc_idx.is_none_or(|prev| info.shard_count > loc_infos[prev].shard_count);
        if better {
            if let Some(prev) = rebuild_loc_idx {
                other_dirs.push(loc_infos[prev].dir.clone());
                other_dirs.push(loc_infos[prev].idx_dir.clone());
            }
            rebuild_loc_idx = Some(i);
        } else {
            other_dirs.push(info.dir.clone());
            other_dirs.push(info.idx_dir.clone());
        }
    }

    let rebuild_loc_idx = rebuild_loc_idx?;
    let rebuild_dir = &loc_infos[rebuild_loc_idx].dir;
    let rebuild_idx_dir = &loc_infos[rebuild_loc_idx].idx_dir;
    other_dirs.retain(|d| !d.is_empty() && d != rebuild_dir && d != rebuild_idx_dir);
    other_dirs.sort();
    other_dirs.dedup();

    Some((rebuild_loc_idx, other_dirs))
}

struct WriteThrottler {
    bytes_per_second: i64,
    last_size_counter: i64,
    last_size_check_time: std::time::Instant,
}

impl WriteThrottler {
    fn new(bytes_per_second: i64) -> Self {
        Self {
            bytes_per_second,
            last_size_counter: 0,
            last_size_check_time: std::time::Instant::now(),
        }
    }

    async fn maybe_slowdown(&mut self, delta: i64) {
        if self.bytes_per_second <= 0 {
            return;
        }

        self.last_size_counter += delta;
        let elapsed = self.last_size_check_time.elapsed();
        if elapsed <= std::time::Duration::from_millis(100) {
            return;
        }

        let over_limit_bytes = self.last_size_counter - self.bytes_per_second / 10;
        if over_limit_bytes > 0 {
            let over_ratio = over_limit_bytes as f64 / self.bytes_per_second as f64;
            let sleep_time = std::time::Duration::from_millis((over_ratio * 1000.0) as u64);
            if !sleep_time.is_zero() {
                tokio::time::sleep(sleep_time).await;
            }
        }

        self.last_size_counter = 0;
        self.last_size_check_time = std::time::Instant::now();
    }
}

struct MasterVolumeInfo {
    volume_id: VolumeId,
    collection: String,
    replica_placement: u8,
    ttl: u32,
    disk_type: String,
    ip: String,
    port: u16,
}

pub struct VolumeGrpcService {
    pub state: Arc<VolumeServerState>,
}

impl VolumeGrpcService {
    fn store_read(&self) -> std::sync::RwLockReadGuard<'_, crate::storage::store::Store> {
        self.state.store.read().unwrap_or_else(|e| {
            tracing::warn!("recovering poisoned store read lock");
            e.into_inner()
        })
    }
    /// Verifies the gRPC caller is allowed to invoke a destructive admin
    /// operation. Mirrors the Go side's checkGrpcAdminAuth: an empty
    /// whitelist accepts everyone (insecure-by-default for tests and
    /// upgrades), a populated whitelist accepts only matching peer IPs.
    ///
    /// `remote_addr()` on a real gRPC connection always yields the peer's
    /// SocketAddr; if it is somehow None we deny, matching "if we don't
    /// know who the caller is, refuse."
    fn check_grpc_admin_auth<T>(&self, request: &Request<T>) -> Result<(), Status> {
        // Mirror Go's `if vs.guard == nil { return nil }`: with no whitelist and
        // no signing key, write security is inactive and every caller is allowed.
        // Real gRPC connections always carry peer info, so requiring it below only
        // affects in-process callers (tests, upgrades) once a control is enabled.
        if !self.state.guard.read().unwrap().is_write_active() {
            return Ok(());
        }
        let remote = match request.remote_addr() {
            Some(addr) => addr,
            None => {
                tracing::warn!("gRPC admin auth failed: no peer info");
                return Err(Status::permission_denied("no peer info"));
            }
        };
        let host = remote.ip().to_string();
        let guard = self.state.guard.read().unwrap();
        if !guard.check_whitelist(&host) {
            tracing::warn!(
                "gRPC admin auth failed: {} is not whitelisted (remote: {})",
                host,
                remote,
            );
            return Err(Status::permission_denied(format!("not authorized: {host}")));
        }
        Ok(())
    }

    async fn notify_master_volume_readonly(
        &self,
        info: &MasterVolumeInfo,
        is_readonly: bool,
        can_delete: bool,
    ) -> Result<(), Status> {
        // VolumeMarkReadonly mutates raft-replicated master topology, so it must
        // reach the leader the heartbeat confirmed. On "Not current leader",
        // ask the seed masters who leads and retry there — mirrors Go's
        // notifyMasterVolumeReadonly.
        let master_url = self.state.current_master().await;
        if master_url.is_empty() {
            if !self.state.has_master {
                return Ok(());
            }
            return Err(Status::unavailable("no master leader known"));
        }
        match self
            .volume_mark_readonly_on_master(&master_url, info, is_readonly, can_delete)
            .await
        {
            Err(e) if is_not_leader_status(&e) => {
                let leader = super::heartbeat::lookup_leader_from_peers(
                    &self.state.master_urls,
                    self.state.outgoing_grpc_tls.as_ref(),
                )
                .await
                .ok_or_else(|| {
                    Status::unavailable(format!(
                        "master {} rejected mark-readonly and no peer named a leader",
                        master_url
                    ))
                })?;
                self.volume_mark_readonly_on_master(&leader, info, is_readonly, can_delete)
                    .await
            }
            result => result,
        }
    }

    async fn volume_mark_readonly_on_master(
        &self,
        master_url: &str,
        info: &MasterVolumeInfo,
        is_readonly: bool,
        can_delete: bool,
    ) -> Result<(), Status> {
        let grpc_addr = parse_grpc_address(master_url).map_err(|e| {
            Status::internal(format!("invalid master address {}: {}", master_url, e))
        })?;
        let channel = connect_channel(
            &grpc_addr,
            self.state.outgoing_grpc_tls.as_ref(),
            GrpcDialOptions::long(),
        )
        .await
        .map_err(|e| Status::internal(format!("connect to master {}: {}", master_url, e)))?;
        let mut client = master_client(channel);
        client
            .volume_mark_readonly(master_pb::VolumeMarkReadonlyRequest {
                ip: info.ip.clone(),
                port: info.port as u32,
                volume_id: info.volume_id.0,
                collection: info.collection.clone(),
                replica_placement: info.replica_placement as u32,
                ttl: info.ttl,
                disk_type: info.disk_type.clone(),
                is_readonly,
                can_delete: is_readonly.then_some(can_delete),
                ..Default::default()
            })
            .await
            .map_err(|e| {
                Status::internal(format!(
                    "set volume {} readonly={} on master {}: {}",
                    info.volume_id, is_readonly, master_url, e
                ))
            })?;
        Ok(())
    }

    /// Shared helper matching Go's `makeVolumeReadonly(ctx, v, canDelete, persist)`.
    /// Not gated on maintenance mode: marking a volume readonly only restricts a
    /// server that is already meant to be read-only, and it is the first step of
    /// moving a volume off a server under evacuation (issue #11066).
    /// 1. Notify master (readonly=true)
    /// 2. Mark local volume readonly
    /// 3. Notify master again (cover heartbeat race)
    async fn make_volume_readonly(
        &self,
        vid: VolumeId,
        can_delete: bool,
        persist: bool,
    ) -> Result<(), Status> {
        let info = {
            let store = self.state.store.read().unwrap();
            let (loc_idx, vol) = store
                .find_volume(vid)
                .ok_or_else(|| Status::not_found(format!("volume {} not found", vid)))?;
            MasterVolumeInfo {
                volume_id: vid,
                collection: vol.collection.clone(),
                replica_placement: vol.super_block().replica_placement.to_byte(),
                ttl: vol.super_block().ttl.to_u32(),
                disk_type: store.locations[loc_idx].disk_type.to_string(),
                ip: store.ip.clone(),
                port: store.port,
            }
        };

        // Step 1: stop master from redirecting traffic here
        self.notify_master_volume_readonly(&info, true, can_delete)
            .await?;

        // Step 2: mark local volume readonly; Go's MarkVolumeReadonly errors
        // when the volume left the store during the step-1 master round trip.
        let vol = {
            let store = self.state.store.read().unwrap();
            store
                .find_volume(vid)
                .map(|(_, v)| v)
                .ok_or_else(|| Status::not_found(format!("volume {} not found", vid)))?
        };
        // set_read_only_persist waits out the volume's leased readers; that
        // wait must not hold a store guard. A detached handle fails closed.
        vol.set_read_only_persist(can_delete, persist)
            .map_err(|e| match e {
                crate::storage::volume::VolumeError::NotFound => {
                    Status::not_found(format!("volume {} not found", vid))
                }
                e => Status::from(e),
            })?;
        self.state.volume_state_notify.notify_one();

        // Step 3: notify master again to cover heartbeat race
        self.notify_master_volume_readonly(&info, true, can_delete)
            .await?;
        Ok(())
    }

    /// The scrub loop over an already-resolved volume list.
    ///
    /// Split out of `scrub_volume` so a test can hand it a list containing an
    /// id that is not in the store: listing and lookup read the same map under
    /// the same lock, so nothing outside can make an id vanish between them.
    async fn scrub_volumes(
        &self,
        req: &volume_server_pb::ScrubVolumeRequest,
        vids: Vec<VolumeId>,
        explicit: bool,
    ) -> Result<Response<volume_server_pb::ScrubVolumeResponse>, Status> {
        let mode = req.mode;
        let mut total_volumes: u64 = 0;
        let mut total_files: u64 = 0;
        let mut broken_volume_ids: Vec<u32> = Vec::new();
        let mut details: Vec<String> = Vec::new();
        let mut broken_needles: Vec<volume_server_pb::BrokenNeedle> = Vec::new();
        let mut broken_vols: Vec<(Arc<Volume>, u64)> = Vec::new();

        // Scrub phase. The scan of a large volume takes minutes, so it runs on the
        // blocking pool and without the store guard: once a writer waits for that,
        // every later reader queues behind it, and the node stops serving and
        // heart-beating.
        for vid in &vids {
            // Resolved for each iteration; the volume set can legitimately change
            // between volumes.
            let found = self.state.store.read().unwrap().find_volume(*vid);
            let Some((_, vol)) = found else {
                if let Some(status) = scrub_vanished_volume(explicit, "volume", *vid) {
                    return Err(status);
                }
                continue;
            };
            // read apart from the scan, so that it is known when the scan panics
            let Some(generation) = Self::load_generation_of(&vol).await else {
                continue; // the runtime shuts down
            };
            let scanned = vol.clone();
            let scan = tokio::task::spawn_blocking(move || {
                // INDEX mode (1) calls scrub_index; FULL (2) and LOCAL (3) call scrub
                let mut damaged = Vec::new();
                let mut result = if mode == 1 {
                    scanned.scrub_index()
                } else {
                    scanned.scrub_needles().map(|(files, broken, needles)| {
                        damaged = needles;
                        (files, broken)
                    })
                };
                // why some or all needles may be damaged without being named
                let mut unknown = None;
                damaged.retain(|needle| {
                    scanned.reads_record_of(needle).unwrap_or_else(|e| {
                        unknown = Some(e);
                        false
                    })
                });
                if mode != 1
                    && let Some(e) = scanned.unavailable_error()
                {
                    // Every read fails there, whatever the records are like: none is named
                    // as damaged. This comes after the reads above.
                    unknown = Some(e);
                    damaged.clear();
                }
                if let Some(e) = unknown
                    && let Ok((files, broken)) = &mut result
                {
                    *files = 0; // none counts as good
                    broken.push(e.to_string());
                }
                (result, damaged)
            });
            let (scrub_result, damaged) = match scan.await {
                Ok(done) => done,
                Err(e) if e.is_panic() => {
                    let e = VolumeError::Io(std::io::Error::other(e));
                    (Err(e), Vec::new())
                }
                Err(_) => continue, // the runtime shuts down
            };
            if !matches!(&scrub_result, Ok((_, broken)) if broken.is_empty())
                && !self.has_files_of(&vol, generation).await
            {
                // what was found is not of the files that are here now
                details.push(format!(
                    "volume {} was vacuumed, unmounted or replaced during the scrub; skipped",
                    vid.0
                ));
                continue;
            }
            total_volumes += 1;
            broken_needles.extend(damaged.iter().map(|needle| volume_server_pb::BrokenNeedle {
                volume_id: vid.0,
                needle_id: needle.id.0,
                size: needle.size.0,
            }));

            match scrub_result {
                Ok((files, broken)) => {
                    total_files += files;
                    if !broken.is_empty() {
                        broken_vols.push((vol.clone(), generation));
                        broken_volume_ids.push(vid.0);
                        for msg in broken {
                            details.push(format!("vol {}: {}", vid.0, msg));
                        }
                    }
                }
                Err(e) => {
                    // no needle was read: total_files leaves them out, as in Go
                    broken_vols.push((vol.clone(), generation));
                    broken_volume_ids.push(vid.0);
                    details.push(format!("vol {}: scrub error: {}", vid.0, e));
                }
            }
        }

        // Match Go: if mark_broken_volumes_readonly, call makeVolumeReadonly on each broken volume.
        // Collect errors via errors.Join semantics (return joined error if any fail).
        let mut errs: Vec<String> = Vec::new();
        if req.mark_broken_volumes_readonly {
            for (vol, generation) in &broken_vols {
                let vid = &vol.id;
                // the scrub of the volumes after it can have taken hours
                if !self.has_files_of(vol, *generation).await {
                    details.push(format!(
                        "volume {} was vacuumed, unmounted or replaced after its scrub; not marked read-only",
                        vid.0
                    ));
                    continue;
                }
                match self.make_volume_readonly(*vid, false, true).await {
                    Ok(()) => {
                        details.push(format!("volume {} is now read-only", vid.0));
                    }
                    // The volume was scrubbed, found broken, and then removed —
                    // the same concurrent teardown the scrub loop tolerates, one
                    // step later. There is nothing left to mark read-only, and
                    // failing here would throw away the whole scrub report. Go
                    // never reaches this at all: it passes makeVolumeReadonly the
                    // *storage.Volume it already holds, so a volume that left the
                    // store is still addressable there.
                    Err(e) if e.code() == tonic::Code::NotFound => {
                        tracing::info!(
                            volume_id = vid.0,
                            "scrub: volume {} vanished before mark-readonly, skipping",
                            vid.0
                        );
                        details.push(format!(
                            "volume {} vanished before mark-readonly; skipped",
                            vid.0
                        ));
                    }
                    Err(e) => {
                        errs.push(e.message().to_string());
                        details.push(e.message().to_string());
                    }
                }
            }
        }

        // Record metrics before the post-scrub error check so scrub failures are
        // persisted even when a follow-up admin action (mark-readonly) fails.
        emit_scrub_metrics(mode, broken_vols.len(), None);

        if !errs.is_empty() {
            return Err(Status::internal(errs.join("\n")));
        }

        Ok(Response::new(volume_server_pb::ScrubVolumeResponse {
            total_volumes,
            total_files,
            broken_volume_ids,
            details,
            broken_needles,
        }))
    }

    /// Whether the volume is still mounted with the files that it had at that load
    /// generation. Mirrors Go's hasFilesOf.
    async fn has_files_of(&self, vol: &Arc<Volume>, generation: u64) -> bool {
        let now = self.state.store.read().unwrap().find_volume(vol.id);
        if !now.is_some_and(|(_, now)| Arc::ptr_eq(&now, vol)) {
            return false;
        }
        Self::load_generation_of(vol).await == Some(generation)
    }

    /// Off the async runtime, since it waits for a vacuum that is replacing the files.
    async fn load_generation_of(vol: &Arc<Volume>) -> Option<u64> {
        let vol = vol.clone();
        tokio::task::spawn_blocking(move || vol.load_generation())
            .await
            .ok()
    }

    /// The EC scrub loop over an already-resolved volume list. Same split, and
    /// same vanished-volume rule, as `scrub_volumes` — see its comment.
    async fn scrub_ec_volumes(
        &self,
        req: &volume_server_pb::ScrubEcVolumeRequest,
        vids: Vec<VolumeId>,
        explicit: bool,
    ) -> Result<Response<volume_server_pb::ScrubEcVolumeResponse>, Status> {
        let mode = req.mode;
        let force_deleted_needles_check = req.force_deleted_needles_check;
        let mut total_volumes: u64 = 0;
        let mut total_files: u64 = 0;
        let mut broken_volume_ids: Vec<u32> = Vec::new();
        let mut broken_shard_infos: Vec<volume_server_pb::EcShardInfo> = Vec::new();
        let mut details: Vec<String> = Vec::new();

        for vid in vids {
            match mode {
                1 => {
                    // INDEX mode: check ecx index integrity only, no shard verification.
                    // Same shape as the CHECKSUM arm below: snapshot, release
                    // the store lock, then walk the index.
                    let Some(plan) = ({
                        let store = self.state.store.read().unwrap();
                        store.find_ec_volume(vid).map(|ecv| ecv.scrub_index_plan())
                    }) else {
                        if let Some(status) = scrub_vanished_volume(explicit, "EC volume", vid) {
                            return Err(status);
                        }
                        continue;
                    };
                    // Counted as attempted BEFORE the join, so a failed join
                    // cannot silently shrink total_volumes.
                    total_volumes += 1;
                    let (count, errs) = match tokio::task::spawn_blocking(move || plan.run()).await
                    {
                        Ok(v) => v,
                        Err(e) => {
                            record_scrub_join_failure(
                                &e,
                                vid,
                                "index scrub",
                                &mut broken_volume_ids,
                                &mut details,
                            );
                            continue;
                        }
                    };
                    total_files += count;
                    if !errs.is_empty() {
                        broken_volume_ids.push(vid.0);
                        for msg in errs {
                            details.push(format!("ecvol {}: {}", vid.0, msg));
                        }
                    }
                }
                2 | 5 => {
                    // FULL/READS: Go-parity per-needle local+remote walk, PLUS a TEMPORARY
                    // local Reed-Solomon parity check. The needle walk only reads
                    // DATA-shard intervals of LIVE needles, so on its own it can't
                    // catch silent bitrot in a PARITY shard or an unwalked cold
                    // region. Go closes that gap with a separate CHECKSUM mode over
                    // .ecsum, which Rust does not have yet; running both here is a
                    // deliberate divergence from Go FULL to preserve coverage. Drop
                    // verify_ec_shards from this arm once mode 4 (CHECKSUM) lands.
                    //
                    // The RS recompute needs every shard, so only run it when this
                    // node holds all data+parity shards (single-node EC); on a
                    // distributed layout it would report every non-local shard as
                    // missing. The shards need not share one disk: `verify_ec_shards`
                    // takes a directory per shard id, so a reconciled volume split
                    // across this node's disks still qualifies.
                    // Snapshot under a brief lock; release before await.
                    let Some((
                        dirs,
                        collection,
                        data_shards,
                        parity_shards,
                        all_local,
                        skipped,
                        encode_ts_ns,
                    )) = ({
                        let store = self.state.store.read().unwrap();
                        let runtimes = store.find_all_ec_volumes(vid);
                        crate::storage::erasure_coding::ec_volume::merge_ec_runtimes(&runtimes).map(
                            |m| {
                                let total =
                                    (m.anchor.data_shards + m.anchor.parity_shards) as usize;
                                let dirs: Vec<Option<String>> = (0..total)
                                    .map(|id| {
                                        m.slots
                                            .get(id)
                                            .copied()
                                            .flatten()
                                            .map(|(owner, _)| owner.dir.clone())
                                    })
                                    .collect();
                                let all_local = dirs.iter().all(|d| d.is_some());
                                (
                                    dirs,
                                    m.anchor.collection.clone(),
                                    m.anchor.data_shards as usize,
                                    m.anchor.parity_shards as usize,
                                    all_local,
                                    m.skipped,
                                    m.anchor.encode_ts_ns,
                                )
                            },
                        )
                    })
                    else {
                        if let Some(status) = scrub_vanished_volume(explicit, "EC volume", vid) {
                            return Err(status);
                        }
                        continue;
                    };
                    total_volumes += 1;

                    // (1) Per-needle local+remote walk (Go ScrubEcVolume parity).
                    let (files, mut shard_infos, mut errs) =
                        crate::server::store_ec::scrub_ec_volume_distributed(
                            &self.state,
                            vid,
                            encode_ts_ns,
                            force_deleted_needles_check,
                            mode == 5,
                        )
                        .await;
                    total_files += files as u64;

                    errs.extend(skipped);

                    // (2) Local parity check, gated on all-shards-local. Blocking RS
                    // verify -> spawn_blocking; inputs are owned, no lock held.
                    if all_local {
                        let collection_pc = collection.clone();
                        let dirs_pc = dirs;
                        let join = tokio::task::spawn_blocking(move || {
                            crate::storage::erasure_coding::ec_encoder::verify_ec_shards(
                                &dirs_pc,
                                &collection_pc,
                                vid,
                                data_shards,
                                parity_shards,
                            )
                        })
                        .await;
                        // Unlike the other arms this must NOT `continue`: the
                        // needle walk above already produced findings for this
                        // volume, and dropping them here would recreate the bug
                        // this handles, one scope down. So a panic becomes an
                        // error for the volume, and a cancellation -- which
                        // spawn_blocking only reports when the runtime is going
                        // down, so this response is unlikely to reach anyone --
                        // records in details that the parity half did not run
                        // rather than inventing a corruption for it.
                        let (parity_broken, parity_details) = match join {
                            Ok(r) => r.unwrap_or_else(|e| {
                                (Vec::new(), vec![format!("verify_ec_shards: {}", e)])
                            }),
                            Err(e) if e.is_panic() => (
                                Vec::new(),
                                vec![format!("verify_ec_shards task panicked: {}", e)],
                            ),
                            Err(e) => {
                                details.push(format!(
                                    "ecvol {}: verify_ec_shards task cancelled; parity check skipped ({})",
                                    vid.0, e
                                ));
                                (Vec::new(), Vec::new())
                            }
                        };

                        let mut seen: std::collections::HashSet<u32> =
                            shard_infos.iter().map(|s| s.shard_id).collect();
                        for sid in parity_broken {
                            if seen.insert(sid) {
                                shard_infos.push(volume_server_pb::EcShardInfo {
                                    shard_id: sid,
                                    collection: collection.clone(),
                                    volume_id: vid.0,
                                    ..Default::default()
                                });
                            }
                        }
                        shard_infos.sort_by_key(|s| s.shard_id);
                        errs.extend(parity_details);
                    }

                    if !errs.is_empty() || !shard_infos.is_empty() {
                        broken_volume_ids.push(vid.0);
                        broken_shard_infos.extend(shard_infos);
                        for msg in errs {
                            details.push(format!("ecvol {}: {}", vid.0, msg));
                        }
                    }
                }
                3 => {
                    // LOCAL: verify each needle against the locally-held shards.
                    // Snapshot under a brief lock, then walk with the lock
                    // RELEASED: this reads every local needle's bytes, which
                    // under the guard stalls the node. See EcChecksumScrubPlan.
                    let Some(plan) = ({
                        let store = self.state.store.read().unwrap();
                        // Every disk holding this vid, not just the first: a
                        // reconciled volume's shards are split across runtimes.
                        crate::storage::erasure_coding::ec_volume::EcLocalScrubPlan::for_volumes(
                            &store.find_all_ec_volumes(vid),
                        )
                    }) else {
                        if let Some(status) = scrub_vanished_volume(explicit, "EC volume", vid) {
                            return Err(status);
                        }
                        continue;
                    };
                    total_volumes += 1;
                    // Synchronous CPU + file I/O: keep it off the async workers.
                    let (files, shard_infos, errs) =
                        match tokio::task::spawn_blocking(move || plan.run()).await {
                            Ok(v) => v,
                            Err(e) => {
                                record_scrub_join_failure(
                                    &e,
                                    vid,
                                    "local scrub",
                                    &mut broken_volume_ids,
                                    &mut details,
                                );
                                continue;
                            }
                        };
                    total_files += files;
                    if !errs.is_empty() || !shard_infos.is_empty() {
                        broken_volume_ids.push(vid.0);
                        broken_shard_infos.extend(shard_infos);
                        for msg in errs {
                            details.push(format!("ecvol {}: {}", vid.0, msg));
                        }
                    }
                }
                4 => {
                    // CHECKSUM: verify each local shard's raw bytes against the
                    // bitrot checksum sidecar, exercising cold parity shards.
                    // Read-only. Mirrors Go's v.ChecksumScrub().
                    // Snapshot under a brief lock, then verify with the lock
                    // RELEASED: this reads every byte of every local shard, which
                    // under the guard stalls the node. See EcChecksumScrubPlan.
                    let Some((plan, collection)) = ({
                        let store = self.state.store.read().unwrap();
                        let runtimes = store.find_all_ec_volumes(vid);
                        let collection = runtimes.first().map(|ecv| ecv.collection.clone());
                        crate::storage::erasure_coding::ec_volume::EcChecksumScrubPlan::for_volumes(
                            &runtimes,
                        )
                        .zip(collection)
                    }) else {
                        if let Some(status) = scrub_vanished_volume(explicit, "EC volume", vid) {
                            return Err(status);
                        }
                        continue;
                    };
                    total_volumes += 1;
                    // Synchronous CPU + file I/O: keep it off the async workers.
                    // `plan.run()`'s first return is blocks scanned, not a file
                    // count — Go discards it (`_, shardInfos, serrs = v.ChecksumScrub()`)
                    // so TotalFiles stays a needle/file count and is not inflated
                    // by the block count.
                    let (_blocks_scanned, broken, errs) =
                        match tokio::task::spawn_blocking(move || plan.run()).await {
                            Ok(v) => v,
                            Err(e) => {
                                record_scrub_join_failure(
                                    &e,
                                    vid,
                                    "checksum scrub",
                                    &mut broken_volume_ids,
                                    &mut details,
                                );
                                continue;
                            }
                        };
                    if !errs.is_empty() || !broken.is_empty() {
                        broken_volume_ids.push(vid.0);
                        for b in broken {
                            broken_shard_infos.push(volume_server_pb::EcShardInfo {
                                volume_id: vid.0,
                                collection: collection.clone(),
                                shard_id: b,
                                ..Default::default()
                            });
                        }
                        for msg in errs {
                            details.push(format!("ecvol {}: {}", vid.0, msg));
                        }
                    }
                }
                _ => unreachable!(), // validated above
            }
        }

        emit_scrub_metrics(
            mode,
            broken_volume_ids.len(),
            Some(broken_shard_infos.len()),
        );

        Ok(Response::new(volume_server_pb::ScrubEcVolumeResponse {
            total_volumes,
            total_files,
            broken_volume_ids,
            broken_shard_infos,
            details,
        }))
    }
}

/// The .dat of a tier-down until it is renamed into place. Dropping removes what
/// a failed download left.
struct StagedDat(String);

impl Drop for StagedDat {
    fn drop(&mut self) {
        if let Err(e) = std::fs::remove_file(&self.0)
            && e.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!("could not remove the incomplete download {}: {}", self.0, e);
        }
    }
}

/// Keeps `vid` in `tier_moves_in_flight` for one tier move, including the
/// transfer the handler spawns. Dropping releases the claim; the handlers drop
/// it before sending the result, which can wait on a slow reader. A copy of
/// the volume refuses while the claim is held, and the claim refuses while a
/// copy is in flight: a tier-down replaces the .dat a copy would own.
struct TierMoveClaim {
    state: Arc<VolumeServerState>,
    vid: VolumeId,
}

impl TierMoveClaim {
    fn try_new(state: &Arc<VolumeServerState>, vid: VolumeId) -> Result<Self, Status> {
        // Inserted under the copy lock, so a copy that claims after this one
        // sees the tier move when it checks.
        let copies = state
            .volume_copies_in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if copies.contains(&vid) {
            return Err(Status::unavailable(format!(
                "volume {} is being copied",
                vid
            )));
        }
        if state
            .tier_moves_in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(vid)
        {
            Ok(Self {
                state: state.clone(),
                vid,
            })
        } else {
            Err(Status::unavailable(format!(
                "volume {} tier move already in progress",
                vid
            )))
        }
    }
}

impl Drop for TierMoveClaim {
    fn drop(&mut self) {
        self.state
            .tier_moves_in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.vid);
    }
}

struct EcDecodeClaim<'a>(&'a VolumeServerState, VolumeId);

impl Drop for EcDecodeClaim<'_> {
    fn drop(&mut self) {
        self.0
            .ec_decodes_in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.1);
    }
}

/// Keeps `vid` in `ec_decode_tail` while the decode publishes .idx and
/// compacts; local .ecj appenders wait that span out rather than commit a
/// delete the rebuilt index would miss. Dropping — including on panic —
/// lifts the marker and wakes the waiters.
struct EcDecodeTailGuard<'a>(&'a VolumeServerState, VolumeId);

impl Drop for EcDecodeTailGuard<'_> {
    fn drop(&mut self) {
        self.0
            .ec_decode_tail
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.1);
        self.0.ec_decode_tail_notify.notify_waiters();
    }
}

/// Keeps `vid` in `volume_copies_in_flight` for the life of one VolumeCopy,
/// including the spawned transfer the handler hands off. A second copy of
/// the same volume can pass the existing-volume snapshot before this one
/// mounts and then clear or overwrite files this copy still owns, so it
/// fails fast instead. Dropping — including on panic — releases the claim.
struct VolumeCopyClaim {
    state: Arc<VolumeServerState>,
    vid: VolumeId,
}

impl VolumeCopyClaim {
    fn try_new(state: &Arc<VolumeServerState>, vid: VolumeId) -> Result<Self, Status> {
        if state
            .volume_copies_in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(vid)
        {
            Ok(Self {
                state: state.clone(),
                vid,
            })
        } else {
            Err(Status::unavailable(format!(
                "volume {} copy already in progress",
                vid
            )))
        }
    }
}

impl Drop for VolumeCopyClaim {
    fn drop(&mut self) {
        self.state
            .volume_copies_in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.vid);
    }
}

/// Claims `vid` for a handler that registers or remounts a volume, refusing
/// while a copy holds the destination files (Go's "volume %d is being
/// copied" on AllocateVolume and adoptStagedVolume).
fn claim_volume_against_copy(
    state: &Arc<VolumeServerState>,
    vid: VolumeId,
) -> Result<VolumeCopyClaim, Status> {
    VolumeCopyClaim::try_new(state, vid)
        .map_err(|_| Status::unavailable(format!("volume {} is being copied", vid)))
}

/// Refuses a handler while a copy of `vid` is in flight. Callers hold the store
/// write lock, so this cannot lose to the copy's claim and its snapshot of the
/// store.
fn refuse_during_copy(state: &VolumeServerState, vid: VolumeId) -> Result<(), Status> {
    if state
        .volume_copies_in_flight
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .contains(&vid)
    {
        return Err(Status::unavailable(format!(
            "volume {} is being copied",
            vid
        )));
    }
    Ok(())
}

/// Whether `vid`'s .ecj appends must wait for the decode publishing tail.
/// Only meaningful read under the volume's journal lock: a decode claims the
/// tail before it takes that lock for its catch-up, so membership tested
/// before acquiring it is stale by commit time.
pub(crate) fn ec_decode_tail_contains(state: &VolumeServerState, vid: VolumeId) -> bool {
    state
        .ec_decode_tail
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .contains(&vid)
}

/// Blocks a local .ecj append until `vid` leaves `ec_decode_tail`. Mirrors
/// Go's `EcVolume.ecjFileAccessLock`: decode holds it across journal
/// catch-up, .idx publication and compaction, so no committed delete falls
/// between the last catch_up and the .cpd/.cpx swap. Async wait — the
/// caller holds no lock while sleeping, so decode can never be deadlocked
/// by the append it is delaying.
pub(crate) async fn wait_ec_decode_tail(state: &Arc<VolumeServerState>, vid: VolumeId) {
    loop {
        let notified = state.ec_decode_tail_notify.notified();
        tokio::pin!(notified);
        // Register before testing the set so a tail that ends between the
        // check and the await still wakes us.
        notified.as_mut().enable();
        let in_tail = state
            .ec_decode_tail
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&vid);
        if !in_tail {
            return;
        }
        notified.await;
    }
}

impl VolumeGrpcService {
    async fn batch_delete_files(
        self,
        req: volume_server_pb::BatchDeleteRequest,
    ) -> volume_server_pb::BatchDeleteResponse {
        let mut results = Vec::new();
        let mut replica_errs: std::collections::HashMap<u32, Result<(), String>> =
            std::collections::HashMap::new();

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        for fid_str in &req.file_ids {
            let file_id = match needle::FileId::parse(fid_str) {
                Ok(fid) => fid,
                Err(e) => {
                    results.push(volume_server_pb::DeleteResult {
                        file_id: fid_str.clone(),
                        status: 400, // Bad Request
                        error: e,
                        size: 0,
                        version: 0,
                    });
                    continue;
                }
            };

            let vid = file_id.volume_id.0;
            if !req.skip_replica_check && !replica_errs.contains_key(&vid) {
                let checked =
                    crate::server::handlers::check_delete_replicas(&self.state, vid).await;
                replica_errs.insert(vid, checked);
            }
            if let Some(Err(e)) = replica_errs.get(&vid) {
                results.push(volume_server_pb::DeleteResult {
                    file_id: fid_str.clone(),
                    status: 503,
                    error: e.clone(),
                    size: 0,
                    version: 0,
                });
                continue;
            }

            let mut n = Needle {
                id: file_id.key,
                cookie: file_id.cookie,
                ..Needle::default()
            };

            // Check if this is an EC volume
            let is_ec_volume = {
                let store = self.state.store.read().unwrap();
                store.has_ec_volume(file_id.volume_id)
            };

            // EC volumes read even when skipping: Go's DeleteEcShardNeedle
            // does, and its ErrorDeleted is what turns a repeat delete into 304.
            if !req.skip_cookie_check || is_ec_volume {
                let original_cookie = n.cookie;
                if !is_ec_volume {
                    use crate::server::handlers::read_for_delete;
                    let vol = {
                        let store = self.state.store.read().unwrap();
                        store.find_volume(file_id.volume_id).map(|(_, v)| v)
                    };
                    let mut found = read_for_delete(vol.as_ref(), &mut n, None).await;
                    let refused = matches!(&found, Err(e) if e.is_refused());
                    if !refused
                        && (found.is_err() || n.cookie != original_cookie)
                        && let Some(vol) = &vol
                    {
                        // a refused delete must not cancel a write that can still land
                        if let Err(e) = vol.check_deletable() {
                            results.push(volume_server_pb::DeleteResult {
                                file_id: fid_str.clone(),
                                status: 500,
                                error: e.to_string(),
                                size: 0,
                                version: 0,
                            });
                            continue;
                        }
                        // the write this delete undoes can still be queued here
                        let undo = Some((file_id.key, original_cookie));
                        found = read_for_delete(Some(vol), &mut n, undo).await;
                    }
                    match found {
                        Ok(_) => {}
                        Err(e) => {
                            results.push(volume_server_pb::DeleteResult {
                                file_id: fid_str.clone(),
                                status: 404,
                                error: e.to_string(),
                                size: 0,
                                version: 0,
                            });
                            continue;
                        }
                    }
                } else {
                    use crate::server::store_ec::EcMiss;
                    let mut read = crate::server::store_ec::read_ec_shard_needle_or_miss(
                        &self.state,
                        file_id.volume_id,
                        n.id,
                    )
                    .await;
                    if matches!(read, Ok(Err(EcMiss::Deleted)))
                        && let Err(e) =
                            crate::server::store_ec::forward_ec_delete_of_deleted_needle(
                                &self.state,
                                file_id.volume_id,
                                n.id,
                            )
                            .await
                    {
                        read = Err(e);
                    }
                    let error = match read {
                        Ok(Ok(ec_needle)) => {
                            n = ec_needle;
                            None
                        }
                        Ok(Err(EcMiss::Deleted)) if req.skip_cookie_check => {
                            results.push(volume_server_pb::DeleteResult {
                                file_id: fid_str.clone(),
                                status: 304,
                                error: String::new(),
                                size: 0,
                                version: 0,
                            });
                            continue;
                        }
                        Ok(Err(EcMiss::Deleted)) => {
                            Some(crate::storage::volume::VolumeError::Deleted.to_string())
                        }
                        Ok(Err(EcMiss::NotFound)) => Some(
                            "locate in local ec volume: FindNeedleFromEcx: needle not found"
                                .to_string(),
                        ),
                        Ok(Err(EcMiss::VolumeNotFound)) => {
                            Some(format!("ec shard {} not found", file_id.volume_id))
                        }
                        // Nothing of a damaged record is needed when skipping, so it
                        // can go, as in a normal volume.
                        Err(e)
                            if req.skip_cookie_check
                                && e.kind() == std::io::ErrorKind::InvalidData =>
                        {
                            tracing::warn!("delete damaged ec needle {fid_str}: {e}");
                            None
                        }
                        Err(e) => Some(e.to_string()),
                    };
                    if let Some(error) = error {
                        // Skipping, Go meets the miss inside DeleteEcShardNeedle: a 500.
                        results.push(volume_server_pb::DeleteResult {
                            file_id: fid_str.clone(),
                            status: if req.skip_cookie_check { 500 } else { 404 },
                            error,
                            size: 0,
                            version: 0,
                        });
                        continue;
                    }
                }
                if !req.skip_cookie_check && n.cookie != original_cookie {
                    results.push(volume_server_pb::DeleteResult {
                        file_id: fid_str.clone(),
                        status: 400,
                        error: "File Random Cookie does not match.".to_string(),
                        size: 0,
                        version: 0,
                    });
                    continue;
                }
            }

            // Go never reads the needle when skipping, so its manifest check can't fire.
            if !req.skip_cookie_check && n.is_chunk_manifest() {
                results.push(volume_server_pb::DeleteResult {
                    file_id: fid_str.clone(),
                    status: 406,
                    error: "ChunkManifest: not allowed in batch delete mode.".to_string(),
                    size: 0,
                    version: 0,
                });
                continue;
            }

            n.last_modified = now;

            if !is_ec_volume {
                let vol = {
                    let store = self.state.store.read().unwrap();
                    // Recheck EC state under the store lock before mutating the .dat. The
                    // is_ec_volume snapshot was taken earlier under a separate read lock;
                    // ec.encode mounts EC shards (copied from the .dat) BEFORE deleting the
                    // originals, so the vid can be EC now while the .dat still exists. A
                    // delete_volume_needle here would tombstone that .dat, which the encode
                    // then removes — the delete is lost and the needle resurrected from the
                    // pre-tombstone shards. If the vid is now EC, return a retriable 503 so
                    // the filer requeues the delete onto the EC path.
                    if store.has_ec_volume(file_id.volume_id) {
                        results.push(volume_server_pb::DeleteResult {
                            file_id: fid_str.clone(),
                            status: 503,
                            error: format!(
                                "volume {} became ec during delete, try again",
                                file_id.volume_id
                            ),
                            size: 0,
                            version: 0,
                        });
                        continue;
                    }
                    store.find_volume(file_id.volume_id).map(|(_, v)| v)
                };
                // Matches Store::delete_volume_needle: noWriteOrDelete rejects
                // first, and the tombstone I/O runs after the store guard drops.
                let delete_result = match vol {
                    None => Err(crate::storage::volume::VolumeError::NotFound),
                    Some(vol) if vol.is_no_write_or_delete() => {
                        Err(crate::storage::volume::VolumeError::ReadOnly(file_id.volume_id))
                    }
                    Some(vol) => crate::server::handlers::delete_needle(vol, n, req.fsync).await,
                };
                match delete_result {
                    Ok(size) => {
                        // The guard dropped before delete_needle, so ec.encode
                        // could have mounted EC shards between the recheck and
                        // the tombstone: the encode would then remove the .dat
                        // this delete touched and resurrect the needle from
                        // pre-tombstone shards. If the vid is EC now, return
                        // the retriable 503 so the filer requeues onto the EC
                        // path — the same check a delete under the old store
                        // lock could not race.
                        let now_ec = {
                            let store = self.state.store.read().unwrap();
                            store.has_ec_volume(file_id.volume_id)
                        };
                        if now_ec {
                            results.push(volume_server_pb::DeleteResult {
                                file_id: fid_str.clone(),
                                status: 503,
                                error: format!(
                                    "volume {} became ec during delete, try again",
                                    file_id.volume_id
                                ),
                                size: 0,
                                version: 0,
                            });
                            continue;
                        }
                        if size.0 == 0 {
                            results.push(volume_server_pb::DeleteResult {
                                file_id: fid_str.clone(),
                                status: 304,
                                error: String::new(),
                                size: 0,
                                version: 0,
                            });
                        } else {
                            results.push(volume_server_pb::DeleteResult {
                                file_id: fid_str.clone(),
                                status: 202,
                                error: String::new(),
                                size: size.0 as u32,
                                version: 0,
                            });
                        }
                    }
                    Err(e) => {
                        // The volume vanished between the is_ec_volume snapshot and
                        // this mutation. If an EC volume now occupies the vid (ec.encode
                        // mounted EC then deleted the .dat under us), the delete belongs
                        // on the EC journal, not here — return a retriable 503 with the
                        // "try again" token so the filer requeues it and the retry hits
                        // the EC path. A bare exact "not found" would be dropped
                        // permanently by the filer chunk-GC.
                        if matches!(e, crate::storage::volume::VolumeError::NotFound) && {
                            let store = self.state.store.read().unwrap();
                            store.has_ec_volume(file_id.volume_id)
                        } {
                            results.push(volume_server_pb::DeleteResult {
                                file_id: fid_str.clone(),
                                status: 503,
                                error: format!(
                                    "volume {} became ec during delete, try again",
                                    file_id.volume_id
                                ),
                                size: 0,
                                version: 0,
                            });
                        } else {
                            results.push(volume_server_pb::DeleteResult {
                                file_id: fid_str.clone(),
                                status: 500,
                                error: e.to_string(),
                                size: 0,
                                version: 0,
                            });
                        }
                    }
                }
            } else {
                // EC volume deletion: forward the tombstone to a holder of the
                // needle's primary shard (Go's DeleteEcShardNeedle →
                // VolumeEcBlobDelete).
                match crate::server::store_ec::delete_ec_shard_needle_distributed(
                    &self.state,
                    file_id.volume_id,
                    n.id,
                )
                .await
                {
                    Ok(()) => {
                        results.push(volume_server_pb::DeleteResult {
                            file_id: fid_str.clone(),
                            status: 202,
                            error: String::new(),
                            size: n.data_size,
                            version: 0,
                        });
                    }
                    Err(e) => {
                        // Needle vanished while the volume stays mounted:
                        // Go's ErrorDeleted → NotModified. The volume itself
                        // unmounting means no journal anywhere, so 500 (Go's
                        // generic error path) lets the caller retry.
                        let already_gone = e.kind() == std::io::ErrorKind::NotFound
                            && self
                                .state
                                .store
                                .read()
                                .unwrap()
                                .has_ec_volume(file_id.volume_id);
                        results.push(volume_server_pb::DeleteResult {
                            file_id: fid_str.clone(),
                            status: if already_gone { 304 } else { 500 },
                            error: if already_gone {
                                String::new()
                            } else {
                                e.to_string()
                            },
                            size: 0,
                            version: 0,
                        });
                    }
                }
            }
        }

        volume_server_pb::BatchDeleteResponse { results }
    }
}

#[tonic::async_trait]
impl VolumeServer for VolumeGrpcService {
    // ---- Core volume operations ----

    /// Goes on when the client gives up, as in Go.
    async fn batch_delete(
        &self,
        request: Request<volume_server_pb::BatchDeleteRequest>,
    ) -> Result<Response<volume_server_pb::BatchDeleteResponse>, Status> {
        self.check_grpc_admin_auth(&request)?;
        self.state.check_maintenance()?;
        let service = VolumeGrpcService {
            state: self.state.clone(),
        };
        let delete = service.batch_delete_files(request.into_inner());
        super::request_id::spawn_with_request_id(delete)
            .await
            .map(Response::new)
            .map_err(|e| Status::internal(format!("batch delete: {e}")))
    }

    async fn vacuum_volume_check(
        &self,
        request: Request<volume_server_pb::VacuumVolumeCheckRequest>,
    ) -> Result<Response<volume_server_pb::VacuumVolumeCheckResponse>, Status> {
        let vid = VolumeId(request.into_inner().volume_id);
        let store = self.state.store.read().unwrap();
        let (garbage_ratio, disk_space_low, can_delete_mark) = match store.find_volume(vid) {
            Some((_, vol)) => {
                // disk_space_low only counts when it is the sole read-only
                // cause — an operator mark or I/O quarantine still shields
                // the volume.
                let (_, no_write_or_delete, no_write_can_delete, is_low) = vol.read_only_reasons();
                // A readonlyCanDelete mark keeps taking deletes, so compacting
                // their space away stays within it; a mark that refuses
                // deletes or an I/O quarantine still wins. A remote-tiered
                // volume carries the same flag but cannot be compacted in
                // place.
                (
                    vol.garbage_level(),
                    is_low && !no_write_or_delete && !no_write_can_delete,
                    no_write_can_delete && !no_write_or_delete && !vol.has_remote_file(),
                )
            }
            None => {
                return Err(crate::storage::volume::VolumeError::VolumeNotFound(vid).into());
            }
        };
        Ok(Response::new(volume_server_pb::VacuumVolumeCheckResponse {
            garbage_ratio,
            disk_space_low,
            can_delete_mark,
        }))
    }

    type VacuumVolumeCompactStream = BoxStream<volume_server_pb::VacuumVolumeCompactResponse>;
    async fn vacuum_volume_compact(
        &self,
        request: Request<volume_server_pb::VacuumVolumeCompactRequest>,
    ) -> Result<Response<Self::VacuumVolumeCompactStream>, Status> {
        self.check_grpc_admin_auth(&request)?;
        self.state.check_maintenance()?;
        // Bounds the compaction's memory pressure pause, as Go reads it from
        // the stream context's deadline.
        let caller_deadline = grpc_timeout_deadline(&request).map(|d| d.into_std());
        let req = request.into_inner();
        let vid = VolumeId(req.volume_id);
        let preallocate = req.preallocate as u64;
        let state = self.state.clone();

        let (tx, rx) = tokio::sync::mpsc::channel(16);

        tokio::task::spawn_blocking(move || {
            run_vacuum_compact(
                &state,
                vid,
                preallocate,
                COMPACT_REPORT_INTERVAL,
                caller_deadline,
                &tx,
            );
        });

        let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
        Ok(Response::new(
            Box::pin(stream) as Self::VacuumVolumeCompactStream
        ))
    }

    async fn vacuum_volume_commit(
        &self,
        request: Request<volume_server_pb::VacuumVolumeCommitRequest>,
    ) -> Result<Response<volume_server_pb::VacuumVolumeCommitResponse>, Status> {
        self.check_grpc_admin_auth(&request)?;
        self.state.check_maintenance()?;
        let deadline = grpc_timeout_deadline(&request);
        let vid = VolumeId(request.into_inner().volume_id);

        let _permit = self.state.acquire_vacuum_commit_slot(deadline).await?;
        self.state.check_maintenance()?;

        // Match Go's store_vacuum.go CommitCompactVolume: skip commit if stopping
        if *self.state.is_stopping.read().unwrap() {
            return Err(Status::internal(format!(
                "volume id {} skips compact commit because volume server is stopping",
                vid.0
            )));
        }

        let commit_start = std::time::Instant::now();
        let result = {
            let vol = {
                let store = self.state.store.read().unwrap();
                store.find_volume(vid).map(|(_, vol)| vol)
            };
            match vol {
                None => Err(crate::storage::volume::VolumeError::VolumeNotFound(vid)),
                Some(vol) => vol.claim_compaction().and_then(|claim| {
                    // Go's CommitCompact waits out leased readers under
                    // dataFileAccessLock — do it without holding the store
                    // guard, so a slow download stalls only this vacuum.
                    let _sync_guard = vol.data_file_sync_lock().lock().unwrap();
                    let _lease = vol.instance().write_lock();
                    let is_read_only = vol.is_read_only();
                    vol.commit_compact_held(&claim)
                        .map(|_| (is_read_only, vol.dat_file_size().unwrap_or(0)))
                }),
            }
        };
        crate::metrics::VACUUMING_HISTOGRAM
            .with_label_values(&["commit"])
            .observe(commit_start.elapsed().as_secs_f64());
        crate::metrics::VACUUMING_COMMIT_COUNTER
            .with_label_values(&[if result.is_ok() { "true" } else { "false" }])
            .inc();
        match result {
            Ok((is_read_only, volume_size)) => Ok(Response::new(
                volume_server_pb::VacuumVolumeCommitResponse {
                    is_read_only,
                    volume_size,
                },
            )),
            Err(e) => Err(crate::server::status_with_context(
                &format!("commit compact volume {vid}"),
                e,
            )),
        }
    }

    async fn vacuum_volume_cleanup(
        &self,
        request: Request<volume_server_pb::VacuumVolumeCleanupRequest>,
    ) -> Result<Response<volume_server_pb::VacuumVolumeCleanupResponse>, Status> {
        self.check_grpc_admin_auth(&request)?;
        self.state.check_maintenance()?;
        let vid = VolumeId(request.into_inner().volume_id);
        let mut store = self.state.store.write().unwrap();
        match store.cleanup_compact_volume(vid) {
            Ok(()) => Ok(Response::new(
                volume_server_pb::VacuumVolumeCleanupResponse {},
            )),
            Err(e) => Err(crate::server::status_with_context(
                &format!("cleanup volume {vid}"),
                e,
            )),
        }
    }

    async fn delete_collection(
        &self,
        request: Request<volume_server_pb::DeleteCollectionRequest>,
    ) -> Result<Response<volume_server_pb::DeleteCollectionResponse>, Status> {
        self.check_grpc_admin_auth(&request)?;
        let collection = &request.into_inner().collection;
        let deleted = {
            let mut store = self.state.store.write().unwrap();
            // A failed copy would put the replica back after the delete.
            for (vid, replaced) in store.replaced_collections.lock().unwrap().iter() {
                if replaced == collection {
                    refuse_during_copy(&self.state, *vid)?;
                }
            }
            // The master only asks servers that list a volume of the collection,
            // so the backups go first: a failure leaves the volumes for a retry
            // to find. A copy in flight may still put its backups back.
            remove_replaced_backups(&store, |name| {
                match crate::storage::disk_location::parse_collection_volume_id_pub(name) {
                    Some((coll, vid)) if coll == *collection => {
                        match refuse_during_copy(&self.state, vid) {
                            Ok(()) => Ok(true),
                            Err(_) => Err(crate::storage::volume::VolumeError::BeingReplaced(vid)),
                        }
                    }
                    _ => Ok(false),
                }
            })
            .and_then(|()| store.delete_collection(collection))
        };
        // The delta the notify path derives is the only thing that tells the
        // master these slots came free: a heartbeat carries the whole list only
        // when the master asks, and a volume grown and destroyed between two of
        // them was never in one at all. A failed delete may still have removed
        // the collection's volumes on other disks.
        self.state.volume_state_notify.notify_one();
        deleted.map_err(|e| {
            crate::server::status_with_context(&format!("delete collection {collection}"), e)
        })?;
        Ok(Response::new(volume_server_pb::DeleteCollectionResponse {}))
    }

    async fn allocate_volume(
        &self,
        request: Request<volume_server_pb::AllocateVolumeRequest>,
    ) -> Result<Response<volume_server_pb::AllocateVolumeResponse>, Status> {
        self.check_grpc_admin_auth(&request)?;
        self.state.check_maintenance()?;
        let req = request.into_inner();
        check_volume_collection(&req.collection).map_err(Status::invalid_argument)?;
        let vid = VolumeId(req.volume_id);
        let rp = crate::storage::super_block::ReplicaPlacement::from_string(&req.replication)
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let ttl = if req.ttl.is_empty() {
            None
        } else {
            Some(
                crate::storage::needle::ttl::TTL::read(&req.ttl)
                    .map_err(Status::invalid_argument)?,
            )
        };
        let disk_type = DiskType::from_string(&req.disk_type);

        let version = if req.version > 0 {
            crate::storage::types::Version(req.version as u8)
        } else {
            crate::storage::types::Version::current()
        };

        // Same window as volume_mount: add_created_volume registers the volume,
        // and a copy in flight clears or rewrites the files it would open.
        let copy_claim = claim_volume_against_copy(&self.state, vid)?;

        // A disk that hangs holds up neither a runtime worker nor the store,
        // where the volumes of the other disks are. The master gives a creation
        // up after a while, which drops this call: a volume that is done after
        // that is discarded, since its collection may be deleted by then.
        let call = Arc::new(());
        let asked_for = Arc::downgrade(&call);
        let state = self.state.clone();
        tokio::task::spawn_blocking(move || {
            let _copy_claim = copy_claim;
            let spec = VolumeSpec {
                collection: &req.collection,
                replica_placement: Some(rp),
                ttl,
                preallocate: req.preallocate as u64,
                version,
            };
            let stamps = state.store.read().unwrap().vid_stamps.clone();
            stamps.update(vid.0, "");
            let place = state
                .store
                .write()
                .unwrap()
                .place_volume(vid, disk_type, &spec)?;
            let found_files = place.has_files(vid, &spec);
            let volume = place.create(vid, &spec)?;
            let mut store = state.store.write().unwrap();
            if asked_for.strong_count() == 0 {
                drop(store);
                tracing::warn!(volume_id = vid.0, "created too late, discarded");
                if !found_files && let Err(e) = volume.destroy(true, false, true) {
                    tracing::warn!(volume_id = vid.0, "discard: {e}");
                }
                return Ok(());
            }
            store.add_created_volume(place, vid, volume)?;
            drop(store);
            state.volume_state_notify.notify_one();
            Ok(())
        })
        .await
        .map_err(|e| Status::internal(e.to_string()))?
        .map_err(|e: VolumeError| Status::internal(e.to_string()))?;
        drop(call);

        Ok(Response::new(volume_server_pb::AllocateVolumeResponse {}))
    }

    async fn volume_sync_status(
        &self,
        request: Request<volume_server_pb::VolumeSyncStatusRequest>,
    ) -> Result<Response<volume_server_pb::VolumeSyncStatusResponse>, Status> {
        let vid = VolumeId(request.into_inner().volume_id);
        let store = self.state.store.read().unwrap();
        let (_, vol) = store
            .find_volume(vid)
            .ok_or_else(|| Status::not_found(format!("not found volume id {}", vid)))?;

        Ok(Response::new(volume_server_pb::VolumeSyncStatusResponse {
            volume_id: vid.0,
            collection: vol.collection.clone(),
            replication: vol.super_block().replica_placement.to_string(),
            ttl: vol.super_block().ttl.to_string(),
            tail_offset: vol.dat_file_size().unwrap_or(0),
            compact_revision: vol.super_block().compaction_revision as u32,
            idx_file_size: vol.idx_file_size(),
            version: vol.version().0 as u32,
        }))
    }

    type VolumeIncrementalCopyStream = BoxStream<volume_server_pb::VolumeIncrementalCopyResponse>;
    async fn volume_incremental_copy(
        &self,
        request: Request<volume_server_pb::VolumeIncrementalCopyRequest>,
    ) -> Result<Response<Self::VolumeIncrementalCopyStream>, Status> {
        let req = request.into_inner();
        let vid = VolumeId(req.volume_id);

        // A quarantined volume is rejected before the sync does disk I/O for it.
        let found = self.state.store.read().unwrap().find_volume(vid);
        let Some((_, v)) = found else {
            return Err(Status::not_found(format!("not found volume id {}", vid)));
        };
        if let Some(e) = v.unavailable_error() {
            return Err(Status::unavailable(e.to_string()));
        }
        let _ = tokio::task::spawn_blocking(move || v.sync_to_disk()).await;

        let store = self.state.store.read().unwrap();
        let (_, v) = store
            .find_volume(vid)
            .ok_or_else(|| Status::not_found(format!("not found volume id {}", vid)))?;
        if let Some(e) = v.unavailable_error() {
            return Err(Status::unavailable(e.to_string()));
        }

        let super_block_size = v.super_block().block_size() as u64;

        // Capture the revision and the .dat/.idx bounds before the resume
        // reads, so the resume scans only rows the streams can actually carry:
        // a row inside the index bound always has its record inside the data
        // bound (a row publishes only after its bytes).
        let revision = v.super_block().compaction_revision;
        let (dat_size, idx_size) = v
            .file_stat()
            .map_err(|e| Status::internal(format!("stat volume {}: {}", vid, e)))?;

        // If since_ns is very large (after all data), return empty. A
        // positional resume must still reach resume_by_last_entry so an empty
        // replica reports divergence instead of a clean empty stream.
        if req.entry_count == 0 && (req.since_ns == u64::MAX || dat_size <= super_block_size) {
            drop(store);
            let stream = tokio_stream::iter(Vec::new());
            return Ok(Response::new(Box::pin(stream)));
        }

        // Resume by index position when the backup identified its last entry;
        // append_at_ns stamps differ across replicas, so a since_ns resume can
        // duplicate or skip needles after the source replica changes.
        let start_offset: Option<u64> = if req.entry_count > 0 {
            match v.resume_by_last_entry(
                req.entry_count,
                NeedleId(req.last_needle_key),
                Cookie(req.last_needle_cookie),
                Size(req.last_needle_size),
                req.entries_hash,
                idx_size,
            ) {
                Ok((_offset, true)) => {
                    drop(store);
                    let stream = tokio_stream::iter(Vec::new());
                    return Ok(Response::new(Box::pin(stream)));
                }
                Ok((offset, false)) => {
                    // index-only rows like remote-tier tombstones have no .dat
                    // record; they ride the index stream instead
                    if offset.is_zero() {
                        None
                    } else {
                        Some(offset.to_actual_offset() as u64)
                    }
                }
                Err(crate::storage::volume::VolumeError::IncrementalCopyDiverged) => {
                    return Err(Status::failed_precondition(
                        crate::storage::volume::VolumeError::IncrementalCopyDiverged.to_string(),
                    ));
                }
                Err(e) => {
                    return Err(Status::internal(format!(
                        "fail to locate by entry {}: {}",
                        req.entry_count, e
                    )));
                }
            }
        } else if req.since_ns == 0 {
            Some(super_block_size)
        } else {
            match v.binary_search_by_append_at_ns(req.since_ns) {
                Ok((_offset, true)) => {
                    // All entries are before since_ns — nothing to send
                    drop(store);
                    let stream = tokio_stream::iter(Vec::new());
                    return Ok(Response::new(Box::pin(stream)));
                }
                Ok((offset, false)) => {
                    let actual = offset.to_actual_offset();
                    Some(if actual <= 0 {
                        super_block_size
                    } else {
                        actual as u64
                    })
                }
                Err(e) => {
                    return Err(Status::internal(format!(
                        "fail to locate by appendAtNs {}: {}",
                        req.since_ns, e
                    )));
                }
            }
        };
        let idx_start = req.entry_count * NEEDLE_MAP_ENTRY_SIZE as u64;
        let idx_end = if req.entry_count > 0 || req.since_ns == 0 {
            idx_size
        } else {
            idx_start
        };
        // Bound the .dat tail by the records the streamed rows cover: a
        // record staged but not yet indexed would reach the backup without
        // its row and be appended again on the next run.
        let dat_size = if req.entry_count > 0 || req.since_ns == 0 {
            let covered = match v.dat_size_covered_by_index(idx_size) {
                Ok(covered) => covered,
                Err(e) => {
                    return Err(Status::internal(format!(
                        "fail to bound data by covered index: {}",
                        e
                    )));
                }
            };
            if covered > 0 && covered < dat_size {
                covered
            } else {
                dat_size
            }
        } else {
            dat_size
        };
        // A corrupt index could place the located offset past the captured
        // `.dat` size; nothing to send, and it would underflow `total` below.
        let has_data = start_offset.is_some_and(|s| s < dat_size);
        if !has_data && idx_end <= idx_start {
            drop(store);
            let stream = tokio_stream::iter(Vec::new());
            return Ok(Response::new(Box::pin(stream)));
        }
        // Capture a reader for the `.dat` while the volume lookup is still
        // protected by the store lock, then drop the lock and stream the delta
        // through a bounded channel fed by a blocking reader task (instead of
        // buffering the whole delta into a Vec). Opening the local file -- or
        // cloning the remote backend handle -- under the lock pins it to the
        // volume that exists now, so a concurrent delete/recreate can't make us
        // stream from the wrong file, and no store lock is held while a slow
        // disk or S3 read runs.
        enum DatReader {
            Local(std::fs::File),
            Remote(crate::storage::volume::RemoteDatFile),
        }
        let reader = if has_data {
            if v.has_remote_file() {
                match v.remote_dat_file() {
                    Some(r) => Some(DatReader::Remote(r)),
                    None => {
                        return Err(Status::not_found(format!(
                            "remote dat not loaded for volume id {}",
                            vid
                        )));
                    }
                }
            } else {
                let path = v.file_name(".dat");
                let file = std::fs::File::open(&path)
                    .map_err(|e| Status::internal(format!("open {}: {}", path, e)))?;
                Some(DatReader::Local(file))
            }
        } else {
            None
        };
        let idx_file = if idx_end > idx_start {
            let path = v.file_name(".idx");
            let file = std::fs::File::open(&path)
                .map_err(|e| Status::internal(format!("open {}: {}", path, e)))?;
            Some(file)
        } else {
            None
        };
        // A compaction swap between the bound capture and these opens would
        // mix a new file with bounds from the old revision; the backup must
        // rebuild instead of copying a mismatched pair.
        if v.super_block().compaction_revision != revision {
            return Err(Status::failed_precondition(
                crate::storage::volume::VolumeError::IncrementalCopyDiverged.to_string(),
            ));
        }
        let state = self.state.clone();
        drop(store);

        let total = start_offset.map_or(0, |s| dat_size.saturating_sub(s));
        let (tx, rx) = tokio::sync::mpsc::channel::<
            Result<volume_server_pb::VolumeIncrementalCopyResponse, Status>,
        >(8);

        // The reader handle is detached from the volume, so each chunk
        // re-checks that the volume has not been quarantined mid-stream.
        tokio::task::spawn_blocking(move || {
            macro_rules! bail_if_unavailable {
                () => {{
                    let store = state.store.read().unwrap();
                    if let Some((_, v)) = store.find_volume(vid)
                        && let Some(e) = v.unavailable_error()
                    {
                        let _ = tx.blocking_send(Err(Status::unavailable(e.to_string())));
                        return;
                    }
                }};
            }
            let buffer_size = 2 * 1024 * 1024u64; // 2MB chunks
            let mut bytes_to_read = total;
            let mut offset = start_offset.unwrap_or(0);

            match reader {
                Some(DatReader::Local(file)) => {
                    // Local volume: stream directly from the .dat, no lock held.
                    use std::io::{Read, Seek, SeekFrom};
                    let mut reader = std::io::BufReader::new(file);
                    if let Err(e) = reader.seek(SeekFrom::Start(offset)) {
                        let _ = tx.blocking_send(Err(Status::internal(e.to_string())));
                        return;
                    }
                    while bytes_to_read > 0 {
                        bail_if_unavailable!();
                        let chunk = std::cmp::min(bytes_to_read, buffer_size) as usize;
                        let mut buf = vec![0u8; chunk];
                        match reader.read(&mut buf) {
                            Ok(0) => break, // EOF
                            Ok(n) => {
                                buf.truncate(n);
                                let msg = volume_server_pb::VolumeIncrementalCopyResponse {
                                    file_content: buf,
                                    ..Default::default()
                                };
                                if tx.blocking_send(Ok(msg)).is_err() {
                                    return; // receiver dropped
                                }
                                bytes_to_read -= n as u64;
                            }
                            Err(e) => {
                                let _ = tx.blocking_send(Err(Status::internal(e.to_string())));
                                return;
                            }
                        }
                    }
                }
                Some(DatReader::Remote(remote)) => {
                    // Remote/tiered volume: read through the cloned backend
                    // handle. No store lock is held while the (potentially slow)
                    // S3 fetch runs, so it never blocks store writers.
                    while bytes_to_read > 0 {
                        bail_if_unavailable!();
                        let chunk = std::cmp::min(bytes_to_read, buffer_size) as usize;
                        match remote.read_slice(offset, chunk) {
                            Ok(buf) if buf.is_empty() => break,
                            Ok(buf) => {
                                let read_len = buf.len() as u64;
                                let msg = volume_server_pb::VolumeIncrementalCopyResponse {
                                    file_content: buf,
                                    ..Default::default()
                                };
                                if tx.blocking_send(Ok(msg)).is_err() {
                                    return; // receiver dropped
                                }
                                bytes_to_read -= read_len;
                                offset += read_len;
                            }
                            Err(e) => {
                                let _ = tx.blocking_send(Err(Status::internal(e.to_string())));
                                return;
                            }
                        }
                    }
                }
                None => {}
            }

            // the .idx tail after the .dat: index-only rows like remote-tier
            // tombstones have no .dat record and reach the copy only here
            if let Some(file) = idx_file {
                use std::io::{Read, Seek, SeekFrom};
                let mut reader = std::io::BufReader::new(file);
                if let Err(e) = reader.seek(SeekFrom::Start(idx_start)) {
                    let _ = tx.blocking_send(Err(Status::internal(e.to_string())));
                    return;
                }
                let mut bytes_to_read = idx_end - idx_start;
                while bytes_to_read > 0 {
                    bail_if_unavailable!();
                    let chunk = std::cmp::min(bytes_to_read, buffer_size) as usize;
                    let mut buf = vec![0u8; chunk];
                    match reader.read(&mut buf) {
                        Ok(0) => {
                            // a shortened .idx cannot deliver the captured
                            // tail; the copy must restart rather than install
                            // a partial index
                            let _ = tx.blocking_send(Err(Status::internal(
                                "index file ended before the captured tail",
                            )));
                            return;
                        }
                        Ok(n) => {
                            buf.truncate(n);
                            let msg = volume_server_pb::VolumeIncrementalCopyResponse {
                                idx_content: buf,
                                ..Default::default()
                            };
                            if tx.blocking_send(Ok(msg)).is_err() {
                                return; // receiver dropped
                            }
                            bytes_to_read -= n as u64;
                        }
                        Err(e) => {
                            let _ = tx.blocking_send(Err(Status::internal(e.to_string())));
                            return;
                        }
                    }
                }
            }
        });

        let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
        Ok(Response::new(Box::pin(stream)))
    }

    async fn volume_mount(
        &self,
        request: Request<volume_server_pb::VolumeMountRequest>,
    ) -> Result<Response<volume_server_pb::VolumeMountResponse>, Status> {
        self.check_grpc_admin_auth(&request)?;
        let req = request.into_inner();
        check_volume_collection(req.collection.as_deref().unwrap_or_default())
            .map_err(Status::invalid_argument)?;
        let vid = VolumeId(req.volume_id);

        // A decode in flight may be mid-compaction on this volume's
        // .dat/.idx; mounting across the .cpd/.cpx swap could load a mixed
        // pair. Claim the vid for the mount rather than hold the set lock
        // through it — the same exclusion for this vid, while unrelated
        // mounts and decode claims stay unblocked.
        // Retryable — the caller mounts after the decode RPC returns.
        if !self
            .state
            .ec_decodes_in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(vid)
        {
            return Err(Status::unavailable(format!(
                "volume {} is being decoded",
                req.volume_id
            )));
        }
        let _claim = EcDecodeClaim(&self.state, vid);

        let mut store = self.state.store.write().unwrap();
        // The copy claims the vid, snapshots the store, then waits on the
        // source. A mount in that window loads files the copy is about to
        // delete. The check has to sit under this write lock: one taken
        // earlier still loses to the claim and the snapshot.
        refuse_during_copy(&self.state, vid)?;
        store
            .mount_volume_by_id(vid, req.collection.as_deref())
            .map_err(|e| Status::internal(e.to_string()))?;
        drop(store);
        self.state.volume_state_notify.notify_one();

        Ok(Response::new(volume_server_pb::VolumeMountResponse {}))
    }

    async fn volume_unmount(
        &self,
        request: Request<volume_server_pb::VolumeUnmountRequest>,
    ) -> Result<Response<volume_server_pb::VolumeUnmountResponse>, Status> {
        self.check_grpc_admin_auth(&request)?;
        let vid = VolumeId(request.into_inner().volume_id);
        let mut store = self.state.store.write().unwrap();
        refuse_during_copy(&self.state, vid)?;
        // Go returns nil when volume is not found (idempotent unmount)
        let unmounted = store
            .unmount_volume(vid)
            .map_err(|e| crate::server::status_with_context(&format!("unmount volume {vid}"), e))?;
        if unmounted {
            self.state.volume_state_notify.notify_one();
        }
        Ok(Response::new(volume_server_pb::VolumeUnmountResponse {}))
    }

    async fn volume_consolidate_index(
        &self,
        request: Request<volume_server_pb::VolumeConsolidateIndexRequest>,
    ) -> Result<Response<volume_server_pb::VolumeConsolidateIndexResponse>, Status> {
        self.check_grpc_admin_auth(&request)?;
        self.state.check_maintenance()?;
        let vid = VolumeId(request.into_inner().volume_id);
        let mut store = self.state.store.write().unwrap();
        store
            .consolidate_volume_index(vid)
            .map_err(|e| Status::internal(e.to_string()))?;
        Ok(Response::new(
            volume_server_pb::VolumeConsolidateIndexResponse {},
        ))
    }

    /// Allowed in maintenance mode: it removes data from the server rather than
    /// adding any, and evacuating a server in maintenance mode ends each move by
    /// deleting the source copy (issue #11066).
    async fn volume_delete(
        &self,
        request: Request<volume_server_pb::VolumeDeleteRequest>,
    ) -> Result<Response<volume_server_pb::VolumeDeleteResponse>, Status> {
        self.check_grpc_admin_auth(&request)?;
        let req = request.into_inner();
        let vid = VolumeId(req.volume_id);
        let mut store = self.state.store.write().unwrap();
        if self
            .state
            .ec_decodes_in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&vid)
        {
            return Err(Status::unavailable(format!(
                "volume {vid} is being decoded from its EC shards"
            )));
        }
        // The copy announces its replica before its last message: deleting that
        // replica would make a failed copy bring back the one it replaced.
        refuse_during_copy(&self.state, vid)?;
        if req.only_empty || req.only_garbage {
            let (_, vol) = store.find_volume(vid).ok_or_else(|| {
                Status::from(crate::storage::volume::VolumeError::VolumeNotFound(vid))
            })?;
            let empty_ok = req.only_empty && vol.file_count() == 0;
            let garbage_ok = req.only_garbage
                && vol.content_size() > 0
                && vol.deleted_size() >= vol.content_size();
            if !empty_ok && !garbage_ok {
                return Err(Status::from(crate::storage::volume::VolumeError::NotEmpty));
            }
        }
        store
            .delete_volume(vid, req.only_empty, req.only_garbage, req.keep_remote_data)
            .map_err(|e| crate::server::status_with_context(&format!("delete volume {vid}"), e))?;
        self.state.volume_state_notify.notify_one();
        Ok(Response::new(volume_server_pb::VolumeDeleteResponse {}))
    }

    async fn volume_mark_readonly(
        &self,
        request: Request<volume_server_pb::VolumeMarkReadonlyRequest>,
    ) -> Result<Response<volume_server_pb::VolumeMarkReadonlyResponse>, Status> {
        self.check_grpc_admin_auth(&request)?;
        let req = request.into_inner();
        let vid = VolumeId(req.volume_id);
        // Go: VolumeMarkReadonly looks the volume up before calling makeVolumeReadonly
        {
            let store = self.state.store.read().unwrap();
            store
                .find_volume(vid)
                .ok_or_else(|| Status::not_found(format!("volume {} not found", vid)))?;
        }
        self.make_volume_readonly(vid, req.can_delete, req.persist)
            .await?;
        Ok(Response::new(
            volume_server_pb::VolumeMarkReadonlyResponse {},
        ))
    }

    async fn volume_mark_writable(
        &self,
        request: Request<volume_server_pb::VolumeMarkWritableRequest>,
    ) -> Result<Response<volume_server_pb::VolumeMarkWritableResponse>, Status> {
        self.check_grpc_admin_auth(&request)?;
        let req = request.into_inner();
        let vid = VolumeId(req.volume_id);
        let info = {
            let store = self.state.store.read().unwrap();
            let (loc_idx, vol) = store
                .find_volume(vid)
                .ok_or_else(|| Status::not_found(format!("volume {} not found", vid)))?;
            MasterVolumeInfo {
                volume_id: vid,
                collection: vol.collection.clone(),
                replica_placement: vol.super_block().replica_placement.to_byte(),
                ttl: vol.super_block().ttl.to_u32(),
                disk_type: store.locations[loc_idx].disk_type.to_string(),
                ip: store.ip.clone(),
                port: store.port,
            }
        };
        // Go: maintenance check (L194 in makeVolumeWritable) happens after volume lookup (L253-255)
        self.state.check_maintenance()?;

        // Step 1: mark local volume as writable (save result; Go continues on error)
        let mark_result = {
            let store = self.state.store.read().unwrap();
            let res = store
                .find_volume(vid)
                .ok_or_else(|| Status::not_found(format!("volume {} not found", vid)))
                .and_then(|(_, vol)| vol.set_writable(req.only_can_delete).map_err(Status::from));
            if res.is_ok() {
                self.state.volume_state_notify.notify_one();
            }
            res
        };

        // Step 2: Go returns early if marking failed (L198-200), before notifying master.
        if !mark_result? {
            // the master's quarantine lift raced a newer freeze, such as an encode's
            tracing::info!("volume {} keeps its strict read-only mark", vid);
            return Ok(Response::new(
                volume_server_pb::VolumeMarkWritableResponse {},
            ));
        }
        // Step 3: enable master to redirect traffic here
        self.notify_master_volume_readonly(&info, false, false)
            .await?;
        Ok(Response::new(
            volume_server_pb::VolumeMarkWritableResponse {},
        ))
    }

    async fn volume_configure(
        &self,
        request: Request<volume_server_pb::VolumeConfigureRequest>,
    ) -> Result<Response<volume_server_pb::VolumeConfigureResponse>, Status> {
        self.check_grpc_admin_auth(&request)?;
        self.state.check_maintenance()?;
        let req = request.into_inner();
        let vid = VolumeId(req.volume_id);

        // Validate replication string — return response error, not gRPC error
        let rp = match crate::storage::super_block::ReplicaPlacement::from_string(&req.replication)
        {
            Ok(rp) => rp,
            Err(e) => {
                return Ok(Response::new(volume_server_pb::VolumeConfigureResponse {
                    error: format!("volume configure replication {}: {}", req.replication, e),
                }));
            }
        };

        let mut store = self.state.store.write().unwrap();

        // Same window as volume_mount: the copy has snapshotted "no volume"
        // and is waiting on the source. Configure unmounts and remounts, so
        // it can load the replica whose files the copy is about to delete.
        // The check sits under this write lock so it cannot lose to the
        // claim and the snapshot.
        refuse_during_copy(&self.state, vid)?;

        // Unmount the volume (Go propagates unmount errors via resp.Error;
        // not-found falls through to configure_volume)
        if let Err(e) = store.unmount_volume(vid) {
            return Ok(Response::new(volume_server_pb::VolumeConfigureResponse {
                error: format!("volume configure unmount {}: {}", vid, e),
            }));
        }

        // Modify the super block on disk (replica_placement byte)
        if let Err(e) = store.configure_volume(vid, rp) {
            let mut error = format!("volume configure {}: {}", vid, e);
            // Error recovery: try to re-mount anyway
            if let Err(mount_err) = store.mount_volume_by_id(vid, None) {
                error += &format!(". Also failed to restore mount: {}", mount_err);
            }
            return Ok(Response::new(volume_server_pb::VolumeConfigureResponse {
                error,
            }));
        }

        // Re-mount the volume
        if let Err(e) = store.mount_volume_by_id(vid, None) {
            return Ok(Response::new(volume_server_pb::VolumeConfigureResponse {
                error: format!("volume configure mount {}: {}", vid, e),
            }));
        }
        self.state.volume_state_notify.notify_one();

        Ok(Response::new(volume_server_pb::VolumeConfigureResponse {
            error: String::new(),
        }))
    }

    async fn volume_status(
        &self,
        request: Request<volume_server_pb::VolumeStatusRequest>,
    ) -> Result<Response<volume_server_pb::VolumeStatusResponse>, Status> {
        let vid = VolumeId(request.into_inner().volume_id);
        let store = self.state.store.read().unwrap();
        let (_, vol) = store
            .find_volume(vid)
            .ok_or_else(|| Status::not_found(format!("not found volume id {}", vid)))?;

        // Go checks v.DataBackend != nil before building the response.
        if !vol.has_data_backend() {
            return Err(Status::internal(format!(
                "volume {} data backend not found",
                vid
            )));
        }

        // Go uses v.DataBackend.GetStat() which returns the actual .dat file size
        let volume_size = vol.dat_file_size().unwrap_or(0);
        let (last_read_at_second, reads_counted_since_second) = vol.read_stats();

        Ok(Response::new(volume_server_pb::VolumeStatusResponse {
            is_read_only: vol.is_read_only(),
            volume_size,
            file_count: vol.file_count() as u64,
            file_deleted_count: vol.deleted_count() as u64,
            last_read_at_second,
            reads_counted_since_second,
        }))
    }

    async fn get_state(
        &self,
        _request: Request<volume_server_pb::GetStateRequest>,
    ) -> Result<Response<volume_server_pb::GetStateResponse>, Status> {
        Ok(Response::new(volume_server_pb::GetStateResponse {
            state: Some(volume_server_pb::VolumeServerState {
                maintenance: self.state.maintenance.load(Ordering::Relaxed),
                version: self.state.state_version.load(Ordering::Relaxed),
            }),
        }))
    }

    async fn set_state(
        &self,
        request: Request<volume_server_pb::SetStateRequest>,
    ) -> Result<Response<volume_server_pb::SetStateResponse>, Status> {
        self.check_grpc_admin_auth(&request)?;
        let req = request.into_inner();

        if let Some(new_state) = req.state {
            let state = self.state.clone();
            // The save can wait on a slow disk, and the next update on the save.
            tokio::task::spawn_blocking(move || {
                // One update at a time, as under the lock of Go's State.Update.
                static UPDATING: std::sync::Mutex<()> = std::sync::Mutex::new(());
                let _updating = UPDATING.lock().unwrap_or_else(|e| e.into_inner());

                // Go's State.Update checks version: if incoming version != stored version → error.
                let current_version = state.state_version.load(Ordering::Relaxed);
                if new_state.version != current_version {
                    return Err(Status::failed_precondition(format!(
                        "version mismatch for VolumeServerState (got {}, want {})",
                        new_state.version, current_version
                    )));
                }

                // Saved first: a heartbeat may tell the master the state at any time.
                let pb = volume_server_pb::VolumeServerState {
                    maintenance: new_state.maintenance,
                    version: current_version.wrapping_add(1),
                };
                if let Err(e) = save_state_file(&state.state_file_path, &pb) {
                    return Err(Status::internal(format!("failed to save state: {}", e)));
                }
                state.maintenance.store(pb.maintenance, Ordering::Relaxed);
                state.state_version.store(pb.version, Ordering::Relaxed);

                Ok(Response::new(volume_server_pb::SetStateResponse {
                    state: Some(pb),
                }))
            })
            .await
            .map_err(|e| Status::internal(format!("set state: {}", e)))?
        } else {
            // nil state = no-op, return current state
            Ok(Response::new(volume_server_pb::SetStateResponse {
                state: Some(volume_server_pb::VolumeServerState {
                    maintenance: self.state.maintenance.load(Ordering::Relaxed),
                    version: self.state.state_version.load(Ordering::Relaxed),
                }),
            }))
        }
    }

    type VolumeCopyStream = BoxStream<volume_server_pb::VolumeCopyResponse>;
    async fn volume_copy(
        &self,
        request: Request<volume_server_pb::VolumeCopyRequest>,
    ) -> Result<Response<Self::VolumeCopyStream>, Status> {
        self.check_grpc_admin_auth(&request)?;
        self.state.check_maintenance()?;
        let req = request.into_inner();
        check_volume_collection(&req.collection).map_err(Status::invalid_argument)?;
        let vid = VolumeId(req.volume_id);

        if !self.state.allow_untrusted_remote_endpoints {
            crate::remote_storage::validate_replica_target(&req.source_data_node)
                .await
                .map_err(|e| {
                    Status::invalid_argument(format!(
                        "invalid source data node {}: {}",
                        req.source_data_node, e
                    ))
                })?;
        }

        // One copy of a volume at a time: the claim outlives the handler,
        // so a racing second copy cannot reach remove_partial_files or the
        // mount while this copy still owns the destination files.
        let copy_claim = VolumeCopyClaim::try_new(&self.state, vid)?;
        if self
            .state
            .tier_moves_in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&vid)
        {
            return Err(Status::unavailable(format!(
                "volume {} tier move in progress",
                vid
            )));
        }

        // A pre-existing local replica is NOT deleted up front; see
        // delete_existing_replica for why and when.
        let had_existing_volume = {
            let store = self.state.store.read().unwrap();
            store.find_volume(vid).is_some()
        };

        let mut client = self
            .connect_to_copy_source(vid, &req.source_data_node)
            .await?;
        let source_status_before =
            fetch_source_status_before(&mut client, req.volume_id, vid).await;
        let source = SourceVolumeStatus::fetch(&mut client, req.volume_id).await?;
        let preallocate_size = self.copy_preallocate_size(&source).await;
        let mut dest =
            self.plan_copy_destination(&req, vid, &source, had_existing_volume, preallocate_size)?;
        // Files of a replica the store never mounted get no delete to
        // displace them, and a crashed copy's leftovers have no owner —
        // move both aside first so a failed copy can restore the state it
        // found, the same preserve-before-clear the Go swap does.
        if let Err(e) = dest.displace_existing_files() {
            let err = Status::internal(format!(
                "preserve existing files before copying volume {}: {}",
                vid, e
            ));
            let err = dest.restore_replaced_replica(&self.state, vid, &source.collection, err);
            dest.release_reservation(&self.state.store.read().unwrap());
            return Err(err);
        }
        // A crashed copy, or one whose cleanup failed, can leave a stale
        // index next to the .idx that this mount would trust. Clear leftovers
        // before writing anything; a removal failure must abort rather than
        // risk a mount reusing a poisoned .rdb.
        if let Err(e) = dest.remove_partial_files() {
            let err = Status::internal(format!(
                "clear leftover files before copying volume {}: {}",
                vid, e
            ));
            let err = dest.restore_replaced_replica(&self.state, vid, &source.collection, err);
            dest.release_reservation(&self.state.store.read().unwrap());
            return Err(err);
        }
        if let Err(e) = dest.write_note(vid, &req.source_data_node) {
            // A partially written marker must not outlive the restore: the
            // load scan would take the restored replica for an unfinished
            // copy and delete it.
            let _ = std::fs::remove_file(dest.note_path());
            let err = dest.restore_replaced_replica(&self.state, vid, &source.collection, e);
            dest.release_reservation(&self.state.store.read().unwrap());
            return Err(err);
        }

        let (tx, rx) =
            tokio::sync::mpsc::channel::<Result<volume_server_pb::VolumeCopyResponse, Status>>(16);
        let job = VolumeCopyJob {
            state: self.state.clone(),
            req,
            vid,
            source,
            source_status_before,
            dest,
            preallocate_size,
            tx,
            _copy_claim: copy_claim,
        };

        tokio::spawn(async move {
            let mut job = job;
            // Tracks whether mount_volume succeeded so the error branch can
            // unmount (not just unlink) an orphaned replica. A mount that
            // races a departing caller is the one case where the existing
            // file-only cleanup leaves the volume loaded in memory.
            let mut mounted = false;
            match job.run(&mut client, &mut mounted).await {
                Ok(()) => {
                    job.dest.drop_displaced_files();
                    job.dest
                        .drop_earlier_backups(&job.state.store.read().unwrap());
                    job.dest
                        .commit_reservation(&job.state.store.read().unwrap());
                }
                Err(e) => job.cleanup_failed_copy(e, mounted).await,
            }
        });

        let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
        Ok(Response::new(Box::pin(stream)))
    }

    async fn read_volume_file_status(
        &self,
        request: Request<volume_server_pb::ReadVolumeFileStatusRequest>,
    ) -> Result<Response<volume_server_pb::ReadVolumeFileStatusResponse>, Status> {
        let vid = VolumeId(request.into_inner().volume_id);
        let store = self.state.store.read().unwrap();
        let (loc_idx, vol) = store
            .find_volume(vid)
            .ok_or_else(|| Status::not_found(format!("not found volume id {}", vid)))?;

        let mod_time = vol.dat_file_mod_time();
        Ok(Response::new(
            volume_server_pb::ReadVolumeFileStatusResponse {
                volume_id: vid.0,
                idx_file_timestamp_seconds: mod_time,
                idx_file_size: vol.idx_file_size(),
                dat_file_timestamp_seconds: mod_time,
                dat_file_size: vol.dat_file_size().unwrap_or(0),
                file_count: vol.file_count() as u64,
                compaction_revision: vol.super_block().compaction_revision as u32,
                collection: vol.collection.clone(),
                disk_type: store.locations[loc_idx].disk_type.to_string(),
                volume_info: Some(vol.volume_info().clone()),
                version: vol.version().0 as u32,
                expire_at_sec: vol.expire_at_sec(),
            },
        ))
    }

    type CopyFileStream = BoxStream<volume_server_pb::CopyFileResponse>;
    async fn copy_file(
        &self,
        request: Request<volume_server_pb::CopyFileRequest>,
    ) -> Result<Response<Self::CopyFileStream>, Status> {
        let req = request.into_inner();
        check_volume_file_extension(&req.ext).map_err(Status::invalid_argument)?;
        check_volume_collection(&req.collection).map_err(Status::invalid_argument)?;
        let vid = VolumeId(req.volume_id);

        let file_name: String;

        if !req.is_ec_volume {
            // Sync volume to disk before copying (matching Go's v.SyncToDisk())
            let found = self.state.store.read().unwrap().find_volume(vid);
            if let Some((_, v)) = found {
                let _ = tokio::task::spawn_blocking(move || v.sync_to_disk()).await;
            }

            let store = self.state.store.read().unwrap();
            let (_, v) = store
                .find_volume(vid)
                .ok_or_else(|| Status::not_found(format!("not found volume id {}", vid)))?;

            // Check compaction revision. Compare against the volume's live
            // super_block.compaction_revision (matching Go's v.CompactionRevision,
            // which is the embedded SuperBlock field). last_compact_revision() is
            // a separate bookkeeping value recorded just before a compaction starts
            // (for makeup-diff catch-up) and is intentionally left behind the live
            // revision afterward — it is not interchangeable with the live value and
            // must not be used here, or this check spuriously fails on every volume
            // that has ever been compacted even once.
            if req.compaction_revision != u32::MAX
                && u32::from(v.super_block().compaction_revision) != req.compaction_revision
            {
                return Err(Status::failed_precondition(format!(
                    "volume {} is compacted",
                    vid.0
                )));
            }

            file_name = v.file_name(&req.ext);
            drop(store);
        } else {
            // Sync EC volume journal to disk before copying (matching Go's ecv.SyncToDisk())
            {
                let store = self.state.store.read().unwrap();
                if let Some(ecv) = store.find_ec_volume(vid) {
                    let _ = ecv.sync_to_disk();
                }
            }

            // EC volume: search disk locations for the file
            let store = self.state.store.read().unwrap();
            require_one_local_encode_run(&store, &req.collection, vid)?;
            let mut found_path = None;
            let ec_base = if req.collection.is_empty() {
                format!("{}{}", vid.0, req.ext)
            } else {
                format!("{}_{}{}", req.collection, vid.0, req.ext)
            };
            for loc in &store.locations {
                let path = format!("{}/{}", loc.directory, ec_base);
                if std::path::Path::new(&path).exists() {
                    found_path = Some(path);
                }
                let idx_path = format!("{}/{}", loc.idx_directory, ec_base);
                if std::path::Path::new(&idx_path).exists() {
                    found_path = Some(idx_path);
                }
            }
            drop(store);

            match found_path {
                Some(p) => file_name = p,
                None => {
                    if req.ignore_source_file_not_found {
                        let stream = tokio_stream::iter(Vec::new());
                        return Ok(Response::new(Box::pin(stream)));
                    }
                    return Err(Status::not_found(format!(
                        "CopyFile not found ec volume id {}",
                        vid.0
                    )));
                }
            }
        }

        // Open file and read content
        let file = match std::fs::File::open(&file_name) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                if req.ignore_source_file_not_found || req.stop_offset == 0 {
                    let stream = tokio_stream::iter(Vec::new());
                    return Ok(Response::new(Box::pin(stream)));
                }
                return Err(Status::not_found(format!("{}", e)));
            }
            Err(e) => return Err(Status::internal(e.to_string())),
        };

        let metadata = file
            .metadata()
            .map_err(|e| Status::internal(e.to_string()))?;
        let mod_ts_ns = metadata
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_nanos() as i64)
            .unwrap_or(0);

        // Stream the file in 2MB chunks from a blocking reader task instead of
        // materializing the whole file into a Vec first. The previous code
        // pushed every chunk into `results` and only then returned
        // `tokio_stream::iter(results)`, so serving a large volume as a copy
        // source (e.g. during `volume.fix.replication`) held the entire .dat
        // (up to the volume size limit) resident at once and could OOM the
        // process. A bounded channel caps memory at channel_capacity * 2MB and
        // applies backpressure to the reader.
        let stop_offset = req.stop_offset;
        let (tx, rx) =
            tokio::sync::mpsc::channel::<Result<volume_server_pb::CopyFileResponse, Status>>(8);

        tokio::task::spawn_blocking(move || {
            use std::io::Read;
            let buffer_size = 2 * 1024 * 1024u64; // 2MB chunks
            let mut reader = std::io::BufReader::new(file);
            let mut cache = crate::storage::page_cache::ReadCacheDropper::new(
                Some(reader.get_ref()),
                crate::storage::page_cache::OP_COPY,
                true,
            );
            let mut read_offset = 0u64;
            let mut bytes_to_read = stop_offset;
            let mut first = true;

            while bytes_to_read > 0 {
                let chunk_size = std::cmp::min(bytes_to_read, buffer_size) as usize;
                let mut buf = vec![0u8; chunk_size];
                match reader.read(&mut buf) {
                    Ok(0) => break, // EOF
                    Ok(n) => {
                        cache.done(read_offset, n as u64);
                        read_offset += n as u64;
                        let n = std::cmp::min(n, bytes_to_read as usize);
                        buf.truncate(n);
                        let msg = volume_server_pb::CopyFileResponse {
                            file_content: buf,
                            modified_ts_ns: if first { mod_ts_ns } else { 0 },
                        };
                        if tx.blocking_send(Ok(msg)).is_err() {
                            return; // receiver dropped, stop reading
                        }
                        first = false;
                        bytes_to_read -= n as u64;
                    }
                    Err(e) => {
                        let _ = tx.blocking_send(Err(Status::internal(e.to_string())));
                        return;
                    }
                }
            }

            // If no data was sent, still send ModifiedTsNs
            if first && mod_ts_ns != 0 {
                let _ = tx.blocking_send(Ok(volume_server_pb::CopyFileResponse {
                    file_content: vec![],
                    modified_ts_ns: mod_ts_ns,
                }));
            }
        });

        let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
        Ok(Response::new(Box::pin(stream)))
    }

    async fn receive_file(
        &self,
        request: Request<Streaming<volume_server_pb::ReceiveFileRequest>>,
    ) -> Result<Response<volume_server_pb::ReceiveFileResponse>, Status> {
        self.state.check_maintenance()?;

        use tokio::io::AsyncWriteExt;

        let mut stream = request.into_inner();
        // Held while an EC .ecj is received, through the cleanup of a partial
        // file below. Declared before the file so it is dropped after it.
        let mut ecj_write: Option<crate::storage::erasure_coding::ecj_registry::EcjWrite> = None;
        let mut receiving_ec_file: Option<ReceivingEcFile> = None;
        // tokio::fs + BufWriter, as `drain_copy_stream_to_file` below already
        // does: the chunk writes and the final fsync are disk I/O and must not
        // run on the runtime worker that is also driving this stream.
        let mut target_file: Option<tokio::io::BufWriter<tokio::fs::File>> = None;
        let mut file_path: Option<String> = None;
        // A received EC file other than .ecj is written to file_path,
        // <final_path>.<seq>.copying, and renamed to final_path only once it
        // is complete and synced.
        let mut final_path: Option<String> = None;
        let mut bytes_written: u64 = 0;
        let mut resp_error: Option<String> = None;

        let result: Result<(), Status> = async {
            while let Some(req) = stream.message().await? {
                match req.data {
                    Some(volume_server_pb::receive_file_request::Data::Info(info)) => {
                        if file_path.is_some() {
                            resp_error = Some("file info must be sent only once".to_string());
                            break;
                        }
                        if let Err(e) = check_volume_file_extension(&info.ext) {
                            resp_error = Some(e);
                            break;
                        }
                        if let Err(e) = check_volume_collection(&info.collection) {
                            resp_error = Some(e);
                            break;
                        }
                        // Determine file path
                        let path = if info.is_ec_volume {
                            let store = self.state.store.read().unwrap();
                            // std::fs::File::create truncates in place; a mounted
                            // EcVolume holds fds on the same inodes, so overwriting
                            // corrupts live readers.
                            if store.has_ec_volume(VolumeId(info.volume_id)) {
                                let mounted_disks =
                                    store.find_ec_volume_disk_ids(VolumeId(info.volume_id));
                                resp_error = Some(format!(
                                    "ec volume {} is mounted on disk_ids:{:?}; unmount before ReceiveFile",
                                    info.volume_id, mounted_disks
                                ));
                                break;
                            }
                            // disk_id=0 means "unset" (protobuf default), so auto-select
                            // using the same primitive as volume_ec_shards_copy: prefer
                            // a disk that has the EC volume mounted, then a disk that
                            // owns the .ecx on disk (volume not yet mounted — relevant
                            // when shards stream in mid-rebuild before any
                            // VolumeEcShardsMount has happened; see #9212), then any
                            // HDD, then any disk. The free-slot maths uses the
                            // volume's own data-shard count from its .vif so a
                            // custom-ratio volume is not scored as 10+4.
                            let vid = VolumeId(info.volume_id);
                            let dir = if info.disk_id > 0 {
                                let count = store.locations.len();
                                if (info.disk_id as usize) >= count {
                                    resp_error = Some(format!(
                                        "invalid disk_id {}: only have {} disks",
                                        info.disk_id, count
                                    ));
                                    break;
                                }
                                Some(store.locations[info.disk_id as usize].directory.clone())
                            } else {
                                // The mounted-volume refusal above means no disk
                                // holds an in-memory claim here.
                                let data_shards =
                                    store.lookup_ec_data_shards(&info.collection, vid);
                                store
                                    .find_ec_shard_target_location(
                                        &info.collection,
                                        vid,
                                        data_shards,
                                        "",
                                        &[],
                                    )
                                    .map(|i| store.locations[i].directory.clone())
                            };
                            drop(store);
                            let dir = match dir {
                                Some(d) => d,
                                None => {
                                    resp_error = Some("no storage location available".to_string());
                                    break;
                                }
                            };
                            let ec_base = if info.collection.is_empty() {
                                format!("{}", info.volume_id)
                            } else {
                                format!("{}_{}", info.collection, info.volume_id)
                            };
                            format!("{}/{}{}", dir, ec_base, info.ext)
                        } else {
                            let store = self.state.store.read().unwrap();
                            let existing = store
                                .find_volume(VolumeId(info.volume_id))
                                .map(|(_, v)| v.file_name(&info.ext));
                            if let Some(p) = existing {
                                drop(store);
                                if is_live_volume_file_ext(&info.ext) {
                                    resp_error = Some(format!(
                                        "volume {} is mounted; unmount before ReceiveFile",
                                        info.volume_id
                                    ));
                                    break;
                                }
                                p
                            } else if !info.disk_type.is_empty() {
                                // Staged-new-volume mode (EC decode onto a clean peer):
                                // the volume does not exist here yet. Pick a free-slot
                                // disk location of the requested medium and stage the
                                // file as <base><ext>.copying, to be renamed into place
                                // and mounted by VolumeEcShardsToVolume(from_staged).
                                // .idx.copying/.vif.copying are not valid volume names,
                                // so the scanner never half-loads a partial push.
                                let want = DiskType::from_string(&info.disk_type);
                                let staged_vid = VolumeId(info.volume_id);
                                // Don't stage the decoded .dat onto a disk that holds a
                                // shard of this vid. Check the mounted map and the on-disk
                                // files, so an unmounted or orphan shard (on disk, absent
                                // from the map) is caught too.
                                match store.find_free_location_predicate(|l| {
                                    if l.disk_type != want {
                                        return false;
                                    }
                                    if l.ec_volumes().any(|(v, _)| *v == staged_vid) {
                                        return false;
                                    }
                                    let base = crate::storage::volume::volume_file_name(
                                        &l.directory,
                                        &info.collection,
                                        staged_vid,
                                    );
                                    !(0..crate::storage::erasure_coding::ec_shard::MAX_SHARD_COUNT)
                                        .any(|i| {
                                            std::fs::metadata(format!("{}.ec{:02}", base, i))
                                                .map(|m| m.len() > 0)
                                                .unwrap_or(false)
                                        })
                                }, None) {
                                    Some(i) => {
                                        let dir = store.locations[i].directory.clone();
                                        drop(store);
                                        let vfile = if info.collection.is_empty() {
                                            format!("{}/{}", dir, info.volume_id)
                                        } else {
                                            format!("{}/{}_{}", dir, info.collection, info.volume_id)
                                        };
                                        format!("{}{}.copying", vfile, info.ext)
                                    }
                                    None => {
                                        drop(store);
                                        return Err(Status::internal(format!(
                                            "no {} disk location with a free slot for volume {}",
                                            info.disk_type, info.volume_id
                                        )));
                                    }
                                }
                            } else {
                                drop(store);
                                return Err(Status::not_found(format!(
                                    "volume {} not found",
                                    info.volume_id
                                )));
                            }
                        };

                        // The staged copy is created in the task that owns its
                        // guard, so a cancelled RPC cannot create it after the
                        // guard has removed it.
                        let (path, staged_file) = if info.is_ec_volume && info.ext != ".ecj" {
                            let staging = {
                                let path = path.clone();
                                tokio::task::spawn_blocking(move || {
                                    let staging = ReceivingEcFile::begin(&path);
                                    std::fs::File::create(&staging.staged).map(|f| (staging, f))
                                })
                            };
                            let (staging, f) = staging
                                .await
                                .map_err(|e| Status::internal(format!("stage {}: {}", path, e)))?
                                .map_err(|e| {
                                    Status::internal(format!("failed to create file: {}", e))
                                })?;
                            let staged = staging.staged.clone();
                            receiving_ec_file = Some(staging);
                            final_path = Some(path);
                            (staged, Some(tokio::fs::File::from_std(f)))
                        } else {
                            (path, None)
                        };

                        // The mounted check above runs once; a volume can still
                        // mount on this journal while the stream writes it.
                        // Registered as a writer before the file is created,
                        // that mount cannot compact the journal and leave the
                        // rest of the stream in an unlinked inode.
                        if info.is_ec_volume && info.ext == ".ecj" && ecj_write.is_none() {
                            ecj_write = Some(
                                crate::storage::erasure_coding::ecj_registry::begin_ecj_write_async(
                                    &path,
                                )
                                .await,
                            );
                        }

                        let f = match staged_file {
                            Some(f) => f,
                            None => tokio::fs::File::create(&path).await.map_err(|e| {
                                Status::internal(format!("failed to create file: {}", e))
                            })?,
                        };
                        target_file = Some(tokio::io::BufWriter::new(f));
                        file_path = Some(path);
                    }
                    Some(volume_server_pb::receive_file_request::Data::FileContent(content)) => {
                        if let Some(ref mut f) = target_file {
                            // write_all, not write: a short write (ENOSPC, NFS)
                            // would be counted as success for however many
                            // bytes landed, silently shifting later chunks.
                            match f.write_all(&content).await {
                                Ok(()) => bytes_written += content.len() as u64,
                                Err(e) => {
                                    // Match Go: write failures are response-level errors, not gRPC errors
                                    resp_error = Some(format!("failed to write file: {}", e));
                                    break;
                                }
                            }
                        } else {
                            // Go returns protocol violations as response-level errors
                            resp_error = Some("file info must be sent first".to_string());
                            break;
                        }
                    }
                    None => {
                        resp_error = Some("unknown message type".to_string());
                        break;
                    }
                }
            }
            Ok(())
        }
        .await;

        match result {
            Ok(()) => {
                // Flush the BufWriter and fsync, reporting failure through the
                // response `error` field: the caller renames the staged file
                // into place on success, so a swallowed fsync error would
                // publish data that never reached disk.
                if resp_error.is_none()
                    && let Some(ref mut f) = target_file
                {
                    if let Err(e) = f.flush().await {
                        resp_error = Some(format!("failed to flush file: {}", e));
                    } else if let Err(e) = f.get_ref().sync_all().await {
                        resp_error = Some(format!("failed to sync file: {}", e));
                    }
                }
                if resp_error.is_none()
                    && let (Some(staged), Some(fin)) = (&file_path, &final_path)
                {
                    drop(target_file.take());
                    let synced = fin.clone();
                    if let Err(e) = tokio::fs::rename(staged, fin).await {
                        resp_error = Some(format!("rename {} to {}: {}", staged, fin, e));
                    } else if let Err(e) = {
                        if let Some(r) = receiving_ec_file.as_mut() {
                            r.committed = true;
                        }
                        tokio::task::spawn_blocking(move || {
                            crate::storage::volume::fsync_dir(&synced)
                        })
                        .await
                        .unwrap_or_else(|e| Err(std::io::Error::other(e)))
                    } {
                        resp_error = Some(format!("fsync dir of {}: {}", fin, e));
                    }
                }
                // Protocol-level errors are returned in the response body, not
                // gRPC status. Any of them leaves a partial staged file behind;
                // remove it as Go does on a failed write.
                if let Some(err_msg) = resp_error {
                    drop(target_file.take());
                    if let Some(ref p) = file_path {
                        let _ = tokio::fs::remove_file(p).await;
                    }
                    return Ok(Response::new(volume_server_pb::ReceiveFileResponse {
                        error: err_msg,
                        bytes_written: 0,
                    }));
                }
                Ok(Response::new(volume_server_pb::ReceiveFileResponse {
                    error: String::new(),
                    bytes_written,
                }))
            }
            Err(e) => {
                // Clean up partial file on stream error (Go parity: closes file, removes it)
                if let Some(f) = target_file.take() {
                    drop(f);
                }
                if let Some(ref p) = file_path {
                    let _ = tokio::fs::remove_file(p).await;
                }
                Err(e)
            }
        }
    }

    async fn read_needle_blob(
        &self,
        request: Request<volume_server_pb::ReadNeedleBlobRequest>,
    ) -> Result<Response<volume_server_pb::ReadNeedleBlobResponse>, Status> {
        let req = request.into_inner();
        let vid = VolumeId(req.volume_id);
        let offset = req.offset;
        let size = Size(req.size);
        if let Err(msg) = crate::storage::needle::needle::validate_wire_size(size) {
            return Err(failed_read(Status::invalid_argument(msg)));
        }

        let (_, vol) = self.store_read().find_volume(vid).ok_or_else(|| {
            failed_read(Status::not_found(format!("not found volume id {}", vid)))
        })?;

        // Framing: request `size` is body size, but read_needle_blob returns
        // GetActualSize bytes + protobuf tag/len, so body==1<<30 always exceeds
        // GRPC_MAX_MESSAGE_SIZE on the wire after allocation+disk read.
        // Check actual encoded size post-lock (have vol.version() here).
        // The 6-byte headroom is the exact protobuf overhead for this
        // response at the boundary: 1 tag byte (`bytes needle_blob = 1`)
        // plus a 5-byte varint length for sizes near 1 GiB. Sizes whose
        // encoded form still fits are therefore accepted; anything larger
        // is rejected before paying for the disk read.
        let actual = crate::storage::needle::needle::get_actual_size(size, vol.version()) as u64;
        if actual + 6 > crate::server::grpc_client::GRPC_MAX_MESSAGE_SIZE as u64 {
            return Err(failed_read(Status::invalid_argument(format!(
                "needle blob size {} exceeds transport limit",
                actual
            ))));
        }

        let read = disk_io::run(vol.disk(), move || vol.read_needle_blob(offset, size)).await;
        let blob = read.unwrap_or_else(|e| Err(e.into())).map_err(|e| {
            failed_read(Status::internal(format!(
                "read needle blob offset {} size {}: {}",
                offset, size.0, e
            )))
        })?;

        Ok(Response::new(volume_server_pb::ReadNeedleBlobResponse {
            needle_blob: blob,
        }))
    }

    async fn read_needle_meta(
        &self,
        request: Request<volume_server_pb::ReadNeedleMetaRequest>,
    ) -> Result<Response<volume_server_pb::ReadNeedleMetaResponse>, Status> {
        let req = request.into_inner();
        let vid = VolumeId(req.volume_id);
        let needle_id = NeedleId(req.needle_id);

        let (_, vol) = self.store_read().find_volume(vid).ok_or_else(|| {
            failed_read(Status::not_found(format!(
                "not found volume id {} and read needle metadata at ec shards is not supported",
                vid
            )))
        })?;

        let offset = req.offset;
        let size = crate::storage::types::Size(req.size);

        let mut n = Needle {
            id: needle_id,
            flags: 0x08,
            ..Needle::default()
        };
        let read = disk_io::run(vol.disk(), move || {
            vol.read_needle_meta_at(&mut n, offset, size).map(|_| n)
        });
        let n = read
            .await
            .unwrap_or_else(|e| Err(e.into()))
            .map_err(|e| failed_read(Status::internal(format!("read needle meta: {}", e))))?;

        let ttl_str = n.ttl.as_ref().map_or(String::new(), |t| t.to_string());
        Ok(Response::new(volume_server_pb::ReadNeedleMetaResponse {
            cookie: n.cookie.0,
            last_modified: n.last_modified,
            crc: n.checksum.legacy_value(),
            ttl: ttl_str,
            append_at_ns: n.append_at_ns,
        }))
    }

    async fn write_needle_blob(
        &self,
        request: Request<volume_server_pb::WriteNeedleBlobRequest>,
    ) -> Result<Response<volume_server_pb::WriteNeedleBlobResponse>, Status> {
        self.state.check_maintenance()?;
        let req = request.into_inner();
        let vid = VolumeId(req.volume_id);
        let needle_id = NeedleId(req.needle_id);
        let size = Size(req.size);
        if let Err(msg) = crate::storage::needle::needle::validate_wire_size(size) {
            return Err(failed_write(Status::invalid_argument(msg)));
        }

        let vol = {
            let store = self.store_read();
            let (_, vol) = store.find_volume(vid).ok_or_else(|| {
                failed_write(Status::not_found(format!("not found volume id {}", vid)))
            })?;
            vol
        };

        let disk = vol.disk();
        let write = move || match req.repair {
            true => vol.repair_needle(needle_id, &req.needle_blob, size),
            false => vol.write_needle_blob_and_index(needle_id, &req.needle_blob, size),
        };
        let written = disk_io::append(disk, write).await;
        written
            .unwrap_or_else(|e| Err(e.into()))
            .map_err(|e| match e {
                VolumeError::NotRepaired(_) => {
                    failed_write(Status::failed_precondition(e.to_string()))
                }
                e => failed_write(Status::internal(format!(
                    "write blob needle {} size {}: {}",
                    needle_id.0, size.0, e
                ))),
            })?;

        Ok(Response::new(volume_server_pb::WriteNeedleBlobResponse {}))
    }

    type ReadAllNeedlesStream = BoxStream<volume_server_pb::ReadAllNeedlesResponse>;
    async fn read_all_needles(
        &self,
        request: Request<volume_server_pb::ReadAllNeedlesRequest>,
    ) -> Result<Response<Self::ReadAllNeedlesStream>, Status> {
        self.check_grpc_admin_auth(&request)?;
        let req = request.into_inner();
        let state = self.state.clone();

        let (tx, rx) = tokio::sync::mpsc::channel(32);

        tokio::task::spawn_blocking(move || {
            for &raw_vid in &req.volume_ids {
                match read_all_needles_of_volume(&state, VolumeId(raw_vid), &tx) {
                    Ok(()) => {}
                    Err(Some(status)) => {
                        let _ = tx.blocking_send(Err(failed_read(status)));
                        return;
                    }
                    Err(None) => {
                        // receiver dropped
                        crate::metrics::FILE_READ_FAILURES.inc();
                        return;
                    }
                }
            }
        });

        let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
        Ok(Response::new(Box::pin(stream)))
    }

    type VolumeTailSenderStream = BoxStream<volume_server_pb::VolumeTailSenderResponse>;
    async fn volume_tail_sender(
        &self,
        request: Request<volume_server_pb::VolumeTailSenderRequest>,
    ) -> Result<Response<Self::VolumeTailSenderStream>, Status> {
        let req = request.into_inner();
        let vid = VolumeId(req.volume_id);

        let version = {
            let store = self.state.store.read().unwrap();
            let (_, vol) = store
                .find_volume(vid)
                .ok_or_else(|| Status::not_found(format!("not found volume id {}", vid)))?;
            vol.version().0 as u32
        };

        let state = self.state.clone();
        let (tx, rx) = tokio::sync::mpsc::channel(32);

        tokio::spawn(async move {
            let since_ns = req.since_ns;
            let idle_timeout = req.idle_timeout_seconds;
            let mut draining_seconds = idle_timeout as i64;
            let mut position = TailPosition::default();

            loop {
                // The search and the scan are blocking file (or S3) I/O, so
                // each pass runs on a blocking thread and takes and drops the
                // store guard itself (see tail_pass). The heartbeat, the sleep
                // and the draining countdown stay here, so no thread is parked
                // while the stream is idle.
                let pass_state = state.clone();
                let pass_tx = tx.clone();
                let mut reached = position.clone();
                let pass = tokio::task::spawn_blocking(move || {
                    let pass = tail_pass(&pass_state, vid, since_ns, &mut reached, &pass_tx);
                    (pass, reached)
                })
                .await
                .map(|(pass, reached)| {
                    position = reached;
                    pass
                });

                let (sent_any, caught_up) = match pass {
                    Ok(TailPass::Scanned { sent_any }) => (sent_any, !sent_any),
                    Ok(TailPass::Swapping) => (false, false),
                    Ok(TailPass::VolumeGone) => break,
                    Ok(TailPass::ClientGone) => return,
                    Ok(TailPass::Failed(msg)) => {
                        let _ = tx.send(Err(Status::internal(msg))).await;
                        return;
                    }
                    // A panic on the blocking thread must not look like a
                    // clean end of stream to the receiver.
                    Err(e) => {
                        let _ = tx
                            .send(Err(Status::internal(format!(
                                "streamFollow: tail pass for volume {} failed: {}",
                                vid, e
                            ))))
                            .await;
                        return;
                    }
                };

                if !sent_any {
                    // Send heartbeat
                    let msg = volume_server_pb::VolumeTailSenderResponse {
                        is_last_chunk: true,
                        version,
                        ..Default::default()
                    };
                    if tx.send(Ok(msg)).await.is_err() {
                        return;
                    }
                }

                tokio::time::sleep(std::time::Duration::from_secs(2)).await;

                if idle_timeout == 0 {
                    continue;
                }
                if caught_up {
                    draining_seconds -= 1;
                    if draining_seconds <= 0 {
                        return; // EOF
                    }
                } else if sent_any {
                    draining_seconds = idle_timeout as i64;
                }
            }
        });

        let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
        Ok(Response::new(Box::pin(stream)))
    }

    async fn volume_tail_receiver(
        &self,
        request: Request<volume_server_pb::VolumeTailReceiverRequest>,
    ) -> Result<Response<volume_server_pb::VolumeTailReceiverResponse>, Status> {
        self.check_grpc_admin_auth(&request)?;
        let req = request.into_inner();
        let vid = VolumeId(req.volume_id);

        if !self.state.allow_untrusted_remote_endpoints {
            crate::remote_storage::validate_replica_target(&req.source_volume_server)
                .await
                .map_err(|e| {
                    Status::invalid_argument(format!(
                        "invalid source volume server {}: {}",
                        req.source_volume_server, e
                    ))
                })?;
        }

        let instance = {
            let store = self.state.store.read().unwrap();
            let (_, vol) = store.find_volume(vid).ok_or_else(|| {
                Status::not_found(format!("receiver not found volume id {}", vid))
            })?;
            vol.instance()
        };

        // Parse source address and connect
        let source = &req.source_volume_server;
        let grpc_addr = parse_grpc_address(source)
            .map_err(|e| Status::internal(format!("invalid source address {}: {}", source, e)))?;

        let channel = connect_channel_guarded(
            &grpc_addr,
            source,
            self.state.outgoing_grpc_tls.as_ref(),
            GrpcDialOptions::stream(),
            self.state.allow_untrusted_remote_endpoints,
        )
        .await
        .map_err(|e| Status::internal(format!("connect to {}: {}", grpc_addr, e)))?;

        let mut client = volume_server_client(channel);

        // Call VolumeTailSender on source
        let mut stream = client
            .volume_tail_sender(volume_server_pb::VolumeTailSenderRequest {
                volume_id: req.volume_id,
                since_ns: req.since_ns,
                idle_timeout_seconds: req.idle_timeout_seconds,
            })
            .await
            .map_err(|e| Status::internal(format!("volume_tail_sender: {}", e)))?
            .into_inner();

        let state = self.state.clone();
        let mut empty_writes = std::collections::HashMap::new();

        // Receive needles from source and write locally
        while let Some(resp) = stream
            .message()
            .await
            .map_err(|e| Status::internal(format!("recv from tail sender: {}", e)))?
        {
            let needle_header = resp.needle_header;
            let mut needle_body = resp.needle_body;
            let resp_version = resp.version;

            if needle_header.is_empty() {
                continue;
            }

            // Collect all chunks if not last
            if !resp.is_last_chunk {
                // Need to receive remaining chunks
                loop {
                    let chunk = stream
                        .message()
                        .await
                        .map_err(|e| Status::internal(format!("recv chunk: {}", e)))?
                        .ok_or_else(|| Status::internal("unexpected end of tail stream"))?;
                    needle_body.extend_from_slice(&chunk.needle_body);
                    if chunk.is_last_chunk {
                        break;
                    }
                }
            }

            // Parse needle from header + body
            let mut n = Needle::default();
            n.read_header(&needle_header);

            if n.size.0 < 0 {
                return Err(Status::invalid_argument(format!(
                    "unexpected negative needle size {} for needle {}",
                    n.size.0, n.id.0
                )));
            } else if n.size.0 > 0 {
                // Normal needle: parse the body fields (DataSize, Data, flags, etc.)
                n.read_body_v2(&needle_body)
                    .map_err(|e| Status::internal(format!("parse needle body: {}", e)))?;
            } else {
                // Delete tombstone (size == 0): body is checksum + timestamp
                // (V3) or checksum only (V2) + padding. Validate minimum
                // footer length for the protocol version.
                use crate::storage::types::{
                    NEEDLE_CHECKSUM_SIZE, TIMESTAMP_SIZE, VERSION_3, Version,
                };
                let version = Version(resp_version as u8);
                let min_footer = if version >= VERSION_3 {
                    NEEDLE_CHECKSUM_SIZE + TIMESTAMP_SIZE
                } else {
                    NEEDLE_CHECKSUM_SIZE
                };
                if needle_body.len() < min_footer {
                    return Err(Status::invalid_argument(format!(
                        "tombstone needle {} body too short: got {} bytes, need >= {} for version {}",
                        n.id.0,
                        needle_body.len(),
                        min_footer,
                        resp_version
                    )));
                }
                if version >= VERSION_3 {
                    n.append_at_ns = u64::from_be_bytes(
                        needle_body[NEEDLE_CHECKSUM_SIZE..min_footer]
                            .try_into()
                            .unwrap(),
                    );
                }
            }

            // Write needle to local volume
            let vol = {
                let store = state.store.read().unwrap();
                store.writable_volume(vid)
            };
            let vol = vol.map_err(|e| Status::internal(format!("write needle: {}", e)))?;
            if !vol.is_instance(&instance) {
                return Err(Status::internal(format!(
                    "volume {} was replaced during the tail",
                    vid
                )));
            }
            write_tailed_needle(&vol, &mut n, &mut empty_writes)
                .map_err(|e| Status::internal(format!("write needle: {}", e)))?;
        }

        // A move deletes the source next. DataLoss has it keep the source, even
        // one that was readonly before, whose move goes on after any other tail
        // error.
        let vol = {
            let store = state.store.read().unwrap();
            store.find_volume(vid).map(|(_, v)| v)
        };
        let vol = match vol {
            Some(v) if v.is_instance(&instance) => v,
            _ => {
                return Err(Status::internal(format!(
                    "volume {} was unmounted or replaced during the tail",
                    vid
                )));
            }
        };
        tokio::task::spawn_blocking(move || vol.sync_to_disk())
            .await
            .map_err(|e| Status::internal(format!("sync tailed volume {}: {}", vid, e)))?
            .map_err(|e| Status::data_loss(format!("sync tailed volume {}: {}", vid, e)))?;

        Ok(Response::new(
            volume_server_pb::VolumeTailReceiverResponse {},
        ))
    }

    // ---- EC operations ----

    async fn volume_ec_shards_generate(
        &self,
        request: Request<volume_server_pb::VolumeEcShardsGenerateRequest>,
    ) -> Result<Response<volume_server_pb::VolumeEcShardsGenerateResponse>, Status> {
        self.check_grpc_admin_auth(&request)?;
        self.state.check_maintenance()?;
        let req = request.into_inner();
        let vid = VolumeId(req.volume_id);
        let collection = &req.collection;

        // Find the volume's directory and validate collection
        let (dir, idx_dir, vol_version, dat_file_size, expire_at_sec) = {
            let store = self.state.store.read().unwrap();
            let (loc_idx, vol) = store
                .find_volume(vid)
                .ok_or_else(|| Status::not_found(format!("volume {} not found", vid)))?;
            if vol.collection != req.collection {
                return Err(Status::internal(format!(
                    "existing collection:{} unexpected input: {}",
                    vol.collection, req.collection
                )));
            }
            let version = vol.version().0 as u32;
            let dat_size = vol.dat_file_size().unwrap_or(0) as i64;
            let expire_at_sec = vol.expire_at_sec();
            (
                store.locations[loc_idx].directory.clone(),
                store.locations[loc_idx].idx_directory.clone(),
                version,
                dat_size,
                expire_at_sec,
            )
        };

        // Check existing .vif for EC shard config (matching Go's MaybeLoadVolumeInfo).
        // The block size is recomputed by the encode for the current .dat, so
        // only the ratio is carried over from a prior config.
        let (data_shards, parity_shards, _) =
            crate::storage::erasure_coding::ec_volume::read_ec_shard_config(
                &dir, &idx_dir, collection, vid,
            )
            .map_err(|e| {
                tonic::Status::internal(format!("read ec shard config for volume {}: {}", vid.0, e))
            })?;

        // Wipe any EC artifacts from a prior encode so a retry never mixes two
        // runs (Go's UnloadEcVolume + removeStaleEcArtifacts). Evict the
        // in-memory EcVolume first so the unlink frees the inodes instead of
        // leaving open fds serving the old bytes, and sweep every disk: a
        // stale shard on a sibling disk would otherwise be mounted against the
        // new .ecx at reconcile. The source .dat/.idx/.vif are kept.
        let swept = {
            let mut store = self.state.store.write().unwrap();
            store.unload_ec_volume(vid);
            store.locations.iter().try_for_each(|loc| {
                loc.remove_ec_volume_files_full_teardown(collection, vid)
                    .map_err(|e| {
                        Status::internal(format!(
                            "wipe stale EC artifacts for volume {} on {}: {}",
                            vid.0, loc.directory, e
                        ))
                    })
            })
        };
        // The unload dropped mounted shards, so wake the heartbeat now rather
        // than leaving the master to route reads here until the next pulse. A
        // failed sweep has unloaded them too, hence before the `?`.
        self.state.volume_state_notify.notify_one();
        swept?;

        // On any failure before the .vif is committed, remove the freshly
        // written .ecNN, .ecx and generation-0 .ecsum (matching Go's deferred
        // cleanup) so a retry never starts from this run's leftovers.
        let cleanup_encode = || {
            let base = crate::storage::volume::volume_file_name(&dir, collection, vid);
            for i in 0..(data_shards + parity_shards) {
                let _ = std::fs::remove_file(format!("{}.ec{:02}", base, i));
            }
            let _ = std::fs::remove_file(format!("{}.ecx", base));
            let _ = std::fs::remove_file(format!("{}.ecx.tmp", base));
            let _ = std::fs::remove_file(
                crate::storage::erasure_coding::ec_bitrot::bitrot_sidecar_path(&base, 0),
            );
        };

        let block_size = match crate::storage::erasure_coding::ec_encoder::write_ec_files(
            &dir,
            &idx_dir,
            collection,
            vid,
            data_shards as usize,
            parity_shards as usize,
        ) {
            Ok(block_size) => block_size,
            Err(e) => {
                cleanup_encode();
                return Err(Status::internal(e.to_string()));
            }
        };

        // Write .vif file with EC shard metadata
        {
            let base = crate::storage::volume::volume_file_name(&dir, collection, vid);
            let vif_path = format!("{}.vif", base);
            let vif = crate::storage::volume::VifVolumeInfo {
                version: vol_version,
                dat_file_size,
                expire_at_sec,
                ec_shard_config: Some(crate::storage::volume::VifEcShardConfig {
                    data_shards,
                    parity_shards,
                    // This run's identity; the read path rejects a shard from a
                    // different encode run.
                    encode_ts_ns: std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_nanos() as i64,
                    block_size,
                }),
                ..Default::default()
            };
            if let Err(e) = crate::storage::store::save_vif_volume_info(&vif_path, &vif) {
                cleanup_encode();
                return Err(Status::internal(format!("write vif: {}", e)));
            }
        }

        Ok(Response::new(
            volume_server_pb::VolumeEcShardsGenerateResponse {},
        ))
    }

    async fn volume_ec_shards_rebuild(
        &self,
        request: Request<volume_server_pb::VolumeEcShardsRebuildRequest>,
    ) -> Result<Response<volume_server_pb::VolumeEcShardsRebuildResponse>, Status> {
        self.check_grpc_admin_auth(&request)?;
        self.state.check_maintenance()?;
        let req = request.into_inner();
        check_volume_collection(&req.collection).map_err(Status::invalid_argument)?;
        let vid = VolumeId(req.volume_id);
        let collection = &req.collection;

        // Lifecycle lock OUTERMOST: rebuild writes canonical .ecNN/.ecx for this vid;
        // serialize it against a concurrent copy/generate/teardown for the same vid so
        // a teardown wipe cannot clobber rebuilt files (and vice versa). Held across the
        // rebuild IO.
        let _lifecycle = self.state.ec_lifecycle_lock(vid).lock_owned().await;

        // Search ALL locations for shards, pick the best rebuild location
        // (most shards + has .ecx), collect additional dirs.
        // Matches Go's multi-location search in VolumeEcShardsRebuild.
        let base_name = if collection.is_empty() {
            format!("{}", vid.0)
        } else {
            format!("{}_{}", collection, vid.0)
        };

        let store = self.state.store.read().unwrap();
        let mut loc_infos: Vec<LocInfo> = Vec::new();

        for loc in &store.locations {
            // Count shards in this location's directory
            let mut shard_count = 0usize;
            if let Ok(entries) = std::fs::read_dir(&loc.directory) {
                for entry in entries.flatten() {
                    let name = entry.file_name();
                    let name = name.to_string_lossy();
                    if name.starts_with(&format!("{}.ec", base_name)) {
                        let suffix = &name[base_name.len() + 3..];
                        if suffix.len() == 2 && suffix.chars().all(|c| c.is_ascii_digit()) {
                            shard_count += 1;
                        }
                    }
                }
            }

            // Check for .ecx in idx_directory first, then data directory
            let idx_base = format!("{}/{}", loc.idx_directory, base_name);
            let data_base = format!("{}/{}", loc.directory, base_name);
            let has_ecx = std::path::Path::new(&format!("{}.ecx", idx_base)).exists()
                || (loc.idx_directory != loc.directory
                    && std::path::Path::new(&format!("{}.ecx", data_base)).exists());

            if shard_count == 0 && !has_ecx {
                continue;
            }

            loc_infos.push(LocInfo {
                dir: loc.directory.clone(),
                idx_dir: loc.idx_directory.clone(),
                shard_count,
                has_ecx,
            });
        }
        drop(store);

        if loc_infos.is_empty() {
            return Ok(Response::new(
                volume_server_pb::VolumeEcShardsRebuildResponse {
                    rebuilt_shard_ids: vec![],
                },
            ));
        }

        let (rebuild_loc_idx, other_dirs) = match select_rebuild_location(&loc_infos) {
            Some(picked) => picked,
            None => {
                return Ok(Response::new(
                    volume_server_pb::VolumeEcShardsRebuildResponse {
                        rebuilt_shard_ids: vec![],
                    },
                ));
            }
        };

        let mut record = crate::metrics::EcRebuildRecord::start();
        let rebuild_dir = loc_infos[rebuild_loc_idx].dir.clone();
        let rebuild_idx_dir = loc_infos[rebuild_loc_idx].idx_dir.clone();

        // Determine data/parity shard config from rebuild dir
        // The encode-time .dat size resolves the row count the ecx rebuild
        // de-stripes with; 0 leaves it to infer from the padded shard extent.
        // Both lookups search the sibling disks too: the rebuild writes into one
        // location, but a multi-disk server may keep this volume's .vif or its
        // generation-0 .ecsum on another, and defaulting to 10+4 with the
        // legacy layout would reconstruct through the wrong matrix.
        let dat_file_size = crate::storage::erasure_coding::ec_volume::load_vif_info_across_dirs(
            &rebuild_dir,
            &rebuild_idx_dir,
            &other_dirs,
            collection,
            vid,
        )
        .ok()
        .flatten()
        .map(|(v, _)| v.dat_file_size)
        .unwrap_or(0);
        let (data_shards, parity_shards, block_size) =
            crate::storage::erasure_coding::ec_volume::read_ec_shard_config_across_dirs(
                &rebuild_dir,
                &rebuild_idx_dir,
                &other_dirs,
                collection,
                vid,
            )
            .map_err(|e| {
                tonic::Status::internal(format!("read ec shard config for volume {}: {}", vid.0, e))
            })?;
        let total_shards = data_shards + parity_shards;

        // Discover shard files like Go's findShardFile: the rebuild's own data
        // and index directories first, then every sibling directory. Track
        // each present shard's path — a shard the sidecar reclassifies as
        // corrupt is replaced at ITS discovered path, not at the rebuild dir.
        let shard_file_path = |dir: &str, shard_id: ShardId| -> String {
            crate::storage::erasure_coding::ec_shard::EcVolumeShard::new(
                dir, collection, vid, shard_id,
            )
            .file_name()
        };
        let mut shard_dirs: Vec<String> = vec![rebuild_dir.clone()];
        if !rebuild_idx_dir.is_empty() && rebuild_idx_dir != rebuild_dir {
            shard_dirs.push(rebuild_idx_dir.clone());
        }
        shard_dirs.extend(other_dirs.iter().cloned());

        let mut found: Vec<Option<String>> = vec![None; total_shards as usize];
        for shard_id in 0..total_shards as ShardId {
            found[shard_id as usize] = shard_dirs
                .iter()
                .map(|d| shard_file_path(d, shard_id))
                .find(|p| std::path::Path::new(p).exists());
        }

        // Load the generation-0 checksum sidecar the way Go's
        // loadRebuildSidecar does: absent, wrong-generation, or recording no
        // geometry => Off; a self-integrity, geometry, or manifest failure =>
        // Invalid; otherwise On.
        let data_base = crate::storage::volume::volume_file_name(&rebuild_dir, collection, vid);
        let idx_base = crate::storage::volume::volume_file_name(&rebuild_idx_dir, collection, vid);
        let sidecar_dir_refs: Vec<&str> = other_dirs.iter().map(|s| s.as_str()).collect();
        let sidecar_path =
            ec_bitrot::find_bitrot_sidecar(0, &data_base, &idx_base, &sidecar_dir_refs);
        let (prot, bitrot_status) = if sidecar_path.is_empty() {
            (None, ec_bitrot::BitrotStatus::Off)
        } else {
            match ec_bitrot::load_bitrot_sidecar(&sidecar_path) {
                Err(e) => {
                    tracing::warn!(path = %sidecar_path, error = %e, "bitrot: sidecar self-integrity failed");
                    (None, ec_bitrot::BitrotStatus::Invalid)
                }
                Ok(prot) => {
                    if prot.generation != 0 || prot.ec_shard_config.is_none() {
                        (None, ec_bitrot::BitrotStatus::Off)
                    } else if !ec_bitrot::geometry_matches(
                        &prot,
                        data_shards as usize,
                        parity_shards as usize,
                        block_size,
                    ) {
                        tracing::warn!(path = %sidecar_path, "bitrot: sidecar records a different layout than the rebuild uses");
                        (None, ec_bitrot::BitrotStatus::Invalid)
                    } else if let Err(e) = ec_bitrot::validate_manifest(
                        &prot,
                        data_shards as usize,
                        parity_shards as usize,
                    ) {
                        tracing::warn!(path = %sidecar_path, error = %e, "bitrot: sidecar manifest invalid");
                        (None, ec_bitrot::BitrotStatus::Invalid)
                    } else {
                        (Some(prot), ec_bitrot::BitrotStatus::On)
                    }
                }
            }
        };
        let unsafe_ignore_sidecar = req.unsafe_ignore_sidecar;

        // Present/missing/corrupt classification — mirrors pass 1 of Go's
        // generateMissingEcFiles plus its bitrot verify-and-exclude.
        let mut missing: Vec<u32> = Vec::new();
        let mut corrupt_owned: Vec<(u32, String)> = Vec::new();
        let mut present = vec![false; total_shards as usize];
        let mut present_count = 0usize;
        for shard_id in 0..total_shards as usize {
            match &found[shard_id] {
                None => missing.push(shard_id as u32),
                Some(p) => {
                    let size = std::fs::metadata(p).map(|m| m.len()).unwrap_or(0);
                    if size == 0 {
                        // Zero-sized residue is a failed operation's leftover,
                        // not a shard: exclude it from inputs and regenerate
                        // over it in place, like a reclassified-corrupt shard.
                        tracing::warn!(shard = shard_id, path = %p, "zero-sized shard; excluding from rebuild inputs and regenerating");
                        corrupt_owned.push((shard_id as u32, p.clone()));
                    } else {
                        present[shard_id] = true;
                        present_count += 1;
                    }
                }
            }
        }

        match bitrot_status {
            ec_bitrot::BitrotStatus::Invalid => {
                if !unsafe_ignore_sidecar {
                    return Err(Status::internal(format!(
                        "bitrot sidecar for {} is malformed/unverifiable; refusing to rebuild (pass unsafe_ignore_sidecar to override)",
                        base_name
                    )));
                }
                tracing::warn!(base = %base_name, "bitrot sidecar is malformed/unverifiable; proceeding because unsafe_ignore_sidecar is set");
            }
            ec_bitrot::BitrotStatus::On if !unsafe_ignore_sidecar => {
                let prot = prot.as_ref().unwrap();
                let mut corrupt: Vec<u32> = Vec::new();
                for shard_id in 0..total_shards as usize {
                    if !present[shard_id] {
                        continue;
                    }
                    let Some(entry) = ec_bitrot::shard_checksums(prot, shard_id as u32) else {
                        continue;
                    };
                    let p = found[shard_id].as_ref().unwrap();
                    match ec_bitrot::verify_shard_file_blocks(p, entry, prot.block_size as i64) {
                        Err(e) => {
                            // A read error means we cannot trust this shard as
                            // a Reed-Solomon input: exclude it rather than
                            // silently feeding possibly-corrupt bytes into
                            // reconstruction.
                            tracing::warn!(shard = shard_id, error = %e, "bitrot: failed to verify present shard; excluding it");
                            corrupt.push(shard_id as u32);
                        }
                        Ok(mismatched) if !mismatched.is_empty() => {
                            corrupt.push(shard_id as u32);
                        }
                        _ => {}
                    }
                }
                if !corrupt.is_empty() {
                    // Wholesale-mismatch guard (RS-arbiter conservative form):
                    // localized bitrot touches a few shards; a stale/wrong
                    // sidecar mismatches more than parity_shards.
                    if corrupt.len() > parity_shards as usize {
                        return Err(Status::internal(format!(
                            "bitrot sidecar suspect for {}: {}/{} present shards mismatch (> parity {}); refusing to rebuild (pass unsafe_ignore_sidecar to override)",
                            base_name,
                            corrupt.len(),
                            present_count,
                            parity_shards
                        )));
                    }
                    if present_count - corrupt.len() < data_shards as usize {
                        return Err(Status::internal(format!(
                            "bitrot: only {} verified-good shards for {}, need {} data shards; sidecar may be stale (pass unsafe_ignore_sidecar to override)",
                            present_count - corrupt.len(),
                            base_name,
                            data_shards
                        )));
                    }
                    for shard_id in corrupt {
                        tracing::warn!(
                            shard = shard_id,
                            "bitrot: present shard fails checksum; excluding from rebuild inputs and regenerating"
                        );
                        let p = found[shard_id as usize].take().unwrap();
                        present[shard_id as usize] = false;
                        present_count -= 1;
                        corrupt_owned.push((shard_id, p));
                    }
                }
            }
            _ => {}
        }

        // Everything the rebuild (re)writes: genuinely missing plus
        // reclassified-corrupt. The response — and any failure after this
        // point — must report the whole set, since the caller keeps copies
        // the rebuild regenerated in place.
        let mut rebuilt: Vec<u32> = missing.clone();
        rebuilt.extend(corrupt_owned.iter().map(|(id, _)| *id));
        rebuilt.sort_unstable();

        if !rebuilt.is_empty() && present_count < data_shards as usize {
            return Err(Status::internal(format!(
                "not enough shards to rebuild {}: found {} shards, need at least {} (data shards), missing shards: {:?}",
                base_name, present_count, data_shards, rebuilt
            )));
        }

        // Rebuild missing and corrupt shards, searching all locations for
        // input shards. This takes a single flat list — the shape Go's
        // RebuildEcFiles uses — so unlike the resolvers above it cannot be
        // handed the rebuild's own index directory separately, and a split
        // -dir/-dir.idx location keeps its .ecx and .vif there. Go's
        // additionalDirs carries that directory for the same reason. Nothing
        // missing skips only the regeneration: a retry after a failed earlier
        // attempt still owes the .ecx rebuild and the mounted-handle repoint
        // below.
        let mut rebuild_search_dirs: Vec<String> = other_dirs.clone();
        if !rebuild_idx_dir.is_empty() && rebuild_idx_dir != rebuild_dir {
            rebuild_search_dirs.push(rebuild_idx_dir.clone());
        }
        let other_dir_refs: Vec<&str> = rebuild_search_dirs.iter().map(|s| s.as_str()).collect();
        if !rebuilt.is_empty() {
            crate::storage::erasure_coding::ec_encoder::rebuild_ec_files(
                &rebuild_dir,
                collection,
                vid,
                &missing,
                &corrupt_owned,
                data_shards as usize,
                parity_shards as usize,
                &other_dir_refs,
                prot.as_ref().filter(|_| {
                    bitrot_status == ec_bitrot::BitrotStatus::On && !unsafe_ignore_sidecar
                }),
            )
            .map_err(|e| Status::internal(format!("RebuildEcFiles: {}", e)))?;
        }

        // Rebuild .ecx; use idx_directory with fallback to data directory
        let ecx_base = format!("{}/{}", rebuild_idx_dir, base_name);
        let ecx_rebuild_dir = if std::path::Path::new(&format!("{}.ecx", ecx_base)).exists() {
            rebuild_idx_dir
        } else if rebuild_idx_dir != rebuild_dir {
            rebuild_dir.clone()
        } else {
            rebuild_idx_dir
        };

        // .ecx may live in a different directory than the data shards (split
        // data/idx layout). Ensure rebuild_dir is searchable for data shards
        // even when it isn't the chosen .ecx rebuild directory and isn't
        // already covered by other_dir_refs.
        let mut ecx_dir_refs: Vec<&str> =
            Vec::with_capacity(other_dir_refs.len() + usize::from(ecx_rebuild_dir != rebuild_dir));
        if ecx_rebuild_dir != rebuild_dir {
            ecx_dir_refs.push(rebuild_dir.as_str());
        }
        ecx_dir_refs.extend(other_dir_refs.iter().copied());

        // A mounted volume folds its .ecj into the live .ecx in place —
        // the same path Go takes under LockDeletionJournal — so readers
        // searching the open index never watch it get truncated. Only an
        // unmounted index takes the full regen; nothing holds it open to
        // interrupt. Either failure still owes the caller the regenerated
        // ids — the shards are already written and its deferred cleanup
        // would delete the copies as strays without them.
        let mut folded = false;
        {
            let mut store = self.state.store.write().unwrap_or_else(|e| e.into_inner());
            let loc_idx = store
                .locations
                .iter()
                .position(|loc| loc.directory == rebuild_dir);
            if let Some(loc_idx) = loc_idx {
                if let Some(ev) = store.locations[loc_idx].find_ec_volume_mut(vid) {
                    let journal_path = ev.ecj_file_name();
                    // Held through the siblings' adoption: a delete through
                    // another disk's handle must land before the fold reads
                    // the file or after that handle is repointed.
                    let path_lock = ev.journal_path_lock();
                    let _path = crate::storage::erasure_coding::ec_volume::lock_path(&path_lock);
                    let fold = ev.rebuild_ecx_from_journal();
                    // The fold replaced a journal other disks may share:
                    // repoint their handles before dropping the path lock,
                    // or their next delete lands on the detached inode. A
                    // fold that failed after removing the file (only once
                    // its tombstones are synced) still owes them that, and
                    // one sibling's failure must not skip the rest.
                    let replaced =
                        fold.is_ok() || !std::path::Path::new(&journal_path).exists();
                    let mut result = fold;
                    if replaced {
                        let key_for = crate::storage::erasure_coding::ecj_registry::key_for;
                        let journal_key = key_for(&journal_path);
                        for (i, loc) in store.locations.iter_mut().enumerate() {
                            if i == loc_idx {
                                continue;
                            }
                            if let Some(other) = loc.find_ec_volume_mut(vid) {
                                if key_for(&other.ecj_file_name()) == journal_key {
                                    if let Err(e) = other.adopt_folded_journal() {
                                        result = result.and(Err(e));
                                    }
                                }
                            }
                        }
                    }
                    result.map_err(|e| {
                        status_internal_with_rebuild_ids(
                            format!("RebuildEcxFile: {}", e),
                            &rebuilt,
                        )
                    })?;
                    folded = true;
                }
            }
        }
        if !folded {
            crate::storage::erasure_coding::ec_encoder::rebuild_ecx_file(
                &ecx_rebuild_dir,
                collection,
                vid,
                data_shards as usize,
                block_size,
                dat_file_size,
                &ecx_dir_refs,
            )
            .map_err(|e| {
                status_internal_with_rebuild_ids(format!("RebuildEcxFile: {}", e), &rebuilt)
            })?;
        }

        // Repoint every mounted handle of this volume at the file now on
        // disk, not just this run's outputs — mirrors Go's repoint loop in
        // VolumeEcShardsRebuild: a shard an earlier rebuild wrote on another
        // disk is "present" this run and never re-enters `missing`, yet its
        // mounted handle still serves the detached inode.
        {
            let mut store = self.state.store.write().unwrap_or_else(|e| e.into_inner());
            for loc_idx in 0..store.locations.len() {
                let mounted: Vec<ShardId> = match store.locations[loc_idx].find_ec_volume(vid) {
                    Some(ev) => ev
                        .shards
                        .iter()
                        .enumerate()
                        .filter_map(|(i, s)| s.as_ref().map(|_| i as ShardId))
                        .collect(),
                    None => continue,
                };
                for shard_id in mounted {
                    if store.locations[loc_idx]
                        .reopen_ec_shard(vid, shard_id)
                        .is_ok()
                    {
                        continue;
                    }
                    // The mounted disk lost the file and the rebuild wrote it
                    // elsewhere — or it is unreadable in place. Drop the stale
                    // handle and remount from whichever local disk holds the
                    // rebuilt file; a shard that cannot be remounted stays
                    // unmounted rather than serving replaced bytes.
                    store.locations[loc_idx].unmount_ec_shards(vid, &[shard_id]);
                    if let Err(e) = store.mount_ec_shard(vid, collection, shard_id, "") {
                        tracing::warn!(
                            "rebuilt ec shard {}.{} left unmounted: {}",
                            vid.0,
                            shard_id,
                            e
                        );
                    }
                }
            }
        }

        record.succeeded();
        Ok(Response::new(
            volume_server_pb::VolumeEcShardsRebuildResponse {
                rebuilt_shard_ids: rebuilt,
            },
        ))
    }

    async fn volume_ec_shards_copy(
        &self,
        request: Request<volume_server_pb::VolumeEcShardsCopyRequest>,
    ) -> Result<Response<volume_server_pb::VolumeEcShardsCopyResponse>, Status> {
        self.check_grpc_admin_auth(&request)?;
        self.state.check_maintenance()?;
        let req = request.into_inner();
        check_volume_collection(&req.collection).map_err(Status::invalid_argument)?;
        let vid = VolumeId(req.volume_id);

        if !self.state.allow_untrusted_remote_endpoints {
            crate::remote_storage::validate_replica_target(&req.source_data_node)
                .await
                .map_err(|e| {
                    Status::invalid_argument(format!(
                        "invalid source data node {}: {}",
                        req.source_data_node, e
                    ))
                })?;
        }

        // Validate wire shard ids at the boundary: ShardId is u8 but only
        // 0..MAX_SHARD_COUNT are valid. Rejects 256 (would truncate to 0)
        // and 270 (would alias 14).
        let mut shard_ids: Vec<ShardId> = Vec::with_capacity(req.shard_ids.len());
        for &sid in &req.shard_ids {
            let sid = shard_id_try_from(sid).map_err(Status::invalid_argument)?;
            if !shard_ids.contains(&sid) {
                shard_ids.push(sid);
            }
        }

        // Overlapping copies of one vid would share the staged index, and a
        // failed one's cleanup guards would remove shards another committed.
        let lifecycle = self.state.ec_lifecycle_lock(vid).lock_owned().await;
        // The copy, and the cleanup of a failed one, run to completion like Go's
        // even if the caller goes away: dropping them mid-await would release
        // the lock while file operations they started are still landing.
        let svc = VolumeGrpcService {
            state: self.state.clone(),
        };
        let request_id = crate::server::request_id::current_request_id();
        let collection = req.collection.clone();
        let source = req.source_data_node.clone();
        let wire_shard_ids = req.shard_ids.clone();
        let report = move |status: &Status| {
            let reason = ec_shard_copy_failure_reason(status);
            crate::metrics::EC_SHARD_COPY_FAILURES
                .with_label_values(&[collection.as_str(), reason])
                .inc();
            tracing::warn!(
                "VolumeEcShardsCopy volume {} shards {:?} from {} failed ({}): {}",
                vid,
                wire_shard_ids,
                source,
                reason,
                status.message()
            );
        };
        let task_report = report.clone();
        tokio::spawn(async move {
            let _lifecycle = lifecycle;
            let copy = svc.volume_ec_shards_copy_locked(req, vid, shard_ids);
            let result = match request_id {
                Some(id) => crate::server::request_id::scope_request_id(id, copy).await,
                None => copy.await,
            };
            if let Err(status) = &result {
                task_report(status);
            }
            result
        })
        .await
        .map_err(|e| {
            let status = Status::internal(format!("VolumeEcShardsCopy volume {}: {}", vid, e));
            report(&status);
            status
        })?
    }

    /// Allowed in maintenance mode: like `volume_delete` it only removes data, and
    /// evacuating EC shards off a server in maintenance mode ends here (issue #11066).
    async fn volume_ec_shards_delete(
        &self,
        request: Request<volume_server_pb::VolumeEcShardsDeleteRequest>,
    ) -> Result<Response<volume_server_pb::VolumeEcShardsDeleteResponse>, Status> {
        self.check_grpc_admin_auth(&request)?;
        let req = request.into_inner();
        check_volume_collection(&req.collection).map_err(Status::invalid_argument)?;
        let vid = VolumeId(req.volume_id);

        if req.full_teardown {
            // Both teardowns hold the lifecycle lock that copies, mounts and rebuilds
            // of this vid hold, so a fenced teardown's generation check and removal
            // cannot straddle the install of a newer generation.
            let _lifecycle = self.state.ec_lifecycle_lock(vid).lock_owned().await;
            if req.encode_ts_ns == 0 {
                // Blanket teardown (shell pre-encode cleanup / pre-upgrade caller): evict
                // the volume and wipe every EC artifact for it on every disk, not just the
                // listed shards, so a remote node retains no stale generation a fresh copy
                // collides with. Echo the acknowledgement so the caller can tell a
                // pre-upgrade server apart.
                //
                // Unload every disk holding the vid (Go's Store.UnloadEcVolume):
                // each registration returns its descriptors and ec_shards gauge.
                {
                    let mut store = self.state.store.write().unwrap();
                    store.unload_ec_volume(vid);
                    for loc in &store.locations {
                        loc.remove_ec_volume_files_full_teardown(&req.collection, vid)
                            .map_err(|e| {
                                Status::internal(format!(
                                    "full teardown of ec volume {} on {}: {}",
                                    req.volume_id, loc.directory, e
                                ))
                            })?;
                    }
                }
            } else {
                // Generation-fenced teardown (stale-worker pre-distribute cleanup): wipe
                // only a disk whose .vif generation is strictly OLDER than the request;
                // preserve same-or-newer, generation 0 (recovered/pre-upgrade live volume),
                // and an unreadable .vif, so a stale run never wipes a newer run's live
                // shards. Unload and remove only the strictly-older disks, never node-wide.
                let mut store = self.state.store.write().unwrap();
                for disk_id in 0..store.locations.len() {
                    let disk_gen =
                        store.locations[disk_id].ec_generation_ts_ns(&req.collection, vid);
                    let older = matches!(disk_gen, Some(g) if g > 0 && g < req.encode_ts_ns);
                    if !older {
                        tracing::info!(
                            volume_id = vid.0,
                            disk_id,
                            ?disk_gen,
                            req = req.encode_ts_ns,
                            "ec full teardown preserved: generation not older than request"
                        );
                        continue;
                    }
                    store.locations[disk_id].unload_ec_volume(vid);
                    store.locations[disk_id]
                        .remove_ec_volume_files_full_teardown(&req.collection, vid)
                        .map_err(|e| {
                            Status::internal(format!(
                                "fenced teardown of ec volume {} on {}: {}",
                                req.volume_id, store.locations[disk_id].directory, e
                            ))
                        })?;
                }
            }
            self.state.volume_state_notify.notify_one();
            return Ok(Response::new(
                volume_server_pb::VolumeEcShardsDeleteResponse {
                    full_teardown_done: true,
                },
            ));
        }

        if req.delete_generations_older_than > 0 {
            // Post-commit cleanup of a 2PC generation switch: the committed
            // generation has been promoted to the canonical names, so only the
            // staged <base>.*.v<N> files strictly older than the threshold are
            // superseded and safe to remove. Versioned files are never mounted,
            // so nothing needs to be unloaded first.
            // Snapshot the base names under the lock; the filesystem sweep runs
            // after it is dropped so a slow disk cannot stall the store.
            let mut bases = Vec::new();
            {
                let store = self.state.store.read().unwrap();
                for loc in &store.locations {
                    bases.push(crate::storage::volume::volume_file_name(
                        &loc.directory,
                        &req.collection,
                        vid,
                    ));
                    if loc.idx_directory != loc.directory {
                        bases.push(crate::storage::volume::volume_file_name(
                            &loc.idx_directory,
                            &req.collection,
                            vid,
                        ));
                    }
                }
            }
            for base in &bases {
                crate::storage::erasure_coding::ec_shard::remove_ec_generation_files(
                    base,
                    req.delete_generations_older_than,
                )
                .map_err(|e| {
                    Status::internal(format!(
                        "ec generation cleanup of volume {} on {}: {}",
                        req.volume_id, base, e
                    ))
                })?;
            }
            self.state.volume_state_notify.notify_one();
            return Ok(Response::new(
                volume_server_pb::VolumeEcShardsDeleteResponse {
                    full_teardown_done: false,
                },
            ));
        }

        // A copy's staged shards are invisible to the last-shard check, so wait
        // for it rather than remove the index it is about to need.
        let _lifecycle = self.state.ec_lifecycle_lock(vid).lock_owned().await;
        let mut store = self.state.store.write().unwrap();
        let mut shard_ids: Vec<ShardId> = Vec::with_capacity(req.shard_ids.len());
        for &sid in &req.shard_ids {
            shard_ids.push(shard_id_try_from(sid).map_err(Status::invalid_argument)?);
        }
        let delete_result = store.delete_ec_shards(vid, &req.collection, &shard_ids);
        // The shards are already deleted and unmounted even when a staged-
        // generation sweep failed, so the state notification must still go out.
        drop(store);
        self.state.volume_state_notify.notify_one();
        delete_result.map_err(|e| {
            Status::internal(format!(
                "delete ec shards of volume {} in {}: {}",
                req.volume_id, req.collection, e
            ))
        })?;
        Ok(Response::new(
            volume_server_pb::VolumeEcShardsDeleteResponse {
                full_teardown_done: false,
            },
        ))
    }

    async fn volume_ec_shards_mount(
        &self,
        request: Request<volume_server_pb::VolumeEcShardsMountRequest>,
    ) -> Result<Response<volume_server_pb::VolumeEcShardsMountResponse>, Status> {
        let req = request.into_inner();
        check_volume_collection(&req.collection).map_err(Status::invalid_argument)?;
        let vid = VolumeId(req.volume_id);

        // Pre-validate the ENTIRE batch before any mutation: validating inside
        // the mount loop would mount a prefix (e.g. shard 0 of [0, 32]) and
        // then fail, leaving a partial mutation while skipping the sidecar
        // reload + notify below. Reject up front so invalid batches change no
        // state.
        // Validate wire shard ids at the boundary (rejects truncation aliases like 256→0).
        let mut validated: Vec<ShardId> = Vec::with_capacity(req.shard_ids.len());
        for &sid in &req.shard_ids {
            validated.push(shard_id_try_from(sid).map_err(Status::invalid_argument)?);
        }

        // Fetch a missing .ecx from a peer first so on-disk shards that never had
        // a local index can be mounted (issue #10104). Driven on demand by
        // ec.rebuild. volume_id 0 recovers every orphan on this server, including
        // volumes the master never learned about.
        // Like Go's, recovery runs to completion if the caller goes away, so
        // the lifecycle lock it holds outlives the journal merge it started.
        if req.recover_missing_index {
            let state = self.state.clone();
            let filter_vid = req.volume_id;
            tokio::spawn(async move {
                crate::server::store_ec::recover_missing_ec_indexes(&state, filter_vid).await;
                state.volume_state_notify.notify_one();
            })
            .await
            .map_err(|e| {
                Status::internal(format!("recover missing EC index of {}: {}", filter_vid, e))
            })?;
        }

        // Mount one shard at a time, returning error on first failure.
        // Matches Go: for _, shardId := range req.ShardIds { err = vs.store.MountEcShards(...) }
        // A failed shard stops the batch, but the shards mounted before it still
        // get the sidecar reload and the heartbeat notify below. Like Go's
        // MountEcShards, wait out an in-flight copy, whose failure cleanup would
        // remove a shard mounted meanwhile.
        let _lifecycle = self.state.ec_lifecycle_lock(vid).lock_owned().await;
        let mut store = self.state.store.write().unwrap();
        let mut mount_err = None;
        for &shard_id in &validated {
            let held_before = ec_shard_disks(&store, vid, shard_id);
            let disk =
                match store.mount_ec_shard(vid, &req.collection, shard_id, &req.source_disk_type) {
                    Ok(disk) => disk,
                    Err(e) => {
                        mount_err = Some(Status::internal(format!(
                            "mount {}.{}: {}",
                            req.volume_id, shard_id, e
                        )));
                        break;
                    }
                };
            // Mirrors Go's MountEcShards: a caller moving the shard here keeps
            // its source copy, and the heartbeat never announces it. A shard
            // this call mounted is dropped again, so it does not draw later
            // copies to the same disk.
            if store.locations[disk]
                .find_ec_volume(vid)
                .is_some_and(|ecv| ecv.get_io_error_state().2)
            {
                if !held_before.contains(&disk) {
                    store.locations[disk].unmount_ec_shards(vid, &[shard_id]);
                }
                mount_err = Some(Status::internal(format!(
                    "mount {}.{}: ec volume is quarantined after IO errors, shard not announced",
                    req.volume_id, shard_id
                )));
                break;
            }
        }
        // A delivery can bring the checksum manifest alongside the shards, but
        // the receive path only writes the file. When this server already had
        // the volume mounted, the EcVolume in memory keeps whatever protection
        // state it resolved at mount — off, for a volume whose sidecar arrives
        // now — until a remount. Re-resolve it here, where the shards it
        // describes have just been added.
        //
        // Every per-disk runtime, not just the first: a vid mounts as one
        // EcVolume per disk, the delivery lands the .ecsum on one of them, and
        // the first-match lookup would leave the siblings reporting no
        // protection. Each re-resolves against its own data and index
        // directories, so a shared -dir.idx reaches all of them.
        // Resolving across every EC metadata directory is what makes that
        // reload mean something: startup mirroring gives each shard-bearing
        // disk its own .ecx/.ecj/.vif but deliberately not the sidecar, so a
        // runtime restricted to its own two directories would find nothing
        // however often it reloaded. One delivered copy, reachable from all.
        let ec_metadata_dirs = store.ec_metadata_dirs();
        for ec_vol in store.find_all_ec_volumes_mut(vid) {
            let _ = ec_vol.reload_bitrot_sidecar(&ec_metadata_dirs);
        }
        drop(store);
        self.state.volume_state_notify.notify_one();
        if let Some(status) = mount_err {
            return Err(status);
        }

        Ok(Response::new(
            volume_server_pb::VolumeEcShardsMountResponse {},
        ))
    }

    async fn volume_ec_shards_unmount(
        &self,
        request: Request<volume_server_pb::VolumeEcShardsUnmountRequest>,
    ) -> Result<Response<volume_server_pb::VolumeEcShardsUnmountResponse>, Status> {
        self.check_grpc_admin_auth(&request)?;
        let req = request.into_inner();
        let vid = VolumeId(req.volume_id);

        // Pre-validate the ENTIRE batch before acquiring the write lock or
        // mutating: validating inside the unmount loop would unmount a prefix
        // (e.g. shard 0 of [0, 32]) and then fail, leaving a partial mutation.
        // Reject up front so invalid batches change no state. Auth stays first.
        // Validate wire shard ids at the boundary (rejects truncation aliases like 256→0).
        let mut validated: Vec<ShardId> = Vec::with_capacity(req.shard_ids.len());
        for &sid in &req.shard_ids {
            validated.push(shard_id_try_from(sid).map_err(Status::invalid_argument)?);
        }

        // Unmount one shard at a time, returning error on first failure.
        // Matches Go: for _, shardId := range req.ShardIds { err = vs.store.UnmountEcShards(...) }
        let mut store = self.state.store.write().unwrap();
        for &shard_id in &validated {
            store
                .unmount_ec_shard(vid, shard_id, req.encode_ts_ns)
                .map_err(|e| {
                    Status::internal(format!("unmount {}.{}: {}", req.volume_id, shard_id, e))
                })?;
        }
        drop(store);
        self.state.volume_state_notify.notify_one();
        Ok(Response::new(
            volume_server_pb::VolumeEcShardsUnmountResponse {},
        ))
    }

    type VolumeEcShardReadStream = BoxStream<volume_server_pb::VolumeEcShardReadResponse>;
    async fn volume_ec_shard_read(
        &self,
        request: Request<volume_server_pb::VolumeEcShardReadRequest>,
    ) -> Result<Response<Self::VolumeEcShardReadStream>, Status> {
        let req = request.into_inner();
        if req.size < 0 {
            return Err(Status::invalid_argument(format!(
                "invalid read size {}",
                req.size
            )));
        }
        let vid = VolumeId(req.volume_id);
        let shard_id = shard_id_try_from(req.shard_id).map_err(Status::invalid_argument)?;

        let results = read_ec_shard_for_peer(&self.state, req, vid, shard_id).await?;
        Ok(Response::new(Box::pin(tokio_stream::iter(results))))
    }

    async fn volume_ec_blob_delete(
        &self,
        request: Request<volume_server_pb::VolumeEcBlobDeleteRequest>,
    ) -> Result<Response<volume_server_pb::VolumeEcBlobDeleteResponse>, Status> {
        self.state.check_maintenance()?;
        let req = request.into_inner();
        let vid = VolumeId(req.volume_id);
        let needle_id = NeedleId(req.file_key);

        // The store lock only resolves the volume: the lookup runs without a
        // lock, the append and its fsync under the volume's journal lock, so a
        // slow disk stalls deletes of this volume, not every store reader. The decode
        // tail is checked under that journal lock (see journal_delete_local).
        loop {
            // Each disk holding shards of the volume mounts its own runtime
            // with its own deletion set, and a shard read checks the runtime
            // of the disk that holds the shard, so every runtime records the
            // delete. Go's handler locates the needle first: absent from the
            // first runtime fails the RPC so the caller moves to the next
            // holder; an existing tombstone is a no-op. An unmounted volume
            // is a no-op too. A retry on this server resolves the volume
            // through the first runtime, so it records last: a failure on
            // any other leaves it live and the retry fans out again.
            let journals = ec_journals(&self.state.store.read().unwrap(), vid);
            let committed = journal_delete(&self.state, vid, needle_id, journals).await;
            match committed {
                Ok(true) => {
                    return Ok(Response::new(
                        volume_server_pb::VolumeEcBlobDeleteResponse {},
                    ));
                }
                Ok(false) => {
                    return Err(Status::not_found(format!(
                        "needle {} not in ec volume {}",
                        needle_id, req.volume_id
                    )));
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    wait_ec_decode_tail(&self.state, vid).await;
                }
                // Unmounted or remounted since it was resolved: resolve again.
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(Status::internal(e.to_string())),
            }
        }
    }

    async fn volume_ec_shards_to_volume(
        &self,
        request: Request<volume_server_pb::VolumeEcShardsToVolumeRequest>,
    ) -> Result<Response<volume_server_pb::VolumeEcShardsToVolumeResponse>, Status> {
        self.check_grpc_admin_auth(&request)?;
        self.state.check_maintenance()?;
        let req = request.into_inner();
        check_volume_collection(&req.collection).map_err(Status::invalid_argument)?;
        let vid = VolumeId(req.volume_id);

        // Staged mode: the caller decoded off-box and streamed the normal volume
        // here as <base><ext>.copying (ReceiveFile staged-new-volume mode). Adopt
        // those files as a normal volume — rename .copying into place under a .note
        // marker, then mount. This server holds no EC shards for the vid, so there
        // is no in-place decode to run.
        if req.from_staged {
            // An in-place decode in flight for this vid is rebuilding the
            // same .dat/.idx the staged files would overwrite. Claim the
            // vid for the adoption rather than hold the set lock through
            // it — the same exclusion for this vid, while unrelated mounts
            // and decode claims stay unblocked.
            if !self
                .state
                .ec_decodes_in_flight
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(vid)
            {
                return Err(Status::unavailable(format!(
                    "ec volume {} is already being decoded",
                    req.volume_id
                )));
            }
            let _claim = EcDecodeClaim(&self.state, vid);
            // Same window as volume_mount: the renames and the mount below
            // register the volume, and an in-flight copy of it rewrites the
            // destination files. The claim covers the whole adoption.
            let _copy_claim = claim_volume_against_copy(&self.state, vid)?;
            let want = DiskType::from_string(&req.disk_type);
            let base = {
                let store = self.state.store.read().unwrap();
                if store.has_volume(vid) {
                    return Err(Status::internal(format!(
                        "staged volume {} already exists on this server",
                        req.volume_id
                    )));
                }
                let mut base: Option<String> = None;
                for loc in store.locations.iter() {
                    if loc.disk_type != want {
                        continue;
                    }
                    let candidate = if req.collection.is_empty() {
                        format!("{}/{}", loc.directory, req.volume_id)
                    } else {
                        format!("{}/{}_{}", loc.directory, req.collection, req.volume_id)
                    };
                    if std::path::Path::new(&format!("{}.dat.copying", candidate)).exists() {
                        base = Some(candidate);
                        break;
                    }
                }
                base
            }
            .ok_or_else(|| {
                Status::not_found(format!(
                    "staged volume {}: no .dat.copying found on a {} disk",
                    req.volume_id, req.disk_type
                ))
            })?;

            for ext in [".dat", ".idx", ".vif"] {
                if !std::path::Path::new(&format!("{}{}.copying", base, ext)).exists() {
                    return Err(Status::not_found(format!(
                        "staged volume {} missing {}.copying",
                        req.volume_id, ext
                    )));
                }
            }

            // .note in-progress marker (VolumeCopy discipline): a crash mid-rename
            // leaves a .note that fails the load and sweeps the partial volume.
            let note = format!("{}.note", base);
            std::fs::write(&note, format!("adopting decoded volume {}", req.volume_id))
                .map_err(|e| Status::internal(format!("write .note: {}", e)))?;

            // Rename staged files into place, then drop the .note before mounting —
            // a volume that still carries a .note is swept by the load scan.
            for ext in [".vif", ".dat", ".idx"] {
                let src = format!("{}{}.copying", base, ext);
                let dst = format!("{}{}", base, ext);
                if let Err(e) = std::fs::rename(&src, &dst) {
                    let _ = std::fs::remove_file(&note);
                    return Err(Status::internal(format!("rename staged {}: {}", ext, e)));
                }
            }
            let _ = std::fs::remove_file(&note);

            {
                let mut store = self.state.store.write().unwrap();
                store
                    .mount_volume_by_id(vid, Some(req.collection.as_str()))
                    .map_err(|e| {
                        Status::internal(format!("mount staged volume {}: {}", req.volume_id, e))
                    })?;
            }
            self.state.volume_state_notify.notify_one();
            tracing::info!(
                "volume_ec_shards_to_volume: adopted decoded volume {} from staging ({})",
                req.volume_id,
                base
            );
            return Ok(Response::new(
                volume_server_pb::VolumeEcShardsToVolumeResponse {},
            ));
        }

        let job = {
            let store = self.state.store.read().unwrap();
            // Aggregate per-shard data dirs across all locations so the
            // shard-presence check + decoder both see the union for
            // cross-disk reconciled volumes (#9252). Mirrors Go's
            // CollectEcShards.
            let max_shard_count = crate::storage::erasure_coding::ec_shard::MAX_SHARD_COUNT;
            let (ec_vol, shard_dirs) = store
                .collect_ec_shard_dirs(vid, max_shard_count)
                .ok_or_else(|| {
                    Status::not_found(format!("ec volume {} not found", req.volume_id))
                })?;
            // The index and journal stay ec_vol's: deletes collected from other
            // servers were merged there. The shard layout comes from a disk
            // that records it.
            let (layout, vif_dat_file_size) = store
                .ec_layout_volume(vid)
                .map_err(Status::internal)?
                .unwrap_or((ec_vol, ec_vol.dat_file_size));

            if ec_vol.collection != req.collection {
                return Err(Status::internal(format!(
                    "existing collection:{} unexpected input: {}",
                    ec_vol.collection, req.collection
                )));
            }

            // Use EC context data shard count from the volume
            let data_shards = layout.data_shards as usize;

            // Validate data shard count range (matches Go's VolumeEcShardsToVolume)
            if data_shards == 0 || data_shards > max_shard_count {
                return Err(Status::invalid_argument(format!(
                    "invalid data shard count {} for volume {} (must be 1..{})",
                    data_shards, req.volume_id, max_shard_count
                )));
            }

            // Check that all data shards are present somewhere on this server.
            for (shard_id, dir) in shard_dirs[..data_shards].iter().enumerate() {
                if dir.is_none() {
                    return Err(Status::internal(format!(
                        "ec volume {} missing shard {}",
                        req.volume_id, shard_id
                    )));
                }
            }

            // Reconstruct the volume from EC shards. Use the EcVolume's
            // own dir for the produced .dat (matches the volume's home
            // disk) and its `ecx_actual_dir` for the .ecx lookup, while
            // reading each shard from its real on-disk location.
            // shard_dirs[i] is guaranteed Some for i in 0..data_shards by
            // the check above; collect concrete dirs for the decoder.
            EcDecodeJob {
                vid,
                version: layout.version,
                dat_dir: ec_vol.dir.clone(),
                ecx_dir: ec_vol.ecx_actual_dir().to_string(),
                idx_dir: ec_vol.dir_idx.clone(),
                collection: ec_vol.collection.clone(),
                vif_dat_file_size,
                large_block_size: layout.large_block_size() as usize,
                small_block_size: layout.small_block_size() as usize,
                shard_dirs: shard_dirs[..data_shards]
                    .iter()
                    .map(|d| d.clone().unwrap())
                    .collect(),
                needle_map_kind: store.needle_map_kind,
            }
        };

        // A dropped request leaves the blocking job running; keep the vid
        // claimed until it finishes so a retry cannot race the in-flight
        // decode on the same volume files.
        if !self
            .state
            .ec_decodes_in_flight
            .lock()
            .unwrap()
            .insert(vid)
        {
            return Err(Status::unavailable(format!(
                "ec volume {} is already being decoded",
                req.volume_id
            )));
        }

        let state = self.state.clone();
        tokio::task::spawn_blocking(move || {
            let _claim = EcDecodeClaim(&state, vid);
            job.run(&state)
        })
        .await
        .map_err(|e| Status::internal(format!("decode ec volume {}: {}", vid, e)))??;

        // Go does NOT unmount EC shards or mount the volume here.
        // The caller (ec.balance / ec.decode) handles mount/unmount separately.

        Ok(Response::new(
            volume_server_pb::VolumeEcShardsToVolumeResponse {},
        ))
    }

    async fn volume_ec_shards_info(
        &self,
        request: Request<volume_server_pb::VolumeEcShardsInfoRequest>,
    ) -> Result<Response<volume_server_pb::VolumeEcShardsInfoResponse>, Status> {
        let req = request.into_inner();
        let vid = VolumeId(req.volume_id);

        loop {
            let (index, ec_shard_infos, ec_shard_config) = {
                let store = self.state.store.read().unwrap();
                let ec_vol = store.find_ec_volume(vid).ok_or_else(|| {
                    Status::not_found(format!("ec volume {} not found", req.volume_id))
                })?;

                // Every local disk's mounted shards, each id once, as Go reports them.
                let mut shard_infos = Vec::new();
                let mut seen = std::collections::HashSet::new();
                for ecv in store.find_all_ec_volumes(vid) {
                    for (i, shard) in ecv.shards.iter().enumerate() {
                        if let Some(s) = shard
                            && seen.insert(i)
                        {
                            shard_infos.push(volume_server_pb::EcShardInfo {
                                shard_id: i as u32,
                                size: s.file_size(),
                                collection: ecv.collection.clone(),
                                volume_id: req.volume_id,
                            });
                        }
                    }
                }

                // The layout this holder serves reads through, as Go reports it: a
                // coordinator cannot otherwise tell a holder that understands the
                // uniform block layout from one that dropped the unknown .vif field
                // and mounted the volume as legacy.
                let mut served_run = 0i64;
                for ecv in store
                    .find_all_ec_volumes(vid)
                    .into_iter()
                    .filter(|ecv| ecv.encode_ts_ns != 0 && ecv.shards.iter().any(|s| s.is_some()))
                {
                    if served_run == 0 {
                        served_run = ecv.encode_ts_ns;
                    } else if served_run != ecv.encode_ts_ns {
                        served_run = crate::storage::erasure_coding::ec_volume::MIXED_ENCODE_RUNS;
                    }
                }
                let encode_ts_ns =
                    if served_run == crate::storage::erasure_coding::ec_volume::MIXED_ENCODE_RUNS {
                        served_run
                    } else {
                        ec_vol.encode_ts_ns
                    };
                let ec_shard_config = Some(volume_server_pb::EcShardConfig {
                    data_shards: ec_vol.data_shards,
                    parity_shards: ec_vol.parity_shards,
                    encode_ts_ns,
                    block_size: ec_vol.block_size,
                });
                (ec_vol.index(), shard_infos, ec_shard_config)
            };

            // Walk .ecx index to compute file counts and total size (matching Go's WalkIndex)
            let (index, stats) = disk_io::run(Some(index.disk()), move || {
                let stats = index.walk_ecx_stats();
                (index, stats)
            })
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
            // The index of a volume unmounted since can be rewritten during the walk.
            let still_mounted = {
                let store = self.state.store.read().unwrap();
                store
                    .find_ec_volume(vid)
                    .is_some_and(|ecv| ecv.has_index(&index))
            };
            if !still_mounted {
                continue;
            }
            let (file_count, file_deleted_count, volume_size) =
                stats.map_err(|e| Status::internal(e.to_string()))?;

            return Ok(Response::new(
                volume_server_pb::VolumeEcShardsInfoResponse {
                    ec_shard_infos,
                    volume_size,
                    file_count,
                    file_deleted_count,
                    ec_shard_config,
                },
            ));
        }
    }

    // ---- Tiered storage ----

    type VolumeTierMoveDatToRemoteStream =
        BoxStream<volume_server_pb::VolumeTierMoveDatToRemoteResponse>;
    async fn volume_tier_move_dat_to_remote(
        &self,
        request: Request<volume_server_pb::VolumeTierMoveDatToRemoteRequest>,
    ) -> Result<Response<Self::VolumeTierMoveDatToRemoteStream>, Status> {
        self.check_grpc_admin_auth(&request)?;
        self.state.check_maintenance()?;
        let req = request.into_inner();
        let vid = VolumeId(req.volume_id);
        let claim = TierMoveClaim::try_new(&self.state, vid)?;

        // Match Go's DiskFile check: the backend in use decides, not a .dat
        // that a tier-up left on disk.
        let found = self.state.store.read().unwrap().find_volume(vid);
        if let Some((_, vol)) = found
            && vol.collection == req.collection
            && vol.remote_dat_file().is_some()
        {
            // Already on the remote tier. An earlier call may have failed only
            // to sync the .vif rename, and success means it is durable.
            let dat_path = vol.dat_path();
            crate::storage::volume::fsync_dir(&dat_path).map_err(|e| {
                Status::internal(format!(
                    "volume {} is tiered, fsync dir of its .vif: {}",
                    vid, e
                ))
            })?;
            if !req.keep_local_dat_file {
                tokio::task::spawn_blocking(move || {
                    // The removal goes on when the client cancels.
                    let _claim = claim;
                    vol.remove_left_dat()
                })
                .await
                .unwrap_or_else(|e| Err(std::io::Error::other(e)))
                .map_err(|e| {
                    Status::internal(format!(
                        "volume {} keeps its data file {}: {}",
                        vid, dat_path, e
                    ))
                })?;
            }
            let stream = tokio_stream::empty();
            return Ok(Response::new(
                Box::pin(stream) as Self::VolumeTierMoveDatToRemoteStream
            ));
        }

        // Validate volume exists and collection matches
        let (dat_path, instance, compaction_revision) = {
            let store = self.state.store.read().unwrap();
            let (_, vol) = store
                .find_volume(vid)
                .ok_or_else(|| Status::not_found(format!("volume {} not found", req.volume_id)))?;

            if vol.collection != req.collection {
                return Err(Status::invalid_argument(format!(
                    "existing collection:{} unexpected input: {}",
                    vol.collection, req.collection
                )));
            }

            let dat_path = vol.dat_path();

            if vol.is_compacting() {
                return Err(Status::failed_precondition(format!(
                    "volume {} is compacting",
                    vid
                )));
            }

            // Check if the destination backend already exists in volume info
            let (backend_type, backend_id) =
                crate::remote_storage::s3_tier::backend_name_to_type_id(
                    &req.destination_backend_name,
                );
            for rf in &vol.volume_info().files {
                if rf.backend_type == backend_type && rf.backend_id == backend_id {
                    return Err(Status::already_exists(format!(
                        "destination {} already exists",
                        req.destination_backend_name
                    )));
                }
            }

            (
                dat_path,
                vol.instance(),
                vol.super_block().compaction_revision,
            )
        };

        // Store the source .dat mtime, not the upload time, so a reload computes
        // TTL from real data age (matches Go VolumeTierMoveDatToRemote).
        let dat_modified_secs = std::fs::metadata(&dat_path)
            .and_then(|m| m.modified())
            .map_err(|e| Status::internal(format!("stat data file {}: {}", dat_path, e)))?
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);

        // Look up the S3 tier backend
        let backend = {
            let registry = crate::remote_storage::s3_tier::global_s3_tier_registry()
                .read()
                .unwrap();
            registry.get(&req.destination_backend_name).ok_or_else(|| {
                let keys = registry.names();
                Status::not_found(format!(
                    "destination {} not found, supported: {:?}",
                    req.destination_backend_name, keys
                ))
            })?
        };

        let (backend_type, backend_id) =
            crate::remote_storage::s3_tier::backend_name_to_type_id(&req.destination_backend_name);

        let (tx, rx) = tokio::sync::mpsc::channel::<
            Result<volume_server_pb::VolumeTierMoveDatToRemoteResponse, Status>,
        >(16);
        let state = self.state.clone();
        let keep_local = req.keep_local_dat_file;
        let dest_backend_name = req.destination_backend_name.clone();

        tokio::spawn(async move {
            let result: Result<(), Status> = async {
                // Nothing below is worth doing for a caller that has already
                // gone: the upload would spend bandwidth and S3 storage on a
                // transition nobody is waiting to hear the result of.
                if tx.is_closed() {
                    return Err(Status::cancelled(format!(
                        "volume {} tier move to remote cancelled by caller",
                        vid
                    )));
                }

                // Upload the .dat file to S3 with progress
                let tx_progress = tx.clone();
                let mut last_report = std::time::Instant::now();
                let (key, size) = backend
                    .upload_file(&dat_path, move |processed, percentage| {
                        // Checked on every part, not only where progress is
                        // reported: the report is rate-limited to one a second,
                        // so its result alone would miss a caller that left in
                        // between. Go aborts here too -- the progress callback
                        // returns stream.Send's error (s3_upload.go).
                        if tx_progress.is_closed() {
                            return Err(format!(
                                "volume {} tier move to remote cancelled by caller",
                                vid
                            ));
                        }
                        let now = std::time::Instant::now();
                        if now.duration_since(last_report) >= std::time::Duration::from_secs(1) {
                            last_report = now;
                            if let Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) =
                                tx_progress.try_send(Ok(
                                    volume_server_pb::VolumeTierMoveDatToRemoteResponse {
                                        processed,
                                        processed_percentage: percentage,
                                    },
                                ))
                            {
                                return Err(format!(
                                    "volume {} tier move to remote cancelled by caller",
                                    vid
                                ));
                            }
                            // A merely full channel is a slow reader, not a
                            // departed one; drop the report and keep going.
                        }
                        Ok(())
                    })
                    .await
                    .map_err(|e| {
                        crate::server::status_with_context(
                            &format!("backend {} copy file {}", dest_backend_name, dat_path),
                            e.into(),
                        )
                    })?;

                // Deliberately no cancellation check here. Once the object is
                // in S3 the cheap bookkeeping that follows is what makes the
                // state consistent; stopping now would leave the object paid
                // for and referenced by nothing. Go does not gate here either:
                // its progress callback only runs during the transfer.
                // Update volume info with remote file reference, unless the
                // volume was compacted, replaced, removed or written to
                // mid-upload: the object would not match what now holds this
                // id. One write lease spans the checks, the .vif save and the
                // backend swap, so no write or commit lands in between.
                let abort = {
                    let store = state.store.read().unwrap();
                    let vol = store.find_volume(vid).map(|(_, v)| v);
                    let _sync_guard = vol.as_ref().map(|v| v.data_file_sync_lock().lock().unwrap());
                    let _lease = vol.as_ref().map(|v| v.instance().write_lock());
                    let abort = match &vol {
                        None => Some(Status::not_found(format!("volume {} not found", vid))),
                        Some(v)
                            if !v.is_instance(&instance)
                                || v.super_block().compaction_revision != compaction_revision =>
                        {
                            Some(Status::failed_precondition(format!(
                                "volume {} was compacted or replaced during tier move to remote",
                                vid
                            )))
                        }
                        Some(v) => match v.dat_file_size() {
                            Ok(dat_size) if dat_size == size => v
                                .attach_remote_file_held(volume_server_pb::RemoteFile {
                                    backend_type: backend_type.clone(),
                                    backend_id: backend_id.clone(),
                                    key: key.clone(),
                                    offset: 0,
                                    file_size: size,
                                    modified_time: dat_modified_secs,
                                    extension: ".dat".to_string(),
                                })
                                .err()
                                .map(|e| {
                                    Status::internal(format!(
                                        "volume {} failed to save remote file info: {}",
                                        vid, e
                                    ))
                                }),
                            Ok(dat_size) => Some(Status::failed_precondition(format!(
                                "volume {} data file is {} bytes, the copy holds {}: written during the copy",
                                vid, dat_size, size
                            ))),
                            Err(e) => Some(Status::internal(format!(
                                "stat volume {} data file: {}",
                                vid, e
                            ))),
                        },
                    };
                    if abort.is_none()
                        && let Some(vol) = &vol
                    {
                        // Switch the data backend from the local .dat to the remote
                        // object so reads keep working after upload (matches Go's
                        // LoadRemoteFile).
                        if let Err(e) = vol.load_remote_dat_file_held() {
                            return Err(Status::internal(format!(
                                "volume {} failed to load remote file: {}",
                                vid, e
                            )));
                        }

                        // The .vif rename must be durable before the local .dat goes.
                        let dat = vol.dat_path();
                        if let Err(e) = crate::storage::volume::fsync_dir(&dat) {
                            return Err(Status::internal(format!(
                                "volume {} fsync dir for {} after saving remote file info: {}",
                                vid, dat, e
                            )));
                        }

                        // Optionally remove local .dat file from disk
                        if !keep_local {
                            let _ = std::fs::remove_file(&dat);
                        }
                    }
                    abort
                };
                if let Some(status) = abort {
                    if let Err(e) = backend.delete_file(&key).await {
                        tracing::warn!(
                            "volume {} could not delete stale tier object {}: {}",
                            vid,
                            key,
                            e
                        );
                    }
                    return Err(status);
                }

                // Go does NOT send a final 100% progress message after upload completion
                Ok(())
            }
            .await;

            drop(claim);
            if let Err(e) = result {
                // The error otherwise goes to a channel nobody is
                // reading, leaving an abandoned tier move with no trace.
                if e.code() == tonic::Code::Cancelled {
                    tracing::info!("volume {} tier move to remote abandoned by its caller", vid);
                } else {
                    tracing::warn!("volume {} tier move to remote failed: {}", vid, e);
                }
                let _ = tx.send(Err(e)).await;
            }
        });

        let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
        Ok(Response::new(
            Box::pin(stream) as Self::VolumeTierMoveDatToRemoteStream
        ))
    }

    type VolumeTierMoveDatFromRemoteStream =
        BoxStream<volume_server_pb::VolumeTierMoveDatFromRemoteResponse>;
    async fn volume_tier_move_dat_from_remote(
        &self,
        request: Request<volume_server_pb::VolumeTierMoveDatFromRemoteRequest>,
    ) -> Result<Response<Self::VolumeTierMoveDatFromRemoteStream>, Status> {
        self.check_grpc_admin_auth(&request)?;
        // Note: Go does NOT check maintenance mode for TierMoveDatFromRemote
        let req = request.into_inner();
        let vid = VolumeId(req.volume_id);
        let claim = TierMoveClaim::try_new(&self.state, vid)?;

        // Validate volume and get remote storage info
        let (dat_path, storage_name, storage_key, remote_modified_secs, remote_size) = {
            let store = self.state.store.read().unwrap();
            let (_, vol) = store
                .find_volume(vid)
                .ok_or_else(|| Status::not_found(format!("volume {} not found", req.volume_id)))?;

            if vol.collection != req.collection {
                return Err(Status::invalid_argument(format!(
                    "existing collection:{} unexpected input: {}",
                    vol.collection, req.collection
                )));
            }

            let (storage_name, storage_key) = vol.remote_storage_name_key();
            if storage_name.is_empty() || storage_key.is_empty() {
                return Err(Status::failed_precondition(format!(
                    "volume {} is already on local disk",
                    vid
                )));
            }

            // A .dat file beside a tiered volume is not its data: a crash or
            // the upload left it there.
            if vol.remote_dat_file().is_none() && vol.has_data_backend() {
                return Err(Status::failed_precondition(format!(
                    "volume {} is already on local disk",
                    vid
                )));
            }

            let dat_path = vol.dat_path();
            let (remote_modified_secs, remote_size) = vol
                .volume_info()
                .files
                .first()
                .map(|f| (f.modified_time, f.file_size))
                .unwrap_or((0, 0));

            (
                dat_path,
                storage_name,
                storage_key,
                remote_modified_secs,
                remote_size,
            )
        };

        // Look up the S3 tier backend
        let backend = {
            let registry = crate::remote_storage::s3_tier::global_s3_tier_registry()
                .read()
                .unwrap();
            registry.get(&storage_name).ok_or_else(|| {
                let keys = registry.names();
                Status::not_found(format!(
                    "remote storage {} not found from supported: {:?}",
                    storage_name, keys
                ))
            })?
        };

        let (tx, rx) = tokio::sync::mpsc::channel::<
            Result<volume_server_pb::VolumeTierMoveDatFromRemoteResponse, Status>,
        >(16);
        let state = self.state.clone();
        let keep_remote = req.keep_remote_dat_file;

        tokio::spawn(async move {
            let result: Result<(), Status> = async {
                // Nothing below is worth doing for a caller that has already
                // gone.
                if tx.is_closed() {
                    return Err(Status::cancelled(format!(
                        "volume {} tier move from remote cancelled by caller",
                        vid
                    )));
                }

                // Download beside the .dat: a file left by a crash or kept by the
                // upload is only replaced by a complete one.
                let staged = StagedDat(format!("{dat_path}.tmp"));
                let tx_progress = tx.clone();
                let mut last_report = std::time::Instant::now();
                let storage_name_clone = storage_name.clone();
                let size = backend
                    .download_file(&staged.0, &storage_key, move |processed, percentage| {
                        // Checked on every part, not only where progress is
                        // reported: the report is rate-limited to one a second,
                        // so its result alone would miss a caller that left in
                        // between. Go aborts here too -- the progress callback
                        // returns stream.Send's error (s3_download.go).
                        if tx_progress.is_closed() {
                            return Err(format!(
                                "volume {} tier move from remote cancelled by caller",
                                vid
                            ));
                        }
                        let now = std::time::Instant::now();
                        if now.duration_since(last_report) >= std::time::Duration::from_secs(1) {
                            last_report = now;
                            if let Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) =
                                tx_progress.try_send(Ok(
                                    volume_server_pb::VolumeTierMoveDatFromRemoteResponse {
                                        processed,
                                        processed_percentage: percentage,
                                    },
                                ))
                            {
                                return Err(format!(
                                    "volume {} tier move from remote cancelled by caller",
                                    vid
                                ));
                            }
                            // A merely full channel is a slow reader, not a
                            // departed one; drop the report and keep going.
                        }
                        Ok(())
                    })
                    .await
                    .map_err(|e| {
                        crate::server::status_with_context(
                            &format!("backend {} copy file {}", storage_name_clone, dat_path),
                            e.into(),
                        )
                    })?;

                if remote_size > 0 && size != remote_size {
                    return Err(Status::failed_precondition(format!(
                        "volume {}: {} on {} has {} bytes, the volume has {}",
                        vid, storage_key, storage_name, size, remote_size
                    )));
                }

                // Restore the .dat mtime so a reload computes TTL from real data age,
                // not download time (matches Go VolumeTierMoveDatFromRemote).
                if remote_modified_secs > 0 {
                    let modified_ts_ns =
                        (remote_modified_secs as i64).saturating_mul(1_000_000_000);
                    if let Err(e) = set_file_mtime(&staged.0, modified_ts_ns) {
                        tracing::warn!(
                            "volume {} restore data file {} modified time: {}",
                            vid,
                            dat_path,
                            e
                        );
                    } else if let Ok(dat_file) = tokio::fs::File::open(&staged.0).await {
                        // Persist the restored mtime past the download's content fsync;
                        // best-effort, only TTL accuracy depends on it surviving a crash.
                        if let Err(e) = dat_file.sync_all().await {
                            tracing::warn!(
                                "volume {} fsync data file {} after mtime restore: {}",
                                vid,
                                dat_path,
                                e
                            );
                        }
                    }
                }

                // Trim the remote reference, persist the .vif, and swap to the local
                // .dat on BOTH paths BEFORE deleting the remote object. After this the
                // volume serves from local disk (has_remote_file() is false), so a crash
                // before the delete only leaks the remote object; the .vif must never
                // reference an object that has already been deleted.
                {
                    let vol = {
                        let store = state.store.read().unwrap();
                        let (_, vol) = store.find_volume(vid).ok_or_else(|| {
                            Status::not_found(format!(
                                "volume {} disappeared during tier-down",
                                vid
                            ))
                        })?;
                        vol
                    };

                    // One write lease across the reference trim, .vif save and
                    // backend swap: between clearing the remote-only write
                    // restriction and attaching the local .dat a write would
                    // pass check_writable and then fail on a missing dat_file.
                    let _sync_guard = vol.data_file_sync_lock().lock().unwrap();
                    let _lease = vol.instance().write_lock();

                    // The store guard dropped before the lease was taken, so an
                    // unmount could have detached this handle in the gap. A
                    // closed handle still passes the remote-reference check,
                    // and proceeding would delete an object its remounted
                    // replacement still reads.
                    if vol.is_closed() {
                        return Err(Status::not_found(format!(
                            "volume {} was unmounted during tier-down",
                            vid
                        )));
                    }

                    // Check under the lease: the volume could have been
                    // deleted/recreated or re-tiered while the download ran, or
                    // a concurrent tier-down could have finished first. Abort
                    // rather than trim the .vif or delete a remote object this
                    // volume no longer points at.
                    let (current_name, current_key) = vol.remote_storage_name_key();
                    if current_name != storage_name || current_key != storage_key {
                        return Err(Status::failed_precondition(format!(
                            "volume {} remote reference changed during tier-down",
                            vid
                        )));
                    }

                    // Put the .dat in place and fsync the directory, so that it is
                    // durably linked before we rewrite the .vif and (later) delete
                    // the shared remote object.
                    std::fs::rename(&staged.0, &dat_path)
                        .and_then(|()| crate::storage::volume::fsync_dir(&dat_path))
                        .map_err(|e| {
                            Status::internal(format!(
                                "volume {} put {} in place: {}",
                                vid, dat_path, e
                            ))
                        })?;

                    // Snapshot the remote reference before dropping it: the
                    // refresh it triggers can fail, and a half-applied transition
                    // leaves the volume claiming local while the remote backend
                    // is still attached and the on-disk .vif still says remote
                    // — a state a retry reads as "already on local disk" and
                    // refuses to finish.
                    //
                    // update_remote_files also swaps the read-only sorted map
                    // out before the volume is published as writable; without
                    // it the first write would append to the local .dat and
                    // then fail to index.
                    let mut removed_remote = None;
                    if let Err(e) = vol.update_remote_files_held(|files| {
                        if !files.is_empty() {
                            removed_remote = Some(files.remove(0));
                        }
                    }) {
                        // Put the reference, the derived flags and the needle
                        // map back where they belong. Best effort: if even this
                        // fails the volume stays pinned read-only, which is the
                        // safe end of the transition.
                        if let Err(restore_err) = vol.update_remote_files_held(|files| {
                            if let Some(remote) = removed_remote {
                                files.insert(0, remote);
                            }
                        }) {
                            tracing::warn!(
                                volume_id = vid.0,
                                error = %restore_err,
                                "tier-down rollback could not restore the remote write mode",
                            );
                        }
                        return Err(Status::internal(format!(
                            "volume {} failed to refresh write mode: {}",
                            vid, e
                        )));
                    }

                    if let Err(e) = vol.save_volume_info() {
                        return Err(Status::internal(format!(
                            "volume {} failed to save remote file info: {}",
                            vid, e
                        )));
                    }

                    if let Err(e) = vol.open_local_dat_backend_held() {
                        return Err(Status::internal(format!(
                            "volume {} failed to open local dat file {}: {}",
                            vid, dat_path, e
                        )));
                    }
                }

                // fsync the directory again so the rewritten .vif is durable before the
                // remote object is removed.
                if let Err(e) = crate::storage::volume::fsync_dir(&dat_path) {
                    return Err(Status::internal(format!(
                        "volume {} fsync dir for {} after saving volume info: {}",
                        vid, dat_path, e
                    )));
                }

                if keep_remote {
                    // Surviving replicas still reference this object; keep it intact.
                    return Ok(());
                }

                // Only the last replica to download deletes the shared remote object.
                backend.delete_file(&storage_key).await.map_err(|e| {
                    crate::server::status_with_context(
                        &format!(
                            "volume {} failed to delete remote file {}",
                            vid, storage_key
                        ),
                        e.into(),
                    )
                })?;

                // Go does NOT send a final 100% progress message after download completion
                Ok(())
            }
            .await;

            drop(claim);
            if let Err(e) = result {
                // The error otherwise goes to a channel nobody is
                // reading, leaving an abandoned tier move with no trace.
                if e.code() == tonic::Code::Cancelled {
                    tracing::info!(
                        "volume {} tier move from remote abandoned by its caller",
                        vid
                    );
                } else {
                    tracing::warn!("volume {} tier move from remote failed: {}", vid, e);
                }
                let _ = tx.send(Err(e)).await;
            }
        });

        let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
        Ok(Response::new(
            Box::pin(stream) as Self::VolumeTierMoveDatFromRemoteStream
        ))
    }

    // ---- Server management ----

    async fn volume_server_status(
        &self,
        _request: Request<volume_server_pb::VolumeServerStatusRequest>,
    ) -> Result<Response<volume_server_pb::VolumeServerStatusResponse>, Status> {
        let store = self.state.store.read().unwrap();

        let mut disk_statuses = Vec::new();
        for loc in &store.locations {
            let (all, free) = get_disk_usage(&loc.directory);
            let used = all.saturating_sub(free);
            let percent_free = if all > 0 {
                ((free as f64 / all as f64) * 100.0) as f32
            } else {
                0.0
            };
            let percent_used = if all > 0 {
                ((used as f64 / all as f64) * 100.0) as f32
            } else {
                0.0
            };
            disk_statuses.push(volume_server_pb::DiskStatus {
                dir: loc.directory.clone(),
                all,
                used,
                free,
                percent_free,
                percent_used,
                disk_type: loc.disk_type.to_string(),
            });
        }

        Ok(Response::new(
            volume_server_pb::VolumeServerStatusResponse {
                disk_statuses,
                memory_status: Some(super::memory_status::collect_mem_status()),
                version: crate::version::full_version().to_string(),
                data_center: self.state.data_center.clone(),
                rack: self.state.rack.clone(),
                state: Some(volume_server_pb::VolumeServerState {
                    maintenance: self.state.maintenance.load(Ordering::Relaxed),
                    version: self.state.state_version.load(Ordering::Relaxed),
                }),
            },
        ))
    }

    async fn volume_server_leave(
        &self,
        request: Request<volume_server_pb::VolumeServerLeaveRequest>,
    ) -> Result<Response<volume_server_pb::VolumeServerLeaveResponse>, Status> {
        self.check_grpc_admin_auth(&request)?;
        *self.state.is_stopping.write().unwrap() = true;
        self.state.is_heartbeating.store(false, Ordering::Relaxed);
        // Wake heartbeat loop to send deregistration.
        self.state.volume_state_notify.notify_one();
        Ok(Response::new(
            volume_server_pb::VolumeServerLeaveResponse {},
        ))
    }

    async fn fetch_and_write_needle(
        &self,
        request: Request<volume_server_pb::FetchAndWriteNeedleRequest>,
    ) -> Result<Response<volume_server_pb::FetchAndWriteNeedleResponse>, Status> {
        self.check_grpc_admin_auth(&request)?;
        self.state.check_maintenance()?;
        let req = request.into_inner();
        let vid = VolumeId(req.volume_id);

        // Check volume exists
        {
            let store = self.state.store.read().unwrap();
            store
                .find_volume(vid)
                .ok_or_else(|| Status::not_found(format!("not found volume id {}", vid)))?;
        }

        // The data is held in memory. Mirrors Go's FetchAndWriteNeedle.
        let size_limit = self
            .state
            .file_size_limit_bytes
            .max(MAX_REMOTE_CACHE_CHUNK_SIZE)
            .min(crate::storage::needle::needle::MAX_NEEDLE_DATA_SIZE as i64);
        if req.offset < 0 || req.size <= 0 || req.size > size_limit {
            return Err(Status::invalid_argument(format!(
                "invalid read range: offset {} size {}, limit {}",
                req.offset, req.size, size_limit
            )));
        }
        let remote_location = req
            .remote_location
            .as_ref()
            .filter(|loc| !loc.path.is_empty())
            .ok_or_else(|| Status::invalid_argument("remote storage location is required"))?;

        // Get remote storage configuration
        let remote_conf = req
            .remote_conf
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("remote storage configuration is required"))?;

        // Reject SSRF-prone endpoints unless the operator opted out. Every
        // S3-compatible backend (s3, wasabi, backblaze, ...) dials a
        // caller-supplied endpoint URL directly via make_remote_storage_client,
        // so validate whichever endpoint applies. An empty endpoint means the
        // provider default (e.g. real AWS S3) and cannot target an internal
        // host, so skip it. Extends the Go volume server's validateRemoteEndpoint
        // gate, which only covered type "s3".
        if !self.state.allow_untrusted_remote_endpoints
            && let Some(endpoint) = crate::remote_storage::s3_compatible_endpoint(remote_conf)
            && !endpoint.trim().is_empty()
        {
            crate::remote_storage::validate_remote_endpoint(endpoint)
                .await
                .map_err(|e| Status::invalid_argument(format!("reject remote endpoint: {}", e)))?;
        }

        // One client per configuration: a client built per request kept its
        // connector's idle connections and never reused them. Mirrors the Go
        // volume server.
        let client = crate::remote_storage::get_remote_storage_client(
            remote_conf,
            self.state.allow_untrusted_remote_endpoints,
        )
        .map_err(|e| {
            Status::internal(format!(
                "get remote client: make remote storage client {}: {}",
                remote_conf.name, e,
            ))
        })?;

        // Read data from remote storage
        let data = client
            .read_file(remote_location, req.offset, req.size)
            .await
            .map_err(|e| {
                use crate::remote_storage::RemoteStorageError;
                // The filer tells a missing and a replaced object by the code
                // and the text. Mirrors Go's volumeRemoteReadError.
                let code = match e {
                    RemoteStorageError::ObjectNotFound(_) => tonic::Code::NotFound,
                    RemoteStorageError::ObjectChanged(_) => tonic::Code::FailedPrecondition,
                    _ => tonic::Code::Internal,
                };
                Status::new(
                    code,
                    format!("read from remote {:?}: {}", remote_location, e),
                )
            })?;
        // The chunk is recorded with the requested size, so a short or long
        // read would cache silently corrupt content.
        if data.len() as i64 != req.size {
            return Err(Status::internal(format!(
                "read from remote {:?}: got {} bytes, want {}",
                remote_location,
                data.len(),
                req.size
            )));
        }

        // Build needle and write locally
        let mut n = Needle {
            id: NeedleId(req.needle_id),
            cookie: Cookie(req.cookie),
            data_size: data.len() as u32,
            data: data.clone(),
            ..Needle::default()
        };
        n.checksum = crate::storage::needle::crc::CRC::new(&n.data);
        n.size = crate::storage::types::Size(4 + n.data_size as i32 + 1);
        n.last_modified = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        n.set_has_last_modified_date();

        // Validate every replica target before writing anything, so a malformed
        // or internal target fails the request instead of leaving a local write
        // behind. Mirrors the Go volume server.
        if !self.state.allow_untrusted_remote_endpoints {
            for replica in &req.replicas {
                crate::remote_storage::validate_replica_target(&replica.url)
                    .await
                    .map_err(|e| {
                        Status::invalid_argument(format!("reject replica target: {}", e))
                    })?;
            }
        }

        // Run local write and replica writes concurrently (matches Go's WaitGroup)
        let mut handles: Vec<tokio::task::JoinHandle<Result<(), String>>> = Vec::new();

        // Spawn local write as a concurrent task
        let state_clone = self.state.clone();
        let mut n_clone = n.clone();
        let needle_id = req.needle_id;
        let size = req.size;
        let volume = self.store_read().find_volume(vid);
        let disk = volume.and_then(|(_, volume)| volume.disk());
        let local_handle = tokio::spawn(async move {
            let written = disk_io::run(disk, move || {
                let vol = {
                    let store = state_clone.store.read().unwrap();
                    store.writable_volume(vid)
                };
                vol.and_then(|vol| vol.write_needle(&mut n_clone, true, false))
            });
            written
                .await
                .unwrap_or_else(|e| Err(e.into()))
                .map(|_| ())
                .map_err(|e| format!("local write needle {} size {}: {}", needle_id, size, e))
        });

        // Spawn replica writes concurrently
        if !req.replicas.is_empty() {
            let file_id =
                needle::FileId::new(vid, NeedleId(req.needle_id), Cookie(req.cookie)).to_string();
            let http_client = if self.state.allow_untrusted_remote_endpoints {
                self.state.http_client.clone()
            } else {
                self.state.guarded_peer_http_client.clone()
            };
            let scheme = self.state.outgoing_http_scheme.clone();
            for replica in &req.replicas {
                let raw_target = format!("{}/{}?type=replicate", replica.url, file_id);
                let url =
                    crate::server::volume_server::normalize_outgoing_http_url(&scheme, &raw_target)
                        .map_err(Status::internal)?;
                let auth = req.auth.clone();
                let data_clone = data.clone();
                let client_clone = http_client.clone();
                let needle_id = req.needle_id;
                let size = req.size;
                handles.push(tokio::spawn(async move {
                    fetch_and_write_replica(&client_clone, &url, &auth, data_clone, needle_id, size)
                        .await
                }));
            }
        }

        // Await ALL writes before checking errors (matches Go's wg.Wait())
        let local_result = local_handle.await;
        let mut replica_results = Vec::new();
        for handle in handles {
            replica_results.push(handle.await);
        }

        // The local write error wins, unless a replica said another needle has
        // the file id: the filer must then leave the id. Otherwise the first
        // replica failure. Mirrors the Go volume server.
        let local_err = match local_result {
            Ok(Ok(())) => None,
            Ok(Err(e)) => Some(e),
            Err(e) => Some(format!("local write task failed: {}", e)),
        };
        let replica_errs = replica_results.into_iter().map(|result| match result {
            Ok(Ok(())) => None,
            Ok(Err(e)) => Some(e),
            Err(e) => Some(format!("replication task failed: {}", e)),
        });
        let mut err: Option<String> = None;
        for e in std::iter::once(local_err).chain(replica_errs).flatten() {
            if err
                .as_deref()
                .is_none_or(|kept| says_file_id_taken(&e) && !says_file_id_taken(kept))
            {
                err = Some(e);
            }
        }
        if let Some(e) = err {
            return Err(Status::internal(e));
        }

        let e_tag = n.etag();

        Ok(Response::new(
            volume_server_pb::FetchAndWriteNeedleResponse { e_tag },
        ))
    }

    async fn scrub_volume(
        &self,
        request: Request<volume_server_pb::ScrubVolumeRequest>,
    ) -> Result<Response<volume_server_pb::ScrubVolumeResponse>, Status> {
        self.check_grpc_admin_auth(&request)?;
        let req = request.into_inner();

        // Validate mode
        let mode = req.mode;
        match mode {
            1 | 2 | 3 | 5 => {} // INDEX=1, FULL=2, LOCAL=3, READS=5 (FULL for regular volumes)
            _ => {
                return Err(Status::invalid_argument(format!(
                    "unsupported volume scrub mode {}",
                    mode
                )));
            }
        }

        let explicit = !req.volume_ids.is_empty();
        let vids: Vec<VolumeId> = if explicit {
            req.volume_ids.iter().map(|&id| VolumeId(id)).collect()
        } else {
            self.state.store.read().unwrap().all_volume_ids()
        };

        self.scrub_volumes(&req, vids, explicit).await
    }

    async fn scrub_ec_volume(
        &self,
        request: Request<volume_server_pb::ScrubEcVolumeRequest>,
    ) -> Result<Response<volume_server_pb::ScrubEcVolumeResponse>, Status> {
        self.check_grpc_admin_auth(&request)?;
        let req = request.into_inner();

        // Validate mode
        let mode = req.mode;
        match mode {
            1..=5 => {} // INDEX=1, FULL=2, LOCAL=3, CHECKSUM=4, READS=5
            _ => {
                return Err(Status::invalid_argument(format!(
                    "unsupported EC volume scrub mode {}",
                    mode
                )));
            }
        }

        // Only the modes that walk needles can be strict about deleted ones.
        let force_deleted_needles_check = req.force_deleted_needles_check;
        if force_deleted_needles_check && mode != 2 && mode != 5 {
            return Err(Status::invalid_argument(
                "deleted needle checks are only supported for FULL and READS scrubs",
            ));
        }

        // Collect the volume ids under a brief lock, then release it: FULL (mode 2)
        // reads remote shards and must not hold the !Send store guard across .await.
        // Collect the volume ids under a brief lock, then release it: FULL (mode 2)
        // reads remote shards and must not hold the !Send store guard across .await.
        let explicit = !req.volume_ids.is_empty();
        let vids: Vec<VolumeId> = if explicit {
            req.volume_ids.iter().map(|&id| VolumeId(id)).collect()
        } else {
            let store = self.state.store.read().unwrap();
            // A vid mounted on N disks appears N times here. Left as-is, each
            // duplicate rescans the same runtime and inflates total_volumes,
            // while the sibling disks' shards are still never reached.
            let mut seen = std::collections::HashSet::new();
            store
                .locations
                .iter()
                .flat_map(|loc| loc.ec_volumes().map(|(vid, _)| *vid))
                .filter(|vid| seen.insert(*vid))
                .collect()
        };

        self.scrub_ec_volumes(&req, vids, explicit).await
    }

    type QueryStream = BoxStream<volume_server_pb::QueriedStripe>;
    async fn query(
        &self,
        request: Request<volume_server_pb::QueryRequest>,
    ) -> Result<Response<Self::QueryStream>, Status> {
        let req = request.into_inner();
        let mut stripes: Vec<Result<volume_server_pb::QueriedStripe, Status>> = Vec::new();

        for fid_str in &req.from_file_ids {
            let file_id = needle::FileId::parse(fid_str).map_err(Status::internal)?;

            let n = Needle {
                id: file_id.key,
                cookie: file_id.cookie,
                ..Needle::default()
            };
            let original_cookie = n.cookie;

            let vol = {
                let store = self.state.store.read().unwrap();
                store.find_volume(file_id.volume_id).map(|(_, v)| v)
            };
            let vol = vol.ok_or_else(|| {
                Status::internal(crate::storage::volume::VolumeError::NotFound.to_string())
            })?;
            let n = read_needle(vol, n)
                .await
                .map_err(|e| Status::internal(e.to_string()))?;

            // Cookie mismatch: log and return empty stream (matching Go behavior where err is nil)
            if n.cookie != original_cookie {
                tracing::info!(
                    "volume query failed to read fid cookie {}: cookie mismatch",
                    fid_str
                );
                let stream = tokio_stream::iter(stripes);
                return Ok(Response::new(Box::pin(stream)));
            }

            let input = req.input_serialization.as_ref();

            // CSV input: no output (Go does nothing for CSV)
            if input.is_some_and(|i| i.csv_input.is_some()) {
                // No stripes emitted for CSV
                continue;
            }

            // JSON input: process lines
            if input.is_some_and(|i| i.json_input.is_some()) {
                let filter = req.filter.as_ref();
                let data_str = String::from_utf8_lossy(&n.data);
                let mut records: Vec<u8> = Vec::new();

                for line in data_str.lines() {
                    if line.trim().is_empty() {
                        continue;
                    }
                    let parsed: serde_json::Value = match serde_json::from_str(line) {
                        Ok(v) => v,
                        Err(_) => continue,
                    };

                    // Apply filter
                    if let Some(f) = filter
                        && !f.field.is_empty()
                        && !f.operand.is_empty()
                    {
                        let field_val = &parsed[&f.field];
                        let pass = match f.operand.as_str() {
                            ">" => {
                                if let (Some(fv), Ok(tv)) =
                                    (field_val.as_f64(), f.value.parse::<f64>())
                                {
                                    fv > tv
                                } else {
                                    false
                                }
                            }
                            ">=" => {
                                if let (Some(fv), Ok(tv)) =
                                    (field_val.as_f64(), f.value.parse::<f64>())
                                {
                                    fv >= tv
                                } else {
                                    false
                                }
                            }
                            "<" => {
                                if let (Some(fv), Ok(tv)) =
                                    (field_val.as_f64(), f.value.parse::<f64>())
                                {
                                    fv < tv
                                } else {
                                    false
                                }
                            }
                            "<=" => {
                                if let (Some(fv), Ok(tv)) =
                                    (field_val.as_f64(), f.value.parse::<f64>())
                                {
                                    fv <= tv
                                } else {
                                    false
                                }
                            }
                            "=" => {
                                if let (Some(fv), Ok(tv)) =
                                    (field_val.as_f64(), f.value.parse::<f64>())
                                {
                                    fv == tv
                                } else {
                                    field_val.as_str().is_some_and(|s| s == f.value)
                                }
                            }
                            "!=" => {
                                if let (Some(fv), Ok(tv)) =
                                    (field_val.as_f64(), f.value.parse::<f64>())
                                {
                                    fv != tv
                                } else {
                                    field_val.as_str().is_none_or(|s| s != f.value)
                                }
                            }
                            _ => true,
                        };
                        if !pass {
                            continue;
                        }
                    }

                    // Build output record: {selection:value,...} (Go's ToJson format — unquoted keys)
                    records.push(b'{');
                    for (i, sel) in req.selections.iter().enumerate() {
                        if i > 0 {
                            records.push(b',');
                        }
                        records.extend_from_slice(sel.as_bytes());
                        records.push(b':');
                        let val = &parsed[sel];
                        let raw = if val.is_null() {
                            "null".to_string()
                        } else {
                            // Use the raw JSON representation
                            val.to_string()
                        };
                        records.extend_from_slice(raw.as_bytes());
                    }
                    records.push(b'}');
                }

                stripes.push(Ok(volume_server_pb::QueriedStripe { records }));
            }
        }

        let stream = tokio_stream::iter(stripes);
        Ok(Response::new(Box::pin(stream)))
    }

    async fn volume_needle_status(
        &self,
        request: Request<volume_server_pb::VolumeNeedleStatusRequest>,
    ) -> Result<Response<volume_server_pb::VolumeNeedleStatusResponse>, Status> {
        self.check_grpc_admin_auth(&request)?;
        let req = request.into_inner();
        let vid = VolumeId(req.volume_id);
        let needle_id = NeedleId(req.needle_id);

        {
            // Try normal volume first
            let vol = {
                let store = self.state.store.read().unwrap();
                store.find_volume(vid).map(|(_, v)| v)
            };
            if let Some(vol) = vol {
                let n = Needle {
                    id: needle_id,
                    ..Needle::default()
                };
                match read_needle(vol, n).await {
                    Ok(n) => {
                        let ttl_str = n.ttl.as_ref().map_or(String::new(), |t| t.to_string());
                        return Ok(Response::new(
                            volume_server_pb::VolumeNeedleStatusResponse {
                                needle_id: n.id.0,
                                cookie: n.cookie.0,
                                size: n.size.0 as u32,
                                last_modified: n.last_modified,
                                crc: n.checksum.legacy_value(),
                                ttl: ttl_str,
                            },
                        ));
                    }
                    Err(crate::storage::volume::VolumeError::NotFound) => {
                        return Err(needle_not_found(needle_id));
                    }
                    // fs.verify skips "already deleted" by message, like Go's plain ErrorDeleted.
                    Err(e) => return Err(Status::unknown(e.to_string())),
                }
            }
        }

        // Intervals on shards held by other nodes are fetched or reconstructed, as in Go.
        use crate::server::store_ec::EcMiss;
        match crate::server::store_ec::read_ec_shard_needle_or_miss(&self.state, vid, needle_id)
            .await
        {
            Ok(Ok(n)) => {
                let ttl_str = match &n.ttl {
                    Some(t) if n.has_ttl() => t.to_string(),
                    _ => String::new(),
                };
                Ok(Response::new(
                    volume_server_pb::VolumeNeedleStatusResponse {
                        needle_id: n.id.0,
                        cookie: n.cookie.0,
                        size: n.size.0 as u32,
                        last_modified: n.last_modified,
                        crc: n.checksum.legacy_value(),
                        ttl: ttl_str,
                    },
                ))
            }
            Ok(Err(EcMiss::NotFound)) => Err(needle_not_found(needle_id)),
            // fs.verify skips "already deleted" by message, like Go's plain ErrorDeleted.
            Ok(Err(EcMiss::Deleted)) => Err(Status::unknown(
                crate::storage::volume::VolumeError::Deleted.to_string(),
            )),
            Ok(Err(EcMiss::VolumeNotFound)) => {
                Err(Status::not_found(format!("volume not found {}", vid)))
            }
            Err(e) => Err(Status::unknown(format!(
                "read ec shard needle {} from volume {}: {}",
                needle_id, vid, e
            ))),
        }
    }

    async fn ping(
        &self,
        request: Request<volume_server_pb::PingRequest>,
    ) -> Result<Response<volume_server_pb::PingResponse>, Status> {
        let req = request.into_inner();
        let now_ns = || {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos() as i64
        };

        let start = now_ns();

        // Empty target is a self-liveness probe and stays unauthenticated.
        // Otherwise gate the dial on cluster membership: volume servers only
        // know masters, so any other target type is refused. Mirrors Go's
        // volume_grpc_admin.go Ping admission check. tonic forbids returning
        // a body alongside an error, so we surface the InvalidArgument status
        // alone — behaviour-identical to Go's status.Errorf return.
        if !req.target.is_empty()
            && !self
                .state
                .is_known_ping_target(&req.target, &req.target_type)
                .await
        {
            return Err(Status::invalid_argument(format!(
                "unknown ping target {} of type {}",
                req.target, req.target_type
            )));
        }

        // Route ping based on target type (matches Go's volume_grpc_admin.go Ping)
        let remote_time_ns = if req.target_type == "volumeServer" {
            match ping_volume_server_target(&req.target, self.state.outgoing_grpc_tls.as_ref())
                .await
            {
                Ok(t) => t,
                Err(e) => {
                    return Err(Status::internal(format!(
                        "ping {} {}: {}",
                        req.target_type, req.target, e
                    )));
                }
            }
        } else if req.target_type == "master" {
            // Connect to target master and call its Ping RPC
            match ping_master_target(&req.target, self.state.outgoing_grpc_tls.as_ref()).await {
                Ok(t) => t,
                Err(e) => {
                    return Err(Status::internal(format!(
                        "ping {} {}: {}",
                        req.target_type, req.target, e
                    )));
                }
            }
        } else if req.target_type == "filer" {
            match ping_filer_target(&req.target, self.state.outgoing_grpc_tls.as_ref()).await {
                Ok(t) => t,
                Err(e) => {
                    return Err(Status::internal(format!(
                        "ping {} {}: {}",
                        req.target_type, req.target, e
                    )));
                }
            }
        } else {
            // Unknown target type → return 0
            0
        };

        let stop = now_ns();
        Ok(Response::new(volume_server_pb::PingResponse {
            start_time_ns: start,
            remote_time_ns,
            stop_time_ns: stop,
        }))
    }
}

/// The copy source's ReadVolumeFileStatus answer. `fetch` is the only
/// constructor, so holding one proves the source is reachable and holds the
/// volume. Readability alone is the gate: size/count comparisons invert after
/// divergent compaction and would block valid re-replication.
mod copy_source {
    use tonic::Status;

    use crate::pb::volume_server_pb;
    use crate::server::grpc_client::VolumeServerGrpcClient;

    pub(super) struct SourceVolumeStatus(volume_server_pb::ReadVolumeFileStatusResponse);

    impl SourceVolumeStatus {
        pub(super) async fn fetch(
            client: &mut VolumeServerGrpcClient,
            volume_id: u32,
        ) -> Result<Self, Status> {
            // Get file status from source
            let vol_info = client
                .read_volume_file_status(volume_server_pb::ReadVolumeFileStatusRequest {
                    volume_id,
                })
                .await
                .map_err(|e| Status::internal(format!("read volume file status failed, {}", e)))?
                .into_inner();
            super::check_volume_collection(&vol_info.collection)
                .map_err(|e| Status::internal(format!("source volume {}: {}", volume_id, e)))?;
            Ok(Self(vol_info))
        }
    }

    impl std::ops::Deref for SourceVolumeStatus {
        type Target = volume_server_pb::ReadVolumeFileStatusResponse;

        fn deref(&self) -> &Self::Target {
            &self.0
        }
    }
}

use copy_source::SourceVolumeStatus;

/// Go's writeTailedNeedle: a delete and an empty write both arrive as a
/// size-0 record; it is a delete when the key already has a record here,
/// and an empty write otherwise. A sender that starts again after a vacuum
/// repeats records, so `empty_writes` keeps the append time at the source of
/// each empty write applied.
fn write_tailed_needle(
    vol: &crate::storage::volume::Volume,
    n: &mut Needle,
    empty_writes: &mut std::collections::HashMap<NeedleId, u64>,
) -> Result<(), crate::storage::volume::VolumeError> {
    let (is_empty, append_at_ns) = (n.size.0 == 0, n.append_at_ns);
    if is_empty {
        if append_at_ns > 0 && empty_writes.get(&n.id) == Some(&append_at_ns) {
            return Ok(());
        }
        if let Some(size) = vol.lookup_needle(n.id)? {
            if !size.is_deleted() {
                vol.delete_needle(n, false)?;
            }
            return Ok(());
        }
    }
    vol.write_needle(n, true, false)?;
    if is_empty {
        empty_writes.insert(n.id, append_at_ns);
    }
    Ok(())
}

/// Deletes a VolumeCopy destination replica but keeps its remote data: its
/// .vif may point at the same cloud-tier object the source replica references,
/// so dropping that object would destroy the source's data. The pre-copy delete
/// and the failed-copy rollback both go through here.
fn delete_replica_keep_remote(
    store: &mut crate::storage::store::Store,
    vid: VolumeId,
) -> Result<(), crate::storage::volume::VolumeError> {
    store.delete_volume(vid, false, false, true)
}

/// Drops a pre-existing local replica before the copy overwrites its files.
/// Deleting before the source is confirmed reachable destroys a healthy copy
/// on a transient source outage (and, on retry, can lose the volume
/// entirely), so this takes the source's status as proof. The caller holds
/// the store write lock so the delete is atomic with the destination pick.
/// Returns the links and the access that put the replica back if the copy fails.
fn delete_existing_replica(
    store: &mut crate::storage::store::Store,
    vid: VolumeId,
    _source: &SourceVolumeStatus,
) -> Result<(Vec<(String, String)>, ReplicaAccess), Status> {
    let mut links = Vec::new();
    let mut access = ReplicaAccess::default();
    let linked = match store.find_volume(vid) {
        Some((loc_idx, vol)) => {
            // A commit between two of the links would back up a .dat and an
            // .idx that do not belong together.
            let claim = vol.claim_compaction().map_err(|e| {
                Status::internal(format!("failed to delete existing volume {}: {}", vid, e))
            })?;
            access = ReplicaAccess::stop_writes(loc_idx, &vol, &claim);
            access.replaced = Some(ReplacedCollection::record(store, vid, &vol.collection));
            link_replaced_volume_files(&vol, &mut links)
        }
        None => Ok(()),
    };
    let deleted = linked
        .map_err(|e| {
            Status::internal(format!(
                "preserve files of existing volume {} for rollback: {}",
                vid, e
            ))
        })
        .and_then(|()| {
            delete_replica_keep_remote(store, vid).map_err(|e| {
                Status::internal(format!("failed to delete existing volume {}: {}", vid, e))
            })
        });
    match deleted {
        Ok(()) => Ok((links, access)),
        Err(e) => Err(keep_existing_replica(store, vid, &links, access, e)),
    }
}

/// Keeps the collection of a replaced replica in `replaced_collections` until
/// the copy has landed or put the replica back.
struct ReplacedCollection {
    records: Arc<std::sync::Mutex<std::collections::HashMap<VolumeId, String>>>,
    vid: VolumeId,
}

impl ReplacedCollection {
    fn record(store: &crate::storage::store::Store, vid: VolumeId, collection: &str) -> Self {
        let records = store.replaced_collections.clone();
        records.lock().unwrap().insert(vid, collection.to_string());
        Self { records, vid }
    }
}

impl Drop for ReplacedCollection {
    fn drop(&mut self) {
        self.records
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.vid);
    }
}

/// The marks on a replica that its files do not hold if they were not
/// persisted.
#[derive(Default)]
struct ReplicaAccess {
    /// The disk the replica was mounted from.
    loc_idx: usize,
    separate_index: bool,
    no_write_or_delete: bool,
    no_write_can_delete: bool,
    unavailable: Option<String>,
    replaced: Option<ReplacedCollection>,
}

impl ReplicaAccess {
    /// Stops writes and deletes, and returns what the volume refused before.
    /// It waits for the write in flight: one whose fsync fails can still make
    /// the volume unavailable. Callers hold the claim, so that is never a
    /// compaction commit.
    fn stop_writes(
        loc_idx: usize,
        vol: &crate::storage::volume::Volume,
        _claim: &crate::storage::volume::CompactionClaim,
    ) -> Self {
        let _sync_guard = vol.data_file_sync_lock().lock().unwrap();
        let access = Self {
            loc_idx,
            separate_index: vol.file_name(".idx") != format!("{}.idx", vol.data_file_name()),
            no_write_or_delete: vol.is_no_write_or_delete(),
            no_write_can_delete: vol.is_no_write_can_delete(),
            unavailable: match vol.unavailable_error() {
                Some(crate::storage::volume::VolumeError::Unavailable(reason)) => Some(reason),
                _ => None,
            },
            replaced: None,
        };
        vol.stop_writes();
        access
    }
}

/// Mounts a replica whose files went back, and sets its marks again.
fn remount_replaced_replica(
    store: &mut crate::storage::store::Store,
    vid: VolumeId,
    collection: &str,
    access: ReplicaAccess,
) -> Result<(), crate::storage::volume::VolumeError> {
    store.mount_volume(vid, collection, access.loc_idx)?;
    let marked = match store.find_volume(vid) {
        Some((_, vol)) => {
            if let Some(reason) = access.unavailable
                && vol.unavailable_error().is_none()
            {
                vol.mark_unavailable(reason);
            }
            if access.no_write_or_delete || access.no_write_can_delete {
                vol.set_read_only_persist(!access.no_write_or_delete, false)
            } else {
                Ok(())
            }
        }
        None => Err(crate::storage::volume::VolumeError::NotFound),
    };
    if marked.is_err() {
        let _ = store.unmount_volume(vid);
    }
    marked
}

/// A delete that fails partway leaves the replica closed but registered. Takes
/// such a replica out of the store and returns its collection; one that
/// refused the delete is still open and stays.
fn unmount_closed_replica(
    store: &mut crate::storage::store::Store,
    vid: VolumeId,
) -> Option<String> {
    let collection = store.find_volume(vid).and_then(|(_, vol)| {
        (!vol.is_compacting() && !vol.has_data_backend()).then(|| vol.collection.clone())
    })?;
    if let Err(e) = store.unmount_volume(vid) {
        tracing::warn!("unmount volume {} after its failed delete: {}", vid, e);
    }
    Some(collection)
}

/// A delete that fails has closed the replica, and may have removed some of
/// its files: put those back and mount it again. A refused delete leaves the
/// replica open, so only the links go and it takes writes again.
fn keep_existing_replica(
    store: &mut crate::storage::store::Store,
    vid: VolumeId,
    links: &[(String, String)],
    access: ReplicaAccess,
    err: Status,
) -> Status {
    let Some(collection) = unmount_closed_replica(store, vid) else {
        for (link, _) in links {
            remove_replaced_backup(std::path::Path::new(link));
        }
        if let Some((_, vol)) = store.find_volume(vid) {
            vol.resume_writes();
        }
        return err;
    };
    // A file still there is the one the link was made from.
    let in_place = links
        .iter()
        .map(|(_, path)| path)
        .filter(|path| std::path::Path::new(path).exists())
        .cloned()
        .collect();
    let mut kept = links.to_vec();
    let left = put_files_back(&mut kept, &in_place, Default::default(), |_| {
        Default::default()
    });
    if !kept.is_empty() || !left.is_empty() {
        return with_unrestored_files(err, &kept, &left);
    }
    match remount_replaced_replica(store, vid, &collection, access) {
        Ok(()) => err,
        Err(e) => with_remount_error(err, &e),
    }
}

/// Puts each backup in `files` back at its path, in order. Once a file of a
/// volume cannot go back, its others come off again and stay in `files`, or the
/// next start would load the volume without it. `in_place` has the paths that
/// still hold the file their backup was linked from. Returns the paths that
/// could not come off.
fn put_files_back(
    files: &mut Vec<(String, String)>,
    in_place: &std::collections::HashSet<String>,
    mut incomplete: std::collections::HashSet<std::path::PathBuf>,
    volume_of: impl Fn(&str) -> std::path::PathBuf,
) -> Vec<String> {
    let mut restored = std::collections::HashSet::new();
    for (backup, path) in files.iter() {
        if in_place.contains(path)
            || (incomplete.contains(&volume_of(path)) && !is_local_vif(backup, path))
        {
            continue;
        }
        if let Err(e) = std::fs::rename(backup, path) {
            tracing::warn!("restore replaced file {}: {}", backup, e);
            incomplete.insert(volume_of(path));
        } else {
            restored.insert(path.clone());
        }
    }
    let mut left = Vec::new();
    files.retain(|(backup, path)| {
        let restored = restored.contains(path);
        let at_path = restored || in_place.contains(path);
        let file = if restored { path } else { backup };
        if at_path && (!incomplete.contains(&volume_of(path)) || is_local_vif(file, path)) {
            if !restored {
                remove_replaced_backup(std::path::Path::new(backup));
            }
            return false;
        }
        let taken_off = if restored {
            std::fs::rename(path, backup)
        } else {
            match std::fs::remove_file(path) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
                removed => removed,
            }
        };
        if let Err(e) = &taken_off {
            tracing::warn!("take {} off, its volume is incomplete: {}", path, e);
            left.push(path.clone());
        }
        !restored || taken_off.is_ok()
    });
    left
}

/// The next start finds a volume by its `.dat`, or by a `.vif` that names remote
/// files, so those go back last. They stay away when another file does, or the
/// volume would load without it.
fn restore_rank(path: &str) -> usize {
    match std::path::Path::new(path)
        .extension()
        .and_then(|e| e.to_str())
    {
        Some("note" | "unavailable") => 0,
        Some("vif") => 2,
        Some("dat") => 3,
        _ => 1,
    }
}

/// Whether `backup` is of a `.vif` without remote files. No volume loads from
/// that alone, and an EC volume may share it. One that cannot be read may have
/// remote files.
fn is_local_vif(backup: &str, path: &str) -> bool {
    path.ends_with(".vif")
        && std::fs::read_to_string(backup).is_ok_and(|info| {
            info.is_empty()
                || serde_json::from_str::<crate::storage::volume::VifVolumeInfo>(&info)
                    .is_ok_and(|vif| vif.files.is_empty())
        })
}

fn with_unrestored_files(err: Status, kept: &[(String, String)], left: &[String]) -> Status {
    let backups: Vec<&str> = kept.iter().map(|(backup, _)| backup.as_str()).collect();
    let mut message = format!(
        "{}; the replaced replica stays unmounted, its files are kept in {}",
        err.message(),
        backups.join(", ")
    );
    if !left.is_empty() {
        message += &format!("; could not take off {}", left.join(", "));
    }
    Status::new(err.code(), message)
}

fn with_remount_error(err: Status, e: &crate::storage::volume::VolumeError) -> Status {
    Status::new(
        err.code(),
        format!("{}; remount replaced replica: {}", err.message(), e),
    )
}

/// Mirrors Go's linkReplacedVolumeFiles: hard-links the replica's files into
/// `copying/`, so the inodes survive its delete. The paths come from the
/// mounted volume: it can sit on another disk, with its .idx beside the .dat.
/// They go back in this order, see `restore_rank`.
fn link_replaced_volume_files(
    vol: &crate::storage::volume::Volume,
    links: &mut Vec<(String, String)>,
) -> std::io::Result<()> {
    let mut paths = vec![
        vol.file_name(".unavailable"),
        vol.file_name(".idx"),
        format!("{}.idx", vol.data_file_name()),
        vol.file_name(".vif"),
        vol.file_name(".dat"),
    ];
    paths.dedup();
    for path in paths {
        if !std::path::Path::new(&path).exists() {
            continue;
        }
        let link = replaced_backup_path(&path)?;
        std::fs::hard_link(&path, &link)?;
        links.push((link, path));
    }
    Ok(())
}

/// A free `copying/replaced_<name>` path that backs up `path`. A backup an
/// earlier copy could not put back may be the only intact file, so it stays
/// and this one gets a numbered name.
fn replaced_backup_path(path: &str) -> std::io::Result<String> {
    let p = std::path::Path::new(path);
    let dir = p
        .parent()
        .unwrap_or_else(|| std::path::Path::new("."))
        .join("copying");
    std::fs::create_dir_all(&dir)?;
    let name = format!(
        "replaced_{}",
        p.file_name().unwrap_or_default().to_string_lossy()
    );
    let mut backup = dir.join(&name);
    let mut n = 0;
    while backup.symlink_metadata().is_ok() {
        n += 1;
        backup = dir.join(format!("{name}.{n}"));
    }
    Ok(backup.to_string_lossy().into_owned())
}

fn remove_replaced_backup(backup: &std::path::Path) {
    if let Err(e) = std::fs::remove_file(backup) {
        tracing::warn!("remove backup {}: {}", backup.display(), e);
    }
}

/// Removes every backup of the volumes `obsolete` accepts, numbered ones
/// included, and returns the first error. Removes none if `obsolete` fails for
/// one of them.
fn remove_replaced_backups(
    store: &crate::storage::store::Store,
    obsolete: impl Fn(&str) -> Result<bool, crate::storage::volume::VolumeError>,
) -> Result<(), crate::storage::volume::VolumeError> {
    let mut backups = Vec::new();
    let mut first_error = None;
    let mut failed = |path: &std::path::Path, e: std::io::Error| {
        if e.kind() != std::io::ErrorKind::NotFound {
            first_error.get_or_insert(std::io::Error::new(
                e.kind(),
                format!("{}: {}", path.display(), e),
            ));
        }
    };
    for dir in store
        .locations
        .iter()
        .flat_map(|loc| [&loc.directory, &loc.idx_directory])
    {
        let copying = std::path::Path::new(dir).join("copying");
        let entries = match std::fs::read_dir(&copying) {
            Ok(entries) => entries,
            Err(e) => {
                failed(&copying, e);
                continue;
            }
        };
        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(e) => {
                    failed(&copying, e);
                    continue;
                }
            };
            let file_name = entry.file_name();
            let Some(mut name) = file_name.to_str().and_then(|f| f.strip_prefix("replaced_"))
            else {
                continue;
            };
            if let Some((base, n)) = name.rsplit_once('.')
                && n.parse::<u32>().is_ok()
            {
                name = base;
            }
            if let Some((volume_name, _)) = name.rsplit_once('.')
                && obsolete(volume_name)?
            {
                backups.push(entry.path());
            }
        }
    }
    for backup in backups {
        if let Err(e) = std::fs::remove_file(&backup) {
            failed(&backup, e);
        }
    }
    first_error.map_or(Ok(()), |e| Err(e.into()))
}

/// The source's record counts before and after the copy decide whether the
/// copied replica's counts can be checked. Without the "before" snapshot the
/// check is skipped, not the copy.
async fn fetch_source_status_before(
    client: &mut VolumeServerGrpcClient,
    volume_id: u32,
    vid: VolumeId,
) -> Option<volume_server_pb::VolumeStatusResponse> {
    match client
        .volume_status(volume_server_pb::VolumeStatusRequest { volume_id })
        .await
    {
        Ok(resp) => Some(resp.into_inner()),
        Err(e) => {
            tracing::warn!(
                "failed to read source volume {} status before copy; skip record count validation: {}",
                vid,
                e
            );
            None
        }
    }
}

/// Go passes stream.Context() here, so a departing caller cancels the call.
/// Race it against the response channel the same way: a stalled source would
/// otherwise hold the copied, unmounted files past the caller.
async fn fetch_source_status_after(
    client: &mut VolumeServerGrpcClient,
    volume_id: u32,
    vid: VolumeId,
    tx: &tokio::sync::mpsc::Sender<Result<volume_server_pb::VolumeCopyResponse, Status>>,
) -> Result<volume_server_pb::VolumeStatusResponse, Status> {
    tokio::select! {
        res = client.volume_status(volume_server_pb::VolumeStatusRequest {
            volume_id,
        }) => res
            .map(|r| r.into_inner())
            .map_err(|e| {
                Status::internal(format!(
                    "read source volume {} status after copy failed: {}",
                    vid, e
                ))
            }),
        _ = tx.closed() => Err(Status::cancelled(format!(
            "volume {} copy cancelled by caller",
            vid
        ))),
    }
}

/// Where a VolumeCopy lands on this server.
struct CopyDestination {
    data_base_name: String,
    idx_base_name: String,
    /// A remote-backed volume only lands its .idx/.vif locally; the .dat stays in the tier.
    has_remote_dat: bool,
    /// The disk and headroom charge held by reserve_free_location; the copy
    /// settles it as its bytes land on disk, and a failed copy releases only
    /// what is still promised.
    loc_idx: usize,
    reserved_space: std::sync::atomic::AtomicU64,
    /// Files the copy displaced from the final basenames, kept as
    /// `copying/replaced_<name>` siblings so a failed copy can put an
    /// replica back the way it found it (Go's swap rollback).
    displaced_files: Vec<(String, String)>,
    /// The access of the displaced replica if it was mounted, so a failed
    /// copy mounts it again the way it was.
    replaced_access: Option<ReplicaAccess>,
}

impl CopyDestination {
    fn note_path(&self) -> String {
        format!("{}.note", self.data_base_name)
    }

    /// Remove everything a failed copy may have put on disk. The .rdb is the
    /// redb needle map that mount_volume builds next to the .idx: a copy that
    /// mounts and then fails validation is unmounted, not deleted, so without
    /// this the index database outlives the copy. A later copy of the same
    /// volume to this server then reuses it (RedbNeedleMap::try_reuse_rdb
    /// keeps an .rdb whose recorded idx size is not larger than the new .idx),
    /// which is wrong once the source has been compacted in between.
    ///
    /// When the index directory differs from the data directory, a leftover
    /// `.idx` beside the `.dat` makes load switch to that directory and trust
    /// the `.rdb` next to it, so those index artifacts are cleared on both
    /// bases. `.dat` and `.note` come off the data base only: another
    /// location can use this index directory as its data directory, and
    /// deleting `<idx base>.dat` would destroy that replica. A leftover
    /// `.unavailable` would make the mount refuse I/O on the copy.
    ///
    /// A regular volume and an EC volume for the same id share `<base>.vif`.
    /// `Volume::destroy` keeps that file while a non-empty `.ecx` is present;
    /// this does the same, or the pre-copy clear would undo that.
    ///
    /// The first error other than NotFound is returned: a surviving index is
    /// trusted by the next mount, so a caller that can still abort must know
    /// the removal failed. Missing files are fine — they were never written.
    fn partial_file_paths(&self) -> Vec<String> {
        let mut paths = vec![
            format!("{}.dat", self.data_base_name),
            format!("{}.note", self.data_base_name),
            format!("{}.unavailable", self.data_base_name),
        ];
        if !self.shares_vif_with_ec() {
            paths.push(format!("{}.vif", self.data_base_name));
        }
        let index_bases = if self.data_base_name == self.idx_base_name {
            vec![self.data_base_name.as_str()]
        } else {
            vec![self.data_base_name.as_str(), self.idx_base_name.as_str()]
        };
        for base in index_bases {
            for ext in [".idx", ".rdb", ".sdx"] {
                paths.push(format!("{base}{ext}"));
            }
        }
        paths
    }

    /// Move whatever sits at the final basenames into `copying/replaced_`
    /// siblings before the copy clears them. The store delete only covers a
    /// mounted replica, so files of an unmounted one (or a crashed copy's
    /// leftovers) would otherwise be unlinked with no way back. The `.note`
    /// comes along so a restored crashed copy keeps the marker the load scan
    /// rejects it by. A failure refuses the copy: removing what could not be
    /// displaced risks losing the replica.
    fn displace_existing_files(&mut self) -> std::io::Result<()> {
        // A sealed .ecx keeps the .vif where it is, but the incoming copy
        // truncates that shared file in place — a hard link would not save
        // it. Back its content up so a failed copy can restore it.
        let shared_vif = self
            .shares_vif_with_ec()
            .then(|| format!("{}.vif", self.data_base_name));
        let mut paths = self.partial_file_paths();
        if let Some(vif) = &shared_vif {
            paths.push(vif.clone());
        }
        for path in paths {
            let p = std::path::Path::new(&path);
            if !p.exists() {
                continue;
            }
            // A shared .vif outlives the replica's delete, so it may already
            // be linked; the copy truncates that inode, so the link goes.
            if let Some(i) = self.displaced_files.iter().position(|(_, b)| *b == path) {
                std::fs::remove_file(&self.displaced_files[i].0)?;
                self.displaced_files.remove(i);
            }
            let backup = replaced_backup_path(&path)?;
            if shared_vif.as_deref() == Some(path.as_str()) {
                if let Err(e) = std::fs::copy(p, &backup) {
                    let _ = std::fs::remove_file(&backup);
                    return Err(e);
                }
            } else {
                std::fs::rename(p, &backup)?;
            }
            self.displaced_files.push((backup, path));
        }
        Ok(())
    }

    /// Put displaced files back after a failed copy. Leftovers at the basenames
    /// are surviving partials of this copy, so they come off first and the
    /// restored set stays one generation. What cannot go back stays in
    /// `displaced_files`, see `put_files_back`.
    fn restore_displaced_files(&mut self) -> Vec<String> {
        self.displaced_files
            .sort_by_key(|(_, base)| restore_rank(base));
        // An .idx in a separate directory does not tell which disk its volume
        // is on, so there a failure counts for all of them.
        let separate_index = self.data_base_name != self.idx_base_name
            || self
                .replaced_access
                .as_ref()
                .is_some_and(|access| access.separate_index);
        let volume_of = |base: &str| {
            let path = std::path::Path::new(base).with_extension("");
            match path.file_name() {
                Some(name) if separate_index => std::path::PathBuf::from(name),
                _ => path,
            }
        };
        let mut incomplete = std::collections::HashSet::new();
        for (backup, base) in &self.displaced_files {
            if let Err(e) = std::fs::remove_file(base)
                && e.kind() != std::io::ErrorKind::NotFound
            {
                tracing::warn!(
                    "restore displaced file {}: cannot remove leftover {}: {}",
                    backup,
                    base,
                    e
                );
                incomplete.insert(volume_of(base));
            }
        }
        put_files_back(
            &mut self.displaced_files,
            &Default::default(),
            incomplete,
            volume_of,
        )
    }

    /// Undo a failed copy: the displaced files go back, and a replica this
    /// copy took out of the store is mounted again, unless a file is missing
    /// from it. Returns the copy's error, with what could not be undone.
    fn restore_replaced_replica(
        &mut self,
        state: &VolumeServerState,
        vid: VolumeId,
        coll: &str,
        err: Status,
    ) -> Status {
        let left = self.restore_displaced_files();
        if !self.displaced_files.is_empty() || !left.is_empty() {
            return with_unrestored_files(err, &self.displaced_files, &left);
        }
        let Some(access) = self.replaced_access.take() else {
            return err;
        };
        let mounted =
            remount_replaced_replica(&mut state.store.write().unwrap(), vid, coll, access);
        match mounted {
            Ok(()) => {
                state.volume_state_notify.notify_one();
                err
            }
            Err(e) => {
                tracing::warn!("remount replaced replica of volume {}: {}", vid, e);
                with_remount_error(err, &e)
            }
        }
    }

    /// The copy stays: the files it replaced are gone for good.
    fn drop_displaced_files(&mut self) {
        for (backup, _) in self.displaced_files.drain(..) {
            remove_replaced_backup(std::path::Path::new(&backup));
        }
    }

    /// The copy landed, so the backups that earlier failed copies of this
    /// volume kept are obsolete, on whichever disk they are.
    fn drop_earlier_backups(&self, store: &crate::storage::store::Store) {
        let volume_name = std::path::Path::new(&self.data_base_name)
            .file_name()
            .unwrap_or_default()
            .to_string_lossy();
        if let Err(e) = remove_replaced_backups(store, |name| Ok(name == volume_name)) {
            tracing::warn!("remove earlier backups of volume {}: {}", volume_name, e);
        }
    }

    fn remove_partial_files(&self) -> std::io::Result<()> {
        let paths = self.partial_file_paths();
        let mut first_err = None;
        for path in paths {
            if let Err(e) = std::fs::remove_file(&path)
                && e.kind() != std::io::ErrorKind::NotFound
                && first_err.is_none()
            {
                first_err = Some(e);
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// True when a sealed `.ecx` for this id sits on the data or index base,
    /// matching `Volume::shares_vif_with_ec_volume`: the shared `.vif` must
    /// outlive the regular volume's files.
    fn shares_vif_with_ec(&self) -> bool {
        let sealed_ecx = |base: &str| {
            std::fs::metadata(format!("{base}.ecx"))
                .map(|m| !m.is_dir() && m.len() > 0)
                .unwrap_or(false)
        };
        sealed_ecx(&self.idx_base_name)
            || (self.data_base_name != self.idx_base_name && sealed_ecx(&self.data_base_name))
    }

    /// Write a .note file to indicate copy in progress. A leftover note
    /// fails the volume load on restart, so a write failure must abort.
    fn write_note(&self, vid: VolumeId, source: &str) -> Result<(), Status> {
        let note_path = self.note_path();
        std::fs::write(&note_path, format!("copying from {}", source))
            .map_err(|e| Status::internal(format!("write .note for volume {}: {}", vid, e)))?;
        Ok(())
    }

    /// Bytes the copy put on disk stop needing the headroom charge, so a
    /// slow copy does not count its own .dat against the free space a
    /// second reservation needs.
    fn settle_reservation(&self, store: &crate::storage::store::Store, n: u64) {
        let n = n.min(self.reserved_space.load(Ordering::Relaxed));
        if n > 0 {
            store.commit_free_location(self.loc_idx, n);
            self.reserved_space.fetch_sub(n, Ordering::Relaxed);
        }
    }

    fn release_reservation(&self, store: &crate::storage::store::Store) {
        store.release_free_location(self.loc_idx, self.reserved_space.swap(0, Ordering::Relaxed));
    }

    /// The copied bytes are on disk now, so the pending charge ends without
    /// refunding the cache — the charge and the landed usage cancel out.
    fn commit_reservation(&self, store: &crate::storage::store::Store) {
        store.commit_free_location(self.loc_idx, self.reserved_space.swap(0, Ordering::Relaxed));
    }
}

impl VolumeGrpcService {
    /// The body of `volume_ec_shards_copy`, run under the volume's EC lifecycle lock.
    async fn volume_ec_shards_copy_locked(
        &self,
        req: volume_server_pb::VolumeEcShardsCopyRequest,
        vid: VolumeId,
        shard_ids: Vec<ShardId>,
    ) -> Result<Response<volume_server_pb::VolumeEcShardsCopyResponse>, Status> {
        // Select target location:
        //   When disk_id > 0: use that specific location.
        //   When disk_id == 0 (unset): auto-select via
        //   find_ec_shard_target_location, which prefers a disk that
        //   already owns one of the shards being copied (a retried move
        //   must overwrite in place, not leave two disks of this server
        //   claiming the same shard), then a disk that already has the EC
        //   volume mounted, then a disk that owns the .ecx on disk (volume
        //   not yet mounted — relevant for ec.rebuild, where only the
        //   first shard carries .ecx and subsequent shards must land on
        //   the same disk; see #9212), then any HDD, then any disk. The
        //   free-slot maths uses the volume's own data-shard count from its
        //   .vif so a custom-ratio volume is not scored as 10+4.
        let (dest_dir, dest_idx_dir) = {
            let store = self.state.store.read().unwrap();
            let count = store.locations.len();

            if req.disk_id > 0 {
                // Explicit disk selection
                if (req.disk_id as usize) >= count {
                    return Err(Status::invalid_argument(format!(
                        "invalid disk_id {}: only have {} disks",
                        req.disk_id, count
                    )));
                }
                let loc = &store.locations[req.disk_id as usize];
                if !req.disk_type.is_empty()
                    && loc.disk_type != DiskType::from_string(&req.disk_type)
                {
                    return Err(Status::invalid_argument(format!(
                        "disk {} is {}, not the requested disk type {}",
                        req.disk_id,
                        loc.disk_type.readable_string(),
                        req.disk_type
                    )));
                }
                (loc.directory.clone(), loc.idx_directory.clone())
            } else {
                // A batch whose requested shards are already owned by
                // different local disks has no single correct destination:
                // writing them all to one disk would duplicate the other
                // disks' claims. Refuse so the caller splits the batch per
                // shard (or chooses explicitly via disk_id).
                let owners = store.ec_shard_owner_disks(vid, &shard_ids);
                if owners.len() > 1 {
                    let dirs: Vec<&str> = owners
                        .iter()
                        .map(|&i| store.locations[i].directory.as_str())
                        .collect();
                    return Err(Status::failed_precondition(format!(
                        "volume {} shards {:?} are already owned by multiple local disks {:?}: no single destination; copy per shard or pass disk_id",
                        req.volume_id, shard_ids, dirs
                    )));
                }
                let data_shards = store.lookup_ec_data_shards(&req.collection, vid);
                match store.find_ec_shard_target_location(
                    &req.collection,
                    vid,
                    data_shards,
                    &req.disk_type,
                    &shard_ids,
                ) {
                    Some(i) => {
                        let loc = &store.locations[i];
                        (loc.directory.clone(), loc.idx_directory.clone())
                    }
                    None if !req.disk_type.is_empty() => {
                        return Err(Status::resource_exhausted(format!(
                            "no space left on a {} disk, or a disk of another type holds the shards",
                            req.disk_type
                        )));
                    }
                    None => {
                        return Err(Status::internal("no space left".to_string()));
                    }
                }
            }
        };

        // Connect to source and copy shard files via CopyFile
        let source = &req.source_data_node;
        let grpc_addr = parse_grpc_address(source).map_err(|e| {
            Status::internal(format!(
                "VolumeEcShardsCopy volume {} invalid source_data_node {}: {}",
                vid, source, e
            ))
        })?;

        let channel = connect_channel_guarded(
            &grpc_addr,
            source,
            self.state.outgoing_grpc_tls.as_ref(),
            GrpcDialOptions::stream(),
            self.state.allow_untrusted_remote_endpoints,
        )
        .await
        .map_err(|e| {
            Status::internal(format!(
                "VolumeEcShardsCopy volume {} connect to {}: {}",
                vid, grpc_addr, e
            ))
        })?;

        let mut client = volume_server_client(channel);
        let data_base = crate::storage::volume::volume_file_name(&dest_dir, &req.collection, vid);
        let index_base =
            crate::storage::volume::volume_file_name(&dest_idx_dir, &req.collection, vid);

        // A failed copy removes what it added, or every retry against the same
        // unusable source strands another unmounted shard on this disk. Files
        // already on the disk before the call are never tracked.
        let mut created: Vec<crate::server::store_ec::RemoveIncomplete> = Vec::new();

        // The index is staged first, so a source whose .ecx is unusable fails
        // the copy before any shard lands here. It is committed after every
        // other file, so a failed copy leaves an existing holder's index as is.
        let ecx_path = format!("{}.ecx", index_base);
        let mut staged_ecx: Option<crate::server::store_ec::RemoveIncomplete> = None;
        if req.copy_ecx_file {
            let copy_req = volume_server_pb::CopyFileRequest {
                volume_id: req.volume_id,
                collection: req.collection.clone(),
                is_ec_volume: true,
                ext: ".ecx".to_string(),
                compaction_revision: u32::MAX,
                stop_offset: i64::MAX as u64,
                ..Default::default()
            };
            let mut stream = client
                .copy_file(copy_req)
                .await
                .map_err(|e| {
                    Status::internal(format!(
                        "VolumeEcShardsCopy volume {} copy .ecx: {}",
                        vid, e
                    ))
                })?
                .into_inner();

            let staging = format!("{}.copying", ecx_path);
            let staged = crate::server::store_ec::RemoveIncomplete::new(&staging);
            let file = tokio::fs::File::create(&staging)
                .await
                .map_err(|e| Status::internal(format!("create {}: {}", staging, e)))?;
            let written = drain_copy_stream_to_file(&mut stream, file, &staging, ".ecx").await?;
            if written == 0 {
                return Err(Status::internal(format!(
                    "VolumeEcShardsCopy volume {}: source .ecx is 0 bytes",
                    vid
                )));
            }
            staged_ecx = Some(staged);
        }

        // Copy each shard. Each is staged and moved into place only once the
        // whole copy succeeds, so a failed transfer leaves a shard already here
        // as is and never removes one another writer put there.
        let mut staged_shards: Vec<(ShardId, crate::server::store_ec::RemoveIncomplete)> =
            Vec::new();
        for &shard_id in &shard_ids {
            let ext = format!(".ec{:02}", shard_id);
            let file_path = format!("{}{}.copying", data_base, ext);
            staged_shards.push((
                shard_id,
                crate::server::store_ec::RemoveIncomplete::new(&file_path),
            ));

            let copy_req = volume_server_pb::CopyFileRequest {
                volume_id: req.volume_id,
                collection: req.collection.clone(),
                is_ec_volume: true,
                ext: ext.clone(),
                compaction_revision: u32::MAX,
                stop_offset: i64::MAX as u64,
                ..Default::default()
            };
            let mut stream = client
                .copy_file(copy_req)
                .await
                .map_err(|e| {
                    Status::internal(format!(
                        "VolumeEcShardsCopy volume {} copy {}: {}",
                        vid, ext, e
                    ))
                })?
                .into_inner();

            let file = tokio::fs::File::create(&file_path)
                .await
                .map_err(|e| Status::internal(format!("create {}: {}", file_path, e)))?;
            drain_copy_stream_to_file(&mut stream, file, &file_path, &ext).await?;
        }

        // The sidecars are staged too and committed with the index, so a failed
        // copy cannot pair a new .vif with the index this disk keeps. The .vif
        // is fetched even when not installed: it names the copied shards' run.
        let mut staged_sidecars: Vec<(String, crate::server::store_ec::RemoveIncomplete)> =
            Vec::new();
        {
            let copy_req = volume_server_pb::CopyFileRequest {
                volume_id: req.volume_id,
                collection: req.collection.clone(),
                is_ec_volume: true,
                ext: ".vif".to_string(),
                compaction_revision: u32::MAX,
                stop_offset: i64::MAX as u64,
                ignore_source_file_not_found: true,
                ..Default::default()
            };
            let mut stream = client
                .copy_file(copy_req)
                .await
                .map_err(|e| {
                    Status::internal(format!(
                        "VolumeEcShardsCopy volume {} copy .vif: {}",
                        vid, e
                    ))
                })?
                .into_inner();

            let file_path = format!("{}.vif", data_base);
            let staging = format!("{}.copying", file_path);
            let staged = crate::server::store_ec::RemoveIncomplete::new(&staging);
            if drain_optional_copy_to_file(&mut stream, &staging, ".vif").await? > 0 {
                require_mounted_encode_run(&self.state.store.read().unwrap(), vid, &staging)?;
                if req.copy_vif_file {
                    staged_sidecars.push((file_path, staged));
                }
            }
        }

        // Copy .ecj file if requested. The journal is a *set* of ids: merge
        // the source's into the local one as a union, never append it whole,
        // or every balance round trip doubles it. A source without one
        // is not an error.
        if req.copy_ecj_file {
            let copy_req = volume_server_pb::CopyFileRequest {
                volume_id: req.volume_id,
                collection: req.collection.clone(),
                is_ec_volume: true,
                ext: ".ecj".to_string(),
                compaction_revision: u32::MAX,
                stop_offset: i64::MAX as u64,
                ignore_source_file_not_found: true,
                ..Default::default()
            };
            let mut stream = client
                .copy_file(copy_req)
                .await
                .map_err(|e| {
                    Status::internal(format!(
                        "VolumeEcShardsCopy volume {} copy .ecj: {}",
                        vid, e
                    ))
                })?
                .into_inner();
            let (ids, found) = receive_ecj_ids(&mut stream).await.map_err(|e| {
                Status::internal(format!(
                    "VolumeEcShardsCopy volume {} copy .ecj: {}",
                    vid, e
                ))
            })?;
            if found {
                let ecj_path = format!("{}.ecj", index_base);
                track_ec_copy_created(&mut created, &ecj_path);
                merge_ecj_ids(&self.state, vid, dest_dir.clone(), ecj_path, ids)
                    .await
                    .map_err(|e| {
                        Status::internal(format!(
                            "VolumeEcShardsCopy volume {} merge .ecj: {}",
                            vid, e
                        ))
                    })?;
            }
        }

        // Copy the generation-0 bitrot checksum sidecar (.ecsum) when requested, so
        // protection travels with the shards. Tolerant of a missing source (no-op):
        // this non-2PC path has no Prepare backstop, and an unprotected source
        // simply leaves the copy unprotected.
        if req.copy_ecsum_file {
            let copy_req = volume_server_pb::CopyFileRequest {
                volume_id: req.volume_id,
                collection: req.collection.clone(),
                is_ec_volume: true,
                ext: ".ecsum".to_string(),
                compaction_revision: u32::MAX,
                stop_offset: i64::MAX as u64,
                ignore_source_file_not_found: true,
                ..Default::default()
            };
            let mut stream = client
                .copy_file(copy_req)
                .await
                .map_err(|e| {
                    Status::internal(format!(
                        "VolumeEcShardsCopy volume {} copy .ecsum: {}",
                        vid, e
                    ))
                })?
                .into_inner();

            let file_path = format!("{}.ecsum", data_base);
            let staging = format!("{}.copying", file_path);
            let staged = crate::server::store_ec::RemoveIncomplete::new(&staging);
            if drain_optional_copy_to_file(&mut stream, &staging, ".ecsum").await? > 0 {
                staged_sidecars.push((file_path, staged));
            }
        }

        for (file_path, mut staged) in staged_sidecars {
            track_ec_copy_created(&mut created, &file_path);
            tokio::fs::rename(format!("{}.copying", file_path), &file_path)
                .await
                .map_err(|e| Status::internal(format!("commit {}: {}", file_path, e)))?;
            staged.committed();
        }

        for (shard_id, mut staged) in staged_shards {
            let shard_path = format!("{}.ec{:02}", data_base, shard_id);
            // A mounted shard reads the file once reopened, so it is not ours to remove.
            let mounted = self
                .state
                .store
                .read()
                .unwrap()
                .locations
                .iter()
                .find(|l| l.directory == dest_dir)
                .and_then(|l| l.find_ec_volume(vid))
                .is_some_and(|v| v.has_shard(shard_id));
            if !mounted {
                track_ec_copy_created(&mut created, &shard_path);
            }
            tokio::fs::rename(format!("{}.copying", shard_path), &shard_path)
                .await
                .map_err(|e| Status::internal(format!("commit {}: {}", shard_path, e)))?;
            staged.committed();
            // A mounted shard keeps reading the replaced inode until reopened.
            let mut store = self.state.store.write().unwrap();
            if let Some(loc) = store.locations.iter_mut().find(|l| l.directory == dest_dir) {
                if let Err(e) = loc.reopen_ec_shard(vid, shard_id) {
                    // Only this disk's mount reads the replaced file.
                    loc.unmount_ec_shards(vid, &[shard_id]);
                    drop(store);
                    self.state.volume_state_notify.notify_one();
                    return Err(Status::internal(format!(
                        "VolumeEcShardsCopy volume {}: reopen replaced shard {}: {}",
                        vid, shard_id, e
                    )));
                }
            }
        }

        if let Some(_staged) = staged_ecx {
            track_ec_copy_created(&mut created, &ecx_path);
            commit_staged_ecx(&format!("{}.copying", ecx_path), &ecx_path)
                .await
                .map_err(|e| Status::internal(format!("commit {}: {}", ecx_path, e)))?;
        }
        sync_copied_dirs(&[&data_base, &index_base]).map_err(|e| {
            Status::internal(format!(
                "VolumeEcShardsCopy volume {}: sync copied files: {}",
                vid, e
            ))
        })?;
        created.iter_mut().for_each(|file| file.committed());

        Ok(Response::new(
            volume_server_pb::VolumeEcShardsCopyResponse {},
        ))
    }

    async fn connect_to_copy_source(
        &self,
        vid: VolumeId,
        source: &str,
    ) -> Result<VolumeServerGrpcClient, Status> {
        // Parse source_data_node address: "ip:port.grpcPort" or "ip:port" (grpc = port + 10000)
        let grpc_addr = parse_grpc_address(source).map_err(|e| {
            Status::internal(format!(
                "VolumeCopy volume {} invalid source_data_node {}: {}",
                vid, source, e
            ))
        })?;

        let channel = connect_channel_guarded(
            &grpc_addr,
            source,
            self.state.outgoing_grpc_tls.as_ref(),
            GrpcDialOptions::stream(),
            self.state.allow_untrusted_remote_endpoints,
        )
        .await
        .map_err(|e| {
            Status::internal(format!(
                "VolumeCopy volume {} connect to {}: {}",
                vid, grpc_addr, e
            ))
        })?;

        Ok(volume_server_client(channel))
    }

    /// Query master for the .dat reservation a copy will make, as Go's
    /// VolumeCopy does before picking a destination. A remote-backed volume
    /// lands no .dat, so only a local copy needs the reservation.
    async fn copy_preallocate_size(&self, source: &SourceVolumeStatus) -> i64 {
        let has_remote_dat = source
            .volume_info
            .as_ref()
            .map(|vi| !vi.files.is_empty())
            .unwrap_or(false);
        if !has_remote_dat {
            let master = self.state.current_master().await;
            let grpc_addr = super::heartbeat::to_grpc_address(&master);
            match super::heartbeat::try_get_master_configuration(
                &grpc_addr,
                self.state.outgoing_grpc_tls.as_ref(),
            )
            .await
            {
                Ok(resp) if resp.volume_preallocate => {
                    return resp.volume_size_limit_m_b as i64 * 1024 * 1024;
                }
                Ok(_) => {}
                Err(e) => {
                    tracing::warn!("get master {} configuration: {}", master, e);
                }
            }
        }
        0
    }

    /// Picks the destination disk and, under the same write lock, drops a
    /// pre-existing local replica so its slot counts as free for the pick.
    fn plan_copy_destination(
        &self,
        req: &volume_server_pb::VolumeCopyRequest,
        vid: VolumeId,
        vol_info: &SourceVolumeStatus,
        had_existing_volume: bool,
        preallocate_size: i64,
    ) -> Result<CopyDestination, Status> {
        let requested_disk_type = if !req.disk_type.is_empty() {
            DiskType::from_string(&req.disk_type)
        } else {
            DiskType::from_string(&vol_info.disk_type)
        };

        let has_remote_dat = vol_info
            .volume_info
            .as_ref()
            .map(|vi| !vi.files.is_empty())
            .unwrap_or(false);
        let mut needed_space = if has_remote_dat {
            vol_info.idx_file_size
        } else {
            vol_info.dat_file_size
        };
        if !has_remote_dat && PREALLOCATE_SUPPORTED && preallocate_size as u64 > needed_space {
            // the .dat reserves the master's volume size limit up front, so
            // the location must fit the reservation, not just the copied
            // bytes (Go's neededSpace)
            needed_space = preallocate_size as u64;
        }

        let mut displaced_files = Vec::new();
        let mut replaced_access = None;
        // Find a free disk location using Go's Store.ReserveFreeLocation
        // semantics; the slot of the replica being replaced counts as free.
        let ((data_base, idx_base), loc_idx) = {
            let mut store = self.state.store.write().unwrap();
            let mut location = store.reserve_free_location(
                needed_space,
                |loc| {
                    loc.disk_type == requested_disk_type
                        && loc.available_space.load(Ordering::Relaxed) > needed_space
                },
                Some(vid),
            );
            if location.is_none() && has_remote_dat {
                location = store.reserve_replaced_location(vid, &requested_disk_type, needed_space);
            }
            let Some(loc_idx) = location else {
                return Err(Status::internal(format!(
                    "no space left {}",
                    requested_disk_type.readable_string()
                )));
            };
            let loc = &store.locations[loc_idx];
            let selected = (loc.directory.clone(), loc.idx_directory.clone());
            if had_existing_volume {
                match delete_existing_replica(&mut store, vid, vol_info) {
                    Ok((links, access)) => {
                        displaced_files = links;
                        replaced_access = Some(access);
                    }
                    Err(e) => {
                        store.release_free_location(loc_idx, needed_space);
                        self.state.volume_state_notify.notify_one();
                        return Err(e);
                    }
                }
            }
            (selected, loc_idx)
        };
        if had_existing_volume {
            self.state.volume_state_notify.notify_one();
        }

        let data_base_name =
            crate::storage::volume::volume_file_name(&data_base, &vol_info.collection, vid);
        let idx_base_name =
            crate::storage::volume::volume_file_name(&idx_base, &vol_info.collection, vid);

        Ok(CopyDestination {
            data_base_name,
            idx_base_name,
            has_remote_dat,
            loc_idx,
            reserved_space: std::sync::atomic::AtomicU64::new(needed_space),
            replaced_access,
            displaced_files,
        })
    }
}

/// The part of a VolumeCopy that runs after the handler has returned its stream.
struct VolumeCopyJob {
    state: Arc<VolumeServerState>,
    req: volume_server_pb::VolumeCopyRequest,
    vid: VolumeId,
    source: SourceVolumeStatus,
    source_status_before: Option<volume_server_pb::VolumeStatusResponse>,
    dest: CopyDestination,
    preallocate_size: i64,
    // Declared before `tx`, so it is dropped first: the caller takes the end
    // of the stream as the end of the copy and may copy the volume again at
    // once, which the claim would still refuse as "already in progress".
    _copy_claim: VolumeCopyClaim,
    tx: tokio::sync::mpsc::Sender<Result<volume_server_pb::VolumeCopyResponse, Status>>,
}

impl VolumeCopyJob {
    async fn run(
        &self,
        client: &mut VolumeServerGrpcClient,
        mounted: &mut bool,
    ) -> Result<(), Status> {
        let (state, req, vid, tx) = (&self.state, &self.req, self.vid, &self.tx);
        // Nothing below is worth doing for a caller that has already
        // gone: the transfer would spend the source's bandwidth and the
        // destination's disk on a volume nobody will take delivery of.
        if tx.is_closed() {
            return Err(Status::cancelled(format!(
                "volume {} copy cancelled by caller",
                vid
            )));
        }

        let report_interval: i64 = 128 * 1024 * 1024;
        let mut next_report_target: i64 = report_interval;
        let io_byte_per_second = if req.io_byte_per_second > 0 {
            req.io_byte_per_second
        } else {
            state.maintenance_byte_per_second
        };
        let mut throttler = WriteThrottler::new(io_byte_per_second);

        let dat_on_disk = self.preallocate_dat().await?;

        let dest = &self.dest;
        let store = &self.state.store;
        let mut settle = |landed: i64| {
            if landed > 0 {
                dest.settle_reservation(&store.read().unwrap(), landed as u64);
            }
        };
        let mut progress = CopyProgress {
            tx,
            next_report_target: &mut next_report_target,
            report_interval,
            throttler: &mut throttler,
            settle: &mut settle,
        };
        self.transfer_files(client, &mut progress, dat_on_disk)
            .await?;

        let source_status_after =
            fetch_source_status_after(client, self.req.volume_id, vid, tx).await?;
        let last_append_at_ns = self.finish_copied_files().await?;
        self.mount_and_reply(last_append_at_ns, &source_status_after, mounted)
            .await
    }

    /// Reserve the .dat's full size up front, matching Go's VolumeCopy
    /// CreateVolumeFile. Returns the bytes the filesystem actually holds —
    /// settled at once, since statfs already counts them — which a failed
    /// fallocate reports as 0 so the write progress settles them instead.
    async fn preallocate_dat(&self) -> Result<u64, Status> {
        let (data_base_name, has_remote_dat) =
            (&self.dest.data_base_name, self.dest.has_remote_dat);
        if has_remote_dat {
            return Ok(0);
        }
        // The final size is known, so reserve it up front and the copy
        // lands in as few extents as the filesystem can give it.
        let preallocate_size = self
            .preallocate_size
            .max(self.source.dat_file_size as i64);
        let dat_path = format!("{}.dat", data_base_name);
        let file = std::fs::File::create(&dat_path).map_err(|e| {
            Status::internal(format!(
                "create preallocated volume file {}: {}",
                dat_path, e
            ))
        })?;
        preallocate_file(&file, preallocate_size as u64);
        let allocated = allocated_file_size(&file);
        self.dest
            .settle_reservation(&self.state.store.read().unwrap(), allocated);
        Ok(allocated)
    }

    /// Pull the .dat (unless it stays in the remote tier), .idx and .vif.
    /// dat_on_disk is how much of the .dat statfs already counts, so only
    /// writes past it settle the charge.
    async fn transfer_files(
        &self,
        client: &mut VolumeServerGrpcClient,
        progress: &mut CopyProgress<'_>,
        dat_on_disk: u64,
    ) -> Result<(), Status> {
        let (req, vol_info) = (&self.req, &self.source);
        let (data_base_name, idx_base_name, has_remote_dat) = (
            &self.dest.data_base_name,
            &self.dest.idx_base_name,
            self.dest.has_remote_dat,
        );
        // Copy .dat file. Writing in place into the just-preallocated file
        // keeps its fallocated blocks — truncating would free them at open
        // and re-spend the headroom as the bytes stream back in.
        if !has_remote_dat {
            let dat_path = format!("{}.dat", data_base_name);
            let dat_modified_ts_ns = copy_file_from_source(
                client,
                &CopyFileSpec {
                    is_ec_volume: false,
                    collection: &req.collection,
                    volume_id: req.volume_id,
                    compaction_revision: vol_info.compaction_revision,
                    stop_offset: vol_info.dat_file_size,
                    dest_path: &dat_path,
                    ext: ".dat",
                    is_append: true,
                    ignore_source_not_found: true,
                    report_progress: true,
                    settle_skip: dat_on_disk as i64,
                },
                progress,
            )
            .await?;
            if dat_modified_ts_ns > 0 {
                let _ = set_file_mtime(&dat_path, dat_modified_ts_ns);
            }
        }

        // Copy .idx file
        let idx_path = format!("{}.idx", idx_base_name);
        let idx_modified_ts_ns = copy_file_from_source(
            client,
            &CopyFileSpec {
                is_ec_volume: false,
                collection: &req.collection,
                volume_id: req.volume_id,
                compaction_revision: vol_info.compaction_revision,
                stop_offset: vol_info.idx_file_size,
                dest_path: &idx_path,
                ext: ".idx",
                is_append: false,
                ignore_source_not_found: false,
                report_progress: false,
                settle_skip: 0,
            },
            progress,
        )
        .await?;
        if idx_modified_ts_ns > 0 {
            let _ = set_file_mtime(&idx_path, idx_modified_ts_ns);
        }

        // Copy .vif file (ignore if not found on source)
        let vif_path = format!("{}.vif", data_base_name);
        let vif_modified_ts_ns = copy_file_from_source(
            client,
            &CopyFileSpec {
                is_ec_volume: false,
                collection: &req.collection,
                volume_id: req.volume_id,
                compaction_revision: vol_info.compaction_revision,
                stop_offset: 1024 * 1024,
                dest_path: &vif_path,
                ext: ".vif",
                is_append: false,
                ignore_source_not_found: true,
                report_progress: false,
                settle_skip: 0,
            },
            progress,
        )
        .await?;
        if vif_modified_ts_ns > 0 {
            let _ = set_file_mtime(&vif_path, vif_modified_ts_ns);
        }
        Ok(())
    }

    /// Verify the copied sizes and return last_append_at_ns.
    async fn finish_copied_files(&self) -> Result<u64, Status> {
        let (vid, vol_info) = (self.vid, &self.source);
        let (data_base_name, has_remote_dat) =
            (&self.dest.data_base_name, self.dest.has_remote_dat);
        let idx_path = format!("{}.idx", self.dest.idx_base_name);

        // Verify file sizes
        if !has_remote_dat {
            let dat_path = format!("{}.dat", data_base_name);
            check_copy_file_size(&dat_path, vol_info.dat_file_size)?;
        }
        if vol_info.idx_file_size > 0 {
            check_copy_file_size(&idx_path, vol_info.idx_file_size)?;
        }

        // Find last_append_at_ns from copied files
        let last_append_at_ns = if !has_remote_dat {
            let (dat_path, version) = (format!("{}.dat", data_base_name), vol_info.version);
            tokio::task::spawn_blocking(move || {
                find_last_append_at_ns(&idx_path, &dat_path, version)
            })
            .await
            .map_err(|e| Status::internal(format!("read append times of volume {}: {}", vid, e)))?
        } else {
            None
        };
        Ok(last_append_at_ns.unwrap_or(vol_info.dat_file_timestamp_seconds * 1_000_000_000))
    }

    async fn mount_and_reply(
        &self,
        last_append_at_ns: u64,
        source_status_after: &volume_server_pb::VolumeStatusResponse,
        mounted: &mut bool,
    ) -> Result<(), Status> {
        let (state, vid, vol_info, tx) = (&self.state, self.vid, &self.source, &self.tx);
        // An orphaned mount is how an abandoned copy does lasting
        // damage: the destination carries that volume's index cache for
        // the lifetime of the process, and under replication=000 the
        // cluster is left holding one volume id on two servers, both
        // writable, which concurrent writes can diverge.
        if tx.is_closed() {
            return Err(Status::cancelled(format!(
                "volume {} copy cancelled by caller before mount",
                vid
            )));
        }

        let validate_counts =
            copy_counts_stable(self.source_status_before.as_ref(), source_status_after);
        if !validate_counts {
            tracing::debug!(
                "source volume {} changed during copy; skip record count validation",
                vid
            );
        }

        // The .note has to stay on disk until the renames are.
        sync_copied_dirs(&[&self.dest.data_base_name, &self.dest.idx_base_name])
            .map_err(|e| Status::internal(format!("sync copied files of volume {}: {}", vid, e)))?;
        // The next start removes files that have a .note, so it stays until
        // the copy is checked. One left behind would remove a good copy, so a
        // removal failure must fail the copy.
        if let Err(e) = std::fs::remove_file(self.dest.note_path())
            && e.kind() != std::io::ErrorKind::NotFound
        {
            return Err(Status::internal(format!(
                "remove .note for volume {}: {}",
                vid, e
            )));
        }
        sync_copied_dirs(&[&self.dest.data_base_name]).map_err(|e| {
            Status::internal(format!("sync .note removal for volume {}: {}", vid, e))
        })?;

        // Mount and validate the volume under one store lock, so a replica that
        // fails validation is unloaded before the next heartbeat can announce it.
        let copied = {
            let mut store = state.store.write().unwrap();
            store
                .mount_volume(vid, &vol_info.collection, self.dest.loc_idx)
                .map_err(|e| {
                    Status::internal(format!("failed to mount or validate volume {}: {}", vid, e))
                })?;
            if validate_counts
                && let Some((_, v)) = store.find_volume(vid)
                && let Err(e) = check_copy_counts(
                    vid,
                    source_status_after,
                    v.file_count() as u64,
                    v.deleted_count() as u64,
                )
            {
                // Cannot fail: mounted under this same guard, so it cannot be compacting.
                let _ = store.unmount_volume(vid);
                return Err(Status::internal(format!(
                    "failed to mount or validate volume {}: {}",
                    vid, e
                )));
            }
            *mounted = true;
            // If the reply fails, the copy is deleted with every mark and write
            // it took, so it takes none before.
            let copied = store.find_volume(vid).map(|(_, v)| v);
            if let Some(v) = &copied {
                let _sync_guard = v.data_file_sync_lock().lock().unwrap();
                v.stop_writes();
            }
            copied
        };
        state.volume_state_notify.notify_one();

        // Send final response with last_append_at_ns. A failed send
        // means the caller is gone: the mount above raced a departing
        // receiver (the pre-mount is_closed() check cannot close that
        // window), and leaving the volume mounted is exactly the orphan
        // this PR prevents. Surface it as Cancelled so the error branch
        // unmounts and deletes the replica it just created.
        if tx
            .send(Ok(volume_server_pb::VolumeCopyResponse {
                last_append_at_ns,
                processed_bytes: 0,
            }))
            .await
            .is_err()
        {
            return Err(Status::cancelled(format!(
                "volume {} copy cancelled by caller after mount",
                vid
            )));
        }
        if let Some(v) = copied {
            v.resume_writes();
            // The mount was reported as read-only.
            state.volume_state_notify.notify_one();
        }

        Ok(())
    }

    async fn cleanup_failed_copy(&mut self, mut e: Status, mounted: bool) {
        let (state, req, vid, tx) = (&self.state, &self.req, self.vid, &self.tx);
        // An abandoned copy is otherwise invisible here: the error goes
        // to a channel nobody is reading. Logging it gives the operator
        // the cause behind the balancer's "delete that copy, then re-run
        // the move".
        if e.code() == tonic::Code::Cancelled {
            tracing::info!(
                "volume {} copy from {} abandoned by its caller, discarding the partial copy",
                vid,
                req.source_data_node
            );
        } else {
            tracing::warn!(
                "volume {} copy from {} failed: {}",
                vid,
                req.source_data_node,
                e
            );
        }
        // Clean up on error. If the volume was mounted (the after-mount
        // race), delete_volume unmounts it from the store AND removes
        // its files in one step; remove_partial_files covers the
        // never-mounted and mounted-then-unmounted cases and is a
        // harmless no-op when delete_volume already removed the files.
        let mut keep_files = false;
        if mounted {
            let mut store = state.store.write().unwrap();
            match delete_replica_keep_remote(&mut store, vid) {
                Ok(()) => {}
                Err(e) => {
                    tracing::warn!(
                        "volume {} copy cleanup could not delete the mounted replica: {}",
                        vid,
                        e
                    );
                    // A refused delete (e.g. the volume is compacting)
                    // leaves it open; unlinking its files now would strand
                    // a live replica. One that failed partway broke the
                    // copy, so the replaced replica goes back.
                    unmount_closed_replica(&mut store, vid);
                    if let Some((_, v)) = store.find_volume(vid) {
                        v.resume_writes();
                        keep_files = true;
                    }
                }
            }
            state.volume_state_notify.notify_one();
        }
        if keep_files {
            // The mounted copy's files stay; the replica it displaced is
            // replaced for good.
            self.dest.drop_displaced_files();
        } else {
            if let Err(e) = self.dest.remove_partial_files() {
                tracing::warn!(
                    "volume {} copy cleanup could not remove all partial files: {} (a surviving index may poison the next copy)",
                    vid,
                    e
                );
            }
            e = self
                .dest
                .restore_replaced_replica(state, vid, &self.source.collection, e);
        }
        self.dest
            .release_reservation(&state.store.read().unwrap());
        let _ = tx.send(Err(e)).await;
    }
}

/// Dial a ping target, bounding the whole connect at 5s.
///
/// The outer timeout is not redundant with `GrpcDialOptions`' connect timeout:
/// tonic hands that one to the HTTP connector, so it bounds the TCP dial only.
/// A ping to a TLS peer that accepts the connection and then stalls in the
/// handshake needs this wrapper to come back at all.
async fn connect_ping_target(
    target: &str,
    tls: Option<&super::grpc_client::OutgoingGrpcTlsConfig>,
) -> Result<tonic::transport::Channel, String> {
    let grpc_host_port = parse_grpc_address(target)?;
    // Ping is unary, but `stream()` is still right: these three have no
    // per-request deadline today, and `unary()` would add a 10 s one.
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        connect_channel(&grpc_host_port, tls, GrpcDialOptions::stream()),
    )
    .await
    .map_err(|_| "connection timeout".to_string())?
    .map_err(|e| e.to_string())
}

/// Ping a remote volume server target by actually calling its Ping RPC (matches Go behavior).
async fn ping_volume_server_target(
    target: &str,
    tls: Option<&super::grpc_client::OutgoingGrpcTlsConfig>,
) -> Result<i64, String> {
    let mut client = volume_server_client(connect_ping_target(target, tls).await?);
    let resp = client
        .ping(volume_server_pb::PingRequest {
            target: String::new(),
            target_type: String::new(),
        })
        .await
        .map_err(|e| e.to_string())?;
    Ok(resp.into_inner().start_time_ns)
}

/// Ping a remote master target by actually calling its Ping RPC (matches Go behavior).
async fn ping_master_target(
    target: &str,
    tls: Option<&super::grpc_client::OutgoingGrpcTlsConfig>,
) -> Result<i64, String> {
    let mut client = master_client(connect_ping_target(target, tls).await?);
    let resp = client
        .ping(master_pb::PingRequest {
            target: String::new(),
            target_type: String::new(),
        })
        .await
        .map_err(|e| e.to_string())?;
    Ok(resp.into_inner().start_time_ns)
}

/// Ping a remote filer target by calling its Ping RPC (matches Go behavior).
async fn ping_filer_target(
    target: &str,
    tls: Option<&super::grpc_client::OutgoingGrpcTlsConfig>,
) -> Result<i64, String> {
    let mut client = filer_client(connect_ping_target(target, tls).await?);
    let resp = client
        .ping(filer_pb::PingRequest::default())
        .await
        .map_err(|e| e.to_string())?;
    Ok(resp.into_inner().start_time_ns)
}

// parse_grpc_address moved to super::grpc_client::parse_grpc_address
// for sharing with the distributed-EC-read path in server/store_ec.rs.
// In-file callers below still write `parse_grpc_address(...)`; this
// `use` makes them resolve to the new home without churning every
// call site.
use super::grpc_client::parse_grpc_address;

/// Staging copies of EC files that receive_file is writing.
static RECEIVING_EC_FILES: std::sync::Mutex<std::collections::BTreeSet<String>> =
    std::sync::Mutex::new(std::collections::BTreeSet::new());

/// Numbers each received EC file's staging copy.
static RECEIVE_FILE_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// A staging path for a received EC file that no other writer shares. Unless
/// it was renamed into place, dropping it removes the copy, also when the RPC
/// is cancelled mid-stream.
struct ReceivingEcFile {
    staged: String,
    committed: bool,
}

impl ReceivingEcFile {
    /// Copies of `final_path` that interrupted receives left behind are
    /// removed, as Go's stageReceivedEcFile does.
    fn begin(final_path: &str) -> Self {
        let seq = RECEIVE_FILE_SEQ.fetch_add(1, Ordering::Relaxed) + 1;
        let staged = format!("{}.{}.copying", final_path, seq);
        receiving_ec_files().insert(staged.clone());

        let path = std::path::Path::new(final_path);
        if let (Some(dir), Some(name)) = (path.parent(), path.file_name().and_then(|n| n.to_str()))
        {
            let prefix = format!("{}.", name);
            for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
                let Ok(entry_name) = entry.file_name().into_string() else {
                    continue;
                };
                let Some(seq) = entry_name
                    .strip_prefix(&prefix)
                    .and_then(|rest| rest.strip_suffix(".copying"))
                else {
                    continue;
                };
                if seq.is_empty() || !seq.bytes().all(|b| b.is_ascii_digit()) {
                    continue;
                }
                let leftover = format!("{}.{}.copying", final_path, seq);
                let live = receiving_ec_files();
                if !live.contains(&leftover) {
                    let _ = std::fs::remove_file(&leftover);
                }
            }
        }
        Self {
            staged,
            committed: false,
        }
    }
}

impl Drop for ReceivingEcFile {
    fn drop(&mut self) {
        if !self.committed {
            let _ = std::fs::remove_file(&self.staged);
        }
        receiving_ec_files().remove(&self.staged);
    }
}

fn receiving_ec_files() -> std::sync::MutexGuard<'static, std::collections::BTreeSet<String>> {
    RECEIVING_EC_FILES
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Records a file volume_ec_shards_copy is about to add, so a failed copy
/// removes it; a file already on the disk is left out.
fn track_ec_copy_created(created: &mut Vec<crate::server::store_ec::RemoveIncomplete>, path: &str) {
    if matches!(std::fs::metadata(path), Err(e) if e.kind() == std::io::ErrorKind::NotFound) {
        created.push(crate::server::store_ec::RemoveIncomplete::new(path));
    }
}

/// Installs a staged index at `ecx_path`. An index already there is
/// overwritten in place: mounted EC volumes read it through open handles,
/// which a rename would leave on the replaced inode.
async fn commit_staged_ecx(staged: &str, ecx_path: &str) -> std::io::Result<()> {
    use tokio::io::AsyncWriteExt;
    let mut dst = match tokio::fs::OpenOptions::new()
        .write(true)
        .open(ecx_path)
        .await
    {
        Ok(dst) => dst,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return tokio::fs::rename(staged, ecx_path).await;
        }
        Err(e) => return Err(e),
    };
    let mut src = tokio::fs::File::open(staged).await?;
    let n = tokio::io::copy(&mut src, &mut dst).await?;
    dst.flush().await?;
    dst.set_len(n).await?;
    dst.sync_all().await
}

/// Set the modification time of a file from nanoseconds since Unix epoch.
fn set_file_mtime(path: &str, modified_ts_ns: i64) -> std::io::Result<()> {
    use std::time::{Duration, SystemTime};
    let ts = if modified_ts_ns >= 0 {
        SystemTime::UNIX_EPOCH + Duration::from_nanos(modified_ts_ns as u64)
    } else {
        SystemTime::UNIX_EPOCH
    };
    let file = std::fs::File::open(path)?;
    let ft = std::fs::FileTimes::new().set_accessed(ts).set_modified(ts);
    file.set_times(ft)
}

/// An optional copy (the source may lack the file) streams into
/// `<file_path>.copying` and is renamed into place only once the source sent
/// bytes, so a missing source or a failed stream leaves an existing destination
/// untouched, as Go's writeToFile does for ignore_source_file_not_found.
async fn drain_optional_copy_to_file(
    stream: &mut tonic::Streaming<volume_server_pb::CopyFileResponse>,
    file_path: &str,
    what: &str,
) -> Result<u64, Status> {
    let staging = format!("{}.copying", file_path);
    let mut incomplete = crate::server::store_ec::RemoveIncomplete::new(&staging);
    let file = tokio::fs::File::create(&staging)
        .await
        .map_err(|e| Status::internal(format!("create {}: {}", staging, e)))?;
    let written = drain_copy_stream_to_file(stream, file, &staging, what).await?;
    if written > 0 {
        tokio::fs::rename(&staging, file_path)
            .await
            .map_err(|e| Status::internal(format!("commit {}: {}", file_path, e)))?;
        incomplete.committed();
    }
    Ok(written)
}

/// Drain a CopyFile stream into `file`, returning the number of bytes written.
///
/// Uses async, buffered I/O (`tokio::fs` + `BufWriter`) so the receive-and-write
/// loop never blocks a Tokio worker thread on disk I/O — a synchronous
/// `std::fs::File::write_all` per chunk would stall the runtime for the duration
/// of each write (noticeable for a large `.ecx`/`.dat` on a slow or busy disk).
///
/// On any recv/write/flush error the partially written destination is removed
/// (matching `receive_file` and the Go volume server), so a failed copy never
/// leaves a truncated shard or checksum file behind for a later reader to trip on.
/// Puts the file names of a copy on disk: the source may be deleted as soon as
/// the copy is reported done.
fn sync_copied_dirs(base_file_names: &[&str]) -> std::io::Result<()> {
    for base_file_name in base_file_names {
        crate::storage::volume::fsync_dir(base_file_name)?;
    }
    Ok(())
}

async fn drain_copy_stream_to_file(
    stream: &mut tonic::Streaming<volume_server_pb::CopyFileResponse>,
    file: tokio::fs::File,
    file_path: &str,
    what: &str,
) -> Result<u64, Status> {
    use tokio::io::AsyncWriteExt;
    let mut writer = tokio::io::BufWriter::new(file);
    let write_all = async {
        let mut written: u64 = 0;
        while let Some(chunk) = stream
            .message()
            .await
            .map_err(|e| Status::internal(format!("recv {}: {}", what, e)))?
        {
            writer
                .write_all(&chunk.file_content)
                .await
                .map_err(|e| Status::internal(format!("write {}: {}", file_path, e)))?;
            written += chunk.file_content.len() as u64;
        }
        writer
            .flush()
            .await
            .map_err(|e| Status::internal(format!("flush {}: {}", file_path, e)))?;
        writer
            .get_ref()
            .sync_all()
            .await
            .map_err(|e| Status::internal(format!("sync {}: {}", file_path, e)))?;
        Ok::<u64, Status>(written)
    };
    match write_all.await {
        Ok(written) => Ok(written),
        Err(e) => {
            // Close the handle, then drop the truncated file so it isn't mistaken
            // for a complete shard/sidecar. Best-effort: the original error wins.
            drop(writer);
            let _ = tokio::fs::remove_file(file_path).await;
            Err(e)
        }
    }
}

/// Refuses a copied .vif of another encode run than the one this server mounts
/// for the volume: the mounted volume would keep reporting its run while
/// serving the copied bytes.
fn require_mounted_encode_run(
    store: &crate::storage::store::Store,
    vid: VolumeId,
    staged_vif: &str,
) -> Result<(), Status> {
    let run = read_vif_encode_run(staged_vif);
    if run == 0 {
        return Ok(());
    }
    for loc in &store.locations {
        if let Some(ecv) = loc.find_ec_volume(vid)
            && ecv.encode_ts_ns != 0
            && ecv.encode_ts_ns != run
        {
            return Err(Status::failed_precondition(format!(
                "VolumeEcShardsCopy volume {}: copied shards are encode run {} but {} mounts run {}",
                vid, run, loc.directory, ecv.encode_ts_ns
            )));
        }
    }
    Ok(())
}

type EcShardReadChunk = Result<volume_server_pb::VolumeEcShardReadResponse, Status>;

/// Reads a range of an EC shard for a peer. This waits for the shard's disk, so
/// the store lock only resolves the shard.
async fn read_ec_shard_for_peer(
    state: &VolumeServerState,
    req: volume_server_pb::VolumeEcShardReadRequest,
    vid: VolumeId,
    shard_id: ShardId,
) -> Result<Vec<EcShardReadChunk>, Status> {
    // Identity of the shard actually served, echoed on every response chunk so
    // the client can reject a different encode run even from a pre-upgrade server.
    let (index, shard, served_encode_ts_ns) = {
        let store = state.store.read().unwrap();
        // Reconciled EC volumes can have their shards split across
        // disks (e.g. shards 0/12 on disk 0, shard 1 on disk 1), so
        // resolve the EcVolume from the *shard*'s home location
        // rather than first-match `find_ec_volume(vid)` which would
        // miss shards that live on a sibling. Mirrors Go's findEcShard.
        let ec_vol = store
            .find_ec_volume_with_shard(vid, shard_id)
            .ok_or_else(|| {
                Status::not_found(format!(
                    "ec volume {} shard {} not found",
                    req.volume_id, req.shard_id
                ))
            })?;

        // Reject a shard whose identity doesn't match the caller's index; the caller
        // then recovers from parity. Lenient only when the caller has no identity
        // (pre-upgrade reader): a known caller must not accept an unstamped holder,
        // which would serve a stale shard from a different encode run.
        if req.encode_ts_ns != 0 && req.encode_ts_ns != ec_vol.encode_ts_ns {
            return Err(Status::failed_precondition(format!(
                "ec shard {}.{} belongs to a different encode run",
                req.volume_id, req.shard_id
            )));
        }
        if ec_vol.get_io_error_state().2 {
            return Err(Status::unavailable(format!(
                "ec shard {}.{} is on a disk quarantined after IO errors",
                req.volume_id, req.shard_id
            )));
        }
        let shard = ec_vol.shard_file(shard_id).ok_or_else(|| {
            Status::not_found(format!(
                "ec volume {} shard {} not mounted",
                req.volume_id, req.shard_id
            ))
        })?;
        (ec_vol.index(), shard, ec_vol.encode_ts_ns)
    };

    // Check if the requested needle is deleted (via .ecx index, matching Go)
    if req.file_key > 0 {
        let entry = disk_io::run(Some(index.disk()), move || {
            index.find(NeedleId(req.file_key))
        });
        let entry = entry.await.unwrap_or_else(Err);
        if let Some((_offset, size)) = entry.map_err(|e| Status::internal(e.to_string()))?
            && size.is_deleted()
        {
            return Ok(vec![Ok(volume_server_pb::VolumeEcShardReadResponse {
                is_deleted: true,
                encode_ts_ns: served_encode_ts_ns,
                ..Default::default()
            })]);
        }
    }

    let read = disk_io::run(Some(shard.disk()), move || {
        let total_size = if req.size > 0 {
            req.size as usize
        } else {
            1024 * 1024
        };

        // Stream in 2MB chunks (matching Go's BufferSizeLimit)
        const BUFFER_SIZE_LIMIT: usize = 2 * 1024 * 1024;
        let mut results = Vec::new();
        let mut bytes_read: usize = 0;
        let mut current_offset = req.offset as u64;

        while bytes_read < total_size {
            let chunk_size = std::cmp::min(BUFFER_SIZE_LIMIT, total_size - bytes_read);
            let mut buf = vec![0u8; chunk_size];
            let n = shard
                .read_at(&mut buf, current_offset)
                .map_err(|e| Status::internal(e.to_string()))?;
            if n == 0 {
                break;
            }
            buf.truncate(n);
            bytes_read += n;
            current_offset += n as u64;
            results.push(Ok(volume_server_pb::VolumeEcShardReadResponse {
                data: buf,
                is_deleted: false,
                encode_ts_ns: served_encode_ts_ns,
            }));
            if n < chunk_size {
                break; // short read means EOF
            }
        }
        Ok(results)
    });
    read.await.map_err(|e| Status::internal(e.to_string()))?
}

fn read_vif_encode_run(path: &str) -> i64 {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|s| serde_json::from_str::<crate::storage::volume::VifVolumeInfo>(&s).ok())
        .and_then(|vi| vi.ec_shard_config)
        .map_or(0, |c| c.encode_ts_ns)
}

/// Refuse to serve the files of a volume whose disks here hold different
/// encode runs: each copied file is looked up on its own, so a copy could pair
/// one run's shards with another run's `.vif`.
fn require_one_local_encode_run(
    store: &crate::storage::store::Store,
    collection: &str,
    vid: VolumeId,
) -> Result<(), Status> {
    let vif = if collection.is_empty() {
        format!("{}.vif", vid.0)
    } else {
        format!("{}_{}.vif", collection, vid.0)
    };
    let mut run = 0i64;
    for loc in &store.locations {
        for dir in [&loc.directory, &loc.idx_directory] {
            let r = read_vif_encode_run(&format!("{}/{}", dir, vif));
            if r == 0 {
                continue;
            }
            if run != 0 && run != r {
                return Err(Status::failed_precondition(format!(
                    "ec volume {} holds encode runs {} and {} on this server",
                    vid.0, run, r
                )));
            }
            run = r;
        }
    }
    Ok(())
}

/// Decode a CopyFile stream of an `.ecj` into its distinct ids without staging
/// it on disk. `found` is false only when the source has no journal, which it
/// signals with neither a modified time nor any bytes; an empty journal still
/// carries its modified time.
pub(crate) async fn receive_ecj_ids(
    stream: &mut tonic::Streaming<volume_server_pb::CopyFileResponse>,
) -> std::io::Result<(std::collections::HashSet<NeedleId>, bool)> {
    let mut decoder = EcjIdDecoder::default();
    let mut found = false;
    while let Some(chunk) = stream
        .message()
        .await
        .map_err(|e| std::io::Error::other(format!("recv .ecj: {}", e)))?
    {
        found |= chunk.modified_ts_ns != 0 || !chunk.file_content.is_empty();
        decoder.push(&chunk.file_content);
    }
    Ok((decoder.into_ids(), found))
}

/// Merge received `.ecj` ids into vid's local journal at `ecj_path` on the
/// disk whose data directory is `data_dir`, off the async runtime (the merge
/// reads, appends and fsyncs). Shared by shard copy and index recovery.
pub(crate) async fn merge_ecj_ids(
    state: &std::sync::Arc<super::volume_server::VolumeServerState>,
    vid: VolumeId,
    data_dir: String,
    ecj_path: String,
    ids: std::collections::HashSet<NeedleId>,
) -> std::io::Result<usize> {
    let state = std::sync::Arc::clone(state);
    tokio::task::spawn_blocking(move || {
        crate::storage::store_ec_journal::merge_ec_journal(
            &state.store,
            vid,
            &data_dir,
            &ecj_path,
            &ids,
        )
    })
    .await
    .map_err(|e| std::io::Error::other(format!("join .ecj merge: {}", e)))?
}

/// One file of a volume copy: what to ask the source for and where it lands.
#[derive(Clone, Copy)]
struct CopyFileSpec<'a> {
    is_ec_volume: bool,
    collection: &'a str,
    volume_id: u32,
    compaction_revision: u32,
    stop_offset: u64,
    dest_path: &'a str,
    ext: &'a str,
    is_append: bool,
    ignore_source_not_found: bool,
    /// Whether this file's bytes are reported back to the caller as progress.
    report_progress: bool,
    /// Bytes of this file statfs already counts (a fallocated .dat); only
    /// writes past it settle the copy's headroom charge.
    settle_skip: i64,
}

/// Progress reporting and throttling shared by every file of one volume copy.
struct CopyProgress<'a> {
    tx: &'a tokio::sync::mpsc::Sender<Result<volume_server_pb::VolumeCopyResponse, Status>>,
    next_report_target: &'a mut i64,
    report_interval: i64,
    throttler: &'a mut WriteThrottler,
    /// Settles the headroom charge for bytes newly visible to statfs.
    settle: &'a mut (dyn FnMut(i64) + Send),
}

/// Mirrors Go's checkVolumeFileExtension: the client-supplied Ext that
/// CopyFile and ReceiveFile join onto the volume directory. A genuine
/// extension is a leading dot plus alphanumerics (".dat", ".idx", ".ecx",
/// ".ec00"..) and never a separator or "..".
fn check_volume_file_extension(ext: &str) -> Result<(), String> {
    let valid = ext.len() >= 2
        && ext.starts_with('.')
        && ext[1..].bytes().all(|b| b.is_ascii_alphanumeric());
    if !valid {
        return Err(format!("invalid file extension {ext:?}"));
    }
    Ok(())
}

/// Mirrors Go's isLiveVolumeFileExt: whether a mounted volume owns
/// <base><ext>, be it a data, index, info or compaction file, a marker read
/// when it loads, or an EC file sharing its base name.
fn is_live_volume_file_ext(ext: &str) -> bool {
    let ext = ext.to_ascii_lowercase();
    matches!(
        ext.as_str(),
        ".dat"
            | ".idx"
            | ".vif"
            | ".sdx"
            | ".ldb"
            | ".rdb"
            | ".cpd"
            | ".cpx"
            | ".cpc"
            | ".cpldb"
            | ".note"
            | ".unavailable"
    ) || ext.starts_with(".ec")
}

/// Mirrors Go's checkVolumeCollection: the client-supplied Collection that
/// CopyFile and ReceiveFile fold into a path component ("<collection>_<vid>").
/// Collection names may hold '.' or '-', so this rejects only separators and
/// bare parent references.
fn check_volume_collection(collection: &str) -> Result<(), String> {
    if collection == "." || collection == ".." || collection.contains(['/', '\\']) {
        return Err(format!("invalid collection {collection:?}"));
    }
    Ok(())
}

/// Copy a file from a remote volume server via CopyFile streaming RPC.
/// Returns the modified_ts_ns received from the source.
async fn copy_file_from_source<T>(
    client: &mut volume_server_pb::volume_server_client::VolumeServerClient<T>,
    spec: &CopyFileSpec<'_>,
    progress: &mut CopyProgress<'_>,
) -> Result<i64, Status>
where
    T: tonic::client::GrpcService<tonic::body::Body>,
    T::Error: Into<tonic::codegen::StdError>,
    T::ResponseBody: http_body::Body<Data = bytes::Bytes> + Send + 'static,
    <T::ResponseBody as http_body::Body>::Error: Into<tonic::codegen::StdError> + Send,
{
    let CopyFileSpec {
        is_ec_volume,
        collection,
        volume_id,
        compaction_revision,
        stop_offset,
        dest_path,
        ext,
        is_append,
        ignore_source_not_found,
        report_progress,
        settle_skip,
    } = *spec;
    let progress_tx = progress.tx;
    let copy_req = volume_server_pb::CopyFileRequest {
        volume_id,
        ext: ext.to_string(),
        compaction_revision,
        stop_offset,
        collection: collection.to_string(),
        is_ec_volume,
        ignore_source_file_not_found: ignore_source_not_found,
    };

    // Cancellation surfaces as Status::cancelled so the spawn's error branch
    // can distinguish it from ordinary failures (logging + future handling).
    // The other errors here stay Status::internal, matching the prior
    // `.map_err(|e| Status::internal(e))` at the call sites.
    let cancelled = || {
        Status::cancelled(format!(
            "volume {} {} copy cancelled by caller",
            volume_id, ext
        ))
    };

    // Race the initial RPC establishment against the caller's response channel:
    // if the source stalls before sending response headers, the per-message
    // select! below is never reached, and without this race the task, the
    // source connection, and any preallocated files would outlive a caller
    // that has already gone.
    let mut stream = tokio::select! {
        res = client.copy_file(copy_req) => {
            res.map_err(|e| {
                Status::internal(format!(
                    "failed to start copying volume {} {} file: {}",
                    volume_id, ext, e
                ))
            })?
            .into_inner()
        }
        _ = progress_tx.closed() => return Err(cancelled()),
    };

    let mut file = if is_append {
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(dest_path)
            .map_err(|e| Status::internal(format!("open file {}: {}", dest_path, e)))?
    } else {
        std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(dest_path)
            .map_err(|e| Status::internal(format!("open file {}: {}", dest_path, e)))?
    };
    // An append open starts at the end: a preallocated .dat keeps its size at 0.
    let write_base = if is_append {
        file.metadata().map(|m| m.len()).unwrap_or(0)
    } else {
        0
    };
    let mut cache = crate::storage::page_cache::WriteCacheDropper::new(
        Some(&file),
        crate::storage::page_cache::OP_COPY,
        write_base,
    );

    let mut progressed_bytes: i64 = 0;
    let mut modified_ts_ns: i64 = 0;
    let mut settled_bytes: i64 = 0;

    // The source stream's message() future is the one await in this loop that
    // can hang indefinitely: a stalled source (slow disk, network partition,
    // GC pause on the source host) never returns a chunk, and without racing
    // it against the caller's response channel the detached task, the source
    // connection, and the partial files (including the .note) all outlive the
    // caller. select! lets a departing caller preempt the source read.
    loop {
        let resp = tokio::select! {
            msg = stream.message() => {
                msg.map_err(|e| Status::internal(format!("receiving {}: {}", dest_path, e)))?
            }
            _ = progress_tx.closed() => return Err(cancelled()),
        };
        let resp = match resp {
            Some(r) => r,
            None => break,
        };
        if resp.modified_ts_ns != 0 {
            modified_ts_ns = resp.modified_ts_ns;
        }
        if !resp.file_content.is_empty() {
            // The caller's response stream is the only thing that makes this
            // copy worth finishing. Checked every chunk rather than only where
            // progress is reported: the first report lands 128MB in, so a
            // smaller volume would otherwise run to completion — and mount —
            // long after its caller stopped listening.
            if progress_tx.is_closed() {
                return Err(cancelled());
            }
            use std::io::Write;
            file.write_all(&resp.file_content)
                .map_err(|e| Status::internal(format!("write file {}: {}", dest_path, e)))?;
            cache.wrote(resp.file_content.len() as u64);
            progressed_bytes += resp.file_content.len() as i64;
            // Writes past settle_skip are new usage statfs can see; the
            // copy's headroom charge settles as they land.
            let landed = (progressed_bytes - settle_skip).max(0);
            (progress.settle)(landed - settled_bytes);
            settled_bytes = landed;
            // A throttled copy sleeps seconds at a time; wake for a departing
            // caller instead of finishing the nap first.
            tokio::select! {
                _ = progress.throttler.maybe_slowdown(resp.file_content.len() as i64) => {}
                _ = progress_tx.closed() => return Err(cancelled()),
            }

            if report_progress && progressed_bytes > *progress.next_report_target {
                // Go aborts the transfer when this send fails
                // (volume_grpc_copy.go: `return false`); so do we.
                if progress_tx
                    .send(Ok(volume_server_pb::VolumeCopyResponse {
                        last_append_at_ns: 0,
                        processed_bytes: progressed_bytes,
                    }))
                    .await
                    .is_err()
                {
                    return Err(cancelled());
                }
                *progress.next_report_target = progressed_bytes + progress.report_interval;
            }
        }
    }

    // If source file didn't exist (no modifiedTsNs received), remove empty file
    // Go only removes when !isAppend
    if modified_ts_ns == 0 && !is_append {
        drop(cache);
        let _ = std::fs::remove_file(dest_path);
        return Ok(modified_ts_ns);
    }
    // The source may be deleted as soon as the copy is reported done.
    file.sync_all()
        .map_err(|e| Status::internal(format!("sync file {}: {}", dest_path, e)))?;
    cache
        .finish()
        .map_err(|e| Status::internal(format!("write file {}: {}", dest_path, e)))?;

    Ok(modified_ts_ns)
}

/// Compare a copied replica's record counts with the source's.
///
/// The file count is exact on both sides (every non-tombstone .idx row is one
/// file, at load and at runtime), so a mismatch rejects the copy. The deleted
/// count is not: a redb needle map rebuilds it at load from the .idx through
/// a bloom filter (`metrics_from_idx`, 0.1% false positives per entry, each
/// one counted as an overwrite), and the source's figure is that estimate from
/// its own last load plus exact runtime updates. A source written since its
/// load and the target's fresh load of the same files therefore disagree by a
/// few for identical data. Go warns instead of rejecting on this drift since
/// #11701 (issue #11678); the .dat/.idx size checks already gate integrity.
fn check_copy_counts(
    vid: VolumeId,
    origin: &volume_server_pb::VolumeStatusResponse,
    target_file_count: u64,
    target_deleted_count: u64,
) -> Result<(), String> {
    if origin.file_count != target_file_count {
        return Err(format!(
            "target file count [{}] is not same as origin file count [{}]",
            target_file_count, origin.file_count
        ));
    }
    if origin.file_deleted_count != target_deleted_count {
        tracing::warn!(
            "copied volume {} deleted count [{}] differs from origin deleted count [{}] (counter drift, copy kept)",
            vid,
            target_deleted_count,
            origin.file_deleted_count
        );
    }
    Ok(())
}

/// A writable source may take writes while its files are copied; then the
/// before/after file counts do not describe one snapshot and a strict count
/// check would report a false mismatch. Deletes do not move the file count —
/// they append tombstone rows the deleted counter records — so drift there
/// leaves the strict check exact, and check_copy_counts warns on it instead.
fn copy_counts_stable(
    before: Option<&volume_server_pb::VolumeStatusResponse>,
    after: &volume_server_pb::VolumeStatusResponse,
) -> bool {
    before.is_some_and(|before| before.file_count == after.file_count)
}

/// Verify that a copied file has the expected size.
fn check_copy_file_size(path: &str, expected: u64) -> Result<(), Status> {
    match std::fs::metadata(path) {
        Ok(meta) => {
            if meta.len() != expected {
                Err(Status::internal(format!(
                    "file {} size [{}] is not same as origin file size [{}]",
                    path,
                    meta.len(),
                    expected
                )))
            } else {
                Ok(())
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound && expected == 0 => Ok(()),
        Err(e) => Err(Status::internal(format!(
            "stat file {} failed: {}",
            path, e
        ))),
    }
}

/// The newest append time among the records the copied .idx names. The last row
/// need not have it: a vacuum writes records in key order.
/// Go returns (0, nil) for versions < Version3 since timestamps only exist in V3.
fn find_last_append_at_ns(idx_path: &str, dat_path: &str, version: u32) -> Option<u64> {
    // Only Version3 has the append timestamp in the needle tail
    if version < VERSION_3.0 as u32 {
        return None;
    }
    use std::io::{Read, Seek, SeekFrom};

    let mut idx_file = std::fs::File::open(idx_path).ok()?;
    let idx_size = idx_file.metadata().ok()?.len();
    if idx_size % (NEEDLE_MAP_ENTRY_SIZE as u64) != 0 {
        return None;
    }

    let mut dat_file = std::fs::File::open(dat_path).ok()?;
    let mut newest = 0;
    crate::storage::idx::walk_index_file(&mut idx_file, 0, |_key, offset, _size| {
        if offset.is_zero() {
            return Ok(());
        }
        let actual_offset = offset.to_actual_offset() as u64;
        dat_file.seek(SeekFrom::Start(actual_offset))?;
        let mut header = [0u8; NEEDLE_HEADER_SIZE];
        dat_file.read_exact(&mut header)?;
        let (_cookie, _id, size) = Needle::parse_header(&header);
        if size.0 < 0 {
            return Err(std::io::ErrorKind::InvalidData.into());
        }

        let tail_offset = actual_offset + (NEEDLE_HEADER_SIZE + NEEDLE_CHECKSUM_SIZE) as u64;
        dat_file.seek(SeekFrom::Start(tail_offset + size.0 as u64))?;
        let mut append_at_ns = [0u8; TIMESTAMP_SIZE];
        dat_file.read_exact(&mut append_at_ns)?;
        newest = newest.max(u64::from_be_bytes(append_at_ns));
        Ok(())
    })
    .ok()?;
    (newest > 0).then_some(newest)
}

/// What one `volume_tail_sender` pass did.
enum TailPass {
    /// The volume is no longer mounted: the stream ends.
    VolumeGone,
    /// The receiver hung up: the stream ends without a status.
    ClientGone,
    /// The pass failed: the stream ends with this internal error.
    Failed(String),
    /// A vacuum is swapping the files. The stream heartbeats and looks again,
    /// without counting the pass as idle.
    Swapping,
    /// The pass ended. With nothing sent, the stream heartbeats.
    Scanned { sent_any: bool },
}

/// One pass of `volume_tail_sender`, on a blocking thread: resolve which
/// records `position` has not covered under one store guard, then stream them
/// with the guard released.
fn tail_pass(
    state: &VolumeServerState,
    vid: VolumeId,
    since_ns: u64,
    position: &mut TailPosition,
    tx: &tokio::sync::mpsc::Sender<Result<volume_server_pb::VolumeTailSenderResponse, Status>>,
) -> TailPass {
    const BUFFER_SIZE_LIMIT: usize = 2 * 1024 * 1024;

    // The index rows, the file handles and the position are captured under ONE
    // store read guard, and the guard is dropped before the rows or any needle
    // are read. The handles pin the inodes the rows belong to: a vacuum commit
    // replaces them by rename, and unmount or destroy unlink them, so the rows
    // stay meaningful after either (see DatScanPlan). Reading needles under
    // the guard stalled the node: needle writes and the heartbeat take
    // store.write(), and the lock prefers writers, so every reader queued
    // behind them until the scan finished.
    let search = {
        let store = state.store.read().unwrap();
        let Some((_, vol)) = store.find_volume(vid) else {
            return TailPass::VolumeGone;
        };
        vol.search_tail(since_ns, position)
    };
    let plan = match search.and_then(|s| s.map_or(Ok(None), TailSearch::into_plan)) {
        Ok(Some(plan)) => plan,
        // Caught up: scanning here would re-read the volume every pass.
        Ok(None) => return TailPass::Scanned { sent_any: false },
        Err(VolumeError::Io(e)) if e.kind() == std::io::ErrorKind::WouldBlock => {
            return TailPass::Swapping;
        }
        Err(e) => {
            tracing::warn!("fail to locate by appendAtNs {}: {}", since_ns, e);
            return TailPass::Failed(format!("fail to locate by appendAtNs {}: {}", since_ns, e));
        }
    };

    let version = plan.version.0 as u32;
    let mut sent_any = false;
    let mut unavailable: Option<String> = None;
    let proceed = || {
        // The plan is detached from the volume, so a failed recovery marking
        // it unavailable mid-scan would otherwise keep streaming.
        {
            let store = state.store.read().unwrap();
            if let Some((_, vol)) = store.find_volume(vid)
                && let Some(e) = vol.unavailable_error()
            {
                unavailable = Some(e.to_string());
                return ControlFlow::Break(());
            }
        }
        // Notice a receiver that hung up between sends too, so a pass over
        // needles it already has does not read on for nobody.
        if tx.is_closed() {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    };
    let scanned = plan.scan(proceed, |needle| {
        sent_any = true;
        // Send body in chunks of BUFFER_SIZE_LIMIT
        // Go sends needle_header on every chunk
        let mut i = 0;
        while i < needle.body.len() {
            let end = std::cmp::min(i + BUFFER_SIZE_LIMIT, needle.body.len());
            let msg = volume_server_pb::VolumeTailSenderResponse {
                needle_header: needle.header.to_vec(),
                needle_body: needle.body[i..end].to_vec(),
                is_last_chunk: end >= needle.body.len(),
                version,
            };
            if tx.blocking_send(Ok(msg)).is_err() {
                return ControlFlow::Break(());
            }
            i = end;
        }
        ControlFlow::Continue(())
    });

    if let Some(reason) = unavailable {
        return TailPass::Failed(format!("volume {} is unavailable: {}", vid, reason));
    }
    if tx.is_closed() {
        return TailPass::ClientGone;
    }
    match scanned {
        Ok(()) => TailPass::Scanned { sent_any },
        // Streaming makes a failed pass partial: some needles may already be
        // on the wire. Ending the stream cleanly would let the receiver
        // (volume.move) treat a truncated tail as complete, so report it, as
        // Go does (`streamFollow: %w`).
        Err(e) => TailPass::Failed(format!("streamFollow: scan volume {}: {}", vid, e)),
    }
}

/// Stream the live needles of one volume in .dat order, one at a time and
/// without holding the store lock while reading or waiting for channel space.
/// Liveness is checked against the needle map per record, and the scan follows
/// appends made while it ran. `Err(None)` means the receiver hung up.
fn read_all_needles_of_volume(
    state: &VolumeServerState,
    vid: VolumeId,
    tx: &tokio::sync::mpsc::Sender<Result<volume_server_pb::ReadAllNeedlesResponse, Status>>,
) -> Result<(), Option<Status>> {
    let not_found = || Some(Status::not_found(format!("not found volume id {}", vid)));
    let internal = |e: crate::storage::volume::VolumeError| Some(Status::internal(e.to_string()));
    let mut plan = {
        let store = state.store.read().unwrap();
        let (_, v) = store.find_volume(vid).ok_or_else(not_found)?;
        v.dat_scan_plan(v.super_block().block_size() as u64)
            .map_err(internal)?
    };
    loop {
        let mut next = None;
        let mut failed = None;
        let proceed = || match tx.is_closed() {
            true => ControlFlow::Break(()),
            false => ControlFlow::Continue(()),
        };
        let scanned = plan.scan_records(proceed, |record| {
            next = Some(record.offset + record.bytes.len() as u64);
            if record.size.0 < 0 {
                return Ok(ControlFlow::Continue(()));
            }
            // A stale copy's parse error must not fail the stream.
            let parsed = record.parse();
            // Wait for channel space before the liveness check, then enqueue
            // under the guard, so no overwrite can land between the two.
            let Ok(permit) = futures::executor::block_on(tx.reserve()) else {
                return Ok(ControlFlow::Break(()));
            };
            let store = state.store.read().unwrap();
            let live = match store.find_volume(vid) {
                Some((_, v)) => v
                    .is_live_in_plan(&plan, record.id, record.offset)
                    .map_err(internal),
                None => Err(not_found()),
            };
            match live {
                Ok(true) => {}
                Ok(false) => return Ok(ControlFlow::Continue(())),
                Err(status) => {
                    failed = status;
                    return Ok(ControlFlow::Break(()));
                }
            }
            let n = parsed?;
            let compressed = n.is_compressed();
            let msg = volume_server_pb::ReadAllNeedlesResponse {
                volume_id: vid.0,
                needle_id: n.id.into(),
                cookie: n.cookie.0,
                needle_blob: n.data,
                needle_blob_compressed: compressed,
                last_modified: n.last_modified,
                crc: n.checksum.legacy_value(),
                name: n.name,
                mime: n.mime,
            };
            permit.send(Ok(msg));
            Ok(ControlFlow::Continue(()))
        });
        if tx.is_closed() {
            return Err(None);
        }
        if failed.is_some() {
            return Err(failed);
        }
        scanned.map_err(internal)?;

        // Records appended while the pass ran lie past its end bound; an
        // overwrite's new copy is among them, so continue until none are left.
        let after = {
            let store = state.store.read().unwrap();
            let (_, v) = store.find_volume(vid).ok_or_else(not_found)?;
            v.dat_scan_plan_after(&plan, next).map_err(internal)?
        };
        match after {
            Some(p) => plan = p,
            None => return Ok(()),
        }
    }
}

/// Get disk usage (total, free) in bytes for the given path.
fn get_disk_usage(path: &str) -> (u64, u64) {
    use sysinfo::Disks;
    let disks = Disks::new_with_refreshed_list();
    let path = std::path::Path::new(path);
    // Find the disk that contains this path (longest mount point prefix match)
    let mut best: Option<&sysinfo::Disk> = None;
    let mut best_len = 0;
    for disk in disks.list() {
        let mount = disk.mount_point();
        if path.starts_with(mount) && mount.as_os_str().len() > best_len {
            best_len = mount.as_os_str().len();
            best = Some(disk);
        }
    }
    match best {
        Some(disk) => (disk.total_space(), disk.available_space()),
        None => (0, 0),
    }
}

/// What `VolumeEcShardsToVolume` needs to decode an EC volume, snapshotted
/// under the store lock so the decode itself runs without it.
struct EcDecodeJob {
    vid: VolumeId,
    version: Version,
    dat_dir: String,
    ecx_dir: String,
    idx_dir: String,
    collection: String,
    vif_dat_file_size: i64,
    large_block_size: usize,
    small_block_size: usize,
    /// Directory of each data shard.
    shard_dirs: Vec<String>,
    needle_map_kind: crate::storage::needle_map::NeedleMapKind,
}

impl EcDecodeJob {
    fn run(self, state: &Arc<VolumeServerState>) -> Result<(), Status> {
        use crate::storage::erasure_coding::{ec_bitrot, ec_decoder};
        let EcDecodeJob {
            vid,
            version,
            dat_dir,
            ecx_dir,
            idx_dir,
            collection,
            vif_dat_file_size,
            large_block_size,
            small_block_size,
            shard_dirs,
            needle_map_kind,
        } = self;

        // Deletions journaled beside the .ecx, or collected by
        // VolumeEcShardsCopy into the idx dir, count as deleted throughout.
        // The first pass runs unlocked — a slow journal must not stall every
        // store writer — then a second pass runs with appends quiesced by the
        // journal locks. The rollback epoch proves whether it needs to be a full
        // rescan: an unchanged epoch means no append was rolled back inside
        // the window, so every id folded in was committed and catch_up only
        // needs to pick up records appended meanwhile.
        let epoch_before = crate::storage::erasure_coding::ec_volume::ECJ_ROLLBACK_EPOCH
            .load(std::sync::atomic::Ordering::Acquire);
        let mut deleted = ec_decoder::EcjDeletions::read(&[&ecx_dir, &idx_dir], &collection, vid)
            .map_err(|e| Status::internal(format!("read ecj: {}", e)))?;
        {
            let store = state.store.read().unwrap();
            let _journals = store.lock_ec_journals(vid);
            if epoch_before
                == crate::storage::erasure_coding::ec_volume::ECJ_ROLLBACK_EPOCH
                    .load(std::sync::atomic::Ordering::Acquire)
            {
                deleted
                    .catch_up()
                    .map_err(|e| Status::internal(format!("read ecj: {}", e)))?;
            } else {
                // A rollback ran inside the window: the unlocked pass may
                // have folded in bytes that were truncated away, or missed a
                // record re-appended to the freed offset — re-read it all.
                deleted
                    .rescan()
                    .map_err(|e| Status::internal(format!("read ecj: {}", e)))?;
            }
        }
        let has_live = ec_decoder::has_live_needles(&ecx_dir, &collection, vid, &deleted.ids)
            .map_err(|e| Status::internal(format!("HasLiveNeedles: {}", e)))?;
        if !has_live {
            return Err(Status::failed_precondition(format!(
                "ec volume {} has no live entries",
                vid
            )));
        }

        let shard_paths: Vec<String> = shard_dirs
            .iter()
            .enumerate()
            .map(|(i, dir)| {
                crate::storage::erasure_coding::ec_shard::EcVolumeShard::new(
                    dir,
                    &collection,
                    vid,
                    i as ShardId,
                )
                .file_name()
            })
            .collect();
        // A rebuild's backfill writes the sidecar without reloading the
        // mounted runtimes, so resolve it again the way a shard mount does.
        // Any runtime left finds it on every disk; with none left (an unmount
        // raced the decode) the protection would read as Off.
        let (bitrot, bitrot_status) = {
            let mut store = state.store.write().unwrap();
            let ec_metadata_dirs = store.ec_metadata_dirs();
            let runtimes = store.find_all_ec_volumes_mut(vid);
            if runtimes.is_empty() {
                return Err(Status::internal(format!(
                    "ec volume {} was unmounted during the decode",
                    vid
                )));
            }
            for ec_vol in runtimes {
                ec_vol
                    .reload_bitrot_sidecar(&ec_metadata_dirs)
                    .map_err(|e| Status::internal(format!("ec volume {}: {}", vid, e)))?;
            }
            crate::storage::erasure_coding::ec_volume::EcVolume::select_bitrot_protection(
                &store.find_all_ec_volumes(vid),
            )
        };
        ec_bitrot::verify_ec_volume_data_shards(bitrot.as_ref(), bitrot_status, &shard_paths)
            .map_err(|e| Status::internal(format!("ec volume {}: {}", vid, e)))?;

        // Calculate .dat file size from .ecx entries (.ec00 lives on
        // its own disk, .ecx on the index disk).
        let dat_file_size = ec_decoder::find_dat_file_size_with_dirs(
            &shard_dirs[0],
            &ecx_dir,
            &collection,
            vid,
            &deleted.ids,
        )
        .map_err(|e| Status::internal(format!("FindDatFileSize: {}", e)))?;

        // The shard block layout was fixed by the .dat size at encode time
        // (recorded in .vif); deletions can shrink the live extent below a
        // large-block row boundary, so the layout must not be derived from
        // dat_file_size. The decoder infers the layout from the shard size
        // when .vif does not record it.
        // Write .dat file using block-interleaved reading from shards.
        ec_decoder::write_dat_file_from_shards(&ec_decoder::DatRebuild {
            dat_dir: &dat_dir,
            collection: &collection,
            volume_id: vid,
            dat_file_size,
            encoded_dat_file_size: vif_dat_file_size,
            data_shards: shard_dirs.len(),
            shard_dirs: Some(&shard_dirs),
            large_block_size,
            small_block_size,
        })
        .map_err(|e| Status::internal(format!("WriteDatFile: {}", e)))?;
        ec_decoder::verify_decoded_dat_file(&dat_dir, &collection, vid, dat_file_size)
            .map_err(|e| Status::internal(format!("VerifyDecodedDatFile: {}", e)))?;

        // Without the checksums of a sidecar nobody has looked at the data
        // shards yet.
        if bitrot_status == ec_bitrot::BitrotStatus::Off {
            let file_name = |dir: &str, ext: &str| {
                crate::storage::volume::volume_file_name(dir, &collection, vid) + ext
            };
            let dat_path = file_name(&dat_dir, ".dat");
            let ecx_path = file_name(&ecx_dir, ".ecx");
            if let Err(e) = super::store_ec::restore_decoded_needles(
                state,
                vid,
                version,
                &dat_path,
                &ecx_path,
                &deleted.ids,
            ) {
                let _ = std::fs::remove_file(&dat_path);
                return Err(Status::internal(format!("ec volume {}: {}", vid, e)));
            }
        }

        // Publishing phase: local .ecj appends for this vid wait on
        // ec_decode_tail_notify until the .idx is written and compaction
        // done, so a delete committed mid-tail can never slip between
        // catch_up and the .cpd/.cpx swap. Unlike a store lock held across
        // all of it, this stalls writers for this volume only — an append
        // that would commit now instead commits right after the tail, on a
        // .ecj that survives like any post-decode journal record (Go holds
        // EcVolume.ecjFileAccessLock over the same span).
        state
            .ec_decode_tail
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(vid);
        let _tail = EcDecodeTailGuard(state, vid);

        // Deletes journaled while the .dat was written. Runtime appends hold
        // their volume's journal lock and path appends the store write lock
        // through their sync-or-truncate, so holding both from catch_up
        // through the .idx publish guarantees every record read is committed
        // — a rolled-back delete cannot leave a tombstone in the index — and
        // no new journal record can be missed by the rebuilt .idx.
        {
            let store = state.store.read().unwrap();
            let _journals = store.lock_ec_journals(vid);
            deleted
                .catch_up()
                .map_err(|e| Status::internal(format!("read ecj: {}", e)))?;

            // Write .idx from the .ecx wherever it lives, beside the .dat
            // where the mount looks first (Go moves it there after the
            // rebuild).
            ec_decoder::write_idx_file_from_ec_index_with_dirs(
                &ecx_dir,
                &dat_dir,
                &collection,
                vid,
                &deleted.ids,
                dat_file_size,
            )
            .map_err(|e| Status::internal(format!("WriteIdxFileFromEcIndex: {}", e)))?;
        }

        // Drop the deleted needles — without the store lock, which must not
        // be held through this rewrite: on a slow or large volume it would
        // stall every store writer (journal appends, mounts) for unrelated
        // volumes. This volume's own appends still wait on the tail set, and
        // VolumeMount is held off by the decode claim, so the .cpd/.cpx swap
        // cannot be raced. A failure is only logged, as in Go: the
        // uncompacted .dat/.idx already make a complete volume.
        if let Err(e) = crate::storage::store::Store::compact_volume_files(
            &dat_dir,
            &idx_dir,
            &collection,
            vid,
            needle_map_kind,
        ) {
            // Benign only when the swap never started or was settled: a
            // surviving .cpc marker means the commit was decided but the
            // renames could not be reconciled, so .dat/.idx may be a
            // mismatched pair — fail the decode and let the caller keep
            // the shards rather than mount a corrupt volume.
            let marker = format!(
                "{}.cpc",
                crate::storage::volume::volume_file_name(&dat_dir, &collection, vid)
            );
            if std::path::Path::new(&marker).exists() {
                return Err(Status::internal(format!(
                    "compact decoded volume {vid}: {e}"
                )));
            }
            tracing::error!(volume_id = vid.0, error = %e, "compact decoded volume");
        }

        // The EC generation is gone; a stale .ecsum must not pass for the
        // protection of a later re-encode.
        let mut sidecar_dirs = vec![&dat_dir];
        if ecx_dir != dat_dir {
            sidecar_dirs.push(&ecx_dir);
        }
        for dir in sidecar_dirs {
            let base = crate::storage::volume::volume_file_name(dir, &collection, vid);
            if let Err(e) = ec_bitrot::remove_bitrot_sidecars(&base) {
                tracing::warn!(volume_id = vid.0, error = %e, "remove bitrot sidecars of {base}");
            }
        }

        Ok(())
    }
}

/// The largest chunk that the filer caches a remote object in. Mirrors Go's
/// maxRemoteCacheChunkSize.
const MAX_REMOTE_CACHE_CHUNK_SIZE: i64 = 256 << 20;

/// The base bound on one `fetch_and_write_needle` replica write, from connect to
/// the response status. Mirrors the Go volume server's fetchAndWriteReplicaTimeout.
const FETCH_AND_WRITE_REPLICA_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// The slowest link a replica write's chunk may cross within its bound. The
/// reqwest timeout includes sending the body, and a remote-cache chunk can be
/// a thousandth of a very large object.
const REPLICA_MIN_BYTES_PER_SEC: u64 = 1 << 20;

fn fetch_and_write_replica_timeout(body_len: usize) -> std::time::Duration {
    FETCH_AND_WRITE_REPLICA_TIMEOUT
        + std::time::Duration::from_millis(
            (body_len as u64).saturating_mul(1000) / REPLICA_MIN_BYTES_PER_SEC,
        )
}

/// Whether a write error says another needle has the file id, in the words
/// of either volume server, as Go's operation.IsFileIdTaken reads it.
fn says_file_id_taken(err: &str) -> bool {
    err.contains("mismatching cookie") || err.contains("cookie mismatch")
}

async fn read_needle(
    vol: Arc<crate::storage::volume::Volume>,
    mut n: Needle,
) -> Result<Needle, crate::storage::volume::VolumeError> {
    disk_io::run(vol.disk(), move || vol.read_needle(&mut n).map(|_| n)).await?
}

/// Counts a needle read over gRPC that failed.
fn failed_read(status: Status) -> Status {
    crate::metrics::FILE_READ_FAILURES.inc();
    status
}

/// Counts a needle write over gRPC that failed.
fn failed_write(status: Status) -> Status {
    crate::metrics::FILE_WRITE_FAILURES.inc();
    status
}

async fn fetch_and_write_replica(
    client: &reqwest::Client,
    url: &str,
    auth: &str,
    data: Vec<u8>,
    needle_id: u64,
    size: i64,
) -> Result<(), String> {
    let timeout = fetch_and_write_replica_timeout(data.len());
    let form = reqwest::multipart::Form::new().part("file", reqwest::multipart::Part::bytes(data));
    let mut req = client.post(url).multipart(form).timeout(timeout);
    if !auth.is_empty() {
        req = req.bearer_auth(auth);
    }
    let resp = req
        .send()
        .await
        .map_err(|e| format!("remote write needle {} size {}: {}", needle_id, size, e))?;
    if resp.status().is_success() {
        Ok(())
    } else {
        Err(format!(
            "remote write needle {} size {}: {}",
            needle_id,
            size,
            crate::server::handlers::peer_refusal(url, resp).await
        ))
    }
}

/// Bytes compacted between two `VacuumVolumeCompact` progress reports.
const COMPACT_REPORT_INTERVAL: i64 = 128 * 1024 * 1024;

/// Bounds how long one compaction waits for memory to fall; Go's
/// compactionMemoryPressurePause. Compaction rewrites whole volumes through
/// the page cache, so on a disk that cannot keep up it adds to the pages
/// waiting for that disk; pausing it lets them drain. Past the bound it goes
/// on: vacuum must not be starved for good by a server that stays busy.
const COMPACTION_MEMORY_PRESSURE_PAUSE: std::time::Duration = std::time::Duration::from_secs(300);

/// How often a paused compaction looks again; Go's compactionMemoryPressurePoll.
const COMPACTION_MEMORY_PRESSURE_POLL: std::time::Duration = std::time::Duration::from_secs(1);

/// One compaction's allowance for waiting out memory pressure:
/// `pause` in all, however many of its needles find the container near its
/// limit. The check runs for every needle, so a bound per call would let a
/// server that stays busy pause the compaction once per needle. Only time
/// spent waiting is charged: a compaction that copies for a while between
/// two pauses keeps what is left.
///
/// When the caller set a deadline, each pause is also at most half the time
/// then left to it: the master and the vacuum worker give a small volume's
/// compaction only a few minutes, and a compaction that waited out its RPC
/// deadline would be cleaned up instead of committed. A pause that reaches its
/// bound ends the pausing for this compaction: under pressure that does not
/// lift, the copy then gets all the time that is left, rather than half of it
/// again at every needle. Go's compactionPause.
struct CompactionPause {
    poll: std::time::Duration,
    /// The caller's deadline, from its `grpc-timeout`.
    caller_deadline: Option<std::time::Instant>,
    /// What is left of the allowance.
    remaining: std::cell::Cell<std::time::Duration>,
}

impl CompactionPause {
    fn new(
        pause: std::time::Duration,
        poll: std::time::Duration,
        caller_deadline: Option<std::time::Instant>,
    ) -> Self {
        Self {
            poll,
            caller_deadline,
            remaining: std::cell::Cell::new(pause),
        }
    }

    /// How long a pause that starts at `now` may last.
    fn bound(&self, now: std::time::Instant) -> std::time::Duration {
        let remaining = self.remaining.get();
        match self.caller_deadline {
            Some(deadline) => remaining.min(deadline.saturating_duration_since(now) / 2),
            None => remaining,
        }
    }

    /// Blocks the compaction thread while the container is near its memory
    /// limit, until the allowance is spent. It returns false only when
    /// `cancelled` reports that the caller went away first. Go's
    /// waitOutMemoryPressure.
    fn wait_out(
        &self,
        pressure: &crate::memory_pressure::MemoryPressure,
        cancelled: impl Fn() -> bool,
    ) -> bool {
        if !pressure.refusing() {
            return true;
        }
        let start = std::time::Instant::now();
        let wait = self.bound(start);
        if wait.is_zero() {
            return true;
        }
        crate::memory_pressure::MemoryPressure::refused(crate::memory_pressure::KIND_COMPACT);
        tracing::info!("compaction paused: container memory is near its limit");
        let deadline = start + wait;
        let resumed = loop {
            if !pressure.refusing() {
                break true;
            }
            if cancelled() {
                break false;
            }
            let now = std::time::Instant::now();
            if now >= deadline {
                tracing::info!("compaction resumes after {:?} under memory pressure", wait);
                self.remaining.set(std::time::Duration::ZERO);
                return true;
            }
            std::thread::sleep(self.poll.min(deadline - now));
        };
        self.remaining
            .set(self.remaining.get().saturating_sub(start.elapsed()));
        resumed
    }
}

/// The blocking body of `vacuum_volume_compact`. The store lock is held only
/// to start the job; the copy and its progress sends run without it.
fn run_vacuum_compact(
    state: &VolumeServerState,
    vid: VolumeId,
    preallocate: u64,
    report_interval: i64,
    caller_deadline: Option<std::time::Instant>,
    tx: &tokio::sync::mpsc::Sender<Result<volume_server_pb::VacuumVolumeCompactResponse, Status>>,
) {
    let compact_start = std::time::Instant::now();
    let next_report = std::sync::atomic::AtomicI64::new(report_interval);
    let pause = CompactionPause::new(
        COMPACTION_MEMORY_PRESSURE_PAUSE,
        COMPACTION_MEMORY_PRESSURE_POLL,
        caller_deadline,
    );
    let progress = |processed: i64| {
        // A copy nobody waits for would keep refusing unmount/delete/cleanup.
        if tx.is_closed() {
            return false;
        }
        if !pause.wait_out(&state.memory_pressure, || tx.is_closed()) {
            return false;
        }
        let target = next_report.load(std::sync::atomic::Ordering::Relaxed);
        if processed > target {
            let resp = volume_server_pb::VacuumVolumeCompactResponse {
                processed_bytes: processed,
                load_avg_1m: 0.0,
            };
            // If send fails (client disconnected), stop compaction
            if tx.blocking_send(Ok(resp)).is_err() {
                return false;
            }
            next_report.store(
                processed + report_interval,
                std::sync::atomic::Ordering::Relaxed,
            );
        }
        true
    };

    let job = state
        .store
        .write()
        .unwrap()
        .begin_compact_volume(vid, preallocate);
    let result = match job {
        Ok(Some(job)) => job.run(progress),
        Ok(None) => Err(crate::storage::volume::compacting_error(vid)),
        Err(e) => Err(e),
    };

    let success = result.is_ok();
    crate::metrics::VACUUMING_HISTOGRAM
        .with_label_values(&["compact"])
        .observe(compact_start.elapsed().as_secs_f64());
    crate::metrics::VACUUMING_COMPACT_COUNTER
        .with_label_values(&[if success { "true" } else { "false" }])
        .inc();

    if let Err(e) = result {
        let _ = tx.blocking_send(Err(crate::server::status_with_context(
            &format!("compact volume {vid}"),
            e,
        )));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::MinFreeSpace;
    use crate::remote_storage::s3_tier::{
        S3TierBackend, S3TierConfig, TierError, global_s3_tier_registry,
    };
    use crate::security::{Guard, SigningKey};
    use crate::server::grpc_client::GRPC_MAX_MESSAGE_SIZE;
    use crate::storage::needle_map::NeedleMapKind;
    use crate::storage::store::Store;
    use std::sync::RwLock;
    use tempfile::TempDir;
    use tokio_stream::StreamExt;

    #[test]
    fn test_ec_shard_copy_failure_reason() {
        use crate::metrics as m;
        let cases = [
            (
                Status::internal(format!(
                    "VolumeEcShardsCopy volume 7 copy .ec01: {}",
                    Status::not_found("No such file or directory (os error 2)")
                )),
                m::EC_SHARD_COPY_SOURCE_NOT_FOUND,
            ),
            (
                Status::internal(
                    "failed to copy /d/7.ec01 file: rpc error: code = NotFound desc = gone",
                ),
                m::EC_SHARD_COPY_SOURCE_NOT_FOUND,
            ),
            (
                Status::internal(format!(
                    "VolumeEcShardsCopy volume 7 copy .ec01: {}",
                    Status::deadline_exceeded("stream")
                )),
                m::EC_SHARD_COPY_TIMEOUT,
            ),
            (
                Status::internal(
                    "VolumeEcShardsCopy volume 7: failed to copy /d/7.ec01 file: CopyFile not found ec volume id 7",
                ),
                m::EC_SHARD_COPY_SOURCE_NOT_FOUND,
            ),
            (
                Status::not_found("volume 7"),
                m::EC_SHARD_COPY_SOURCE_NOT_FOUND,
            ),
            (
                Status::failed_precondition("VolumeEcShardsCopy volume 7: source .ecx is 0 bytes"),
                m::EC_SHARD_COPY_EMPTY_INDEX,
            ),
            (Status::internal("no space left"), m::EC_SHARD_COPY_NO_SPACE),
            (
                Status::internal("write 7.ec01.copying: No space left on device (os error 28)"),
                m::EC_SHARD_COPY_NO_SPACE,
            ),
            (
                Status::deadline_exceeded("stream"),
                m::EC_SHARD_COPY_TIMEOUT,
            ),
            (
                Status::internal("copy 7.ec01: deadline has elapsed"),
                m::EC_SHARD_COPY_TIMEOUT,
            ),
            (
                Status::unknown("context deadline exceeded"),
                m::EC_SHARD_COPY_TIMEOUT,
            ),
            (
                Status::internal("write 7.ec01.copying: Input/output error (os error 5)"),
                m::EC_SHARD_COPY_IO_ERROR,
            ),
            (
                Status::failed_precondition("copied shards are encode run 1 but /d mounts run 2"),
                m::EC_SHARD_COPY_OTHER,
            ),
        ];
        for (status, want) in cases {
            assert_eq!(ec_shard_copy_failure_reason(&status), want, "{status:?}");
        }
    }

    fn loc(dir: &str, idx_dir: &str, shard_count: usize, has_ecx: bool) -> LocInfo {
        LocInfo {
            dir: dir.to_string(),
            idx_dir: idx_dir.to_string(),
            shard_count,
            has_ecx,
        }
    }

    // The rebuild reads its shards from one directory but resolves the volume's
    // layout -- ratio and uniform block size -- from the .vif or the
    // generation-0 .ecsum, which on a multi-disk server may sit anywhere. Every
    // directory that could hold one has to be in the search list, or the
    // resolution silently falls back to 10+4 with the legacy striping and
    // reconstructs through the wrong matrix.
    // The rebuild's own data and index directories are handed to the resolvers
    // as their own arguments, so they are deliberately absent from this list --
    // unlike Go, whose resolver takes a single directory list and therefore
    // carries the rebuild's index directory inside it.
    #[test]
    fn select_rebuild_location_excludes_the_rebuilds_own_dirs() {
        for infos in [
            vec![loc("/data1", "/idx1", 3, true)],
            vec![loc("/data1", "/data1", 3, true)],
        ] {
            let (idx, others) = select_rebuild_location(&infos).expect("a location with .ecx");
            assert_eq!(idx, 0);
            assert!(others.is_empty(), "got {:?}", others);
        }
    }

    // The case two reviewers flagged: a sibling holding only shards while its
    // index directory holds this volume's .vif.
    #[test]
    fn select_rebuild_location_searches_a_siblings_index_dir_not_just_its_data_dir() {
        let infos = vec![
            loc("/data1", "/data1", 5, true),
            loc("/data2", "/idx2", 2, false),
        ];
        let (idx, others) = select_rebuild_location(&infos).expect("a location with .ecx");
        assert_eq!(idx, 0);
        assert_eq!(others, vec!["/data2".to_string(), "/idx2".to_string()]);
    }

    // Several disks pointed at one index directory is a normal -dir.idx
    // deployment; the shared directory is worth searching but only once.
    #[test]
    fn select_rebuild_location_lists_a_shared_index_dir_once() {
        let infos = vec![
            loc("/data1", "/data1", 5, true),
            loc("/data2", "/shared-idx", 2, false),
            loc("/data3", "/shared-idx", 1, false),
        ];
        let (_, others) = select_rebuild_location(&infos).expect("a location with .ecx");
        assert_eq!(
            others,
            vec![
                "/data2".to_string(),
                "/data3".to_string(),
                "/shared-idx".to_string()
            ]
        );
    }

    // When the shared index directory is the rebuild's own it drops out, since
    // the caller passes it separately.
    #[test]
    fn select_rebuild_location_omits_a_shared_index_dir_it_rebuilds_into() {
        let infos = vec![
            loc("/data1", "/shared-idx", 5, true),
            loc("/data2", "/shared-idx", 2, false),
        ];
        let (_, others) = select_rebuild_location(&infos).expect("a location with .ecx");
        assert_eq!(others, vec!["/data2".to_string()]);
    }

    // The winner moves as a fuller location turns up; the one it displaces
    // still has to be searched, index directory included.
    #[test]
    fn select_rebuild_location_keeps_the_displaced_winners_dirs() {
        let infos = vec![
            loc("/data1", "/idx1", 2, true),
            loc("/data2", "/idx2", 9, true),
        ];
        let (idx, others) = select_rebuild_location(&infos).expect("a location with .ecx");
        assert_eq!(idx, 1, "the fuller location wins");
        assert_eq!(others, vec!["/data1".to_string(), "/idx1".to_string()]);
    }

    #[test]
    fn select_rebuild_location_drops_empty_dirs() {
        let infos = vec![loc("/data1", "", 3, true), loc("/data2", "", 1, false)];
        let (_, others) = select_rebuild_location(&infos).expect("a location with .ecx");
        assert_eq!(others, vec!["/data2".to_string()]);
    }

    // Nothing carries an .ecx: there is no index to rebuild the shards against,
    // so the caller answers with an empty rebuild rather than guessing.
    #[test]
    fn select_rebuild_location_is_none_without_an_ecx() {
        let infos = vec![loc("/data1", "/idx1", 3, false)];
        assert!(select_rebuild_location(&infos).is_none());
    }

    #[test]
    fn test_parse_grpc_address_with_explicit_grpc_port() {
        // Format: "ip:port.grpcPort" — used by SeaweedFS for source_data_node
        let result = parse_grpc_address("192.168.1.66:8080.18080").unwrap();
        assert_eq!(result, "192.168.1.66:18080");
    }

    #[test]
    fn test_parse_grpc_address_with_implicit_grpc_port() {
        // Format: "ip:port" — grpc port = port + 10000
        let result = parse_grpc_address("192.168.1.66:8080").unwrap();
        assert_eq!(result, "192.168.1.66:18080");
    }

    #[test]
    fn test_parse_grpc_address_localhost() {
        let result = parse_grpc_address("localhost:9333").unwrap();
        assert_eq!(result, "localhost:19333");
    }

    #[test]
    fn test_parse_grpc_address_with_ipv4_dots() {
        // Regression: naive split on '.' breaks on IP addresses
        let result = parse_grpc_address("10.0.0.1:8080.18080").unwrap();
        assert_eq!(result, "10.0.0.1:18080");

        let result = parse_grpc_address("10.0.0.1:8080").unwrap();
        assert_eq!(result, "10.0.0.1:18080");
    }

    #[test]
    fn test_parse_grpc_address_invalid() {
        assert!(parse_grpc_address("no-colon").is_err());
    }

    #[test]
    fn test_remote_dat_file_ignores_a_leftover_local_dat_file() {
        let (service, temp_dir) = make_local_service_with_volume("", None);
        let dat_path = temp_dir.path().join("1.dat");
        register_tier_backend("s3.remote_only", "http://127.0.0.1:1".to_string());
        let store = service.state.store.read().unwrap();
        let (_, vol) = store.find_volume(VolumeId(1)).unwrap();

        vol.update_remote_files(|files| {
            files.push(volume_server_pb::RemoteFile {
                backend_type: "s3".to_string(),
                backend_id: "remote_only".to_string(),
                key: "1.dat".to_string(),
                file_size: 8,
                ..Default::default()
            })
        })
        .unwrap();
        assert!(vol.remote_dat_file().is_none());

        vol.load_remote_dat_file().unwrap();
        assert!(dat_path.exists());
        assert!(vol.remote_dat_file().is_some());
        global_s3_tier_registry()
            .write()
            .unwrap()
            .remove("s3.remote_only");
    }

    fn spawn_fake_s3_server(
        body: Vec<u8>,
    ) -> (
        String,
        tokio::sync::oneshot::Sender<()>,
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
    ) {
        use axum::Router;
        use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
        use axum::routing::any;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let body = Arc::new(body);
        let delete_count = Arc::new(AtomicUsize::new(0));
        let delete_count_handler = delete_count.clone();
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
                let app = Router::new().fallback(any(move |method: Method, headers: HeaderMap| {
                    let body = body.clone();
                    let delete_count = delete_count_handler.clone();
                    async move {
                        if method == Method::DELETE {
                            delete_count.fetch_add(1, Ordering::SeqCst);
                        }
                        let bytes = body.as_ref();
                        if let Some(range) = headers
                            .get(header::RANGE)
                            .and_then(|value| value.to_str().ok())
                            && let Some(range_value) = range.strip_prefix("bytes=")
                        {
                            let mut parts = range_value.splitn(2, '-');
                            let start = parts
                                .next()
                                .and_then(|value| value.parse::<usize>().ok())
                                .unwrap_or(0);
                            let end = parts
                                .next()
                                .and_then(|value| value.parse::<usize>().ok())
                                .unwrap_or_else(|| bytes.len().saturating_sub(1));
                            let start = start.min(bytes.len());
                            let end = end.min(bytes.len().saturating_sub(1));
                            let payload = if start > end || start >= bytes.len() {
                                Vec::new()
                            } else {
                                bytes[start..=end].to_vec()
                            };
                            let mut response_headers = HeaderMap::new();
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
                            response_headers.insert(
                                header::CONTENT_LENGTH,
                                HeaderValue::from_str(&payload.len().to_string()).unwrap(),
                            );
                            return (StatusCode::PARTIAL_CONTENT, response_headers, payload);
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
        (format!("http://{}", addr), shutdown_tx, delete_count)
    }

    fn make_remote_only_service(
        backend_id: &str,
    ) -> (
        VolumeGrpcService,
        TempDir,
        tokio::sync::oneshot::Sender<()>,
        Vec<u8>,
        u64,
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
    ) {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();

        let (dat_bytes, super_block_size) = {
            let volume = crate::storage::volume::Volume::new(
                dir,
                dir,
                VolumeId(1),
                NeedleMapKind::InMemory,
                &crate::storage::volume::VolumeSpec::default(),
            )
            .unwrap();
            let mut needle = Needle {
                id: NeedleId(7),
                cookie: Cookie(0x7788),
                data: b"remote-incremental-copy".to_vec(),
                data_size: "remote-incremental-copy".len() as u32,
                ..Needle::default()
            };
            volume.write_needle(&mut needle, true, false).unwrap();
            volume.sync_to_disk().unwrap();
            (
                std::fs::read(volume.file_name(".dat")).unwrap(),
                volume.super_block().block_size() as u64,
            )
        };

        let dat_path = format!("{}/1.dat", dir);
        std::fs::remove_file(&dat_path).unwrap();

        let (endpoint, shutdown_tx, delete_count) = spawn_fake_s3_server(dat_bytes.clone());
        // Use a test-specific backend_id to avoid racing with other tests
        // that share the global registry.  Never call clear() — only
        // register/remove our own entries.
        let tier_config = S3TierConfig {
            access_key: "access".to_string(),
            secret_key: "secret".to_string(),
            region: "us-east-1".to_string(),
            bucket: "bucket-a".to_string(),
            endpoint,
            storage_class: "STANDARD".to_string(),
            force_path_style: true,
        };
        {
            let mut registry = global_s3_tier_registry().write().unwrap();
            registry.register(
                format!("s3.{}", backend_id),
                S3TierBackend::new(&tier_config),
            );
        }

        let vif = crate::storage::volume::VifVolumeInfo {
            files: vec![crate::storage::volume::VifRemoteFile {
                backend_type: "s3".to_string(),
                backend_id: backend_id.to_string(),
                key: "remote-key".to_string(),
                offset: 0,
                file_size: dat_bytes.len() as u64,
                modified_time: 123,
                extension: ".dat".to_string(),
            }],
            version: Version::current().0 as u32,
            bytes_offset: crate::storage::types::OFFSET_SIZE as u32,
            dat_file_size: dat_bytes.len() as i64,
            ..Default::default()
        };
        std::fs::write(
            format!("{}/1.vif", dir),
            serde_json::to_string_pretty(&vif).unwrap(),
        )
        .unwrap();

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

        let state = Arc::new(VolumeServerState {
            store: RwLock::new(store),
            guard: RwLock::new(Guard::new(
                &[],
                SigningKey(vec![]),
                0,
                SigningKey(vec![]),
                0,
            )),
            is_stopping: RwLock::new(false),
            maintenance: std::sync::atomic::AtomicBool::new(false),
            state_version: std::sync::atomic::AtomicU32::new(0),
            concurrent_upload_limit: 0,
            concurrent_download_limit: 0,
            inflight_upload_data_timeout: std::time::Duration::from_secs(60),
            inflight_download_data_timeout: std::time::Duration::from_secs(60),
            inflight_upload_bytes: std::sync::atomic::AtomicI64::new(0),
            inflight_download_bytes: std::sync::atomic::AtomicI64::new(0),
            upload_notify: tokio::sync::Notify::new(),
            upload_intakes: Default::default(),
            upload_pace: crate::server::upload_pace::UploadPace::default(),
            download_notify: tokio::sync::Notify::new(),
            data_center: String::new(),
            rack: String::new(),
            file_size_limit_bytes: 0,
            maintenance_byte_per_second: 0,
            vacuum_commit_slots: None,
            vacuum_commits_waiting: std::sync::atomic::AtomicU32::new(0),
            is_heartbeating: std::sync::atomic::AtomicBool::new(true),
            has_master: false,
            pre_stop_seconds: 0,
            volume_state_notify: tokio::sync::Notify::new(),
            write_queue: std::sync::OnceLock::new(),
            read_mode: crate::config::ReadMode::Local,
            allow_untrusted_remote_endpoints: false,
            master_url: String::new(),
            master_urls: Vec::new(),
            seed_master_set: std::collections::HashSet::new(),
            current_master_url: tokio::sync::RwLock::new(String::new()),
            self_url: String::new(),
            http_client: reqwest::Client::new(),
            guarded_peer_http_client: reqwest::Client::new(),
            outgoing_http_scheme: "http".to_string(),
            outgoing_grpc_tls: None,
            metrics_runtime: std::sync::RwLock::new(
                crate::server::volume_server::RuntimeMetricsConfig::default(),
            ),
            metrics_notify: tokio::sync::Notify::new(),
            fix_jpg_orientation: false,
            has_slow_read: false,
            read_buffer_size_bytes: 1024 * 1024,
            security_file: String::new(),
            cli_white_list: vec![],
            state_file_path: String::new(),
            ec_lifecycle_locks: std::sync::Mutex::new(std::collections::HashMap::new()),
            ec_decodes_in_flight: std::sync::Mutex::new(std::collections::HashSet::new()),
            tier_moves_in_flight: std::sync::Mutex::new(std::collections::HashSet::new()),
            volume_copies_in_flight: std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashSet::new())),
            ec_decode_tail: std::sync::Mutex::new(std::collections::HashSet::new()),
            ec_decode_tail_notify: tokio::sync::Notify::new(),
            memory_pressure: Default::default(),
        });

        (
            VolumeGrpcService { state },
            tmp,
            shutdown_tx,
            dat_bytes,
            super_block_size,
            delete_count,
        )
    }

    fn make_local_service_with_volume(
        collection: &str,
        ttl: Option<crate::storage::needle::ttl::TTL>,
    ) -> (VolumeGrpcService, TempDir) {
        make_local_service_with_volume_and_trust(collection, ttl, true, NeedleMapKind::InMemory)
    }

    #[tokio::test]
    async fn fetch_and_write_needle_rejects_size_mismatch() {
        use crate::pb::remote_pb::{RemoteConf, RemoteStorageLocation};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let http = tokio::spawn(async move {
            axum::serve(
                listener,
                axum::Router::new().fallback(|| async { "remote payload" }),
            )
            .await
            .unwrap();
        });
        let (service, _tmp) = make_local_service_with_volume("", None);
        for (needle_id, size, ok) in [(777u64, 14i64, true), (778, 20, false), (779, 4, false)] {
            let result = service
                .fetch_and_write_needle(Request::new(
                    volume_server_pb::FetchAndWriteNeedleRequest {
                        volume_id: 1,
                        needle_id,
                        cookie: 0xaa,
                        size,
                        remote_conf: Some(RemoteConf {
                            r#type: "s3".into(),
                            name: format!("size-{}", needle_id),
                            s3_endpoint: endpoint.clone(),
                            s3_force_path_style: true,
                            s3_access_key: "fixture".into(),
                            s3_secret_key: "fixture".into(),
                            ..Default::default()
                        }),
                        remote_location: Some(RemoteStorageLocation {
                            bucket: "bucket".into(),
                            path: "object".into(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                ))
                .await;
            let store = service.state.store.read().unwrap();
            let volume = store.find_volume(VolumeId(1)).unwrap().1;
            let mut stored = Needle {
                id: NeedleId(needle_id),
                cookie: Cookie(0xaa),
                ..Default::default()
            };
            let read = volume.read_needle(&mut stored);
            if ok {
                result.unwrap();
                read.unwrap();
                assert_eq!(stored.data, b"remote payload");
            } else {
                let err = result.unwrap_err();
                assert!(err.message().contains("bytes, want"), "{}", err.message());
                assert!(read.is_err(), "size {size} left a local write");
            }
        }
        http.abort();
    }

    /// A chunk over the limit is refused before the remote is asked for it, and
    /// a store that answers with more than the range is not read to the end.
    #[tokio::test]
    async fn fetch_and_write_needle_bounds_what_it_reads() {
        use crate::pb::remote_pb::{RemoteConf, RemoteStorageLocation};
        use std::sync::atomic::{AtomicUsize, Ordering};
        const PART: usize = 64 * 1024;
        const PARTS: usize = 4096;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(AtomicUsize::new(0));
        let sent = Arc::new(AtomicUsize::new(0));
        let (asked, parts_sent) = (requests.clone(), sent.clone());
        let http = tokio::spawn(async move {
            let app = axum::Router::new().fallback(move || {
                asked.fetch_add(1, Ordering::SeqCst);
                let parts_sent = parts_sent.clone();
                async move {
                    axum::body::Body::from_stream(futures::stream::iter((0..PARTS).map(
                        move |_| {
                            parts_sent.fetch_add(1, Ordering::SeqCst);
                            Ok::<_, std::io::Error>(bytes::Bytes::from_static(&[0u8; PART]))
                        },
                    )))
                }
            });
            axum::serve(listener, app).await.unwrap();
        });
        let (service, _tmp) = make_local_service_with_volume("", None);
        let fetch = async |size: i64| {
            service
                .fetch_and_write_needle(Request::new(
                    volume_server_pb::FetchAndWriteNeedleRequest {
                        volume_id: 1,
                        needle_id: 777,
                        cookie: 0xaa,
                        size,
                        remote_conf: Some(RemoteConf {
                            r#type: "s3".into(),
                            name: "bounded".into(),
                            s3_endpoint: endpoint.clone(),
                            s3_force_path_style: true,
                            s3_access_key: "fixture".into(),
                            s3_secret_key: "fixture".into(),
                            ..Default::default()
                        }),
                        remote_location: Some(RemoteStorageLocation {
                            bucket: "bucket".into(),
                            path: "object".into(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                ))
                .await
                .unwrap_err()
        };

        let err = fetch(MAX_REMOTE_CACHE_CHUNK_SIZE + 1).await;
        assert_eq!(err.code(), tonic::Code::InvalidArgument, "{err}");
        assert_eq!(requests.load(Ordering::SeqCst), 0, "the remote was asked");

        let err = fetch(10).await;
        assert!(err.message().contains("bytes, want 10"), "{err}");
        let sent = sent.load(Ordering::SeqCst);
        assert!(sent < PARTS, "all {sent} parts were read");
        http.abort();
    }

    /// A replica that says another needle has the file id is reported over a
    /// local failure, so the filer leaves that needle alone.
    #[tokio::test]
    async fn fetch_and_write_needle_reports_a_taken_file_id_over_the_local_error() {
        use crate::pb::remote_pb::{RemoteConf, RemoteStorageLocation};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let remote = tokio::spawn(async move {
            axum::serve(
                listener,
                axum::Router::new().fallback(|| async { "remote payload" }),
            )
            .await
            .unwrap();
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let replica_url = format!("http://{}", listener.local_addr().unwrap());
        let replica = tokio::spawn(async move {
            axum::serve(
                listener,
                axum::Router::new().fallback(|| async {
                    (
                        axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                        r#"{"error":"cookie mismatch: 0x2b"}"#,
                    )
                }),
            )
            .await
            .unwrap();
        });
        let (service, _tmp) = make_local_service_with_volume("", None);
        {
            let store = service.state.store.read().unwrap();
            store
                .find_volume(VolumeId(1))
                .unwrap()
                .1
                .set_read_only()
                .unwrap();
        }
        let err = service
            .fetch_and_write_needle(Request::new(volume_server_pb::FetchAndWriteNeedleRequest {
                volume_id: 1,
                needle_id: 777,
                cookie: 0xaa,
                size: 14,
                replicas: vec![volume_server_pb::fetch_and_write_needle_request::Replica {
                    url: replica_url,
                    ..Default::default()
                }],
                remote_conf: Some(RemoteConf {
                    r#type: "s3".into(),
                    name: "taken".into(),
                    s3_endpoint: endpoint,
                    s3_force_path_style: true,
                    s3_access_key: "fixture".into(),
                    s3_secret_key: "fixture".into(),
                    ..Default::default()
                }),
                remote_location: Some(RemoteStorageLocation {
                    bucket: "bucket".into(),
                    path: "object".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert!(
            err.message().ends_with("cookie mismatch: 0x2b"),
            "{}",
            err.message()
        );
        remote.abort();
        replica.abort();
    }

    /// The filer sends the write token of the file id along, for the replicas:
    /// with jwt.signing set they refuse a write without it, and one to an id
    /// that is not written as in the token, "0309..." for needle 777.
    #[tokio::test]
    async fn fetch_and_write_needle_sends_the_write_token_to_the_replicas() {
        use crate::pb::remote_pb::{RemoteConf, RemoteStorageLocation};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let remote = tokio::spawn(async move {
            axum::serve(
                listener,
                axum::Router::new().fallback(|| async { "remote payload" }),
            )
            .await
            .unwrap();
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let replica_url = format!("http://{}", listener.local_addr().unwrap());
        let replica = tokio::spawn(async move {
            axum::serve(
                listener,
                axum::Router::new().fallback(
                    |uri: axum::http::Uri, headers: axum::http::HeaderMap| async move {
                        match headers.get(axum::http::header::AUTHORIZATION) {
                            Some(auth)
                                if auth == "Bearer write-token"
                                    && uri.path() == "/1,0309000000aa" =>
                            {
                                axum::http::StatusCode::CREATED
                            }
                            _ => axum::http::StatusCode::UNAUTHORIZED,
                        }
                    },
                ),
            )
            .await
            .unwrap();
        });
        let (service, _tmp) = make_local_service_with_volume("", None);
        for (auth, ok) in [("write-token", true), ("", false)] {
            let result = service
                .fetch_and_write_needle(Request::new(
                    volume_server_pb::FetchAndWriteNeedleRequest {
                        volume_id: 1,
                        needle_id: 777,
                        cookie: 0xaa,
                        size: 14,
                        auth: auth.into(),
                        replicas: vec![volume_server_pb::fetch_and_write_needle_request::Replica {
                            url: replica_url.clone(),
                            ..Default::default()
                        }],
                        remote_conf: Some(RemoteConf {
                            r#type: "s3".into(),
                            name: "token".into(),
                            s3_endpoint: endpoint.clone(),
                            s3_force_path_style: true,
                            s3_access_key: "fixture".into(),
                            s3_secret_key: "fixture".into(),
                            ..Default::default()
                        }),
                        remote_location: Some(RemoteStorageLocation {
                            bucket: "bucket".into(),
                            path: "object".into(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                ))
                .await;
            assert_eq!(result.is_ok(), ok, "token {auth:?}: {result:?}");
        }
        remote.abort();
        replica.abort();
    }

    fn make_local_service_with_volume_and_trust(
        collection: &str,
        ttl: Option<crate::storage::needle::ttl::TTL>,
        allow_untrusted: bool,
        needle_map_kind: NeedleMapKind,
    ) -> (VolumeGrpcService, TempDir) {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();

        let mut store = Store::new(needle_map_kind);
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
        store
            .add_volume(
                VolumeId(1),
                DiskType::HardDrive,
                &VolumeSpec {
                    collection,
                    ttl,
                    ..Default::default()
                },
            )
            .unwrap();
        {
            let (_, volume) = store.find_volume(VolumeId(1)).unwrap();
            let mut needle = Needle {
                id: NeedleId(11),
                cookie: Cookie(0x3344),
                data: b"ec-generate".to_vec(),
                data_size: b"ec-generate".len() as u32,
                ..Needle::default()
            };
            volume.write_needle(&mut needle, true, false).unwrap();
            volume.sync_to_disk().unwrap();
        }

        let state = Arc::new(VolumeServerState {
            store: RwLock::new(store),
            guard: RwLock::new(Guard::new(
                &[],
                SigningKey(vec![]),
                0,
                SigningKey(vec![]),
                0,
            )),
            is_stopping: RwLock::new(false),
            maintenance: std::sync::atomic::AtomicBool::new(false),
            state_version: std::sync::atomic::AtomicU32::new(0),
            concurrent_upload_limit: 0,
            concurrent_download_limit: 0,
            inflight_upload_data_timeout: std::time::Duration::from_secs(60),
            inflight_download_data_timeout: std::time::Duration::from_secs(60),
            inflight_upload_bytes: std::sync::atomic::AtomicI64::new(0),
            inflight_download_bytes: std::sync::atomic::AtomicI64::new(0),
            upload_notify: tokio::sync::Notify::new(),
            upload_intakes: Default::default(),
            upload_pace: crate::server::upload_pace::UploadPace::default(),
            download_notify: tokio::sync::Notify::new(),
            data_center: String::new(),
            rack: String::new(),
            file_size_limit_bytes: 0,
            maintenance_byte_per_second: 0,
            vacuum_commit_slots: None,
            vacuum_commits_waiting: std::sync::atomic::AtomicU32::new(0),
            is_heartbeating: std::sync::atomic::AtomicBool::new(true),
            has_master: false,
            pre_stop_seconds: 0,
            volume_state_notify: tokio::sync::Notify::new(),
            write_queue: std::sync::OnceLock::new(),
            read_mode: crate::config::ReadMode::Local,
            allow_untrusted_remote_endpoints: allow_untrusted,
            master_url: String::new(),
            master_urls: Vec::new(),
            seed_master_set: std::collections::HashSet::new(),
            current_master_url: tokio::sync::RwLock::new(String::new()),
            self_url: String::new(),
            http_client: reqwest::Client::new(),
            guarded_peer_http_client: reqwest::Client::new(),
            outgoing_http_scheme: "http".to_string(),
            outgoing_grpc_tls: None,
            metrics_runtime: std::sync::RwLock::new(
                crate::server::volume_server::RuntimeMetricsConfig::default(),
            ),
            metrics_notify: tokio::sync::Notify::new(),
            fix_jpg_orientation: false,
            has_slow_read: false,
            read_buffer_size_bytes: 1024 * 1024,
            security_file: String::new(),
            cli_white_list: vec![],
            state_file_path: String::new(),
            ec_lifecycle_locks: std::sync::Mutex::new(std::collections::HashMap::new()),
            ec_decodes_in_flight: std::sync::Mutex::new(std::collections::HashSet::new()),
            tier_moves_in_flight: std::sync::Mutex::new(std::collections::HashSet::new()),
            volume_copies_in_flight: std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashSet::new())),
            ec_decode_tail: std::sync::Mutex::new(std::collections::HashSet::new()),
            ec_decode_tail_notify: tokio::sync::Notify::new(),
            memory_pressure: Default::default(),
        });

        (VolumeGrpcService { state }, tmp)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_copy_and_tail_handlers_reject_blocked_sources() {
        let (service, _tmp) = make_local_service_with_volume_and_trust(
            "guard_rpc",
            None,
            false,
            NeedleMapKind::InMemory,
        );

        let copy_req = Request::new(volume_server_pb::VolumeCopyRequest {
            volume_id: 1,
            source_data_node: "169.254.169.254:80".to_string(),
            ..Default::default()
        });
        let status = service.volume_copy(copy_req).await.err().unwrap();
        assert_eq!(status.code(), tonic::Code::InvalidArgument, "{}", status);

        let tail_req = Request::new(volume_server_pb::VolumeTailReceiverRequest {
            volume_id: 1,
            source_volume_server: "127.0.0.1:8080".to_string(),
            ..Default::default()
        });
        let status = service.volume_tail_receiver(tail_req).await.err().unwrap();
        assert_eq!(status.code(), tonic::Code::InvalidArgument, "{}", status);

        let ec_req = Request::new(volume_server_pb::VolumeEcShardsCopyRequest {
            volume_id: 1,
            source_data_node: "127.0.0.1:8080".to_string(),
            shard_ids: vec![0],
            ..Default::default()
        });
        let status = service.volume_ec_shards_copy(ec_req).await.err().unwrap();
        assert_eq!(status.code(), tonic::Code::InvalidArgument, "{}", status);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_volume_consolidate_index_rpc() {
        let (service, _tmp) = make_local_service_with_volume("consolidate_rpc", None);

        // Carry a peer address so the admin gate sees a caller; the test guard
        // has an empty whitelist, so any peer is accepted.
        let mut request =
            Request::new(volume_server_pb::VolumeConsolidateIndexRequest { volume_id: 1 });
        request
            .extensions_mut()
            .insert(tonic::transport::server::TcpConnectInfo {
                local_addr: None,
                remote_addr: Some("127.0.0.1:65000".parse().unwrap()),
            });

        service.volume_consolidate_index(request).await.unwrap();

        // Data and index share a directory here, so there is nothing to move;
        // the volume stays mounted and keeps its needle.
        let store = service.state.store.read().unwrap();
        let (_, v) = store.find_volume(VolumeId(1)).unwrap();
        assert_eq!(v.file_count(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_reload_replaces_the_whitelist() {
        let (mut service, tmp) = make_local_service_with_volume("whitelist_reload", None);
        let security_file = tmp.path().join("security.toml");
        // TestReloadWhiteList in weed/security holds the same steps.
        for (cli, start, steps) in [
            (
                "",
                "10.0.0.1,10.0.0.2",
                vec![
                    ("[guard]\nwhite_list = \"10.0.0.1,10.0.0.3\"\n", "1,3"),
                    ("[guard]\n", "1,3"),
                    ("[guard\nwhite_list = ", "1,3"),
                    ("[guard]\nwhite_list = \"\"\n", "1,2,3,4"),
                ],
            ),
            ("", "", vec![("[guard]\nwhite_list = \"10.0.0.1\"\n", "1")]),
            (
                "10.0.0.4",
                "10.0.0.2",
                vec![
                    ("[guard]\nwhite_list = \"10.0.0.1\"\n", "1,4"),
                    ("[guard]\n", "4"),
                    ("[guard]\nwhite_list = \"10.0.0.0/x\"\n", "4"),
                ],
            ),
            // Entries of which none is valid never admit everyone.
            (
                "",
                "10.0.0.1,10.0.0.2",
                vec![
                    ("[guard]\nwhite_list = \"10.0.0.0/x\"\n", "1,2"),
                    ("[guard]\nwhite_list = \"10.0.0.0/33,10.0.0.1/\"\n", "1,2"),
                    ("[guard]\nwhite_list = \" \"\n", "1,2"),
                    ("[guard]\nwhite_list = \",\"\n", "1,2"),
                    ("[guard]\nwhite_list = [\"10.0.0.0/x\"]\n", "1,2"),
                    ("[guard]\nwhite_list = \"10.0.0.0/x,10.0.0.1,\"\n", "1"),
                    (
                        "[guard]\nwhite_list = [\"10.0.0.2\", \"10.0.0.3\"]\n",
                        "2,3",
                    ),
                    ("[guard]\nwhite_list = [[\"10.0.0.1\"]]\n", "2,3"),
                    ("[guard]\nwhite_list.ip = \"10.0.0.1\"\n", "2,3"),
                    ("[guard]\nwhite_list = []\n", "1,2,3,4"),
                    ("[guard]\nwhite_list = \"10.0.0.0/x\"\n", ""),
                    ("[guard]\n", ""),
                    ("[guard]\nwhite_list = \"10.0.0.1\"\n", "1"),
                ],
            ),
        ] {
            let list = |entries: &str| -> Vec<String> {
                entries
                    .split(',')
                    .filter(|entry| !entry.is_empty())
                    .map(String::from)
                    .collect()
            };
            let state = Arc::get_mut(&mut service.state).unwrap();
            state.security_file = security_file.to_str().unwrap().to_string();
            state.cli_white_list = list(cli);
            state
                .guard
                .write()
                .unwrap()
                .update_whitelist(&[list(cli), list(start)].concat());

            for (content, want) in steps {
                std::fs::write(&security_file, content).unwrap();
                service.state.reload_security_config();

                let admitted = |http: bool| {
                    (1..=4)
                        .filter(|host| {
                            let remote = std::net::SocketAddr::from(([10, 0, 0, *host], 1));
                            if http {
                                let mut request =
                                    axum::extract::Request::new(axum::body::Body::empty());
                                request
                                    .extensions_mut()
                                    .insert(axum::extract::ConnectInfo(remote));
                                return crate::server::volume_server::request_is_whitelisted(
                                    &service.state,
                                    &request,
                                );
                            }
                            let mut request = Request::new(());
                            request.extensions_mut().insert(
                                tonic::transport::server::TcpConnectInfo {
                                    local_addr: None,
                                    remote_addr: Some(remote),
                                },
                            );
                            service.check_grpc_admin_auth(&request).is_ok()
                        })
                        .map(|host| host.to_string())
                        .collect::<Vec<_>>()
                        .join(",")
                };
                assert_eq!(admitted(true), want, "HTTP after {content:?}");
                assert_eq!(admitted(false), want, "gRPC after {content:?}");
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_reload_keeps_a_signing_key_that_the_file_does_not_set() {
        let (mut service, tmp) = make_local_service_with_volume("reload_signing_keys", None);
        let security_file = tmp.path().join("security.toml");
        let state = Arc::get_mut(&mut service.state).unwrap();
        state.security_file = security_file.to_str().unwrap().to_string();

        for (content, want) in [
            ("[jwt.signing]\nkey = \"a\"\n", ("a", 10, "", 0)),
            (
                "[jwt.signing]\nkey = \"a\"\nexpires_after_seconds = 30\n\
                 [jwt.signing.read]\nkey = \"b\"\nexpires_after_seconds = 40\n",
                ("a", 30, "b", 40),
            ),
            ("[jwt.signing]\n", ("a", 30, "b", 40)),
            ("", ("a", 30, "b", 40)),
            ("[jwt.signing]\nkey = [\"c\"]\n", ("a", 30, "b", 40)),
            ("[jwt.signing]\nkey = \"\"\nnot toml\n", ("a", 30, "b", 40)),
            (
                "[jwt.signing]\nexpires_after_seconds = 20\n[jwt.signing.read]\nkey = \"c\"\n",
                ("a", 20, "c", 40),
            ),
            ("[jwt.signing]\nkey = \"\"\n", ("", 20, "c", 40)),
        ] {
            std::fs::write(&security_file, content).unwrap();
            service.state.reload_security_config();
            let guard = service.state.guard.read().unwrap();
            assert_eq!(
                (
                    std::str::from_utf8(&guard.signing_key.0).unwrap(),
                    guard.expires_after_sec,
                    std::str::from_utf8(&guard.read_signing_key.0).unwrap(),
                    guard.read_expires_after_sec,
                ),
                want,
                "after {content:?}"
            );
            assert_eq!(guard.is_write_active(), !want.0.is_empty());
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_vacuum_volume_commit_missing_volume_is_not_found() {
        let (service, _tmp) = make_local_service_with_volume("vacuum_commit_missing", None);

        let mut request =
            Request::new(volume_server_pb::VacuumVolumeCommitRequest { volume_id: 4242 });
        request
            .extensions_mut()
            .insert(tonic::transport::server::TcpConnectInfo {
                local_addr: None,
                remote_addr: Some("127.0.0.1:65000".parse().unwrap()),
            });

        let err = service
            .vacuum_volume_commit(request)
            .await
            .expect_err("committing a compaction for a volume that is not mounted must fail");
        assert_eq!(err.code(), tonic::Code::NotFound, "{err:?}");
        assert!(
            err.message().contains("4242"),
            "the message must still name the volume: {err:?}"
        );
    }

    fn make_commit_limited_service(
        collection: &str,
        max_parallel_commits: usize,
    ) -> (VolumeGrpcService, TempDir) {
        let (mut service, tmp) = make_local_service_with_volume(collection, None);
        if max_parallel_commits > 0 {
            Arc::get_mut(&mut service.state)
                .unwrap()
                .vacuum_commit_slots = Some(tokio::sync::Semaphore::new(max_parallel_commits));
        }
        (service, tmp)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn test_vacuum_commit_slots_bound_concurrent_commits() {
        async fn peak_holders(limit: usize) -> i32 {
            let (service, _tmp) = make_commit_limited_service("bound_commits", limit);
            let current = Arc::new(std::sync::atomic::AtomicI32::new(0));
            let peak = Arc::new(std::sync::atomic::AtomicI32::new(0));
            let mut workers = Vec::new();
            for _ in 0..8 {
                let state = service.state.clone();
                let current = current.clone();
                let peak = peak.clone();
                workers.push(tokio::spawn(async move {
                    let Ok(Some(_permit)) = state.acquire_vacuum_commit_slot(None).await else {
                        return;
                    };
                    let n = current.fetch_add(1, Ordering::Relaxed) + 1;
                    peak.fetch_max(n, Ordering::Relaxed);
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    current.fetch_sub(1, Ordering::Relaxed);
                }));
            }
            for w in workers {
                w.await.unwrap();
            }
            peak.load(Ordering::Relaxed)
        }
        assert_eq!(peak_holders(1).await, 1);
        assert!(peak_holders(3).await <= 3);
    }

    #[tokio::test]
    async fn test_vacuum_commit_slots_unlimited_by_default() {
        let (service, _tmp) = make_commit_limited_service("unlimited_commits", 0);
        for i in 0..8 {
            service
                .state
                .acquire_vacuum_commit_slot(Some(
                    tokio::time::Instant::now() + std::time::Duration::from_secs(1),
                ))
                .await
                .unwrap_or_else(|e| {
                    panic!("acquisition {i} must not wait when no limit is configured: {e}")
                });
        }
    }

    #[tokio::test]
    async fn test_vacuum_commit_slot_not_granted_to_expired_deadline() {
        let (service, _tmp) = make_commit_limited_service("expired_commit", 1);
        let slots = service.state.vacuum_commit_slots.as_ref().unwrap();
        let past = tokio::time::Instant::now() - std::time::Duration::from_secs(1);
        for _ in 0..100 {
            let err = service
                .state
                .acquire_vacuum_commit_slot(Some(past))
                .await
                .expect_err("an expired deadline must not get a slot");
            assert_eq!(err.code(), tonic::Code::DeadlineExceeded);
            assert_eq!(
                slots.available_permits(),
                1,
                "a refused acquisition must not keep the slot"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_vacuum_commit_deadline_while_queued() {
        let (service, _tmp) = make_commit_limited_service("queued_deadline", 1);
        let state = service.state.clone();
        let held = state
            .vacuum_commit_slots
            .as_ref()
            .unwrap()
            .acquire()
            .await
            .unwrap();

        let mut request =
            Request::new(volume_server_pb::VacuumVolumeCommitRequest { volume_id: 1 });
        request
            .metadata_mut()
            .insert("grpc-timeout", "20m".parse().unwrap());
        let err = service
            .vacuum_volume_commit(request)
            .await
            .expect_err("the queued commit must expire at its deadline");
        assert_eq!(err.code(), tonic::Code::DeadlineExceeded);
        assert_eq!(
            state
                .vacuum_commit_slots
                .as_ref()
                .unwrap()
                .available_permits(),
            0,
            "a refused commit must not consume the held slot"
        );
        drop(held);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_queued_vacuum_commit_holds_no_store_lock() {
        let (service, _tmp) = make_commit_limited_service("no_lock_commit", 1);
        service
            .state
            .store
            .write()
            .unwrap()
            .compact_volume(VolumeId(1), 0, 0, |_| true)
            .unwrap();
        let state = service.state.clone();
        let held = state
            .vacuum_commit_slots
            .as_ref()
            .unwrap()
            .acquire()
            .await
            .unwrap();

        let committed = tokio::spawn(async move {
            service
                .vacuum_volume_commit(Request::new(volume_server_pb::VacuumVolumeCommitRequest {
                    volume_id: 1,
                }))
                .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while state.vacuum_commits_waiting.load(Ordering::Relaxed) == 0 {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the commit must pass the entry checks and wait for a slot");

        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if let Ok(_guard) = state.store.try_read() {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("store read blocked behind a queued commit");

        drop(held);
        tokio::time::timeout(std::time::Duration::from_secs(5), committed)
            .await
            .expect("queued commit did not run after the slot freed")
            .unwrap()
            .unwrap();
        assert_eq!(
            state
                .vacuum_commit_slots
                .as_ref()
                .unwrap()
                .available_permits(),
            1,
            "the commit must return its slot"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_vacuum_commit_releases_slot_on_error() {
        let (service, _tmp) = make_commit_limited_service("commit_err", 1);
        service
            .vacuum_volume_commit(Request::new(volume_server_pb::VacuumVolumeCommitRequest {
                volume_id: 42,
            }))
            .await
            .expect_err("committing an unknown volume must fail");
        assert_eq!(
            service
                .state
                .vacuum_commit_slots
                .as_ref()
                .unwrap()
                .available_permits(),
            1,
            "a failed commit must return its slot"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_queued_vacuum_commit_does_not_start_in_maintenance() {
        let (service, _tmp) = make_commit_limited_service("maint_commit", 1);
        service
            .state
            .store
            .write()
            .unwrap()
            .compact_volume(VolumeId(1), 0, 0, |_| true)
            .unwrap();
        let revision_before = {
            let store = service.state.store.read().unwrap();
            let (_, v) = store.find_volume(VolumeId(1)).unwrap();
            v.super_block().compaction_revision
        };
        let state = service.state.clone();
        let held = state
            .vacuum_commit_slots
            .as_ref()
            .unwrap()
            .acquire()
            .await
            .unwrap();

        let committed = tokio::spawn(async move {
            service
                .vacuum_volume_commit(Request::new(volume_server_pb::VacuumVolumeCommitRequest {
                    volume_id: 1,
                }))
                .await
        });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while state.vacuum_commits_waiting.load(Ordering::Relaxed) == 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "the commit must pass the entry maintenance check and wait for a slot"
            );
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }

        state.maintenance.store(true, Ordering::Relaxed);
        drop(held);

        let err = tokio::time::timeout(std::time::Duration::from_secs(5), committed)
            .await
            .expect("queued commit did not return after the slot freed")
            .unwrap()
            .expect_err("a queued commit must not run in maintenance mode");
        assert!(err.message().contains("maintenance mode"));
        let revision_after = {
            let store = state.store.read().unwrap();
            let (_, v) = store.find_volume(VolumeId(1)).unwrap();
            v.super_block().compaction_revision
        };
        assert_eq!(
            revision_before, revision_after,
            "the volume must not be committed"
        );
        assert_eq!(
            state
                .vacuum_commit_slots
                .as_ref()
                .unwrap()
                .available_permits(),
            1,
            "the refused commit must return its slot"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_volume_incremental_copy_streams_remote_only_volume_data() {
        let (service, _tmp, shutdown_tx, dat_bytes, super_block_size, _delete_count) =
            make_remote_only_service("incr_copy_test");

        let response = service
            .volume_incremental_copy(Request::new(
                volume_server_pb::VolumeIncrementalCopyRequest {
                    volume_id: 1,
                    since_ns: 0,
                    ..Default::default()
                },
            ))
            .await
            .unwrap();

        let mut stream = response.into_inner();
        let mut copied = Vec::new();
        while let Some(message) = stream.next().await {
            copied.extend_from_slice(&message.unwrap().file_content);
        }

        assert_eq!(copied, dat_bytes[super_block_size as usize..]);

        let _ = shutdown_tx.send(());
        global_s3_tier_registry()
            .write()
            .unwrap()
            .remove("s3.incr_copy_test");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_volume_incremental_copy_streams_index_tail_with_tombstones() {
        let (service, tmp, shutdown_tx, _dat_bytes, _super_block_size, _delete_count) =
            make_remote_only_service("incr_copy_idx");

        // a delete on a tiered volume leaves an index-only tombstone row
        {
            let store = service.state.store.read().unwrap();
            store
                .delete_volume_needle(
                    VolumeId(1),
                    &mut Needle {
                        id: NeedleId(7),
                        ..Needle::default()
                    },
                    false,
                )
                .unwrap();
        }
        let idx_bytes = std::fs::read(format!("{}/1.idx", tmp.path().to_str().unwrap())).unwrap();

        let response = service
            .volume_incremental_copy(Request::new(
                volume_server_pb::VolumeIncrementalCopyRequest {
                    volume_id: 1,
                    since_ns: 0,
                    ..Default::default()
                },
            ))
            .await
            .unwrap();

        let mut stream = response.into_inner();
        let mut copied_idx = Vec::new();
        while let Some(message) = stream.next().await {
            copied_idx.extend_from_slice(&message.unwrap().idx_content);
        }
        assert_eq!(copied_idx, idx_bytes);

        let _ = shutdown_tx.send(());
        global_s3_tier_registry()
            .write()
            .unwrap()
            .remove("s3.incr_copy_idx");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_tier_move_and_volume_copy_exclude_each_other() {
        let (service, tmp, shutdown_tx, _dat_bytes, _super_block_size, _delete_count) =
            make_remote_only_service("tier_copy_exclusive");
        let dat_path = format!("{}/1.dat", tmp.path().to_str().unwrap());

        let tier_claim = TierMoveClaim::try_new(&service.state, VolumeId(1)).unwrap();
        let err = service
            .volume_copy(Request::new(volume_server_pb::VolumeCopyRequest {
                volume_id: 1,
                source_data_node: "203.0.113.1:1".to_string(),
                ..Default::default()
            }))
            .await
            .err()
            .unwrap();
        assert_eq!(err.code(), tonic::Code::Unavailable, "{}", err);
        assert!(err.message().contains("tier move"), "{}", err);
        let copies = service.state.volume_copies_in_flight.lock().unwrap().len();
        assert_eq!(copies, 0);
        drop(tier_claim);

        let copy_claim = VolumeCopyClaim::try_new(&service.state, VolumeId(1)).unwrap();
        let err = match service
            .volume_tier_move_dat_from_remote(Request::new(
                volume_server_pb::VolumeTierMoveDatFromRemoteRequest {
                    volume_id: 1,
                    collection: String::new(),
                    keep_remote_dat_file: false,
                },
            ))
            .await
        {
            Ok(_) => panic!("a tier move was accepted during a copy"),
            Err(e) => e,
        };
        assert_eq!(err.code(), tonic::Code::Unavailable, "{}", err);
        assert!(err.message().contains("being copied"), "{}", err);
        assert!(!std::path::Path::new(&dat_path).exists());
        let claims = service.state.tier_moves_in_flight.lock().unwrap().len();
        assert_eq!(claims, 0);
        drop(copy_claim);

        let _ = shutdown_tx.send(());
        global_s3_tier_registry()
            .write()
            .unwrap()
            .remove("s3.tier_copy_exclusive");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_tier_move_from_remote_refuses_concurrent_move() {
        let (service, tmp, shutdown_tx, _dat_bytes, _super_block_size, _delete_count) =
            make_remote_only_service("tier_down_concurrent");
        let dat_path = format!("{}/1.dat", tmp.path().to_str().unwrap());
        let request = || {
            Request::new(volume_server_pb::VolumeTierMoveDatFromRemoteRequest {
                volume_id: 1,
                collection: String::new(),
                keep_remote_dat_file: false,
            })
        };

        let claim = TierMoveClaim::try_new(&service.state, VolumeId(1)).unwrap();
        let err = match service.volume_tier_move_dat_from_remote(request()).await {
            Ok(_) => panic!("a second tier move was accepted"),
            Err(e) => e,
        };
        assert_eq!(err.code(), tonic::Code::Unavailable);
        assert!(!std::path::Path::new(&dat_path).exists());
        drop(claim);

        let mut stream = service
            .volume_tier_move_dat_from_remote(request())
            .await
            .unwrap()
            .into_inner();
        while let Some(message) = stream.next().await {
            message.unwrap();
        }
        assert!(std::path::Path::new(&dat_path).exists());
        let claims = service.state.tier_moves_in_flight.lock().unwrap().len();
        assert_eq!(claims, 0);

        let _ = shutdown_tx.send(());
        global_s3_tier_registry()
            .write()
            .unwrap()
            .remove("s3.tier_down_concurrent");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_tier_move_from_remote_swaps_to_local_and_deletes_object() {
        let (service, tmp, shutdown_tx, dat_bytes, _super_block_size, delete_count) =
            make_remote_only_service("tier_down_delete");
        let dat_path = format!("{}/1.dat", tmp.path().to_str().unwrap());
        assert!(!std::path::Path::new(&dat_path).exists());

        let mut stream = service
            .volume_tier_move_dat_from_remote(Request::new(
                volume_server_pb::VolumeTierMoveDatFromRemoteRequest {
                    volume_id: 1,
                    collection: String::new(),
                    keep_remote_dat_file: false,
                },
            ))
            .await
            .unwrap()
            .into_inner();
        while let Some(message) = stream.next().await {
            message.unwrap();
        }

        // The downloaded .dat is on local disk and matches the remote bytes.
        assert!(std::path::Path::new(&dat_path).exists());
        assert_eq!(std::fs::read(&dat_path).unwrap(), dat_bytes);

        // The volume now serves from local disk with no remote reference.
        {
            let store = service.state.store.read().unwrap();
            let (_, vol) = store.find_volume(VolumeId(1)).unwrap();
            assert!(!vol.has_remote_file());
            assert!(vol.volume_info().files.is_empty());
            assert!(vol.has_data_backend());
        }

        // The shared remote object was deleted exactly once.
        assert_eq!(delete_count.load(std::sync::atomic::Ordering::SeqCst), 1);

        let _ = shutdown_tx.send(());
        global_s3_tier_registry()
            .write()
            .unwrap()
            .remove("s3.tier_down_delete");
    }

    /// An S3 endpoint that answers every request 404 with no body, except a HEAD
    /// when `head_size` is the size to report.
    fn spawn_s3_not_found_server(
        head_size: Option<usize>,
    ) -> (String, tokio::sync::oneshot::Sender<()>) {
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
                use axum::response::IntoResponse;
                let app = axum::Router::new().fallback(axum::routing::any(
                    move |method: axum::http::Method| async move {
                        match head_size {
                            Some(size) if method == axum::http::Method::HEAD => (
                                axum::http::StatusCode::OK,
                                [(axum::http::header::CONTENT_LENGTH, size.to_string())],
                            )
                                .into_response(),
                            _ => axum::http::StatusCode::NOT_FOUND.into_response(),
                        }
                    },
                ));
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
        ready_rx.recv().unwrap();
        (format!("http://{}", addr), shutdown_tx)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_tier_move_from_remote_missing_object_is_not_found() {
        let (service, tmp, shutdown_tx, _dat_bytes, _super_block_size, _delete_count) =
            make_remote_only_service("tier_down_missing");
        let (endpoint, missing_shutdown_tx) = spawn_s3_not_found_server(None);
        global_s3_tier_registry().write().unwrap().register(
            "s3.tier_down_missing".to_string(),
            S3TierBackend::new(&S3TierConfig {
                access_key: "access".to_string(),
                secret_key: "secret".to_string(),
                region: "us-east-1".to_string(),
                bucket: "bucket-a".to_string(),
                endpoint,
                storage_class: "STANDARD".to_string(),
                force_path_style: true,
            }),
        );
        let dat_path = format!("{}/1.dat", tmp.path().to_str().unwrap());

        let mut stream = service
            .volume_tier_move_dat_from_remote(Request::new(
                volume_server_pb::VolumeTierMoveDatFromRemoteRequest {
                    volume_id: 1,
                    collection: String::new(),
                    keep_remote_dat_file: false,
                },
            ))
            .await
            .unwrap()
            .into_inner();
        let err = stream
            .next()
            .await
            .expect("the stream must carry the failure")
            .expect_err("a missing remote object must fail the tier-down");
        assert_eq!(err.code(), tonic::Code::NotFound, "{err:?}");
        assert!(
            err.message().starts_with(&format!(
                "backend s3.tier_down_missing copy file {dat_path}: "
            )),
            "the message must keep its context: {err:?}"
        );
        assert!(!std::path::Path::new(&dat_path).exists());
        let claims = service.state.tier_moves_in_flight.lock().unwrap().len();
        assert_eq!(claims, 0, "the failed move still holds its claim");

        let _ = shutdown_tx.send(());
        let _ = missing_shutdown_tx.send(());
        global_s3_tier_registry()
            .write()
            .unwrap()
            .remove("s3.tier_down_missing");
    }

    // The progress callback is the only thing a tier transfer polls, so it is
    // the only place a departing caller can be noticed. Go gives it an error
    // return for exactly this (s3_upload.go:99, s3_download.go:84); this checks
    // the Rust port now honours one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_download_file_aborts_when_the_progress_callback_fails() {
        let (service, tmp, shutdown_tx, _dat_bytes, _super_block_size, _delete_count) =
            make_remote_only_service("tier_progress_abort");
        let backend = global_s3_tier_registry()
            .read()
            .unwrap()
            .get("s3.tier_progress_abort")
            .expect("backend registered");
        let dest = format!("{}/aborted.dat", tmp.path().to_str().unwrap());

        let err = backend
            .download_file(&dest, "remote-key", |_, _| Err("caller gone".to_string()))
            .await
            .expect_err("a failing progress callback must abort the download");
        assert!(
            matches!(&err, TierError::Aborted(m) if m == "caller gone"),
            "unexpected error: {err:?}"
        );

        drop(service);
        let _ = shutdown_tx.send(());
        global_s3_tier_registry()
            .write()
            .unwrap()
            .remove("s3.tier_progress_abort");
    }

    // An abandoned tier-down must leave the volume exactly as it found it,
    // without the partial download.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_tier_move_from_remote_cancelled_leaves_the_volume_untouched() {
        let (service, tmp, shutdown_tx, _dat_bytes, _super_block_size, delete_count) =
            make_remote_only_service("tier_down_cancel");
        let dat_path = format!("{}/1.dat", tmp.path().to_str().unwrap());
        assert!(!std::path::Path::new(&dat_path).exists());

        let response = service
            .volume_tier_move_dat_from_remote(Request::new(
                volume_server_pb::VolumeTierMoveDatFromRemoteRequest {
                    volume_id: 1,
                    collection: String::new(),
                    keep_remote_dat_file: false,
                },
            ))
            .await
            .unwrap();

        // The caller hangs up: dropping the response drops the receiving half
        // of the channel, which is all a cancelled RPC amounts to here.
        drop(response);

        for _ in 0..60 {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            assert!(
                !std::path::Path::new(&dat_path).exists(),
                "abandoned tier-down left a local .dat behind"
            );
        }
        assert!(!std::path::Path::new(&format!("{dat_path}.tmp")).exists());

        {
            let store = service.state.store.read().unwrap();
            let (_, vol) = store.find_volume(VolumeId(1)).unwrap();
            assert!(
                vol.has_remote_file(),
                "abandoned tier-down published the transition to local"
            );
            assert!(!vol.volume_info().files.is_empty());
        }
        assert_eq!(
            delete_count.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "abandoned tier-down deleted the shared remote object"
        );

        let _ = shutdown_tx.send(());
        global_s3_tier_registry()
            .write()
            .unwrap()
            .remove("s3.tier_down_cancel");
    }

    // A crash during a tier-down, or an upload that kept the local file, leaves
    // a .dat beside a volume that still reads the remote object.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_tier_move_from_remote_replaces_a_leftover_dat() {
        let (service, tmp, shutdown_tx, dat_bytes, _super_block_size, delete_count) =
            make_remote_only_service("tier_down_leftover");
        let dat_path = format!("{}/1.dat", tmp.path().to_str().unwrap());
        // as long as the object, with a hole where the last parts belong
        let mut partial = vec![0u8; dat_bytes.len()];
        partial[..8].copy_from_slice(&dat_bytes[..8]);
        std::fs::write(&dat_path, &partial).unwrap();

        let mut stream = service
            .volume_tier_move_dat_from_remote(Request::new(
                volume_server_pb::VolumeTierMoveDatFromRemoteRequest {
                    volume_id: 1,
                    collection: String::new(),
                    keep_remote_dat_file: true,
                },
            ))
            .await
            .expect("a leftover .dat must not pass for the downloaded volume")
            .into_inner();
        while let Some(message) = stream.next().await {
            message.unwrap();
        }

        assert_eq!(std::fs::read(&dat_path).unwrap(), dat_bytes);
        assert!(!std::path::Path::new(&format!("{dat_path}.tmp")).exists());
        {
            let store = service.state.store.read().unwrap();
            let (_, vol) = store.find_volume(VolumeId(1)).unwrap();
            assert!(!vol.has_remote_file());
        }
        assert_eq!(delete_count.load(std::sync::atomic::Ordering::SeqCst), 0);

        // now it is local, and a second download is refused
        let err = service
            .volume_tier_move_dat_from_remote(Request::new(
                volume_server_pb::VolumeTierMoveDatFromRemoteRequest {
                    volume_id: 1,
                    collection: String::new(),
                    keep_remote_dat_file: true,
                },
            ))
            .await
            .err()
            .expect("a local volume was downloaded again");
        assert!(err.message().contains("already on local disk"), "{err:?}");

        let _ = shutdown_tx.send(());
        global_s3_tier_registry()
            .write()
            .unwrap()
            .remove("s3.tier_down_leftover");
    }

    // Another object took the key: it is shorter than what was uploaded.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_tier_move_from_remote_refuses_an_object_of_another_size() {
        let (service, tmp, shutdown_tx, dat_bytes, _super_block_size, _delete_count) =
            make_remote_only_service("tier_down_shorter");
        let (endpoint, short_shutdown_tx, delete_count) =
            spawn_fake_s3_server(dat_bytes[..dat_bytes.len() - 8].to_vec());
        global_s3_tier_registry().write().unwrap().register(
            "s3.tier_down_shorter".to_string(),
            S3TierBackend::new(&S3TierConfig {
                access_key: "access".to_string(),
                secret_key: "secret".to_string(),
                region: "us-east-1".to_string(),
                bucket: "bucket-a".to_string(),
                endpoint,
                storage_class: "STANDARD".to_string(),
                force_path_style: true,
            }),
        );
        let dat_path = format!("{}/1.dat", tmp.path().to_str().unwrap());
        std::fs::write(&dat_path, &dat_bytes).unwrap();

        let mut stream = service
            .volume_tier_move_dat_from_remote(Request::new(
                volume_server_pb::VolumeTierMoveDatFromRemoteRequest {
                    volume_id: 1,
                    collection: String::new(),
                    keep_remote_dat_file: false,
                },
            ))
            .await
            .unwrap()
            .into_inner();
        let err = stream
            .next()
            .await
            .expect("the stream must carry the failure")
            .expect_err("an object of another size must fail the tier-down");
        assert_eq!(err.code(), tonic::Code::FailedPrecondition, "{err:?}");
        assert_eq!(std::fs::read(&dat_path).unwrap(), dat_bytes);
        assert!(!std::path::Path::new(&format!("{dat_path}.tmp")).exists());
        {
            let store = service.state.store.read().unwrap();
            let (_, vol) = store.find_volume(VolumeId(1)).unwrap();
            assert!(vol.has_remote_file());
        }
        assert_eq!(delete_count.load(std::sync::atomic::Ordering::SeqCst), 0);

        let _ = shutdown_tx.send(());
        let _ = short_shutdown_tx.send(());
        global_s3_tier_registry()
            .write()
            .unwrap()
            .remove("s3.tier_down_shorter");
    }

    // The file that an upload kept can be the last good copy when the object is gone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_failed_tier_move_from_remote_keeps_a_leftover_dat() {
        let (service, tmp, shutdown_tx, dat_bytes, _super_block_size, _delete_count) =
            make_remote_only_service("tier_down_kept");
        let (endpoint, missing_shutdown_tx) = spawn_s3_not_found_server(Some(dat_bytes.len()));
        global_s3_tier_registry().write().unwrap().register(
            "s3.tier_down_kept".to_string(),
            S3TierBackend::new(&S3TierConfig {
                access_key: "access".to_string(),
                secret_key: "secret".to_string(),
                region: "us-east-1".to_string(),
                bucket: "bucket-a".to_string(),
                endpoint,
                storage_class: "STANDARD".to_string(),
                force_path_style: true,
            }),
        );
        let dat_path = format!("{}/1.dat", tmp.path().to_str().unwrap());
        std::fs::write(&dat_path, &dat_bytes).unwrap();

        let mut stream = service
            .volume_tier_move_dat_from_remote(Request::new(
                volume_server_pb::VolumeTierMoveDatFromRemoteRequest {
                    volume_id: 1,
                    collection: String::new(),
                    keep_remote_dat_file: false,
                },
            ))
            .await
            .unwrap()
            .into_inner();
        let err = stream
            .next()
            .await
            .expect("the stream must carry the failure")
            .expect_err("a failed GET must fail the tier-down");
        assert!(err.message().contains("failed to get object"), "{err:?}");
        assert_eq!(std::fs::read(&dat_path).unwrap(), dat_bytes);
        assert!(!std::path::Path::new(&format!("{dat_path}.tmp")).exists());

        let _ = shutdown_tx.send(());
        let _ = missing_shutdown_tx.send(());
        global_s3_tier_registry()
            .write()
            .unwrap()
            .remove("s3.tier_down_kept");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_tier_move_from_remote_keep_remote_still_swaps_to_local() {
        let (service, tmp, shutdown_tx, dat_bytes, _super_block_size, delete_count) =
            make_remote_only_service("tier_down_keep");
        let dat_path = format!("{}/1.dat", tmp.path().to_str().unwrap());

        let mut stream = service
            .volume_tier_move_dat_from_remote(Request::new(
                volume_server_pb::VolumeTierMoveDatFromRemoteRequest {
                    volume_id: 1,
                    collection: String::new(),
                    keep_remote_dat_file: true,
                },
            ))
            .await
            .unwrap()
            .into_inner();
        while let Some(message) = stream.next().await {
            message.unwrap();
        }

        // Even when the shared remote object is kept for other replicas, this
        // replica swaps to its freshly downloaded local .dat and drops its
        // remote reference.
        assert!(std::path::Path::new(&dat_path).exists());
        assert_eq!(std::fs::read(&dat_path).unwrap(), dat_bytes);
        {
            let store = service.state.store.read().unwrap();
            let (_, vol) = store.find_volume(VolumeId(1)).unwrap();
            assert!(!vol.has_remote_file());
            assert!(vol.volume_info().files.is_empty());
            assert!(vol.has_data_backend());
        }

        // The shared remote object is kept for the surviving replicas.
        assert_eq!(delete_count.load(std::sync::atomic::Ordering::SeqCst), 0);

        let _ = shutdown_tx.send(());
        global_s3_tier_registry()
            .write()
            .unwrap()
            .remove("s3.tier_down_keep");
    }

    // The destination is resolved from the process-wide registry, now the
    // only one. A backend registered nowhere else has to get past that
    // lookup. The stream stays open until the spawned transfer reports its
    // terminal error, so the task cannot race a dropped receiver or outlive
    // the test.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_tier_move_to_remote_resolves_the_destination_from_the_global_registry() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        {
            let mut registry = global_s3_tier_registry().write().unwrap();
            registry.register(
                "s3.tier_up_probe".to_string(),
                S3TierBackend::new(&S3TierConfig {
                    access_key: "access".to_string(),
                    secret_key: "secret".to_string(),
                    region: "us-east-1".to_string(),
                    bucket: "bucket-a".to_string(),
                    // Nothing listens here; the upload fails instead of hanging.
                    endpoint: "http://127.0.0.1:1".to_string(),
                    storage_class: "STANDARD".to_string(),
                    force_path_style: true,
                }),
            );
        }

        let mut stream = service
            .volume_tier_move_dat_to_remote(Request::new(
                volume_server_pb::VolumeTierMoveDatToRemoteRequest {
                    volume_id: 1,
                    collection: String::new(),
                    destination_backend_name: "s3.tier_up_probe".to_string(),
                    keep_local_dat_file: true,
                },
            ))
            .await
            .expect("tier-up must resolve its destination from the global registry")
            .into_inner();

        // The dead endpoint fails the multipart upload; the terminal error is
        // also what proves the spawned task ran to completion rather than
        // leaving background network work behind.
        let terminal = stream.next().await;
        global_s3_tier_registry()
            .write()
            .unwrap()
            .remove("s3.tier_up_probe");

        match terminal {
            Some(Err(status)) => {
                assert_eq!(status.code(), tonic::Code::Internal, "{status:?}");
                assert!(status.message().contains("s3.tier_up_probe"), "{status:?}");
            }
            other => panic!("the dead endpoint must fail the upload, got {other:?}"),
        }
    }

    fn register_tier_backend(name: &str, endpoint: String) {
        global_s3_tier_registry().write().unwrap().register(
            name.to_string(),
            S3TierBackend::new(&S3TierConfig {
                access_key: "access".to_string(),
                secret_key: "secret".to_string(),
                region: "us-east-1".to_string(),
                bucket: "bucket-a".to_string(),
                endpoint,
                storage_class: "STANDARD".to_string(),
                force_path_style: true,
            }),
        );
    }

    fn tier_up_request(
        backend: &str,
        keep_local_dat_file: bool,
    ) -> Request<volume_server_pb::VolumeTierMoveDatToRemoteRequest> {
        Request::new(volume_server_pb::VolumeTierMoveDatToRemoteRequest {
            volume_id: 1,
            collection: String::new(),
            destination_backend_name: backend.to_string(),
            keep_local_dat_file,
        })
    }

    /// Starts a tier move of volume 1 and waits until `s3` holds its part.
    async fn start_parked_tier_move(
        service: &VolumeGrpcService,
        s3: &mut FakeMultipartS3,
        backend: &str,
        keep_local_dat_file: bool,
    ) -> BoxStream<volume_server_pb::VolumeTierMoveDatToRemoteResponse> {
        let stream = service
            .volume_tier_move_dat_to_remote(tier_up_request(backend, keep_local_dat_file))
            .await
            .unwrap()
            .into_inner();
        s3.parked
            .recv()
            .await
            .expect("the upload must reach its part");
        stream
    }

    async fn tier_move_error(
        mut stream: BoxStream<volume_server_pb::VolumeTierMoveDatToRemoteResponse>,
    ) -> Option<Status> {
        while let Some(message) = stream.next().await {
            if let Err(e) = message {
                return Some(e);
            }
        }
        None
    }

    /// Writes needles 1 and 2 and deletes 1, so a compaction moves needle 2.
    fn seed_compactable_volume(service: &VolumeGrpcService) {
        let store = service.state.store.read().unwrap();
        for id in [1u64, 2] {
            let data = format!("needle-{id}").into_bytes();
            let mut n = Needle {
                id: NeedleId(id),
                cookie: Cookie(id as u32),
                data_size: data.len() as u32,
                data,
                ..Needle::default()
            };
            store
                .write_volume_needle(VolumeId(1), &mut n, true)
                .unwrap();
        }
        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(1),
            ..Needle::default()
        };
        store
            .delete_volume_needle(VolumeId(1), &mut n, false)
            .unwrap();
    }

    fn read_surviving_needle(
        service: &VolumeGrpcService,
    ) -> Result<Vec<u8>, crate::storage::volume::VolumeError> {
        let mut n = Needle {
            id: NeedleId(2),
            cookie: Cookie(2),
            ..Needle::default()
        };
        let store = service.state.store.read().unwrap();
        store.read_volume_needle(VolumeId(1), &mut n)?;
        Ok(n.data)
    }

    fn compact_volume(service: &VolumeGrpcService) {
        let job = service
            .state
            .store
            .write()
            .unwrap()
            .begin_compact_volume(VolumeId(1), 0)
            .unwrap()
            .expect("no compaction should be running");
        job.run(|_| true).unwrap();
    }

    struct FakeMultipartS3 {
        endpoint: String,
        shutdown: tokio::sync::oneshot::Sender<()>,
        /// Receives one message per part as it arrives, before it is answered.
        parked: tokio::sync::mpsc::UnboundedReceiver<()>,
        /// Each permit answers one parked part.
        release: Arc<tokio::sync::Semaphore>,
        delete_count: Arc<std::sync::atomic::AtomicUsize>,
    }

    /// An S3 endpoint that accepts multipart uploads, holding every part
    /// until the test releases it.
    fn spawn_multipart_s3_server() -> FakeMultipartS3 {
        use axum::http::{Method, StatusCode, Uri, header};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let (shutdown, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let (parked_tx, parked) = tokio::sync::mpsc::unbounded_channel();
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let delete_count = Arc::new(AtomicUsize::new(0));
        let (ready_tx, ready_rx) = std::sync::mpsc::channel::<()>();
        let handler_release = release.clone();
        let handler_deletes = delete_count.clone();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let app = axum::Router::new().fallback(axum::routing::any(
                    move |method: Method, uri: Uri| {
                        let parked_tx = parked_tx.clone();
                        let release = handler_release.clone();
                        let deletes = handler_deletes.clone();
                        async move {
                            let query = uri.query().unwrap_or_default();
                            let xml =
                                |body: String| (StatusCode::OK, [(header::ETAG, "\"etag\"")], body);
                            match method {
                                Method::DELETE => {
                                    deletes.fetch_add(1, Ordering::SeqCst);
                                    (
                                        StatusCode::NO_CONTENT,
                                        [(header::ETAG, "\"etag\"")],
                                        String::new(),
                                    )
                                }
                                Method::POST if query.contains("uploads") => {
                                    xml("<InitiateMultipartUploadResult><Bucket>bucket-a</Bucket>\
                                     <Key>k</Key><UploadId>upload-1</UploadId>\
                                     </InitiateMultipartUploadResult>"
                                        .to_string())
                                }
                                Method::PUT if query.contains("partNumber") => {
                                    let _ = parked_tx.send(());
                                    release.acquire().await.unwrap().forget();
                                    xml(String::new())
                                }
                                Method::POST => {
                                    xml("<CompleteMultipartUploadResult><Bucket>bucket-a</Bucket>\
                                     <Key>k</Key><ETag>\"etag\"</ETag>\
                                     </CompleteMultipartUploadResult>"
                                        .to_string())
                                }
                                _ => (
                                    StatusCode::NOT_FOUND,
                                    [(header::ETAG, "\"etag\"")],
                                    String::new(),
                                ),
                            }
                        }
                    },
                ));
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
        ready_rx.recv().unwrap();
        FakeMultipartS3 {
            endpoint: format!("http://{}", addr),
            shutdown,
            parked,
            release,
            delete_count,
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_tier_move_to_remote_refused_while_compacting() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        // Nothing listens here, so a move that does start fails fast.
        register_tier_backend("s3.tier_up_compacting", "http://127.0.0.1:1".to_string());
        let job = service
            .state
            .store
            .write()
            .unwrap()
            .begin_compact_volume(VolumeId(1), 0)
            .unwrap()
            .unwrap();

        let result = service
            .volume_tier_move_dat_to_remote(tier_up_request("s3.tier_up_compacting", true))
            .await;
        global_s3_tier_registry()
            .write()
            .unwrap()
            .remove("s3.tier_up_compacting");
        let Err(err) = result else {
            panic!("a tier move must not start while the volume is compacting");
        };
        assert_eq!(err.code(), tonic::Code::FailedPrecondition, "{err:?}");
        assert_eq!(err.message(), "volume 1 is compacting");
        drop(job);
    }

    // A commit that lands while the upload runs changes the .dat under it;
    // the object must not be published against the compacted .idx.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_tier_move_to_remote_aborts_when_compaction_commits_mid_upload() {
        let (service, tmp) = make_local_service_with_volume("", None);
        seed_compactable_volume(&service);
        let mut s3 = spawn_multipart_s3_server();
        register_tier_backend("s3.tier_up_mid_commit", s3.endpoint.clone());

        let stream = start_parked_tier_move(&service, &mut s3, "s3.tier_up_mid_commit", true).await;

        compact_volume(&service);
        service
            .state
            .store
            .write()
            .unwrap()
            .commit_compact_volume(VolumeId(1))
            .unwrap();
        s3.release.add_permits(1);

        let terminal = tier_move_error(stream).await;
        global_s3_tier_registry()
            .write()
            .unwrap()
            .remove("s3.tier_up_mid_commit");
        let err = terminal.expect("the tier move must fail once the volume was compacted");
        assert_eq!(err.code(), tonic::Code::FailedPrecondition, "{err:?}");
        assert_eq!(
            s3.delete_count.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "the stale object must be deleted"
        );
        {
            let store = service.state.store.read().unwrap();
            let (_, vol) = store.find_volume(VolumeId(1)).unwrap();
            assert!(!vol.has_remote_file());
            assert!(vol.volume_info().files.is_empty());
        }
        assert!(tmp.path().join("1.dat").exists());
        assert_eq!(read_surviving_needle(&service).unwrap(), b"needle-2");
        let _ = s3.shutdown.send(());
    }

    // A volume deleted and re-created under the same id mid-upload is back at
    // the same compaction revision; the object holds the old volume's bytes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_tier_move_to_remote_aborts_when_volume_is_recreated_mid_upload() {
        let (service, tmp) = make_local_service_with_volume("", None);
        let mut s3 = spawn_multipart_s3_server();
        register_tier_backend("s3.tier_up_recreated", s3.endpoint.clone());

        let stream = start_parked_tier_move(&service, &mut s3, "s3.tier_up_recreated", false).await;
        {
            let mut store = service.state.store.write().unwrap();
            store
                .delete_volume(VolumeId(1), false, false, false)
                .unwrap();
            store
                .add_volume(VolumeId(1), DiskType::HardDrive, &VolumeSpec::default())
                .unwrap();
            let (_, vol) = store.find_volume(VolumeId(1)).unwrap();
            assert_eq!(vol.super_block().compaction_revision, 0);
        }
        s3.release.add_permits(1);

        let terminal = tier_move_error(stream).await;
        global_s3_tier_registry()
            .write()
            .unwrap()
            .remove("s3.tier_up_recreated");
        {
            let store = service.state.store.read().unwrap();
            let (_, vol) = store.find_volume(VolumeId(1)).unwrap();
            assert!(!vol.has_remote_file(), "the new volume must not be tiered");
            assert!(vol.volume_info().files.is_empty());
        }
        assert!(tmp.path().join("1.dat").exists());
        if let Ok(vif) = std::fs::read_to_string(tmp.path().join("1.vif")) {
            assert!(!vif.contains("tier_up_recreated"), "{vif}");
        }
        let err = terminal.expect("the tier move must fail once the volume was replaced");
        assert_eq!(err.code(), tonic::Code::FailedPrecondition, "{err:?}");
        assert_eq!(
            s3.delete_count.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "the stale object must be deleted"
        );
        let _ = s3.shutdown.send(());
    }

    // A write acknowledged while the upload runs is not in the object; the
    // volume must keep serving the local .dat that holds it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_tier_move_to_remote_aborts_when_written_mid_upload() {
        let (service, tmp) = make_local_service_with_volume("", None);
        seed_compactable_volume(&service);
        let mut s3 = spawn_multipart_s3_server();
        register_tier_backend("s3.tier_up_written", s3.endpoint.clone());

        let stream = start_parked_tier_move(&service, &mut s3, "s3.tier_up_written", false).await;
        let data = b"needle-3".to_vec();
        let mut n = Needle {
            id: NeedleId(3),
            cookie: Cookie(3),
            data_size: data.len() as u32,
            data: data.clone(),
            ..Needle::default()
        };
        service
            .state
            .store
            .read()
            .unwrap()
            .write_volume_needle(VolumeId(1), &mut n, true)
            .expect("the write lands while the upload is parked");
        s3.release.add_permits(1);

        let terminal = tier_move_error(stream).await;
        global_s3_tier_registry()
            .write()
            .unwrap()
            .remove("s3.tier_up_written");
        let err = terminal.expect("the tier move must fail once the volume was written");
        assert_eq!(err.code(), tonic::Code::FailedPrecondition, "{err:?}");
        assert_eq!(
            s3.delete_count.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "the stale object must be deleted"
        );
        {
            let store = service.state.store.read().unwrap();
            let (_, vol) = store.find_volume(VolumeId(1)).unwrap();
            assert!(!vol.has_remote_file());
            assert!(vol.volume_info().files.is_empty());
        }
        assert!(tmp.path().join("1.dat").exists());
        let mut n = Needle {
            id: NeedleId(3),
            cookie: Cookie(3),
            ..Needle::default()
        };
        service
            .state
            .store
            .read()
            .unwrap()
            .read_volume_needle(VolumeId(1), &mut n)
            .expect("the acknowledged write must stay readable");
        assert_eq!(n.data, data);
        let _ = s3.shutdown.send(());
    }

    // The old .vif still stands, so the volume goes on as it was: local, and
    // with the write mode it had.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_tier_move_to_remote_rolls_back_when_the_vif_save_fails() {
        for frozen in [false, true] {
            let (service, tmp) = make_local_service_with_volume("", None);
            seed_compactable_volume(&service);
            let vif = tmp.path().join("1.vif");
            {
                let store = service.state.store.read().unwrap();
                let (_, vol) = store.find_volume(VolumeId(1)).unwrap();
                if frozen {
                    vol.set_read_only().unwrap();
                }
                vol.save_volume_info().unwrap();
            }
            let before = std::fs::read(&vif).unwrap();
            let info_before = {
                let store = service.state.store.read().unwrap();
                store.find_volume(VolumeId(1)).unwrap().1.volume_info()
            };
            let mut s3 = spawn_multipart_s3_server();
            register_tier_backend("s3.tier_up_unsaved", s3.endpoint.clone());

            let stream =
                start_parked_tier_move(&service, &mut s3, "s3.tier_up_unsaved", false).await;
            let mut perms = std::fs::metadata(&vif).unwrap().permissions();
            perms.set_readonly(true);
            std::fs::set_permissions(&vif, perms).unwrap();
            s3.release.add_permits(1);
            let terminal = tier_move_error(stream).await;
            global_s3_tier_registry()
                .write()
                .unwrap()
                .remove("s3.tier_up_unsaved");

            let err = terminal.expect("the tier move must fail when the .vif is not saved");
            assert_eq!(err.code(), tonic::Code::Internal, "{err:?}");
            assert_eq!(
                s3.delete_count.load(std::sync::atomic::Ordering::SeqCst),
                1,
                "the unreferenced object must be deleted"
            );
            assert_eq!(std::fs::read(&vif).unwrap(), before);
            assert!(tmp.path().join("1.dat").exists());
            assert_eq!(read_surviving_needle(&service).unwrap(), b"needle-2");

            let store = service.state.store.read().unwrap();
            let (_, vol) = store.find_volume(VolumeId(1)).unwrap();
            assert_eq!(vol.volume_info(), info_before);
            assert_eq!(vol.is_no_write_or_delete(), frozen);
            assert!(!vol.is_no_write_can_delete());
            let mut n = Needle {
                id: NeedleId(3),
                cookie: Cookie(3),
                data_size: 4,
                data: b"late".to_vec(),
                ..Needle::default()
            };
            let written = store.write_volume_needle(VolumeId(1), &mut n, true);
            assert_eq!(written.is_err(), frozen, "frozen={frozen}: {written:?}");
            let _ = s3.shutdown.send(());
        }
    }

    // Go fails here too: unmounting closes the descriptor its copy reads.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_tier_move_to_remote_fails_when_volume_is_unmounted_mid_upload() {
        let (service, tmp) = make_local_service_with_volume("", None);
        let mut s3 = spawn_multipart_s3_server();
        register_tier_backend("s3.tier_up_unmounted", s3.endpoint.clone());

        let stream = start_parked_tier_move(&service, &mut s3, "s3.tier_up_unmounted", false).await;
        assert!(
            service
                .state
                .store
                .write()
                .unwrap()
                .unmount_volume(VolumeId(1))
                .unwrap()
        );
        s3.release.add_permits(1);

        let terminal = tier_move_error(stream).await;
        global_s3_tier_registry()
            .write()
            .unwrap()
            .remove("s3.tier_up_unmounted");
        let err = terminal.expect("the tier move must fail once the volume was unmounted");
        assert_eq!(err.code(), tonic::Code::NotFound, "{err:?}");
        assert_eq!(
            s3.delete_count.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "the unreferenced object must be deleted"
        );
        assert!(tmp.path().join("1.dat").exists());
        if let Ok(vif) = std::fs::read_to_string(tmp.path().join("1.vif")) {
            assert!(!vif.contains("tier_up_unmounted"), "{vif}");
        }
        let _ = s3.shutdown.send(());
    }

    // A directory it may write and search but not read: the .vif rename
    // succeeds and the directory sync cannot open the directory.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_tier_move_to_remote_keeps_local_dat_when_vif_rename_is_not_durable() {
        use std::os::unix::fs::PermissionsExt;
        let (service, tmp) = make_local_service_with_volume("", None);
        let set_mode = |mode| {
            std::fs::set_permissions(tmp.path(), std::fs::Permissions::from_mode(mode)).unwrap()
        };
        set_mode(0o300);
        let readable = std::fs::File::open(tmp.path()).is_ok();
        set_mode(0o755);
        if readable {
            // Root opens it regardless; nothing to test.
            return;
        }
        let mut s3 = spawn_multipart_s3_server();
        register_tier_backend("s3.tier_up_unsynced", s3.endpoint.clone());

        let stream = start_parked_tier_move(&service, &mut s3, "s3.tier_up_unsynced", false).await;
        set_mode(0o300);
        s3.release.add_permits(1);
        let terminal = tier_move_error(stream).await;
        // Keeping the .dat, as this S3 has no object to compare it with.
        let retry = async || {
            service
                .volume_tier_move_dat_to_remote(tier_up_request("s3.tier_up_unsynced", true))
                .await
                .map(|_| ())
        };
        let retried_unsynced = retry().await;
        set_mode(0o755);
        let retried = retry().await;
        global_s3_tier_registry()
            .write()
            .unwrap()
            .remove("s3.tier_up_unsynced");

        let err = terminal.expect("the tier move must fail when the .vif is not durable");
        assert_eq!(err.code(), tonic::Code::Internal, "{err:?}");
        assert!(tmp.path().join("1.dat").exists());
        assert_eq!(
            s3.delete_count.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "the .vif names the remote object, so it must stay"
        );
        let vif = std::fs::read_to_string(tmp.path().join("1.vif")).unwrap();
        assert!(vif.contains("tier_up_unsynced"), "{vif}");
        let err = retried_unsynced.expect_err("a retry must not hide that the .vif is not durable");
        assert_eq!(err.code(), tonic::Code::Internal, "{err:?}");
        retried.expect("the volume already serves from the remote copy, as in Go");
        let _ = s3.shutdown.send(());
    }

    // The .dat that an upload was to keep goes with the next one that is not, once
    // the end of the remote copy was read. Mirrors Go's
    // TestTierUploadRemovesTheDatThatAnEarlierOneKept.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_tier_move_to_remote_removes_the_dat_that_an_earlier_one_kept() {
        let (service, tmp) = make_local_service_with_volume("", None);
        seed_compactable_volume(&service);
        let dat = tmp.path().join("1.dat");
        let dat_bytes = std::fs::read(&dat).unwrap();
        let mut other = dat_bytes.clone();
        *other.last_mut().unwrap() ^= 1;
        let (endpoint, shutdown_tx, _deletes) = spawn_fake_s3_server(other);
        let (good_endpoint, good_shutdown_tx, _deletes) = spawn_fake_s3_server(dat_bytes.clone());
        register_tier_backend("s3.tier_up_kept", endpoint);
        let load_remote = || {
            let store = service.state.store.read().unwrap();
            let (_, vol) = store.find_volume(VolumeId(1)).unwrap();
            vol.update_remote_files(|files| {
                files.clear();
                files.push(volume_server_pb::RemoteFile {
                    backend_type: "s3".to_string(),
                    backend_id: "tier_up_kept".to_string(),
                    key: "remote-key".to_string(),
                    offset: 0,
                    file_size: dat_bytes.len() as u64,
                    modified_time: 0,
                    extension: ".dat".to_string(),
                })
            })
            .unwrap();
            vol.save_volume_info().unwrap();
            vol.load_remote_dat_file().unwrap();
        };
        let upload = async |keep| {
            service
                .volume_tier_move_dat_to_remote(tier_up_request("s3.tier_up_kept", keep))
                .await
                .map(|_| ())
        };

        load_remote();
        let differs = upload(false).await;
        let kept_with_another_copy = dat.exists();
        register_tier_backend("s3.tier_up_kept", good_endpoint);
        load_remote();
        let to_keep = upload(true).await;
        let kept = dat.exists();
        // The removal waits for this lease, and its client is gone by then.
        let found = service.state.store.read().unwrap().find_volume(VolumeId(1));
        let lease = found.unwrap().1.instance().read_lock();
        let cancelled =
            tokio::time::timeout(std::time::Duration::from_millis(300), upload(false)).await;
        let during_the_removal = upload(true).await;
        drop(lease);
        let not_to_keep = loop {
            match upload(false).await {
                Err(e) if e.code() == tonic::Code::Unavailable => {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await
                }
                done => break done,
            }
        };
        let removed = !dat.exists();
        let again = upload(false).await;
        let read = read_surviving_needle(&service);
        // of a volume that was deleted while its remote copy was read
        std::fs::write(&dat, &dat_bytes).unwrap();
        let found = service.state.store.read().unwrap().find_volume(VolumeId(1));
        let (_, vol) = found.unwrap();
        vol.close();
        let closed = vol.remove_left_dat();
        let kept_of_another_volume = dat.exists();
        global_s3_tier_registry()
            .write()
            .unwrap()
            .remove("s3.tier_up_kept");
        let _ = shutdown_tx.send(());
        let _ = good_shutdown_tx.send(());

        let err = differs.expect_err("the remote copy is not the one of this .dat");
        assert!(err.message().contains("is another one"), "{err:?}");
        assert!(kept_with_another_copy);
        to_keep.unwrap();
        assert!(kept);
        assert!(cancelled.is_err());
        let err = during_the_removal.expect_err("the removal still runs");
        assert_eq!(err.code(), tonic::Code::Unavailable, "{err:?}");
        not_to_keep.unwrap();
        assert!(removed);
        again.unwrap();
        assert_eq!(read.unwrap(), b"needle-2");
        assert!(closed.is_err());
        assert!(kept_of_another_volume);
    }

    // A tier move that lands while the copy runs leaves a compaction that
    // must not be committed: the reload would read the remote object, which
    // keeps the pre-compaction layout, through the compacted .idx.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_compaction_commit_refused_once_the_volume_is_tiered() {
        let (service, tmp) = make_local_service_with_volume("", None);
        seed_compactable_volume(&service);
        let job = service
            .state
            .store
            .write()
            .unwrap()
            .begin_compact_volume(VolumeId(1), 0)
            .unwrap()
            .unwrap();

        // Tier it the way the tier-up bookkeeping does, keeping the local .dat.
        let dat_bytes = std::fs::read(tmp.path().join("1.dat")).unwrap();
        let (endpoint, shutdown_tx, _deletes) = spawn_fake_s3_server(dat_bytes.clone());
        register_tier_backend("s3.tier_up_then_commit", endpoint);
        {
            let store = service.state.store.read().unwrap();
            let (_, vol) = store.find_volume(VolumeId(1)).unwrap();
            vol.update_remote_files(|files| {
                files.push(volume_server_pb::RemoteFile {
                    backend_type: "s3".to_string(),
                    backend_id: "tier_up_then_commit".to_string(),
                    key: "remote-key".to_string(),
                    offset: 0,
                    file_size: dat_bytes.len() as u64,
                    modified_time: 0,
                    extension: ".dat".to_string(),
                })
            })
            .unwrap();
            vol.save_volume_info().unwrap();
            vol.load_remote_dat_file().unwrap();
        }
        job.run(|_| true).unwrap();

        let result = service
            .state
            .store
            .write()
            .unwrap()
            .commit_compact_volume(VolumeId(1));
        let read = read_surviving_needle(&service);
        global_s3_tier_registry()
            .write()
            .unwrap()
            .remove("s3.tier_up_then_commit");
        let _ = shutdown_tx.send(());

        let err = result.expect_err("a tiered volume must refuse the commit");
        assert!(err.to_string().contains("tiered"), "{err}");
        assert!(!tmp.path().join("1.cpd").exists());
        assert!(!tmp.path().join("1.cpx").exists());
        assert_eq!(read.unwrap(), b"needle-2");
    }

    // An explicit vacuum of a tiered volume must not copy it out of remote
    // storage only for the commit to refuse the result.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_compaction_refused_before_copying_a_tiered_volume() {
        let (service, tmp) = make_local_service_with_volume("", None);
        seed_compactable_volume(&service);
        let dat_bytes = std::fs::read(tmp.path().join("1.dat")).unwrap();
        let (endpoint, shutdown_tx, _deletes) = spawn_fake_s3_server(dat_bytes.clone());
        register_tier_backend("s3.tiered_then_compact", endpoint);
        {
            let store = service.state.store.read().unwrap();
            let (_, vol) = store.find_volume(VolumeId(1)).unwrap();
            vol.update_remote_files(|files| {
                files.push(volume_server_pb::RemoteFile {
                    backend_type: "s3".to_string(),
                    backend_id: "tiered_then_compact".to_string(),
                    key: "remote-key".to_string(),
                    offset: 0,
                    file_size: dat_bytes.len() as u64,
                    modified_time: 0,
                    extension: ".dat".to_string(),
                })
            })
            .unwrap();
            vol.save_volume_info().unwrap();
            vol.load_remote_dat_file().unwrap();
        }
        std::fs::remove_file(tmp.path().join("1.dat")).unwrap();

        let mut stream = service
            .vacuum_volume_compact(Request::new(volume_server_pb::VacuumVolumeCompactRequest {
                volume_id: 1,
                preallocate: 0,
            }))
            .await
            .unwrap()
            .into_inner();
        let mut error = None;
        while let Some(message) = stream.next().await {
            if let Err(e) = message {
                error = Some(e);
            }
        }
        let compacting = {
            let store = service.state.store.read().unwrap();
            store.find_volume(VolumeId(1)).unwrap().1.is_compacting()
        };
        let read = read_surviving_needle(&service);
        global_s3_tier_registry()
            .write()
            .unwrap()
            .remove("s3.tiered_then_compact");
        let _ = shutdown_tx.send(());

        let err = error.expect("a tiered volume must refuse the compaction");
        assert!(err.message().contains("tiered"), "{err:?}");
        assert!(!tmp.path().join("1.cpd").exists());
        assert!(!tmp.path().join("1.cpx").exists());
        assert!(!compacting);
        assert_eq!(read.unwrap(), b"needle-2");
    }

    /// Build a local service whose volume has a `.dat` large enough to span
    /// several 2MB copy chunks, so the streaming copy paths are exercised
    /// across multiple messages rather than a single buffer.
    fn make_local_service_with_large_volume() -> (VolumeGrpcService, TempDir, Vec<u8>) {
        let (service, tmp) = make_local_service_with_volume("", None);
        {
            let store = service.state.store.read().unwrap();
            let (_, v) = store.find_volume(VolumeId(1)).unwrap();
            // Non-uniform payload so reassembly catches duplicated or reordered
            // chunks that a repeated byte would hide.
            let payload: Vec<u8> = (0..5 * 1024 * 1024usize)
                .map(|i| (i as u8).wrapping_mul(31).wrapping_add(7))
                .collect();
            let mut needle = Needle {
                id: NeedleId(99),
                cookie: Cookie(0x1122),
                data_size: payload.len() as u32,
                data: payload,
                ..Needle::default()
            };
            v.write_needle(&mut needle, true, false).unwrap();
            v.sync_to_disk().unwrap();
        }
        let dat_path = {
            let store = service.state.store.read().unwrap();
            let (_, v) = store.find_volume(VolumeId(1)).unwrap();
            v.file_name(".dat")
        };
        let dat_bytes = std::fs::read(&dat_path).unwrap();
        (service, tmp, dat_bytes)
    }

    // Serve a VolumeGrpcService over a real gRPC endpoint. VolumeCopy dials its
    // source_data_node rather than calling in process, so a cancellation test
    // needs a source that is reachable over the wire.
    async fn serve_source(service: VolumeGrpcService) -> (u16, tokio::sync::oneshot::Sender<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(
                    crate::pb::volume_server_pb::volume_server_server::VolumeServerServer::new(
                        service,
                    ),
                )
                .serve_with_incoming_shutdown(
                    tokio_stream::wrappers::TcpListenerStream::new(listener),
                    async {
                        let _ = shutdown_rx.await;
                    },
                )
                .await;
        });
        (port, shutdown_tx)
    }

    fn sorted_dir_names(dir: &str) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    async fn ec_copy_destination() -> (VolumeGrpcService, TempDir, String) {
        let (service, tmp) = make_local_service_with_volume("", None);
        for loc in &service.state.store.read().unwrap().locations {
            loc.check_disk_space();
        }
        let dir = tmp.path().to_str().unwrap().to_string();
        (service, tmp, dir)
    }

    // A source whose .ecx is 0 bytes must fail the copy without stranding a
    // shard, index or sidecar on the destination, and without touching what an
    // existing holder of the same volume already has there.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_ec_shards_copy_empty_source_ecx_leaves_no_files() {
        let (source_service, source_tmp) = make_local_service_with_volume("", None);
        let src = source_tmp.path().to_str().unwrap().to_string();
        std::fs::write(format!("{}/57.ecx", src), b"").unwrap();
        std::fs::write(format!("{}/57.ec00", src), vec![1u8; 4096]).unwrap();
        std::fs::write(format!("{}/57.ecj", src), b"").unwrap();
        std::fs::write(format!("{}/57.vif", src), b"{}").unwrap();
        let (port, _shutdown) = serve_source(source_service).await;
        let req = volume_server_pb::VolumeEcShardsCopyRequest {
            volume_id: 57,
            shard_ids: vec![0],
            copy_ecx_file: true,
            copy_ecj_file: true,
            copy_vif_file: true,
            copy_ecsum_file: true,
            source_data_node: format!("127.0.0.1:1.{}", port),
            ..Default::default()
        };

        // Fresh destination.
        let (dest, _dest_tmp, dir) = ec_copy_destination().await;
        let before = sorted_dir_names(&dir);
        let err = dest
            .volume_ec_shards_copy(Request::new(req.clone()))
            .await
            .expect_err("a 0-byte source .ecx must fail the copy");
        assert!(err.message().contains("source .ecx is 0 bytes"), "{}", err);
        assert_eq!(sorted_dir_names(&dir), before);

        // Existing holder of other shards and a valid index.
        let (dest, _dest_tmp, dir) = ec_copy_destination().await;
        let ecx = vec![7u8; NEEDLE_MAP_ENTRY_SIZE as usize];
        let ec05 = vec![5u8; 4096];
        std::fs::write(format!("{}/57.ecx", dir), &ecx).unwrap();
        std::fs::write(format!("{}/57.ec05", dir), &ec05).unwrap();
        let before = sorted_dir_names(&dir);
        dest.volume_ec_shards_copy(Request::new(req))
            .await
            .expect_err("a 0-byte source .ecx must fail the copy");
        assert_eq!(sorted_dir_names(&dir), before);
        assert_eq!(std::fs::read(format!("{}/57.ecx", dir)).unwrap(), ecx);
        assert_eq!(std::fs::read(format!("{}/57.ec05", dir)).unwrap(), ec05);
    }

    // A copy naming a disk type must land on that medium even when the volume's
    // index already sits on another disk of the server, which auto-select prefers.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_ec_shards_copy_disk_type_picks_that_medium() {
        let (source_service, source_tmp) = make_local_service_with_volume("", None);
        let src = source_tmp.path().to_str().unwrap().to_string();
        let ecx = vec![1u8; NEEDLE_MAP_ENTRY_SIZE as usize];
        for vid in 61..=63 {
            std::fs::write(format!("{}/{}.ecx", src, vid), &ecx).unwrap();
            std::fs::write(format!("{}/{}.ec02", src, vid), vec![2u8; 4096]).unwrap();
        }
        let (port, _shutdown) = serve_source(source_service).await;

        let (dest, _dest_tmp, hdd_dir) = ec_copy_destination().await;
        let ht_tmp = TempDir::new().unwrap();
        let ht_dir = ht_tmp.path().to_str().unwrap().to_string();
        {
            let mut store = dest.state.store.write().unwrap();
            store
                .add_location(
                    &ht_dir,
                    &ht_dir,
                    100,
                    DiskType::from_string("hdd_ht"),
                    MinFreeSpace::Percent(0.0),
                    Vec::new(),
                )
                .unwrap();
            for loc in &store.locations {
                loc.check_disk_space();
            }
        }
        for vid in 61..=63 {
            std::fs::write(format!("{}/{}.ecx", hdd_dir, vid), &ecx).unwrap();
        }
        let copy = |vid: u32, disk_id: u32, disk_type: &str| {
            dest.volume_ec_shards_copy(Request::new(volume_server_pb::VolumeEcShardsCopyRequest {
                volume_id: vid,
                shard_ids: vec![2],
                copy_ecx_file: true,
                source_data_node: format!("127.0.0.1:1.{}", port),
                disk_id,
                disk_type: disk_type.to_string(),
                ..Default::default()
            }))
        };
        let landed =
            |dir: &str, vid: u32| std::path::Path::new(&format!("{}/{}.ec02", dir, vid)).exists();

        copy(61, 0, "").await.expect("copy without a disk type");
        assert!(
            landed(&hdd_dir, 61),
            "without a disk type the shard should follow the index"
        );

        copy(62, 0, "hdd_ht").await.expect("copy to hdd_ht");
        assert!(
            landed(&ht_dir, 62) && !landed(&hdd_dir, 62),
            "a hdd_ht copy landed off the hdd_ht disk"
        );

        let err = copy(63, 1, "ssd").await.expect_err("disk 1 is hdd_ht");
        assert_eq!(err.code(), tonic::Code::InvalidArgument, "{}", err);
        // Movers match this wording to let the server pick a disk of the type.
        assert!(
            err.message().contains("not the requested disk type"),
            "{}",
            err
        );
        let err = copy(63, 0, "ssd").await.expect_err("no ssd disk");
        assert_eq!(err.code(), tonic::Code::ResourceExhausted, "{}", err);
    }

    // A copy failing after some shards landed removes exactly those shards and
    // keeps the ones the destination held before the call, its index included.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_ec_shards_copy_failed_shard_removes_copied_shards() {
        let (source_service, source_tmp) = make_local_service_with_volume("", None);
        let src = source_tmp.path().to_str().unwrap().to_string();
        std::fs::write(
            format!("{}/58.ecx", src),
            vec![9u8; NEEDLE_MAP_ENTRY_SIZE as usize],
        )
        .unwrap();
        std::fs::write(format!("{}/58.ec00", src), vec![1u8; 4096]).unwrap();
        std::fs::write(format!("{}/58.ec05", src), vec![2u8; 4096]).unwrap();
        let (port, _shutdown) = serve_source(source_service).await;

        let (dest, _dest_tmp, dir) = ec_copy_destination().await;
        let ecx = vec![7u8; NEEDLE_MAP_ENTRY_SIZE as usize];
        std::fs::write(format!("{}/58.ecx", dir), &ecx).unwrap();
        let ec05 = vec![5u8; 4096];
        std::fs::write(format!("{}/58.ec05", dir), &ec05).unwrap();
        let ec01 = vec![6u8; 4096];
        std::fs::write(format!("{}/58.ec01", dir), &ec01).unwrap();
        let before = sorted_dir_names(&dir);

        // Shard 0 copies, shard 5 replaces the existing holder's copy, shard 1 is
        // held here but missing on the source and fails the request.
        let err = dest
            .volume_ec_shards_copy(Request::new(volume_server_pb::VolumeEcShardsCopyRequest {
                volume_id: 58,
                shard_ids: vec![0, 5, 1],
                copy_ecx_file: true,
                source_data_node: format!("127.0.0.1:1.{}", port),
                ..Default::default()
            }))
            .await
            .expect_err("shard 1 is missing on the source");
        assert!(err.message().contains(".ec01"), "{}", err);
        assert_eq!(sorted_dir_names(&dir), before);
        assert_eq!(std::fs::read(format!("{}/58.ecx", dir)).unwrap(), ecx);
        assert_eq!(std::fs::read(format!("{}/58.ec05", dir)).unwrap(), ec05);
        assert_eq!(std::fs::read(format!("{}/58.ec01", dir)).unwrap(), ec01);
    }

    // A copied index replaces an existing holder's in place, so a mounted EC
    // volume's open handle reads the source's index, tombstones included.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_ec_shards_copy_existing_ecx_updated_in_place() {
        let (source_service, source_tmp) = make_local_service_with_volume("", None);
        let src = source_tmp.path().to_str().unwrap().to_string();
        let src_ecx = vec![9u8; 2 * NEEDLE_MAP_ENTRY_SIZE as usize];
        std::fs::write(format!("{}/59.ecx", src), &src_ecx).unwrap();
        let src_ec00 = vec![1u8; 4096];
        std::fs::write(format!("{}/59.ec00", src), &src_ec00).unwrap();
        let src_vif = br#"{"version":3}"#.to_vec();
        std::fs::write(format!("{}/59.vif", src), &src_vif).unwrap();
        let (port, _shutdown) = serve_source(source_service).await;

        let (dest, _dest_tmp, dir) = ec_copy_destination().await;
        std::fs::write(
            format!("{}/59.ecx", dir),
            vec![0u8; 2 * NEEDLE_MAP_ENTRY_SIZE as usize],
        )
        .unwrap();
        std::fs::write(format!("{}/59.ec00", dir), vec![3u8; 1024]).unwrap();
        let held = std::fs::File::open(format!("{}/59.ecx", dir)).unwrap();

        dest.volume_ec_shards_copy(Request::new(volume_server_pb::VolumeEcShardsCopyRequest {
            volume_id: 59,
            shard_ids: vec![0],
            copy_ecx_file: true,
            copy_vif_file: true,
            copy_ecsum_file: true,
            source_data_node: format!("127.0.0.1:1.{}", port),
            ..Default::default()
        }))
        .await
        .expect("copy onto an existing holder");
        let mut got = vec![0u8; src_ecx.len()];
        std::os::unix::fs::FileExt::read_exact_at(&held, &mut got, 0).unwrap();
        assert_eq!(got, src_ecx, "open .ecx handle must read the source index");
        assert_eq!(std::fs::read(format!("{}/59.ec00", dir)).unwrap(), src_ec00);
        assert_eq!(std::fs::read(format!("{}/59.vif", dir)).unwrap(), src_vif);
        assert!(!std::path::Path::new(&format!("{}/59.ecsum", dir)).exists());
        assert!(
            sorted_dir_names(&dir)
                .iter()
                .all(|n| !n.ends_with(".copying")),
            "{:?}",
            sorted_dir_names(&dir)
        );
    }

    // A shard listed twice is copied once, and replacing one already held here
    // still succeeds.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_ec_shards_copy_duplicate_shard_id_copied_once() {
        let (source_service, source_tmp) = make_local_service_with_volume("", None);
        let src = source_tmp.path().to_str().unwrap().to_string();
        std::fs::write(
            format!("{}/62.ecx", src),
            vec![9u8; NEEDLE_MAP_ENTRY_SIZE as usize],
        )
        .unwrap();
        let src_ec05 = vec![2u8; 4096];
        std::fs::write(format!("{}/62.ec05", src), &src_ec05).unwrap();
        let (port, _shutdown) = serve_source(source_service).await;

        let (dest, _dest_tmp, dir) = ec_copy_destination().await;
        std::fs::write(
            format!("{}/62.ecx", dir),
            vec![0u8; NEEDLE_MAP_ENTRY_SIZE as usize],
        )
        .unwrap();
        std::fs::write(format!("{}/62.ec05", dir), vec![5u8; 4096]).unwrap();

        dest.volume_ec_shards_copy(Request::new(volume_server_pb::VolumeEcShardsCopyRequest {
            volume_id: 62,
            shard_ids: vec![5, 5],
            copy_ecx_file: true,
            source_data_node: format!("127.0.0.1:1.{}", port),
            ..Default::default()
        }))
        .await
        .expect("a duplicated shard id copies once");
        assert_eq!(std::fs::read(format!("{}/62.ec05", dir)).unwrap(), src_ec05);
    }

    // A copy failing after the .vif transferred keeps the existing holder's
    // .vif, which must stay paired with the index the failed copy left in place.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_ec_shards_copy_failed_sidecar_keeps_existing_vif() {
        let (source_service, source_tmp) = make_local_service_with_volume("", None);
        let src = source_tmp.path().to_str().unwrap().to_string();
        std::fs::write(
            format!("{}/60.ecx", src),
            vec![9u8; NEEDLE_MAP_ENTRY_SIZE as usize],
        )
        .unwrap();
        std::fs::write(format!("{}/60.ec00", src), vec![1u8; 4096]).unwrap();
        std::fs::write(format!("{}/60.vif", src), br#"{"version":3}"#).unwrap();
        // A directory exists but cannot be read, even by root.
        std::fs::create_dir(format!("{}/60.ecsum", src)).unwrap();
        let (port, _shutdown) = serve_source(source_service).await;

        let (dest, _dest_tmp, dir) = ec_copy_destination().await;
        let ecx = vec![0u8; NEEDLE_MAP_ENTRY_SIZE as usize];
        std::fs::write(format!("{}/60.ecx", dir), &ecx).unwrap();
        let vif = br#"{"version":2}"#.to_vec();
        std::fs::write(format!("{}/60.vif", dir), &vif).unwrap();
        let before = sorted_dir_names(&dir);

        let err = dest
            .volume_ec_shards_copy(Request::new(volume_server_pb::VolumeEcShardsCopyRequest {
                volume_id: 60,
                shard_ids: vec![0],
                copy_ecx_file: true,
                copy_vif_file: true,
                copy_ecsum_file: true,
                source_data_node: format!("127.0.0.1:1.{}", port),
                ..Default::default()
            }))
            .await
            .expect_err("the source .ecsum is unreadable");
        assert!(err.message().contains(".ecsum"), "{}", err);
        assert_eq!(sorted_dir_names(&dir), before);
        assert_eq!(std::fs::read(format!("{}/60.vif", dir)).unwrap(), vif);
        assert_eq!(std::fs::read(format!("{}/60.ecx", dir)).unwrap(), ecx);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_ec_shards_copy_refuses_other_encode_run() {
        let vif = |run: i64| {
            serde_json::to_string(&crate::storage::volume::VifVolumeInfo {
                version: 3,
                ec_shard_config: Some(crate::storage::volume::VifEcShardConfig {
                    data_shards: 10,
                    parity_shards: 4,
                    encode_ts_ns: run,
                    ..Default::default()
                }),
                ..Default::default()
            })
            .unwrap()
        };
        for (src_run, copy_vif, want_err) in [
            (1000i64, true, false),
            (2000, true, true),
            (2000, false, true),
            (0, true, false),
        ] {
            let (source_service, source_tmp) = make_local_service_with_volume("", None);
            let src = source_tmp.path().to_str().unwrap().to_string();
            std::fs::write(
                format!("{}/63.ecx", src),
                vec![9u8; NEEDLE_MAP_ENTRY_SIZE as usize],
            )
            .unwrap();
            std::fs::write(format!("{}/63.ec00", src), vec![1u8; 4096]).unwrap();
            std::fs::write(format!("{}/63.vif", src), vif(src_run)).unwrap();
            let (port, _shutdown) = serve_source(source_service).await;

            let (dest, _dest_tmp, dir) = ec_copy_destination().await;
            std::fs::write(
                format!("{}/63.ecx", dir),
                vec![0u8; NEEDLE_MAP_ENTRY_SIZE as usize],
            )
            .unwrap();
            std::fs::write(format!("{}/63.ec05", dir), vec![5u8; 4096]).unwrap();
            std::fs::write(format!("{}/63.vif", dir), vif(1000)).unwrap();
            dest.state
                .store
                .write()
                .unwrap()
                .mount_ec_shards(VolumeId(63), "", &[5])
                .unwrap();
            let before = sorted_dir_names(&dir);

            let result = dest
                .volume_ec_shards_copy(Request::new(volume_server_pb::VolumeEcShardsCopyRequest {
                    volume_id: 63,
                    shard_ids: vec![0],
                    copy_ecx_file: true,
                    copy_ecj_file: true,
                    copy_vif_file: copy_vif,
                    source_data_node: format!("127.0.0.1:1.{}", port),
                    ..Default::default()
                }))
                .await;
            if !want_err {
                result.expect("a copy of the mounted run or an unreported run");
                continue;
            }
            let err = result.expect_err("a copy of another encode run");
            assert_eq!(err.code(), tonic::Code::FailedPrecondition, "{}", err);
            assert_eq!(sorted_dir_names(&dir), before);
            assert_eq!(
                std::fs::read_to_string(format!("{}/63.vif", dir)).unwrap(),
                vif(1000)
            );
        }
    }

    // A caller that goes away mid-copy must not release the volume's lifecycle
    // lock before the copy has finished with its files.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_ec_shards_copy_runs_to_completion_after_cancel() {
        let (source_service, source_tmp) = make_local_service_with_volume("", None);
        let src = source_tmp.path().to_str().unwrap().to_string();
        std::fs::write(
            format!("{}/61.ecx", src),
            vec![9u8; NEEDLE_MAP_ENTRY_SIZE as usize],
        )
        .unwrap();
        let shard_len = 1u64 << 20;
        std::fs::write(format!("{}/61.ec00", src), vec![1u8; shard_len as usize]).unwrap();
        let (port, _shutdown) = serve_source(source_service).await;

        let (dest, _dest_tmp, dir) = ec_copy_destination().await;
        let state = dest.state.clone();
        // The copy's first step reads the store, so it stays in flight until
        // the handler has been cancelled.
        let store_guard = state.store.write().unwrap();
        let copy = tokio::spawn(async move {
            dest.volume_ec_shards_copy(Request::new(volume_server_pb::VolumeEcShardsCopyRequest {
                volume_id: 61,
                shard_ids: vec![0],
                copy_ecx_file: true,
                source_data_node: format!("127.0.0.1:1.{}", port),
                ..Default::default()
            }))
            .await
        });
        let lock = state.ec_lifecycle_lock(VolumeId(61));
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while lock.try_lock().is_ok() {
            assert!(
                std::time::Instant::now() < deadline,
                "copy never took the lifecycle lock"
            );
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        copy.abort();
        let joined = tokio::time::timeout(std::time::Duration::from_secs(10), copy)
            .await
            .expect("the cancelled handler did not return");
        assert!(
            joined.as_ref().is_err_and(|e| e.is_cancelled()),
            "handler was not cancelled mid-copy: {:?}",
            joined.map(|r| r.map(|_| ()))
        );
        drop(store_guard);

        let _lifecycle =
            tokio::time::timeout(std::time::Duration::from_secs(10), lock.lock_owned())
                .await
                .expect("the detached copy did not finish");
        let ec00 = format!("{}/61.ec00", dir);
        assert_eq!(std::fs::metadata(&ec00).unwrap().len(), shard_len);
        assert!(std::path::Path::new(&format!("{}/61.ecx", dir)).exists());
    }

    // A mount waits out an in-flight copy of the same volume, whose failure
    // cleanup would remove a shard mounted meanwhile.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_ec_shards_mount_waits_for_in_flight_copy() {
        let (dest, _dest_tmp, _dir) = ec_copy_destination().await;
        let lifecycle = dest
            .state
            .ec_lifecycle_lock(VolumeId(63))
            .lock_owned()
            .await;
        let handler = dest.volume_ec_shards_mount(Request::new(
            volume_server_pb::VolumeEcShardsMountRequest {
                volume_id: 63,
                collection: "col".to_string(),
                shard_ids: vec![0],
                ..Default::default()
            },
        ));
        tokio::pin!(handler);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(200), &mut handler)
                .await
                .is_err(),
            "mount ran while a copy of the same volume held its lifecycle lock"
        );
        drop(lifecycle);
        tokio::time::timeout(std::time::Duration::from_secs(10), handler)
            .await
            .expect("mount did not finish after the copy released the lifecycle lock")
            .ok();
    }

    // A rebuild waits out an in-flight copy of the same volume, which would
    // otherwise overwrite the index the rebuild folded tombstones into.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_ec_shards_rebuild_waits_for_in_flight_copy() {
        let (dest, _dest_tmp, _dir) = ec_copy_destination().await;
        let lifecycle = dest
            .state
            .ec_lifecycle_lock(VolumeId(66))
            .lock_owned()
            .await;
        let handler = dest.volume_ec_shards_rebuild(Request::new(
            volume_server_pb::VolumeEcShardsRebuildRequest {
                volume_id: 66,
                collection: "col".to_string(),
                ..Default::default()
            },
        ));
        tokio::pin!(handler);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(200), &mut handler)
                .await
                .is_err(),
            "rebuild ran while a copy of the same volume held its lifecycle lock"
        );
        drop(lifecycle);
        tokio::time::timeout(std::time::Duration::from_secs(10), handler)
            .await
            .expect("rebuild did not finish after the copy released the lifecycle lock")
            .ok();
    }

    // A full teardown waits out an in-flight copy of the same volume, which
    // would otherwise recreate the files after the teardown is acknowledged.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_ec_full_teardown_waits_for_in_flight_copy() {
        let (dest, _dest_tmp, _dir) = ec_copy_destination().await;
        let lifecycle = dest
            .state
            .ec_lifecycle_lock(VolumeId(64))
            .lock_owned()
            .await;
        let handler = dest.volume_ec_shards_delete(Request::new(
            volume_server_pb::VolumeEcShardsDeleteRequest {
                volume_id: 64,
                collection: "col".to_string(),
                full_teardown: true,
                ..Default::default()
            },
        ));
        tokio::pin!(handler);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(200), &mut handler)
                .await
                .is_err(),
            "full teardown ran while a copy of the same volume held its lifecycle lock"
        );
        drop(lifecycle);
        tokio::time::timeout(std::time::Duration::from_secs(10), handler)
            .await
            .expect("full teardown did not finish after the copy released the lifecycle lock")
            .ok();
    }

    // A generation-fenced full teardown waits out an in-flight copy too: the
    // copy may be installing a newer generation the fence must see.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_ec_fenced_full_teardown_waits_for_in_flight_copy() {
        let (dest, _dest_tmp, _dir) = ec_copy_destination().await;
        let lifecycle = dest
            .state
            .ec_lifecycle_lock(VolumeId(65))
            .lock_owned()
            .await;
        let handler = dest.volume_ec_shards_delete(Request::new(
            volume_server_pb::VolumeEcShardsDeleteRequest {
                volume_id: 65,
                collection: "col".to_string(),
                full_teardown: true,
                encode_ts_ns: 1_700_000_000_000_000_000,
                ..Default::default()
            },
        ));
        tokio::pin!(handler);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(200), &mut handler)
                .await
                .is_err(),
            "fenced teardown ran while a copy of the same volume held its lifecycle lock"
        );
        drop(lifecycle);
        tokio::time::timeout(std::time::Duration::from_secs(10), handler)
            .await
            .expect("fenced teardown did not finish after the copy released the lifecycle lock")
            .ok();
    }

    // A shard delete waits out an in-flight copy of the same volume, whose
    // staged shards the delete's last-shard check cannot see.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_ec_shards_delete_waits_for_in_flight_copy() {
        let (dest, _dest_tmp, _dir) = ec_copy_destination().await;
        let lifecycle = dest
            .state
            .ec_lifecycle_lock(VolumeId(67))
            .lock_owned()
            .await;
        let handler = dest.volume_ec_shards_delete(Request::new(
            volume_server_pb::VolumeEcShardsDeleteRequest {
                volume_id: 67,
                collection: "col".to_string(),
                shard_ids: vec![0],
                ..Default::default()
            },
        ));
        tokio::pin!(handler);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(200), &mut handler)
                .await
                .is_err(),
            "shard delete ran while a copy of the same volume held its lifecycle lock"
        );
        drop(lifecycle);
        tokio::time::timeout(std::time::Duration::from_secs(10), handler)
            .await
            .expect("shard delete did not finish after the copy released the lifecycle lock")
            .ok();
    }

    // The transfer itself must notice a caller that has gone, with no progress
    // report to carry the news. The first report is 128MB in, so for anything
    // smaller -- the ordinary case for a balance move -- the send result says
    // nothing and only the closed channel does.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_copy_file_from_source_stops_when_the_caller_is_gone() {
        let (source_service, _source_tmp, dat_bytes) = make_local_service_with_large_volume();
        assert!(
            dat_bytes.len() > 2 * 1024 * 1024,
            "fixture must span several 2MB chunks"
        );
        let (port, _shutdown) = serve_source(source_service).await;

        let channel = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{}", port))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = volume_server_pb::volume_server_client::VolumeServerClient::new(channel)
            .max_decoding_message_size(GRPC_MAX_MESSAGE_SIZE)
            .max_encoding_message_size(GRPC_MAX_MESSAGE_SIZE);

        let dest_tmp = TempDir::new().unwrap();
        let dest_path = format!("{}/copied.dat", dest_tmp.path().to_str().unwrap());

        let (tx, rx) =
            tokio::sync::mpsc::channel::<Result<volume_server_pb::VolumeCopyResponse, Status>>(16);
        drop(rx); // exactly what a client hanging up does to the sender

        let mut next_report_target: i64 = 128 * 1024 * 1024;
        let mut throttler = WriteThrottler::new(0);
        let err = copy_file_from_source(
            &mut client,
            &CopyFileSpec {
                is_ec_volume: false,
                collection: "",
                volume_id: 1,
                compaction_revision: u32::MAX,
                stop_offset: dat_bytes.len() as u64,
                dest_path: &dest_path,
                ext: ".dat",
                is_append: false,
                ignore_source_not_found: true,
                report_progress: true,
                settle_skip: 0,
            },
            &mut CopyProgress {
                tx: &tx,
                next_report_target: &mut next_report_target,
                report_interval: 128 * 1024 * 1024,
                throttler: &mut throttler,
                settle: &mut |_| {},
            },
        )
        .await
        .expect_err("a copy whose caller is gone must not run to completion");
        // Cancellation must surface as Status::cancelled, not Status::internal:
        // the spawn's error branch classifies on the code, so an Internal here
        // would be logged as a generic failure instead of "abandoned by caller".
        assert_eq!(
            err.code(),
            tonic::Code::Cancelled,
            "expected Cancelled, got {:?}: {}",
            err.code(),
            err
        );
        assert!(
            err.message().contains("cancelled by caller"),
            "unexpected error: {}",
            err
        );

        let copied = std::fs::metadata(&dest_path).map(|m| m.len()).unwrap_or(0);
        assert!(
            copied < dat_bytes.len() as u64,
            "copy should have stopped short, wrote {} of {} bytes",
            copied,
            dat_bytes.len()
        );
    }

    // An optional sidecar copy from a peer that lacks the file must leave the
    // destination's own copy in place; one from a peer that has it replaces it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_optional_copy_keeps_destination_when_source_lacks_file() {
        let (source_service, source_tmp) = make_local_service_with_volume("optional_copy", None);
        let (port, _shutdown) = serve_source(source_service).await;
        let channel = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{}", port))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = volume_server_pb::volume_server_client::VolumeServerClient::new(channel);
        let request = |ext: &str| volume_server_pb::CopyFileRequest {
            volume_id: 1,
            ext: ext.to_string(),
            is_ec_volume: true,
            compaction_revision: u32::MAX,
            stop_offset: i64::MAX as u64,
            ignore_source_file_not_found: true,
            ..Default::default()
        };

        let dest_tmp = TempDir::new().unwrap();
        let dest = format!("{}/1.ecsum", dest_tmp.path().to_str().unwrap());
        std::fs::write(&dest, b"local sidecar").unwrap();

        let mut missing = client
            .copy_file(request(".ecsum"))
            .await
            .unwrap()
            .into_inner();
        let written = drain_optional_copy_to_file(&mut missing, &dest, ".ecsum")
            .await
            .unwrap();
        assert_eq!(written, 0);
        assert_eq!(std::fs::read(&dest).unwrap(), b"local sidecar");
        assert!(!std::path::Path::new(&format!("{}.copying", dest)).exists());

        std::fs::write(
            format!("{}/1.ecsum", source_tmp.path().to_str().unwrap()),
            b"peer sidecar",
        )
        .unwrap();
        let mut present = client
            .copy_file(request(".ecsum"))
            .await
            .unwrap()
            .into_inner();
        drain_optional_copy_to_file(&mut present, &dest, ".ecsum")
            .await
            .unwrap();
        assert_eq!(std::fs::read(&dest).unwrap(), b"peer sidecar");
    }

    // Missing-index recovery copies the peer's .vif the same way, so a peer
    // without one cannot truncate the local .vif that carries the EC ratio.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_index_recovery_vif_copy_keeps_local_vif_when_peer_lacks_it() {
        let (source_service, source_tmp) = make_local_service_with_volume("optional_vif", None);
        let source_vif = format!("{}/1.vif", source_tmp.path().to_str().unwrap());
        let _ = std::fs::remove_file(&source_vif);
        let (port, _shutdown) = serve_source(source_service).await;
        let channel = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{}", port))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = volume_server_pb::volume_server_client::VolumeServerClient::new(channel);
        let request = volume_server_pb::CopyFileRequest {
            volume_id: 1,
            ext: ".vif".to_string(),
            is_ec_volume: true,
            compaction_revision: u32::MAX,
            stop_offset: i64::MAX as u64,
            ignore_source_file_not_found: true,
            ..Default::default()
        };

        let dest_tmp = TempDir::new().unwrap();
        let dest = format!("{}/1.vif", dest_tmp.path().to_str().unwrap());
        std::fs::write(&dest, b"local vif").unwrap();

        let missing = client
            .copy_file(request.clone())
            .await
            .unwrap()
            .into_inner();
        crate::server::store_ec::drain_optional_copy_stream(missing, &dest)
            .await
            .unwrap();
        assert_eq!(std::fs::read(&dest).unwrap(), b"local vif");
        assert!(!std::path::Path::new(&format!("{}.copying", dest)).exists());

        std::fs::write(&source_vif, b"peer vif").unwrap();
        let present = client.copy_file(request).await.unwrap().into_inner();
        crate::server::store_ec::drain_optional_copy_stream(present, &dest)
            .await
            .unwrap();
        assert_eq!(std::fs::read(&dest).unwrap(), b"peer vif");
    }

    /// A CopyFile stream that delivers `frame` and then fails, or stalls
    /// forever when the second field is set.
    struct FailAfterFrame(Option<bytes::Bytes>, bool);

    impl http_body::Body for FailAfterFrame {
        type Data = bytes::Bytes;
        type Error = Status;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Result<http_body::Frame<bytes::Bytes>, Status>>> {
            match self.0.take() {
                Some(frame) => std::task::Poll::Ready(Some(Ok(http_body::Frame::data(frame)))),
                None if self.1 => std::task::Poll::Pending,
                None => std::task::Poll::Ready(Some(Err(Status::unavailable("source went away")))),
            }
        }
    }

    fn copy_stream_after_bytes(
        stall: bool,
    ) -> tonic::Streaming<volume_server_pb::CopyFileResponse> {
        let message = prost::Message::encode_to_vec(&volume_server_pb::CopyFileResponse {
            file_content: b"partial".to_vec(),
            modified_ts_ns: 1,
            ..Default::default()
        });
        let mut frame = vec![0u8];
        frame.extend_from_slice(&(message.len() as u32).to_be_bytes());
        frame.extend_from_slice(&message);
        tonic::Streaming::new_response(
            tonic_prost::ProstDecoder::<volume_server_pb::CopyFileResponse>::default(),
            FailAfterFrame(Some(frame.into()), stall),
            tonic::codegen::http::StatusCode::OK,
            None,
            None,
        )
    }

    // A stream that fails after sending bytes leaves the destination as it was
    // and removes the staged copy, on both optional-copy paths.
    #[tokio::test]
    async fn test_optional_copy_keeps_destination_when_stream_fails() {
        let dest_tmp = TempDir::new().unwrap();
        let dir = dest_tmp.path().to_str().unwrap();

        let ecsum = format!("{}/1.ecsum", dir);
        std::fs::write(&ecsum, b"local sidecar").unwrap();
        let mut stream = copy_stream_after_bytes(false);
        assert!(
            drain_optional_copy_to_file(&mut stream, &ecsum, ".ecsum")
                .await
                .is_err()
        );
        assert_eq!(std::fs::read(&ecsum).unwrap(), b"local sidecar");
        assert!(!std::path::Path::new(&format!("{}.copying", ecsum)).exists());

        let vif = format!("{}/1.vif", dir);
        std::fs::write(&vif, b"local vif").unwrap();
        assert!(
            crate::server::store_ec::drain_optional_copy_stream(
                copy_stream_after_bytes(false),
                &vif
            )
            .await
            .is_err()
        );
        assert_eq!(std::fs::read(&vif).unwrap(), b"local vif");
        assert!(!std::path::Path::new(&format!("{}.copying", vif)).exists());
    }

    /// Polls `copy` until `staging` exists, then drops it as a cancelled RPC
    /// would.
    async fn cancel_once_staged(copy: impl std::future::Future, staging: &str) {
        let staged = async {
            while !std::path::Path::new(staging).exists() {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        };
        tokio::select! {
            _ = copy => panic!("a stalled copy must not complete"),
            r = tokio::time::timeout(std::time::Duration::from_secs(5), staged) => {
                r.expect("staging file was not created")
            }
        }
    }

    // A copy dropped mid-stream, as when its RPC is cancelled, still removes
    // the staged copy and leaves the destination as it was.
    #[tokio::test]
    async fn test_optional_copy_removes_staging_when_cancelled() {
        let dest_tmp = TempDir::new().unwrap();
        let dir = dest_tmp.path().to_str().unwrap();

        let ecsum = format!("{}/1.ecsum", dir);
        let staging = format!("{}.copying", ecsum);
        std::fs::write(&ecsum, b"local sidecar").unwrap();
        let mut stream = copy_stream_after_bytes(true);
        cancel_once_staged(
            drain_optional_copy_to_file(&mut stream, &ecsum, ".ecsum"),
            &staging,
        )
        .await;
        assert_eq!(std::fs::read(&ecsum).unwrap(), b"local sidecar");
        assert!(!std::path::Path::new(&staging).exists());

        let vif = format!("{}/1.vif", dir);
        let staging = format!("{}.copying", vif);
        std::fs::write(&vif, b"local vif").unwrap();
        cancel_once_staged(
            crate::server::store_ec::drain_optional_copy_stream(
                copy_stream_after_bytes(true),
                &vif,
            ),
            &staging,
        )
        .await;
        assert_eq!(std::fs::read(&vif).unwrap(), b"local vif");
        assert!(!std::path::Path::new(&staging).exists());
    }

    // A copy that mounts and then fails validation (check_copy_counts) is
    // unmounted, not deleted. With a redb needle map the mount has already
    // built <idx base>.rdb; the failure cleanup must remove it with the other
    // partial files, or the next copy of the same volume to this server reuses
    // that stale index database.
    #[test]
    fn test_failed_copy_cleanup_removes_redb_index_left_by_mount() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let mut store = Store::new(NeedleMapKind::Redb);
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
        store
            .add_volume(VolumeId(1), DiskType::HardDrive, &VolumeSpec::default())
            .unwrap();
        // What the validation-failure branch does after mount_volume.
        store.unmount_volume(VolumeId(1)).unwrap();

        let base = crate::storage::volume::volume_file_name(dir, "", VolumeId(1));
        assert!(
            std::path::Path::new(&format!("{}.rdb", base)).exists(),
            "a redb mount must have created {}.rdb for this test to mean anything",
            base
        );
        std::fs::write(format!("{}.note", base), "copying from test").unwrap();

        let dest = CopyDestination {
            data_base_name: base.clone(),
            idx_base_name: base.clone(),
            has_remote_dat: false,
            loc_idx: 0,
            reserved_space: std::sync::atomic::AtomicU64::new(0),
            displaced_files: Vec::new(),
            replaced_access: None,
        };
        dest.remove_partial_files().unwrap();

        for ext in [".dat", ".idx", ".rdb", ".sdx", ".vif", ".note"] {
            assert!(
                !std::path::Path::new(&format!("{}{}", base, ext)).exists(),
                "failed copy cleanup left {}{} behind",
                base,
                ext
            );
        }
    }

    // destroy() keeps <base>.vif while a sealed .ecx shares it. The copy
    // cleanup runs after that delete and must not take the file back.
    #[test]
    fn test_copy_cleanup_keeps_vif_shared_with_ec_shards() {
        let tmp = TempDir::new().unwrap();
        let base = tmp.path().join("1").to_str().unwrap().to_string();
        std::fs::write(format!("{base}.vif"), b"volume-info").unwrap();
        std::fs::write(format!("{base}.ecx"), b"ec-index").unwrap();
        std::fs::write(format!("{base}.rdb"), b"stale").unwrap();

        let dest = CopyDestination {
            data_base_name: base.clone(),
            idx_base_name: base.clone(),
            has_remote_dat: false,
            loc_idx: 0,
            reserved_space: std::sync::atomic::AtomicU64::new(0),
            displaced_files: Vec::new(),
            replaced_access: None,
        };
        dest.remove_partial_files().unwrap();

        assert!(
            std::path::Path::new(&format!("{base}.vif")).exists(),
            "a sealed .ecx still needs the shared .vif"
        );
        assert!(std::path::Path::new(&format!("{base}.ecx")).exists());
        assert!(
            !std::path::Path::new(&format!("{base}.rdb")).exists(),
            "the stale index is still removed"
        );
    }

    // load() switches to an .idx that still sits beside the .dat, even when
    // --dir.idx names another directory, and then trusts the .rdb next to it.
    #[test]
    fn test_copy_cleanup_removes_index_left_beside_the_dat() {
        let tmp = TempDir::new().unwrap();
        let data_dir = tmp.path().join("data");
        let idx_dir = tmp.path().join("idx");
        std::fs::create_dir(&data_dir).unwrap();
        std::fs::create_dir(&idx_dir).unwrap();
        let data = data_dir.join("1").to_str().unwrap().to_string();
        let idx = idx_dir.join("1").to_str().unwrap().to_string();
        for base in [&data, &idx] {
            for ext in [".idx", ".rdb", ".sdx"] {
                std::fs::write(format!("{base}{ext}"), b"stale").unwrap();
            }
        }
        // The index directory may be another location's data directory.
        std::fs::write(format!("{data}.dat"), b"this-copy").unwrap();
        std::fs::write(format!("{data}.note"), b"copying").unwrap();
        std::fs::write(format!("{idx}.dat"), b"other-location").unwrap();
        std::fs::write(format!("{idx}.note"), b"other-note").unwrap();

        let dest = CopyDestination {
            data_base_name: data.clone(),
            idx_base_name: idx.clone(),
            has_remote_dat: false,
            loc_idx: 0,
            reserved_space: std::sync::atomic::AtomicU64::new(0),
            displaced_files: Vec::new(),
            replaced_access: None,
        };
        dest.remove_partial_files().unwrap();

        for base in [&data, &idx] {
            for ext in [".idx", ".rdb", ".sdx"] {
                assert!(
                    !std::path::Path::new(&format!("{base}{ext}")).exists(),
                    "cleanup left {base}{ext} behind"
                );
            }
        }
        assert!(
            !std::path::Path::new(&format!("{data}.dat")).exists(),
            "the copy's own .dat must be removed"
        );
        assert!(!std::path::Path::new(&format!("{data}.note")).exists());
        assert!(
            std::path::Path::new(&format!("{idx}.dat")).exists(),
            "a .dat in the index directory belongs to another location"
        );
        assert!(std::path::Path::new(&format!("{idx}.note")).exists());
    }

    // The store delete only covers a mounted replica, so files of an
    // unmounted one at the destination basenames are displaced before the
    // pre-copy clear; a failed copy must put them back.
    #[test]
    fn test_failed_copy_restores_displaced_files() {
        let tmp = TempDir::new().unwrap();
        let base = tmp.path().join("1").to_str().unwrap().to_string();
        for ext in [".dat", ".idx", ".vif", ".rdb", ".sdx", ".unavailable"] {
            std::fs::write(format!("{base}{ext}"), b"replica").unwrap();
        }
        std::fs::write(format!("{base}.note"), b"stale marker").unwrap();

        let mut dest = CopyDestination {
            data_base_name: base.clone(),
            idx_base_name: base.clone(),
            has_remote_dat: false,
            loc_idx: 0,
            reserved_space: std::sync::atomic::AtomicU64::new(0),
            displaced_files: Vec::new(),
            replaced_access: None,
        };
        dest.displace_existing_files().unwrap();

        for ext in [".dat", ".idx", ".vif", ".rdb", ".sdx", ".unavailable", ".note"] {
            assert!(
                !std::path::Path::new(&format!("{base}{ext}")).exists(),
                "displacement left {base}{ext} behind"
            );
        }
        // The copy lands its own file, then fails before the swap.
        std::fs::write(format!("{base}.dat"), b"copy").unwrap();
        dest.remove_partial_files().unwrap();
        dest.restore_displaced_files();

        for ext in [".dat", ".idx", ".vif", ".rdb", ".sdx", ".unavailable"] {
            let path = format!("{base}{ext}");
            assert_eq!(
                std::fs::read(&path).unwrap(),
                b"replica",
                "the displaced {ext} was not restored"
            );
        }
        assert_eq!(
            std::fs::read(format!("{base}.note")).unwrap(),
            b"stale marker",
            "the .note the restored set arrived with goes back with it"
        );
        assert!(
            std::fs::read_dir(tmp.path().join("copying"))
                .map(|mut d| d.next().is_none())
                .unwrap_or(true),
            "no backups may survive the restore"
        );
    }

    // When the partial cleanup cannot take every file the copy landed, the
    // restore still puts the displaced set back whole: a surviving partial is
    // removed for the backup, not the other way around.
    #[test]
    fn test_failed_copy_restore_replaces_a_surviving_partial() {
        let tmp = TempDir::new().unwrap();
        let base = tmp.path().join("1").to_str().unwrap().to_string();
        for ext in [".dat", ".idx"] {
            std::fs::write(format!("{base}{ext}"), b"replica").unwrap();
        }

        let mut dest = CopyDestination {
            data_base_name: base.clone(),
            idx_base_name: base.clone(),
            has_remote_dat: false,
            loc_idx: 0,
            reserved_space: std::sync::atomic::AtomicU64::new(0),
            displaced_files: Vec::new(),
            replaced_access: None,
        };
        dest.displace_existing_files().unwrap();

        std::fs::write(format!("{base}.idx"), b"copy").unwrap();
        dest.restore_displaced_files();

        for ext in [".dat", ".idx"] {
            assert_eq!(
                std::fs::read(format!("{base}{ext}")).unwrap(),
                b"replica",
                "a surviving partial {ext} replaced the restored file"
            );
        }
        assert!(
            std::fs::read_dir(tmp.path().join("copying"))
                .map(|mut d| d.next().is_none())
                .unwrap_or(true),
            "no backups may survive the restore"
        );
    }

    // A write_note that dies mid-write leaves a marker behind; the restore
    // must take it off or the load scan deletes the restored replica as an
    // unfinished copy.
    #[test]
    fn test_failed_note_write_leaves_no_marker_on_restore() {
        let tmp = TempDir::new().unwrap();
        let base = tmp.path().join("1").to_str().unwrap().to_string();
        for ext in [".dat", ".idx"] {
            std::fs::write(format!("{base}{ext}"), b"replica").unwrap();
        }

        let mut dest = CopyDestination {
            data_base_name: base.clone(),
            idx_base_name: base.clone(),
            has_remote_dat: false,
            loc_idx: 0,
            reserved_space: std::sync::atomic::AtomicU64::new(0),
            displaced_files: Vec::new(),
            replaced_access: None,
        };
        dest.displace_existing_files().unwrap();

        std::fs::write(dest.note_path(), b"").unwrap();
        let _ = std::fs::remove_file(dest.note_path());
        dest.restore_displaced_files();

        assert!(
            !std::path::Path::new(&format!("{base}.note")).exists(),
            "the failed copy's .note must not outlive the restore"
        );
        for ext in [".dat", ".idx"] {
            assert_eq!(
                std::fs::read(format!("{base}{ext}")).unwrap(),
                b"replica",
                "the displaced {ext} was not restored"
            );
        }
    }

    // /proc/self/mem opens but cannot be read at offset 0, so the copy fails
    // with the backup already created.
    #[cfg(target_os = "linux")]
    #[test]
    fn test_failed_shared_vif_backup_leaves_no_partial() {
        let tmp = TempDir::new().unwrap();
        let base = tmp.path().join("1").to_str().unwrap().to_string();
        std::os::unix::fs::symlink("/proc/self/mem", format!("{base}.vif")).unwrap();
        std::fs::write(format!("{base}.ecx"), b"ec-index").unwrap();
        let copying = tmp.path().join("copying");
        std::fs::create_dir(&copying).unwrap();
        std::fs::write(copying.join("replaced_1.vif"), b"earlier").unwrap();

        let mut dest = CopyDestination {
            data_base_name: base.clone(),
            idx_base_name: base.clone(),
            has_remote_dat: false,
            loc_idx: 0,
            reserved_space: std::sync::atomic::AtomicU64::new(0),
            displaced_files: Vec::new(),
            replaced_access: None,
        };
        dest.displace_existing_files().unwrap_err();
        dest.restore_displaced_files();

        let backups: Vec<_> = std::fs::read_dir(&copying)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(backups, ["replaced_1.vif"], "only the earlier backup stays");
        assert!(
            std::path::Path::new(&format!("{base}.vif"))
                .symlink_metadata()
                .is_ok(),
            "the EC volume keeps its .vif"
        );
    }

    // A .vif shared with a sealed .ecx stays in place for the EC volume, but
    // the copy truncates it in place — so its content is still backed up and
    // a failed copy puts the original back.
    #[test]
    fn test_failed_copy_restores_vif_shared_with_ec_shards() {
        let tmp = TempDir::new().unwrap();
        let base = tmp.path().join("1").to_str().unwrap().to_string();
        std::fs::write(format!("{base}.vif"), b"shared-settings").unwrap();
        std::fs::write(format!("{base}.ecx"), b"ec-index").unwrap();

        let mut dest = CopyDestination {
            data_base_name: base.clone(),
            idx_base_name: base.clone(),
            has_remote_dat: false,
            loc_idx: 0,
            reserved_space: std::sync::atomic::AtomicU64::new(0),
            displaced_files: Vec::new(),
            replaced_access: None,
        };
        dest.displace_existing_files().unwrap();

        assert_eq!(
            std::fs::read(format!("{base}.vif")).unwrap(),
            b"shared-settings",
            "the EC volume keeps its .vif during the copy"
        );
        // The incoming copy truncates the shared .vif, then fails.
        std::fs::write(format!("{base}.vif"), b"incoming").unwrap();
        dest.remove_partial_files().unwrap();
        dest.restore_displaced_files();

        assert_eq!(
            std::fs::read(format!("{base}.vif")).unwrap(),
            b"shared-settings",
            "the shared .vif must come back with its original content"
        );
        assert!(
            std::fs::read_dir(tmp.path().join("copying"))
                .map(|mut d| d.next().is_none())
                .unwrap_or(true),
            "no backups may survive the restore"
        );
    }

    // A .rdb that survives an earlier copy attempt was built against a
    // different .idx generation: after a compaction on the source its recorded
    // offsets no longer fit the .idx this copy writes. The destination's
    // pre-write cleanup must clear it, so the mount rebuilds the index instead
    // of replaying stale entries.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_volume_copy_rebuilds_a_stale_redb_index() {
        let (source_service, _source_tmp, _dat_bytes) = make_local_service_with_large_volume();
        let (port, _shutdown) = serve_source(source_service).await;

        let (dest_service, dest_tmp) =
            make_local_service_with_volume_and_trust("", None, true, NeedleMapKind::Redb);
        {
            let mut store = dest_service.state.store.write().unwrap();
            store
                .delete_volume(VolumeId(1), false, false, false)
                .unwrap();
            for loc in &store.locations {
                loc.check_disk_space();
            }
        }

        // Stand in for an orphaned index database: a valid .rdb that maps
        // needle 11 to an offset past the end of the copied .dat.
        let dir = dest_tmp.path().to_str().unwrap();
        let base = crate::storage::volume::volume_file_name(dir, "", VolumeId(1));
        let mut stale_idx = Vec::new();
        let mut entry = [0u8; NEEDLE_MAP_ENTRY_SIZE];
        idx_entry_to_bytes(
            &mut entry,
            NeedleId(11),
            Offset::from_actual_offset(64 * 1024 * 1024),
            Size(4),
        );
        stale_idx.extend_from_slice(&entry);
        let stale = crate::storage::needle_map::RedbNeedleMap::load_from_idx(
            &format!("{}.rdb", base),
            &mut std::io::Cursor::new(&stale_idx),
            Version(3),
            NeedleMapKind::Redb.redb_cache_bytes(),
        )
        .unwrap();
        drop(stale);

        run_volume_copy(&dest_service, port)
            .await
            .expect("a leftover .rdb must not fail the copy");

        let store = dest_service.state.store.read().unwrap();
        let (_, vol) = store
            .find_volume(VolumeId(1))
            .expect("the copied replica must stay mounted");
        let mut n = Needle {
            id: NeedleId(11),
            ..Needle::default()
        };
        vol.read_needle(&mut n)
            .expect("a reused stale .rdb resolves needle 11 to a dead offset");
        assert_eq!(n.data, b"ec-generate");
    }

    // An abandoned VolumeCopy must leave nothing behind: no mounted volume (its
    // index cache would be held for the life of the process, and under
    // replication=000 the cluster would carry one volume id on two writable
    // servers), and none of the partial files or the .note, which fails the
    // volume load on the next restart.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_volume_copy_cancelled_by_caller_mounts_nothing_and_cleans_up() {
        let (source_service, _source_tmp, _dat_bytes) = make_local_service_with_large_volume();
        let (port, _shutdown) = serve_source(source_service).await;

        let (dest_service, dest_tmp) = make_local_service_with_volume("", None);
        {
            let mut store = dest_service.state.store.write().unwrap();
            store
                .delete_volume(VolumeId(1), false, false, false)
                .unwrap();
            // available_space is filled in by the periodic disk check, which
            // does not run in a unit test; without it VolumeCopy finds no
            // location with room and never gets as far as copying.
            for loc in &store.locations {
                loc.check_disk_space();
            }
        }
        let dest_dir = dest_tmp.path().to_str().unwrap().to_string();
        let dest_file = |ext: &str| format!("{}/1{}", dest_dir, ext);
        assert!(
            !std::path::Path::new(&dest_file(".dat")).exists(),
            "destination must start without the volume for this test to mean anything"
        );

        let response = dest_service
            .volume_copy(Request::new(volume_server_pb::VolumeCopyRequest {
                volume_id: 1,
                collection: String::new(),
                source_data_node: format!("127.0.0.1:1.{}", port),
                disk_type: String::new(),
                io_byte_per_second: 0,
                replication: String::new(),
                ttl: String::new(),
            }))
            .await
            .unwrap();

        // The caller hangs up. Dropping the response drops the receiving half of
        // the channel, which is all a cancelled RPC amounts to on this side.
        drop(response);

        // Give the copy longer than it would need to finish, and hold it to the
        // assertion throughout rather than only at the end.
        for _ in 0..100 {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            let store = dest_service.state.store.read().unwrap();
            assert!(
                store.find_volume(VolumeId(1)).is_none(),
                "destination mounted a volume whose copy was abandoned"
            );
        }

        for ext in [".dat", ".idx", ".vif", ".note"] {
            assert!(
                !std::path::Path::new(&dest_file(ext)).exists(),
                "abandoned copy left {} behind",
                dest_file(ext)
            );
        }
    }

    // If the caller departs in the narrow window between the pre-mount
    // is_closed() check and the final tx.send, the volume is already mounted
    // when the send fails. The task must roll back that mount — not just unlink
    // the files — or the destination carries the volume's index cache for the
    // life of the process.
    //
    // Reaching that window black-box needs a seam. The one the code already
    // offers is the store write lock: the test takes it immediately after
    // volume_copy returns, so the spawned task runs the copy to completion with
    // the caller still attached, passes the pre-mount is_closed() check, then
    // parks entering the mount block (state.store.write() blocks on the test's
    // guard). The test then drops the response — the caller is gone — and
    // releases the guard. The task acquires the lock, mounts, fails the final
    // tx.send (receiver dropped), and must roll back via the error branch's
    // delete_volume. Without the lock seam the task sees is_closed() at its
    // very first check and returns before mount_volume, exercising the wrong
    // path — the test would be green for the wrong reason.
    /// ReceiveFile had no test at all, which is how a `write()` whose short
    /// return was counted as success survived. This drives the real streaming
    /// handler over a real connection with chunks that do not divide evenly,
    /// and checks the bytes on disk rather than just the reported count -- a
    /// dropped or reordered chunk changes the file even when `bytes_written`
    /// still adds up.
    #[tokio::test]
    async fn receive_file_writes_every_chunk_and_reports_the_full_length() {
        let (service, tmp) = make_local_service_with_volume("", None);
        let dir = tmp.path().to_str().unwrap().to_string();
        let (port, _shutdown) = serve_source(service).await;

        let mut client = volume_server_pb::volume_server_client::VolumeServerClient::connect(
            format!("http://127.0.0.1:{}", port),
        )
        .await
        .unwrap();

        // Deliberately ragged chunk sizes, and a payload whose bytes are
        // position-dependent so any shift is visible.
        let payload: Vec<u8> = (0..70_001u32).map(|i| (i % 251) as u8).collect();
        let mut messages = vec![volume_server_pb::ReceiveFileRequest {
            data: Some(volume_server_pb::receive_file_request::Data::Info(
                volume_server_pb::ReceiveFileInfo {
                    volume_id: 1,
                    ext: ".recvtest".to_string(),
                    collection: String::new(),
                    is_ec_volume: false,
                    shard_id: 0,
                    file_size: payload.len() as u64,
                    disk_type: String::new(),
                    disk_id: 0,
                },
            )),
        }];
        for chunk in payload.chunks(7_777) {
            messages.push(volume_server_pb::ReceiveFileRequest {
                data: Some(volume_server_pb::receive_file_request::Data::FileContent(
                    chunk.to_vec(),
                )),
            });
        }

        let response = client
            .receive_file(tokio_stream::iter(messages))
            .await
            .unwrap()
            .into_inner();

        assert_eq!(response.error, "", "ReceiveFile reported an error");
        assert_eq!(
            response.bytes_written,
            payload.len() as u64,
            "bytes_written must cover the whole payload"
        );

        let written = std::fs::read(format!("{}/1.recvtest", dir)).unwrap();
        assert_eq!(
            written.len(),
            payload.len(),
            "file on disk is a different length than the payload"
        );
        assert_eq!(written, payload, "file on disk does not match the payload");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn receive_file_stages_ec_shard_until_complete() {
        for cut in [false, true] {
            let (service, tmp) = make_local_service_with_volume("", None);
            let dir = tmp.path().to_str().unwrap().to_string();
            let (port, _shutdown) = serve_source(service).await;
            let final_path = format!("{}/6.ec03", dir);
            // volume_ec_shards_copy stages the same shard at <final>.copying.
            let other_staging = b"another writer's staging".to_vec();
            std::fs::write(format!("{}.copying", final_path), &other_staging).unwrap();
            let first = vec![1u8; 64 * 1024];
            let second = vec![2u8; 100];

            let mut client = volume_server_pb::volume_server_client::VolumeServerClient::connect(
                format!("http://127.0.0.1:{}", port),
            )
            .await
            .unwrap();
            let (tx, rx) = tokio::sync::mpsc::channel(4);
            let call = tokio::spawn(async move {
                client
                    .receive_file(tokio_stream::wrappers::ReceiverStream::new(rx))
                    .await
            });
            let send = |data| volume_server_pb::ReceiveFileRequest { data: Some(data) };
            tx.send(send(volume_server_pb::receive_file_request::Data::Info(
                volume_server_pb::ReceiveFileInfo {
                    volume_id: 6,
                    ext: ".ec03".to_string(),
                    is_ec_volume: true,
                    shard_id: 3,
                    file_size: (first.len() + second.len()) as u64,
                    ..Default::default()
                },
            )))
            .await
            .unwrap();
            tx.send(send(
                volume_server_pb::receive_file_request::Data::FileContent(first.clone()),
            ))
            .await
            .unwrap();

            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while staged_receives(&final_path)
                .first()
                .and_then(|p| std::fs::metadata(p).ok())
                .map_or(0, |m| m.len())
                < first.len() as u64
            {
                assert!(
                    std::time::Instant::now() < deadline,
                    "first chunk never reached the staged file"
                );
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            assert!(
                !std::path::Path::new(&final_path).exists(),
                "shard exists at its final name mid-stream"
            );

            if cut {
                tx.send(volume_server_pb::ReceiveFileRequest { data: None })
                    .await
                    .unwrap();
            } else {
                tx.send(send(
                    volume_server_pb::receive_file_request::Data::FileContent(second.clone()),
                ))
                .await
                .unwrap();
            }
            drop(tx);
            let response = call.await.unwrap().unwrap().into_inner();
            assert_eq!(
                staged_receives(&final_path),
                Vec::<String>::new(),
                "staged file left behind"
            );
            assert_eq!(
                std::fs::read(format!("{}.copying", final_path)).unwrap(),
                other_staging,
                "another writer's staging file changed"
            );
            if cut {
                assert_ne!(response.error, "", "a broken stream reported success");
                assert!(
                    !std::path::Path::new(&final_path).exists(),
                    "a broken stream left a shard at its final name"
                );
            } else {
                assert_eq!(response.error, "", "ReceiveFile reported an error");
                let mut want = first;
                want.extend_from_slice(&second);
                assert_eq!(std::fs::read(&final_path).unwrap(), want);
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn receive_file_rejects_a_second_info() {
        let (service, tmp) = make_local_service_with_volume("", None);
        let dir = tmp.path().to_str().unwrap().to_string();
        let (port, _shutdown) = serve_source(service).await;
        let mut client = volume_server_pb::volume_server_client::VolumeServerClient::connect(
            format!("http://127.0.0.1:{}", port),
        )
        .await
        .unwrap();
        let info = |ext: &str| volume_server_pb::ReceiveFileRequest {
            data: Some(volume_server_pb::receive_file_request::Data::Info(
                volume_server_pb::ReceiveFileInfo {
                    volume_id: 6,
                    ext: ext.to_string(),
                    is_ec_volume: true,
                    ..Default::default()
                },
            )),
        };
        let content = |b: &[u8]| volume_server_pb::ReceiveFileRequest {
            data: Some(volume_server_pb::receive_file_request::Data::FileContent(
                b.to_vec(),
            )),
        };
        let reqs = vec![
            info(".ec03"),
            content(b"shard"),
            info(".ecj"),
            content(b"journal"),
        ];
        let response = client
            .receive_file(tokio_stream::iter(reqs))
            .await
            .unwrap()
            .into_inner();
        assert_ne!(response.error, "", "a second info was accepted");
        assert_eq!(
            staged_receives(&format!("{}/6.ec03", dir)),
            Vec::<String>::new()
        );
        for p in ["6.ec03", "6.ecj"] {
            assert!(
                !std::path::Path::new(&format!("{}/{}", dir, p)).exists(),
                "{} left behind",
                p
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn receive_file_reclaims_only_abandoned_staged_copies() {
        let (service, tmp) = make_local_service_with_volume("", None);
        let dir = tmp.path().to_str().unwrap().to_string();
        let (port, _shutdown) = serve_source(service).await;
        let final_path = format!("{}/6.ec03", dir);
        let abandoned = format!(
            "{}.{}.copying",
            final_path,
            RECEIVE_FILE_SEQ.fetch_add(1, Ordering::Relaxed) + 1
        );
        std::fs::write(&abandoned, b"interrupted receive").unwrap();
        let mut client = volume_server_pb::volume_server_client::VolumeServerClient::connect(
            format!("http://127.0.0.1:{}", port),
        )
        .await
        .unwrap();
        let info = || volume_server_pb::ReceiveFileRequest {
            data: Some(volume_server_pb::receive_file_request::Data::Info(
                volume_server_pb::ReceiveFileInfo {
                    volume_id: 6,
                    ext: ".ec03".to_string(),
                    is_ec_volume: true,
                    shard_id: 3,
                    ..Default::default()
                },
            )),
        };
        let content = |b: &[u8]| volume_server_pb::ReceiveFileRequest {
            data: Some(volume_server_pb::receive_file_request::Data::FileContent(
                b.to_vec(),
            )),
        };

        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let outer = tokio::spawn({
            let mut client = client.clone();
            async move {
                client
                    .receive_file(tokio_stream::wrappers::ReceiverStream::new(rx))
                    .await
            }
        });
        tx.send(info()).await.unwrap();
        tx.send(content(b"outer")).await.unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let live = loop {
            let staged = staged_receives(&final_path);
            if staged.len() == 1 && staged[0] != abandoned {
                break staged[0].clone();
            }
            assert!(
                std::time::Instant::now() < deadline,
                "staged files after the first info: {:?}",
                staged
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        };

        let inner = client
            .receive_file(tokio_stream::iter(vec![info(), content(b"inner")]))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(inner.error, "", "second receive failed");
        assert!(
            std::path::Path::new(&live).exists(),
            "a concurrent receive removed a live staged copy"
        );

        drop(tx);
        let response = outer.await.unwrap().unwrap().into_inner();
        assert_eq!(response.error, "", "receive failed");
        assert_eq!(std::fs::read(&final_path).unwrap(), b"outer");
        assert_eq!(staged_receives(&final_path), Vec::<String>::new());
    }

    // tonic drops the handler future when the client cancels; the staged copy
    // must still go.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn receive_file_cancelled_mid_stream_removes_staged_copy() {
        let (service, tmp) = make_local_service_with_volume("", None);
        let final_path = format!("{}/6.ec03", tmp.path().to_str().unwrap());
        let mut body = Vec::new();
        for data in [
            volume_server_pb::receive_file_request::Data::Info(volume_server_pb::ReceiveFileInfo {
                volume_id: 6,
                ext: ".ec03".to_string(),
                is_ec_volume: true,
                shard_id: 3,
                ..Default::default()
            }),
            volume_server_pb::receive_file_request::Data::FileContent(vec![1u8; 64 * 1024]),
        ] {
            let message = prost::Message::encode_to_vec(&volume_server_pb::ReceiveFileRequest {
                data: Some(data),
            });
            body.push(0u8);
            body.extend_from_slice(&(message.len() as u32).to_be_bytes());
            body.extend_from_slice(&message);
        }
        let stream = tonic::Streaming::new_request(
            tonic_prost::ProstDecoder::<volume_server_pb::ReceiveFileRequest>::default(),
            FailAfterFrame(Some(body.into()), true),
            None,
            None,
        );
        let call = tokio::spawn(async move { service.receive_file(Request::new(stream)).await });

        // The chunk lands only once the handler holds the staging guard; the
        // copy alone can exist while the blocking task still owns it.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !staged_receives(&final_path)
            .iter()
            .any(|p| std::fs::metadata(p).is_ok_and(|m| m.len() == 64 * 1024))
        {
            assert!(
                std::time::Instant::now() < deadline,
                "receive never wrote the chunk to its staged copy"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        call.abort();
        assert!(call.await.unwrap_err().is_cancelled());
        assert_eq!(staged_receives(&final_path), Vec::<String>::new());
        assert!(!std::path::Path::new(&final_path).exists());
    }

    // A cancel can also land while the staged copy is still being created on
    // the blocking pool. With one blocking thread, a held task queues that
    // work behind it: first before the receive starts staging, then right
    // after its staging guard exists.
    #[test]
    fn receive_file_cancelled_while_staging_removes_staged_copy() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        rt.block_on(async {
            for hold_before_receive in [true, false] {
                let (service, tmp) = make_local_service_with_volume("", None);
                let final_path = format!("{}/6.ec03", tmp.path().to_str().unwrap());
                let staging_registered = || {
                    receiving_ec_files()
                        .iter()
                        .any(|s| s.starts_with(&format!("{}.", final_path)))
                };
                let message =
                    prost::Message::encode_to_vec(&volume_server_pb::ReceiveFileRequest {
                        data: Some(volume_server_pb::receive_file_request::Data::Info(
                            volume_server_pb::ReceiveFileInfo {
                                volume_id: 6,
                                ext: ".ec03".to_string(),
                                is_ec_volume: true,
                                shard_id: 3,
                                ..Default::default()
                            },
                        )),
                    });
                let mut body = vec![0u8];
                body.extend_from_slice(&(message.len() as u32).to_be_bytes());
                body.extend_from_slice(&message);
                let stream = tonic::Streaming::new_request(
                    tonic_prost::ProstDecoder::<volume_server_pb::ReceiveFileRequest>::default(),
                    FailAfterFrame(Some(body.into()), true),
                    None,
                    None,
                );

                let (release, held) = std::sync::mpsc::channel::<()>();
                let (started, holding) = tokio::sync::oneshot::channel::<()>();
                let hold = move || {
                    let _ = started.send(());
                    let _ = held.recv();
                };
                let receive = move || {
                    tokio::spawn(async move { service.receive_file(Request::new(stream)).await })
                };
                let (holder, call) = if hold_before_receive {
                    let holder = tokio::task::spawn_blocking(hold);
                    holding.await.unwrap();
                    (holder, receive())
                } else {
                    let call = receive();
                    while !staging_registered() {
                        tokio::task::yield_now().await;
                    }
                    let holder = tokio::task::spawn_blocking(hold);
                    holding.await.unwrap();
                    (holder, call)
                };
                for _ in 0..8 {
                    tokio::task::yield_now().await;
                }
                call.abort();
                assert!(call.await.unwrap_err().is_cancelled());

                release.send(()).unwrap();
                holder.await.unwrap();
                tokio::task::spawn_blocking(|| ()).await.unwrap();
                assert_eq!(staged_receives(&final_path), Vec::<String>::new());
                assert!(!staging_registered());
                assert!(!std::path::Path::new(&final_path).exists());
            }
        });
    }

    #[tokio::test]
    async fn receive_file_refuses_live_files_of_a_mounted_volume() {
        let (service, tmp) = make_local_service_with_volume("", None);
        let dir = tmp.path().to_path_buf();
        let (port, _shutdown) = serve_source(service).await;
        let mut client = volume_server_pb::volume_server_client::VolumeServerClient::connect(
            format!("http://127.0.0.1:{}", port),
        )
        .await
        .unwrap();

        for ext in [
            ".dat",
            ".idx",
            ".vif",
            ".sdx",
            ".ldb",
            ".rdb",
            ".cpd",
            ".cpx",
            ".cpc",
            ".cpldb",
            ".note",
            ".unavailable",
            ".ecx",
            ".ec00",
            ".DAT",
        ] {
            let path = dir.join(format!("1{ext}"));
            let before = std::fs::read(&path).ok();
            // a disk_type asks for a staged new volume, which this one is not
            for disk_type in ["", "hdd"] {
                let messages = vec![
                    volume_server_pb::ReceiveFileRequest {
                        data: Some(volume_server_pb::receive_file_request::Data::Info(
                            volume_server_pb::ReceiveFileInfo {
                                volume_id: 1,
                                ext: ext.to_string(),
                                disk_type: disk_type.to_string(),
                                ..Default::default()
                            },
                        )),
                    },
                    volume_server_pb::ReceiveFileRequest {
                        data: Some(volume_server_pb::receive_file_request::Data::FileContent(
                            b"overwritten".to_vec(),
                        )),
                    },
                ];
                let response = client
                    .receive_file(tokio_stream::iter(messages))
                    .await
                    .unwrap()
                    .into_inner();
                assert!(
                    response.error.contains("volume 1 is mounted"),
                    "{ext} accepted: {response:?}"
                );
                assert_eq!(std::fs::read(&path).ok(), before, "{ext} changed on disk");
            }
        }
        assert!(!std::fs::read(dir.join("1.dat")).unwrap().is_empty());
    }

    /// The `<final>.<seq>.copying` files receive_file staged for `final`.
    fn staged_receives(final_path: &str) -> Vec<String> {
        let path = std::path::Path::new(final_path);
        let prefix = format!("{}.", path.file_name().unwrap().to_str().unwrap());
        let mut staged: Vec<String> = std::fs::read_dir(path.parent().unwrap())
            .unwrap()
            .filter_map(|e| e.unwrap().file_name().into_string().ok())
            .filter_map(|n| {
                let seq = n
                    .strip_prefix(&prefix)
                    .and_then(|rest| rest.strip_suffix(".copying"))?;
                (!seq.is_empty() && seq.bytes().all(|b| b.is_ascii_digit()))
                    .then(|| format!("{}.{}.copying", final_path, seq))
            })
            .collect();
        staged.sort();
        staged
    }

    /// A volume that mounts on a journal ReceiveFile is still writing must not
    /// compact it: the rest of the stream would land in the replaced inode and
    /// be gone at the next mount.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn receive_file_ecj_stream_blocks_mount_compaction() {
        let (service, tmp) = make_local_service_with_volume("", None);
        let dir = tmp.path().to_str().unwrap().to_string();
        let (port, _shutdown) = serve_source(service).await;
        // An empty index is enough to mount; the store never sees this volume,
        // so ReceiveFile's mounted check lets the .ecj through.
        std::fs::write(format!("{}/4.ecx", dir), b"").unwrap();
        let ecj_path = format!("{}/4.ecj", dir);

        // A bloated prefix (100 ids, 4096 times over) the mount would compact,
        // then an id only the second chunk carries.
        let mut one = vec![0u8; 100 * NEEDLE_ID_SIZE];
        for (i, entry) in one.chunks_exact_mut(NEEDLE_ID_SIZE).enumerate() {
            NeedleId(1000 + i as u64).to_bytes(entry);
        }
        let bloated = one.repeat(4096);
        let mut tail = vec![0u8; NEEDLE_ID_SIZE];
        NeedleId(5000).to_bytes(&mut tail);

        let mut client = volume_server_pb::volume_server_client::VolumeServerClient::connect(
            format!("http://127.0.0.1:{}", port),
        )
        .await
        .unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let call = tokio::spawn(async move {
            client
                .receive_file(tokio_stream::wrappers::ReceiverStream::new(rx))
                .await
        });
        let send = |data| volume_server_pb::ReceiveFileRequest { data: Some(data) };
        tx.send(send(volume_server_pb::receive_file_request::Data::Info(
            volume_server_pb::ReceiveFileInfo {
                volume_id: 4,
                ext: ".ecj".to_string(),
                is_ec_volume: true,
                file_size: (bloated.len() + tail.len()) as u64,
                ..Default::default()
            },
        )))
        .await
        .unwrap();
        tx.send(send(
            volume_server_pb::receive_file_request::Data::FileContent(bloated.clone()),
        ))
        .await
        .unwrap();

        // Mount once the first chunk is on disk and before the second is sent.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while std::fs::metadata(&ecj_path).map_or(0, |m| m.len()) < bloated.len() as u64 {
            assert!(
                std::time::Instant::now() < deadline,
                "first chunk never reached disk"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let mount_dir = dir.clone();
        let mounted = tokio::task::spawn_blocking(move || {
            crate::storage::erasure_coding::ec_volume::EcVolume::new(
                &mount_dir,
                &mount_dir,
                "",
                VolumeId(4),
            )
        })
        .await
        .unwrap()
        .expect("mount during the stream");

        tx.send(send(
            volume_server_pb::receive_file_request::Data::FileContent(tail.clone()),
        ))
        .await
        .unwrap();
        drop(tx);
        let response = call.await.unwrap().unwrap().into_inner();
        assert_eq!(response.error, "", "ReceiveFile reported an error");
        drop(mounted);

        let mut want = bloated;
        want.extend_from_slice(&tail);
        let got = std::fs::read(&ecj_path).unwrap();
        assert_eq!(
            got.len(),
            want.len(),
            "journal on disk is not what the stream sent"
        );
        assert!(got == want, "journal on disk is not what the stream sent");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[expect(
        clippy::await_holding_lock,
        clippy::readonly_write_lock,
        reason = "the store write guard is a barrier that parks the copy task at the mount block"
    )]
    async fn test_volume_copy_after_mount_cancellation_rolls_back_mount() {
        let (source_service, _source_tmp, _dat_bytes) = make_local_service_with_large_volume();
        let (port, _shutdown) = serve_source(source_service).await;

        let (dest_service, dest_tmp) = make_local_service_with_volume("", None);
        {
            let mut store = dest_service.state.store.write().unwrap();
            store
                .delete_volume(VolumeId(1), false, false, false)
                .unwrap();
            for loc in &store.locations {
                loc.check_disk_space();
            }
        }
        let dest_dir = dest_tmp.path().to_str().unwrap().to_string();
        let dest_file = |ext: &str| format!("{}/1{}", dest_dir, ext);

        let response = dest_service
            .volume_copy(Request::new(volume_server_pb::VolumeCopyRequest {
                volume_id: 1,
                collection: String::new(),
                source_data_node: format!("127.0.0.1:1.{}", port),
                disk_type: String::new(),
                io_byte_per_second: 0,
                replication: String::new(),
                ttl: String::new(),
            }))
            .await
            .unwrap();

        // Hold the store write lock so the task parks at the mount block after
        // completing the copy and passing the pre-mount is_closed() check.
        let store_guard = dest_service.state.store.write().unwrap();

        // Give the copy time to complete and the task to reach the mount block.
        // The 5 MB fixture copies in well under a second on a local loopback
        // gRPC connection; 2 s is generous and keeps the test fast.
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;

        // The caller hangs up while the task is parked at the mount block.
        drop(response);

        // Release the store lock so the task can enter the mount block, mount,
        // fail the final send, and roll back.
        drop(store_guard);

        // Wait for the rollback to finish.
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;

        let store = dest_service.state.store.read().unwrap();
        assert!(
            store.find_volume(VolumeId(1)).is_none(),
            "destination still holds a mounted volume after after-mount cancellation"
        );
        drop(store);

        for ext in [".dat", ".idx", ".vif", ".note"] {
            assert!(
                !std::path::Path::new(&dest_file(ext)).exists(),
                "abandoned copy left {} behind",
                dest_file(ext)
            );
        }
    }

    /// Run a VolumeCopy of volume 1 from `port` to completion and return its
    /// terminal result: the final response, or the error that ended the copy.
    async fn run_volume_copy(
        dest: &VolumeGrpcService,
        port: u16,
    ) -> Result<volume_server_pb::VolumeCopyResponse, Status> {
        let mut stream = dest
            .volume_copy(Request::new(volume_server_pb::VolumeCopyRequest {
                volume_id: 1,
                collection: String::new(),
                source_data_node: format!("127.0.0.1:1.{}", port),
                disk_type: String::new(),
                io_byte_per_second: 0,
                replication: String::new(),
                ttl: String::new(),
            }))
            .await?
            .into_inner();
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            let mut last = None;
            while let Some(msg) = stream.next().await {
                last = Some(msg?);
            }
            last.ok_or_else(|| Status::internal("copy stream ended without a response"))
        })
        .await
        .expect("volume copy must finish")
    }

    // A replica that is about to be replaced must survive a copy that has
    // nowhere to land: deleting it before a destination disk is reserved
    // loses the only local copy when no disk qualifies.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_volume_copy_without_free_disk_keeps_existing_replica() {
        let (source_service, _source_tmp, _dat_bytes) = make_local_service_with_large_volume();
        let (port, _shutdown) = serve_source(source_service).await;

        // available_space stays 0 without check_disk_space, so no disk has room.
        let (dest_service, dest_tmp) = make_local_service_with_volume("", None);
        let dest_dat = format!("{}/1.dat", dest_tmp.path().to_str().unwrap());

        let err = run_volume_copy(&dest_service, port)
            .await
            .expect_err("a copy with no free disk must fail");
        assert!(err.message().contains("no space left"), "{err:?}");

        let store = dest_service.state.store.read().unwrap();
        let (_, vol) = store
            .find_volume(VolumeId(1))
            .expect("the existing replica must still be mounted");
        assert_eq!(vol.file_count(), 1, "the existing replica must be intact");
        assert!(std::path::Path::new(&dest_dat).exists());
    }

    // Replacing a replica on a disk whose only slot it occupies must succeed:
    // the slot the replica frees counts as free when choosing a destination.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_volume_copy_replaces_existing_replica_in_its_own_slot() {
        let (source_service, _source_tmp, _dat_bytes) = make_local_service_with_large_volume();
        let (port, _shutdown) = serve_source(source_service).await;

        let (dest_service, _dest_tmp) = make_local_service_with_volume("", None);
        {
            let store = dest_service.state.store.read().unwrap();
            for loc in &store.locations {
                loc.max_volume_count.store(1, Ordering::Relaxed);
                loc.check_disk_space();
            }
        }

        let resp = run_volume_copy(&dest_service, port)
            .await
            .expect("replacing a replica in its own slot must succeed");
        assert!(resp.last_append_at_ns > 0);

        let store = dest_service.state.store.read().unwrap();
        let (_, vol) = store
            .find_volume(VolumeId(1))
            .expect("the copied replica must be mounted");
        assert_eq!(
            vol.file_count(),
            2,
            "the replica must hold the source's needles"
        );
    }

    // Tiering a replicated volume ends with a copy of the source's .idx and
    // .vif onto each other replica. It must land on a disk under
    // -minFreeSpace: that is what frees the replica's .dat there.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_volume_copy_of_tiered_volume_replaces_replica_on_low_disk() {
        let (source_service, _source_tmp, _s3_shutdown, _dat_bytes, _, _) =
            make_remote_only_service("copy_to_low_disk");
        let (port, _shutdown) = serve_source(source_service).await;

        let (dest_service, dest_tmp) = make_local_service_with_volume("", None);
        dest_service.state.store.write().unwrap().locations[0].min_free_space =
            MinFreeSpace::Bytes(u64::MAX);
        let dest_dat = format!("{}/1.dat", dest_tmp.path().to_str().unwrap());
        assert!(std::path::Path::new(&dest_dat).exists());

        run_volume_copy(&dest_service, port)
            .await
            .expect("the tiered copy must replace the replica");
        {
            let mut store = dest_service.state.store.write().unwrap();
            let (_, vol) = store
                .find_volume(VolumeId(1))
                .expect("the tiered volume must be mounted");
            assert!(vol.has_remote_file());
            drop(vol);
            assert!(
                !std::path::Path::new(&dest_dat).exists(),
                "the replaced .dat still takes space"
            );
            assert_eq!(store.locations[0].reserved_space.load(Ordering::Relaxed), 0);
            store
                .delete_volume(VolumeId(1), false, false, true)
                .unwrap();
        }

        let err = run_volume_copy(&dest_service, port)
            .await
            .expect_err("without a replica to replace, a full disk must refuse the copy");
        assert!(err.message().contains("no space left"), "{err:?}");
    }

    // On a disk under -minFreeSpace only an existing replica lets the copy in,
    // so a failed copy that lost the replica could never be retried.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_failed_volume_copy_puts_replaced_replica_back() {
        for (shares_vif, read_only) in [(false, true), (true, false)] {
            let (source_service, source_tmp, _s3_shutdown, _dat_bytes, _, _) =
                make_remote_only_service("failed_copy_to_low_disk");
            // The source still reports its status, but has no .idx to send.
            std::fs::remove_file(source_tmp.path().join("1.idx")).unwrap();
            let (port, _shutdown) = serve_source(source_service).await;

            let (dest_service, dest_tmp) = make_local_service_with_volume("", None);
            dest_service.state.store.write().unwrap().locations[0].min_free_space =
                MinFreeSpace::Bytes(u64::MAX);
            if shares_vif {
                std::fs::write(dest_tmp.path().join("1.ecx"), b"ec-index").unwrap();
            }
            if read_only {
                let store = dest_service.state.store.read().unwrap();
                let (_, vol) = store.find_volume(VolumeId(1)).unwrap();
                vol.set_read_only_persist(false, false).unwrap();
            }
            let vif = dest_tmp.path().join("1.vif");
            let vif_before = std::fs::read(&vif).unwrap();

            let err = run_volume_copy(&dest_service, port)
                .await
                .expect_err("a copy without the source's .idx must fail");
            assert!(!err.message().contains("no space left"), "{err:?}");

            let store = dest_service.state.store.read().unwrap();
            let (_, vol) = store
                .find_volume(VolumeId(1))
                .expect("the replaced replica must be mounted again");
            let mut needle = Needle {
                id: NeedleId(11),
                cookie: Cookie(0x3344),
                ..Needle::default()
            };
            vol.read_needle(&mut needle).unwrap();
            assert_eq!(needle.data, b"ec-generate");
            assert_eq!(vol.is_no_write_or_delete(), read_only);
            assert_eq!(std::fs::read(&vif).unwrap(), vif_before);
            assert_eq!(store.locations[0].reserved_space.load(Ordering::Relaxed), 0);
            assert!(
                sorted_dir_names(dest_tmp.path().join("copying").to_str().unwrap()).is_empty(),
                "no backups may survive the restore"
            );
        }
    }

    #[cfg(unix)]
    fn set_mode(path: &std::path::Path, mode: u32) {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    #[cfg(unix)]
    fn is_root() -> bool {
        // SAFETY: `geteuid` takes no arguments, reads no memory and cannot fail.
        unsafe { libc::geteuid() == 0 }
    }

    /// A store with a data and an index directory, whose volume 1 holds needle 11.
    #[cfg(unix)]
    fn make_split_dir_store() -> (Store, TempDir, TempDir) {
        let (data_tmp, idx_tmp) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                data_tmp.path().to_str().unwrap(),
                idx_tmp.path().to_str().unwrap(),
                10,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();
        store
            .add_volume(VolumeId(1), DiskType::HardDrive, &VolumeSpec::default())
            .unwrap();
        let mut needle = Needle {
            id: NeedleId(11),
            cookie: Cookie(0x3344),
            data: b"replica".to_vec(),
            data_size: 7,
            ..Needle::default()
        };
        let (_, vol) = store.find_volume(VolumeId(1)).unwrap();
        vol.write_needle(&mut needle, true, false).unwrap();
        drop(vol);
        store.locations[0].check_disk_space();
        std::fs::create_dir_all(idx_tmp.path().join("copying")).unwrap();
        (store, data_tmp, idx_tmp)
    }

    // Deleting a replica takes its .dat before its .idx, so a disk that keeps
    // the .idx leaves half a replica behind.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_volume_copy_puts_replica_back_when_its_delete_fails() {
        if is_root() {
            return;
        }
        let (source_service, _source_tmp, _dat_bytes) = make_local_service_with_large_volume();
        let (port, _shutdown) = serve_source(source_service).await;

        for (mark, no_write) in [
            ("writable", (false, false)),
            ("read-only", (true, false)),
            ("can delete", (false, true)),
            ("unavailable", (true, false)),
            ("unavailable in memory", (true, false)),
        ] {
            let (dest_service, _tmp) = make_local_service_with_volume("", None);
            let (store, data_tmp, idx_tmp) = make_split_dir_store();
            let (_, vol) = store.find_volume(VolumeId(1)).unwrap();
            match mark {
                "read-only" => vol.set_read_only_persist(false, false).unwrap(),
                "can delete" => vol.set_read_only_persist(true, false).unwrap(),
                "unavailable" => std::fs::write(vol.file_name(".unavailable"), mark).unwrap(),
                "unavailable in memory" => {
                    set_mode(data_tmp.path(), 0o555);
                    vol.mark_unavailable(mark.to_string());
                    set_mode(data_tmp.path(), 0o755);
                }
                _ => {}
            }
            drop(vol);
            *dest_service.state.store.write().unwrap() = store;
            set_mode(idx_tmp.path(), 0o555);
            let result = run_volume_copy(&dest_service, port).await;
            set_mode(idx_tmp.path(), 0o755);
            let err = result.expect_err("a replica that cannot be deleted must refuse the copy");
            assert!(
                err.message().contains("failed to delete existing volume"),
                "{err:?}"
            );
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                dest_service.state.volume_state_notify.notified(),
            )
            .await
            .expect("the heartbeat must hear of a replica that was unmounted");

            let store = dest_service.state.store.read().unwrap();
            let (_, vol) = store
                .find_volume(VolumeId(1))
                .expect("the replica must stay mounted");
            assert_eq!(
                (vol.is_no_write_or_delete(), vol.is_no_write_can_delete()),
                no_write,
                "{mark}"
            );
            let mut read = Needle {
                id: NeedleId(11),
                cookie: Cookie(0x3344),
                ..Needle::default()
            };
            if mark.starts_with("unavailable") {
                let err = vol.read_needle(&mut read).expect_err(mark);
                assert!(
                    matches!(&err, crate::storage::volume::VolumeError::Unavailable(reason) if reason == mark),
                    "{err:?}"
                );
            } else {
                vol.read_needle(&mut read).unwrap();
                assert_eq!(read.data, b"replica");
            }
            assert!(data_tmp.path().join("1.dat").exists());
            for dir in [&data_tmp, &idx_tmp] {
                assert!(
                    sorted_dir_names(dir.path().join("copying").to_str().unwrap()).is_empty(),
                    "no backups may survive the restore"
                );
            }
            assert_eq!(store.locations[0].reserved_space.load(Ordering::Relaxed), 0);
        }
    }

    // A write whose fsync fails can make the replica unavailable until the
    // moment it lets go of the volume.
    #[cfg(unix)]
    #[test]
    fn test_stop_writes_waits_for_the_write_in_flight() {
        let (store, _data_tmp, _idx_tmp) = make_split_dir_store();
        let (_, vol) = store.find_volume(VolumeId(1)).unwrap();
        let vol = &vol;
        std::thread::scope(|s| {
            let sync_guard = vol.data_file_sync_lock().lock().unwrap();
            let (tx, rx) = std::sync::mpsc::channel();
            s.spawn(move || {
                let claim = vol.claim_compaction().unwrap();
                tx.send(ReplicaAccess::stop_writes(0, vol, &claim))
            });
            assert!(
                rx.recv_timeout(std::time::Duration::from_millis(100))
                    .is_err(),
                "read while a write was in flight"
            );
            drop(sync_guard);
            let access = rx.recv_timeout(std::time::Duration::from_secs(10)).unwrap();
            assert!(!access.no_write_or_delete);
        });
        let mut late = Needle {
            id: NeedleId(12),
            data: b"late".to_vec(),
            data_size: 4,
            ..Needle::default()
        };
        assert!(
            vol.write_needle(&mut late, true, true).is_err(),
            "a write after the read can still make the volume unavailable"
        );
        assert!(
            vol.delete_needle(&mut late, true).is_err(),
            "a delete after the read can still make the volume unavailable"
        );

        use crate::storage::volume::VolumeError;
        for marked in [
            vol.set_read_only_persist(false, true),
            vol.set_read_only_persist(true, false),
            vol.set_writable(false).map(|_| ()),
        ] {
            assert!(
                matches!(marked, Err(VolumeError::BeingReplaced(_))),
                "a failed copy would lose the mark: {marked:?}"
            );
        }
        vol.resume_writes();
        vol.write_needle(&mut late, true, true).unwrap();
        vol.set_read_only_persist(false, true).unwrap();
        vol.set_writable(false).unwrap();
    }

    // A failed copy puts the replaced replica back, so its collection must not
    // be reported as deleted meanwhile.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_delete_collection_refuses_while_a_copy_replaces_a_replica() {
        let vid = VolumeId(1);
        let (source_service, _source_tmp, _dat_bytes) = make_local_service_with_large_volume();
        let (port, _shutdown) = serve_source(source_service).await;
        let (service, _tmp) = make_local_service_with_volume("", None);
        for loc in &service.state.store.read().unwrap().locations {
            loc.check_disk_space();
        }
        let delete = |collection: &str| {
            service.delete_collection(Request::new(volume_server_pb::DeleteCollectionRequest {
                collection: collection.to_string(),
            }))
        };
        let mounted = || {
            let store = service.state.store.read().unwrap();
            store.find_volume(vid).is_some()
        };

        let mut client = service
            .connect_to_copy_source(vid, &format!("127.0.0.1:1.{port}"))
            .await
            .unwrap();
        let source = SourceVolumeStatus::fetch(&mut client, 1).await.unwrap();
        let claim = VolumeCopyClaim::try_new(&service.state, vid).unwrap();
        let req = volume_server_pb::VolumeCopyRequest {
            volume_id: 1,
            ..Default::default()
        };
        let mut dest = service
            .plan_copy_destination(&req, vid, &source, true, 0)
            .unwrap();
        assert!(!mounted());
        let err = delete("").await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unavailable, "{err:?}");
        delete("other").await.unwrap();

        dest.restore_replaced_replica(&service.state, vid, "", Status::cancelled("caller left"));
        drop(claim);
        assert!(mounted());
        // A later copy replaces nothing until it takes a replica itself.
        let _later = VolumeCopyClaim::try_new(&service.state, vid).unwrap();
        delete("").await.unwrap();
        assert!(!mounted());
    }

    // Files a failed copy could not put back belong to no mounted volume, yet
    // they hold the collection's data. The master only asks servers that list a
    // volume of the collection, so the volumes stay until those files are gone.
    #[tokio::test]
    async fn test_delete_collection_removes_kept_backups() {
        let (service, tmp) = make_local_service_with_volume("c", None);
        let copying = tmp.path().join("copying");
        std::fs::create_dir_all(&copying).unwrap();
        let others = ["replaced_2.dat", "replaced_c_d_2.dat"];
        for name in ["replaced_c_2.dat", "replaced_c_2.idx.2", "replaced_c_4.dat"]
            .iter()
            .chain(&others)
        {
            std::fs::write(copying.join(name), b"kept").unwrap();
        }
        let delete = || {
            service.delete_collection(Request::new(volume_server_pb::DeleteCollectionRequest {
                collection: "c".to_string(),
            }))
        };
        let mounted = || {
            let store = service.state.store.read().unwrap();
            store.find_volume(VolumeId(1)).is_some()
        };

        let claim = VolumeCopyClaim::try_new(&service.state, VolumeId(2)).unwrap();
        let err = delete().await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unavailable, "{err:?}");
        assert!(mounted());
        assert!(copying.join("replaced_c_4.dat").exists());
        drop(claim);

        // A directory cannot be removed as a backup.
        let stuck = copying.join("replaced_c_3.dat");
        std::fs::create_dir(&stuck).unwrap();
        delete().await.unwrap_err();
        assert!(mounted());
        std::fs::remove_dir(&stuck).unwrap();

        delete().await.unwrap();
        assert!(!mounted());
        assert_eq!(sorted_dir_names(copying.to_str().unwrap()), others);
    }

    // The caller takes the end of the stream as the end of the copy and may
    // copy the volume again at once, so the claim must be released before the
    // stream closes, or that copy is refused as "already in progress".
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_copy_job_releases_its_claim_before_closing_the_stream() {
        let vid = VolumeId(1);
        let (source_service, _source_tmp, _dat_bytes) = make_local_service_with_large_volume();
        let (port, _shutdown) = serve_source(source_service).await;
        let (service, _tmp) = make_local_service_with_volume("", None);
        for loc in &service.state.store.read().unwrap().locations {
            loc.check_disk_space();
        }
        let mut client = service
            .connect_to_copy_source(vid, &format!("127.0.0.1:1.{port}"))
            .await
            .unwrap();
        let source = SourceVolumeStatus::fetch(&mut client, 1).await.unwrap();
        let req = volume_server_pb::VolumeCopyRequest {
            volume_id: 1,
            ..Default::default()
        };
        let dest = service
            .plan_copy_destination(&req, vid, &source, true, 0)
            .unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let job = VolumeCopyJob {
            state: service.state.clone(),
            req,
            vid,
            source,
            source_status_before: None,
            dest,
            preallocate_size: 0,
            tx,
            _copy_claim: VolumeCopyClaim::try_new(&service.state, vid).unwrap(),
        };

        // The sender's drop wakes the receiver synchronously, so the waker
        // sees the claim as it stands the moment the stream closes.
        struct ClaimAtClose {
            in_flight: Arc<std::sync::Mutex<std::collections::HashSet<VolumeId>>>,
            vid: VolumeId,
            held: std::sync::Mutex<Option<bool>>,
        }
        impl std::task::Wake for ClaimAtClose {
            fn wake(self: Arc<Self>) {
                let held = self.in_flight.lock().unwrap().contains(&self.vid);
                *self.held.lock().unwrap() = Some(held);
            }
        }
        let in_flight = service.state.volume_copies_in_flight.clone();
        let probe = Arc::new(ClaimAtClose {
            in_flight: in_flight.clone(),
            vid,
            held: std::sync::Mutex::new(None),
        });
        let waker = std::task::Waker::from(probe.clone());
        assert!(
            rx.poll_recv(&mut std::task::Context::from_waker(&waker))
                .is_pending()
        );
        drop(job);
        assert_eq!(
            *probe.held.lock().unwrap(),
            Some(false),
            "the stream closed while the copy still held its claim"
        );
        assert!(!in_flight.lock().unwrap().contains(&vid));
    }

    // A copy whose reply fails is discarded with every mark and write it took,
    // unless it refuses its delete and stays.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_copy_refuses_marks_and_writes_until_its_reply_is_sent() {
        let vid = VolumeId(1);
        let (source_service, _source_tmp, _dat_bytes) = make_local_service_with_large_volume();
        let (port, _shutdown) = serve_source(source_service).await;
        for (replaces, sent, stays) in [
            (true, true, true),
            (true, false, false),
            (true, false, true),
            (false, true, true),
            (false, false, false),
        ] {
            let (service, _tmp) = make_local_service_with_volume("", None);
            if !replaces {
                delete_replica_keep_remote(&mut service.state.store.write().unwrap(), vid).unwrap();
            }
            for loc in &service.state.store.read().unwrap().locations {
                loc.check_disk_space();
            }
            let find = || {
                let store = service.state.store.read().unwrap();
                store.find_volume(vid).map(|(_, v)| v)
            };
            let write = |vol: &crate::storage::volume::Volume| {
                let mut late = Needle {
                    id: NeedleId(12),
                    data: b"late".to_vec(),
                    data_size: 4,
                    ..Needle::default()
                };
                vol.write_needle(&mut late, true, false)
            };

            let mut client = service
                .connect_to_copy_source(vid, &format!("127.0.0.1:1.{port}"))
                .await
                .unwrap();
            let source = SourceVolumeStatus::fetch(&mut client, 1).await.unwrap();
            let req = volume_server_pb::VolumeCopyRequest {
                volume_id: 1,
                ..Default::default()
            };
            let mut dest = service
                .plan_copy_destination(&req, vid, &source, replaces, 0)
                .unwrap();
            dest.displace_existing_files().unwrap();
            dest.remove_partial_files().unwrap();
            // The reply waits until the message before it is read.
            let (tx, mut rx) = tokio::sync::mpsc::channel(1);
            tx.send(Ok(volume_server_pb::VolumeCopyResponse::default()))
                .await
                .unwrap();
            let mut job = VolumeCopyJob {
                state: service.state.clone(),
                req,
                vid,
                source,
                source_status_before: None,
                dest,
                preallocate_size: 0,
                tx,
                _copy_claim: VolumeCopyClaim::try_new(&service.state, vid).unwrap(),
            };

            let mut mounted = false;
            let caller = async {
                let copied = tokio::time::timeout(std::time::Duration::from_secs(30), async {
                    loop {
                        if let Some(vol) = find() {
                            return vol;
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                    }
                })
                .await
                .expect("the copy must mount");
                let refused = (
                    copied.set_read_only_persist(false, false),
                    write(&copied).is_err(),
                );
                // Drain the permit the mount left.
                let notify = &service.state.volume_state_notify;
                let _ = tokio::time::timeout(std::time::Duration::ZERO, notify.notified()).await;
                if sent {
                    rx.recv().await.unwrap().unwrap();
                } else {
                    rx.close();
                }
                (copied, refused)
            };
            let (result, (copied, (marked, write_refused))) =
                tokio::join!(job.run(&mut client, &mut mounted), caller);
            assert!(
                matches!(
                    marked,
                    Err(crate::storage::volume::VolumeError::BeingReplaced(_))
                ),
                "a mark was accepted before the reply: {marked:?}"
            );
            assert!(write_refused, "a write was accepted before the reply");
            assert_eq!(result.is_ok(), sent, "{result:?}");
            if let Err(e) = result {
                let claim = stays.then(|| copied.claim_compaction().unwrap());
                job.cleanup_failed_copy(e, mounted).await;
                drop(claim);
            }

            assert!(
                tokio::time::timeout(
                    std::time::Duration::ZERO,
                    service.state.volume_state_notify.notified()
                )
                .await
                .is_ok(),
                "the heartbeat must hear that the volume takes writes again"
            );
            let vol = find();
            if !replaces && !stays {
                assert!(vol.is_none(), "a discarded copy is still mounted");
                continue;
            }
            let vol = vol.expect("a replica must be mounted");
            assert_eq!(vol.file_count() == copied.file_count(), stays);
            write(&vol).unwrap();
            vol.set_read_only_persist(false, false).unwrap();
        }
    }

    // The copy waits for the write in flight under the store lock, so a commit
    // must be refused there, not waited out.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_copy_refuses_a_replica_being_compacted() {
        let vid = VolumeId(1);
        let (source_service, _source_tmp, _dat_bytes) = make_local_service_with_large_volume();
        let (port, _shutdown) = serve_source(source_service).await;
        let (dest_service, _tmp) = make_local_service_with_volume("", None);
        let (store, data_tmp, _idx_tmp) = make_split_dir_store();
        let (_, vol) = store.find_volume(vid).unwrap();
        *dest_service.state.store.write().unwrap() = store;

        let claim = vol.claim_compaction().unwrap();
        let err = run_volume_copy(&dest_service, port)
            .await
            .expect_err("a compacting replica must stay");
        assert!(err.message().contains("compacting"), "{err:?}");
        drop(claim);
        assert!(!data_tmp.path().join("copying").exists());
        let mut late = Needle {
            id: NeedleId(12),
            data: b"late".to_vec(),
            data_size: 4,
            ..Needle::default()
        };
        vol.write_needle(&mut late, true, false).unwrap();
    }

    #[tokio::test]
    async fn test_delete_and_unmount_refuse_a_volume_being_copied() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        let vid = VolumeId(1);
        let claim = VolumeCopyClaim::try_new(&service.state, vid).unwrap();
        let delete = || {
            service.volume_delete(Request::new(volume_server_pb::VolumeDeleteRequest {
                volume_id: vid.0,
                ..Default::default()
            }))
        };

        let deleted = delete().await.unwrap_err();
        let unmounted = service
            .volume_unmount(Request::new(volume_server_pb::VolumeUnmountRequest {
                volume_id: vid.0,
            }))
            .await
            .unwrap_err();
        for err in [deleted, unmounted] {
            assert_eq!(err.code(), tonic::Code::Unavailable, "{err:?}");
            assert!(err.message().contains("is being copied"), "{err:?}");
        }
        let mounted = || {
            let store = service.state.store.read().unwrap();
            store.find_volume(vid).is_some()
        };
        assert!(mounted());

        drop(claim);
        delete().await.unwrap();
        assert!(!mounted());
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_replica_takes_writes_again_when_it_cannot_be_backed_up() {
        if is_root() {
            return;
        }
        let vid = VolumeId(1);
        let (source_service, _source_tmp, _dat_bytes) = make_local_service_with_large_volume();
        let (port, _shutdown) = serve_source(source_service).await;
        for read_only in [false, true] {
            let (dest_service, _tmp) = make_local_service_with_volume("", None);
            let (store, data_tmp, _idx_tmp) = make_split_dir_store();
            let copying = data_tmp.path().join("copying");
            std::fs::create_dir_all(&copying).unwrap();
            let (_, vol) = store.find_volume(vid).unwrap();
            if read_only {
                vol.set_read_only_persist(false, false).unwrap();
            }
            *dest_service.state.store.write().unwrap() = store;

            set_mode(&copying, 0o555);
            let result = run_volume_copy(&dest_service, port).await;
            set_mode(&copying, 0o755);
            let err = result.expect_err("a replica that cannot be backed up must stay");
            assert!(err.message().contains("preserve files"), "{err:?}");
            let mut late = Needle {
                id: NeedleId(12),
                data: b"late".to_vec(),
                data_size: 4,
                ..Needle::default()
            };
            assert_eq!(
                vol.write_needle(&mut late, true, false).is_err(),
                read_only,
                "the replica must refuse what it refused before"
            );
        }
    }

    // A replica that a failed delete closed has no data behind it, so it must
    // not stay registered when its files cannot go back.
    #[cfg(unix)]
    #[test]
    fn test_closed_replica_leaves_the_store_when_its_files_stay_away() {
        if is_root() {
            return;
        }
        let vid = VolumeId(1);
        for only_marks in [false, true] {
            let (mut store, data_tmp, idx_tmp) = make_split_dir_store();
            let mut links = Vec::new();
            let (_, vol) = store.find_volume(vid).unwrap();
            vol.mark_unavailable("failed recovery".to_string());
            link_replaced_volume_files(&vol, &mut links).unwrap();
            drop(vol);
            let copying = data_tmp.path().join("copying");
            set_mode(idx_tmp.path(), 0o555);
            let deleted = delete_replica_keep_remote(&mut store, vid);
            if only_marks {
                std::fs::remove_file(copying.join("replaced_1.unavailable")).unwrap();
                // A delete can fail to take the .dat as well.
                let dat = data_tmp.path().join("1.dat");
                std::fs::hard_link(copying.join("replaced_1.dat"), dat).unwrap();
            } else {
                set_mode(&copying, 0o555);
            }
            let err = keep_existing_replica(
                &mut store,
                vid,
                &links,
                ReplicaAccess::default(),
                Status::internal("not deleted"),
            );
            set_mode(&copying, 0o755);
            set_mode(idx_tmp.path(), 0o755);
            deleted.expect_err("the .idx cannot be removed");
            assert!(err.message().contains("replaced_1.dat"), "{err:?}");
            assert!(!data_tmp.path().join("1.dat").exists());
            assert!(copying.join("replaced_1.dat").exists());
            assert!(store.find_volume(vid).is_none());
        }
    }

    // The .dat goes back last. Without it, the next start would still load a
    // replica whose .vif names remote files, and an unreadable one may.
    #[test]
    fn test_restore_keeps_an_incomplete_replica_away() {
        for (vif, vif_goes_back) in [
            ("", true),
            ("{}", true),
            (r#"{"files":[{"backendType":"s3"}]}"#, false),
            ("{", false),
        ] {
            let tmp = TempDir::new().unwrap();
            let copying = tmp.path().join("copying");
            std::fs::create_dir(&copying).unwrap();
            let base = tmp.path().join("1").to_str().unwrap().to_string();
            let mut dest = CopyDestination {
                data_base_name: base.clone(),
                idx_base_name: base.clone(),
                has_remote_dat: false,
                loc_idx: 0,
                reserved_space: std::sync::atomic::AtomicU64::new(0),
                displaced_files: Vec::new(),
                replaced_access: None,
            };
            let backup = |ext: &str| copying.join(format!("replaced_1{ext}"));
            for (ext, content) in [(".idx", "index"), (".vif", vif), (".dat", "data")] {
                std::fs::write(backup(ext), content).unwrap();
                dest.displaced_files.push((
                    backup(ext).to_str().unwrap().to_string(),
                    format!("{base}{ext}"),
                ));
            }
            std::fs::remove_file(backup(".dat")).unwrap();

            dest.restore_displaced_files();
            for (ext, back) in [(".idx", false), (".vif", vif_goes_back)] {
                let in_place = std::path::Path::new(&format!("{base}{ext}")).exists();
                assert_eq!(
                    (in_place, backup(ext).exists()),
                    (back, !back),
                    "{ext}, {vif:?}"
                );
            }
        }
    }

    // The copy may pick a disk that keeps its index beside the data, unlike the
    // disk of the replica.
    #[cfg(unix)]
    #[test]
    fn test_restore_keeps_a_replica_without_its_separate_index_away() {
        let vid = VolumeId(1);
        let (mut store, data_tmp, idx_tmp) = make_split_dir_store();
        let mut links = Vec::new();
        let access = {
            let (_, vol) = store.find_volume(vid).unwrap();
            let claim = vol.claim_compaction().unwrap();
            link_replaced_volume_files(&vol, &mut links).unwrap();
            ReplicaAccess::stop_writes(0, &vol, &claim)
        };
        delete_replica_keep_remote(&mut store, vid).unwrap();
        std::fs::remove_file(idx_tmp.path().join("copying").join("replaced_1.idx")).unwrap();

        let disk = TempDir::new().unwrap();
        let base = disk.path().join("1").to_str().unwrap().to_string();
        let mut dest = CopyDestination {
            data_base_name: base.clone(),
            idx_base_name: base,
            has_remote_dat: false,
            loc_idx: 0,
            reserved_space: std::sync::atomic::AtomicU64::new(0),
            displaced_files: links,
            replaced_access: Some(access),
        };
        dest.restore_displaced_files();
        assert!(!data_tmp.path().join("1.dat").exists());
        let copying = data_tmp.path().join("copying");
        assert!(copying.join("replaced_1.dat").exists());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_copy_keeps_its_note_until_it_is_checked() {
        let vid = VolumeId(1);
        let (source_service, source_tmp, _dat_bytes) = make_local_service_with_large_volume();
        let (port, _shutdown) = serve_source(source_service).await;
        let (service, _tmp) = make_local_service_with_volume("", None);
        let mut client = service
            .connect_to_copy_source(vid, &format!("127.0.0.1:1.{port}"))
            .await
            .unwrap();
        let source = SourceVolumeStatus::fetch(&mut client, 1).await.unwrap();

        let disk = TempDir::new().unwrap();
        for name in ["1.dat", "1.idx"] {
            std::fs::copy(source_tmp.path().join(name), disk.path().join(name)).unwrap();
        }
        let base = disk.path().join("1").to_str().unwrap().to_string();
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let job = VolumeCopyJob {
            state: service.state.clone(),
            req: volume_server_pb::VolumeCopyRequest::default(),
            vid,
            source,
            source_status_before: None,
            dest: CopyDestination {
                data_base_name: base.clone(),
                idx_base_name: base,
                has_remote_dat: false,
                loc_idx: 0,
                reserved_space: std::sync::atomic::AtomicU64::new(0),
                displaced_files: Vec::new(),
                replaced_access: None,
            },
            preallocate_size: 0,
            tx,
            _copy_claim: VolumeCopyClaim::try_new(&service.state, vid).unwrap(),
        };
        job.dest.write_note(vid, "source").unwrap();

        job.finish_copied_files().await.unwrap();
        assert!(disk.path().join("1.note").exists());
        std::fs::write(disk.path().join("1.dat"), b"short").unwrap();
        job.finish_copied_files().await.unwrap_err();
        assert!(disk.path().join("1.note").exists());
    }

    #[cfg(unix)]
    #[test]
    fn test_failed_delete_keeps_a_tiered_vif_away() {
        if is_root() {
            return;
        }
        let vid = VolumeId(1);
        let (mut store, data_tmp, idx_tmp) = make_split_dir_store();
        let mut links = Vec::new();
        let (_, vol) = store.find_volume(vid).unwrap();
        vol.set_read_only_persist(false, true).unwrap();
        link_replaced_volume_files(&vol, &mut links).unwrap();
        drop(vol);
        let copying = data_tmp.path().join("copying");
        let vif_backup = copying.join("replaced_1.vif");
        assert!(vif_backup.exists());

        set_mode(idx_tmp.path(), 0o555);
        let deleted = delete_replica_keep_remote(&mut store, vid);
        std::fs::write(&vif_backup, r#"{"files":[{"backendType":"s3"}]}"#).unwrap();
        std::fs::remove_file(copying.join("replaced_1.dat")).unwrap();
        let err = keep_existing_replica(
            &mut store,
            vid,
            &links,
            ReplicaAccess::default(),
            Status::internal("not deleted"),
        );
        set_mode(idx_tmp.path(), 0o755);

        deleted.expect_err("the .idx cannot be removed");
        assert!(!data_tmp.path().join("1.vif").exists());
        assert!(vif_backup.exists());
        // The .idx cannot be taken off either, so the error says where it is.
        let idx = idx_tmp.path().join("1.idx");
        assert!(idx.exists());
        assert!(err.message().contains(idx.to_str().unwrap()), "{err:?}");
    }

    // A caller that leaves once the copy is mounted has it deleted again. A
    // refused delete leaves a live copy; one that fails partway breaks it, and
    // the backups are all that is left.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_failed_delete_of_a_mounted_copy_keeps_backups() {
        if is_root() {
            return;
        }
        let vid = VolumeId(1);
        let (source_service, _source_tmp, _dat_bytes) = make_local_service_with_large_volume();
        let (port, _shutdown) = serve_source(source_service).await;
        let source_data_node = format!("127.0.0.1:1.{port}");

        for refused in [false, true] {
            let (service, _tmp) = make_local_service_with_volume("", None);
            let (mut store, data_tmp, idx_tmp) = make_split_dir_store();
            let data_copying = data_tmp.path().join("copying");
            let idx_copying = idx_tmp.path().join("copying");
            std::fs::create_dir_all(&data_copying).unwrap();
            std::fs::write(data_copying.join("replaced_1.dat"), b"earlier").unwrap();
            let replica_dat = std::fs::read(data_tmp.path().join("1.dat")).unwrap();

            let mut client = service
                .connect_to_copy_source(vid, &source_data_node)
                .await
                .unwrap();
            let source = SourceVolumeStatus::fetch(&mut client, 1).await.unwrap();
            let (links, access) = delete_existing_replica(&mut store, vid, &source).unwrap();
            store
                .add_volume(vid, DiskType::HardDrive, &VolumeSpec::default())
                .unwrap();
            let claim = refused.then(|| {
                let (_, copied) = store.find_volume(vid).unwrap();
                copied.claim_compaction().unwrap()
            });
            *service.state.store.write().unwrap() = store;

            let (tx, mut rx) = tokio::sync::mpsc::channel(1);
            let mut job = VolumeCopyJob {
                state: service.state.clone(),
                req: volume_server_pb::VolumeCopyRequest {
                    volume_id: 1,
                    source_data_node: source_data_node.clone(),
                    ..Default::default()
                },
                vid,
                source,
                source_status_before: None,
                dest: CopyDestination {
                    data_base_name: data_tmp.path().join("1").to_str().unwrap().to_string(),
                    idx_base_name: idx_tmp.path().join("1").to_str().unwrap().to_string(),
                    has_remote_dat: false,
                    loc_idx: 0,
                    reserved_space: std::sync::atomic::AtomicU64::new(0),
                    displaced_files: links,
                    replaced_access: Some(access),
                },
                preallocate_size: 0,
                tx,
                _copy_claim: VolumeCopyClaim::try_new(&service.state, vid).unwrap(),
            };
            set_mode(idx_tmp.path(), 0o555);
            job.cleanup_failed_copy(Status::cancelled("caller left"), true)
                .await;
            set_mode(idx_tmp.path(), 0o755);
            drop(claim);

            let err = rx.recv().await.unwrap().unwrap_err();
            assert!(err.message().starts_with("caller left"), "{err:?}");
            let store = service.state.store.read().unwrap();
            assert_eq!(store.find_volume(vid).is_some(), refused);
            let idx_backups = sorted_dir_names(idx_copying.to_str().unwrap());
            let dat_backups = sorted_dir_names(data_copying.to_str().unwrap());
            if refused {
                assert!(idx_backups.is_empty(), "{idx_backups:?}");
                assert_eq!(dat_backups, ["replaced_1.dat"]);
            } else {
                assert_eq!(idx_backups, ["replaced_1.idx"]);
                assert_eq!(dat_backups, ["replaced_1.dat", "replaced_1.dat.1"]);
                for backup in ["replaced_1.idx", "replaced_1.dat.1"] {
                    assert!(err.message().contains(backup), "{err:?}");
                }
                assert!(!data_tmp.path().join("1.dat").exists());
                assert_eq!(
                    std::fs::read(data_copying.join("replaced_1.dat.1")).unwrap(),
                    replica_dat
                );
            }
            assert_eq!(
                std::fs::read(data_copying.join("replaced_1.dat")).unwrap(),
                b"earlier"
            );
        }
    }

    // A replica with a file missing must not be mounted: the next copy would
    // take the rest for a replica. The error names the files that were kept.
    // The .dat waits for the others: the next start would load it without its
    // index, or as writable without the .vif.
    #[tokio::test]
    async fn test_replica_with_unrestored_file_stays_unmounted() {
        for stuck in [".idx", ".vif", ".dat"] {
            check_replica_with_unrestored_file(stuck);
        }
    }

    fn check_replica_with_unrestored_file(stuck: &str) {
        let (service, tmp) = make_local_service_with_volume("", None);
        let dir = tmp.path().to_str().unwrap();
        let base = crate::storage::volume::volume_file_name(dir, "", VolumeId(1));
        let mut links = Vec::new();
        {
            let mut store = service.state.store.write().unwrap();
            let (_, vol) = store.find_volume(VolumeId(1)).unwrap();
            vol.set_read_only_persist(false, true).unwrap();
            link_replaced_volume_files(&vol, &mut links).unwrap();
            drop(vol);
            delete_replica_keep_remote(&mut store, VolumeId(1)).unwrap();
        }
        let mut dest = CopyDestination {
            data_base_name: base.clone(),
            idx_base_name: base.clone(),
            has_remote_dat: false,
            loc_idx: 0,
            reserved_space: std::sync::atomic::AtomicU64::new(0),
            displaced_files: links,
            replaced_access: Some(ReplicaAccess::default()),
        };
        let mut restore = || {
            dest.restore_replaced_replica(
                &service.state,
                VolumeId(1),
                "",
                Status::unavailable("copy failed"),
            )
        };
        let is_mounted = || {
            let store = service.state.store.read().unwrap();
            store.find_volume(VolumeId(1)).is_some()
        };

        // A directory cannot be removed as a leftover file.
        std::fs::create_dir(format!("{base}{stuck}")).unwrap();
        let err = restore();
        assert_eq!(err.code(), tonic::Code::Unavailable);
        assert!(err.message().starts_with("copy failed; "), "{err:?}");
        let kept = tmp
            .path()
            .join("copying")
            .join(format!("replaced_1{stuck}"));
        assert!(err.message().contains(kept.to_str().unwrap()), "{err:?}");
        let left = format!("could not take off {base}{stuck}");
        assert!(err.message().ends_with(&left), "{err:?}");
        assert!(kept.exists());
        for ext in [".idx", ".dat"] {
            let path = format!("{base}{ext}");
            assert!(!std::path::Path::new(&path).is_file(), "{path}, {stuck}");
        }
        assert!(!is_mounted());

        std::fs::remove_dir(format!("{base}{stuck}")).unwrap();
        assert_eq!(restore().message(), "copy failed");
        assert!(!kept.exists());
        assert!(is_mounted());
    }

    fn make_two_disk_store(disk1: &TempDir, disk2: &TempDir) -> Store {
        let mut store = Store::new(NeedleMapKind::InMemory);
        for disk in [disk1, disk2] {
            let dir = disk.path().to_str().unwrap();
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

    // An unmounted replica on another disk may be older than the files a copy
    // or its rollback puts in place.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_volume_copy_mounts_from_the_disk_it_used() {
        let vid = VolumeId(1);
        let (source_service, _source_tmp, _dat_bytes) = make_local_service_with_large_volume();
        let (port, _shutdown) = serve_source(source_service).await;
        for fails in [false, true] {
            let (service, _tmp) = make_local_service_with_volume("", None);
            let (disk1, disk2) = (TempDir::new().unwrap(), TempDir::new().unwrap());
            let mut store = make_two_disk_store(&disk1, &disk2);
            for loc in &mut store.locations {
                loc.create_volume(vid, NeedleMapKind::InMemory, &VolumeSpec::default())
                    .unwrap();
                loc.check_disk_space();
            }
            store.locations[0].unload_volume(vid).unwrap();
            store.locations[0]
                .available_space
                .store(0, Ordering::Relaxed);

            if fails {
                let mut client = service
                    .connect_to_copy_source(vid, &format!("127.0.0.1:1.{port}"))
                    .await
                    .unwrap();
                let source = SourceVolumeStatus::fetch(&mut client, 1).await.unwrap();
                let (links, access) = delete_existing_replica(&mut store, vid, &source).unwrap();
                *service.state.store.write().unwrap() = store;
                let base = disk2.path().join("1").to_str().unwrap().to_string();
                let mut dest = CopyDestination {
                    data_base_name: base.clone(),
                    idx_base_name: base,
                    has_remote_dat: false,
                    loc_idx: 1,
                    reserved_space: std::sync::atomic::AtomicU64::new(0),
                    displaced_files: links,
                    replaced_access: Some(access),
                };
                let err = Status::unavailable("copy failed");
                let err = dest.restore_replaced_replica(&service.state, vid, "", err);
                assert_eq!(err.message(), "copy failed");
            } else {
                *service.state.store.write().unwrap() = store;
                run_volume_copy(&service, port).await.unwrap();
            }
            let store = service.state.store.read().unwrap();
            let (loc_idx, _) = store.find_volume(vid).expect("the volume must be mounted");
            assert_eq!(loc_idx, 1, "fails: {fails}");
        }
    }

    // A backup that an earlier copy could not put back may be the only intact
    // file, so only a copy that landed may remove it.
    #[test]
    fn test_earlier_replica_backup_stays_until_a_copy_lands() {
        let tmp = TempDir::new().unwrap();
        let base = tmp.path().join("1").to_str().unwrap().to_string();
        let other_disk = TempDir::new().unwrap();
        let store = make_two_disk_store(&tmp, &other_disk);
        let copying = tmp.path().join("copying");
        std::fs::create_dir(&copying).unwrap();
        std::fs::write(copying.join("replaced_1.dat"), b"earlier").unwrap();
        let other_copying = other_disk.path().join("copying");
        std::fs::create_dir(&other_copying).unwrap();
        for name in ["replaced_1.dat", "replaced_1.idx.2"] {
            std::fs::write(other_copying.join(name), b"earlier").unwrap();
        }
        let others = ["replaced_1.dat.bak", "replaced_11.dat", "replaced_c_1.dat"];
        for name in others {
            std::fs::write(copying.join(name), b"other").unwrap();
        }
        std::fs::write(format!("{base}.dat"), b"replica").unwrap();

        let mut dest = CopyDestination {
            data_base_name: base.clone(),
            idx_base_name: base.clone(),
            has_remote_dat: false,
            loc_idx: 0,
            reserved_space: std::sync::atomic::AtomicU64::new(0),
            displaced_files: Vec::new(),
            replaced_access: None,
        };
        let earlier = || std::fs::read(copying.join("replaced_1.dat")).unwrap();
        dest.displace_existing_files().unwrap();
        assert_eq!(earlier(), b"earlier");
        dest.restore_displaced_files();
        assert_eq!(std::fs::read(format!("{base}.dat")).unwrap(), b"replica");
        assert_eq!(earlier(), b"earlier");

        dest.displace_existing_files().unwrap();
        dest.drop_displaced_files();
        dest.drop_earlier_backups(&store);
        assert_eq!(sorted_dir_names(copying.to_str().unwrap()), others);
        assert!(sorted_dir_names(other_copying.to_str().unwrap()).is_empty());
    }

    // A directory can allow removing a file by name but not listing it.
    #[cfg(unix)]
    #[test]
    fn test_landed_copy_removes_its_backups_without_a_listing() {
        if is_root() {
            return;
        }
        let tmp = TempDir::new().unwrap();
        let store = make_two_disk_store(&tmp, &TempDir::new().unwrap());
        let base = tmp.path().join("1").to_str().unwrap().to_string();
        std::fs::write(format!("{base}.dat"), b"replica").unwrap();
        let mut dest = CopyDestination {
            data_base_name: base.clone(),
            idx_base_name: base,
            has_remote_dat: false,
            loc_idx: 0,
            reserved_space: std::sync::atomic::AtomicU64::new(0),
            displaced_files: Vec::new(),
            replaced_access: None,
        };
        dest.displace_existing_files().unwrap();
        let copying = tmp.path().join("copying");
        set_mode(&copying, 0o300);
        dest.drop_displaced_files();
        dest.drop_earlier_backups(&store);
        set_mode(&copying, 0o755);
        assert!(sorted_dir_names(copying.to_str().unwrap()).is_empty());
    }

    // A deleted-count difference alone is counter drift, not a bad copy: the
    // count is a bloom-filter estimate on redb needle maps, so a source written
    // since its last load and a fresh load of the same files can disagree.
    // The copy must be kept and mounted, as Go does since #11701.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_volume_copy_keeps_replica_on_deleted_count_drift() {
        let (source_service, _source_tmp, _dat_bytes) = make_local_service_with_large_volume();
        {
            let store = source_service.state.store.read().unwrap();
            let (_, vol) = store.find_volume(VolumeId(1)).unwrap();
            vol.add_deletion_count_for_test(1);
        }
        let (port, _shutdown) = serve_source(source_service).await;

        let (dest_service, _dest_tmp) = make_local_service_with_volume("", None);
        {
            let mut store = dest_service.state.store.write().unwrap();
            store
                .delete_volume(VolumeId(1), false, false, false)
                .unwrap();
            for loc in &store.locations {
                loc.check_disk_space();
            }
        }

        run_volume_copy(&dest_service, port)
            .await
            .expect("a deleted-count difference alone must not fail the copy");

        let store = dest_service.state.store.read().unwrap();
        let (_, vol) = store
            .find_volume(VolumeId(1))
            .expect("the copied replica must stay mounted");
        assert_eq!(
            vol.file_count(),
            2,
            "the replica must hold the source's needles"
        );
        assert_eq!(
            vol.deleted_count(),
            0,
            "the target's own count is kept; the drift is only logged"
        );
    }

    // Writes move the file count; deletes move only the deleted count. The
    // strict check still applies when only the latter drifts: the copied
    // file count remains exact, and check_copy_counts warns on the drift.
    #[test]
    fn test_copy_counts_stable_gates_on_file_count() {
        let before = volume_server_pb::VolumeStatusResponse {
            file_count: 10,
            file_deleted_count: 3,
            ..Default::default()
        };
        let mut after = before.clone();
        assert!(copy_counts_stable(Some(&before), &after));

        after.file_deleted_count = 5;
        assert!(
            copy_counts_stable(Some(&before), &after),
            "deleted-count drift alone must not disable the strict check"
        );

        after.file_count = 9;
        assert!(!copy_counts_stable(Some(&before), &after));
        assert!(!copy_counts_stable(None, &after));
    }

    // A copy whose record counts disagree with a stable source must be
    // rejected, left unmounted, and cleaned off disk, even though the .dat and
    // .idx sizes match.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_volume_copy_rejects_record_count_mismatch() {
        let (source_service, _source_tmp, _dat_bytes) = make_local_service_with_large_volume();
        {
            let store = source_service.state.store.read().unwrap();
            let (_, vol) = store.find_volume(VolumeId(1)).unwrap();
            vol.add_file_count_for_test(1);
        }
        let (port, _shutdown) = serve_source(source_service).await;

        let (dest_service, dest_tmp) = make_local_service_with_volume("", None);
        {
            let mut store = dest_service.state.store.write().unwrap();
            store
                .delete_volume(VolumeId(1), false, false, false)
                .unwrap();
            for loc in &store.locations {
                loc.check_disk_space();
            }
        }
        let dest_dir = dest_tmp.path().to_str().unwrap().to_string();

        let err = run_volume_copy(&dest_service, port)
            .await
            .expect_err("a copy with mismatched record counts must fail");
        assert!(err.message().contains("file count"), "{err:?}");

        assert!(
            dest_service
                .state
                .store
                .read()
                .unwrap()
                .find_volume(VolumeId(1))
                .is_none(),
            "a replica that failed count validation must not stay mounted"
        );
        for ext in [".dat", ".idx", ".vif", ".note"] {
            let path = format!("{}/1{}", dest_dir, ext);
            assert!(
                !std::path::Path::new(&path).exists(),
                "rejected copy left {} behind",
                path
            );
        }
    }

    /// Lets the first VolumeStatus call through and never answers the ones
    /// after it, so the source stalls exactly at VolumeCopy's post-copy status
    /// read.
    #[derive(Clone)]
    struct StallLaterVolumeStatus<S> {
        inner: S,
        status_calls: Arc<std::sync::atomic::AtomicUsize>,
        stalled: Arc<tokio::sync::Notify>,
    }

    impl<S, B> tower::Service<tonic::codegen::http::Request<B>> for StallLaterVolumeStatus<S>
    where
        S: tower::Service<tonic::codegen::http::Request<B>>,
        S::Future: Send + 'static,
        S::Response: 'static,
        S::Error: 'static,
    {
        type Response = S::Response;
        type Error = S::Error;
        type Future = std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<S::Response, S::Error>> + Send>,
        >;

        fn poll_ready(
            &mut self,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            self.inner.poll_ready(cx)
        }

        fn call(&mut self, req: tonic::codegen::http::Request<B>) -> Self::Future {
            if req.uri().path() == "/volume_server_pb.VolumeServer/VolumeStatus"
                && self.status_calls.fetch_add(1, Ordering::SeqCst) >= 1
            {
                self.stalled.notify_one();
                return Box::pin(std::future::pending());
            }
            Box::pin(self.inner.call(req))
        }
    }

    // A source that stalls on the post-copy status read must not hold the
    // copied files once the caller is gone: the old replica is already
    // deleted and the new one is unmounted, so the task has to notice the
    // departed caller and clean up like any other failed copy.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_volume_copy_stalled_final_status_cleans_up_when_caller_leaves() {
        let (source_service, _source_tmp, _dat_bytes) = make_local_service_with_large_volume();
        let stalled = Arc::new(tokio::sync::Notify::new());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (_shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        {
            let stalled = stalled.clone();
            let status_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            tokio::spawn(async move {
                let _ = tonic::transport::Server::builder()
                    .layer(tower::layer::layer_fn(move |inner| {
                        StallLaterVolumeStatus {
                            inner,
                            status_calls: status_calls.clone(),
                            stalled: stalled.clone(),
                        }
                    }))
                    .add_service(
                        crate::pb::volume_server_pb::volume_server_server::VolumeServerServer::new(
                            source_service,
                        ),
                    )
                    .serve_with_incoming_shutdown(
                        tokio_stream::wrappers::TcpListenerStream::new(listener),
                        async {
                            let _ = shutdown_rx.await;
                        },
                    )
                    .await;
            });
        }

        let (dest_service, dest_tmp) = make_local_service_with_volume("", None);
        {
            let mut store = dest_service.state.store.write().unwrap();
            store
                .delete_volume(VolumeId(1), false, false, false)
                .unwrap();
            for loc in &store.locations {
                loc.check_disk_space();
            }
        }
        let dest_file = |ext: &str| format!("{}/1{}", dest_tmp.path().to_str().unwrap(), ext);

        let response = dest_service
            .volume_copy(Request::new(volume_server_pb::VolumeCopyRequest {
                volume_id: 1,
                collection: String::new(),
                source_data_node: format!("127.0.0.1:1.{}", port),
                disk_type: String::new(),
                io_byte_per_second: 0,
                replication: String::new(),
                ttl: String::new(),
            }))
            .await
            .unwrap();

        tokio::time::timeout(std::time::Duration::from_secs(30), stalled.notified())
            .await
            .expect("the copy must reach the post-copy status read");
        assert!(
            std::path::Path::new(&dest_file(".dat")).exists(),
            "the files must be copied before the post-copy status read"
        );

        drop(response);

        let mut cleaned = false;
        for _ in 0..100 {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            if [".dat", ".idx", ".vif", ".note"]
                .iter()
                .all(|ext| !std::path::Path::new(&dest_file(ext)).exists())
            {
                cleaned = true;
                break;
            }
        }
        assert!(
            cleaned,
            "a copy stalled on the source's final status left its files behind"
        );
        assert!(
            dest_service
                .state
                .store
                .read()
                .unwrap()
                .find_volume(VolumeId(1))
                .is_none(),
            "an abandoned copy must not be mounted"
        );
    }

    // copy_file must stream the whole .dat in 2MB chunks (not buffer it) and
    // reassemble byte-for-byte, with the mtime carried only on the first message.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_copy_file_streams_full_dat_in_chunks() {
        let (service, _tmp, dat_bytes) = make_local_service_with_large_volume();
        let stop_offset = dat_bytes.len() as u64;
        assert!(
            stop_offset > 2 * 1024 * 1024u64,
            "fixture must exceed one 2MB chunk"
        );

        let response = service
            .copy_file(Request::new(volume_server_pb::CopyFileRequest {
                volume_id: 1,
                ext: ".dat".to_string(),
                compaction_revision: u32::MAX,
                stop_offset,
                collection: String::new(),
                is_ec_volume: false,
                ignore_source_file_not_found: false,
            }))
            .await
            .unwrap();

        let mut stream = response.into_inner();
        let mut messages = Vec::new();
        while let Some(m) = stream.next().await {
            messages.push(m.unwrap());
        }

        assert!(
            messages.len() >= 2,
            "expected multiple streamed chunks, got {}",
            messages.len()
        );
        assert_ne!(messages[0].modified_ts_ns, 0);
        assert!(messages[1..].iter().all(|m| m.modified_ts_ns == 0));

        let copied: Vec<u8> = messages
            .iter()
            .flat_map(|m| m.file_content.clone())
            .collect();
        assert_eq!(copied, dat_bytes);
    }

    /// Go's TestWriteTailedNeedleSizeZeroRecords.
    #[tokio::test]
    async fn write_tailed_needle_size_zero_records() {
        use crate::storage::volume::VolumeError;
        let (service, _tmp) = make_local_service_with_volume("", None);
        let vol = service
            .state
            .store
            .read()
            .unwrap()
            .find_volume(VolumeId(1))
            .unwrap()
            .1;
        let mut empty_writes = std::collections::HashMap::new();
        let (live, deleted, fresh) = (NeedleId(1), NeedleId(2), NeedleId(3));
        let record = |id: NeedleId, data: &[u8]| Needle {
            id,
            cookie: Cookie(7),
            data: data.to_vec(),
            data_size: data.len() as u32,
            ..Needle::default()
        };
        write_tailed_needle(&vol, &mut record(live, b"live"), &mut empty_writes).unwrap();
        write_tailed_needle(&vol, &mut record(deleted, b"deleted"), &mut empty_writes).unwrap();
        vol.delete_needle(&mut record(deleted, b""), false).unwrap();
        let (file_count, deleted_count) = (vol.file_count(), vol.deleted_count());

        for id in [live, deleted, fresh] {
            write_tailed_needle(&vol, &mut record(id, b""), &mut empty_writes).unwrap();
        }

        let read = |id: NeedleId| vol.read_needle(&mut record(id, b""));
        assert!(matches!(read(live), Err(VolumeError::Deleted)));
        assert!(matches!(read(deleted), Err(VolumeError::Deleted)));
        assert!(matches!(read(fresh), Ok(0)));
        assert_eq!(vol.file_count(), file_count + 1);
        assert_eq!(vol.deleted_count(), deleted_count + 1);

        write_tailed_needle(&vol, &mut record(fresh, b""), &mut empty_writes).unwrap();
        assert!(matches!(read(fresh), Err(VolumeError::Deleted)));

        let repeated = NeedleId(4);
        let mut tail_at = |append_at_ns: u64| {
            let mut n = record(repeated, b"");
            n.append_at_ns = append_at_ns;
            write_tailed_needle(&vol, &mut n, &mut empty_writes).unwrap();
        };
        tail_at(100);
        tail_at(100);
        assert!(matches!(read(repeated), Ok(0)), "an empty write sent twice");
        tail_at(200);
        assert!(
            matches!(read(repeated), Err(VolumeError::Deleted)),
            "its delete"
        );
    }

    /// Go's TestTailAfterCopyOfVacuumedVolume, with the rows of a vacuumed
    /// volume sorted by key, so that the oldest record is the last row.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn tail_after_copy_of_vacuumed_volume() {
        let (source_service, _source_tmp) = make_local_service_with_volume("", None);
        let source = source_service.state.clone();
        let source_vol = source
            .store
            .read()
            .unwrap()
            .find_volume(VolumeId(1))
            .unwrap()
            .1;
        let write = |id: u64, data: &[u8]| {
            let mut n = Needle {
                id: NeedleId(id),
                cookie: Cookie(7),
                data: data.to_vec(),
                data_size: data.len() as u32,
                ..Needle::default()
            };
            source_vol.write_needle(&mut n, true, false).unwrap();
            n.append_at_ns
        };
        source_vol.compact_by_index(0, 0, |_| true).unwrap();
        source_vol.commit_compact().unwrap();
        write(2, b"has");
        write(3, b"");
        let newest = write(1, b"");
        let idx_path = source_vol.file_name(".idx");
        let content = std::fs::read(&idx_path).unwrap();
        let mut rows: Vec<&[u8]> = content.chunks(NEEDLE_MAP_ENTRY_SIZE).collect();
        rows.sort_by_key(|row| idx_entry_from_bytes(row).0);
        std::fs::write(&idx_path, rows.concat()).unwrap();
        let (port, _shutdown) = serve_source(source_service).await;

        let (dest_service, _dest_tmp) = make_local_service_with_volume("", None);
        for loc in &dest_service.state.store.read().unwrap().locations {
            loc.check_disk_space();
        }
        let copied = run_volume_copy(&dest_service, port).await.unwrap();
        assert_eq!(copied.last_append_at_ns, newest);
        write(4, b"");
        dest_service
            .volume_tail_receiver(Request::new(volume_server_pb::VolumeTailReceiverRequest {
                volume_id: 1,
                since_ns: copied.last_append_at_ns,
                idle_timeout_seconds: 1,
                source_volume_server: format!("127.0.0.1:1.{}", port),
            }))
            .await
            .unwrap();

        let dest_vol = dest_service
            .state
            .store
            .read()
            .unwrap()
            .find_volume(VolumeId(1))
            .unwrap()
            .1;
        for id in 1..=4 {
            let mut n = Needle {
                id: NeedleId(id),
                ..Needle::default()
            };
            assert!(dest_vol.read_needle(&mut n).is_ok(), "key {id}");
        }
    }

    /// Go's TestTailFailsWhenTargetChanges.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn tail_fails_when_the_target_is_replaced() {
        let vid = VolumeId(1);
        let volume_of = |state: &VolumeServerState| {
            let store = state.store.read().unwrap();
            store.find_volume(vid).unwrap().1
        };
        let (source_service, _source_tmp) = make_local_service_with_volume("", None);
        let source_vol = volume_of(&source_service.state);
        let write = |id: u64| {
            let mut n = Needle {
                id: NeedleId(id),
                cookie: Cookie(7),
                ..Needle::default()
            };
            source_vol.write_needle(&mut n, true, false).unwrap();
        };
        write(1);
        let (port, _shutdown) = serve_source(source_service).await;

        let (dest_service, _dest_tmp) = make_local_service_with_volume("", None);
        let replace = async {
            let mut n = Needle {
                id: NeedleId(1),
                ..Needle::default()
            };
            while volume_of(&dest_service.state).read_needle(&mut n).is_err() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            {
                let mut store = dest_service.state.store.write().unwrap();
                store.unmount_volume(vid).unwrap();
                store.mount_volume_by_id(vid, None).unwrap();
            }
            write(2);
        };
        let tail = dest_service.volume_tail_receiver(Request::new(
            volume_server_pb::VolumeTailReceiverRequest {
                volume_id: vid.0,
                since_ns: 0,
                idle_timeout_seconds: 3,
                source_volume_server: format!("127.0.0.1:1.{}", port),
            },
        ));
        let (tail, ()) = tokio::join!(tail, replace);
        let err = tail.unwrap_err();
        assert!(err.message().contains("was replaced"), "{err}");
    }

    // A pass that meets a vacuum's file swap has not looked at any record, so
    // it must not count towards the idle timeout that ends the tail.
    #[tokio::test]
    async fn tail_pass_during_vacuum_swap_is_not_idle() {
        let vid = VolumeId(5301);
        let (service, _tmp) = make_local_service_with_volume("", None);
        let state = service.state.clone();
        let vol = {
            let mut store = state.store.write().unwrap();
            store
                .add_volume(vid, DiskType::HardDrive, &VolumeSpec::default())
                .unwrap();
            store.find_volume(vid).unwrap().1
        };
        let mut n = Needle {
            id: NeedleId(1),
            data: b"lacks".to_vec(),
            data_size: 5,
            ..Needle::default()
        };
        vol.write_needle(&mut n, true, false).unwrap();
        let (tx, _rx) = tokio::sync::mpsc::channel(32);

        let (passed, in_window) = std::sync::mpsc::channel();
        let passed = std::sync::Mutex::new(passed);
        let (hook_state, hook_tx) = (state.clone(), tx.clone());
        let _hook = crate::storage::volume::commit_swap_hook::register(vid, move || {
            let pass = tail_pass(&hook_state, vid, 0, &mut TailPosition::default(), &hook_tx);
            passed.lock().unwrap().send(pass).unwrap();
        });
        vol.compact_by_index(0, 0, |_| true).unwrap();
        vol.commit_compact().unwrap();
        assert!(matches!(in_window.try_recv(), Ok(TailPass::Swapping)));

        let after = std::thread::spawn(move || {
            tail_pass(&state, vid, 0, &mut TailPosition::default(), &tx)
        });
        assert!(matches!(
            after.join().unwrap(),
            TailPass::Scanned { sent_any: true }
        ));
    }

    // volume_tail_sender streams each needle in 2MB chunks with the header on
    // every chunk, heartbeats once the caller is caught up, and ends when the
    // idle timeout runs out. Reassembling the stream must reproduce the .dat
    // after the superblock byte for byte, so a scan that skipped, reordered or
    // re-sent a record fails here. The fixture holds a small needle and a 5MB
    // one, covering the single- and multi-chunk paths.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_volume_tail_sender_streams_chunks_then_heartbeats() {
        let (service, _tmp, dat_bytes) = make_local_service_with_large_volume();
        let sb_size = {
            let store = service.state.store.read().unwrap();
            let (_, v) = store.find_volume(VolumeId(1)).unwrap();
            v.super_block().block_size()
        };

        let response = service
            .volume_tail_sender(Request::new(volume_server_pb::VolumeTailSenderRequest {
                volume_id: 1,
                since_ns: 0,
                idle_timeout_seconds: 1,
            }))
            .await
            .unwrap();
        let mut stream = response.into_inner();
        let messages = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            let mut messages = Vec::new();
            while let Some(m) = stream.next().await {
                messages.push(m.unwrap());
            }
            messages
        })
        .await
        .expect("the tail must end once its idle timeout runs out");

        let (heartbeats, chunks): (Vec<_>, Vec<_>) =
            messages.iter().partition(|m| m.needle_header.is_empty());
        assert_eq!(heartbeats.len(), 1, "one caught-up pass before the timeout");
        assert!(heartbeats[0].is_last_chunk && heartbeats[0].needle_body.is_empty());
        assert!(
            messages.last().unwrap().needle_header.is_empty(),
            "the heartbeat follows the data"
        );

        let mut shipped = Vec::new();
        let mut ids = Vec::new();
        let mut chunks_per_needle = Vec::new();
        let mut current_header: Vec<u8> = Vec::new();
        let mut starting = true;
        for m in &chunks {
            if starting {
                current_header = m.needle_header.clone();
                shipped.extend_from_slice(&current_header);
                ids.push(Needle::parse_header(&current_header).1);
                chunks_per_needle.push(0);
            } else {
                assert_eq!(m.needle_header, current_header, "header on every chunk");
            }
            shipped.extend_from_slice(&m.needle_body);
            *chunks_per_needle.last_mut().unwrap() += 1;
            starting = m.is_last_chunk;
        }
        assert!(starting, "the last needle must end on is_last_chunk");
        assert_eq!(ids, vec![NeedleId(11), NeedleId(99)]);
        assert_eq!(chunks_per_needle, vec![1, 3], "a 5MB body in 2MB chunks");
        assert!(
            shipped == dat_bytes[sb_size..],
            "the stream must reproduce the .dat after the superblock"
        );
    }

    fn write_volume_needle(service: &VolumeGrpcService, id: u64, data: &[u8]) {
        let store = service.state.store.read().unwrap();
        let (_, v) = store.find_volume(VolumeId(1)).unwrap();
        let mut n = Needle {
            id: NeedleId(id),
            cookie: Cookie(0x1234),
            data: data.to_vec(),
            data_size: data.len() as u32,
            ..Needle::default()
        };
        v.write_needle(&mut n, true, false).unwrap();
    }

    async fn read_all_needles_stream(
        service: &VolumeGrpcService,
        volume_ids: Vec<u32>,
    ) -> BoxStream<volume_server_pb::ReadAllNeedlesResponse> {
        service
            .read_all_needles(Request::new(volume_server_pb::ReadAllNeedlesRequest {
                volume_ids,
            }))
            .await
            .unwrap()
            .into_inner()
    }

    async fn collect_read_all(
        mut stream: BoxStream<volume_server_pb::ReadAllNeedlesResponse>,
    ) -> Vec<Result<volume_server_pb::ReadAllNeedlesResponse, Status>> {
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            let mut items = Vec::new();
            while let Some(item) = stream.next().await {
                items.push(item);
            }
            items
        })
        .await
        .expect("the stream must end")
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_read_all_needles_uses_dat_order_for_live_offsets() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        write_volume_needle(&service, 10, b"first");
        write_volume_needle(&service, 20, b"second");
        write_volume_needle(&service, 10, b"first-overwrite");

        let items = collect_read_all(read_all_needles_stream(&service, vec![1]).await).await;
        let needles: Vec<_> = items.into_iter().map(|r| r.unwrap()).collect();
        let ids: Vec<u64> = needles.iter().map(|n| n.needle_id).collect();
        let bodies: Vec<&[u8]> = needles.iter().map(|n| n.needle_blob.as_slice()).collect();
        assert_eq!(ids, vec![11, 20, 10]);
        assert_eq!(
            bodies,
            vec![
                b"ec-generate".as_slice(),
                b"second".as_slice(),
                b"first-overwrite".as_slice()
            ]
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_read_all_needles_includes_empty_files() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        write_volume_needle(&service, 10, b"");
        write_volume_needle(&service, 20, b"kept");

        let items = collect_read_all(read_all_needles_stream(&service, vec![1]).await).await;
        let needles: Vec<(u64, Vec<u8>)> = items
            .into_iter()
            .map(|r| r.unwrap())
            .map(|n| (n.needle_id, n.needle_blob))
            .collect();
        assert_eq!(needles[1..], [(10, vec![]), (20, b"kept".to_vec())]);
    }

    // A deleted needle keeps its offset in the needle map, for readDeleted.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_read_all_needles_skips_deleted_needles() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        write_volume_needle(&service, 10, b"deleted");
        write_volume_needle(&service, 20, b"kept");
        {
            let store = service.state.store.read().unwrap();
            let (_, v) = store.find_volume(VolumeId(1)).unwrap();
            let mut n = Needle {
                id: NeedleId(10),
                cookie: Cookie(0x1234),
                ..Needle::default()
            };
            v.delete_needle(&mut n, false).unwrap();
        }

        let items = collect_read_all(read_all_needles_stream(&service, vec![1]).await).await;
        let ids: Vec<u64> = items.into_iter().map(|r| r.unwrap().needle_id).collect();
        assert_eq!(ids, vec![11, 20]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn read_all_needles_fails_at_a_header_it_cannot_advance_past() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        let dat_path = {
            let store = service.state.store.read().unwrap();
            let (_, v) = store.find_volume(VolumeId(1)).unwrap();
            v.file_name(".dat")
        };
        let mut corrupt = [0u8; NEEDLE_HEADER_SIZE];
        NeedleId(99).to_bytes(&mut corrupt[4..12]);
        Size(-100).to_bytes(&mut corrupt[12..16]);
        let mut dat = std::fs::OpenOptions::new()
            .append(true)
            .open(dat_path)
            .unwrap();
        std::io::Write::write_all(&mut dat, &corrupt).unwrap();

        let items = collect_read_all(read_all_needles_stream(&service, vec![1]).await).await;
        assert_eq!(
            items.len(),
            2,
            "the needle before the corrupt header, then the error"
        );
        assert_eq!(items[0].as_ref().unwrap().needle_id, 11);
        let err = items[1].as_ref().unwrap_err();
        assert_eq!(err.code(), tonic::Code::Internal);
        assert!(err.message().contains("corrupt needle header"), "{err:?}");
    }

    // A damaged body in a copy that was since overwritten must not fail the
    // stream: only the live copy is parsed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_read_all_needles_skips_a_corrupt_stale_copy() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        let (stale_offset, dat_path) = {
            let store = service.state.store.read().unwrap();
            let (_, v) = store.find_volume(VolumeId(1)).unwrap();
            (v.dat_file_size().unwrap(), v.file_name(".dat"))
        };
        write_volume_needle(&service, 50, b"old-data");
        write_volume_needle(&service, 50, b"new-data");
        // The first body field is DataSize; u32::MAX cannot fit the record.
        let mut dat = std::fs::OpenOptions::new()
            .write(true)
            .open(dat_path)
            .unwrap();
        std::io::Seek::seek(
            &mut dat,
            std::io::SeekFrom::Start(stale_offset + NEEDLE_HEADER_SIZE as u64),
        )
        .unwrap();
        std::io::Write::write_all(&mut dat, &u32::MAX.to_be_bytes()).unwrap();
        drop(dat);

        let items = collect_read_all(read_all_needles_stream(&service, vec![1]).await).await;
        let needles: Vec<_> = items.into_iter().map(|r| r.unwrap()).collect();
        let got: Vec<(u64, &[u8])> = needles
            .iter()
            .map(|n| (n.needle_id, n.needle_blob.as_slice()))
            .collect();
        assert_eq!(
            got,
            vec![
                (11, b"ec-generate".as_slice()),
                (50, b"new-data".as_slice())
            ]
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_read_all_needles_reports_a_missing_volume_after_the_found_ones() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        let items = collect_read_all(read_all_needles_stream(&service, vec![1, 77]).await).await;
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].as_ref().unwrap().needle_id, 11);
        assert_eq!(items[1].as_ref().unwrap_err().code(), tonic::Code::NotFound);
    }

    // Open a ReadAllNeedles stream over more needles than its channel holds,
    // read one message so the scan is known to be running (it then fills the
    // channel and parks in a send), and apply `f` under store.write(). Returns
    // the first message and the rest of the stream.
    async fn park_read_all_then_write(
        service: &VolumeGrpcService,
        ids: &[u64],
        f: impl FnOnce(&crate::storage::volume::Volume),
    ) -> (
        volume_server_pb::ReadAllNeedlesResponse,
        BoxStream<volume_server_pb::ReadAllNeedlesResponse>,
    ) {
        for &id in ids {
            write_volume_needle(service, id, format!("body-{id}").as_bytes());
        }
        let mut stream = read_all_needles_stream(service, vec![1]).await;
        let first = stream.next().await.unwrap().unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            // The scan takes a read guard briefly per record, so retry.
            if let Ok(store) = service.state.store.try_write() {
                let (_, v) = store.find_volume(VolumeId(1)).unwrap();
                f(&v);
                return (first, stream);
            }
            if std::time::Instant::now() > deadline {
                drop(stream);
                panic!("store.write() stayed blocked while the scan was parked in a send");
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    // A client that stops reading parks the scan waiting for channel space. The
    // store lock must not be held there, or needle writes and the heartbeat,
    // which take store.write(), stall behind it. A needle overwritten before the
    // scan reaches it is streamed once, as its new copy, the way Go's scan reads
    // on to EOF.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_read_all_needles_releases_the_store_lock_while_parked() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        let ids: Vec<u64> = (100..140).collect();
        let (first, stream) = park_read_all_then_write(&service, &ids, |v| {
            let mut n = Needle {
                id: NeedleId(138),
                cookie: Cookie(0x1234),
                data: b"overwritten".to_vec(),
                data_size: b"overwritten".len() as u32,
                ..Needle::default()
            };
            v.write_needle(&mut n, true, false).unwrap();
        })
        .await;

        let items = collect_read_all(stream).await;
        let needles: Vec<_> = std::iter::once(first)
            .chain(items.into_iter().map(|r| r.unwrap()))
            .collect();
        let got: Vec<u64> = needles.iter().map(|n| n.needle_id).collect();
        let mut want = vec![11];
        want.extend(ids.iter().copied().filter(|&id| id != 138));
        want.push(138);
        assert_eq!(got, want);
        assert_eq!(needles.last().unwrap().needle_blob, b"overwritten");
    }

    // The record the scan is parked on is checked for liveness only once it has
    // channel space, so overwriting it meanwhile streams it once, as its new
    // copy, not the old copy followed by the new one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_read_all_needles_skips_a_record_overwritten_while_parked() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        for id in 100..104 {
            write_volume_needle(&service, id, b"old");
        }
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let state = service.state.clone();
        let producer = tokio::task::spawn_blocking(move || {
            read_all_needles_of_volume(&state, VolumeId(1), &tx).map_err(|e| e.map(|s| s.code()))
        });
        // Needle 11 fills the channel and the scan parks on needle 100.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while rx.len() < rx.max_capacity() {
            assert!(
                std::time::Instant::now() < deadline,
                "the scan never filled the channel"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        // Lets a scan that checks before waiting reach its wait; the fixed
        // order is correct under any timing.
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        write_volume_needle(&service, 100, b"new");

        let mut got = Vec::new();
        while let Some(item) = rx.recv().await {
            let n = item.unwrap();
            got.push((n.needle_id, n.needle_blob));
        }
        assert_eq!(producer.await.unwrap(), Ok(()));
        let want: Vec<(u64, Vec<u8>)> = vec![
            (11, b"ec-generate".to_vec()),
            (101, b"old".to_vec()),
            (102, b"old".to_vec()),
            (103, b"old".to_vec()),
            (100, b"new".to_vec()),
        ];
        assert_eq!(got, want);
    }

    // After a vacuum commit the needle map describes the new .dat, not the
    // one the scan pinned, so the stream fails instead of guessing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_read_all_needles_fails_when_the_volume_is_compacted_mid_scan() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        let ids: Vec<u64> = (100..140).collect();
        let (_first, stream) = park_read_all_then_write(&service, &ids, |v| {
            v.compact_by_index(0, 0, |_| true).unwrap();
            v.commit_compact().unwrap();
        })
        .await;

        let items = collect_read_all(stream).await;
        let err = items.last().unwrap().as_ref().unwrap_err();
        assert_eq!(err.code(), tonic::Code::Internal);
        assert!(err.message().contains("compacted or replaced"), "{err:?}");
        assert!(items[..items.len() - 1].iter().all(|r| r.is_ok()));
    }

    // copy_file must stop exactly at stop_offset, never streaming past it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_copy_file_respects_stop_offset() {
        let (service, _tmp, dat_bytes) = make_local_service_with_large_volume();
        let stop_offset = dat_bytes.len() as u64 - 100;

        let response = service
            .copy_file(Request::new(volume_server_pb::CopyFileRequest {
                volume_id: 1,
                ext: ".dat".to_string(),
                compaction_revision: u32::MAX,
                stop_offset,
                collection: String::new(),
                is_ec_volume: false,
                ignore_source_file_not_found: false,
            }))
            .await
            .unwrap();

        let mut stream = response.into_inner();
        let mut copied = Vec::new();
        while let Some(m) = stream.next().await {
            copied.extend_from_slice(&m.unwrap().file_content);
        }

        assert_eq!(copied.len() as u64, stop_offset);
        assert_eq!(copied, dat_bytes[..stop_offset as usize]);
    }

    // volume_incremental_copy must stream a local volume from the super block
    // to EOF in chunks, reassembling byte-for-byte.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_volume_incremental_copy_streams_local_volume_in_chunks() {
        let (service, _tmp, dat_bytes) = make_local_service_with_large_volume();
        let super_block_size = {
            let store = service.state.store.read().unwrap();
            let (_, v) = store.find_volume(VolumeId(1)).unwrap();
            v.super_block().block_size() as u64
        };

        let response = service
            .volume_incremental_copy(Request::new(
                volume_server_pb::VolumeIncrementalCopyRequest {
                    volume_id: 1,
                    since_ns: 0,
                    ..Default::default()
                },
            ))
            .await
            .unwrap();

        let mut stream = response.into_inner();
        let mut messages = Vec::new();
        while let Some(m) = stream.next().await {
            messages.push(m.unwrap());
        }

        assert!(
            messages.len() >= 2,
            "expected multiple streamed chunks, got {}",
            messages.len()
        );
        let copied: Vec<u8> = messages
            .iter()
            .flat_map(|m| m.file_content.clone())
            .collect();
        assert_eq!(copied, dat_bytes[super_block_size as usize..]);
    }

    /// Build a bare-bones service with no on-disk store but a configurable
    /// seed master set, for Ping admission tests. Matches the structure of
    /// `make_local_service_with_volume` minus the volume bits.
    fn make_service_with_seed_masters(seeds: &[&str]) -> (VolumeGrpcService, TempDir) {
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

        let master_urls: Vec<String> = seeds.iter().map(|s| (*s).to_string()).collect();
        let seed_master_set =
            crate::server::volume_server::VolumeServerState::build_seed_master_set(&master_urls);

        let state = Arc::new(VolumeServerState {
            store: RwLock::new(store),
            guard: RwLock::new(Guard::new(
                &[],
                SigningKey(vec![]),
                0,
                SigningKey(vec![]),
                0,
            )),
            is_stopping: RwLock::new(false),
            maintenance: std::sync::atomic::AtomicBool::new(false),
            state_version: std::sync::atomic::AtomicU32::new(0),
            concurrent_upload_limit: 0,
            concurrent_download_limit: 0,
            inflight_upload_data_timeout: std::time::Duration::from_secs(60),
            inflight_download_data_timeout: std::time::Duration::from_secs(60),
            inflight_upload_bytes: std::sync::atomic::AtomicI64::new(0),
            inflight_download_bytes: std::sync::atomic::AtomicI64::new(0),
            upload_notify: tokio::sync::Notify::new(),
            upload_intakes: Default::default(),
            upload_pace: crate::server::upload_pace::UploadPace::default(),
            download_notify: tokio::sync::Notify::new(),
            data_center: String::new(),
            rack: String::new(),
            file_size_limit_bytes: 0,
            maintenance_byte_per_second: 0,
            vacuum_commit_slots: None,
            vacuum_commits_waiting: std::sync::atomic::AtomicU32::new(0),
            is_heartbeating: std::sync::atomic::AtomicBool::new(true),
            has_master: false,
            pre_stop_seconds: 0,
            volume_state_notify: tokio::sync::Notify::new(),
            write_queue: std::sync::OnceLock::new(),
            read_mode: crate::config::ReadMode::Local,
            allow_untrusted_remote_endpoints: false,
            master_url: master_urls.first().cloned().unwrap_or_default(),
            master_urls,
            seed_master_set,
            current_master_url: tokio::sync::RwLock::new(String::new()),
            self_url: String::new(),
            http_client: reqwest::Client::new(),
            guarded_peer_http_client: reqwest::Client::new(),
            outgoing_http_scheme: "http".to_string(),
            outgoing_grpc_tls: None,
            metrics_runtime: std::sync::RwLock::new(
                crate::server::volume_server::RuntimeMetricsConfig::default(),
            ),
            metrics_notify: tokio::sync::Notify::new(),
            fix_jpg_orientation: false,
            has_slow_read: false,
            read_buffer_size_bytes: 1024 * 1024,
            security_file: String::new(),
            cli_white_list: vec![],
            state_file_path: String::new(),
            ec_lifecycle_locks: std::sync::Mutex::new(std::collections::HashMap::new()),
            ec_decodes_in_flight: std::sync::Mutex::new(std::collections::HashSet::new()),
            tier_moves_in_flight: std::sync::Mutex::new(std::collections::HashSet::new()),
            volume_copies_in_flight: std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashSet::new())),
            ec_decode_tail: std::sync::Mutex::new(std::collections::HashSet::new()),
            ec_decode_tail_notify: tokio::sync::Notify::new(),
            memory_pressure: Default::default(),
        });

        (VolumeGrpcService { state }, tmp)
    }

    #[tokio::test]
    async fn test_ping_empty_target_is_self_probe() {
        // Empty target stays unauthenticated and returns Ok with timing fields
        // populated — it is the local liveness probe path.
        let (service, _tmp) = make_service_with_seed_masters(&[]);
        let response = service
            .ping(Request::new(volume_server_pb::PingRequest {
                target: String::new(),
                target_type: String::new(),
            }))
            .await
            .expect("empty target ping must succeed");
        let inner = response.into_inner();
        assert!(inner.start_time_ns > 0);
        assert!(inner.stop_time_ns >= inner.start_time_ns);
    }

    #[tokio::test]
    async fn test_ping_seed_master_target_passes_admission() {
        // A target that matches a configured seed master clears admission.
        // The dial itself may or may not succeed depending on what's listening
        // on the loopback; either way, the response must not be the
        // InvalidArgument the gate would surface.
        let (service, _tmp) = make_service_with_seed_masters(&["localhost:9333"]);
        let result = service
            .ping(Request::new(volume_server_pb::PingRequest {
                target: "localhost:9333".to_string(),
                target_type: "master".to_string(),
            }))
            .await;
        if let Err(err) = result {
            assert_ne!(err.code(), tonic::Code::InvalidArgument, "got {err:?}");
            assert!(
                !err.message().contains("unknown ping target"),
                "admission gate should have allowed this target: {}",
                err.message()
            );
        }
    }

    #[tokio::test]
    async fn test_ping_unknown_master_target_rejected() {
        // A master-type target not in the seed list and not the current
        // master is refused with InvalidArgument.
        let (service, _tmp) = make_service_with_seed_masters(&["localhost:9333"]);
        let err = service
            .ping(Request::new(volume_server_pb::PingRequest {
                target: "localhost:9999".to_string(),
                target_type: "master".to_string(),
            }))
            .await
            .expect_err("unknown master target must be rejected");
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            err.message(),
            "unknown ping target localhost:9999 of type master"
        );
    }

    #[tokio::test]
    async fn test_ping_volume_server_target_always_rejected() {
        // Volume servers do not maintain a peer-volume list, so volumeServer
        // pings are refused regardless of address.
        let (service, _tmp) = make_service_with_seed_masters(&["localhost:9333"]);
        let err = service
            .ping(Request::new(volume_server_pb::PingRequest {
                target: "localhost:8080".to_string(),
                target_type: "volumeServer".to_string(),
            }))
            .await
            .expect_err("volumeServer target must be rejected");
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            err.message(),
            "unknown ping target localhost:8080 of type volumeServer"
        );
    }

    #[tokio::test]
    async fn test_ping_current_master_target_passes_admission() {
        // A target that matches the current (post-leader-change) master also
        // clears admission, even if it is not in the seed list. Pick a port
        // that is extremely unlikely to be live so the test does not flake on
        // a developer machine that happens to be running a real master.
        let (service, _tmp) = make_service_with_seed_masters(&["localhost:9333"]);
        // Simulate the heartbeat goroutine having moved to a new leader.
        *service.state.current_master_url.write().await = "127.0.0.1:1".to_string();

        let result = service
            .ping(Request::new(volume_server_pb::PingRequest {
                target: "127.0.0.1:1".to_string(),
                target_type: "master".to_string(),
            }))
            .await;
        if let Err(err) = result {
            assert_ne!(err.code(), tonic::Code::InvalidArgument, "got {err:?}");
            assert!(
                !err.message().contains("unknown ping target"),
                "leader-change master should be admitted: {}",
                err.message()
            );
        }
    }

    #[tokio::test]
    async fn test_ping_target_with_grpc_port_suffix_is_normalised() {
        // Seed masters in pb.ServerAddress form (`host:port.grpcPort`) must
        // match a Ping target sent in plain `host:port` form, since both name
        // the same gRPC endpoint.
        let (service, _tmp) = make_service_with_seed_masters(&["localhost:9333.19333"]);
        let result = service
            .ping(Request::new(volume_server_pb::PingRequest {
                target: "localhost:9333".to_string(),
                target_type: "master".to_string(),
            }))
            .await;
        if let Err(err) = result {
            assert_ne!(err.code(), tonic::Code::InvalidArgument, "got {err:?}");
        }
    }

    #[tokio::test]
    async fn test_ping_known_master_matched_by_grpc_port() {
        let (service, _tmp) = make_service_with_seed_masters(&["localhost:9333"]);
        *service.state.current_master_url.write().await = "127.0.0.1:9333.29333".to_string();
        for (target, known) in [
            ("localhost:9333", true),
            ("localhost:9333.19333", true),
            ("localhost:9333.22", false),
            ("127.0.0.1:9333.29333", true),
            ("127.0.0.1:9333.22", false),
            ("127.0.0.1:9333", false),
            ("localhost:abc", false),
            ("localhost:60000", false),
        ] {
            assert_eq!(
                service.state.is_known_ping_target(target, "master").await,
                known,
                "{target}"
            );
        }
    }

    #[tokio::test]
    async fn test_read_needle_blob_negative_returns_invalid_argument() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        let err = service
            .read_needle_blob(Request::new(volume_server_pb::ReadNeedleBlobRequest {
                volume_id: 1,
                offset: 0,
                size: -100,
            }))
            .await
            .expect_err("negative size must be rejected");
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }

    #[tokio::test]
    async fn test_write_needle_blob_negative_returns_invalid_argument() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        let err = service
            .write_needle_blob(Request::new(volume_server_pb::WriteNeedleBlobRequest {
                volume_id: 1,
                needle_id: 11,
                size: -100,
                ..Default::default()
            }))
            .await
            .expect_err("negative size must be rejected");
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }

    #[tokio::test]
    async fn test_read_needle_blob_zero_size_passes_gate() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        // Size(0) must pass the wire-size gate (may 404/Internal downstream,
        // but must NOT be rejected as InvalidArgument).
        match service
            .read_needle_blob(Request::new(volume_server_pb::ReadNeedleBlobRequest {
                volume_id: 1,
                offset: 0,
                size: 0,
            }))
            .await
        {
            Ok(_) => {}
            Err(e) => assert_ne!(e.code(), tonic::Code::InvalidArgument, "got {e:?}"),
        }
    }

    // The compaction copy must not hold the store lock: a progress send parked
    // on a client that stops reading would otherwise stall every read, write
    // and heartbeat on the node for the rest of the copy.
    #[test]
    fn test_vacuum_compact_releases_store_lock_while_progress_send_parks() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        let vid = VolumeId(1);
        let write = |store: &mut crate::storage::store::Store, id: u64, data: &[u8]| {
            let mut n = Needle {
                id: NeedleId(id),
                cookie: Cookie(id as u32),
                data_size: data.len() as u32,
                data: data.to_vec(),
                ..Needle::default()
            };
            store.write_volume_needle(vid, &mut n, true).unwrap();
        };
        {
            let mut store = service.state.store.write().unwrap();
            for i in 100..140u64 {
                write(&mut store, i, format!("data-{i}").as_bytes());
            }
        }

        // Report every needle into a one-slot channel nobody reads, so the
        // copy parks in `blocking_send` after the first report.
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let state = service.state.clone();
        let copy = std::thread::spawn(move || run_vacuum_compact(&state, vid, 0, 0, None, &tx));

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            if let Ok(store) = service.state.store.try_read()
                && store.find_volume(vid).unwrap().1.is_compacting()
            {
                break;
            }
            if std::time::Instant::now() > deadline {
                drop(rx);
                panic!("the store lock stayed held while the compaction copy was parked");
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        {
            let mut store = service
                .state
                .store
                .try_write()
                .expect("the store write lock must be free while the copy is parked");
            assert!(store.find_volume(vid).unwrap().1.is_compacting());
            write(&mut store, 999, b"late-write");
        }

        let mut reports = 0;
        while let Some(msg) = rx.blocking_recv() {
            msg.expect("the compaction must succeed");
            reports += 1;
        }
        copy.join().unwrap();
        assert!(reports > 1, "every needle should have been reported");

        let mut store = service.state.store.write().unwrap();
        store.commit_compact_volume(vid).unwrap();
        let mut n = Needle {
            id: NeedleId(999),
            cookie: Cookie(999),
            ..Needle::default()
        };
        store.read_volume_needle(vid, &mut n).unwrap();
        assert_eq!(n.data, b"late-write");
    }

    #[test]
    fn test_vacuum_compact_stops_when_the_client_is_gone_before_a_report() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        let vid = VolumeId(1);
        let cpd = {
            let store = service.state.store.read().unwrap();
            for i in 100..110u64 {
                let data = format!("data-{i}");
                let mut n = Needle {
                    id: NeedleId(i),
                    cookie: Cookie(i as u32),
                    data_size: data.len() as u32,
                    data: data.into_bytes(),
                    ..Needle::default()
                };
                store.write_volume_needle(vid, &mut n, true).unwrap();
            }
            store.find_volume(vid).unwrap().1.file_name(".cpd")
        };

        // The client is gone and no report is due for 128 MiB.
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        drop(rx);
        run_vacuum_compact(&service.state, vid, 0, COMPACT_REPORT_INTERVAL, None, &tx);

        assert!(
            !std::path::Path::new(&cpd).exists(),
            "the copy ran to the end after its client disconnected"
        );
        let store = service.state.store.read().unwrap();
        assert!(!store.find_volume(vid).unwrap().1.is_compacting());
    }

    #[test]
    fn test_compaction_pause_waits_out_memory_pressure() {
        use std::time::{Duration, Instant};
        let poll = Duration::from_millis(5);
        let never = || false;
        let minute = Duration::from_secs(60);
        let fresh = move |pause| CompactionPause::new(pause, poll, None);
        // No upper bound on a measured time: a busy machine exceeds any.
        let pause_briefly = |pause: &CompactionPause| {
            let pressure = Arc::new(crate::memory_pressure::MemoryPressure::default());
            let lift = crate::memory_pressure::under_memory_pressure(&pressure);
            let lift = std::cell::Cell::new(Some(lift));
            let polls = std::cell::Cell::new(0);
            let start = Instant::now();
            assert!(pause.wait_out(&pressure, || {
                if polls.replace(polls.get() + 1) == 10 {
                    lift.take().unwrap()();
                }
                false
            }));
            start.elapsed()
        };

        // No pressure does not wait.
        let pressure = Arc::new(crate::memory_pressure::MemoryPressure::default());
        let pause = fresh(minute);
        assert!(pause.wait_out(&pressure, never));
        assert_eq!(pause.remaining.get(), minute, "waited without pressure");

        // Waits until memory falls.
        let lift = crate::memory_pressure::under_memory_pressure(&pressure);
        let waiter = {
            let pressure = pressure.clone();
            std::thread::spawn(move || fresh(minute).wait_out(&pressure, never))
        };
        std::thread::sleep(Duration::from_millis(60));
        assert!(
            !waiter.is_finished(),
            "compaction went on under memory pressure"
        );
        lift();
        assert!(waiter.join().unwrap());

        // Goes on after the pause bound, which is one compaction's in all: a
        // later needle under the same pressure does not pause again.
        let pressure = Arc::new(crate::memory_pressure::MemoryPressure::default());
        let _lift = crate::memory_pressure::under_memory_pressure(&pressure);
        let pause = fresh(Duration::from_millis(40));
        let start = Instant::now();
        assert!(pause.wait_out(&pressure, never));
        assert!(start.elapsed() >= Duration::from_millis(40));
        assert!(
            pause.bound(Instant::now()).is_zero(),
            "a later needle pauses again"
        );
        assert!(pause.wait_out(&pressure, never));

        // Stops when the caller goes away.
        let deadline = Instant::now() + Duration::from_millis(30);
        assert!(!fresh(minute).wait_out(&pressure, || Instant::now() >= deadline));

        // A caller with a deadline shorter than twice the allowance (the
        // master and the vacuum worker give a small volume three minutes)
        // gets half its time left as the allowance, so the compaction goes
        // on and can finish before the caller gives up on it.
        let now = Instant::now();
        let pause = CompactionPause::new(minute, poll, Some(now + Duration::from_millis(400)));
        assert_eq!(pause.bound(now), Duration::from_millis(200));
        assert!(pause.wait_out(&pressure, never));
        assert!(now.elapsed() >= Duration::from_millis(200), "did not pause");
        // That pause reached its bound under pressure that did not lift: the
        // copy gets the rest of the time, not half of it again.
        assert!(pause.bound(now).is_zero());

        // The bound holds at every pause, not only the first: a compaction
        // that paused briefly and then copied for most of the caller's time
        // still leaves half of what is left to the copy at its second pause.
        let caller_deadline = Instant::now() + minute;
        let pause = CompactionPause::new(minute, poll, Some(caller_deadline));
        pause_briefly(&pause);
        let later = caller_deadline - Duration::from_secs(20);
        assert_eq!(pause.bound(later), Duration::from_secs(10));

        // Only time spent paused counts: what a compaction copies between two
        // pauses is not charged to the allowance.
        let pause = fresh(minute);
        let mut waited = pause_briefly(&pause);
        std::thread::sleep(Duration::from_millis(250)); // copying, under no pressure
        waited += pause_briefly(&pause);
        let charged = minute - pause.bound(Instant::now());
        assert!(
            charged <= waited,
            "the copying time was charged to the allowance: {charged:?} of {waited:?}"
        );
        assert!(
            charged >= 20 * poll,
            "a pause was not charged: {charged:?}"
        );
    }

    /// The pause is bounded by the caller's `grpc-timeout`, as Go bounds it by
    /// the stream context's deadline: under pressure that does not lift, a
    /// compaction whose caller allows it 4 seconds pauses for about half of that
    /// and then completes, rather than for the 5-minute allowance.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_vacuum_compact_pause_follows_the_caller_deadline() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        {
            let store = service.state.store.read().unwrap();
            for i in 100..110u64 {
                let data = format!("data-{i}");
                let mut n = Needle {
                    id: NeedleId(i),
                    cookie: Cookie(i as u32),
                    data_size: data.len() as u32,
                    data: data.into_bytes(),
                    ..Needle::default()
                };
                store
                    .write_volume_needle(VolumeId(1), &mut n, true)
                    .unwrap();
            }
        }
        let _lift = crate::memory_pressure::under_memory_pressure(&service.state.memory_pressure);
        let mut request = Request::new(volume_server_pb::VacuumVolumeCompactRequest {
            volume_id: 1,
            preallocate: 0,
        });
        request
            .metadata_mut()
            .insert("grpc-timeout", "4S".parse().unwrap());
        let start = std::time::Instant::now();
        let mut stream = service
            .vacuum_volume_compact(request)
            .await
            .unwrap()
            .into_inner();
        let finished = tokio::time::timeout(std::time::Duration::from_secs(60), async {
            while let Some(message) = stream.next().await {
                message.expect("the compaction must succeed");
            }
        })
        .await;
        assert!(
            finished.is_ok(),
            "the pause outlasted the caller's deadline"
        );
        let elapsed = start.elapsed();
        assert!(
            elapsed >= std::time::Duration::from_millis(1900),
            "the compaction did not pause: {elapsed:?}"
        );
        assert!(
            elapsed < std::time::Duration::from_secs(4),
            "the compaction ran past the caller's deadline: {elapsed:?}"
        );
    }

    /// A running compaction pauses while the container is near its memory
    /// limit and resumes once it is not; a client that goes away during the
    /// pause ends it, and the copy with it.
    #[test]
    fn test_vacuum_compact_pauses_under_memory_pressure() {
        let write_needles = |service: &VolumeGrpcService| {
            let store = service.state.store.read().unwrap();
            for i in 100..110u64 {
                let data = format!("data-{i}");
                let mut n = Needle {
                    id: NeedleId(i),
                    cookie: Cookie(i as u32),
                    data_size: data.len() as u32,
                    data: data.into_bytes(),
                    ..Needle::default()
                };
                store
                    .write_volume_needle(VolumeId(1), &mut n, true)
                    .unwrap();
            }
            store.find_volume(VolumeId(1)).unwrap().1.file_name(".cpd")
        };
        let pause = std::time::Duration::from_millis(300);

        // Resumes when the pressure lifts.
        let (service, _tmp) = make_local_service_with_volume("", None);
        write_needles(&service);
        let lift = crate::memory_pressure::under_memory_pressure(&service.state.memory_pressure);
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let state = service.state.clone();
        let copy =
            std::thread::spawn(move || run_vacuum_compact(&state, VolumeId(1), 0, 0, None, &tx));
        std::thread::sleep(pause);
        assert!(
            !copy.is_finished(),
            "compaction went on under memory pressure"
        );
        assert!(
            rx.try_recv().is_err(),
            "a paused compaction reported progress"
        );
        lift();
        copy.join().unwrap();
        let mut reports = 0;
        while let Some(msg) = rx.blocking_recv() {
            msg.expect("the compaction must succeed");
            reports += 1;
        }
        assert!(reports > 0);
        service
            .state
            .store
            .write()
            .unwrap()
            .commit_compact_volume(VolumeId(1))
            .unwrap();

        // Stops when the client goes away during the pause.
        let (service, _tmp) = make_local_service_with_volume("", None);
        let cpd = write_needles(&service);
        let _lift = crate::memory_pressure::under_memory_pressure(&service.state.memory_pressure);
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        let state = service.state.clone();
        let copy =
            std::thread::spawn(move || run_vacuum_compact(&state, VolumeId(1), 0, 0, None, &tx));
        std::thread::sleep(pause);
        assert!(!copy.is_finished());
        drop(rx);
        copy.join().unwrap();
        assert!(
            !std::path::Path::new(&cpd).exists(),
            "the copy ran to the end after its client disconnected"
        );
        let store = service.state.store.read().unwrap();
        assert!(!store.find_volume(VolumeId(1)).unwrap().1.is_compacting());
    }

    // VolumeConfigure unmounts, rewrites the super block and remounts. While
    // a copy is in flight the unmount is refused, and configure must stop
    // there rather than rewrite the .dat the copy is reading.
    #[tokio::test]
    async fn test_volume_configure_refused_while_compacting() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        let vid = VolumeId(1);
        let job = service
            .state
            .store
            .write()
            .unwrap()
            .begin_compact_volume(vid, 0)
            .unwrap()
            .unwrap();

        let resp = service
            .volume_configure(Request::new(volume_server_pb::VolumeConfigureRequest {
                volume_id: vid.0,
                replication: "001".to_string(),
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(resp.error.contains("is compacting"), "{}", resp.error);
        {
            let store = service.state.store.read().unwrap();
            let (_, v) = store.find_volume(vid).expect("still mounted");
            assert_eq!(v.super_block().replica_placement.to_string(), "000");
        }

        job.run(|_| true).unwrap();
        let resp = service
            .volume_configure(Request::new(volume_server_pb::VolumeConfigureRequest {
                volume_id: vid.0,
                replication: "001".to_string(),
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(resp.error, "");
        let store = service.state.store.read().unwrap();
        let (_, v) = store.find_volume(vid).unwrap();
        assert_eq!(v.super_block().replica_placement.to_string(), "001");
    }

    /// Configure remounts an on-disk replica. During a copy that already
    /// snapshotted the volume as absent, that remount loads files the copy
    /// then unlinks.
    #[tokio::test]
    async fn test_volume_configure_refuses_a_volume_being_copied() {
        let (service, _tmp) = make_local_service_with_volume("configure_during_copy", None);
        let vid = VolumeId(1);
        service
            .state
            .volume_copies_in_flight
            .lock()
            .unwrap()
            .insert(vid);

        let err = service
            .volume_configure(Request::new(volume_server_pb::VolumeConfigureRequest {
                volume_id: vid.0,
                replication: "001".to_string(),
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unavailable);
        assert!(err.message().contains("is being copied"), "{}", err.message());
        {
            let store = service.state.store.read().unwrap();
            let (_, v) = store.find_volume(vid).expect("still mounted");
            assert_eq!(v.super_block().replica_placement.to_string(), "000");
        }

        service
            .state
            .volume_copies_in_flight
            .lock()
            .unwrap()
            .remove(&vid);
        let resp = service
            .volume_configure(Request::new(volume_server_pb::VolumeConfigureRequest {
                volume_id: vid.0,
                replication: "001".to_string(),
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(resp.error, "");
        let store = service.state.store.read().unwrap();
        let (_, v) = store.find_volume(vid).unwrap();
        assert_eq!(v.super_block().replica_placement.to_string(), "001");
    }

    /// Allocate registers the volume under the same claim a mount takes: a
    /// copy in flight owns the destination files the new replica would open.
    #[tokio::test]
    async fn test_allocate_volume_refuses_a_volume_being_copied() {
        let (service, _tmp) = make_local_service_with_volume("allocate_during_copy", None);
        let vid = VolumeId(7);
        service
            .state
            .volume_copies_in_flight
            .lock()
            .unwrap()
            .insert(vid);

        let err = service
            .allocate_volume(Request::new(volume_server_pb::AllocateVolumeRequest {
                volume_id: vid.0,
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unavailable);
        assert!(err.message().contains("is being copied"), "{}", err.message());
    }

    /// A pipe that nobody writes to stands in for a file on a disk that hangs: the
    /// store stays free, and other volumes can be created meanwhile. The volume is
    /// taken in once the disk answers, unless the master has given it up. Then its
    /// files go as well, but not those that an unmounted volume left.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_allocate_volume_on_a_disk_that_hangs_does_not_hold_the_store() {
        for (given_up, unmounted_before) in [(false, false), (true, false), (true, true)] {
            allocate_volume_on_a_disk_that_hangs(given_up, unmounted_before).await;
        }
    }

    #[cfg(unix)]
    async fn allocate_volume_on_a_disk_that_hangs(given_up: bool, unmounted_before: bool) {
        let (service, tmp) = make_local_service_with_volume("", None);
        let state = service.state.clone();
        if unmounted_before {
            let mut store = state.store.write().unwrap();
            store
                .add_volume(VolumeId(7), DiskType::HardDrive, &VolumeSpec::default())
                .unwrap();
            assert!(store.unmount_volume(VolumeId(7)).unwrap());
            std::fs::remove_file(tmp.path().join("7.vif")).unwrap();
        }
        let allocate = |vid: u32| {
            let service = VolumeGrpcService {
                state: state.clone(),
            };
            tokio::spawn(async move {
                service
                    .allocate_volume(Request::new(volume_server_pb::AllocateVolumeRequest {
                        volume_id: vid,
                        ..Default::default()
                    }))
                    .await
            })
        };
        let pipe = tmp.path().join("7.vif");
        let path = std::ffi::CString::new(pipe.to_str().unwrap()).unwrap();
        // SAFETY: `path` is a NUL-terminated string that outlives the call.
        assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o644) }, 0);
        let mut hanging = allocate(7);
        let mut in_creation = false;
        for _ in 0..500 {
            in_creation = state
                .store
                .try_read()
                .is_ok_and(|store| store.locations[0].volumes_in_creation() == 1);
            if in_creation {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let other = allocate(8);
        let created = tokio::time::timeout(std::time::Duration::from_secs(10), other).await;
        if given_up {
            hanging.abort();
            assert!((&mut hanging).await.unwrap_err().is_cancelled());
        }
        // the disk answers from here on
        drop(release_ecj_fifo(pipe.to_str().unwrap()));
        if !given_up {
            hanging.await.unwrap().unwrap();
        }
        for _ in 0..500 {
            if state.store.read().unwrap().locations[0].volumes_in_creation() == 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }

        assert!(in_creation, "the creation holds the store");
        created
            .expect("the creation of another volume waits for the disk that hangs")
            .unwrap()
            .unwrap();
        let store = state.store.read().unwrap();
        assert!(store.has_volume(VolumeId(8)));
        assert_eq!(store.locations[0].volumes_in_creation(), 0);
        assert_eq!(store.has_volume(VolumeId(7)), !given_up);
        assert_eq!(
            tmp.path().join("7.dat").exists(),
            !given_up || unmounted_before
        );
    }

    #[tokio::test]
    async fn test_handlers_reject_a_collection_that_leaves_the_volume_dir() {
        use volume_server_pb::*;
        let (service, _tmp) = make_local_service_with_volume("collection_check", None);
        for collection in ["..", "../outside", "a/b", "a\\b"] {
            let c = || collection.to_string();
            let errs = [
                (
                    "allocate_volume",
                    service
                        .allocate_volume(Request::new(AllocateVolumeRequest {
                            volume_id: 7,
                            collection: c(),
                            ..Default::default()
                        }))
                        .await
                        .err(),
                ),
                (
                    "volume_mount",
                    service
                        .volume_mount(Request::new(VolumeMountRequest {
                            volume_id: 7,
                            collection: Some(c()),
                            ..Default::default()
                        }))
                        .await
                        .err(),
                ),
                (
                    "volume_copy",
                    service
                        .volume_copy(Request::new(VolumeCopyRequest {
                            volume_id: 7,
                            collection: c(),
                            ..Default::default()
                        }))
                        .await
                        .err(),
                ),
                (
                    "volume_ec_shards_rebuild",
                    service
                        .volume_ec_shards_rebuild(Request::new(VolumeEcShardsRebuildRequest {
                            volume_id: 7,
                            collection: c(),
                            ..Default::default()
                        }))
                        .await
                        .err(),
                ),
                (
                    "volume_ec_shards_copy",
                    service
                        .volume_ec_shards_copy(Request::new(VolumeEcShardsCopyRequest {
                            volume_id: 7,
                            collection: c(),
                            ..Default::default()
                        }))
                        .await
                        .err(),
                ),
                (
                    "volume_ec_shards_delete",
                    service
                        .volume_ec_shards_delete(Request::new(VolumeEcShardsDeleteRequest {
                            volume_id: 7,
                            collection: c(),
                            full_teardown: true,
                            ..Default::default()
                        }))
                        .await
                        .err(),
                ),
                (
                    "volume_ec_shards_mount",
                    service
                        .volume_ec_shards_mount(Request::new(VolumeEcShardsMountRequest {
                            volume_id: 7,
                            collection: c(),
                            shard_ids: vec![0],
                            ..Default::default()
                        }))
                        .await
                        .err(),
                ),
                (
                    "volume_ec_shards_to_volume",
                    service
                        .volume_ec_shards_to_volume(Request::new(VolumeEcShardsToVolumeRequest {
                            volume_id: 7,
                            collection: c(),
                            from_staged: true,
                            ..Default::default()
                        }))
                        .await
                        .err(),
                ),
            ];
            for (name, err) in errs {
                let err = err.unwrap_or_else(|| panic!("{name}({collection:?}) succeeded"));
                assert_eq!(
                    err.code(),
                    tonic::Code::InvalidArgument,
                    "{name}({collection:?})"
                );
                assert!(
                    err.message().contains("invalid collection"),
                    "{name}({collection:?}): {}",
                    err.message()
                );
            }
        }
    }

    #[tokio::test]
    async fn test_volume_copy_rejects_a_source_collection_that_leaves_the_volume_dir() {
        let (source_service, _source_tmp) = make_local_service_with_volume("a\\b", None);
        let (port, _shutdown) = serve_source(source_service).await;
        let (dest_service, _dest_tmp) = make_local_service_with_volume("", None);
        dest_service
            .state
            .store
            .write()
            .unwrap()
            .delete_volume(VolumeId(1), false, false, false)
            .unwrap();

        let err = dest_service
            .volume_copy(Request::new(volume_server_pb::VolumeCopyRequest {
                volume_id: 1,
                source_data_node: format!("127.0.0.1:1.{}", port),
                ..Default::default()
            }))
            .await
            .err()
            .expect("copy from a source reporting a path collection succeeded");
        assert!(
            err.message().contains("invalid collection"),
            "{}",
            err.message()
        );
    }

    /// The staged adoption renames .copying files into place and mounts, so
    /// it holds the copy claim for the whole span — Go's adoptStagedVolume.
    #[tokio::test]
    async fn test_staged_adoption_refuses_a_volume_being_copied() {
        let (service, _tmp) = make_local_service_with_volume("adopt_during_copy", None);
        service
            .state
            .volume_copies_in_flight
            .lock()
            .unwrap()
            .insert(VolumeId(1));

        let mut request = ec_shards_to_volume_request();
        request.get_mut().from_staged = true;
        let err = service
            .volume_ec_shards_to_volume(request)
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unavailable);
        assert!(err.message().contains("is being copied"), "{}", err.message());
    }

    // Regression test for comparing the wrong compaction-revision field.
    // last_compact_revision() is bookkeeping recorded just before a compaction
    // starts (for makeup-diff catch-up) and is intentionally left behind
    // super_block.compaction_revision once the compaction commits. copy_file's
    // precondition check must compare against the live super_block value
    // (matching Go's v.CompactionRevision), not the stale bookkeeping one, or
    // it fails "volume N is compacted" on every volume that has ever been
    // compacted even once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_copy_file_accepts_live_revision_after_compaction() {
        let (service, _tmp) = make_local_service_with_volume("", None);

        // Drive a real compaction to completion so the two revision fields
        // actually diverge the way they do in production, rather than poking
        // the struct fields directly.
        let (revision_before, revision_after, last_compact_revision_after) = {
            let store = service.state.store.read().unwrap();
            let (_, v) = store.find_volume(VolumeId(1)).unwrap();
            let before = v.super_block().compaction_revision;

            v.compact_by_index(0, 0, |_| true).unwrap();
            v.commit_compact().unwrap();

            (
                before,
                v.super_block().compaction_revision,
                v.last_compact_revision(),
            )
        };

        assert_eq!(revision_before, 0, "fresh volume starts at revision 0");
        assert_eq!(
            revision_after, 1,
            "live super_block.compaction_revision must advance after commit_compact"
        );
        assert_eq!(
            last_compact_revision_after, 0,
            "last_compact_revision() is recorded pre-compaction and must stay \
             behind the live revision — this divergence is exactly what made \
             the old check fail permanently"
        );

        // The live revision (1) must be accepted: this is what
        // read_volume_file_status would report to a caller right now.
        let response = service
            .copy_file(Request::new(volume_server_pb::CopyFileRequest {
                volume_id: 1,
                ext: ".dat".to_string(),
                compaction_revision: revision_after as u32,
                stop_offset: u64::MAX,
                collection: String::new(),
                is_ec_volume: false,
                ignore_source_file_not_found: false,
            }))
            .await;
        assert!(
            response.is_ok(),
            "copy_file must accept the live compaction_revision, got: {:?}",
            response.err()
        );

        // A genuinely stale/wrong revision must still be rejected — the fix
        // corrects which field is compared, it does not disable the check.
        let stale_response = service
            .copy_file(Request::new(volume_server_pb::CopyFileRequest {
                volume_id: 1,
                ext: ".dat".to_string(),
                compaction_revision: 99,
                stop_offset: u64::MAX,
                collection: String::new(),
                is_ec_volume: false,
                ignore_source_file_not_found: false,
            }))
            .await;
        let err = match stale_response {
            Ok(_) => panic!("a genuinely stale revision must be rejected"),
            Err(e) => e,
        };
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
        assert!(err.message().contains("is compacted"));

        // A request revision that only collides after truncating to u16 must be
        // rejected: 65537 as u16 == 1 == the live revision, but as u32 they differ.
        // Compare in u32 space (matching Go) so this cannot spuriously pass.
        let truncating_response = service
            .copy_file(Request::new(volume_server_pb::CopyFileRequest {
                volume_id: 1,
                ext: ".dat".to_string(),
                compaction_revision: u32::from(revision_after) + (1 << 16),
                stop_offset: u64::MAX,
                collection: String::new(),
                is_ec_volume: false,
                ignore_source_file_not_found: false,
            }))
            .await;
        let err = match truncating_response {
            Ok(_) => panic!("a revision that only matches after u16 truncation must be rejected"),
            Err(e) => e,
        };
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
        assert!(err.message().contains("is compacted"));
    }

    #[tokio::test]
    async fn test_volume_ec_shards_generate_persists_expire_at_sec() {
        let ttl = crate::storage::needle::ttl::TTL::read("3m").unwrap();
        let (service, tmp) = make_local_service_with_volume("ttl", Some(ttl));
        let before = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();

        service
            .volume_ec_shards_generate(Request::new(
                volume_server_pb::VolumeEcShardsGenerateRequest {
                    volume_id: 1,
                    collection: "ttl".to_string(),
                },
            ))
            .await
            .unwrap();

        let vif_path = tmp.path().join("ttl_1.vif");
        let vif: crate::storage::volume::VifVolumeInfo =
            serde_json::from_str(&std::fs::read_to_string(vif_path).unwrap()).unwrap();
        assert!(vif.expire_at_sec >= before + ttl.to_seconds());
        assert!(vif.expire_at_sec <= before + ttl.to_seconds() + 5);
    }

    /// The worker EC encode reads ExpireAtSec out of ReadVolumeFileStatus, so
    /// persisting a readonly mark must stamp it into the live volume_info too,
    /// not only into the written .vif. A creation-time stamp would sit a full
    /// last-write interval early.
    #[tokio::test]
    async fn test_mark_readonly_persist_reports_expire_at_sec() {
        let ttl = crate::storage::needle::ttl::TTL::read("3m").unwrap();
        let (service, _tmp) = make_local_service_with_volume("ttl", Some(ttl));

        // A later write must move the expiry: pin it ahead of the setup write
        // so the stale creation-time stamp cannot collide on the same second.
        let last_write = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
            + 60;
        service
            .state
            .store
            .write()
            .unwrap()
            .find_volume(VolumeId(1))
            .unwrap()
            .1
            .set_last_modified_ts_for_test(last_write);
        service
            .state
            .store
            .write()
            .unwrap()
            .find_volume(VolumeId(1))
            .unwrap()
            .1
            .set_read_only_persist(false, true)
            .unwrap();

        let status = service
            .read_volume_file_status(Request::new(
                volume_server_pb::ReadVolumeFileStatusRequest { volume_id: 1 },
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            status.volume_info.unwrap().expire_at_sec,
            last_write + ttl.to_seconds()
        );
    }

    /// A re-encode must not mix artifacts from a previous run. Generate used to
    /// go straight into the encode, truncating only the `.ecNN` files on the
    /// encoding disk; a stale shard on a sibling disk survived and was later
    /// mounted against the new `.ecx`. Go evicts the EcVolume and sweeps every
    /// disk first (UnloadEcVolume + removeStaleEcArtifacts).
    #[tokio::test]
    async fn test_volume_ec_shards_generate_sweeps_stale_artifacts_on_every_disk() {
        let (service, tmp) = make_local_service_with_volume("", None);
        let sibling = TempDir::new().unwrap();
        let sibling_dir = sibling.path().to_str().unwrap();
        service
            .state
            .store
            .write()
            .unwrap()
            .add_location(
                sibling_dir,
                sibling_dir,
                10,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();

        let generate = || {
            service.volume_ec_shards_generate(Request::new(
                volume_server_pb::VolumeEcShardsGenerateRequest {
                    volume_id: 1,
                    collection: String::new(),
                },
            ))
        };
        generate().await.unwrap();
        service
            .volume_ec_shards_mount(Request::new(volume_server_pb::VolumeEcShardsMountRequest {
                volume_id: 1,
                collection: String::new(),
                shard_ids: (0..14).collect(),
                source_disk_type: String::new(),
                recover_missing_index: false,
            }))
            .await
            .unwrap();
        assert!(
            service
                .state
                .store
                .read()
                .unwrap()
                .has_ec_volume(VolumeId(1))
        );

        // A prior run's leftovers on the sibling disk. `.ec20` is outside the
        // 10+4 ratio: the sweep scans the shard-id cap, not the current total.
        let stale = [
            ".ec03",
            ".ec20",
            ".ecx",
            ".ecj",
            ".ecsum",
            ".ecsum.v2",
            ".vif",
        ];
        for ext in stale {
            std::fs::write(sibling.path().join(format!("1{}", ext)), b"stale-run").unwrap();
        }

        // Drain the permit the mount above left, so the wake-up asserted below
        // can only come from the re-generate's unload.
        let notify = &service.state.volume_state_notify;
        let _ = tokio::time::timeout(std::time::Duration::ZERO, notify.notified()).await;

        generate().await.unwrap();

        assert!(
            tokio::time::timeout(std::time::Duration::ZERO, notify.notified())
                .await
                .is_ok(),
            "unloading the mounted shards must wake the heartbeat"
        );

        for ext in stale {
            assert!(
                !sibling.path().join(format!("1{}", ext)).exists(),
                "stale 1{} on the sibling disk must not survive a re-generate",
                ext
            );
        }
        assert!(
            !service
                .state
                .store
                .read()
                .unwrap()
                .has_ec_volume(VolumeId(1)),
            "the mounted EC volume must be unloaded before its files are swept"
        );
        // The source volume and the fresh run stay on the encoding disk.
        for ext in [".dat", ".idx", ".vif", ".ecx", ".ecsum", ".ec00", ".ec13"] {
            assert!(
                tmp.path().join(format!("1{}", ext)).exists(),
                "1{} must exist on the encoding disk after a re-generate",
                ext
            );
        }
        assert!(
            service
                .state
                .store
                .read()
                .unwrap()
                .find_volume(VolumeId(1))
                .is_some(),
            "the source volume stays loaded"
        );
    }

    /// Blanket full teardown (`encode_ts_ns == 0`) on a split-disk volume:
    /// like Go's Store.UnloadEcVolume, every disk unregisters its EcVolume
    /// and returns its ec_shards gauge before the files are unlinked.
    #[tokio::test]
    async fn test_volume_ec_shards_delete_full_teardown_unloads_every_disk() {
        let collection = "ecdel-blanket";
        let vid = VolumeId(7060);
        let gauge = crate::metrics::VOLUME_GAUGE.with_label_values(&[collection, "ec_shards"]);
        let gauge_before_mount = gauge.get();

        let (service, tmp) = SplitDiskEcFixture {
            collection,
            ..SplitDiskEcFixture::new(vid.0)
        }
        .build();
        {
            let store = service.state.store.read().unwrap();
            assert_eq!(store.locations.len(), 2);
            for (disk_id, loc) in store.locations.iter().enumerate() {
                assert!(
                    loc.has_ec_volume(vid),
                    "fixture must mount the vid on disk {disk_id} for this to be meaningful"
                );
            }
        }
        assert_eq!(
            gauge.get(),
            gauge_before_mount + 2.0,
            "fixture must account one shard per disk"
        );

        let resp = service
            .volume_ec_shards_delete(Request::new(
                volume_server_pb::VolumeEcShardsDeleteRequest {
                    volume_id: vid.0,
                    collection: collection.to_string(),
                    shard_ids: Vec::new(),
                    full_teardown: true,
                    encode_ts_ns: 0,
                    delete_generations_older_than: 0,
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert!(resp.full_teardown_done);

        {
            let store = service.state.store.read().unwrap();
            for (disk_id, loc) in store.locations.iter().enumerate() {
                assert!(
                    !loc.has_ec_volume(vid),
                    "blanket full teardown must unload the EcVolume on disk {disk_id}, \
                     not just the first disk holding the vid"
                );
            }
        }
        assert_eq!(
            gauge.get(),
            gauge_before_mount,
            "the ec_shards gauge must return to its pre-mount value"
        );
        for (dir, ext) in [("data0", ".ec00"), ("data1", ".ec01"), ("data1", ".ecx")] {
            let path = tmp
                .path()
                .join(dir)
                .join(format!("{}_{}{}", collection, vid.0, ext));
            assert!(!path.exists(), "{} must be gone", path.display());
        }
    }

    /// Fenced teardown (`encode_ts_ns != 0`) unloads only a disk whose
    /// generation is strictly older than the request, as Go's
    /// location.UnloadEcVolume does, returning the ec_shards gauge it held.
    #[tokio::test]
    async fn test_volume_ec_shards_delete_fenced_teardown_gives_back_gauge_for_older_disk() {
        let collection = "ecdel-fenced";
        let vid = VolumeId(7061);
        let gauge = crate::metrics::VOLUME_GAUGE.with_label_values(&[collection, "ec_shards"]);
        let gauge_before_mount = gauge.get();

        // dir0 carries generation 100, dir1 generation 200: a fence at 150
        // wipes dir0 alone.
        let (service, tmp) = SplitDiskEcFixture {
            collection,
            dir0_encode_ts_ns: Some(100),
            dir1_encode_ts_ns: 200,
            ..SplitDiskEcFixture::new(vid.0)
        }
        .build();
        {
            let store = service.state.store.read().unwrap();
            assert_eq!(
                store.locations[0].ec_generation_ts_ns(collection, vid),
                Some(100)
            );
            assert_eq!(
                store.locations[1].ec_generation_ts_ns(collection, vid),
                Some(200)
            );
            assert!(store.locations[0].has_ec_volume(vid));
            assert!(store.locations[1].has_ec_volume(vid));
        }
        assert_eq!(
            gauge.get(),
            gauge_before_mount + 2.0,
            "fixture must account one shard per disk"
        );

        let resp = service
            .volume_ec_shards_delete(Request::new(
                volume_server_pb::VolumeEcShardsDeleteRequest {
                    volume_id: vid.0,
                    collection: collection.to_string(),
                    shard_ids: Vec::new(),
                    full_teardown: true,
                    encode_ts_ns: 150,
                    delete_generations_older_than: 0,
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert!(resp.full_teardown_done);

        {
            let store = service.state.store.read().unwrap();
            assert!(
                !store.locations[0].has_ec_volume(vid),
                "the strictly-older disk must be unloaded"
            );
            assert!(
                store.locations[1].has_ec_volume(vid),
                "the newer disk must be preserved"
            );
        }
        assert_eq!(
            gauge.get(),
            gauge_before_mount + 1.0,
            "fenced teardown must give back the ec_shards gauge for the older \
             disk's shard and leave the preserved disk's shard counted"
        );
        let older_shard = tmp
            .path()
            .join("data0")
            .join(format!("{}_{}.ec00", collection, vid.0));
        assert!(
            !older_shard.exists(),
            "{} must be gone",
            older_shard.display()
        );
        let newer_shard = tmp
            .path()
            .join("data1")
            .join(format!("{}_{}.ec01", collection, vid.0));
        assert!(
            newer_shard.exists(),
            "{} must survive",
            newer_shard.display()
        );
    }

    /// A full teardown wipes the 2PC-staged <base>.*.v<N> files together with
    /// the canonical ones: they are invisible to EC bookkeeping, so anything
    /// left behind leaks forever (Go removeStaleEcArtifacts).
    #[tokio::test]
    async fn test_volume_ec_shards_delete_teardown_removes_staged_generations() {
        let collection = "ecdel-gens";
        let vid = VolumeId(7062);
        let (service, tmp) = SplitDiskEcFixture {
            collection,
            ..SplitDiskEcFixture::new(vid.0)
        }
        .build();

        for ext in [".ec00.v3", ".ecx.v3", ".vif.v3", ".ecsum.v3"] {
            std::fs::write(
                tmp.path()
                    .join("data0")
                    .join(format!("{}_{}{}", collection, vid.0, ext)),
                b"staged",
            )
            .unwrap();
        }

        service
            .volume_ec_shards_delete(Request::new(
                volume_server_pb::VolumeEcShardsDeleteRequest {
                    volume_id: vid.0,
                    collection: collection.to_string(),
                    shard_ids: Vec::new(),
                    full_teardown: true,
                    encode_ts_ns: 0,
                    delete_generations_older_than: 0,
                },
            ))
            .await
            .unwrap();

        for dir in ["data0", "data1"] {
            let leftover = std::fs::read_dir(tmp.path().join(dir))
                .unwrap()
                .flatten()
                .filter(|e| {
                    e.file_name()
                        .to_string_lossy()
                        .starts_with(&format!("{}_{}.", collection, vid.0))
                })
                .count();
            assert_eq!(leftover, 0, "teardown must leave no EC files in {dir}");
        }
    }

    /// Post-commit cleanup removes only staged generations strictly below the
    /// threshold; the committed generation and live canonical files stay
    /// (Go VolumeEcShardsDelete delete_generations_older_than).
    #[tokio::test]
    async fn test_volume_ec_shards_delete_generations_older_than() {
        let collection = "ecdel-gc";
        let vid = VolumeId(7063);
        let (service, tmp) = SplitDiskEcFixture {
            collection,
            ..SplitDiskEcFixture::new(vid.0)
        }
        .build();

        let staged = |ext: &str| {
            tmp.path()
                .join("data0")
                .join(format!("{}_{}{}", collection, vid.0, ext))
        };
        for ext in [".ec00.v3", ".ecx.v3", ".vif.v3", ".ec00.v7"] {
            std::fs::write(staged(ext), b"staged").unwrap();
        }

        service
            .volume_ec_shards_delete(Request::new(
                volume_server_pb::VolumeEcShardsDeleteRequest {
                    volume_id: vid.0,
                    collection: collection.to_string(),
                    shard_ids: Vec::new(),
                    full_teardown: false,
                    encode_ts_ns: 0,
                    delete_generations_older_than: 5,
                },
            ))
            .await
            .unwrap();

        for ext in [".ec00.v3", ".ecx.v3", ".vif.v3"] {
            assert!(
                !staged(ext).exists(),
                "{} must be removed",
                staged(ext).display()
            );
        }
        assert!(
            staged(".ec00.v7").exists(),
            "the committed generation must be preserved"
        );
        assert!(
            tmp.path()
                .join("data0")
                .join(format!("{}_{}.ec00", collection, vid.0))
                .exists(),
            "canonical shards must be preserved"
        );
        assert!(
            service
                .state
                .store
                .read()
                .unwrap()
                .locations[0]
                .has_ec_volume(vid),
            "mounted shards must stay mounted"
        );
    }

    /// REGRESSION: a node-wide scrub must survive a volume that legitimately
    /// disappears while it runs.
    ///
    /// Nothing is held across the scan, so the volume set changes under the
    /// loop: the heartbeat drops a volume that reported an I/O error, and a
    /// delete or an unmount can land between any two volumes. Aborting there
    /// discards every result gathered so far and leaves every later volume
    /// unscrubbed — on a large node, one expiry costs a whole scrub pass.
    ///
    /// The absent id goes FIRST, so the assertion fails if the abort ever comes
    /// back: the volume behind it would never be reached.
    #[tokio::test]
    async fn test_scrub_skips_a_vanished_volume_and_scrubs_the_rest() {
        let (service, _tmp) = make_local_service_with_volume("", None);

        let resp = service
            .scrub_volumes(
                &volume_server_pb::ScrubVolumeRequest {
                    mode: 1,
                    volume_ids: Vec::new(),
                    mark_broken_volumes_readonly: false,
                },
                vec![VolumeId(17), VolumeId(1)],
                false,
            )
            .await
            .expect("a volume missing from the node's own listing must not fail the scrub")
            .into_inner();

        assert_eq!(
            resp.total_volumes, 1,
            "the volume behind the vanished one must still be scrubbed"
        );
    }

    /// Starts a full scrub of the volumes that stops at the needle `id` until the
    /// sender is dropped, and waits until it is there. What is sent makes it panic.
    #[cfg(not(windows))]
    async fn start_scrub_that_stops_at(
        state: &Arc<VolumeServerState>,
        id: u64,
        vids: Vec<VolumeId>,
    ) -> (
        std::sync::mpsc::Sender<()>,
        crate::storage::volume::needle_read_hook::Registration,
        tokio::task::JoinHandle<volume_server_pb::ScrubVolumeResponse>,
    ) {
        let (release, released) = std::sync::mpsc::channel::<()>();
        let (reached_tx, mut reached) = tokio::sync::mpsc::unbounded_channel();
        // only for the scrub: a vacuum reads the needle as well
        let released = std::sync::Mutex::new(Some(released));
        let hook = crate::storage::volume::needle_read_hook::register(NeedleId(id), move |_| {
            let released = released.lock().unwrap().take();
            if let Some(released) = released {
                let _ = reached_tx.send(());
                assert!(released.recv().is_err(), "the scan is to panic");
            }
        });
        let service = VolumeGrpcService {
            state: state.clone(),
        };
        let scrub = tokio::spawn(async move {
            let req = volume_server_pb::ScrubVolumeRequest {
                mode: 2,
                mark_broken_volumes_readonly: vids.len() > 1,
                ..Default::default()
            };
            let resp = service.scrub_volumes(&req, vids, true).await;
            resp.unwrap().into_inner()
        });
        let at_the_needle =
            tokio::time::timeout(std::time::Duration::from_secs(10), reached.recv()).await;
        assert_eq!(at_the_needle, Ok(Some(())), "the scrub never got there");
        (release, hook, scrub)
    }

    #[cfg(not(windows))]
    fn scrub_test_needle(id: u64) -> Needle {
        Needle {
            id: NeedleId(id),
            data: b"data".to_vec(),
            ..Needle::default()
        }
    }

    /// The scan of a volume takes minutes. Neither the volume nor the store, which
    /// every request needs, may wait for it.
    #[cfg(not(windows))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_scrub_holds_neither_the_volume_nor_the_store() {
        const ID: u64 = 0x6e7a_2101;
        let (service, _tmp) = make_local_service_with_volume("", None);
        let state = service.state;
        let vol = state.store.read().unwrap().find_volume(VolumeId(1));
        let vol = vol.unwrap().1;
        vol.write_needle(&mut scrub_test_needle(ID), true, false)
            .unwrap();

        let (release, _hook, scrub) =
            start_scrub_that_stops_at(&state, ID, vec![VolumeId(1)]).await;
        let store_is_free = state.store.try_write().is_ok();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            tx.send(vol.write_needle(&mut scrub_test_needle(ID + 1), true, false))
        });
        let written = rx.recv_timeout(std::time::Duration::from_secs(5));
        drop(release);

        assert!(store_is_free, "the store waits for the scan");
        written.expect("a write waits for the scan").unwrap();
        let resp = scrub.await.unwrap();
        assert_eq!(resp.total_volumes, 1);
        assert_eq!(resp.broken_volume_ids, Vec::<u32>::new());
    }

    /// What a scrub found in files that a vacuum has replaced since is not reported
    /// for the volume, which would be marked read-only for it.
    #[cfg(not(windows))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_scrub_does_not_report_files_that_a_vacuum_replaced() {
        const DAMAGED: u64 = 0x6e7a_2111;
        const ID: u64 = DAMAGED + 1;
        for vacuum in [false, true] {
            let (service, tmp) = make_local_service_with_volume("", None);
            let state = service.state;
            let vol = state.store.read().unwrap().find_volume(VolumeId(1));
            let vol = vol.unwrap().1;
            let (offset, _, _) = vol
                .write_needle(&mut scrub_test_needle(DAMAGED), true, false)
                .unwrap();
            vol.write_needle(&mut scrub_test_needle(ID), true, false)
                .unwrap();
            damage_scrub_test_needle(tmp.path(), offset);

            let (release, _hook, scrub) =
                start_scrub_that_stops_at(&state, ID, vec![VolumeId(1)]).await;
            if vacuum {
                vol.delete_needle(&mut scrub_test_needle(DAMAGED), false)
                    .unwrap();
                vol.compact_by_index(0, 0, |_| true).unwrap();
                vol.commit_compact().unwrap();
            }
            drop(release);
            let resp = scrub.await.unwrap();
            let broken = if vacuum { vec![] } else { vec![1] };
            assert_eq!(resp.broken_volume_ids, broken, "{:?}", resp.details);
        }
    }

    /// No needle can be read from an unavailable volume, so its scrub must not look like
    /// that of an intact one.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn test_scrub_of_an_unavailable_volume() {
        const ID: u64 = 0x6e7a_2141;
        let (service, tmp) = make_local_service_with_volume("", None);
        let found = service.state.store.read().unwrap().find_volume(VolumeId(1));
        let vol = found.unwrap().1;
        let (offset, _, _) = vol
            .write_needle(&mut scrub_test_needle(ID), true, false)
            .unwrap();
        damage_scrub_test_needle(tmp.path(), offset);
        for unavailable in [false, true] {
            if unavailable {
                vol.mark_unavailable("disk failed".to_string());
            }
            let req = volume_server_pb::ScrubVolumeRequest {
                mode: 2,
                volume_ids: vec![1],
                ..Default::default()
            };
            let resp = service.scrub_volumes(&req, vec![VolumeId(1)], true).await;
            let resp = resp.unwrap().into_inner();
            assert_eq!(resp.broken_volume_ids, vec![1]);
            // the volume has another needle, which is intact
            let read = if unavailable { (0, 0) } else { (2, 1) };
            assert_eq!((resp.total_files, resp.broken_needles.len()), read);
            let details = resp.details.join("; ");
            assert_eq!(details.contains("disk failed"), unavailable, "{details}");
        }
    }

    /// A lookup that fails does not tell whether reads get the damaged record, so this
    /// must not look like an intact volume either.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn test_scrub_of_an_index_that_cannot_be_read() {
        const ID: u64 = 0x6e7a_2151;
        let (service, tmp) = make_local_service_with_volume("", None);
        let state = &service.state;
        let volume = || {
            let found = state.store.read().unwrap().find_volume(VolumeId(1));
            found.unwrap().1
        };
        let (offset, _, _) = volume()
            .write_needle(&mut scrub_test_needle(ID), true, false)
            .unwrap();
        damage_scrub_test_needle(tmp.path(), offset);
        // mounted read-only, it looks needles up in the .sdx
        volume().set_read_only_persist(false, true).unwrap();
        {
            let mut store = state.store.write().unwrap();
            store.unmount_volume(VolumeId(1)).unwrap();
            store.mount_volume_by_id(VolumeId(1), None).unwrap();
        }
        for unreadable in [false, true] {
            if unreadable {
                std::fs::write(volume().file_name(".sdx"), b"").unwrap();
            }
            let req = volume_server_pb::ScrubVolumeRequest {
                mode: 2,
                volume_ids: vec![1],
                ..Default::default()
            };
            let resp = service.scrub_volumes(&req, vec![VolumeId(1)], true).await;
            let resp = resp.unwrap().into_inner();
            assert_eq!(resp.broken_volume_ids, vec![1]);
            // the volume has another needle, which is intact
            let read = if unreadable { (0, 0) } else { (2, 1) };
            let details = resp.details.join("; ");
            assert_eq!(
                (resp.total_files, resp.broken_needles.len()),
                read,
                "{details}"
            );
        }
    }

    /// The same for a scan that panics.
    #[cfg(not(windows))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_scrub_that_panics_does_not_report_replaced_files() {
        const ID: u64 = 0x6e7a_2131;
        for vacuum in [false, true] {
            let (service, _tmp) = make_local_service_with_volume("", None);
            let state = service.state;
            let vol = state.store.read().unwrap().find_volume(VolumeId(1));
            let vol = vol.unwrap().1;
            vol.write_needle(&mut scrub_test_needle(ID), true, false)
                .unwrap();

            let (release, _hook, scrub) =
                start_scrub_that_stops_at(&state, ID, vec![VolumeId(1)]).await;
            if vacuum {
                vol.compact_by_index(0, 0, |_| true).unwrap();
                vol.commit_compact().unwrap();
            }
            release.send(()).unwrap();
            let resp = scrub.await.unwrap();
            let broken = if vacuum { vec![] } else { vec![1] };
            assert_eq!(resp.broken_volume_ids, broken, "{:?}", resp.details);
        }
    }

    #[cfg(not(windows))]
    fn damage_scrub_test_needle(dir: &std::path::Path, offset: u64) {
        use std::io::{Seek, SeekFrom, Write};
        let dat = dir.join("1.dat");
        let mut dat = std::fs::OpenOptions::new().write(true).open(dat).unwrap();
        let data = offset + NEEDLE_HEADER_SIZE as u64 + DATA_SIZE_SIZE as u64;
        dat.seek(SeekFrom::Start(data)).unwrap();
        dat.write_all(b"X").unwrap();
    }

    /// Broken volumes are marked read-only once all are scrubbed, which can be hours
    /// later. One that was vacuumed meanwhile has other files.
    #[cfg(not(windows))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_scrub_does_not_mark_a_volume_that_was_vacuumed_since() {
        const DAMAGED: u64 = 0x6e7a_2121;
        const ID: u64 = DAMAGED + 1;
        let (service, tmp) = make_local_service_with_volume("", None);
        let state = service.state;
        let volume = |vid| {
            let store = state.store.read().unwrap();
            store.find_volume(VolumeId(vid)).unwrap().1
        };
        state
            .store
            .write()
            .unwrap()
            .add_volume(
                VolumeId(2),
                DiskType::HardDrive,
                &crate::storage::volume::VolumeSpec::default(),
            )
            .unwrap();
        let (offset, _, _) = volume(1)
            .write_needle(&mut scrub_test_needle(DAMAGED), true, false)
            .unwrap();
        damage_scrub_test_needle(tmp.path(), offset);
        volume(2)
            .write_needle(&mut scrub_test_needle(ID), true, false)
            .unwrap();

        let vids = vec![VolumeId(1), VolumeId(2)];
        let (release, _hook, scrub) = start_scrub_that_stops_at(&state, ID, vids).await;
        volume(1)
            .delete_needle(&mut scrub_test_needle(DAMAGED), false)
            .unwrap();
        volume(1).compact_by_index(0, 0, |_| true).unwrap();
        volume(1).commit_compact().unwrap();
        drop(release);
        let resp = scrub.await.unwrap();
        assert_eq!(resp.broken_volume_ids, vec![1], "{:?}", resp.details);
        assert!(!volume(1).is_read_only(), "{:?}", resp.details);
        assert!(resp.details.last().unwrap().contains("not marked"));
    }

    /// A caller who NAMES a volume that is not here is making a mistake, not
    /// racing a teardown, and still gets told — callers match on the message.
    #[tokio::test]
    async fn test_scrub_fails_on_an_explicitly_requested_missing_volume() {
        let (service, _tmp) = make_local_service_with_volume("", None);

        let err = service
            .scrub_volumes(
                &volume_server_pb::ScrubVolumeRequest {
                    mode: 1,
                    volume_ids: vec![17],
                    mark_broken_volumes_readonly: false,
                },
                vec![VolumeId(17)],
                true,
            )
            .await
            .expect_err("an explicitly requested missing volume must still fail");

        assert_eq!(err.code(), tonic::Code::NotFound);
        assert!(err.message().contains("volume id 17 not found"), "{}", err);
    }

    /// A volume can vanish between make_volume_readonly's lookup and its write
    /// lock, a window spanning the step-1 master round trip; Go's
    /// MarkVolumeReadonly answers "not found" there. Holding the
    /// current_master_url write guard parks the call after its lookup, so
    /// join!'s in-order polls land the unmount inside the window.
    #[tokio::test]
    async fn test_make_volume_readonly_answers_not_found_when_volume_vanished_under_lock() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        let park = service.state.current_master_url.write().await;

        let (result, ()) = tokio::join!(
            service.make_volume_readonly(VolumeId(1), false, true),
            async {
                assert!(
                    service
                        .state
                        .store
                        .write()
                        .unwrap()
                        .unmount_volume(VolumeId(1))
                        .unwrap(),
                    "the volume must still be mounted when the lookup ran"
                );
                drop(park);
            }
        );

        let err = result.expect_err("marking a volume that vanished under the lock must fail");
        assert_eq!(err.code(), tonic::Code::NotFound, "{err:?}");
        assert!(err.message().contains("volume 1 not found"), "{err:?}");
    }

    /// Same rule for EC volumes, which the heartbeat also expires under a store
    /// write: delete_expired_ec_volumes destroys a volume whose destroy time has
    /// passed, and volume_ec_shards_delete unmounts one on demand.
    #[tokio::test]
    async fn test_ec_scrub_skips_a_vanished_volume_and_scrubs_the_rest() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        service
            .volume_ec_shards_generate(Request::new(
                volume_server_pb::VolumeEcShardsGenerateRequest {
                    volume_id: 1,
                    collection: String::new(),
                },
            ))
            .await
            .unwrap();
        service
            .volume_ec_shards_mount(Request::new(volume_server_pb::VolumeEcShardsMountRequest {
                volume_id: 1,
                collection: String::new(),
                shard_ids: (0..14).collect(),
                source_disk_type: String::new(),
                recover_missing_index: false,
            }))
            .await
            .unwrap();

        let resp = service
            .scrub_ec_volumes(
                &volume_server_pb::ScrubEcVolumeRequest {
                    mode: 1,
                    volume_ids: Vec::new(),
                    force_deleted_needles_check: false,
                },
                vec![VolumeId(17), VolumeId(1)],
                false,
            )
            .await
            .expect("an EC volume missing from the node's own listing must not fail the scrub")
            .into_inner();

        assert_eq!(
            resp.total_volumes, 1,
            "the EC volume behind the vanished one must still be scrubbed"
        );
    }

    #[tokio::test]
    async fn test_ec_scrub_fails_on_an_explicitly_requested_missing_volume() {
        let (service, _tmp) = make_local_service_with_volume("", None);

        let err = service
            .scrub_ec_volumes(
                &volume_server_pb::ScrubEcVolumeRequest {
                    mode: 1,
                    volume_ids: vec![17],
                    force_deleted_needles_check: false,
                },
                vec![VolumeId(17)],
                true,
            )
            .await
            .expect_err("an explicitly requested missing EC volume must still fail");

        assert_eq!(err.code(), tonic::Code::NotFound);
        assert!(
            err.message().contains("EC volume id 17 not found"),
            "{}",
            err
        );
    }

    async fn scrub_ec_volume_1(
        service: &VolumeGrpcService,
        mode: i32,
    ) -> volume_server_pb::ScrubEcVolumeResponse {
        service
            .scrub_ec_volume(Request::new(volume_server_pb::ScrubEcVolumeRequest {
                mode,
                volume_ids: vec![1],
                force_deleted_needles_check: false,
            }))
            .await
            .unwrap()
            .into_inner()
    }

    #[tokio::test]
    async fn test_scrub_ec_volume_reads_mode_reconstructs_missing_shard() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        service
            .volume_ec_shards_generate(Request::new(
                volume_server_pb::VolumeEcShardsGenerateRequest {
                    volume_id: 1,
                    collection: String::new(),
                },
            ))
            .await
            .unwrap();
        service
            .volume_ec_shards_mount(Request::new(volume_server_pb::VolumeEcShardsMountRequest {
                volume_id: 1,
                collection: String::new(),
                shard_ids: (0..14).collect(),
                source_disk_type: String::new(),
                recover_missing_index: false,
            }))
            .await
            .unwrap();

        // Seed the shard-location cache so the scrub skips the master lookup.
        // The explicit-gRPC-port form targets port 1, so remote reads fail fast
        // with connection-refused instead of resolving to a live local port.
        {
            let store = service.state.store.read().unwrap();
            let ecv = store.find_ec_volume(VolumeId(1)).unwrap();
            ecv.merge_shard_locations(
                (0u8..14)
                    .map(|sid| (sid, vec!["127.0.0.1:255.1".to_string()]))
                    .collect(),
            );
        }

        // All shards local: FULL is clean.
        let resp = scrub_ec_volume_1(&service, 2).await;
        assert!(resp.broken_volume_ids.is_empty(), "{:?}", resp.details);
        assert_eq!(resp.total_files, 1);

        service
            .volume_ec_shards_unmount(Request::new(
                volume_server_pb::VolumeEcShardsUnmountRequest {
                    volume_id: 1,
                    shard_ids: vec![0],
                    encode_ts_ns: 0,
                },
            ))
            .await
            .unwrap();

        // With a shard unreadable, FULL flags it AND fails the needle...
        let resp = scrub_ec_volume_1(&service, 2).await;
        assert_eq!(resp.broken_volume_ids, vec![1]);
        assert!(resp.broken_shard_infos.iter().any(|s| s.shard_id == 0));
        assert!(!resp.details.is_empty());

        // ...while READS still reports the shard broken but reconstructs the
        // interval from the local survivors, so no needle errors surface.
        let resp = scrub_ec_volume_1(&service, 5).await;
        assert_eq!(resp.broken_volume_ids, vec![1]);
        assert!(resp.broken_shard_infos.iter().any(|s| s.shard_id == 0));
        assert!(resp.details.is_empty(), "{:?}", resp.details);
        assert_eq!(resp.total_files, 1);
    }

    async fn needle_status(
        service: &VolumeGrpcService,
        needle_id: u64,
    ) -> Result<volume_server_pb::VolumeNeedleStatusResponse, Status> {
        service
            .volume_needle_status(Request::new(volume_server_pb::VolumeNeedleStatusRequest {
                volume_id: 1,
                needle_id,
            }))
            .await
            .map(Response::into_inner)
    }

    async fn generate_and_mount_ec_1(service: &VolumeGrpcService, shard_ids: Vec<u32>) {
        service
            .volume_ec_shards_generate(Request::new(
                volume_server_pb::VolumeEcShardsGenerateRequest {
                    volume_id: 1,
                    collection: String::new(),
                },
            ))
            .await
            .unwrap();
        mount_ec_1(service, shard_ids).await;
    }

    async fn mount_ec_1(service: &VolumeGrpcService, shard_ids: Vec<u32>) {
        service
            .volume_ec_shards_mount(Request::new(volume_server_pb::VolumeEcShardsMountRequest {
                volume_id: 1,
                collection: String::new(),
                shard_ids,
                source_disk_type: String::new(),
                recover_missing_index: false,
            }))
            .await
            .unwrap();
    }

    /// Serves `shard_ids` of the EC volume 1 generated in `tmp` from a new peer;
    /// `deletes` journals needle 11's delete on that peer alone.
    async fn serve_ec_1_shards_from_a_peer(
        tmp: &TempDir,
        shard_ids: Vec<u32>,
        deletes: bool,
    ) -> (String, TempDir, tokio::sync::oneshot::Sender<()>) {
        let (peer, peer_tmp) = make_local_service_with_volume("", None);
        peer.state
            .store
            .write()
            .unwrap()
            .unmount_volume(VolumeId(1))
            .unwrap();
        for entry in std::fs::read_dir(tmp.path()).unwrap() {
            let name = entry.unwrap().file_name().into_string().unwrap();
            if name.starts_with("1.ec") || name == "1.vif" {
                std::fs::copy(tmp.path().join(&name), peer_tmp.path().join(&name)).unwrap();
            }
        }
        mount_ec_1(&peer, shard_ids).await;
        if deletes {
            peer.state
                .store
                .write()
                .unwrap()
                .find_ec_volume_mut(VolumeId(1))
                .unwrap()
                .journal_delete(NeedleId(11))
                .unwrap();
        }
        let (port, shutdown) = serve_source(peer).await;
        (format!("127.0.0.1:{port}.{port}"), peer_tmp, shutdown)
    }

    /// Leaves `service` holding `local_shards` of EC volume 1, with shard 0 (the
    /// one with needle 11's bytes) also served by a peer; `peer_deletes`
    /// journals the needle's delete on the peer alone.
    async fn put_ec_1_needle_shard_on_a_peer(
        service: &VolumeGrpcService,
        tmp: &TempDir,
        local_shards: Vec<u32>,
        peer_deletes: bool,
    ) -> (TempDir, tokio::sync::oneshot::Sender<()>) {
        generate_and_mount_ec_1(service, local_shards).await;
        let (peer_addr, peer_tmp, shutdown) =
            serve_ec_1_shards_from_a_peer(tmp, vec![0], peer_deletes).await;

        {
            let mut store = service.state.store.write().unwrap();
            store.unmount_volume(VolumeId(1)).unwrap();
            store
                .find_ec_volume(VolumeId(1))
                .unwrap()
                .merge_shard_locations(
                    (0u8..14)
                        .map(|sid| {
                            let addr = if sid == 0 {
                                peer_addr.clone()
                            } else {
                                "127.0.0.1:255.1".to_string()
                            };
                            (sid, vec![addr])
                        })
                        .collect(),
                );
        }
        (peer_tmp, shutdown)
    }

    /// The shards of the EC volume 1 but shard 0, `on_the_peer` on a peer and the
    /// others here.
    async fn serve_ec_1_with_a_peer(
        on_the_peer: Vec<u32>,
    ) -> (
        VolumeGrpcService,
        [TempDir; 2],
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (service, tmp) = make_local_service_with_volume("", None);
        let here = (1..14).filter(|id| !on_the_peer.contains(id)).collect();
        generate_and_mount_ec_1(&service, here).await;
        let (peer, peer_tmp, shutdown) =
            serve_ec_1_shards_from_a_peer(&tmp, on_the_peer.clone(), false).await;
        {
            service
                .state
                .store
                .write()
                .unwrap()
                .unmount_volume(VolumeId(1))
                .unwrap();
            let store = service.state.store.read().unwrap();
            let holder = |id| match on_the_peer.contains(&(id as u32)) {
                true => vec![peer.clone()],
                false => vec!["127.0.0.1:255.1".to_string()],
            };
            let locations = (0u8..14).map(|id| (id, holder(id))).collect();
            let volume = store.find_ec_volume(VolumeId(1)).unwrap();
            volume.merge_shard_locations(locations);
        }
        (service, [tmp, peer_tmp], shutdown)
    }

    /// A peer whose disk hangs for a while has not lost the shard, and the shards it
    /// refuses can still rebuild another one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_ec_scrub_waits_for_a_peer_whose_disk_hangs() {
        use crate::storage::disk_queue::DiskQueue;
        for (mode, on_the_peer, broken) in [(2, vec![0], vec![]), (5, (5..14).collect(), vec![0])] {
            let (service, [_tmp, peer_tmp], _shutdown) = serve_ec_1_with_a_peer(on_the_peer).await;
            let hangs = DiskQueue::of(peer_tmp.path().to_str().unwrap()).refuse_for_test();
            let (scrub, ()) = tokio::join!(scrub_ec_volume_1(&service, mode), async {
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                drop(hangs);
            });
            let shards = scrub.broken_shard_infos.iter().map(|s| s.shard_id);
            assert_eq!(shards.collect::<Vec<_>>(), broken, "{:?}", scrub.details);
            assert!(scrub.details.is_empty(), "{:?}", scrub.details);
            assert_eq!(scrub.total_files, 1);
        }
    }

    #[tokio::test]
    async fn test_ec_scrub_does_not_wait_for_a_peer_once_unmounted() {
        use crate::storage::disk_queue::DiskQueue;
        for (mode, on_the_peer) in [(2, vec![0]), (5, (5..14).collect())] {
            let (service, [_tmp, peer_tmp], _shutdown) = serve_ec_1_with_a_peer(on_the_peer).await;
            let _hangs = DiskQueue::of(peer_tmp.path().to_str().unwrap()).refuse_for_test();
            let scrub = async {
                let scrub = scrub_ec_volume_1(&service, mode);
                let limit = std::time::Duration::from_secs(20);
                tokio::time::timeout(limit, scrub).await
            };
            let (scrub, ()) = tokio::join!(scrub, async {
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                let mut store = service.state.store.write().unwrap();
                for shard_id in 0..14 {
                    store.unmount_ec_shard(VolumeId(1), shard_id, 0).unwrap();
                }
                assert!(store.find_ec_volume(VolumeId(1)).is_none());
            });
            let details = scrub.expect("the scrub goes on").details;
            assert_eq!(details.len(), 1, "{details:?}");
            assert!(details[0].contains("unmounted during scrub"), "{details:?}");
        }
    }

    /// Another holder that fails does not tell what the one whose disk hangs has.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_ec_delete_stays_refused_when_another_holder_fails() {
        use crate::server::store_ec::delete_ec_shard_needle_distributed;
        use crate::storage::disk_queue::{DiskQueue, is_refused};
        let (hanging, _hanging_tmp, dirs) = make_service_with_an_ec_index_on_two_disks();
        let holder_of = async |shard_ids| {
            let (service, tmp) = make_local_service_with_volume("", None);
            {
                let mut store = service.state.store.write().unwrap();
                store.unmount_volume(VolumeId(1)).unwrap();
            }
            for name in ["1.ecx", "1.ecj", "1.vif", "1.ec00", "1.ec01", "1.ec02"] {
                std::fs::copy(format!("{}/{name}", dirs[0]), tmp.path().join(name)).unwrap();
            }
            mount_ec_1(&service, shard_ids).await;
            (service, tmp)
        };
        let delete_from_first_index = |service: &VolumeGrpcService| {
            let mut store = service.state.store.write().unwrap();
            let volume = store.find_ec_volume_mut(VolumeId(1)).unwrap();
            volume.journal_delete(NeedleId(2)).unwrap();
        };
        let (service, _tmp) = holder_of(vec![2]).await;
        let state = &service.state;
        // it answers that the needle is deleted, and takes no delete at first
        let (failing, _failing_tmp) = holder_of(vec![0, 1]).await;
        let failing_state = failing.state.clone();
        failing_state.maintenance.store(true, Ordering::Relaxed);
        delete_from_first_index(&hanging);
        delete_from_first_index(&failing);
        let (port, _shutdown) = serve_source(hanging).await;
        let hanging = format!("127.0.0.1:{port}.{port}");
        let (port, _failing_shutdown) = serve_source(failing).await;
        let failing = format!("127.0.0.1:{port}.{port}");
        let locate = |holders: [Vec<String>; 2]| {
            let nobody = |id| (id, vec!["127.0.0.1:255.1".to_string()]);
            let locations = (0u8..).zip(holders).chain((2u8..14).map(nobody)).collect();
            let store = state.store.read().unwrap();
            let volume = store.find_ec_volume(VolumeId(1)).unwrap();
            volume.merge_shard_locations(locations);
        };
        let batch_delete = async || {
            let request = volume_server_pb::BatchDeleteRequest {
                file_ids: vec!["1,0200000002".to_string()],
                skip_cookie_check: true,
                ..Default::default()
            };
            let deleted = service.batch_delete(Request::new(request)).await;
            deleted.unwrap().into_inner().results.remove(0)
        };
        let delete = || delete_ec_shard_needle_distributed(state, VolumeId(1), NeedleId(2));

        // the second index does not have the delete yet
        let _hangs = DiskQueue::of(&dirs[1]).refuse_for_test();
        locate([vec![hanging.clone(), failing.clone()], vec![]]);
        let result = batch_delete().await;
        assert!(result.error.contains("try again"), "{result:?}");
        let e = delete().await.unwrap_err();
        assert!(is_refused(&e), "{e}");

        // it does not even answer whether the needle is deleted
        let _hangs_too = DiskQueue::of(&dirs[0]).refuse_for_test();
        locate([vec![hanging.clone()], vec![]]);
        let result = batch_delete().await;
        assert!(result.error.contains("try again"), "{result:?}");
        locate([vec![hanging.clone(), failing.clone()], vec![]]);
        let result = batch_delete().await;
        assert!(result.error.contains("try again"), "{result:?}");
        failing_state.maintenance.store(false, Ordering::Relaxed);
        let result = batch_delete().await;
        assert_eq!((result.status, result.error.as_str()), (304, ""));
        failing_state.maintenance.store(true, Ordering::Relaxed);

        // nobody has the shard of the needle, so the holders of the others are asked
        {
            let mut store = state.store.write().unwrap();
            let volume = store.find_ec_volume_mut(VolumeId(1)).unwrap();
            volume.shards[2] = None;
            volume.dat_file_size = 1 << 20;
        }
        locate([vec![], vec![hanging, failing]]);
        let e = delete().await.unwrap_err();
        assert!(is_refused(&e), "{e}");
    }

    /// fs.verify asks every EC shard holder, so a node that does not hold the
    /// shard with the needle's bytes must fetch them from a peer, as Go does.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_volume_needle_status_reads_an_ec_needle_from_a_peer_shard() {
        let (service, tmp) = make_local_service_with_volume("", None);
        let want = needle_status(&service, 11).await.unwrap();
        let _peer = put_ec_1_needle_shard_on_a_peer(&service, &tmp, vec![1], false).await;

        let got = needle_status(&service, 11)
            .await
            .expect("the needle's shard is on a reachable peer");
        assert_eq!(got, want);
    }

    /// The cached map names holders every shard has left, too few to rebuild
    /// anything from: the read asks the master where they are now.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_ec_read_follows_shards_that_moved() {
        use master_pb::lookup_ec_volume_response::EcShardIdLocation;
        let (service, tmp) = make_local_service_with_volume("", None);
        let want = needle_status(&service, 11).await.unwrap();
        generate_and_mount_ec_1(&service, vec![1]).await;
        let (peer_addr, _peer_tmp, _shutdown) =
            serve_ec_1_shards_from_a_peer(&tmp, (0..14).collect(), false).await;
        {
            let mut store = service.state.store.write().unwrap();
            store.unmount_volume(VolumeId(1)).unwrap();
            let left = || vec!["127.0.0.1:255.1".to_string()];
            store
                .find_ec_volume(VolumeId(1))
                .unwrap()
                .merge_shard_locations((0u8..14).map(|sid| (sid, left())).collect());
        }
        needle_status(&service, 11)
            .await
            .expect_err("no master to ask, and no holder answers");

        let port: u32 = peer_addr.rsplit('.').next().unwrap().parse().unwrap();
        let holders = (0..14).map(|shard_id| EcShardIdLocation {
            shard_id,
            locations: vec![master_pb::Location {
                url: format!("127.0.0.1:{port}"),
                grpc_port: port,
                ..Default::default()
            }],
        });
        *service.state.current_master_url.write().await =
            crate::server::handlers::tests::spawn_ec_lookup_master(holders.collect()).await;
        let got = needle_status(&service, 11)
            .await
            .expect("the shards are on a reachable peer");
        assert_eq!(got, want);
    }

    /// The read goes on where the master says that the shards are now, and fails
    /// there in another way.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_ec_read_stays_refused_when_the_shards_moved() {
        use crate::server::store_ec::read_ec_shard_needle_or_miss;
        use crate::storage::disk_queue::{DiskQueue, is_refused};
        use master_pb::lookup_ec_volume_response::EcShardIdLocation;
        let (service, tmp) = make_local_service_with_volume("", None);
        generate_and_mount_ec_1(&service, vec![1]).await;
        let (peer, peer_tmp, _shutdown) =
            serve_ec_1_shards_from_a_peer(&tmp, (0..14).collect(), false).await;
        {
            let mut store = service.state.store.write().unwrap();
            store.unmount_volume(VolumeId(1)).unwrap();
            let holders = (0u8..14).map(|id| (id, vec![peer.clone()])).collect();
            let volume = store.find_ec_volume(VolumeId(1)).unwrap();
            volume.merge_shard_locations(holders);
        }
        let holders = (0..14).map(|shard_id| EcShardIdLocation {
            shard_id,
            locations: vec![master_pb::Location {
                url: "127.0.0.1:255".to_string(),
                grpc_port: 1,
                ..Default::default()
            }],
        });
        *service.state.current_master_url.write().await =
            crate::server::handlers::tests::spawn_ec_lookup_master(holders.collect()).await;
        let _hangs = DiskQueue::of(peer_tmp.path().to_str().unwrap()).refuse_for_test();
        let read = read_ec_shard_needle_or_miss(&service.state, VolumeId(1), NeedleId(11));
        let e = read.await.unwrap_err();
        assert!(is_refused(&e), "{e}");
    }

    /// The shards that make up for a damaged one are looked up also for a needle
    /// whose bytes are all here.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_ec_read_of_a_damaged_local_shard_looks_the_others_up() {
        use crate::server::store_ec::read_ec_shard_needle_distributed;
        use master_pb::lookup_ec_volume_response::EcShardIdLocation;
        let (service, tmp) = make_local_service_with_volume("", None);
        generate_and_mount_ec_1(&service, vec![0]).await;
        let (peer, _peer_tmp, _shutdown) =
            serve_ec_1_shards_from_a_peer(&tmp, (1..14).collect(), false).await;
        {
            let mut store = service.state.store.write().unwrap();
            store.unmount_volume(VolumeId(1)).unwrap();
        }
        let port: u32 = peer.rsplit('.').next().unwrap().parse().unwrap();
        let holders = (1..14).map(|shard_id| EcShardIdLocation {
            shard_id,
            locations: vec![master_pb::Location {
                url: format!("127.0.0.1:{port}"),
                grpc_port: port,
                ..Default::default()
            }],
        });
        *service.state.current_master_url.write().await =
            crate::server::handlers::tests::spawn_ec_lookup_master(holders.collect()).await;

        let shard = tmp.path().join("1.ec00");
        let mut bytes = std::fs::read(&shard).unwrap();
        let body = b"ec-generate";
        let at = bytes.windows(body.len()).position(|w| w == body).unwrap();
        bytes[at] ^= 0xff;
        std::fs::write(&shard, bytes).unwrap();

        let read = read_ec_shard_needle_distributed(&service.state, VolumeId(1), NeedleId(11));
        assert_eq!(read.await.unwrap().unwrap().data, body);
    }

    /// Needle meta answers carry the crc in Go's form, so callers comparing a
    /// needle across Go and Rust servers see the same value.
    #[tokio::test]
    async fn test_needle_meta_crc_matches_go() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        let want = crate::storage::needle::crc::CRC::new(b"ec-generate").legacy_value();
        assert_eq!(needle_status(&service, 11).await.unwrap().crc, want);

        let size = {
            let store = service.state.store.read().unwrap();
            let (_, vol) = store.find_volume(VolumeId(1)).unwrap();
            vol.lookup_needle(NeedleId(11)).unwrap().unwrap()
        };
        let meta = service
            .read_needle_meta(Request::new(volume_server_pb::ReadNeedleMetaRequest {
                volume_id: 1,
                needle_id: 11,
                offset: crate::storage::super_block::SUPER_BLOCK_SIZE as i64,
                size: size.0,
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(meta.crc, want);
    }

    /// The local .ecx still shows the needle live; the peer's answer that it is
    /// deleted must reach fs.verify as Go's ErrorDeleted, not as a missing needle.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_volume_needle_status_reports_a_peer_reported_ec_deletion() {
        let (service, tmp) = make_local_service_with_volume("", None);
        let _peer = put_ec_1_needle_shard_on_a_peer(&service, &tmp, vec![1], true).await;

        let err = needle_status(&service, 11).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unknown, "{err}");
        assert_eq!(err.message(), "already deleted");
    }

    /// A complete lookup places shard 0 nowhere and every other shard on an
    /// unreachable holder.
    fn delist_ec_1_shard_0(service: &VolumeGrpcService) {
        service
            .state
            .store
            .read()
            .unwrap()
            .find_ec_volume(VolumeId(1))
            .unwrap()
            .merge_shard_locations(
                (0u8..14)
                    .map(|sid| {
                        let addrs = if sid == 0 {
                            Vec::new()
                        } else {
                            vec!["127.0.0.1:255.1".to_string()]
                        };
                        (sid, addrs)
                    })
                    .collect(),
            );
    }

    /// The local shards could rebuild needle 11, but the delisted holder of
    /// shard 0 still answers and journaled its delete.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_ec_read_asks_a_delisted_holder_before_rebuilding() {
        let (service, tmp) = make_local_service_with_volume("", None);
        let _peer = put_ec_1_needle_shard_on_a_peer(&service, &tmp, (1..14).collect(), true).await;
        delist_ec_1_shard_0(&service);

        let err = needle_status(&service, 11).await.unwrap_err();
        assert_eq!(err.message(), "already deleted", "{err}");
    }

    /// Delisted holders of shard 0 answer live and deleted: the read must ask
    /// past the live one, since any of them may hold the delete.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_ec_read_asks_every_delisted_holder() {
        let (service, tmp) = make_local_service_with_volume("", None);
        generate_and_mount_ec_1(&service, (1..14).collect()).await;
        let (live, _live_tmp, _live_stop) =
            serve_ec_1_shards_from_a_peer(&tmp, vec![0], false).await;
        let (journaled, _journaled_tmp, _journaled_stop) =
            serve_ec_1_shards_from_a_peer(&tmp, vec![0], true).await;
        {
            let mut store = service.state.store.write().unwrap();
            store.unmount_volume(VolumeId(1)).unwrap();
            let ecv = store.find_ec_volume(VolumeId(1)).unwrap();
            ecv.merge_shard_locations(std::collections::HashMap::from([(
                0,
                vec![live, journaled],
            )]));
            ecv.merge_shard_locations(std::collections::HashMap::from([(0, Vec::new())]));
        }

        let err = needle_status(&service, 11).await.unwrap_err();
        assert_eq!(err.message(), "already deleted", "{err}");
    }

    /// A delisted holder that failed before another answered deleted is
    /// dropped all the same.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_ec_read_drops_a_failed_hint_before_a_deleted_answer() {
        let (service, tmp) = make_local_service_with_volume("", None);
        generate_and_mount_ec_1(&service, (1..14).collect()).await;
        let (journaled, _journaled_tmp, _journaled_stop) =
            serve_ec_1_shards_from_a_peer(&tmp, vec![0], true).await;
        {
            let mut store = service.state.store.write().unwrap();
            store.unmount_volume(VolumeId(1)).unwrap();
            let ecv = store.find_ec_volume(VolumeId(1)).unwrap();
            ecv.merge_shard_locations(std::collections::HashMap::from([(
                0,
                vec!["127.0.0.1:255.1".to_string(), journaled.clone()],
            )]));
            ecv.merge_shard_locations(std::collections::HashMap::from([(0, Vec::new())]));
        }

        let err = needle_status(&service, 11).await.unwrap_err();
        assert_eq!(err.message(), "already deleted", "{err}");
        let store = service.state.store.read().unwrap();
        let hints = store
            .find_ec_volume(VolumeId(1))
            .unwrap()
            .shard_read_hints(0)
            .map(|(hints, _)| hints);
        assert_eq!(hints, Some(vec![journaled]));
    }

    /// A delete made after the delisting went to a listed holder, so the
    /// delisted holder still answers live; the read must not take that answer
    /// over the reconstruction that asks the listed holder.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_ec_read_does_not_take_a_live_answer_from_a_delisted_holder() {
        let (service, tmp) = make_local_service_with_volume("", None);
        generate_and_mount_ec_1(&service, (1..10).collect()).await;
        let (delisted, _delisted_tmp, _delisted_stop) =
            serve_ec_1_shards_from_a_peer(&tmp, vec![0], false).await;
        let (journaled, _journaled_tmp, _journaled_stop) =
            serve_ec_1_shards_from_a_peer(&tmp, vec![10], true).await;
        {
            let mut store = service.state.store.write().unwrap();
            store.unmount_volume(VolumeId(1)).unwrap();
            let ecv = store.find_ec_volume(VolumeId(1)).unwrap();
            ecv.merge_shard_locations(std::collections::HashMap::from([(0, vec![delisted])]));
            ecv.merge_shard_locations(std::collections::HashMap::from([
                (0, Vec::new()),
                (10, vec![journaled]),
            ]));
        }

        let err = needle_status(&service, 11).await.unwrap_err();
        assert_eq!(err.message(), "already deleted", "{err}");
        let store = service.state.store.read().unwrap();
        assert!(
            store
                .find_ec_volume(VolumeId(1))
                .unwrap()
                .shard_read_hints(0)
                .is_some(),
            "a read hint that answered was dropped"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_ec_read_drops_an_unreachable_read_hint_and_rebuilds() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        let want = needle_status(&service, 11).await.unwrap();
        generate_and_mount_ec_1(&service, (1..14).collect()).await;
        {
            let mut store = service.state.store.write().unwrap();
            store.unmount_volume(VolumeId(1)).unwrap();
            store
                .find_ec_volume(VolumeId(1))
                .unwrap()
                .merge_shard_locations(
                    (0u8..14)
                        .map(|sid| (sid, vec!["127.0.0.1:255.1".to_string()]))
                        .collect(),
                );
        }
        delist_ec_1_shard_0(&service);

        let got = needle_status(&service, 11)
            .await
            .expect("the local shards rebuild shard 0");
        assert_eq!(got, want);
        let store = service.state.store.read().unwrap();
        assert_eq!(
            store
                .find_ec_volume(VolumeId(1))
                .unwrap()
                .shard_read_hints(0),
            None
        );
    }

    /// The volumes on the other disks need the store while the disk of an EC volume
    /// is slow to answer a read, a peer's read or a delete.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_ec_reads_wait_for_their_disk_without_the_store_lock() {
        let (service, _tmp) = make_service_with_two_disk_complete_ec_volume(1);
        let state = &service.state;
        let deleted_needles = {
            let store = state.store.read().unwrap();
            let ecv = store.find_ec_volume(VolumeId(1)).unwrap();
            ecv.deleted_needles_for_test()
        };
        let same_service = || VolumeGrpcService {
            state: state.clone(),
        };

        let disk_hangs = deleted_needles.write().unwrap();
        let (reader, peer, deleter) = (state.clone(), same_service(), same_service());
        let read = tokio::spawn(async move {
            let (vid, needle_id) = (VolumeId(1), NeedleId(2));
            crate::server::store_ec::read_ec_shard_needle_or_miss(&reader, vid, needle_id).await
        });
        let peer_read = tokio::spawn(async move {
            peer.volume_ec_shard_read(Request::new(volume_server_pb::VolumeEcShardReadRequest {
                volume_id: 1,
                shard_id: 0,
                size: 8,
                file_key: 2,
                ..Default::default()
            }))
            .await
            .map(|_| ())
        });
        let delete = tokio::spawn(async move {
            deleter
                .volume_ec_blob_delete(Request::new(volume_server_pb::VolumeEcBlobDeleteRequest {
                    volume_id: 1,
                    file_key: 3,
                    ..Default::default()
                }))
                .await
        });
        // The volume and this test have the set, and so does each lookup from when it
        // has let go of the store; the delete has it for its journal as well, and the
        // read in case the disk hangs.
        for _ in 0..500 {
            if Arc::strong_count(&deleted_needles) == 7 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let lookups = Arc::strong_count(&deleted_needles);
        let store_is_free = state.store.try_write().is_ok();
        drop(disk_hangs);

        assert!(store_is_free, "the store waits for the disk");
        assert_eq!(lookups, 7, "not all of them wait for the disk");
        let needle = read.await.unwrap().unwrap().unwrap();
        assert!(needle.data.starts_with(b"test data for needle 2"));
        peer_read.await.unwrap().unwrap();
        delete.await.unwrap().unwrap();
        assert!(deleted_needles.read().unwrap().contains(&NeedleId(3)));
    }

    /// EC volume 1 with the shards 0-2 on one disk, the others on a second one, and
    /// the index on both, with the directories.
    fn make_service_with_an_ec_index_on_two_disks() -> (VolumeGrpcService, TempDir, [String; 2]) {
        let (service, tmp) = make_service_with_two_disk_complete_ec_volume(1);
        let dirs = ["data0", "data1"].map(|d| tmp.path().join(d).to_str().unwrap().to_string());
        for id in 3..7 {
            let shard = format!("1.ec{id:02}");
            std::fs::rename(
                format!("{}/{shard}", dirs[0]),
                format!("{}/{shard}", dirs[1]),
            )
            .unwrap();
        }
        for ext in ["ecx", "ecj", "vif"] {
            std::fs::copy(
                format!("{}/1.{ext}", dirs[1]),
                format!("{}/1.{ext}", dirs[0]),
            )
            .unwrap();
        }
        let mut store = Store::new(NeedleMapKind::InMemory);
        for dir in &dirs {
            let free = MinFreeSpace::Percent(0.0);
            store
                .add_location(dir, dir, 100, DiskType::HardDrive, free, Vec::new())
                .unwrap();
        }
        *service.state.store.write().unwrap() = store;
        (service, tmp, dirs)
    }

    /// Flips a byte of needle 2 in each of these files, or of its parity.
    fn corrupt_needle_2(shard_0: &str, files: &[String]) {
        let shard = std::fs::read(shard_0).unwrap();
        let data = b"test data for needle 2";
        let at = shard.windows(data.len()).position(|w| w == data).unwrap();
        for file in files {
            let mut shard = std::fs::read(file).unwrap();
            shard[at] ^= 0xff;
            std::fs::write(file, shard).unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_ec_read_of_corrupt_bytes_while_a_disk_hangs() {
        use crate::server::store_ec::read_ec_shard_needle_or_miss;
        use crate::storage::disk_queue::{DiskQueue, is_refused};
        // The needle is on shard 0. Without the disk that hangs, the first case has
        // too few shards to rebuild it, and the second too few that are not corrupt.
        for (hanging, corrupt) in [(1, vec![0]), (0, vec![3, 4])] {
            let (service, _tmp, dirs) = make_service_with_an_ec_index_on_two_disks();
            let files: Vec<_> = corrupt
                .iter()
                .map(|id| format!("{}/1.ec{id:02}", dirs[1 - hanging]))
                .collect();
            corrupt_needle_2(&format!("{}/1.ec00", dirs[0]), &files);
            for volume in service
                .state
                .store
                .read()
                .unwrap()
                .find_all_ec_volumes(VolumeId(1))
            {
                let nobody = |id| (id, vec!["127.0.0.1:255.1".to_string()]);
                volume.merge_shard_locations((0u8..14).map(nobody).collect());
            }
            let read = || read_ec_shard_needle_or_miss(&service.state, VolumeId(1), NeedleId(2));
            let hangs = DiskQueue::of(&dirs[hanging]).refuse_for_test();
            let e = read().await.unwrap_err();
            assert!(is_refused(&e), "with {corrupt:?} corrupt: {e}");
            drop(hangs);
            let needle = read().await.unwrap().unwrap();
            assert!(needle.data.starts_with(b"test data for needle 2"));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_ec_requests_while_a_disk_hangs() {
        use crate::server::store_ec::{EcMiss, journal_delete_local, read_ec_shard_needle_or_miss};
        use crate::storage::disk_queue::{DiskQueue, is_refused};
        let (service, _tmp, dirs) = make_service_with_an_ec_index_on_two_disks();
        let state = &service.state;
        let read = |id| read_ec_shard_needle_or_miss(state, VolumeId(1), NeedleId(id));
        {
            let store = state.store.read().unwrap();
            let volumes = store.find_all_ec_volumes(VolumeId(1));
            assert_eq!(volumes.len(), 2);
            let deleted = volumes[0].deleted_needles_for_test();
            deleted.write().unwrap().insert(NeedleId(3));
        }

        let _hangs = DiskQueue::of(&dirs[0]).hang_for_test();
        let needle = read(2).await.unwrap().unwrap();
        assert!(needle.data.starts_with(b"test data for needle 2"));
        let miss = read(3).await.unwrap().unwrap_err();
        assert_eq!(miss, EcMiss::Deleted, "as the disk that hangs has it");
        let delete = journal_delete_local(state, VolumeId(1), NeedleId(2)).await;
        assert!(is_refused(&delete.unwrap_err()));
        for volume in state.store.read().unwrap().find_all_ec_volumes(VolumeId(1)) {
            let deleted = volume.deleted_needles_for_test();
            assert!(!deleted.read().unwrap().contains(&NeedleId(2)));
        }
        let peer_read = service
            .volume_ec_shard_read(Request::new(volume_server_pb::VolumeEcShardReadRequest {
                volume_id: 1,
                shard_id: 0,
                size: 8,
                file_key: 2,
                ..Default::default()
            }))
            .await;
        let refused = peer_read.err().expect("shard 0 is on the disk that hangs");
        assert!(refused.message().contains("does not answer"), "{refused}");

        let _both_hang = DiskQueue::of(&dirs[1]).hang_for_test();
        assert!(is_refused(&read(2).await.unwrap_err()));
    }

    /// The shards on a quarantined disk that hangs are not known to be lost.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_ec_reads_that_lack_a_shard_while_its_disk_hangs() {
        use crate::server::store_ec::read_ec_shard_needle_or_miss;
        use crate::storage::disk_queue::{DiskQueue, is_refused};
        // The needle is on shard 0. Too few shards are left to rebuild it without the
        // disk that hangs, which has the shard itself or others.
        for (hanging, quarantined, lost) in [
            (0, false, vec![1, 2, 3, 4]),
            (0, true, vec![1, 2, 3, 4]),
            (1, true, vec![0]),
        ] {
            let (service, _tmp, dirs) = make_service_with_an_ec_index_on_two_disks();
            {
                let store = service.state.store.read().unwrap();
                let nobody = |id| (id, vec!["127.0.0.1:255.1".to_string()]);
                let volumes = store.find_all_ec_volumes(VolumeId(1));
                for volume in &volumes {
                    volume.merge_shard_locations((0u8..14).map(nobody).collect());
                }
                if quarantined {
                    volumes[hanging].mark_io_quarantined();
                }
            }
            let unmount = volume_server_pb::VolumeEcShardsUnmountRequest {
                volume_id: 1,
                shard_ids: lost.clone(),
                encode_ts_ns: 0,
            };
            let unmount = service.volume_ec_shards_unmount(Request::new(unmount));
            unmount.await.unwrap();
            let hangs = DiskQueue::of(&dirs[hanging]).refuse_for_test();
            let read = read_ec_shard_needle_or_miss(&service.state, VolumeId(1), NeedleId(2));
            let e = read.await.unwrap_err();
            assert!(is_refused(&e), "without {lost:?}: {e}");

            if hanging == 1 {
                let (scrub, ()) = tokio::join!(scrub_ec_volume_1(&service, 5), async {
                    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                    drop(hangs);
                });
                assert!(scrub.details.is_empty(), "{:?}", scrub.details);
            }
        }
    }

    /// A delete that failed part way is in the index of the second disk only. While
    /// the first one hangs, a repeat must not pass for done.
    #[tokio::test(start_paused = true)]
    async fn test_ec_delete_is_not_over_while_the_first_index_hangs() {
        use crate::storage::disk_queue::DiskQueue;
        let (service, _tmp, dirs) = make_service_with_an_ec_index_on_two_disks();
        let state = &service.state;
        let deleted: Vec<_> = {
            let store = state.store.read().unwrap();
            let volumes = store.find_all_ec_volumes(VolumeId(1)).into_iter();
            volumes.map(|v| v.deleted_needles_for_test()).collect()
        };
        deleted[1].write().unwrap().insert(NeedleId(2));
        let batch_delete = async || {
            let request = volume_server_pb::BatchDeleteRequest {
                file_ids: vec!["1,0200000002".to_string()],
                skip_cookie_check: true,
                ..Default::default()
            };
            let deleted = service.batch_delete(Request::new(request)).await;
            deleted.unwrap().into_inner().results.remove(0)
        };

        let hangs = DiskQueue::of(&dirs[0]).hang_for_test();
        let result = batch_delete().await;
        assert!(result.error.contains("try again"), "{result:?}");
        let request = axum::http::Request::delete("/1,0200000002")
            .body(axum::body::Body::empty())
            .unwrap();
        let state = axum::extract::State(state.clone());
        let response = crate::server::handlers::delete_handler(state, request).await;
        assert_eq!(response.status(), 500);
        assert!(!deleted[0].read().unwrap().contains(&NeedleId(2)));

        drop(hangs);
        let result = batch_delete().await;
        assert_eq!((result.status, result.error.as_str()), (202, ""));
        assert!(deleted[0].read().unwrap().contains(&NeedleId(2)));
        let result = batch_delete().await;
        assert_eq!((result.status, result.error.as_str()), (304, ""));
    }

    /// The reads of a shard whose disk hangs have looked the needle up in an index on
    /// another disk, which goes on with the requests of others.
    #[tokio::test(start_paused = true)]
    async fn test_ec_shard_reads_that_hang_leave_the_disk_of_the_index() {
        use crate::storage::disk_queue::{DiskQueue, MAX_DISK_REQUESTS};
        let (service, tmp) = make_service_with_two_disk_complete_ec_volume(1);
        let service = Arc::new(service);
        let path = |d: &str| tmp.path().join(d).to_str().unwrap().to_string();
        let disk = |d: &str| DiskQueue::of(&path(d));
        std::fs::create_dir(path("idx")).unwrap();
        for ext in ["ecx", "ecj"] {
            let of_data = path(&format!("data1/1.{ext}"));
            std::fs::rename(of_data, path(&format!("idx/1.{ext}"))).unwrap();
            let _ = std::fs::remove_file(path(&format!("data0/1.{ext}")));
        }
        let mut store = Store::new(NeedleMapKind::InMemory);
        for dir in ["data0", "data1"] {
            let free = MinFreeSpace::Percent(0.0);
            let (dir, idx) = (path(dir), path("idx"));
            store
                .add_location(&dir, &idx, 100, DiskType::HardDrive, free, Vec::new())
                .unwrap();
        }
        let volume = store.find_ec_volume_with_shard(VolumeId(1), 0).unwrap();
        assert!(Arc::ptr_eq(&volume.index().disk(), &disk("idx")));
        *service.state.store.write().unwrap() = store;
        let hangs = disk("data0").hang_for_test();
        let reads: Vec<_> = (0..MAX_DISK_REQUESTS + 100)
            .map(|_| {
                let service = service.clone();
                tokio::spawn(async move {
                    let read = service.volume_ec_shard_read(Request::new(
                        volume_server_pb::VolumeEcShardReadRequest {
                            volume_id: 1,
                            shard_id: 0,
                            size: 8,
                            file_key: 2,
                            ..Default::default()
                        },
                    ));
                    read.await.map(|_| ())
                })
            })
            .collect();
        // over once all of them wait
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        assert_eq!(disk("idx").hang_for_test().len(), MAX_DISK_REQUESTS);
        assert!(reads.iter().all(|read| !read.is_finished()));
        drop(hangs);
        for read in reads {
            read.await.unwrap().unwrap();
        }
    }

    /// The index of an EC volume can wait for its disk while it is counted, so that
    /// happens on the blocking pool, and the store is free.
    #[test]
    fn test_ec_shards_info_walks_the_index_without_the_store_lock() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let (service, _tmp) = make_service_with_two_disk_complete_ec_volume(1);
            let (release, held) = std::sync::mpsc::channel::<()>();
            let holder = tokio::task::spawn_blocking(move || held.recv());
            let mut info = service.volume_ec_shards_info(Request::new(
                volume_server_pb::VolumeEcShardsInfoRequest { volume_id: 1 },
            ));
            assert!(
                futures::poll!(&mut info).is_pending(),
                "the index is read on a thread of the runtime"
            );
            assert!(service.state.store.try_write().is_ok());
            release.send(()).unwrap();
            holder.await.unwrap().unwrap();
            let info = info.await.unwrap().into_inner();
            assert_eq!((info.file_count, info.ec_shard_infos.len()), (8, 14));
        });
    }

    /// The index of an EC volume can be rewritten once the volume is closed. A walk
    /// that still reads it then counts the volume mounted since, or finds none.
    #[test]
    fn test_ec_shards_info_of_a_volume_closed_during_the_walk() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            for mounted_again in [true, false] {
                let (service, tmp) = make_service_with_two_disk_complete_ec_volume(1);
                let (release, held) = std::sync::mpsc::channel::<()>();
                let holder = tokio::task::spawn_blocking(move || held.recv());
                let mut info = service.volume_ec_shards_info(Request::new(
                    volume_server_pb::VolumeEcShardsInfoRequest { volume_id: 1 },
                ));
                assert!(futures::poll!(&mut info).is_pending());
                {
                    let mut store = service.state.store.write().unwrap();
                    for shard_id in 0..14 {
                        store.unmount_ec_shard(VolumeId(1), shard_id, 0).unwrap();
                    }
                    let ecx = |disk| tmp.path().join(disk).join("1.ecx");
                    let index = std::fs::read(ecx("data1")).unwrap();
                    for disk in ["data0", "data1"] {
                        std::fs::write(ecx(disk), &index[..index.len() / 2]).unwrap();
                    }
                    if mounted_again {
                        store.mount_ec_shard(VolumeId(1), "", 0, "").unwrap();
                    }
                }
                release.send(()).unwrap();
                holder.await.unwrap().unwrap();
                match info.await {
                    Ok(info) => {
                        let info = info.into_inner();
                        assert!(mounted_again);
                        assert_eq!((info.file_count, info.ec_shard_infos.len()), (4, 1));
                    }
                    Err(e) => {
                        assert!(!mounted_again, "{e}");
                        assert_eq!(e.code(), tonic::Code::NotFound);
                    }
                }
            }
        });
    }

    /// The index on the other disk is not read in a place of the first one, or the
    /// other disk takes these places as well when it hangs.
    #[test]
    fn test_ec_lookup_goes_on_as_a_request_of_the_other_disk() {
        use crate::server::store_ec::{
            delete_ec_shard_needle_distributed, read_ec_shard_needle_or_miss,
        };
        use crate::storage::disk_queue::{DiskQueue, is_refused};
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            for deletes in [false, true] {
                let (service, _tmp, dirs) = make_service_with_an_ec_index_on_two_disks();
                let (release, held) = std::sync::mpsc::channel::<()>();
                let holder = tokio::task::spawn_blocking(move || held.recv());
                let state = &service.state;
                let request = async {
                    match deletes {
                        true => delete_ec_shard_needle_distributed(state, VolumeId(1), NeedleId(2))
                            .await
                            .unwrap_err(),
                        false => read_ec_shard_needle_or_miss(state, VolumeId(1), NeedleId(2))
                            .await
                            .unwrap_err(),
                    }
                };
                let mut request = std::pin::pin!(request);
                assert!(futures::poll!(&mut request).is_pending());
                {
                    let mut store = state.store.write().unwrap();
                    for shard_id in 0..3 {
                        store.unmount_ec_shard(VolumeId(1), shard_id, 0).unwrap();
                    }
                    assert_eq!(store.find_all_ec_volumes(VolumeId(1)).len(), 1);
                }
                // What a read of this index finds is not a refusal.
                std::fs::write(format!("{}/1.ecx", dirs[1]), b"").unwrap();
                let _hangs = DiskQueue::of(&dirs[1]).refuse_for_test();
                release.send(()).unwrap();
                holder.await.unwrap().unwrap();
                let e = request.await;
                assert!(is_refused(&e), "{e}");
            }
        });
    }

    /// The index of an EC volume can be rewritten once the volume is closed. A
    /// delete that still reads it then finds the volume gone, not the needle or a
    /// broken index.
    #[tokio::test]
    async fn test_ec_delete_whose_volume_is_closed_during_the_lookup() {
        use crate::server::store_ec::journals_of_live_needle;
        let (service, tmp) = make_service_with_two_disk_complete_ec_volume(1);
        let journals = || ec_journals(&service.state.store.read().unwrap(), VolumeId(1));
        let (of_mounted, of_closed) = (journals(), [journals(), journals()]);
        let lookup_error =
            async |journals| match journals_of_live_needle(journals, NeedleId(2)).await {
                Ok(_) => panic!("the lookup counts"),
                Err(e) => e.kind(),
            };

        let ecx = tmp.path().join("data1/1.ecx");
        let size = std::fs::metadata(&ecx).unwrap().len();
        std::fs::File::create(&ecx).unwrap();
        assert_eq!(
            lookup_error(of_mounted).await,
            std::io::ErrorKind::UnexpectedEof
        );
        for shard_id in 0..14 {
            let mut store = service.state.store.write().unwrap();
            store.unmount_ec_shard(VolumeId(1), shard_id, 0).unwrap();
        }
        let other_needles = vec![0; size as usize];
        for (journals, index) in of_closed.into_iter().zip([Vec::new(), other_needles]) {
            std::fs::write(&ecx, index).unwrap();
            assert_eq!(lookup_error(journals).await, std::io::ErrorKind::NotFound);
        }
    }

    fn quarantine_ec_1(service: &VolumeGrpcService) {
        service
            .state
            .store
            .read()
            .unwrap()
            .find_ec_volume(VolumeId(1))
            .unwrap()
            .mark_io_quarantined();
    }

    /// A quarantined disk is not read while a peer holds the shard: the peer's
    /// answer, here that the needle is deleted, replaces the local copy's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_ec_read_skips_quarantined_local_shards() {
        let (service, tmp) = make_local_service_with_volume("", None);
        let _peer = put_ec_1_needle_shard_on_a_peer(&service, &tmp, (0..14).collect(), true).await;
        needle_status(&service, 11)
            .await
            .expect("healthy local shards answer first");

        quarantine_ec_1(&service);
        let miss = crate::server::store_ec::read_ec_shard_needle_or_miss(
            &service.state,
            VolumeId(1),
            NeedleId(11),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(miss, crate::server::store_ec::EcMiss::Deleted);
    }

    /// Leaves `service` holding `local_shards` of EC volume 1 on a quarantined
    /// disk, with every shard's other holder unreachable.
    async fn quarantine_ec_1_without_peers(service: &VolumeGrpcService, local_shards: Vec<u32>) {
        generate_and_mount_ec_1(service, local_shards).await;
        {
            let mut store = service.state.store.write().unwrap();
            store.unmount_volume(VolumeId(1)).unwrap();
            store
                .find_ec_volume(VolumeId(1))
                .unwrap()
                .merge_shard_locations(
                    (0u8..14)
                        .map(|sid| (sid, vec!["127.0.0.1:255.1".to_string()]))
                        .collect(),
                );
        }
        quarantine_ec_1(service);
    }

    /// When no healthy copy answers, the quarantined shards still serve the read.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_ec_read_falls_back_to_quarantined_shards() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        let want = needle_status(&service, 11).await.unwrap();
        quarantine_ec_1_without_peers(&service, (0..14).collect()).await;

        let got = needle_status(&service, 11)
            .await
            .expect("only the quarantined disk holds the shards");
        assert_eq!(got, want);
    }

    /// Reconstruction falls back to quarantined local shards when the healthy
    /// sources cannot supply enough of them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_ec_read_reconstructs_from_quarantined_shards() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        let want = needle_status(&service, 11).await.unwrap();
        quarantine_ec_1_without_peers(&service, (4..14).collect()).await;

        let got = needle_status(&service, 11)
            .await
            .expect("the needle's shard is gone and only quarantined shards can rebuild it");
        assert_eq!(got, want);
    }

    /// Peers move on to the next holder or reconstruct when a shard sits on a
    /// quarantined disk.
    #[tokio::test]
    async fn test_volume_ec_shard_read_refuses_a_quarantined_shard() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        generate_and_mount_ec_1(&service, vec![0]).await;
        let read = || {
            service.volume_ec_shard_read(Request::new(
                volume_server_pb::VolumeEcShardReadRequest {
                    volume_id: 1,
                    shard_id: 0,
                    offset: 0,
                    size: 8,
                    ..Default::default()
                },
            ))
        };
        assert!(read().await.is_ok());

        quarantine_ec_1(&service);
        match read().await {
            Ok(_) => panic!("a quarantined shard was served"),
            Err(status) => assert_eq!(status.code(), tonic::Code::Unavailable, "{status}"),
        }
    }

    /// A shard mounted onto a quarantined EC volume fails the mount, so a
    /// caller moving it here keeps its source copy.
    #[tokio::test]
    async fn test_volume_ec_shards_mount_refuses_a_quarantined_volume() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        generate_and_mount_ec_1(&service, vec![0]).await;
        quarantine_ec_1(&service);

        let mount = |shard_id: u32, source_disk_type: &str| {
            service.volume_ec_shards_mount(Request::new(
                volume_server_pb::VolumeEcShardsMountRequest {
                    volume_id: 1,
                    shard_ids: vec![shard_id],
                    source_disk_type: source_disk_type.to_string(),
                    ..Default::default()
                },
            ))
        };
        let shard_mounted = |shard_id: ShardId| {
            service
                .state
                .store
                .read()
                .unwrap()
                .find_ec_volume_with_shard(VolumeId(1), shard_id)
                .is_some()
        };
        let disk_types = || {
            let store = service.state.store.read().unwrap();
            let ecv = store.find_ec_volume(VolumeId(1)).unwrap();
            let shard = ecv.shards[0].as_ref().unwrap();
            (ecv.disk_type.clone(), shard.disk_type.clone())
        };
        let before = disk_types();

        let err = mount(1, "").await.unwrap_err();
        assert!(err.message().contains("quarantined"), "{err}");
        assert!(!shard_mounted(1), "the refused shard stayed mounted");

        let err = mount(0, "nvme").await.unwrap_err();
        assert!(err.message().contains("quarantined"), "{err}");
        assert!(
            shard_mounted(0),
            "a refused remount unmounted a shard that was already mounted"
        );
        assert_eq!(
            disk_types(),
            before,
            "a refused remount changed the disk type"
        );
    }

    /// While a quarantined sibling holds the same shard, the result follows
    /// the disk the store picks for the shard: the healthy disk mounts it,
    /// the quarantined one refuses and leaves no copy on the healthy disk.
    #[tokio::test]
    async fn test_volume_ec_shards_mount_beside_a_quarantined_sibling() {
        let (service, tmp) = make_local_service_with_volume("", None);
        generate_and_mount_ec_1(&service, vec![]).await;
        let sibling = TempDir::new().unwrap();
        let dir = sibling.path().to_str().unwrap();
        let picked = {
            let mut store = service.state.store.write().unwrap();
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
            store.locations[0].unmount_ec_shards(VolumeId(1), &[1]);
            for name in ["1.ec01", "1.ecx", "1.ecj", "1.vif"] {
                let src = tmp.path().join(name);
                if src.exists() {
                    std::fs::copy(&src, sibling.path().join(name)).unwrap();
                }
            }
            store.locations[1]
                .mount_ec_shards_with_idx_dir(VolumeId(1), "", &[1], dir, "")
                .unwrap();
            store.locations[1]
                .find_ec_volume(VolumeId(1))
                .unwrap()
                .mark_io_quarantined();
            let picked = store.mount_ec_shard(VolumeId(1), "", 1, "").unwrap();
            if picked == 0 {
                store.locations[0].unmount_ec_shards(VolumeId(1), &[1]);
            }
            picked
        };

        let mounted = service
            .volume_ec_shards_mount(Request::new(volume_server_pb::VolumeEcShardsMountRequest {
                volume_id: 1,
                shard_ids: vec![1],
                ..Default::default()
            }))
            .await;
        let healthy_holds = service.state.store.read().unwrap().locations[0]
            .find_ec_volume(VolumeId(1))
            .is_some_and(|ecv| ecv.has_shard(1));
        assert_eq!(
            mounted.is_ok(),
            picked == 0,
            "mount returned {:?} with disk {picked} picked",
            mounted.err()
        );
        assert_eq!(mounted.is_ok(), healthy_holds);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_set_state_takes_effect_only_once_saved() {
        let (mut service, tmp) = make_local_service_with_volume("", None);
        let path = tmp.path().join("state.pb");
        Arc::get_mut(&mut service.state).unwrap().state_file_path =
            path.to_str().unwrap().to_string();
        let enter = || {
            Request::new(volume_server_pb::SetStateRequest {
                state: Some(volume_server_pb::VolumeServerState {
                    maintenance: true,
                    version: 0,
                }),
            })
        };
        let state = service.state.clone();

        std::fs::create_dir(&path).unwrap();
        service.set_state(enter()).await.unwrap_err();
        assert!(!state.maintenance.load(Ordering::Relaxed));
        assert_eq!(state.state_version.load(Ordering::Relaxed), 0);
        std::fs::remove_dir(&path).unwrap();

        // Opening a FIFO to write waits for a reader, as a slow disk would. It
        // cannot be synced, so this save then fails.
        let tmp_path = tmp.path().join("state.pb.tmp");
        let fifo = std::ffi::CString::new(tmp_path.to_str().unwrap()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o644) }, 0);
        let (finish, finished) = std::sync::mpsc::channel::<()>();
        let disk = std::thread::spawn(move || {
            let held = finished.recv_timeout(std::time::Duration::from_secs(10));
            std::fs::read(&tmp_path).unwrap();
            held.is_ok()
        });
        let service = Arc::new(service);
        let saver = service.clone();
        let saving = tokio::spawn(async move { saver.set_state(enter()).await });
        let mut published_early = false;
        for _ in 0..100 {
            published_early |= state.maintenance.load(Ordering::Relaxed);
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
        let _ = finish.send(());
        saving.await.unwrap().unwrap_err();
        assert!(disk.join().unwrap(), "the save held the runtime worker");
        assert!(
            !published_early && !state.maintenance.load(Ordering::Relaxed),
            "in maintenance before the state was saved"
        );
        assert!(!path.exists() && !tmp.path().join("state.pb.tmp").exists());

        let saved = service.set_state(enter()).await.unwrap();
        let saved = saved.into_inner().state.unwrap();
        assert_eq!(load_state_file(path.to_str().unwrap()), Some(saved.clone()));
        assert!(saved.maintenance && state.maintenance.load(Ordering::Relaxed));
        assert_eq!(state.state_version.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn test_save_replaces_the_state_file() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("state.pb");
        let path = path.to_str().unwrap();
        let old = volume_server_pb::VolumeServerState {
            maintenance: true,
            version: 1,
        };
        let new = volume_server_pb::VolumeServerState {
            maintenance: false,
            version: 2,
        };
        save_state_file(path, &old).unwrap();
        let before = tmp.path().join("before");
        std::fs::hard_link(path, &before).unwrap();
        save_state_file(path, &new).unwrap();

        assert_eq!(load_state_file(before.to_str().unwrap()), Some(old));
        assert_eq!(load_state_file(path), Some(new));
        assert_eq!(std::fs::read_dir(tmp.path()).unwrap().count(), 2);
    }

    /// A shard that fails to mount stops the batch, but the shards mounted
    /// before it are still announced.
    #[tokio::test]
    async fn test_volume_ec_shards_mount_failure_still_announces_earlier_shards() {
        use futures::FutureExt;
        let (service, tmp) = make_local_service_with_volume("", None);
        generate_and_mount_ec_1(&service, vec![0]).await;
        let _ = service.state.volume_state_notify.notified().now_or_never();
        std::fs::remove_file(tmp.path().join("1.ec02")).unwrap();

        service
            .volume_ec_shards_mount(Request::new(
                volume_server_pb::VolumeEcShardsMountRequest {
                    volume_id: 1,
                    shard_ids: vec![1, 2],
                    ..Default::default()
                },
            ))
            .await
            .unwrap_err();
        assert!(
            service
                .state
                .store
                .read()
                .unwrap()
                .find_ec_volume_with_shard(VolumeId(1), 1)
                .is_some()
        );
        assert!(
            service
                .state
                .volume_state_notify
                .notified()
                .now_or_never()
                .is_some(),
            "shard 1 was mounted but the heartbeat was never told"
        );
    }

    /// A volume unmounted before the EC read resolves it is "volume not found",
    /// which fs.verify does not count as a lost needle.
    #[tokio::test]
    async fn test_volume_needle_status_reports_a_vanished_volume_as_not_found() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        service
            .state
            .store
            .write()
            .unwrap()
            .unmount_volume(VolumeId(1))
            .unwrap();

        let miss = crate::server::store_ec::read_ec_shard_needle_or_miss(
            &service.state,
            VolumeId(1),
            NeedleId(11),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(miss, crate::server::store_ec::EcMiss::VolumeNotFound);

        let err = needle_status(&service, 11).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::NotFound, "{err}");
        assert_eq!(err.message(), "volume not found 1");
    }

    /// Go returns ErrorDeleted as a plain error, which fs.verify skips by
    /// message; a NotFound "needle not found" would class it as missing.
    #[tokio::test]
    async fn test_volume_needle_status_reports_deleted_needles_like_go() {
        let (service, _tmp) = make_local_service_with_volume("", None);

        let err = needle_status(&service, 12345).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::NotFound, "{err}");
        assert_eq!(err.message(), "needle not found 12345");

        generate_and_mount_ec_1(&service, (0..14).collect()).await;
        {
            let store = service.state.store.read().unwrap();
            let mut n = Needle {
                id: NeedleId(11),
                cookie: Cookie(0x3344),
                ..Needle::default()
            };
            store
                .delete_volume_needle(VolumeId(1), &mut n, false)
                .unwrap();
        }
        let err = needle_status(&service, 11).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unknown, "{err}");
        assert_eq!(err.message(), "already deleted");

        // The EC copy still has the needle live until its own delete lands.
        service
            .state
            .store
            .write()
            .unwrap()
            .unmount_volume(VolumeId(1))
            .unwrap();
        assert_eq!(needle_status(&service, 11).await.unwrap().cookie, 0x3344);

        service
            .state
            .store
            .write()
            .unwrap()
            .find_ec_volume_mut(VolumeId(1))
            .unwrap()
            .journal_delete(NeedleId(11))
            .unwrap();
        let err = needle_status(&service, 11).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unknown, "{err}");
        assert_eq!(err.message(), "already deleted");

        let err = needle_status(&service, 12345).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::NotFound, "{err}");
        assert_eq!(err.message(), "needle not found 12345");
    }

    /// Volume 1 as EC only, all 14 shards local: needle 11 (cookie 0x3344) and
    /// chunk manifest needle 12 (cookie 0x5566).
    async fn ec_1_with_a_manifest_needle() -> (VolumeGrpcService, TempDir) {
        let (service, tmp) = make_local_service_with_volume("", None);
        {
            let store = service.state.store.read().unwrap();
            let (_, volume) = store.find_volume(VolumeId(1)).unwrap();
            let data = br#"{"size":1234,"chunks":[]}"#.to_vec();
            let mut manifest = Needle {
                id: NeedleId(12),
                cookie: Cookie(0x5566),
                data_size: data.len() as u32,
                data,
                ..Needle::default()
            };
            manifest.set_is_chunk_manifest();
            volume.write_needle(&mut manifest, true, false).unwrap();
            volume.sync_to_disk().unwrap();
        }
        generate_and_mount_ec_1(&service, (0..14).collect()).await;
        service
            .state
            .store
            .write()
            .unwrap()
            .unmount_volume(VolumeId(1))
            .unwrap();
        (service, tmp)
    }

    async fn batch_delete_1(
        service: &VolumeGrpcService,
        needle_id: u64,
        cookie: u32,
        skip_cookie_check: bool,
    ) -> (i32, String) {
        let fid = needle::FileId::new(VolumeId(1), NeedleId(needle_id), Cookie(cookie));
        let resp = service
            .batch_delete(Request::new(volume_server_pb::BatchDeleteRequest {
                file_ids: vec![fid.to_string()],
                skip_cookie_check,
                fsync: false,
                skip_replica_check: false,
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(resp.results.len(), 1, "{:?}", resp.results);
        let r = &resp.results[0];
        (r.status, r.error.clone())
    }

    #[tokio::test]
    async fn batch_delete_in_maintenance_answers_like_go() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        service.state.maintenance.store(true, Ordering::Relaxed);
        let fid = needle::FileId::new(VolumeId(1), NeedleId(1), Cookie(1));
        let err = service
            .batch_delete(Request::new(volume_server_pb::BatchDeleteRequest {
                file_ids: vec![fid.to_string()],
                skip_cookie_check: true,
                fsync: false,
                skip_replica_check: false,
            }))
            .await
            .expect_err("a server in maintenance mode must refuse a batch delete");
        assert_eq!(err.code(), tonic::Code::Unknown);
        assert!(err.message().contains("is in maintenance mode"), "{err}");
    }

    /// A batch delete only needs the needle's cookie, which is stored in the
    /// header, so it must not read the payload.
    #[tokio::test]
    async fn batch_delete_reads_needle_meta_only() {
        use crate::storage::volume::needle_read_hook;
        use std::sync::Mutex;

        const ID: u64 = 0x6e7a_0b01;
        let (service, _tmp) = make_local_service_with_volume("", None);
        let data = vec![7u8; 512 * 1024];
        let mut n = Needle {
            id: NeedleId(ID),
            cookie: Cookie(0x3344),
            data: data.clone(),
            data_size: data.len() as u32,
            ..Needle::default()
        };
        service
            .state
            .store
            .write()
            .unwrap()
            .write_volume_needle(VolumeId(1), &mut n, false)
            .unwrap();

        let reads = Arc::new(Mutex::new(Vec::new()));
        let _hook = needle_read_hook::register(NeedleId(ID), {
            let reads = reads.clone();
            move |len| reads.lock().unwrap().push(len)
        });

        let (status, _) = batch_delete_1(&service, ID, 0x3345, false).await;
        assert_eq!(status, 400);
        let (status, error) = batch_delete_1(&service, ID, 0x3344, false).await;
        assert_eq!(status, 202, "{error}");

        let reads = reads.lock().unwrap().clone();
        assert!(
            !reads.is_empty() && reads.iter().all(|&len| len < 4096),
            "a batch delete must not read the needle's payload ({} bytes): {reads:?}",
            data.len()
        );
    }

    /// Go does not look at the context of the request, so the rest of the files is
    /// deleted as well when the client gives up.
    #[tokio::test]
    async fn batch_delete_goes_on_when_its_client_leaves() {
        const FIRST_ID: u64 = 0x6e7a_0b10;
        let (service, _tmp) = make_local_service_with_volume("", None);
        let mut file_ids = Vec::new();
        for id in FIRST_ID..FIRST_ID + 3 {
            let mut n = Needle {
                id: NeedleId(id),
                cookie: Cookie(0x3344),
                data: b"data".to_vec(),
                data_size: 4,
                ..Needle::default()
            };
            let mut store = service.state.store.write().unwrap();
            store.write_volume_needle(VolumeId(1), &mut n, false).unwrap();
            file_ids.push(needle::FileId::new(VolumeId(1), n.id, n.cookie).to_string());
        }
        let left = || {
            let store = service.state.store.read().unwrap();
            let live = |id: &u64| {
                let mut n = Needle {
                    id: NeedleId(*id),
                    ..Needle::default()
                };
                store.read_volume_needle(VolumeId(1), &mut n).is_ok()
            };
            (FIRST_ID..FIRST_ID + 3).filter(live).count()
        };
        assert_eq!(left(), 3);

        let mut call = service.batch_delete(Request::new(volume_server_pb::BatchDeleteRequest {
            file_ids,
            skip_cookie_check: false,
            fsync: false,
            skip_replica_check: true,
        }));
        assert!(futures::poll!(call.as_mut()).is_pending());
        drop(call);

        for _ in 0..500 {
            if left() == 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(left(), 0);
    }

    #[tokio::test]
    async fn batch_delete_of_an_empty_file_needs_its_cookie() {
        const ID: u64 = 0x6e7a_0b02;
        let (service, _tmp) = make_local_service_with_volume("", None);
        let mut n = Needle {
            id: NeedleId(ID),
            cookie: Cookie(0x3344),
            ..Needle::default()
        };
        service
            .state
            .store
            .write()
            .unwrap()
            .write_volume_needle(VolumeId(1), &mut n, false)
            .unwrap();

        let (status, error) = batch_delete_1(&service, ID, 0x3345, false).await;
        assert_eq!(status, 400, "{error}");
        assert_eq!(needle_status(&service, ID).await.unwrap().cookie, 0x3344);
        // Like Go, a delete that frees no bytes answers 304.
        let (status, error) = batch_delete_1(&service, ID, 0x3344, false).await;
        assert_eq!(status, 304, "{error}");
        assert!(needle_status(&service, ID).await.is_err());
    }

    /// Go's TestBatchDeleteWithCookiesCancelsAWriteInItsFsyncWindow: a batch
    /// delete that checks the cookie finds nothing while the write it undoes is
    /// still queued, yet that write must not land live afterwards.
    #[tokio::test]
    async fn batch_delete_with_its_cookie_cancels_a_pending_write() {
        const ID: u64 = 0x6e7a_0b03;
        let (service, _tmp) = make_local_service_with_volume("", None);
        for (cookie, cancelled) in [(0x3344, true), (0x3345, false)] {
            let pending = {
                let store = service.state.store.read().unwrap();
                let (_, vol) = store.find_volume(VolumeId(1)).unwrap();
                vol.track_pending_write(&Needle {
                    id: NeedleId(ID),
                    cookie: Cookie(0x3344),
                    ..Needle::default()
                })
            };
            let (status, error) = batch_delete_1(&service, ID, cookie, false).await;
            assert_eq!(status, 404, "{error}");
            assert_eq!(pending.is_cancelled(), cancelled, "cookie {cookie:x}");
        }
    }

    /// Go's TestBatchDeleteWithCookiesRefusedLeavesAnUploadComingIn: a volume
    /// that refuses deletes answers the refusal and leaves the pending write.
    #[tokio::test]
    async fn batch_delete_with_its_cookie_refused_leaves_a_pending_write() {
        const ID: u64 = 0x6e7a_0b04;
        let (service, _tmp) = make_local_service_with_volume("", None);
        let pending = {
            let store = service.state.store.read().unwrap();
            let (_, vol) = store.find_volume(VolumeId(1)).unwrap();
            vol.set_no_write_or_delete(true);
            vol.track_pending_write(&Needle {
                id: NeedleId(ID),
                cookie: Cookie(0x3344),
                ..Needle::default()
            })
        };
        let (status, error) = batch_delete_1(&service, ID, 0x3344, false).await;
        assert_eq!(status, 500, "{error}");
        assert_eq!(error, "volume 1 is read only");
        assert!(!pending.is_cancelled());
    }

    /// Go's TestBatchDelete_WaitsForEveryReplica: a replica the master no
    /// longer lists would miss the delete, so the delete waits for it.
    #[tokio::test]
    async fn test_batch_delete_waits_for_every_replica() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        {
            let mut store = service.state.store.write().unwrap();
            store
                .add_volume(
                    VolumeId(2),
                    DiskType::HardDrive,
                    &VolumeSpec {
                        replica_placement: Some(
                            crate::storage::super_block::ReplicaPlacement::from_string("001")
                                .unwrap(),
                        ),
                        ..Default::default()
                    },
                )
                .unwrap();
            let mut n = Needle {
                id: NeedleId(1),
                cookie: Cookie(0x3344),
                data: b"hello".to_vec(),
                data_size: 5,
                ..Needle::default()
            };
            store
                .write_volume_needle(VolumeId(2), &mut n, false)
                .unwrap();
            for id in [2, 3] {
                let mut n = Needle {
                    id: NeedleId(id),
                    cookie: Cookie(0x3344),
                    data: b"hello".to_vec(),
                    data_size: 5,
                    ..Needle::default()
                };
                store
                    .write_volume_needle(VolumeId(2), &mut n, false)
                    .unwrap();
            }
        }

        let urls = Arc::new(std::sync::Mutex::new(vec!["127.0.0.1:1"]));
        let min_writable_copies = Arc::new(std::sync::atomic::AtomicU32::new(0));
        *service.state.current_master_url.write().await =
            crate::server::handlers::tests::spawn_lookup_master({
                let urls = urls.clone();
                let min_writable_copies = min_writable_copies.clone();
                move |vid| {
                    let locations = urls
                        .lock()
                        .unwrap()
                        .iter()
                        .map(|url| master_pb::Location {
                            url: url.to_string(),
                            ..Default::default()
                        })
                        .collect();
                    let mut answer =
                        crate::server::handlers::tests::lookup_answer(vid, locations, "");
                    answer.volume_id_locations[0].min_writable_copies =
                        min_writable_copies.load(std::sync::atomic::Ordering::SeqCst);
                    Ok(answer)
                }
            })
            .await;

        let service = &service;
        let delete = |id: u64| async move {
            let fid = needle::FileId::new(VolumeId(2), NeedleId(id), Cookie(0x3344)).to_string();
            let resp = service
                .batch_delete(Request::new(volume_server_pb::BatchDeleteRequest {
                    file_ids: vec![fid],
                    skip_cookie_check: true,
                    fsync: false,
                    skip_replica_check: id == 3,
                }))
                .await
                .unwrap()
                .into_inner();
            assert_eq!(resp.results.len(), 1, "{:?}", resp.results);
            (resp.results[0].status, resp.results[0].error.clone())
        };

        let (status, error) = delete(1).await;
        assert_eq!(status, 503, "{error}");
        assert!(error.contains("replication copy count"), "{error}");
        {
            let store = service.state.store.read().unwrap();
            let (_, v) = store.find_volume(VolumeId(2)).unwrap();
            let mut n = Needle {
                id: NeedleId(1),
                ..Needle::default()
            };
            v.read_needle(&mut n)
                .expect("needle deleted while a replica was offline");
        }

        let (status, error) = delete(3).await;
        assert_eq!(status, 202, "a delete skipping the replica check: {error}");

        urls.lock().unwrap().push("127.0.0.2:8080");
        let (status, error) = delete(1).await;
        assert_eq!(status, 202, "{error}");

        // a volume grown degraded is complete with the copies the master asks for
        urls.lock().unwrap().pop();
        min_writable_copies.store(1, std::sync::atomic::Ordering::SeqCst);
        let (status, error) = delete(2).await;
        assert_eq!(status, 202, "{error}");
    }

    /// Go's TestBatchDeleteFsyncsOnlyWhenAsked.
    #[tokio::test]
    async fn test_batch_delete_fsyncs_only_when_asked() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        for (id, fsync) in [(0x6e7a_0c01u64, false), (0x6e7a_0c02, true)] {
            let mut n = Needle {
                id: NeedleId(id),
                cookie: Cookie(0x3344),
                data: b"chunk".to_vec(),
                data_size: 5,
                ..Needle::default()
            };
            service
                .state
                .store
                .write()
                .unwrap()
                .write_volume_needle(VolumeId(1), &mut n, false)
                .unwrap();
            let syncs = || {
                let store = service.state.store.read().unwrap();
                let (_, vol) = store.find_volume(VolumeId(1)).unwrap();
                vol.sync_counts_for_test()
            };
            let before = syncs();
            let fid = needle::FileId::new(VolumeId(1), NeedleId(id), Cookie(0x3344));
            let resp = service
                .batch_delete(Request::new(volume_server_pb::BatchDeleteRequest {
                    file_ids: vec![fid.to_string()],
                    skip_cookie_check: true,
                    fsync,
                    skip_replica_check: false,
                }))
                .await
                .unwrap()
                .into_inner();
            assert_eq!(resp.results[0].status, 202, "{:?}", resp.results);
            let after = syncs();
            if fsync {
                assert!(
                    after.0 > before.0 && after.1 > before.1,
                    "the tombstone was not synced: {before:?} -> {after:?}"
                );
            } else {
                assert_eq!(
                    after, before,
                    "a delete that did not ask for fsync paid for one"
                );
            }
        }
    }

    const GO_EC_NEEDLE_NOT_FOUND: &str =
        "locate in local ec volume: FindNeedleFromEcx: needle not found";

    /// Go's TestBatchDelete_AlreadyDeletedEcNeedleIsNotAnError: the filer skips
    /// the cookie check, and a repeat delete must not read as a failure.
    #[tokio::test]
    async fn test_batch_delete_already_deleted_ec_needle_is_not_an_error() {
        let (service, _tmp) = ec_1_with_a_manifest_needle().await;
        service
            .state
            .store
            .write()
            .unwrap()
            .find_ec_volume_mut(VolumeId(1))
            .unwrap()
            .journal_delete(NeedleId(11))
            .unwrap();

        assert_eq!(
            batch_delete_1(&service, 11, 0x3344, true).await,
            (304, String::new())
        );
        assert_eq!(
            batch_delete_1(&service, 11, 0x3344, false).await,
            (404, "already deleted".to_string())
        );
    }

    /// A deletion only the peer holding the needle's shard knows of is still 304.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_batch_delete_peer_reported_ec_deletion_is_not_an_error() {
        let (service, tmp) = make_local_service_with_volume("", None);
        let _peer = put_ec_1_needle_shard_on_a_peer(&service, &tmp, vec![1], true).await;

        assert_eq!(
            batch_delete_1(&service, 11, 0x3344, true).await,
            (304, String::new())
        );
    }

    #[tokio::test]
    async fn test_batch_delete_missing_ec_needle_reports_go_error() {
        let (service, _tmp) = ec_1_with_a_manifest_needle().await;

        assert_eq!(
            batch_delete_1(&service, 12345, 0x3344, false).await,
            (404, GO_EC_NEEDLE_NOT_FOUND.to_string())
        );
        assert_eq!(
            batch_delete_1(&service, 12345, 0x3344, true).await,
            (500, GO_EC_NEEDLE_NOT_FOUND.to_string())
        );
    }

    /// Go discards the fid cookie when skipping, so a mismatch deletes.
    #[tokio::test]
    async fn test_batch_delete_ec_cookie_is_checked_only_when_asked() {
        let (service, _tmp) = ec_1_with_a_manifest_needle().await;

        assert_eq!(
            batch_delete_1(&service, 11, 0x9999, false).await,
            (400, "File Random Cookie does not match.".to_string())
        );
        let (status, error) = batch_delete_1(&service, 11, 0x9999, true).await;
        assert_eq!((status, error.as_str()), (202, ""));
        assert_eq!(
            batch_delete_1(&service, 11, 0x3344, true).await,
            (304, String::new())
        );
    }

    /// Writes other garbage to each shard at `body` of `ec_1_with_a_manifest_needle`,
    /// moved by `offset`, so that none can make up for it.
    fn damage_ec_1(tmp: &TempDir, body: &[u8], offset: isize, length: usize) {
        let ec00 = std::fs::read(tmp.path().join("1.ec00")).unwrap();
        let at = ec00.windows(body.len()).position(|w| w == body).unwrap();
        let at = at.checked_add_signed(offset).unwrap();
        for id in 0..14u8 {
            let path = tmp.path().join(format!("1.ec{id:02}"));
            let mut bytes = std::fs::read(&path).unwrap();
            bytes[at..at + length].fill(0x51u8.wrapping_add(id.wrapping_mul(id).wrapping_mul(7)));
            std::fs::write(path, bytes).unwrap();
        }
    }

    /// A damaged id in the header must not send the delete to another needle.
    #[tokio::test]
    async fn test_batch_delete_ec_needle_with_a_damaged_id() {
        let (service, tmp) = ec_1_with_a_manifest_needle().await;
        // before the sizes of the record and of the data
        let id_at = -8 - NEEDLE_ID_SIZE as isize;
        damage_ec_1(&tmp, b"ec-generate", id_at, NEEDLE_ID_SIZE);

        let (status, error) = batch_delete_1(&service, 11, 0x3344, false).await;
        assert_eq!((status, error.as_str()), (202, ""));
        assert_eq!(
            batch_delete_1(&service, 11, 0x3344, true).await,
            (304, String::new())
        );
    }

    /// A damaged needle can be deleted when its cookie is not asked for.
    #[tokio::test]
    async fn test_batch_delete_damaged_ec_needle() {
        let (service, tmp) = ec_1_with_a_manifest_needle().await;
        damage_ec_1(&tmp, b"ec-generate", 0, b"ec-generate".len());

        assert_eq!(batch_delete_1(&service, 11, 0x3344, false).await.0, 404);
        let (status, error) = batch_delete_1(&service, 11, 0x3344, true).await;
        assert_eq!((status, error.as_str()), (202, ""));
        assert_eq!(
            batch_delete_1(&service, 11, 0x3344, true).await,
            (304, String::new())
        );
    }

    /// The filer deletes a manifest chunk's own fid, with the cookie check skipped.
    #[tokio::test]
    async fn test_batch_delete_ec_manifest_is_refused_only_with_the_cookie_check() {
        let (service, _tmp) = ec_1_with_a_manifest_needle().await;

        assert_eq!(
            batch_delete_1(&service, 12, 0x5566, false).await,
            (
                406,
                "ChunkManifest: not allowed in batch delete mode.".to_string()
            )
        );
        let (status, error) = batch_delete_1(&service, 12, 0x5566, true).await;
        assert_eq!((status, error.as_str()), (202, ""));
        assert_eq!(
            batch_delete_1(&service, 12, 0x5566, false).await,
            (404, "already deleted".to_string())
        );
    }

    /// Go's TestDeleteHandlerOnEcVolume: an HTTP delete on an EC volume answers
    /// as one on a normal volume does.
    #[tokio::test]
    async fn test_http_delete_on_ec_volume() {
        let (service, _tmp) = ec_1_with_a_manifest_needle().await;
        let plain_size = {
            let store = service.state.store.read().unwrap();
            let ecv = store.find_ec_volume(VolumeId(1)).unwrap();
            ecv.find_needle_from_ecx(NeedleId(11)).unwrap().unwrap().1.0
        };
        let refused = r#"{"error":"File Random Cookie does not match."}"#.to_string();
        for (needle_id, cookie, status, body) in [
            (12345, 0x3344, 404, r#"{"size":0}"#.to_string()),
            (11, 0x9999, 400, refused.clone()),
            (11, 0, 400, refused.clone()),
            (12, 0, 400, refused),
            (11, 0x3344, 202, format!(r#"{{"size":{plain_size}}}"#)),
            (12, 0x5566, 202, r#"{"size":1234}"#.to_string()),
        ] {
            let fid = needle::FileId::new(VolumeId(1), NeedleId(needle_id), Cookie(cookie));
            let request = axum::http::Request::builder()
                .method(axum::http::Method::DELETE)
                .uri(format!("/{fid}"))
                .body(axum::body::Body::empty())
                .unwrap();
            let response = crate::server::handlers::delete_handler(
                axum::extract::State(service.state.clone()),
                request,
            )
            .await;
            assert_eq!(response.status().as_u16(), status, "{fid}");
            let answered = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            assert_eq!(String::from_utf8_lossy(&answered), body, "{fid}");
        }
    }

    /// Batch atomicity: mount pre-validates the ENTIRE shard_ids before
    /// acquiring the write lock or mounting anything. A batch like [0, 32]
    /// must fail with InvalidArgument and mount NOTHING — not the valid
    /// prefix (shard 0). Regression test for the in-loop validation that
    /// mounted 0 then returned InvalidArgument, skipping the sidecar reload
    /// + notify.
    #[tokio::test]
    async fn test_mount_rejects_invalid_batch_without_partial_mutation() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        service
            .volume_ec_shards_generate(Request::new(
                volume_server_pb::VolumeEcShardsGenerateRequest {
                    volume_id: 1,
                    collection: String::new(),
                },
            ))
            .await
            .unwrap();

        let err = service
            .volume_ec_shards_mount(Request::new(volume_server_pb::VolumeEcShardsMountRequest {
                volume_id: 1,
                collection: String::new(),
                shard_ids: vec![0, 32],
                source_disk_type: String::new(),
                recover_missing_index: false,
            }))
            .await
            .expect_err("batch with shard 32 must be rejected");
        assert_eq!(err.code(), tonic::Code::InvalidArgument, "{}", err);

        // No partial mutation: shard 0 must NOT be mounted.
        let store = service.state.store.read().unwrap();
        assert!(
            store.find_ec_volume_with_shard(VolumeId(1), 0).is_none(),
            "invalid batch must mount nothing, but shard 0 is mounted"
        );
    }

    /// Batch atomicity (unmount side): unmount pre-validates the ENTIRE
    /// shard_ids after admin auth but before the write lock / mutation. A
    /// batch like [0, 32] must fail with InvalidArgument and unmount NOTHING.
    #[tokio::test]
    async fn test_unmount_rejects_invalid_batch_without_partial_mutation() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        service
            .volume_ec_shards_generate(Request::new(
                volume_server_pb::VolumeEcShardsGenerateRequest {
                    volume_id: 1,
                    collection: String::new(),
                },
            ))
            .await
            .unwrap();
        service
            .volume_ec_shards_mount(Request::new(volume_server_pb::VolumeEcShardsMountRequest {
                volume_id: 1,
                collection: String::new(),
                shard_ids: (0..14).collect(),
                source_disk_type: String::new(),
                recover_missing_index: false,
            }))
            .await
            .unwrap();

        let err = service
            .volume_ec_shards_unmount(Request::new(
                volume_server_pb::VolumeEcShardsUnmountRequest {
                    volume_id: 1,
                    shard_ids: vec![0, 32],
                    encode_ts_ns: 0,
                },
            ))
            .await
            .expect_err("batch with shard 32 must be rejected");
        assert_eq!(err.code(), tonic::Code::InvalidArgument, "{}", err);

        // No partial mutation: shard 0 must STILL be mounted.
        let store = service.state.store.read().unwrap();
        assert!(
            store.find_ec_volume_with_shard(VolumeId(1), 0).is_some(),
            "invalid unmount batch must unmount nothing, but shard 0 is gone"
        );
    }

    /// Two locations, one vid: the split-disk / cross-disk-reconcile layout
    /// `build_split_disk_store` exercises in store_ec_reconcile.rs. Neither
    /// disk holds a `.dat`, so each disk's orphan shard survives
    /// `check_orphaned_shards` and `Store::add_location`'s automatic
    /// `reconcile_ec_shards_across_disks()` mounts it against its own disk,
    /// pointing at the sibling's `.ecx` -- the same layout a real
    /// seaweedfs/seaweedfs#9212 report produces.
    fn make_local_service_with_split_disk_ec_volume(vid_raw: u32) -> (VolumeGrpcService, TempDir) {
        SplitDiskEcFixture::new(vid_raw).build()
    }

    /// Knobs on the two-location layout above, so one fixture can produce the
    /// shapes the scrub tests need. `new()` reproduces the layout exactly as
    /// `make_local_service_with_split_disk_ec_volume` has always built it; every
    /// field is a deliberate departure from it.
    struct SplitDiskEcFixture {
        vid_raw: u32,
        /// Collection the files and mounted volume carry; the delete tests use
        /// unique names so parallel tests under `""` share no gauge labels.
        collection: &'static str,
        /// Which shard id each disk gets. Which disk holds the shard a needle
        /// actually spans is the whole difference between reaching one disk and
        /// reaching both, so the LOCAL/CHECKSUM tests move shard 0 to disk 1.
        dir0_shard_id: u8,
        dir1_shard_id: u8,
        /// dir0's own `.vif` encode identity. `None` writes NO `.vif` in dir0 at
        /// all -- the original layout, where `locate_vif_path` falls through to
        /// dir1's copy and both runtimes therefore agree. `Some(ts)` writes one,
        /// which is what lets the two disks disagree and drives the identity
        /// fence in `merge_ec_runtimes`.
        dir0_encode_ts_ns: Option<i64>,
        dir1_encode_ts_ns: i64,
        /// `false` writes the original 20 zero bytes: a structurally invalid
        /// index, so every scrub that walks it reports something. `true` writes
        /// one well-formed TOMBSTONE entry instead -- a deleted needle, which the
        /// walk skips -- so a FULL/READS scrub of this volume is CLEAN and a
        /// test can pin a clean-to-broken transition rather than a message.
        clean_index: bool,
        /// Where the generation-0 `.ecsum` is written. Its per-shard checksums
        /// do not describe the placeholder bytes, so a CHECKSUM scrub reports
        /// every shard it actually reads. With `Nowhere`, `bitrot_status` is
        /// `Off` on both disks and `EcChecksumScrubPlan::run` returns clean
        /// before touching a handle.
        bitrot_sidecar: SidecarPlacement,
    }

    /// Which disks get the `.ecsum`. The sidecar is deliberately NOT mirrored
    /// in production (`Store::ec_metadata_dirs` exists so one copy stays
    /// reachable rather than being duplicated), and at mount `EcVolume::new`
    /// resolves it with no sibling directories -- so `Dir1Only` is not an
    /// artificial shape, it is what a volume server looks like after any
    /// restart when the one copy happens to live on the non-anchor disk.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum SidecarPlacement {
        Nowhere,
        BothDisks,
        Dir1Only,
    }

    impl SplitDiskEcFixture {
        fn new(vid_raw: u32) -> Self {
            SplitDiskEcFixture {
                vid_raw,
                collection: "",
                dir0_shard_id: 0,
                dir1_shard_id: 1,
                dir0_encode_ts_ns: None,
                dir1_encode_ts_ns: 0,
                clean_index: false,
                bitrot_sidecar: SidecarPlacement::Nowhere,
            }
        }

        fn build(self) -> (VolumeGrpcService, TempDir) {
            make_local_service_with_split_disk_ec_volume_from(self)
        }
    }

    fn make_local_service_with_split_disk_ec_volume_from(
        cfg: SplitDiskEcFixture,
    ) -> (VolumeGrpcService, TempDir) {
        let SplitDiskEcFixture {
            vid_raw,
            collection,
            dir0_shard_id,
            dir1_shard_id,
            dir0_encode_ts_ns,
            dir1_encode_ts_ns,
            clean_index,
            bitrot_sidecar,
        } = cfg;

        let tmp = TempDir::new().unwrap();
        let dir0 = tmp.path().join("data0");
        let dir1 = tmp.path().join("data1");
        std::fs::create_dir_all(&dir0).unwrap();
        std::fs::create_dir_all(&dir1).unwrap();
        let file = |dir: &std::path::Path, ext: &str| {
            format!(
                "{}{}",
                crate::storage::volume::volume_file_name(
                    dir.to_str().unwrap(),
                    collection,
                    VolumeId(vid_raw),
                ),
                ext
            )
        };

        let ec_vif = |encode_ts_ns: i64| crate::storage::volume::VifVolumeInfo {
            version: 3,
            ec_shard_config: Some(crate::storage::volume::VifEcShardConfig {
                data_shards: 10,
                parity_shards: 4,
                encode_ts_ns,
                ..Default::default()
            }),
            ..Default::default()
        };

        // dir0: one shard, no .ecx.
        std::fs::write(
            file(&dir0, &format!(".ec{:02}", dir0_shard_id)),
            b"shard data nonempty",
        )
        .unwrap();
        if let Some(ts) = dir0_encode_ts_ns {
            std::fs::write(
                file(&dir0, ".vif"),
                serde_json::to_string(&ec_vif(ts)).unwrap(),
            )
            .unwrap();
        }
        // dir1: one shard plus the index files.
        std::fs::write(
            file(&dir1, &format!(".ec{:02}", dir1_shard_id)),
            b"shard data nonempty",
        )
        .unwrap();
        let ecx = if clean_index {
            let mut buf: Vec<u8> = Vec::new();
            crate::storage::idx::write_index_entry(
                &mut buf,
                crate::storage::types::NeedleId(1),
                crate::storage::types::Offset::from_actual_offset(0),
                crate::storage::types::TOMBSTONE_FILE_SIZE,
            )
            .unwrap();
            buf
        } else {
            vec![0u8; 20]
        };
        std::fs::write(file(&dir1, ".ecx"), ecx).unwrap();
        std::fs::write(file(&dir1, ".ecj"), b"").unwrap();
        std::fs::write(
            file(&dir1, ".vif"),
            serde_json::to_string(&ec_vif(dir1_encode_ts_ns)).unwrap(),
        )
        .unwrap();

        if bitrot_sidecar != SidecarPlacement::Nowhere {
            use crate::pb::volume_server_pb::{
                ChecksumAlgorithm, EcBitrotProtection, EcShardChecksums,
            };
            use crate::storage::erasure_coding::ec_bitrot;
            let prot = EcBitrotProtection {
                algorithm: ChecksumAlgorithm::ChecksumCrc32c as i32,
                block_size: ec_bitrot::DEFAULT_BITROT_BLOCK_SIZE as u32,
                generation: 0,
                ec_shard_config: Some(ec_bitrot::ec_shard_config(10, 4, 0)),
                shards: (0..14u32)
                    .map(|shard_id| EcShardChecksums {
                        shard_id,
                        covered_size: 4,
                        block_crc32c: vec![0u8; 4],
                    })
                    .collect(),
                encode_uuid: vec![0u8; 16],
            };
            // Each runtime resolves its sidecar from its own directory at mount
            // (`load_bitrot_for_generation` gets no sibling dirs there), so a
            // disk that gets no copy here mounts `BitrotStatus::Off`.
            let sidecar_dirs: Vec<&std::path::Path> = match bitrot_sidecar {
                SidecarPlacement::Nowhere => Vec::new(),
                SidecarPlacement::BothDisks => vec![dir0.as_path(), dir1.as_path()],
                SidecarPlacement::Dir1Only => vec![dir1.as_path()],
            };
            for d in sidecar_dirs {
                let base = file(d, "");
                ec_bitrot::save_bitrot_sidecar(&ec_bitrot::bitrot_sidecar_path(&base, 0), &prot)
                    .unwrap();
            }
        }

        let mut store = Store::new(NeedleMapKind::InMemory);
        for d in [&dir0, &dir1] {
            store
                .add_location(
                    d.to_str().unwrap(),
                    d.to_str().unwrap(),
                    100,
                    DiskType::HardDrive,
                    MinFreeSpace::Percent(0.0),
                    Vec::new(),
                )
                .unwrap();
        }

        (split_disk_grpc_service(store), tmp)
    }

    /// Wrap a hand-built two-location `Store` in the full
    /// `VolumeServerState` the gRPC handlers need. Shared by the split-disk
    /// fixtures so a second one costs a store, not another copy of this
    /// 50-line literal.
    fn split_disk_grpc_service(store: Store) -> VolumeGrpcService {
        let state = Arc::new(VolumeServerState {
            store: RwLock::new(store),
            guard: RwLock::new(Guard::new(
                &[],
                SigningKey(vec![]),
                0,
                SigningKey(vec![]),
                0,
            )),
            is_stopping: RwLock::new(false),
            maintenance: std::sync::atomic::AtomicBool::new(false),
            state_version: std::sync::atomic::AtomicU32::new(0),
            concurrent_upload_limit: 0,
            concurrent_download_limit: 0,
            inflight_upload_data_timeout: std::time::Duration::from_secs(60),
            inflight_download_data_timeout: std::time::Duration::from_secs(60),
            inflight_upload_bytes: std::sync::atomic::AtomicI64::new(0),
            inflight_download_bytes: std::sync::atomic::AtomicI64::new(0),
            upload_notify: tokio::sync::Notify::new(),
            upload_intakes: Default::default(),
            upload_pace: crate::server::upload_pace::UploadPace::default(),
            download_notify: tokio::sync::Notify::new(),
            data_center: String::new(),
            rack: String::new(),
            file_size_limit_bytes: 0,
            maintenance_byte_per_second: 0,
            vacuum_commit_slots: None,
            vacuum_commits_waiting: std::sync::atomic::AtomicU32::new(0),
            is_heartbeating: std::sync::atomic::AtomicBool::new(true),
            has_master: false,
            pre_stop_seconds: 0,
            volume_state_notify: tokio::sync::Notify::new(),
            write_queue: std::sync::OnceLock::new(),
            read_mode: crate::config::ReadMode::Local,
            allow_untrusted_remote_endpoints: false,
            master_url: String::new(),
            master_urls: Vec::new(),
            seed_master_set: std::collections::HashSet::new(),
            current_master_url: tokio::sync::RwLock::new(String::new()),
            self_url: String::new(),
            http_client: reqwest::Client::new(),
            guarded_peer_http_client: reqwest::Client::new(),
            outgoing_http_scheme: "http".to_string(),
            outgoing_grpc_tls: None,
            metrics_runtime: std::sync::RwLock::new(
                crate::server::volume_server::RuntimeMetricsConfig::default(),
            ),
            metrics_notify: tokio::sync::Notify::new(),
            fix_jpg_orientation: false,
            has_slow_read: false,
            read_buffer_size_bytes: 1024 * 1024,
            security_file: String::new(),
            cli_white_list: vec![],
            state_file_path: String::new(),
            ec_lifecycle_locks: std::sync::Mutex::new(std::collections::HashMap::new()),
            ec_decodes_in_flight: std::sync::Mutex::new(std::collections::HashSet::new()),
            tier_moves_in_flight: std::sync::Mutex::new(std::collections::HashSet::new()),
            volume_copies_in_flight: std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashSet::new())),
            ec_decode_tail: std::sync::Mutex::new(std::collections::HashSet::new()),
            ec_decode_tail_notify: tokio::sync::Notify::new(),
            memory_pressure: Default::default(),
        });

        VolumeGrpcService { state }
    }

    /// The dedupe lives on the implicit (empty `volume_ids`) path of
    /// `scrub_ec_volume` itself -- `scrub_ec_volumes` is handed an
    /// already-deduped list by every other caller in this test module, so it
    /// cannot exercise this regression. Before the fix, flat-mapping every
    /// location's `ec_volumes()` visited this split-disk vid twice and
    /// `total_volumes` counted it twice.
    #[tokio::test]
    async fn test_scrub_ec_volume_node_wide_dedupes_a_split_disk_volume() {
        let (service, _tmp) = make_local_service_with_split_disk_ec_volume(7040);

        let resp = service
            .scrub_ec_volume(Request::new(volume_server_pb::ScrubEcVolumeRequest {
                mode: 1,
                volume_ids: vec![],
                force_deleted_needles_check: false,
            }))
            .await
            .unwrap()
            .into_inner();

        assert_eq!(
            resp.total_volumes, 1,
            "a vid split across two disks must be scrubbed once, not once per disk"
        );
    }

    /// Issue one scrub mode against a single vid on a split-disk service.
    async fn scrub_split_disk(
        service: &VolumeGrpcService,
        vid_raw: u32,
        mode: i32,
    ) -> volume_server_pb::ScrubEcVolumeResponse {
        service
            .scrub_ec_volume(Request::new(volume_server_pb::ScrubEcVolumeRequest {
                mode,
                volume_ids: vec![vid_raw],
                force_deleted_needles_check: false,
            }))
            .await
            .unwrap()
            .into_inner()
    }

    /// FULL/READS resolves shard locations up front, and with no master
    /// configured that lookup fails and short-circuits the whole scrub with an
    /// error of its own. Seed the cache so the needle walk actually runs and the
    /// response reflects the volume rather than the missing master.
    fn seed_all_shard_locations(service: &VolumeGrpcService, vid_raw: u32) {
        let store = service.state.store.read().unwrap();
        for ecv in store.find_all_ec_volumes(VolumeId(vid_raw)) {
            ecv.merge_shard_locations(
                (0u8..14)
                    .map(|sid| (sid, vec!["127.0.0.1:255.1".to_string()]))
                    .collect(),
            );
        }
    }

    /// A disk the identity fence excluded is a disk the scrub did not read,
    /// and the mode 2|5 arm must say so. `merge_ec_runtimes` hands the
    /// exclusions back as `skipped`; the arm folds them into `errs`, which
    /// flags the volume broken and prints the line. Before that, a volume
    /// whose disks disagreed on encode identity scrubbed the anchor and
    /// reported CLEAN -- the sibling disk went unmentioned.
    ///
    /// Both halves of the TRANSITION are asserted here: the same layout with
    /// the disks AGREEING is clean, so the clean-to-broken change is pinned,
    /// not just the message text.
    ///
    /// Across modes, `BitrotStatus::Off` is now the ONLY place an exclusion
    /// goes unreported: modes 2|5 and 3 always report it, and mode 4 reports it
    /// on `On` and (since `ec: report fenced-out disks on a malformed sidecar
    /// too`) on `Invalid`. `Off` returns `(0, [], [])` before reporting
    /// `skipped` because that is a hard Go-parity contract
    /// (`case BitrotOff: return 0, nil, nil`), so on an unprotected generation
    /// a CHECKSUM scrub of a fenced volume is clean and the excluded disk goes
    /// unmentioned. That single exception is deliberate, not an oversight.
    #[tokio::test]
    async fn test_scrub_ec_volume_full_reports_a_fenced_out_disk() {
        // Control: identical layout, both disks on encode run 200.
        let (agreeing, _tmp_a) = SplitDiskEcFixture {
            dir0_encode_ts_ns: None, // no dir0 .vif => falls through to dir1's
            dir1_encode_ts_ns: 200,
            clean_index: true,
            ..SplitDiskEcFixture::new(7050)
        }
        .build();
        seed_all_shard_locations(&agreeing, 7050);
        {
            let store = agreeing.state.store.read().unwrap();
            let gens: Vec<i64> = store
                .find_all_ec_volumes(VolumeId(7050))
                .iter()
                .map(|v| v.encode_ts_ns)
                .collect();
            assert_eq!(gens, vec![200, 200], "control fixture must NOT be fenced");
        }

        // The fenced volume: dir0 carries its own, older encode identity.
        let (fenced, _tmp_f) = SplitDiskEcFixture {
            dir0_encode_ts_ns: Some(100),
            dir1_encode_ts_ns: 200,
            clean_index: true,
            ..SplitDiskEcFixture::new(7051)
        }
        .build();
        seed_all_shard_locations(&fenced, 7051);
        {
            let store = fenced.state.store.read().unwrap();
            let gens: Vec<i64> = store
                .find_all_ec_volumes(VolumeId(7051))
                .iter()
                .map(|v| v.encode_ts_ns)
                .collect();
            assert_eq!(
                gens,
                vec![100, 200],
                "fixture must mount both disks with DISAGREEING encode identities \
                 for this to be meaningful"
            );
        }

        // Both FULL (2) and READS (5) share the arm, so both must report it.
        for mode in [2, 5] {
            let clean = scrub_split_disk(&agreeing, 7050, mode).await;
            assert!(
                clean.broken_volume_ids.is_empty() && clean.details.is_empty(),
                "mode {mode}: agreeing disks must scrub clean, else the fenced \
                 case below proves nothing: {:?} {:?}",
                clean.broken_volume_ids,
                clean.details
            );

            let resp = scrub_split_disk(&fenced, 7051, mode).await;
            assert_eq!(
                resp.broken_volume_ids,
                vec![7051],
                "mode {mode}: a fenced-out disk must flag the volume broken, not \
                 pass silently: {:?}",
                resp.details
            );
            assert_eq!(
                resp.details.len(),
                1,
                "mode {mode}: the exclusion is the only finding: {:?}",
                resp.details
            );
            assert!(
                resp.details[0].starts_with("ecvol 7051: ")
                    && resp.details[0].contains("belong to encode run 100")
                    && resp.details[0].contains("they were not verified"),
                "mode {mode}: {:?}",
                resp.details
            );
        }
    }

    /// LOCAL and CHECKSUM must verify the shards on EVERY disk holding the vid,
    /// not the ones on whichever disk `find_ec_volume` happened to return. The
    /// layout makes that observable: disk 0 -- the disk the singular lookup
    /// returns -- holds only shard 5, while shard 0 (the one the volume's single
    /// needle spans, and the one the checksum sidecar is checked against) lives
    /// on disk 1. Built from disk 0 alone, both scrubs simply never look at
    /// shard 0.
    #[tokio::test]
    async fn test_scrub_ec_volume_local_and_checksum_reach_the_sibling_disk() {
        // LOCAL reads only the shards the volume's one needle spans, so shard 5
        // is never touched; CHECKSUM reads every shard it holds, so both appear.
        for (vid_raw, mode, bitrot_sidecar, want_broken) in [
            (7052u32, 3i32, SidecarPlacement::Nowhere, &[0u32][..]),
            (7053, 4, SidecarPlacement::BothDisks, &[0, 5][..]),
        ] {
            let (service, _tmp) = SplitDiskEcFixture {
                dir0_shard_id: 5,
                dir1_shard_id: 0,
                bitrot_sidecar,
                ..SplitDiskEcFixture::new(vid_raw)
            }
            .build();

            {
                let store = service.state.store.read().unwrap();
                let first = store
                    .find_ec_volume(VolumeId(vid_raw))
                    .expect("the singular lookup must still resolve the vid");
                assert!(
                    !first.has_shard(0) && first.has_shard(5),
                    "mode {mode}: the first-disk runtime must NOT hold shard 0, or a \
                     first-disk-only scrub would reach it anyway and this proves nothing"
                );
                assert!(
                    store
                        .find_all_ec_volumes(VolumeId(vid_raw))
                        .iter()
                        .any(|v| v.has_shard(0)),
                    "mode {mode}: fixture must mount shard 0 on the sibling disk"
                );
            }

            let resp = scrub_split_disk(&service, vid_raw, mode).await;
            let mut broken: Vec<u32> = resp.broken_shard_infos.iter().map(|s| s.shard_id).collect();
            broken.sort_unstable();
            assert!(
                broken.contains(&0),
                "mode {mode}: shard 0 lives on the sibling disk and was never \
                 verified: shards={broken:?} details={:?}",
                resp.details
            );
            assert_eq!(
                broken, want_broken,
                "mode {mode}: details={:?}",
                resp.details
            );
            assert_eq!(resp.broken_volume_ids, vec![vid_raw]);
        }
    }

    /// CHECKSUM must not source bitrot protection from the ANCHOR alone.
    ///
    /// The `.ecsum` sidecar is deliberately not mirrored across disks, and at
    /// mount `EcVolume::new` resolves it with no sibling directories -- only
    /// `VolumeEcShardsMount` ever passes `ec_metadata_dirs()`. So after any
    /// volume-server restart the split-disk runtime that does not hold the
    /// sidecar mounts `BitrotStatus::Off`. The anchor is the first
    /// shard-bearing runtime at the maximum `encode_ts_ns`, picked with no
    /// regard for which disk holds the sidecar -- so whenever the one copy
    /// lands on the non-anchor disk (about half of all mirrored split-disk
    /// layouts), taking `(prot, status)` from the anchor made `run()` return
    /// `(0, [], [])` and the WHOLE volume scrubbed clean, silently. That is the
    /// exact failure this branch exists to remove.
    ///
    /// The fixture is the same one the sibling-disk test uses, with the sidecar
    /// written to dir1 ONLY. Both disks agree on encode identity, so nothing is
    /// fenced and the plan's `unverifiable_sidecar` early return cannot fire --
    /// the volume must actually be SCANNED, and the placeholder shard bytes do
    /// not match the sidecar, so every shard the merge reaches is reported.
    #[tokio::test]
    async fn test_checksum_scrub_takes_protection_from_the_disk_that_has_the_sidecar() {
        let (service, _tmp) = SplitDiskEcFixture {
            dir0_shard_id: 5,
            dir1_shard_id: 0,
            bitrot_sidecar: SidecarPlacement::Dir1Only,
            ..SplitDiskEcFixture::new(7054)
        }
        .build();

        // Without this the test could pass for the wrong reason: if the anchor
        // ever resolved the sibling's sidecar itself, sourcing from the anchor
        // would be fine and this would prove nothing.
        {
            use crate::storage::erasure_coding::ec_bitrot::BitrotStatus;
            let store = service.state.store.read().unwrap();
            let runtimes = store.find_all_ec_volumes(VolumeId(7054));
            assert_eq!(
                runtimes.len(),
                2,
                "fixture must mount the vid on both disks"
            );
            assert_eq!(
                runtimes[0].bitrot_status,
                BitrotStatus::Off,
                "the ANCHOR disk must have NO sidecar, or this proves nothing"
            );
            assert_eq!(
                runtimes[1].bitrot_status,
                BitrotStatus::On,
                "the sibling disk must be the one carrying protection"
            );
            assert_eq!(
                runtimes[0].encode_ts_ns, runtimes[1].encode_ts_ns,
                "the disks must AGREE on encode identity, so nothing is fenced \
                 and the unverifiable-sidecar early return cannot mask the scan"
            );
        }

        let resp = scrub_split_disk(&service, 7054, 4).await;
        let mut broken: Vec<u32> = resp.broken_shard_infos.iter().map(|s| s.shard_id).collect();
        broken.sort_unstable();
        assert_eq!(
            broken,
            vec![0, 5],
            "the volume must be SCANNED against the sibling's sidecar, not \
             returned clean-empty because the anchor mounted BitrotStatus::Off: \
             details={:?}",
            resp.details
        );
        assert_eq!(
            resp.broken_volume_ids,
            vec![7054],
            "details={:?}",
            resp.details
        );
    }

    /// A two-location store holding a REAL 10+4 encoded volume with EVERY data
    /// and parity shard present, scattered across both disks: shards 0..=6 on
    /// disk 0, shards 7..=13 plus the `.ecx`/`.ecj`/`.vif` on disk 1. Disk 0
    /// gets no index files, so its shards mount only through the cross-disk
    /// reconcile -- the real split-disk shape.
    ///
    /// This is the only layout that reaches mode 2's local Reed-Solomon parity
    /// check over a genuinely MULTI-DIRECTORY `dirs`. The check is gated on
    /// `all_local`, so every shard has to be present; the existing all-local
    /// fixture keeps them in one directory, where every entry of `dirs` is the
    /// same string and a permutation or off-by-one in the `slots` -> `dirs`
    /// mapping is invisible.
    ///
    /// The `.dat`/`.idx` are left in a third directory that is NOT a store
    /// location, so `prune_incomplete_ec_with_sibling_dat` finds no sibling
    /// `.dat` and cannot delete the EC artefacts out from under the fixture.
    fn make_service_with_two_disk_complete_ec_volume(vid_raw: u32) -> (VolumeGrpcService, TempDir) {
        let tmp = TempDir::new().unwrap();
        let src = tmp.path().join("src");
        let dir0 = tmp.path().join("data0");
        let dir1 = tmp.path().join("data1");
        for d in [&src, &dir0, &dir1] {
            std::fs::create_dir_all(d).unwrap();
        }
        let src_s = src.to_str().unwrap();
        let vid = VolumeId(vid_raw);

        // A real volume, really encoded: a parity check needs genuine
        // Reed-Solomon parity to agree with, or "no corruption" means nothing.
        {
            let v = crate::storage::volume::Volume::new(
                src_s,
                src_s,
                vid,
                NeedleMapKind::InMemory,
                &crate::storage::volume::VolumeSpec::default(),
            )
            .unwrap();
            for i in 1..=8u64 {
                let data = format!("test data for needle {} with a bit more length", i);
                let mut n = crate::storage::needle::Needle {
                    id: crate::storage::types::NeedleId(i),
                    cookie: crate::storage::types::Cookie(i as u32),
                    data: data.as_bytes().to_vec(),
                    data_size: data.len() as u32,
                    ..Default::default()
                };
                v.write_needle(&mut n, true, false).unwrap();
            }
            v.sync_to_disk().unwrap();
            v.close();
        }
        crate::storage::erasure_coding::ec_encoder::write_ec_files(src_s, src_s, "", vid, 10, 4)
            .unwrap();

        for id in 0..14u8 {
            let target = if id < 7 { &dir0 } else { &dir1 };
            std::fs::rename(
                format!("{}/{}.ec{:02}", src_s, vid_raw, id),
                format!("{}/{}.ec{:02}", target.to_str().unwrap(), vid_raw, id),
            )
            .unwrap();
        }
        let idx_dir = dir1.to_str().unwrap();
        std::fs::rename(
            format!("{}/{}.ecx", src_s, vid_raw),
            format!("{}/{}.ecx", idx_dir, vid_raw),
        )
        .unwrap();
        std::fs::write(format!("{}/{}.ecj", idx_dir, vid_raw), b"").unwrap();
        std::fs::write(
            format!("{}/{}.vif", idx_dir, vid_raw),
            serde_json::to_string(&crate::storage::volume::VifVolumeInfo {
                version: 3,
                ec_shard_config: Some(crate::storage::volume::VifEcShardConfig {
                    data_shards: 10,
                    parity_shards: 4,
                    ..Default::default()
                }),
                ..Default::default()
            })
            .unwrap(),
        )
        .unwrap();

        let mut store = Store::new(NeedleMapKind::InMemory);
        for d in [&dir0, &dir1] {
            store
                .add_location(
                    d.to_str().unwrap(),
                    d.to_str().unwrap(),
                    100,
                    DiskType::HardDrive,
                    MinFreeSpace::Percent(0.0),
                    Vec::new(),
                )
                .unwrap();
        }

        (split_disk_grpc_service(store), tmp)
    }

    #[tokio::test]
    async fn test_volume_ec_shards_info_lists_only_mounted_shards_of_every_disk() {
        let (service, _tmp) = make_service_with_two_disk_complete_ec_volume(7062);
        {
            let mut store = service.state.store.write().unwrap();
            for loc in store.locations.iter_mut() {
                loc.unmount_ec_shards(VolumeId(7062), &[3, 10]);
            }
        }
        let resp = service
            .volume_ec_shards_info(Request::new(volume_server_pb::VolumeEcShardsInfoRequest {
                volume_id: 7062,
            }))
            .await
            .unwrap()
            .into_inner();
        let mut ids: Vec<u32> = resp.ec_shard_infos.iter().map(|s| s.shard_id).collect();
        ids.sort();
        let want: Vec<u32> = (0..14).filter(|i| *i != 3 && *i != 10).collect();
        assert_eq!(ids, want);
        assert!(resp.ec_shard_infos.iter().all(|s| s.size > 0));
    }

    #[tokio::test]
    async fn test_volume_ec_shards_info_reports_mixed_local_runs() {
        for (run1, want) in [
            (1000i64, 1000i64),
            (
                500,
                crate::storage::erasure_coding::ec_volume::MIXED_ENCODE_RUNS,
            ),
        ] {
            let (service, _tmp) = make_service_with_two_disk_complete_ec_volume(7061);
            {
                let mut store = service.state.store.write().unwrap();
                let mut runtimes = store.find_all_ec_volumes_mut(VolumeId(7061));
                assert_eq!(runtimes.len(), 2, "the vid must mount on both disks");
                runtimes[0].encode_ts_ns = 1000;
                runtimes[1].encode_ts_ns = run1;
            }
            let resp = service
                .volume_ec_shards_info(Request::new(volume_server_pb::VolumeEcShardsInfoRequest {
                    volume_id: 7061,
                }))
                .await
                .unwrap()
                .into_inner();
            assert_eq!(resp.ec_shard_config.unwrap().encode_ts_ns, want);
        }
    }

    #[tokio::test]
    async fn test_copy_file_refuses_source_with_mixed_local_runs() {
        let vif = |run: i64| {
            serde_json::to_string(&crate::storage::volume::VifVolumeInfo {
                version: 3,
                ec_shard_config: Some(crate::storage::volume::VifEcShardConfig {
                    data_shards: 10,
                    parity_shards: 4,
                    encode_ts_ns: run,
                    ..Default::default()
                }),
                ..Default::default()
            })
            .unwrap()
        };
        for (run1, want_err) in [(1000i64, false), (500, true), (0, false)] {
            let (service, tmp) = make_service_with_two_disk_complete_ec_volume(7063);
            for (dir, run) in [("data0", 1000), ("data1", run1)] {
                std::fs::write(tmp.path().join(dir).join("7063.vif"), vif(run)).unwrap();
            }
            let result = service
                .copy_file(Request::new(volume_server_pb::CopyFileRequest {
                    volume_id: 7063,
                    is_ec_volume: true,
                    ext: ".ec00".to_string(),
                    compaction_revision: u32::MAX,
                    stop_offset: i64::MAX as u64,
                    ..Default::default()
                }))
                .await;
            match result {
                Ok(_) => assert!(!want_err, "run {} served a mixed source", run1),
                Err(e) => {
                    assert!(want_err, "run {}: {}", run1, e);
                    assert_eq!(e.code(), tonic::Code::FailedPrecondition, "{}", e);
                }
            }
        }
    }

    /// The branch's newest production behavior, end to end: a mode 2 scrub of a
    /// SPLIT-DISK volume whose shards are all local but spread over two
    /// directories.
    ///
    /// `all_local` is now computed from the merged view, so this layout reaches
    /// the local Reed-Solomon parity check for the first time -- and
    /// `verify_ec_shards` is handed a `dirs` vector whose entries differ.
    /// `test_scrub_ec_volume_reads_mode_reconstructs_missing_shard` also reaches
    /// `all_local == true`, but every entry of its `dirs` is the same string, so
    /// a permutation or off-by-one in the `slots` -> `dirs` mapping (the mode
    /// 2|5 arm) cannot be observed there; and
    /// `test_verify_ec_shards_reads_shards_from_multiple_dirs` builds its `dirs`
    /// by hand and never goes through `merge_ec_runtimes` at all.
    #[tokio::test]
    async fn test_scrub_ec_volume_full_parity_checks_a_two_disk_all_local_volume() {
        let (service, tmp) = make_service_with_two_disk_complete_ec_volume(7060);
        seed_all_shard_locations(&service, 7060);
        let dir0 = tmp.path().join("data0").to_str().unwrap().to_string();
        let dir1 = tmp.path().join("data1").to_str().unwrap().to_string();

        // The fixture must actually produce the shape under test: every shard
        // mounted, and the mapping the mode 2|5 arm builds `dirs` from spanning
        // BOTH directories. Without this the test could pass over a one-disk
        // layout and prove nothing about the mapping.
        {
            let store = service.state.store.read().unwrap();
            let runtimes = store.find_all_ec_volumes(VolumeId(7060));
            assert_eq!(runtimes.len(), 2, "the vid must mount on both disks");
            let merged = crate::storage::erasure_coding::ec_volume::merge_ec_runtimes(&runtimes)
                .expect("two runtimes merge");
            assert!(merged.skipped.is_empty(), "{:?}", merged.skipped);
            let dirs: Vec<String> = (0..14)
                .map(|id| {
                    merged.slots[id]
                        .unwrap_or_else(|| {
                            panic!(
                                "shard {id} is not mounted; all_local would be false \
                                 and the parity check would never run"
                            )
                        })
                        .0
                        .dir
                        .clone()
                })
                .collect();
            assert_eq!(dirs[0], dir0);
            assert_eq!(dirs[6], dir0);
            assert_eq!(dirs[7], dir1);
            assert_eq!(dirs[13], dir1);
        }

        // Real parity over a real encode, read through two directories: nothing
        // may be fabricated as corrupt.
        let resp = scrub_split_disk(&service, 7060, 2).await;
        assert!(
            resp.broken_volume_ids.is_empty() && resp.broken_shard_infos.is_empty(),
            "an intact two-disk volume must not be reported broken: {:?}",
            resp.details
        );
        assert!(resp.details.is_empty(), "{:?}", resp.details);
        assert_eq!(resp.total_files, 8, "the needle walk must have run");

        // ...and the parity check really RAN, over the SECOND disk's shards.
        // Shard 13 is a PARITY shard: the per-needle walk reads only live
        // data-shard intervals, so nothing but `verify_ec_shards` can see this,
        // and nothing but a correct `slots` -> `dirs` mapping can find the file.
        //
        // `assert_eq!` rather than `contains`, and the reason is specific:
        // `dirs` is indexed BY SHARD ID and carries only directories, so an
        // off-by-one or a permutation that lands the wrong DIRECTORY at some
        // index makes `verify_ec_shards` look for a shard file that is not
        // there -- the reported set is then not exactly `[13]`, which
        // `contains(&13)` would still accept. A permutation that stays WITHIN
        // one disk is not caught here: both entries name the same directory, so
        // it is unobservable through `dirs` at all. That is a limit of this
        // fixture, stated rather than papered over.
        let shard13 = format!("{}/7060.ec13", dir1);
        let mut bytes = std::fs::read(&shard13).unwrap();
        bytes[0] ^= 0xFF;
        std::fs::write(&shard13, &bytes).unwrap();

        let resp = scrub_split_disk(&service, 7060, 2).await;
        let broken: Vec<u32> = resp.broken_shard_infos.iter().map(|s| s.shard_id).collect();
        assert_eq!(
            broken,
            vec![13],
            "the parity check must reach disk 1 and blame exactly shard 13: {:?}",
            resp.details
        );
        assert_eq!(resp.broken_volume_ids, vec![7060]);
        assert!(
            resp.details
                .iter()
                .any(|d| d.contains("parity mismatch on shard 13")),
            "the finding must come from the parity check, not the needle walk: {:?}",
            resp.details
        );
    }

    // A volume mounted on two disks keeps a deletion set per disk, and a read
    // checks the set of the disk holding the shard, so a delete must reach
    // every local copy.
    #[tokio::test]
    async fn test_volume_ec_blob_delete_records_on_every_local_copy() {
        let (service, _tmp) = make_service_with_two_disk_complete_ec_volume(7064);
        let vid = VolumeId(7064);
        let store = service.state.store.read().unwrap();
        assert_eq!(store.find_all_ec_volumes(vid).len(), 2);
        drop(store);
        service
            .volume_ec_blob_delete(Request::new(volume_server_pb::VolumeEcBlobDeleteRequest {
                volume_id: 7064,
                collection: String::new(),
                file_key: 3,
                version: 3,
            }))
            .await
            .unwrap();
        let store = service.state.store.read().unwrap();
        for (i, ec_vol) in store.find_all_ec_volumes(vid).into_iter().enumerate() {
            assert!(
                ec_vol.is_needle_deleted(NeedleId(3)),
                "copy {} still serves the deleted needle",
                i
            );
        }
    }

    // A retry on this server resolves the volume through its first copy, so a
    // delete that fails on another copy must leave the first one live.
    #[tokio::test]
    async fn test_volume_ec_blob_delete_failed_copy_leaves_first_live() {
        let (service, _tmp) = make_service_with_two_disk_complete_ec_volume(7065);
        let vid = VolumeId(7065);
        let store = service.state.store.read().unwrap();
        let copies = store.find_all_ec_volumes(vid);
        assert_eq!(copies.len(), 2);
        copies[1].journal_appender().drop_journal_file();
        drop(store);
        service
            .volume_ec_blob_delete(Request::new(volume_server_pb::VolumeEcBlobDeleteRequest {
                volume_id: 7065,
                collection: String::new(),
                file_key: 3,
                version: 3,
            }))
            .await
            .unwrap_err();
        let store = service.state.store.read().unwrap();
        assert!(
            !store.find_all_ec_volumes(vid)[0].is_needle_deleted(NeedleId(3)),
            "the first copy recorded a delete another copy failed"
        );
    }

    // The distributed delete journals on this server without the RPC when it
    // holds the shard, so it too must reach every local copy.
    #[tokio::test]
    async fn test_local_ec_delete_records_on_every_local_copy() {
        let (service, _tmp) = make_service_with_two_disk_complete_ec_volume(7066);
        let vid = VolumeId(7066);
        crate::server::store_ec::journal_delete_local(&service.state, vid, NeedleId(3))
            .await
            .unwrap();
        let store = service.state.store.read().unwrap();
        for (i, ec_vol) in store.find_all_ec_volumes(vid).into_iter().enumerate() {
            assert!(
                ec_vol.is_needle_deleted(NeedleId(3)),
                "copy {} still serves the deleted needle",
                i
            );
        }
    }

    // A holder whose delete reached only the disk with the needle's shard reads
    // it deleted, so a retry through another server still forwards the delete
    // for the holder's other disk.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_batch_delete_forwards_when_a_peer_reads_the_ec_needle_deleted() {
        let (peer, peer_tmp) = make_service_with_two_disk_complete_ec_volume(7067);
        let vid = VolumeId(7067);
        let (service, tmp) = make_local_service_with_volume("", None);
        let idx_dir = peer_tmp.path().join("data1");
        for name in ["7067.ecx", "7067.ecj", "7067.vif", "7067.ec13"] {
            std::fs::copy(idx_dir.join(name), tmp.path().join(name)).unwrap();
        }
        service
            .volume_ec_shards_mount(Request::new(volume_server_pb::VolumeEcShardsMountRequest {
                volume_id: 7067,
                collection: String::new(),
                shard_ids: vec![13],
                source_disk_type: String::new(),
                recover_missing_index: false,
            }))
            .await
            .unwrap();

        peer.state
            .store
            .write()
            .unwrap()
            .find_ec_volume_mut(vid)
            .unwrap()
            .journal_delete(NeedleId(3))
            .unwrap();
        let peer_state = peer.state.clone();
        let (port, _shutdown) = serve_source(peer).await;
        let peer_addr = format!("127.0.0.1:{port}.{port}");
        service
            .state
            .store
            .read()
            .unwrap()
            .find_ec_volume(vid)
            .unwrap()
            .merge_shard_locations(
                (0u8..14)
                    .map(|sid| (sid, vec![peer_addr.clone()]))
                    .collect(),
            );

        let fid = needle::FileId::new(vid, NeedleId(3), Cookie(3));
        let resp = service
            .batch_delete(Request::new(volume_server_pb::BatchDeleteRequest {
                file_ids: vec![fid.to_string()],
                skip_cookie_check: false,
                fsync: false,
                skip_replica_check: false,
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(resp.results[0].status, 404, "{:?}", resp.results);
        let store = peer_state.store.read().unwrap();
        for (i, ec_vol) in store.find_all_ec_volumes(vid).into_iter().enumerate() {
            assert!(
                ec_vol.is_needle_deleted(NeedleId(3)),
                "peer copy {} still serves the deleted needle",
                i
            );
        }
    }

    // The retry goes to the holder that answered the read deleted, not to the
    // first holder that takes a delete.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_batch_delete_forwards_to_the_holder_reading_the_ec_needle_deleted() {
        let (peer, peer_tmp) = make_service_with_two_disk_complete_ec_volume(7068);
        let vid = VolumeId(7068);
        let idx_dir = peer_tmp.path().join("data1");
        let mut index_only = Vec::new();
        for _ in 0..2 {
            let (service, tmp) = make_local_service_with_volume("", None);
            for name in ["7068.ecx", "7068.ecj", "7068.vif", "7068.ec13"] {
                std::fs::copy(idx_dir.join(name), tmp.path().join(name)).unwrap();
            }
            service
                .volume_ec_shards_mount(Request::new(
                    volume_server_pb::VolumeEcShardsMountRequest {
                        volume_id: 7068,
                        collection: String::new(),
                        shard_ids: vec![13],
                        source_disk_type: String::new(),
                        recover_missing_index: false,
                    },
                ))
                .await
                .unwrap();
            index_only.push((service, tmp));
        }
        let (service, _tmp) = index_only.remove(0);
        let (unreadable, _unreadable_tmp) = index_only.remove(0);

        peer.state
            .store
            .write()
            .unwrap()
            .find_ec_volume_mut(vid)
            .unwrap()
            .journal_delete(NeedleId(3))
            .unwrap();
        let peer_state = peer.state.clone();
        let unreadable_state = unreadable.state.clone();
        let (port, _shutdown) = serve_source(peer).await;
        let peer_addr = format!("127.0.0.1:{port}.{port}");
        let (uport, _ushutdown) = serve_source(unreadable).await;
        let unreadable_addr = format!("127.0.0.1:{uport}.{uport}");
        {
            let store = service.state.store.read().unwrap();
            let ecv = store.find_ec_volume(vid).unwrap();
            let (_, _, intervals) = ecv.locate_needle(NeedleId(3)).unwrap().unwrap();
            let (primary, _) = ecv.interval_to_shard_id_and_offset(&intervals[0]);
            ecv.merge_shard_locations(
                (0u8..14)
                    .map(|sid| {
                        if sid == primary {
                            (sid, vec![unreadable_addr.clone(), peer_addr.clone()])
                        } else {
                            (sid, vec![peer_addr.clone()])
                        }
                    })
                    .collect(),
            );
        }

        let fid = needle::FileId::new(vid, NeedleId(3), Cookie(3));
        let resp = service
            .batch_delete(Request::new(volume_server_pb::BatchDeleteRequest {
                file_ids: vec![fid.to_string()],
                skip_cookie_check: false,
                fsync: false,
                skip_replica_check: false,
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(resp.results[0].status, 404, "{:?}", resp.results);
        {
            let store = peer_state.store.read().unwrap();
            for (i, ec_vol) in store.find_all_ec_volumes(vid).into_iter().enumerate() {
                assert!(
                    ec_vol.is_needle_deleted(NeedleId(3)),
                    "peer copy {} still serves the deleted needle",
                    i
                );
            }
        }
        let store = unreadable_state.store.read().unwrap();
        assert!(
            !store
                .find_ec_volume(vid)
                .unwrap()
                .is_needle_deleted(NeedleId(3)),
            "the delete went to the holder that could not read the shard"
        );
    }

    #[tokio::test]
    async fn volume_delete_reports_absent_volume_as_not_found() {
        let (service, _tmp) = make_service_with_seed_masters(&[]);
        let err = service
            .volume_delete(Request::new(volume_server_pb::VolumeDeleteRequest {
                volume_id: 4242,
                only_empty: false,
                only_garbage: false,
                keep_remote_data: false,
            }))
            .await
            .expect_err("deleting an absent volume must fail");
        assert_eq!(err.code(), tonic::Code::NotFound, "{err:?}");
        assert!(err.message().contains("not found"), "{err:?}");
    }

    #[tokio::test]
    async fn volume_delete_waits_for_a_decode_of_the_volume() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        let request = || {
            Request::new(volume_server_pb::VolumeDeleteRequest {
                volume_id: 1,
                only_empty: false,
                only_garbage: false,
                keep_remote_data: false,
            })
        };
        let decodes = &service.state.ec_decodes_in_flight;
        decodes.lock().unwrap().insert(VolumeId(1));
        let err = service.volume_delete(request()).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unavailable, "{err:?}");
        decodes.lock().unwrap().remove(&VolumeId(1));
        service.volume_delete(request()).await.unwrap();
    }

    #[tokio::test]
    async fn volume_delete_only_empty_refuses_a_volume_with_data() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        let err = service
            .volume_delete(Request::new(volume_server_pb::VolumeDeleteRequest {
                volume_id: 1,
                only_empty: true,
                only_garbage: false,
                keep_remote_data: false,
            }))
            .await
            .expect_err("only_empty must refuse a volume holding a needle");
        assert_eq!(err.code(), tonic::Code::FailedPrecondition, "{err:?}");
        assert!(err.message().contains("volume not empty"), "{err:?}");
        assert!(
            service
                .state
                .store
                .read()
                .unwrap()
                .find_volume(VolumeId(1))
                .is_some(),
            "refused delete must leave the volume mounted"
        );
    }

    #[tokio::test]
    async fn volume_delete_only_garbage_deletes_a_fully_deleted_volume() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        {
            let store = service.state.store.read().unwrap();
            let (_, vol) = store.find_volume(VolumeId(1)).unwrap();
            vol.delete_needle(
                &mut Needle {
                    id: NeedleId(11),
                    cookie: Cookie(0x3344),
                    ..Needle::default()
                },
                false,
            )
            .unwrap();
            vol.sync_to_disk().unwrap();
        }

        service
            .volume_delete(Request::new(volume_server_pb::VolumeDeleteRequest {
                volume_id: 1,
                only_empty: false,
                only_garbage: true,
                keep_remote_data: false,
            }))
            .await
            .expect("a fully deleted volume is garbage and must delete");
        assert!(
            service
                .state
                .store
                .read()
                .unwrap()
                .find_volume(VolumeId(1))
                .is_none(),
            "the garbage volume must be gone"
        );
    }

    #[tokio::test]
    async fn volume_delete_only_garbage_refuses_a_volume_with_live_needles() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        let err = service
            .volume_delete(Request::new(volume_server_pb::VolumeDeleteRequest {
                volume_id: 1,
                only_empty: false,
                only_garbage: true,
                keep_remote_data: false,
            }))
            .await
            .expect_err("only_garbage must refuse a volume holding a live needle");
        assert_eq!(err.code(), tonic::Code::FailedPrecondition, "{err:?}");
        assert!(
            service
                .state
                .store
                .read()
                .unwrap()
                .find_volume(VolumeId(1))
                .is_some(),
            "refused delete must leave the volume mounted"
        );
    }

    #[tokio::test]
    async fn volume_delete_empty_or_garbage_uses_either_check() {
        // Both flags set, volume fully deleted: the garbage check passes even
        // though the empty check would not.
        let (service, _tmp) = make_local_service_with_volume("", None);
        {
            let store = service.state.store.read().unwrap();
            let (_, vol) = store.find_volume(VolumeId(1)).unwrap();
            vol.delete_needle(
                &mut Needle {
                    id: NeedleId(11),
                    cookie: Cookie(0x3344),
                    ..Needle::default()
                },
                false,
            )
            .unwrap();
            vol.sync_to_disk().unwrap();
        }
        service
            .volume_delete(Request::new(volume_server_pb::VolumeDeleteRequest {
                volume_id: 1,
                only_empty: true,
                only_garbage: true,
                keep_remote_data: false,
            }))
            .await
            .expect("a fully deleted volume deletes under either check");
    }

    // A collection or ext carrying a separator or ".." is folded into a path
    // CopyFile then opens; it must be rejected rather than climbed out of the
    // volume directory. Mirrors Go's checkVolumeFileExtension /
    // checkVolumeCollection.
    #[tokio::test]
    async fn copy_file_rejects_traversal_in_collection_and_ext() {
        let (service, tmp) = make_local_service_with_volume("", None);
        let unique = tmp
            .path()
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let outside = tmp
            .path()
            .parent()
            .unwrap()
            .join(format!("copy_escape_{unique}_888.txt"));
        std::fs::write(&outside, b"secret").unwrap();

        let traversal = |collection: &str, ext: &str| volume_server_pb::CopyFileRequest {
            volume_id: 888,
            ext: ext.to_string(),
            collection: collection.to_string(),
            is_ec_volume: true,
            stop_offset: u64::MAX,
            compaction_revision: u32::MAX,
            ignore_source_file_not_found: false,
        };
        let name = outside
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .trim_end_matches("_888.txt")
            .to_string();
        let status = service
            .copy_file(Request::new(traversal(&format!("../{name}"), ".txt")))
            .await
            .err()
            .expect("a collection that climbs out of the store must be rejected");
        assert_eq!(status.code(), tonic::Code::InvalidArgument, "{status}");

        let status = service
            .copy_file(Request::new(traversal("", "/../escape")))
            .await
            .err()
            .expect("an ext that climbs out of the store must be rejected");
        assert_eq!(status.code(), tonic::Code::InvalidArgument, "{status}");

        std::fs::remove_file(&outside).unwrap();
    }
    // Same reach, write side: the path ReceiveFile creates is built from the
    // client-supplied collection and ext.
    #[tokio::test]
    async fn receive_file_rejects_traversal_in_collection_and_ext() {
        let (service, tmp) = make_local_service_with_volume("", None);
        let unique = tmp
            .path()
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let outside = tmp
            .path()
            .parent()
            .unwrap()
            .join(format!("recv_escape_{unique}_777.dat"));
        let (port, _shutdown) = serve_source(service).await;
        let mut client = volume_server_pb::volume_server_client::VolumeServerClient::connect(
            format!("http://127.0.0.1:{}", port),
        )
        .await
        .unwrap();

        let send = |collection: String, ext: String| {
            let messages = vec![
                volume_server_pb::ReceiveFileRequest {
                    data: Some(volume_server_pb::receive_file_request::Data::Info(
                        volume_server_pb::ReceiveFileInfo {
                            volume_id: 777,
                            ext,
                            collection,
                            is_ec_volume: true,
                            shard_id: 0,
                            file_size: 4,
                            disk_id: 0,
                            disk_type: String::new(),
                        },
                    )),
                },
                volume_server_pb::ReceiveFileRequest {
                    data: Some(volume_server_pb::receive_file_request::Data::FileContent(
                        b"data".to_vec(),
                    )),
                },
            ];
            tokio_stream::iter(messages)
        };
        let name = outside
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .trim_end_matches("_777.dat")
            .to_string();
        let resp = client
            .receive_file(send(format!("../{name}"), ".dat".to_string()))
            .await
            .unwrap()
            .into_inner();
        assert!(
            resp.error.contains("invalid collection"),
            "a collection that climbs out of the store must be rejected: {:?}",
            resp.error
        );
        assert!(
            !outside.exists(),
            "rejected ReceiveFile must not create {}",
            outside.display()
        );

        let resp = client
            .receive_file(send(String::new(), "/../escape".to_string()))
            .await
            .unwrap()
            .into_inner();
        assert!(
            resp.error.contains("invalid file extension"),
            "an ext that climbs out of the store must be rejected: {:?}",
            resp.error
        );
    }

    /// A split -dir/-dir.idx decode target with the shards in the data dir.
    /// The .ecx is moved to the idx dir, as VolumeEcShardsCopy leaves it, unless
    /// `ecx_in_data_dir` (where VolumeEcShardsGenerate writes it). `journal` goes
    /// into the idx-dir .ecj, where VolumeEcShardsCopy appends collected ones.
    async fn make_split_idx_ec_decode_service(
        journal: &[u64],
        ecx_in_data_dir: bool,
    ) -> (VolumeGrpcService, TempDir, String, String, u64) {
        let tmp = TempDir::new().unwrap();
        let data = tmp.path().join("data").to_str().unwrap().to_string();
        let idx = tmp.path().join("idx").to_str().unwrap().to_string();
        std::fs::create_dir_all(&data).unwrap();
        std::fs::create_dir_all(&idx).unwrap();

        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                &data,
                &idx,
                10,
                DiskType::HardDrive,
                MinFreeSpace::Percent(0.0),
                Vec::new(),
            )
            .unwrap();
        store
            .add_volume(VolumeId(1), DiskType::HardDrive, &VolumeSpec::default())
            .unwrap();
        let mut size_before_needle_3 = 0;
        {
            let (_, volume) = store.find_volume(VolumeId(1)).unwrap();
            for id in 1..=3u64 {
                if id == 3 {
                    size_before_needle_3 = volume.dat_file_size().unwrap();
                }
                let body = format!("split idx decode needle {id}").into_bytes();
                let mut needle = Needle {
                    id: NeedleId(id),
                    cookie: Cookie(id as u32),
                    data_size: body.len() as u32,
                    data: body,
                    ..Needle::default()
                };
                volume.write_needle(&mut needle, true, false).unwrap();
            }
            volume.sync_to_disk().unwrap();
        }
        let service = split_disk_grpc_service(store);
        service
            .volume_ec_shards_generate(Request::new(
                volume_server_pb::VolumeEcShardsGenerateRequest {
                    volume_id: 1,
                    collection: String::new(),
                },
            ))
            .await
            .unwrap();

        let mut store = service.state.store.write().unwrap();
        store.unmount_volume(VolumeId(1)).unwrap();
        std::fs::remove_file(format!("{data}/1.dat")).unwrap();
        std::fs::remove_file(format!("{idx}/1.idx")).unwrap();
        let ecx_dir = if ecx_in_data_dir {
            data.clone()
        } else {
            std::fs::rename(format!("{data}/1.ecx"), format!("{idx}/1.ecx")).unwrap();
            idx.clone()
        };
        let mut ecj = Vec::new();
        for id in journal {
            let mut buf = [0u8; NEEDLE_ID_SIZE];
            NeedleId(*id).to_bytes(&mut buf);
            ecj.extend_from_slice(&buf);
        }
        std::fs::write(format!("{idx}/1.ecj"), ecj).unwrap();
        for shard_id in 0..14 {
            store.mount_ec_shard(VolumeId(1), "", shard_id, "").unwrap();
        }
        assert_eq!(
            store.find_ec_volume(VolumeId(1)).unwrap().ecx_actual_dir(),
            ecx_dir,
            "precondition: the mounted EC volume reads its .ecx from {ecx_dir}"
        );
        drop(store);
        (service, tmp, data, idx, size_before_needle_3)
    }

    fn ec_shards_to_volume_request() -> Request<volume_server_pb::VolumeEcShardsToVolumeRequest> {
        let mut request = Request::new(volume_server_pb::VolumeEcShardsToVolumeRequest {
            volume_id: 1,
            collection: String::new(),
            ..Default::default()
        });
        request
            .extensions_mut()
            .insert(tonic::transport::server::TcpConnectInfo {
                local_addr: None,
                remote_addr: Some("127.0.0.1:65000".parse().unwrap()),
            });
        request
    }

    /// Mounts the decoded volume and checks its (file, deleted) counts, that it
    /// is writable, that `live` needles read back and `deleted` ones stay deleted.
    fn assert_decoded_volume(
        service: &VolumeGrpcService,
        counts: (i64, i64),
        live: &[u64],
        deleted: &[u64],
    ) {
        let mut store = service.state.store.write().unwrap();
        let all_shards: Vec<ShardId> = (0..14).collect();
        store.unmount_ec_shards(VolumeId(1), &all_shards);
        store
            .mount_volume(VolumeId(1), "", 0)
            .unwrap();
        let (_, v) = store.find_volume(VolumeId(1)).unwrap();
        assert_eq!((v.file_count(), v.deleted_count()), counts);
        assert!(
            !v.is_no_write_or_delete(),
            "no .idx row may point past the end of the decoded .dat"
        );
        for &id in live {
            let mut n = Needle {
                id: NeedleId(id),
                ..Needle::default()
            };
            store.read_volume_needle(VolumeId(1), &mut n).unwrap();
            assert_eq!(n.data, format!("split idx decode needle {id}").into_bytes());
        }
        for &id in deleted {
            let mut n = Needle {
                id: NeedleId(id),
                ..Needle::default()
            };
            assert!(
                store.read_volume_needle(VolumeId(1), &mut n).is_err(),
                "needle {id} was deleted through the .ecj and must stay deleted"
            );
        }
        let body = b"written after decode".to_vec();
        let mut n = Needle {
            id: NeedleId(4),
            cookie: Cookie(4),
            data_size: body.len() as u32,
            data: body.clone(),
            ..Needle::default()
        };
        store
            .write_volume_needle(VolumeId(1), &mut n, true)
            .unwrap();
        let mut n = Needle {
            id: NeedleId(4),
            ..Needle::default()
        };
        store.read_volume_needle(VolumeId(1), &mut n).unwrap();
        assert_eq!(n.data, body);
    }

    /// The decode's closing compaction fails when its .cpd cannot be created;
    /// undo with [`unblock_decode_compaction`] before mounting.
    fn block_decode_compaction(data: &str) {
        std::fs::create_dir(format!("{data}/1.cpd")).unwrap();
    }

    fn unblock_decode_compaction(data: &str) {
        std::fs::remove_dir(format!("{data}/1.cpd")).unwrap();
        assert!(!std::path::Path::new(&format!("{data}/1.cpx")).exists());
    }

    /// ec.decode used to read the .ecx/.ecj from the data dir when writing the
    /// .idx, failing with NotFound after the .dat was already published, and
    /// ignored .ecj deletions when sizing the .dat (Go folds them in first).
    /// Compaction is made to fail: the decode still succeeds, as in Go, so the
    /// uncompacted .idx must stand on its own.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_volume_ec_shards_to_volume_reads_ecx_from_split_idx_dir() {
        // The lowest key (the first .idx row) and the .dat tail, each journaled
        // many times over.
        let journal: Vec<u64> = std::iter::repeat_n([1, 3], 500).flatten().collect();
        let (service, _tmp, data, idx, size_before_needle_3) =
            make_split_idx_ec_decode_service(&journal, false).await;
        let ecx = std::fs::read(format!("{idx}/1.ecx")).unwrap();
        block_decode_compaction(&data);

        service
            .volume_ec_shards_to_volume(ec_shards_to_volume_request())
            .await
            .unwrap();
        unblock_decode_compaction(&data);

        // The journaled tail needle is not decoded.
        assert_eq!(
            std::fs::metadata(format!("{data}/1.dat")).unwrap().len(),
            size_before_needle_3
        );
        // The .idx sits beside the .dat. It keeps the .ecx rows the .dat holds
        // and tombstones each journaled one once, however often it was journaled.
        let mut expected_idx = ecx[..2 * NEEDLE_MAP_ENTRY_SIZE].to_vec();
        for id in [1, 3] {
            crate::storage::idx::write_index_entry(
                &mut expected_idx,
                NeedleId(id),
                Offset::default(),
                TOMBSTONE_FILE_SIZE,
            )
            .unwrap();
        }
        assert_eq!(
            std::fs::read(format!("{data}/1.idx")).unwrap(),
            expected_idx
        );
        assert!(!std::path::Path::new(&format!("{idx}/1.idx")).exists());

        assert_decoded_volume(&service, (2, 2), &[2], &[1, 3]);
    }

    /// The shards are deleted after a decode. A needle that the parity shards still
    /// make up for, as reads do, must not be lost then. This volume has no checksum
    /// sidecar. Mirrors Go's TestVolumeEcShardsToVolumeWithADamagedDataShard.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_volume_ec_shards_to_volume_with_a_damaged_data_shard() {
        let missing_shards = "needle 2 is damaged, and shards [10, 11, 12, 13] cannot be read";
        let damaged_shards = "needle 2 is damaged, and its shards do not match each other";
        // the shards that are damaged where needle 2 is, whether that is only its
        // id in the header, whether they were encoded like that, the shards that
        // are missing, whether the needle is restored, and why the decode is refused
        for (damaged, only_id, encoded, missing, restored, refused) in [
            (vec![0u8], false, false, vec![], true, ""),
            (vec![0], false, false, vec![11u8, 12, 13], true, ""),
            (
                vec![0],
                false,
                false,
                vec![10, 11, 12, 13],
                false,
                missing_shards,
            ),
            (
                vec![0, 1, 2, 10, 11, 12],
                false,
                false,
                vec![],
                false,
                damaged_shards,
            ),
            (vec![0], false, true, vec![], false, ""),
            (vec![0], true, false, vec![], true, ""),
            (
                vec![0],
                true,
                false,
                vec![10, 11, 12, 13],
                false,
                missing_shards,
            ),
            (vec![0], true, true, vec![], true, ""),
        ] {
            let (service, _tmp, data, _idx, _) = make_split_idx_ec_decode_service(&[], true).await;
            std::fs::remove_file(format!("{data}/1.ecsum")).unwrap();
            let shard = |id: u8| format!("{data}/1.ec{id:02}");
            let body = b"split idx decode needle 2";
            let mut shards: Vec<_> = (0..14)
                .map(|id| std::fs::read(shard(id)).unwrap())
                .collect();
            let at = shards[0]
                .windows(body.len())
                .position(|w| w == body)
                .unwrap();
            let place = match only_id {
                // before the sizes of the record and of the data
                true => at - 8 - NEEDLE_ID_SIZE..at - 8,
                false => at..at + body.len(),
            };
            for &id in &damaged {
                for (i, byte) in shards[id as usize][place.clone()].iter_mut().enumerate() {
                    *byte ^= id * 7 + i as u8 + 1;
                }
            }
            if encoded {
                let rs = reed_solomon_erasure::galois_8::ReedSolomon::new(10, 4).unwrap();
                rs.encode(&mut shards).unwrap();
            }
            for (id, bytes) in shards.iter().enumerate() {
                std::fs::write(shard(id as u8), bytes).unwrap();
            }
            {
                let mut store = service.state.store.write().unwrap();
                store.unmount_ec_shards(VolumeId(1), &missing);
            }
            for &id in &missing {
                std::fs::remove_file(shard(id)).unwrap();
            }

            let request = ec_shards_to_volume_request();
            let decoded = service.volume_ec_shards_to_volume(request).await;
            if !refused.is_empty() {
                let err = decoded.unwrap_err();
                assert!(err.message().contains(refused), "{}", err.message());
                assert!(!std::path::Path::new(&format!("{data}/1.dat")).exists());
                continue;
            }
            decoded.unwrap();

            let mut store = service.state.store.write().unwrap();
            let all_shards: Vec<ShardId> = (0..14).collect();
            store.unmount_ec_shards(VolumeId(1), &all_shards);
            store.mount_volume(VolumeId(1), "", 0).unwrap();
            for id in 1..=3 {
                let mut n = Needle {
                    id: NeedleId(id),
                    ..Needle::default()
                };
                let read = store.read_volume_needle(VolumeId(1), &mut n);
                if id == 2 && !restored {
                    assert!(read.is_err(), "{damaged:?} {missing:?}");
                    continue;
                }
                read.unwrap();
                assert_eq!(n.data, format!("split idx decode needle {id}").into_bytes());
            }
        }
    }

    /// Collected journals land in the idx dir even when the .ecx is beside the
    /// shards, so the decode reads deletions from both.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_volume_ec_shards_to_volume_reads_idx_dir_ecj_with_data_dir_ecx() {
        let (service, _tmp, data, _idx, size_before_needle_3) =
            make_split_idx_ec_decode_service(&[3], true).await;

        service
            .volume_ec_shards_to_volume(ec_shards_to_volume_request())
            .await
            .unwrap();

        assert_eq!(
            std::fs::metadata(format!("{data}/1.dat")).unwrap().len(),
            size_before_needle_3
        );
        assert_decoded_volume(&service, (2, 0), &[1, 2], &[3]);

        // the cut tail needle is the largest id the decode erased
        let store = service.state.store.read().unwrap();
        let vi = store.find_volume(VolumeId(1)).unwrap().1.volume_info();
        assert_eq!(
            (vi.vacuumed_max_file_key, vi.vacuumed_compaction_revision),
            (3, 1)
        );
    }

    /// A tail needle tombstoned in the .ecx itself (Go's RebuildEcxFile) is cut
    /// from the .dat the same way, so its row loses its offset too, even when
    /// compaction fails.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_volume_ec_shards_to_volume_cuts_sealed_tail_tombstone() {
        let (service, _tmp, data, idx, size_before_needle_3) =
            make_split_idx_ec_decode_service(&[], false).await;
        let ecx_path = format!("{idx}/1.ecx");
        let mut ecx = std::fs::read(&ecx_path).unwrap();
        let size_at = 2 * NEEDLE_MAP_ENTRY_SIZE + NEEDLE_ID_SIZE + OFFSET_SIZE;
        TOMBSTONE_FILE_SIZE.to_bytes(&mut ecx[size_at..size_at + SIZE_SIZE]);
        std::fs::write(&ecx_path, &ecx).unwrap();
        block_decode_compaction(&data);

        service
            .volume_ec_shards_to_volume(ec_shards_to_volume_request())
            .await
            .unwrap();
        unblock_decode_compaction(&data);

        assert_eq!(
            std::fs::metadata(format!("{data}/1.dat")).unwrap().len(),
            size_before_needle_3
        );
        let mut expected_idx = ecx[..2 * NEEDLE_MAP_ENTRY_SIZE].to_vec();
        crate::storage::idx::write_index_entry(
            &mut expected_idx,
            NeedleId(3),
            Offset::default(),
            TOMBSTONE_FILE_SIZE,
        )
        .unwrap();
        assert_eq!(
            std::fs::read(format!("{data}/1.idx")).unwrap(),
            expected_idx
        );
        assert_decoded_volume(&service, (2, 1), &[1, 2], &[3]);
    }

    /// Go compacts the decoded volume (CompactVolumeFiles), so needles deleted
    /// through the .ecj leave the .dat and .idx instead of waiting for a vacuum.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_volume_ec_shards_to_volume_compacts_the_decoded_volume() {
        let (service, _tmp, data, idx, _) = make_split_idx_ec_decode_service(&[1], false).await;
        let vifs = || [&data, &idx].map(|dir| std::fs::read(format!("{dir}/1.vif")).ok());
        let vifs_before = vifs();
        assert!(vifs_before.iter().any(Option::is_some));

        service
            .volume_ec_shards_to_volume(ec_shards_to_volume_request())
            .await
            .unwrap();

        let dat = std::fs::read(format!("{data}/1.dat")).unwrap();
        let deleted_body = b"split idx decode needle 1";
        assert!(
            !dat.windows(deleted_body.len()).any(|w| w == deleted_body),
            "the deleted needle must be compacted out of the .dat"
        );
        assert_eq!(dat[4..6], 1u16.to_be_bytes(), "compaction revision");
        let idx = std::fs::read(format!("{data}/1.idx")).unwrap();
        let idx_rows: Vec<(NeedleId, Size)> = idx
            .as_chunks::<NEEDLE_MAP_ENTRY_SIZE>()
            .0
            .iter()
            .map(|row| {
                let (key, _, size) = idx_entry_from_bytes(row);
                (key, size)
            })
            .collect();
        assert_eq!(
            idx_rows.iter().map(|(key, _)| key.0).collect::<Vec<_>>(),
            [2, 3]
        );
        assert!(idx_rows.iter().all(|(_, size)| !size.is_deleted()));
        // the compaction is a vacuum: it records what it could erase
        let vif_fields = |vifs: [Option<Vec<u8>>; 2]| {
            vifs.map(|vif| {
                vif.map(|vif| {
                    let mut v: serde_json::Value = serde_json::from_slice(&vif).unwrap();
                    let obj = v.as_object_mut().unwrap();
                    let record = (
                        obj.remove("vacuumedMaxFileKey"),
                        obj.remove("vacuumedCompactionRevision"),
                    );
                    obj.remove("bytesOffset");
                    (v, record)
                })
            })
        };
        let (after, before) = (vif_fields(vifs()), vif_fields(vifs_before));
        for (after, before) in after.iter().zip(before.iter()) {
            assert_eq!(
                after.as_ref().map(|(v, _)| v),
                before.as_ref().map(|(v, _)| v),
                "the EC .vif is left alone"
            );
            if let Some((_, record)) = after {
                assert_eq!(
                    record,
                    &(Some(serde_json::json!("3")), Some(serde_json::json!(1)))
                );
            }
        }

        assert_decoded_volume(&service, (2, 0), &[2, 3], &[1]);
    }

    /// Deletions only in the .ecj count toward "no live entries", as after Go's
    /// RebuildEcxFile, so the caller purges the shards instead of decoding.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_volume_ec_shards_to_volume_all_journaled_has_no_live_entries() {
        let (service, _tmp, data, _idx, _) =
            make_split_idx_ec_decode_service(&[1, 2, 3], false).await;

        let err = service
            .volume_ec_shards_to_volume(ec_shards_to_volume_request())
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition, "{err:?}");
        assert!(err.message().contains("has no live entries"), "{err:?}");
        assert!(!std::path::Path::new(&format!("{data}/1.dat")).exists());
        assert!(
            std::path::Path::new(&format!("{data}/1.ecsum")).exists(),
            "a failed decode keeps the shards' bitrot sidecar"
        );
    }

    /// A decode drops the bitrot sidecars beside the .dat and the .ecx, as Go
    /// does, so a stale .ecsum cannot vouch for a later re-encode.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_volume_ec_shards_to_volume_removes_bitrot_sidecars() {
        let (service, _tmp, data, idx, _) = make_split_idx_ec_decode_service(&[], false).await;
        assert!(
            std::path::Path::new(&format!("{data}/1.ecsum")).exists(),
            "precondition: the encode wrote a generation-0 sidecar"
        );
        let idx_sidecar = format!("{idx}/1.ecsum.v3");
        let other_volume = format!("{data}/2.ecsum");
        std::fs::write(&idx_sidecar, b"x").unwrap();
        std::fs::write(&other_volume, b"x").unwrap();

        service
            .volume_ec_shards_to_volume(ec_shards_to_volume_request())
            .await
            .unwrap();

        assert!(!std::path::Path::new(&format!("{data}/1.ecsum")).exists());
        assert!(!std::path::Path::new(&idx_sidecar).exists());
        assert!(std::path::Path::new(&other_volume).exists());
    }

    /// Only the .dat and .ecx dirs are swept: with the .ecx beside the shards,
    /// the idx dir is not one of them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_volume_ec_shards_to_volume_sweeps_sidecars_beside_dat_and_ecx_only() {
        let (service, _tmp, data, idx, _) = make_split_idx_ec_decode_service(&[], true).await;
        let idx_sidecar = format!("{idx}/1.ecsum");
        std::fs::write(&idx_sidecar, b"x").unwrap();

        service
            .volume_ec_shards_to_volume(ec_shards_to_volume_request())
            .await
            .unwrap();

        assert!(!std::path::Path::new(&format!("{data}/1.ecsum")).exists());
        assert!(std::path::Path::new(&idx_sidecar).exists());
    }

    /// A data shard that fails its .ecsum checksum must fail the decode and
    /// leave every shard and the sidecar in place for a repair.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_volume_ec_shards_to_volume_rejects_a_corrupt_data_shard() {
        let (service, _tmp, data, _idx, _) = make_split_idx_ec_decode_service(&[], false).await;
        assert_corrupt_data_shard_rejected(&service, &data).await;
    }

    /// A rebuild's backfill writes the sidecar after the shards are mounted,
    /// without reloading the runtimes: the decode must still find it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_volume_ec_shards_to_volume_rejects_a_corrupt_shard_with_a_late_sidecar() {
        let (service, _tmp, data, _idx, _) = make_split_idx_ec_decode_service(&[], false).await;
        let sidecar = format!("{data}/1.ecsum");
        let hidden = format!("{data}/1.ecsum.hidden");
        std::fs::rename(&sidecar, &hidden).unwrap();
        {
            let mut store = service.state.store.write().unwrap();
            for ec_vol in store.find_all_ec_volumes_mut(VolumeId(1)) {
                ec_vol.reload_bitrot_sidecar(&[]).unwrap();
                assert_eq!(
                    ec_vol.bitrot_protection().1,
                    crate::storage::erasure_coding::ec_bitrot::BitrotStatus::Off,
                    "precondition: the mounted runtime holds no protection"
                );
            }
        }
        std::fs::rename(&hidden, &sidecar).unwrap();
        assert_corrupt_data_shard_rejected(&service, &data).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_volume_ec_shards_to_volume_refuses_a_late_sidecar_with_another_layout() {
        use crate::storage::erasure_coding::ec_bitrot;
        let (service, _tmp, data, _idx, _) = make_split_idx_ec_decode_service(&[], false).await;
        let sidecar = format!("{data}/1.ecsum");
        let hidden = format!("{data}/1.ecsum.hidden");
        std::fs::rename(&sidecar, &hidden).unwrap();
        {
            let mut store = service.state.store.write().unwrap();
            for ec_vol in store.find_all_ec_volumes_mut(VolumeId(1)) {
                ec_vol.reload_bitrot_sidecar(&[]).unwrap();
            }
        }
        let mut prot = ec_bitrot::load_bitrot_sidecar(&hidden).unwrap();
        prot.ec_shard_config.as_mut().unwrap().parity_shards = 2;
        ec_bitrot::save_bitrot_sidecar(&sidecar, &prot).unwrap();
        std::fs::remove_file(&hidden).unwrap();

        let err = service
            .volume_ec_shards_to_volume(ec_shards_to_volume_request())
            .await
            .unwrap_err();

        assert!(
            err.message().contains("refusing to serve"),
            "unexpected error: {}",
            err.message()
        );
        assert!(!std::path::Path::new(&format!("{data}/1.dat")).exists());
        for shard_id in 0..14 {
            assert!(std::path::Path::new(&format!("{data}/1.ec{shard_id:02}")).exists());
        }
    }

    /// An unmount between the job snapshot and the verification leaves no
    /// runtime to resolve the sidecar: the job must refuse, not verify as Off.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_ec_decode_job_refuses_when_every_runtime_was_unmounted() {
        let (service, _tmp, data, _idx, _) = make_split_idx_ec_decode_service(&[], false).await;
        let job = {
            let store = service.state.store.read().unwrap();
            let (ec_vol, shard_dirs) = store
                .collect_ec_shard_dirs(
                    VolumeId(1),
                    crate::storage::erasure_coding::ec_shard::MAX_SHARD_COUNT,
                )
                .unwrap();
            let data_shards = ec_vol.data_shards as usize;
            EcDecodeJob {
                vid: VolumeId(1),
                version: ec_vol.version,
                dat_dir: ec_vol.dir.clone(),
                ecx_dir: ec_vol.ecx_actual_dir().to_string(),
                idx_dir: ec_vol.dir_idx.clone(),
                collection: ec_vol.collection.clone(),
                vif_dat_file_size: ec_vol.dat_file_size,
                large_block_size: ec_vol.large_block_size() as usize,
                small_block_size: ec_vol.small_block_size() as usize,
                shard_dirs: shard_dirs[..data_shards]
                    .iter()
                    .map(|d| d.clone().unwrap())
                    .collect(),
                needle_map_kind: store.needle_map_kind,
            }
        };
        service
            .volume_ec_shards_unmount(Request::new(
                volume_server_pb::VolumeEcShardsUnmountRequest {
                    volume_id: 1,
                    shard_ids: (0..14).collect(),
                    encode_ts_ns: 0,
                },
            ))
            .await
            .unwrap();
        let shard = format!("{data}/1.ec03");
        let mut bytes = std::fs::read(&shard).unwrap();
        bytes[0] ^= 0xff;
        std::fs::write(&shard, bytes).unwrap();

        let err = job.run(&service.state).unwrap_err();

        assert!(
            err.message().contains("unmounted during the decode"),
            "unexpected error: {}",
            err.message()
        );
        assert!(!std::path::Path::new(&format!("{data}/1.dat")).exists());
    }

    async fn assert_corrupt_data_shard_rejected(service: &VolumeGrpcService, data: &str) {
        let shard = format!("{data}/1.ec03");
        let mut bytes = std::fs::read(&shard).unwrap();
        bytes[0] ^= 0xff;
        std::fs::write(&shard, bytes).unwrap();

        let err = service
            .volume_ec_shards_to_volume(ec_shards_to_volume_request())
            .await
            .unwrap_err();

        assert!(
            err.message().contains("data shard 3"),
            "unexpected error: {}",
            err.message()
        );
        assert!(!std::path::Path::new(&format!("{data}/1.dat")).exists());
        assert!(std::path::Path::new(&format!("{data}/1.ecsum")).exists());
        for shard_id in 0..14 {
            assert!(std::path::Path::new(&format!("{data}/1.ec{shard_id:02}")).exists());
        }
    }

    /// Replaces the idx-dir .ecj with a FIFO: the decode's open of it blocks
    /// until [`release_ecj_fifo`] opens the write end.
    #[cfg(unix)]
    fn make_ecj_fifo(idx: &str) -> String {
        let fifo = format!("{idx}/1.ecj");
        std::fs::remove_file(&fifo).unwrap();
        let path = std::ffi::CString::new(fifo.clone()).unwrap();
        // SAFETY: `path` is a valid NUL-terminated string for the call.
        assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o644) }, 0);
        fifo
    }

    /// Opens the write end once the decode has the read end open, releasing
    /// it. Keep the returned handle so a later open does not block again.
    #[cfg(unix)]
    fn release_ecj_fifo(fifo: &str) -> std::fs::File {
        use std::os::unix::fs::OpenOptionsExt;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            match std::fs::OpenOptions::new()
                .write(true)
                .custom_flags(libc::O_NONBLOCK)
                .open(fifo)
            {
                Ok(writer) => return writer,
                // No reader yet.
                Err(e)
                    if e.raw_os_error() == Some(libc::ENXIO)
                        && std::time::Instant::now() < deadline =>
                {
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
                Err(e) => panic!("the decode never opened the .ecj: {e}"),
            }
        }
    }

    /// The decode's file I/O used to run on the async runtime: parked on a
    /// slow disk, it stalled every other task on that worker.
    #[cfg(unix)]
    #[tokio::test(flavor = "current_thread")]
    async fn test_volume_ec_shards_to_volume_decodes_off_the_runtime() {
        let (service, _tmp, data, idx, _) = make_split_idx_ec_decode_service(&[], true).await;
        let fifo = make_ecj_fifo(&idx);

        let probed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let releaser = {
            let probed = probed.clone();
            let state = service.state.clone();
            std::thread::spawn(move || {
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
                while !probed.load(Ordering::SeqCst) && std::time::Instant::now() < deadline {
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
                let probed_while_parked = probed.load(Ordering::SeqCst);
                assert!(
                    state.store.try_write().is_ok(),
                    "the decode must not hold the store lock"
                );
                (probed_while_parked, release_ecj_fifo(&fifo))
            })
        };

        let (result, ()) = tokio::join!(
            service.volume_ec_shards_to_volume(ec_shards_to_volume_request()),
            async { probed.store(true, Ordering::SeqCst) }
        );
        let (probed_while_parked, _writer) = releaser.join().unwrap();
        result.unwrap();
        assert!(
            probed_while_parked,
            "another task on the runtime must run while the decode is parked"
        );
        assert!(std::path::Path::new(&format!("{data}/1.dat")).exists());
    }

    /// A delete journaled while the .dat is written still reaches the .idx:
    /// the journals are read again just before it.
    #[cfg(unix)]
    #[tokio::test(flavor = "current_thread")]
    async fn test_volume_ec_shards_to_volume_keeps_a_delete_journaled_mid_decode() {
        let (service, _tmp, _data, idx, _) = make_split_idx_ec_decode_service(&[], true).await;
        let fifo = make_ecj_fifo(&idx);

        let probed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let deleter = {
            let probed = probed.clone();
            let state = service.state.clone();
            std::thread::spawn(move || {
                // The handler has taken its snapshot and handed off the decode.
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
                while !probed.load(Ordering::SeqCst) && std::time::Instant::now() < deadline {
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
                // Held until the delete is journaled, so the decode cannot
                // catch up before it; the release proves the decode is parked
                // on the idx-dir .ecj, past its first read of the data-dir one.
                let mut store = state.store.write().unwrap();
                let writer = release_ecj_fifo(&fifo);
                store
                    .find_ec_volume_mut(VolumeId(1))
                    .unwrap()
                    .journal_delete(NeedleId(2))
                    .unwrap();
                writer
            })
        };

        let (result, ()) = tokio::join!(
            service.volume_ec_shards_to_volume(ec_shards_to_volume_request()),
            async { probed.store(true, Ordering::SeqCst) }
        );
        let _writer = deleter.join().unwrap();
        result.unwrap();
        assert_decoded_volume(&service, (2, 0), &[1, 3], &[2]);
    }

    /// A second decode while one is in flight is refused: the blocking job
    /// outlives a dropped request and would race a retry on the same files.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_volume_ec_shards_to_volume_rejects_overlapping_decode() {
        let (service, _tmp, _data, _idx, _) = make_split_idx_ec_decode_service(&[], false).await;
        service
            .state
            .ec_decodes_in_flight
            .lock()
            .unwrap()
            .insert(VolumeId(1));

        let err = service
            .volume_ec_shards_to_volume(ec_shards_to_volume_request())
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unavailable);
    }

    /// The blob-delete tail check must run under the journal lock: a delete
    /// that passed an earlier check could still be parked behind an append
    /// when the decode claims the tail, then commit its journal append after
    /// the rebuilt .idx — an acknowledged delete the mount would never see.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_volume_ec_blob_delete_rechecks_tail_under_journal_lock() {
        let (service, _tmp, _data, idx, _) = make_split_idx_ec_decode_service(&[], false).await;
        let state = service.state.clone();
        let (appender, path_lock) = {
            let store = state.store.read().unwrap();
            let ev = store.find_ec_volume(VolumeId(1)).unwrap();
            (ev.journal_appender(), ev.journal_path_lock().unwrap())
        };
        // A delete takes the path lock before the journal lock and gives both
        // up together, so with the journal lock held here the path lock is
        // busy exactly while the delete is parked on it.
        let path_busy_becomes = |busy: bool| {
            let path_lock = path_lock.clone();
            async move {
                let deadline =
                    std::time::Instant::now() + std::time::Duration::from_secs(5);
                while path_lock.try_lock().is_ok() == busy {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "path lock never became busy={busy}"
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
            }
        };

        // Park the delete on the journal lock; the tail is claimed while it
        // waits — the interleaving a check taken before the lock missed.
        let held = appender.lock_journal();
        let delete = tokio::spawn(async move {
            service
                .volume_ec_blob_delete(Request::new(volume_server_pb::VolumeEcBlobDeleteRequest {
                    volume_id: 1,
                    file_key: 1,
                    collection: String::new(),
                    version: 0,
                }))
                .await
        });
        path_busy_becomes(true).await;
        assert!(
            state.store.try_write().is_ok(),
            "a delete waiting on its journal must not hold the store lock"
        );
        state
            .ec_decode_tail
            .lock()
            .unwrap()
            .insert(VolumeId(1));
        drop(held);

        // Under the lock the delete sees the tail, gives up both locks
        // without appending, and parks on the notify.
        path_busy_becomes(false).await;
        assert_eq!(
            std::fs::metadata(format!("{idx}/1.ecj")).map_or(0, |m| m.len()),
            0,
            "a delete must not commit while its volume is in the decode tail"
        );
        assert!(!delete.is_finished());

        state
            .ec_decode_tail
            .lock()
            .unwrap()
            .remove(&VolumeId(1));
        state.ec_decode_tail_notify.notify_waiters();
        delete.await.unwrap().unwrap();

        let ecj = std::fs::read(format!("{idx}/1.ecj")).unwrap();
        assert_eq!(
            ecj.len(),
            NEEDLE_ID_SIZE,
            "the delayed delete must land on the surviving journal"
        );
    }

    /// A normal mount must exclude an in-flight decode for the same volume —
    /// it could observe a half-swapped .dat/.idx — without holding the set
    /// lock across the disk work, and the claim must not outlive the call.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_volume_mount_claims_the_vid_against_decodes() {
        let (service, _tmp) = make_local_service_with_volume("mount_claim", None);
        let mount_req = |volume_id| {
            Request::new(volume_server_pb::VolumeMountRequest {
                volume_id,
                collection: Some(String::new()),
            })
        };

        service
            .state
            .ec_decodes_in_flight
            .lock()
            .unwrap()
            .insert(VolumeId(1));
        let err = service.volume_mount(mount_req(1)).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unavailable);
        service
            .state
            .ec_decodes_in_flight
            .lock()
            .unwrap()
            .remove(&VolumeId(1));

        // A mount that fails on disk still releases the claim it took.
        let _ = service.volume_mount(mount_req(2)).await;
        assert!(
            service
                .state
                .ec_decodes_in_flight
                .lock()
                .unwrap()
                .is_empty(),
            "the mount claim must not outlive the call"
        );
    }

    /// A copy claims the vid before it snapshots the store. A mount that
    /// gets in afterwards would load files the copy's cleanup then unlinks.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_volume_mount_refuses_a_volume_being_copied() {
        let (service, _tmp) = make_local_service_with_volume("mount_during_copy", None);
        service
            .state
            .volume_copies_in_flight
            .lock()
            .unwrap()
            .insert(VolumeId(2));

        let err = service
            .volume_mount(Request::new(volume_server_pb::VolumeMountRequest {
                volume_id: 2,
                collection: Some(String::new()),
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unavailable);
        assert!(
            err.message().contains("is being copied"),
            "{}",
            err.message()
        );

        service
            .state
            .volume_copies_in_flight
            .lock()
            .unwrap()
            .remove(&VolumeId(2));
        let err = service
            .volume_mount(Request::new(volume_server_pb::VolumeMountRequest {
                volume_id: 2,
                collection: Some(String::new()),
            }))
            .await
            .unwrap_err();
        assert_ne!(
            err.code(),
            tonic::Code::Unavailable,
            "a released claim must not keep refusing the mount: {err}"
        );
    }

    // Among storage errors, the filer requeues a delete only on "is read only"
    // (Go's DeleteVolumeNeedle text).
    #[tokio::test]
    async fn test_batch_delete_on_read_only_volume_says_is_read_only() {
        let request = || {
            Request::new(volume_server_pb::BatchDeleteRequest {
                file_ids: vec!["1,b00003344".to_string()],
                skip_cookie_check: false,
                fsync: false,
                skip_replica_check: false,
            })
        };

        let (service, _tmp) = make_local_service_with_volume("", None);
        service
            .state
            .store
            .write()
            .unwrap()
            .find_volume(VolumeId(1))
            .unwrap()
            .1
            .set_no_write_or_delete(true);
        let resp = service.batch_delete(request()).await.unwrap().into_inner();
        assert_eq!(resp.results.len(), 1);
        assert_eq!(resp.results[0].status, 500);
        assert_eq!(resp.results[0].error, "volume 1 is read only");

        // Controls: a writable volume, and one read-only but deletable.
        let (service, _tmp) = make_local_service_with_volume("", None);
        let resp = service.batch_delete(request()).await.unwrap().into_inner();
        assert_eq!(resp.results[0].status, 202, "{:?}", resp.results[0].error);

        let (service, _tmp) = make_local_service_with_volume("", None);
        service
            .state
            .store
            .write()
            .unwrap()
            .find_volume(VolumeId(1))
            .unwrap()
            .1
            .set_read_only_persist(true, false)
            .unwrap();
        let resp = service.batch_delete(request()).await.unwrap().into_inner();
        assert_eq!(resp.results[0].status, 202, "{:?}", resp.results[0].error);
    }

    // Go says "volume N not found[ on host:port]" with the same statuses; the
    // bare "not found" is kept on purpose: the filer skips it, whereas Go's
    // text is booked permanent and outranks a retryable sibling replica.
    #[tokio::test]
    async fn test_batch_delete_on_missing_volume_says_not_found() {
        let (service, _tmp) = make_local_service_with_volume("", None);
        for (skip_cookie_check, status) in [(false, 404), (true, 500)] {
            let resp = service
                .batch_delete(Request::new(volume_server_pb::BatchDeleteRequest {
                    file_ids: vec!["2,b00003344".to_string()],
                    skip_cookie_check,
                    fsync: false,
                    skip_replica_check: false,
                }))
                .await
                .unwrap()
                .into_inner();
            assert_eq!(resp.results[0].status, status, "skip={skip_cookie_check}");
            assert_eq!(resp.results[0].error, "not found");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn fetch_and_write_replica_fails_when_the_peer_goes_silent() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!(
            "http://{}/3,01637037d6?type=replicate",
            listener.local_addr().unwrap()
        );
        let client = reqwest::Client::new();
        let started = tokio::time::Instant::now();
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(600),
            fetch_and_write_replica(&client, &url, "", b"needle".to_vec(), 1, 6),
        )
        .await
        .expect("a replica that never answers must not hold the request");
        let err = result.expect_err("a silent replica must fail the write");
        assert!(err.contains("remote write needle 1 size 6"), "{err}");
        let elapsed = started.elapsed();
        assert!(
            elapsed >= FETCH_AND_WRITE_REPLICA_TIMEOUT
                && elapsed < FETCH_AND_WRITE_REPLICA_TIMEOUT + std::time::Duration::from_secs(1),
            "failed after {elapsed:?}: {err}"
        );
        drop(listener);
    }

    #[test]
    fn fetch_and_write_replica_timeout_grows_with_the_chunk() {
        let mib = REPLICA_MIN_BYTES_PER_SEC as usize;
        assert_eq!(
            fetch_and_write_replica_timeout(0),
            FETCH_AND_WRITE_REPLICA_TIMEOUT
        );
        assert_eq!(
            fetch_and_write_replica_timeout(1024 * mib),
            FETCH_AND_WRITE_REPLICA_TIMEOUT + std::time::Duration::from_secs(1024)
        );
        assert_eq!(
            fetch_and_write_replica_timeout(mib / 2),
            FETCH_AND_WRITE_REPLICA_TIMEOUT + std::time::Duration::from_millis(500)
        );
    }

    #[tokio::test]
    async fn fetch_and_write_replica_reports_the_peer_status() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let refusal = r#"{"error":"cookie mismatch: 0x2b"}"#;
        for (status_line, body, ok) in [
            ("201 Created", "", true),
            ("500 Internal Server Error", "", false),
            ("500 Internal Server Error", refusal, false),
            ("500 Internal Server Error", "<html>no</html>", false),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!(
                "http://{}/3,01637037d6?type=replicate",
                listener.local_addr().unwrap()
            );
            let peer = tokio::spawn(async move {
                let (mut conn, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut buf = [0u8; 4096];
                while !request.ends_with(b"--\r\n") {
                    let n = conn.read(&mut buf).await.unwrap();
                    assert!(n > 0, "request ended early");
                    request.extend_from_slice(&buf[..n]);
                }
                let reply = format!(
                    "HTTP/1.1 {status_line}\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                conn.write_all(reply.as_bytes()).await.unwrap();
                String::from_utf8_lossy(&request).into_owned()
            });
            let result = fetch_and_write_replica(
                &reqwest::Client::new(),
                &url,
                "",
                b"needle".to_vec(),
                1,
                6,
            )
            .await;
            let request = peer.await.unwrap();
            assert!(
                request.starts_with("POST /3,01637037d6?type=replicate "),
                "{request}"
            );
            assert!(request.contains("needle"), "{request}");
            assert_eq!(result.is_ok(), ok, "{status_line}: {result:?}");
            if let Err(err) = result {
                let said = if body == refusal {
                    ": cookie mismatch: 0x2b"
                } else {
                    "returned status 500 Internal Server Error"
                };
                assert!(err.ends_with(said), "{err}");
            }
        }
    }
}
