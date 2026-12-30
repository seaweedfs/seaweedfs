//! Heartbeat client: registers the volume server with the master.
//!
//! Implements the bidirectional streaming `SendHeartbeat` RPC to the master,
//! matching Go's `server/volume_grpc_client_to_master.go`.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::broadcast;
use tracing::{error, info, warn};

use super::grpc_client::{GrpcDialOptions, connect_channel, master_client};
use super::volume_server::{VolumeServerState, to_http_address};
use crate::pb::master_pb;
use crate::pb::volume_server_pb;
use crate::remote_storage::s3_tier::{S3TierBackend, S3TierConfig};
use crate::storage::erasure_coding::ec_shard::EcShardDiskCheck;
use crate::storage::store::Store;
use crate::storage::types::{NeedleId, VolumeId};
use crate::storage::volume::{FIRST_STATUS_WAIT, Volume};
use crate::storage::volume_report::VolumeReportKey;
use crate::storage::volume_report_hash::report_hash;

const DUPLICATE_UUID_RETRY_MESSAGE: &str = "duplicate UUIDs detected, retrying connection";
/// Ends a heartbeat stream whose master stopped answering. Mirrors Go's
/// errMasterSilent.
const MASTER_SILENT_MESSAGE: &str = "master stopped answering heartbeats";
const MAX_DUPLICATE_UUID_RETRIES: u32 = 3;
const MAX_TTL_VOLUME_REMOVAL_DELAY: u32 = 10;

/// Configuration for the heartbeat client.
#[derive(Clone)]
pub struct HeartbeatConfig {
    pub ip: String,
    pub port: u16,
    pub grpc_port: u16,
    pub public_url: String,
    pub data_center: String,
    pub rack: String,
    pub master_addresses: Vec<String>,
    pub pulse_seconds: u64,
}

/// Run the heartbeat loop using VolumeServerState.
///
/// Mirrors Go's `volume_grpc_client_to_master.go` heartbeat():
/// - On leader redirect: sleep 3s, then connect directly to the new leader
/// - On duplicate UUID error: exponential backoff (2s, 4s, 8s), exit after 3 retries
/// - On other errors: sleep pulse interval, reset to seed master list iteration
pub async fn run_heartbeat_with_state(
    config: HeartbeatConfig,
    state: Arc<VolumeServerState>,
    mut shutdown_rx: broadcast::Receiver<()>,
) {
    info!(
        "Starting heartbeat to master nodes: {:?}",
        config.master_addresses
    );

    if config.master_addresses.is_empty() {
        warn!("Volume server has no master addresses to heartbeat to; heartbeats disabled");
        state.is_heartbeating.store(false, Ordering::Relaxed);
        return;
    }

    let pulse = Duration::from_secs(config.pulse_seconds.max(1));
    let mut new_leader: Option<String> = None;
    let mut duplicate_retry_count: u32 = 0;
    // When a stream a leader had answered last ended, `None` before first
    // registration. Until then, and for a pulse after each loss, the retry
    // loop reconnects promptly instead of pacing a full pulse. Mirrors Go's
    // `confirmedLeaderOnce` and `leaderLostAt`.
    let mut leader_lost_at: Option<tokio::time::Instant> = None;
    let mut silent_master = SilentMasterSkip::new(SILENT_MASTER_SKIP);

    loop {
        let mut tried_hints: HashSet<String> = HashSet::new();
        for master_addr in &config.master_addresses {
            if is_stopping(&state) {
                state.is_heartbeating.store(false, Ordering::Relaxed);
                info!("Heartbeat stopping");
                return;
            }
            if shutdown_rx.try_recv().is_ok() {
                state.is_heartbeating.store(false, Ordering::Relaxed);
                info!("Heartbeat shutting down");
                return;
            }

            // Named leaders are tried on top of the seed scan rather than in
            // the next seed's place: a peer that keeps naming a dead leader
            // would otherwise eat that seed's slot on every pass and starve
            // it. A fresh name is followed right away — the pending seed may
            // be the master the stream just lost — and a name already dialed
            // this pass is not dialed again. A hint naming the upcoming seed
            // is covered by the seed dial itself. Mirrors Go's heartbeat loop.
            let mut hints = 0;
            while let Some(leader) = new_leader.clone() {
                let leader_http = to_http_address(&leader).into_owned();
                if leader_http == to_http_address(master_addr).as_ref()
                    || tried_hints.contains(&leader_http)
                    || hints >= config.master_addresses.len()
                {
                    break;
                }
                tried_hints.insert(leader_http);
                hints += 1;
                // the new leader may actually is the same master
                // need to wait a bit before adding itself
                tokio::time::sleep(Duration::from_secs(3)).await;
                new_leader = heartbeat_once(
                    &config,
                    &state,
                    &leader,
                    pulse,
                    &mut shutdown_rx,
                    &mut leader_lost_at,
                    &mut duplicate_retry_count,
                    &mut silent_master,
                )
                .await;
                if is_stopping(&state) {
                    break;
                }
            }
            if is_stopping(&state) {
                break;
            }
            if let Some(ref leader) = new_leader
                && to_http_address(leader) == to_http_address(master_addr)
            {
                // the seed dial covers a hint that names the seed itself
                new_leader = None;
            }
            tried_hints.insert(to_http_address(master_addr).into_owned());
            if let Some(named) = heartbeat_once(
                &config,
                &state,
                master_addr,
                pulse,
                &mut shutdown_rx,
                &mut leader_lost_at,
                &mut duplicate_retry_count,
                &mut silent_master,
            )
            .await
            {
                // A hint the cap left untried stays pending: the seed's
                // answer replaces it only once it was dialed.
                let tried = new_leader
                    .as_ref()
                    .is_none_or(|p| tried_hints.contains(to_http_address(p).as_ref()));
                if tried {
                    new_leader = Some(named);
                }
            }
            if is_stopping(&state) {
                break;
            }
        }

        // Pacing lives in the per-attempt error path, as in Go: a failed try
        // already slept its retry delay, so a round-losing pass over the seed
        // list restarts right away.
    }
}

/// One heartbeat attempt on `target_addr`; returns the leader the stream or
/// the peer refresh named — `None` when neither did. Mirrors Go's
/// `heartbeatOnce`.
#[allow(clippy::too_many_arguments)]
async fn heartbeat_once(
    config: &HeartbeatConfig,
    state: &Arc<VolumeServerState>,
    target_addr: &str,
    pulse: Duration,
    shutdown_rx: &mut broadcast::Receiver<()>,
    leader_lost_at: &mut Option<tokio::time::Instant>,
    duplicate_retry_count: &mut u32,
    silent_master: &mut SilentMasterSkip,
) -> Option<String> {
    if silent_master.skips(&config.master_addresses, target_addr) {
        return ask_about_silent_master(config, state, silent_master, pulse).await;
    }
    let grpc_addr = to_grpc_address(target_addr);
    info!("Connecting heartbeat to master {}", grpc_addr);

    // Determine what action to take after the heartbeat attempt.
    // We convert the error to a string immediately so the non-Send
    // Box<dyn Error> is dropped before any .await point.
    enum PostAction {
        SleepDuplicate(Duration),
        SleepPulse,
    }
    let mut confirmed_leader = false;
    let result = do_heartbeat(
        config,
        state,
        &grpc_addr,
        target_addr,
        pulse,
        shutdown_rx,
        &mut confirmed_leader,
        silent_master,
    )
    .await
    .map_err(|e| e.to_string());
    if confirmed_leader {
        *leader_lost_at = Some(tokio::time::Instant::now());
    }
    let action = match result {
        Ok(Some(leader)) => {
            info!("Master leader changed to {}", leader);
            return Some(leader);
        }
        Ok(None) => {
            *duplicate_retry_count = 0;
            return None;
        }
        Err(err_msg) => {
            warn!("Heartbeat to {} error: {}", grpc_addr, err_msg);
            crate::metrics::MASTER_DISCONNECTIONS
                .with_label_values(&[to_http_address(target_addr).as_ref()])
                .inc();
            if err_msg.contains(MASTER_SILENT_MESSAGE) {
                // Followers that have not seen the election yet still name it.
                silent_master.left(target_addr);
                // Lookups stop going to it now, not only once the lookup
                // below has had the answers, which can take a whole pulse;
                // also when every master is skipped, so that none is and the
                // lookup asks it too. Mirrors Go.
                {
                    let mut published = state.current_master_url.write().await;
                    if to_http_address(published.as_str()) == to_http_address(target_addr) {
                        published.clear();
                    }
                }
                if silent_master.skips(&config.master_addresses, target_addr) {
                    info!(
                        "Asking the other masters for the leader instead of {} for {:?}",
                        target_addr, silent_master.skip
                    );
                }
            }

            if err_msg.contains(DUPLICATE_UUID_RETRY_MESSAGE) {
                if *duplicate_retry_count >= MAX_DUPLICATE_UUID_RETRIES {
                    error!(
                        "Shut down Volume Server due to persistent duplicate volume directories after 3 retries"
                    );
                    error!("Please check if another volume server is using the same directory");
                    std::process::exit(1);
                }
                let retry_delay = duplicate_uuid_retry_delay(*duplicate_retry_count);
                *duplicate_retry_count += 1;
                warn!(
                    "Waiting {:?} before retrying due to duplicate UUID detection (attempt {}/3)...",
                    retry_delay, duplicate_retry_count
                );
                PostAction::SleepDuplicate(retry_delay)
            } else {
                *duplicate_retry_count = 0;
                PostAction::SleepPulse
            }
        }
    };

    match action {
        PostAction::SleepDuplicate(delay) => {
            tokio::time::sleep(delay).await;
        }
        PostAction::SleepPulse => {
            // The lookup spends part of the retry delay rather than adding
            // to it.
            let retry_at = tokio::time::Instant::now() + pulse;
            let unregistered_or_just_lost = leader_lost_at.is_none_or(|at| at.elapsed() < pulse);
            // With every master skipped all are asked, but a skip running
            // out during the lookup makes the others skipped again.
            let leader = if silent_master.skipping() {
                // Asked at all, a master that stopped answering would hold the
                // lookup until it times out, and the others' answers can
                // still name it, whichever master this stream was to.
                leader_other_than(config, state, silent_master, target_addr, pulse).await
            } else {
                refresh_leader_from_peers(config, state, target_addr, pulse).await
            };
            let mut wait = retry_at.saturating_duration_since(tokio::time::Instant::now());
            if wait > Duration::from_secs(1)
                && (!state.current_master().await.is_empty() || unregistered_or_just_lost)
            {
                // A leader just named by the refresh usually accepts the
                // next stream right away, an unregistered server has
                // nothing else to do, and a master that just dropped the
                // stream is usually back within a second, so reconnect
                // promptly. Otherwise keep the pulse backoff.
                wait = Duration::from_secs(1);
            }
            tokio::time::sleep(wait).await;
            if let Some(leader) = leader
                && to_http_address(&leader) != to_http_address(target_addr)
            {
                // Dial the leader the other masters just named rather than
                // the next seed, which can be the master this stream just
                // lost: an unreachable master holds each dial for the
                // connect timeout before the loop moves on.
                return Some(leader);
            }
        }
    }
    None
}

/// How long the heartbeat loop asks the other masters for the leader instead
/// of dialing a master it left because it stopped answering: one master
/// silence period, three of its 5s pulses. Until they elect a new leader the
/// followers still name the stopped one, and their election timeout (10s by
/// default) started when they last heard from it, before this server noticed.
/// Mirrors Go's silentMasterSkip.
const SILENT_MASTER_SKIP: Duration = Duration::from_secs(15);

/// How long a heartbeat pass held up by a slow disk still counts as a live
/// server. Past it the server goes silent, so the master drops one whose disk
/// answers nothing.
const HEARTBEAT_COLLECT_LIMIT: Duration = Duration::from_secs(120);

/// The masters heartbeat streams left because they stopped answering, which
/// `heartbeat_once` asks the other masters about instead of dialing, each
/// for `skip`. Mirrors Go's silentMasters.
struct SilentMasterSkip {
    skip: Duration,
    /// Until when each master is skipped, by HTTP address.
    left: HashMap<String, tokio::time::Instant>,
}

impl SilentMasterSkip {
    fn new(skip: Duration) -> Self {
        Self {
            skip,
            left: HashMap::new(),
        }
    }

    /// Starts the skip of `master`. Each master keeps its own skip, so one
    /// more going silent does not end the skip of an earlier one; skips that
    /// are over are dropped.
    fn left(&mut self, master: &str) {
        let now = tokio::time::Instant::now();
        self.left.retain(|_, until| now < *until);
        self.left
            .insert(to_http_address(master).into_owned(), now + self.skip);
    }

    /// The HTTP addresses of the masters whose skips last, while some other
    /// master remains to ask; none otherwise.
    fn skipped(&self, masters: &[String]) -> Vec<&str> {
        let now = tokio::time::Instant::now();
        let skipped: Vec<&str> = self
            .left
            .iter()
            .filter(|(_, until)| now < **until)
            .map(|(master, _)| master.as_str())
            .collect();
        if masters
            .iter()
            .all(|m| skipped.contains(&to_http_address(m).as_ref()))
        {
            return Vec::new();
        }
        skipped
    }

    /// Whether `target` is one of them.
    fn skips(&self, masters: &[String], target: &str) -> bool {
        let target = to_http_address(target);
        self.skipped(masters).contains(&target.as_ref())
    }

    /// Whether the skip of any master lasts, whether or not every master is
    /// skipped, so that none is.
    fn skipping(&self) -> bool {
        let now = tokio::time::Instant::now();
        self.left.values().any(|until| now < *until)
    }
}

/// Stands in for a heartbeat to a master a stream just left because it
/// stopped answering: dialing it again would only wait out another timeout.
/// Returns the leader the masters that are not skipped name, for the loop to
/// dial next; while they still name a skipped one, or none, gives them a
/// second. Mirrors Go's askAboutSilentMaster.
async fn ask_about_silent_master(
    config: &HeartbeatConfig,
    state: &Arc<VolumeServerState>,
    silent_master: &SilentMasterSkip,
    timeout: Duration,
) -> Option<String> {
    if let Some(leader) = leader_other_than(config, state, silent_master, "", timeout).await {
        return Some(leader);
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    None
}

/// Asks the masters that are not skipped who leads, `last` last, passing
/// over answers that name a master skipped by the time they come, and
/// publishes and returns the first other leader named. The skips are checked
/// as each answer comes, since one can run out during the lookup, leaving
/// that master eligible and the others skipped again. Each master gets its
/// share of what is left of `timeout`, so one that takes the call and never
/// answers does not keep the rest unasked. Without a leader it publishes
/// none, as `refresh_leader_from_peers` does without an answer. Mirrors Go's
/// leaderOtherThan.
async fn leader_other_than(
    config: &HeartbeatConfig,
    state: &Arc<VolumeServerState>,
    silent_master: &SilentMasterSkip,
    last: &str,
    timeout: Duration,
) -> Option<String> {
    let skipped = silent_master.skipped(&config.master_addresses);
    let others: Vec<String> = config
        .master_addresses
        .iter()
        .filter(|m| !skipped.contains(&to_http_address(m).as_ref()))
        .cloned()
        .collect();
    let others = masters_asking_last(&others, last);
    let tls = state.outgoing_grpc_tls.as_ref();
    let deadline = tokio::time::Instant::now() + timeout;
    let mut leader = None;
    for (i, peer) in others.iter().enumerate() {
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        if left.is_zero() {
            break;
        }
        // A master asked because every master was skipped is skipped again
        // once another's skip runs out: asking it would only use up the time
        // left.
        if silent_master.skips(&config.master_addresses, peer) {
            continue;
        }
        let share = left / (others.len() - i) as u32;
        let grpc_addr = to_grpc_address(peer);
        let lookup = try_get_master_configuration(&grpc_addr, tls);
        if let Ok(Ok(resp)) = tokio::time::timeout(share, lookup).await
            && !resp.leader.is_empty()
            && !silent_master.skips(&config.master_addresses, &resp.leader)
        {
            leader = Some(resp.leader);
            break;
        }
    }
    match leader {
        Some(leader) => {
            publish_current_master(state, &leader).await;
            Some(leader)
        }
        None => {
            state.current_master_url.write().await.clear();
            None
        }
    }
}

/// Convert a master address to a gRPC `host:port` target.
///
/// Mirrors Go's `pb.ServerToGrpcAddress()`:
/// - `host:port.grpcPort` returns `host:grpcPort` (explicit gRPC port).
/// - `host:port` returns `host:(port+10000)` (Go's default offset).
/// - Anything that fails to parse is returned unchanged.
pub fn to_grpc_address(master_addr: &str) -> String {
    if let Some((host, port_str)) = master_addr.rsplit_once(':') {
        // "host:port.grpcPort" — the part after the last '.' is the gRPC port.
        if let Some((_, grpc_port)) = port_str.rsplit_once('.')
            && grpc_port.parse::<u16>().is_ok()
        {
            return format!("{}:{}", host, grpc_port);
        }
        if let Ok(port) = port_str.parse::<u16>() {
            let grpc_port = port + 10000;
            return format!("{}:{}", host, grpc_port);
        }
    }
    master_addr.to_string()
}

/// Call GetMasterConfiguration on seed masters before starting the heartbeat loop.
/// Mirrors Go's `checkWithMaster()` in `volume_grpc_client_to_master.go`.
/// Retries across all seed masters with a 1790ms sleep between rounds (matching Go).
/// Stores metrics address/interval from the response into server state.
async fn check_with_master(config: &HeartbeatConfig, state: &Arc<VolumeServerState>) {
    loop {
        for master_addr in &config.master_addresses {
            let grpc_addr = to_grpc_address(master_addr);
            match try_get_master_configuration(&grpc_addr, state.outgoing_grpc_tls.as_ref()).await {
                Ok(resp) => {
                    let changed = apply_metrics_push_settings(
                        state,
                        &resp.metrics_address,
                        resp.metrics_interval_seconds,
                    );
                    if changed {
                        state.metrics_notify.notify_waiters();
                    }
                    apply_storage_backends(&resp.storage_backends);
                    info!(
                        "Got master configuration from {}: metrics_address={}, metrics_interval={}s",
                        master_addr, resp.metrics_address, resp.metrics_interval_seconds
                    );
                    return;
                }
                Err(e) => {
                    warn!("checkWithMaster {}: {}", master_addr, e);
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(1790)).await;
    }
}

pub async fn prime_master_configuration(config: &HeartbeatConfig, state: &Arc<VolumeServerState>) {
    check_with_master(config, state).await;
}

pub async fn try_get_master_configuration(
    grpc_addr: &str,
    tls: Option<&super::grpc_client::OutgoingGrpcTlsConfig>,
) -> Result<master_pb::GetMasterConfigurationResponse, Box<dyn std::error::Error>> {
    let channel = connect_channel(grpc_addr, tls, GrpcDialOptions::unary()).await?;
    let mut client = master_client(channel);
    let resp = client
        .get_master_configuration(master_pb::GetMasterConfigurationRequest {})
        .await?;
    Ok(resp.into_inner())
}

/// Publish the leader the configured masters report, so lookups stop going
/// to the master the heartbeat just lost while the loop retries. Without an
/// answer inside `timeout` the published master is cleared: the lost master
/// is dead or no longer leader, and a follower answers lookups from its own
/// cache rather than refusing them, and returns it so the loop can dial it
/// next. The lost master is asked last: an unreachable one holds its lookup
/// open long enough to starve the peers that know the new leader. Mirrors
/// Go's refreshLeaderFromPeers.
async fn refresh_leader_from_peers(
    config: &HeartbeatConfig,
    state: &Arc<VolumeServerState>,
    lost: &str,
    timeout: Duration,
) -> Option<String> {
    let ordered = masters_asking_last(&config.master_addresses, lost);
    let lookup = lookup_leader_from_peers(&ordered, state.outgoing_grpc_tls.as_ref());
    match tokio::time::timeout(timeout, lookup).await {
        Ok(Some(leader)) => {
            publish_current_master(state, &leader).await;
            Some(leader)
        }
        _ => {
            state.current_master_url.write().await.clear();
            None
        }
    }
}

/// Return masters with every entry equal to `lost` (same HTTP address) moved
/// to the end, keeping the order of the rest. Mirrors Go's mastersAskingLast.
fn masters_asking_last(masters: &[String], lost: &str) -> Vec<String> {
    let lost_http = to_http_address(lost);
    let mut ordered = Vec::with_capacity(masters.len());
    let mut tail = Vec::new();
    for m in masters {
        if !lost.is_empty() && to_http_address(m) == lost_http {
            tail.push(m.clone());
        } else {
            ordered.push(m.clone());
        }
    }
    ordered.extend(tail);
    ordered
}

/// Ask each seed master for the raft leader and return the first answer, or
/// None when none replies with one. Mirrors Go's
/// `operation.LookupRaftLeaderMaster`.
pub async fn lookup_leader_from_peers(
    master_addrs: &[String],
    tls: Option<&super::grpc_client::OutgoingGrpcTlsConfig>,
) -> Option<String> {
    for master_addr in master_addrs {
        let grpc_addr = to_grpc_address(master_addr);
        if let Ok(resp) = try_get_master_configuration(&grpc_addr, tls).await
            && !resp.leader.is_empty()
        {
            return Some(resp.leader);
        }
    }
    None
}

fn is_stopping(state: &VolumeServerState) -> bool {
    *state.is_stopping.read().unwrap()
}

/// Store the master lookups should go to, in the address form it was
/// announced in — `host:port` or `host:port.grpcPort` — so an explicit gRPC
/// port survives to the gRPC callers, mirroring Go's setCurrentMaster.
/// The heartbeat calls this only for a master known to lead.
async fn publish_current_master(state: &Arc<VolumeServerState>, master: &str) {
    *state.current_master_url.write().await = master.to_string();
}

fn duplicate_uuid_retry_delay(retry_count: u32) -> Duration {
    Duration::from_secs((1u64 << retry_count) * 2)
}

fn duplicate_directories(store: &Store, duplicated_uuids: &[String]) -> Vec<String> {
    let mut duplicate_dirs = Vec::new();
    for loc in &store.locations {
        if duplicated_uuids
            .iter()
            .any(|uuid| uuid == &loc.directory_uuid)
        {
            duplicate_dirs.push(loc.directory.clone());
        }
    }
    duplicate_dirs
}

fn apply_master_volume_options(store: &Store, hb_resp: &master_pb::HeartbeatResponse) -> bool {
    if hb_resp.volume_digest_supported {
        store.volume_report.accept_deltas();
    }
    if hb_resp.resend_full_volume_list {
        info!("master asked for the full volume list");
        store.volume_report.request_full_list();
    }
    let mut volume_opts_changed = false;
    if store.get_preallocate() != hb_resp.preallocate {
        store.set_preallocate(hb_resp.preallocate);
        volume_opts_changed = true;
    }
    if hb_resp.volume_size_limit > 0
        && store.volume_size_limit.load(Ordering::Relaxed) != hb_resp.volume_size_limit
    {
        store
            .volume_size_limit
            .store(hb_resp.volume_size_limit, Ordering::Relaxed);
        volume_opts_changed = true;
    }

    volume_opts_changed
}

type EcShardDeltaKey = (u32, String, u32, u32);

fn collect_ec_shard_delta_messages(
    store: &Store,
) -> HashMap<EcShardDeltaKey, master_pb::VolumeEcShardInformationMessage> {
    let mut messages = HashMap::new();

    for (disk_id, loc) in store.locations.iter().enumerate() {
        for (_, ec_vol) in loc.ec_volumes() {
            let (_, _, quarantined) = ec_vol.get_io_error_state();
            if quarantined {
                continue;
            }
            // Same numbers the full EC heartbeat carries, read off the active
            // generation's index and journal; one call covers every shard.
            let (file_count, delete_count) = ec_vol.file_and_delete_count();
            for shard in ec_vol.shards.iter().flatten() {
                messages.insert(
                    (
                        ec_vol.volume_id.0,
                        ec_vol.collection.clone(),
                        disk_id as u32,
                        shard.shard_id as u32,
                    ),
                    master_pb::VolumeEcShardInformationMessage {
                        id: ec_vol.volume_id.0,
                        collection: ec_vol.collection.clone(),
                        ec_index_bits: 1u32 << shard.shard_id,
                        shard_sizes: vec![shard.file_size()],
                        disk_type: ec_vol.disk_type.to_string(),
                        expire_at_sec: ec_vol.expire_at_sec,
                        disk_id: disk_id as u32,
                        file_count,
                        delete_count,
                        encode_ts_ns: ec_vol.encode_ts_ns,
                        ..Default::default()
                    },
                );
            }
        }
    }

    messages
}

fn diff_ec_shard_delta_messages(
    previous: &HashMap<EcShardDeltaKey, master_pb::VolumeEcShardInformationMessage>,
    current: &HashMap<EcShardDeltaKey, master_pb::VolumeEcShardInformationMessage>,
) -> (
    Vec<master_pb::VolumeEcShardInformationMessage>,
    Vec<master_pb::VolumeEcShardInformationMessage>,
) {
    let mut new_ec_shards = Vec::new();
    let mut deleted_ec_shards = Vec::new();

    for (key, message) in current {
        // Counts move with every delete; the full EC heartbeat carries those,
        // so only a change to the shard itself is news here.
        let unchanged = previous.get(key).is_some_and(|prev| {
            *message
                == master_pb::VolumeEcShardInformationMessage {
                    file_count: message.file_count,
                    delete_count: message.delete_count,
                    ..prev.clone()
                }
        });
        if !unchanged {
            new_ec_shards.push(message.clone());
        }
    }

    for (key, message) in previous {
        if !current.contains_key(key) {
            let mut deleted = message.clone();
            deleted.shard_sizes = vec![0];
            tracing::info!(
                volume_id = deleted.id,
                disk_id = deleted.disk_id,
                ec_index_bits = deleted.ec_index_bits,
                "deletes ec shards"
            );
            deleted_ec_shards.push(deleted);
        }
    }

    (new_ec_shards, deleted_ec_shards)
}

/// A volume heartbeat carries no shard list, only the expired shards it
/// deleted, so that is all it may take out of the delta baseline.
fn forget_reported_ec_deletions(
    last_ec_shards: &mut HashMap<EcShardDeltaKey, master_pb::VolumeEcShardInformationMessage>,
    heartbeat: &master_pb::Heartbeat,
) {
    last_ec_shards.retain(|(id, collection, disk_id, shard_id), _| {
        !heartbeat.deleted_ec_shards.iter().any(|deleted| {
            deleted.id == *id
                && deleted.collection == *collection
                && deleted.disk_id == *disk_id
                && deleted.ec_index_bits & (1u32 << shard_id) != 0
        })
    });
}

/// Perform one heartbeat session with a master server.
#[allow(clippy::too_many_arguments)]
async fn do_heartbeat(
    config: &HeartbeatConfig,
    state: &Arc<VolumeServerState>,
    grpc_addr: &str,
    current_master: &str,
    pulse: Duration,
    shutdown_rx: &mut broadcast::Receiver<()>,
    confirmed_leader: &mut bool,
    silent_master: &SilentMasterSkip,
) -> Result<Option<String>, Box<dyn std::error::Error>> {
    let channel = connect_channel(
        grpc_addr,
        state.outgoing_grpc_tls.as_ref(),
        GrpcDialOptions::long(),
    )
    .await?;

    let mut client = master_client(channel);

    let (tx, rx) = tokio::sync::mpsc::channel::<master_pb::Heartbeat>(32);

    // Keep track of what we sent, to generate delta updates
    let (initial_hb, initial_volumes) = off_runtime(config, state, |config, state| {
        // This master may know nothing about this server, and has not yet said
        // whether it understands digests, so start from the whole list, read
        // from the volumes.
        reset_reporting_and_wait(&state.store);
        collect_heartbeat_with_snapshot(config, state)
    })
    .await?;
    let mut last_volumes: HashMap<u32, VolumeIdentity> = volume_identities(&initial_volumes);

    // Send initial heartbeats BEFORE calling send_heartbeat to avoid deadlock:
    // the server won't send response headers until it receives the first message,
    // but send_heartbeat().await waits for response headers.
    tx.send(initial_hb).await?;
    let (initial_ec_hb, mut last_ec_shards) = ec_tick_pass(config, state).await?;
    tx.send(initial_ec_hb).await?;

    // A master that stops answering without closing the connection (a stopped
    // process, a hung host) would hold the stream until the transport's
    // keepalive gives up on the connection, more than a minute later. Any
    // master answers the first heartbeat before it applies the volume list it
    // carries; this call returns with that answer's headers, and the headers
    // and the answer share one deadline.
    let first_answer = pulse * 3;
    let first_answer_by = tokio::time::Instant::now() + first_answer;
    let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
    let response_stream =
        match tokio::time::timeout_at(first_answer_by, client.send_heartbeat(stream)).await {
            Ok(response) => response?.into_inner(),
            Err(_) => return Err(master_silent(current_master, first_answer)),
        };

    info!("Heartbeat stream established with {}", grpc_addr);
    if is_stopping(state) {
        state.is_heartbeating.store(false, Ordering::Relaxed);
        send_deregister_heartbeat(config, state, &tx, pulse).await;
        info!("Heartbeat stopping");
        return Ok(None);
    }
    state.is_heartbeating.store(true, Ordering::Relaxed);

    let mut volume_tick = tokio::time::interval(pulse);
    let mut ec_tick = tokio::time::interval(pulse * 17);
    volume_tick.tick().await;
    ec_tick.tick().await;

    let registered = Arc::new(AtomicBool::new(false));
    let alive = KeepAlive {
        config,
        state,
        tx: &tx,
        registered: &registered,
        period: pulse,
        limit: HEARTBEAT_COLLECT_LIMIT,
    };

    let (answers_tx, mut answers) = tokio::sync::mpsc::unbounded_channel();
    let (silenced_tx, mut silenced) = tokio::sync::watch::channel(None);
    let _reader = AbortOnDrop(tokio::spawn(read_answers(
        response_stream,
        (first_answer_by, first_answer),
        registered.clone(),
        answers_tx,
        silenced_tx,
    )));

    loop {
        tokio::select! {
            answer = answers.recv() => {
                match answer {
                    Some(Answer::Response(hb_resp)) => {
                        // A reply names the leader or comes from it, so it
                        // settles where lookups go before anything else on the
                        // reply is handled: a follower reply carries no other
                        // fields, and a leader stays the lookup target even
                        // when it rejects this registration. Mirrors Go.
                        if !hb_resp.leader.is_empty() {
                            if super::volume_server::to_http_address(current_master)
                                != super::volume_server::to_http_address(&hb_resp.leader)
                            {
                                // A follower that has not seen the election yet
                                // can still name the master just left for
                                // silence; the loop asks about that one instead
                                // of dialing it, so lookups must not go there
                                // either. The skip is checked as the redirect
                                // comes, since it can run out during the
                                // stream. Mirrors Go.
                                if !silent_master.skips(&config.master_addresses, &hb_resp.leader) {
                                    publish_current_master(state, &hb_resp.leader).await;
                                }
                                return Ok(Some(hb_resp.leader));
                            }
                        } else if !*confirmed_leader {
                            // The leader answers every new stream without
                            // naming a leader, so this peer is the one lookups
                            // go to.
                            *confirmed_leader = true;
                            publish_current_master(state, current_master).await;
                        }
                        if !hb_resp.duplicated_uuids.is_empty() {
                            let uuids = hb_resp.duplicated_uuids.clone();
                            let duplicate_dirs = off_runtime(config, state, move |_, state| {
                                duplicate_directories(&state.store.read().unwrap(), &uuids)
                            })
                            .await?;
                            error!(
                                "Master reported duplicate volume directories: {:?}",
                                duplicate_dirs
                            );
                            return Err(format!(
                                "{}: {:?}",
                                DUPLICATE_UUID_RETRY_MESSAGE, duplicate_dirs
                            )
                            .into());
                        }
                        let echo_max_volume_id = hb_resp.max_volume_id;
                        let echo_topology_id = hb_resp.topology_id.clone();
                        // One `during` for all the passes: each starts its own
                        // clock, and several short ones add up to a silence.
                        let adjusted = alive
                            .during(async {
                                off_runtime(config, state, move |_, state| {
                                    let stamps = state.store.read().unwrap().vid_stamps.clone();
                                    stamps.update(echo_max_volume_id, &echo_topology_id);
                                })
                                .await?;
                                if !volume_options_pass(config, state, &hb_resp).await?
                                    || !maybe_adjust_volume_max(config, state).await?
                                {
                                    return Ok(None);
                                }
                                off_runtime(config, state, collect_heartbeat_with_snapshot)
                                    .await
                                    .map(Some)
                            })
                            .await?;
                        if let Some((adjusted_hb, adjusted_volumes)) = adjusted {
                            last_volumes = volume_identities(&adjusted_volumes);
                            forget_reported_ec_deletions(&mut last_ec_shards, &adjusted_hb);
                            if let Some(ended) =
                                queue_heartbeat(&tx, adjusted_hb, state, &mut silenced, current_master).await
                            {
                                return ended;
                            }
                        }
                    }
                    Some(Answer::Closed) | None => return Ok(None),
                    Some(Answer::Failed(e)) => return Err(Box::new(e)),
                    Some(Answer::Silent(after)) => {
                        return Err(master_silent(current_master, after));
                    }
                }
            }

            _ = volume_tick.tick() => {
                let (current_hb, current_volumes) = alive
                    .during(async {
                        maybe_adjust_volume_max(config, state).await?;
                        off_runtime(config, state, collect_heartbeat_with_snapshot).await
                    })
                    .await?;
                last_volumes = volume_identities(&current_volumes);
                forget_reported_ec_deletions(&mut last_ec_shards, &current_hb);
                if let Some(ended) =
                    queue_heartbeat(&tx, current_hb, state, &mut silenced, current_master).await
                {
                    return ended;
                }
            }

            _ = ec_tick.tick() => {
                let (current_ec_hb, current_ec_shards) =
                    alive.during(ec_tick_pass(config, state)).await?;
                last_ec_shards = current_ec_shards;
                if let Some(ended) =
                    queue_heartbeat(&tx, current_ec_hb, state, &mut silenced, current_master).await
                {
                    return ended;
                }
            }

            _ = state.volume_state_notify.notified() => {
                if is_stopping(state) {
                    state.is_heartbeating.store(false, Ordering::Relaxed);
                    send_deregister_heartbeat(config, state, &tx, pulse).await;
                    info!("Heartbeat stopping");
                    return Ok(None);
                }
                let (held_volumes, current_ec_shards) =
                    alive.during(notify_pass(config, state)).await?;
                let current_volumes = volume_identities(&held_volumes);

                let mut new_vols = Vec::new();
                let mut del_vols = Vec::new();

                for (id, vol) in &current_volumes {
                    if let Some(previous) = last_volumes.get(id) {
                        if previous != vol {
                            del_vols.push(previous.to_short_message(*id));
                            new_vols.push(vol.to_short_message(*id));
                        }
                    } else {
                        new_vols.push(vol.to_short_message(*id));
                    }
                }

                for (id, vol) in &last_volumes {
                    if !current_volumes.contains_key(id) {
                        del_vols.push(vol.to_short_message(*id));
                    }
                }

                let (new_ec_shards, deleted_ec_shards) =
                    diff_ec_shard_delta_messages(&last_ec_shards, &current_ec_shards);

                // Collect current state for state-only or combined delta heartbeats.
                // Mirrors Go's StateUpdateChan case which sends state changes immediately.
                let current_state = Some(server_state(state));

                if !new_vols.is_empty()
                    || !del_vols.is_empty()
                    || !new_ec_shards.is_empty()
                    || !deleted_ec_shards.is_empty()
                {
                    let delta_hb = master_pb::Heartbeat {
                        ip: config.ip.clone(),
                        port: config.port as u32,
                        grpc_port: config.grpc_port as u32,
                        public_url: config.public_url.clone(),
                        data_center: config.data_center.clone(),
                        rack: config.rack.clone(),
                        new_volumes: new_vols,
                        deleted_volumes: del_vols,
                        new_ec_shards,
                        deleted_ec_shards,
                        state: current_state,
                        ..Default::default()
                    };
                    if let Some(ended) =
                        queue_heartbeat(&tx, delta_hb, state, &mut silenced, current_master).await
                    {
                        return ended;
                    }
                    last_volumes = current_volumes;
                    last_ec_shards = current_ec_shards;
                } else {
                    // State-only heartbeat (e.g., MarkReadonly/MarkWritable changed state
                    // without adding/removing volumes). Mirrors Go's StateUpdateChan case.
                    let state_hb = master_pb::Heartbeat {
                        ip: config.ip.clone(),
                        port: config.port as u32,
                        grpc_port: config.grpc_port as u32,
                        data_center: config.data_center.clone(),
                        rack: config.rack.clone(),
                        state: current_state,
                        ..Default::default()
                    };
                    if let Some(ended) =
                        queue_heartbeat(&tx, state_hb, state, &mut silenced, current_master).await
                    {
                        return ended;
                    }
                }
            }

            _ = shutdown_rx.recv() => {
                state.is_heartbeating.store(false, Ordering::Relaxed);
                send_deregister_heartbeat(config, state, &tx, pulse).await;
                info!("Sent deregistration heartbeat");
                return Ok(None);
            }
        }
    }
}

/// What the master said on a heartbeat stream, as `read_answers` hands it on.
enum Answer {
    Response(master_pb::HeartbeatResponse),
    Closed,
    Failed(tonic::Status),
    /// Nothing came for this long while an answer was due.
    Silent(Duration),
}

/// Reads the master's answers off a heartbeat stream for `do_heartbeat`, and
/// ends the stream when the master stops answering: the first answer is due
/// by `first_answer.0`, which is `first_answer.1` after the stream was
/// opened, and later ones only while the master pulses the stream
/// (pulse_period_ms), timed only while waiting for one, not while
/// `do_heartbeat` handles the one before. In a task of its own, a slow
/// handler can neither pass for a silent master nor let pulses crowd out the
/// heartbeats `do_heartbeat` sends. Silence is also signalled on `silenced`,
/// which `queue_heartbeat` watches. The reader never waits for `do_heartbeat`
/// to take an answer: a reader held up handing one over would stop timing
/// the stream, and `do_heartbeat`, waiting to queue a heartbeat into a stream
/// the master no longer reads, would then never learn that the master went
/// silent. While it waits, only the master's pulses can pile up, one a
/// period. Mirrors the receiver in Go's doHeartbeatWithRetry.
async fn read_answers(
    mut stream: tonic::Streaming<master_pb::HeartbeatResponse>,
    first_answer: (tokio::time::Instant, Duration),
    registered: Arc<AtomicBool>,
    answers: tokio::sync::mpsc::UnboundedSender<Answer>,
    silenced: tokio::sync::watch::Sender<Option<Duration>>,
) {
    let mut first = Some(first_answer);
    let mut pulsed = None;
    loop {
        let due = match (first.take(), pulsed) {
            (Some(first), _) => Some(first),
            (None, Some(window)) => Some((tokio::time::Instant::now() + window, window)),
            (None, None) => None,
        };
        let next = match due {
            Some((by, window)) => match tokio::time::timeout_at(by, stream.message()).await {
                Ok(next) => next,
                Err(_) => {
                    let _ = silenced.send(Some(window));
                    let _ = answers.send(Answer::Silent(window));
                    return;
                }
            },
            None => stream.message().await,
        };
        let answer = match next {
            Ok(Some(resp)) => {
                if resp.pulse_period_ms > 0 {
                    pulsed = Some(Duration::from_millis(u64::from(resp.pulse_period_ms)) * 3);
                }
                registered.store(resp.leader.is_empty(), Ordering::Relaxed);
                Answer::Response(resp)
            }
            Ok(None) => Answer::Closed,
            Err(status) => Answer::Failed(status),
        };
        let more = matches!(answer, Answer::Response(_));
        if answers.send(answer).is_err() || !more {
            return;
        }
    }
}

/// Queues a heartbeat for the master, unless `read_answers` finds the master
/// silent first: the queue does not drain into a stalled stream, and while
/// the loop waits on it, it does not see the silence answer. Returns how the
/// attempt ends, when it does.
async fn queue_heartbeat(
    tx: &tokio::sync::mpsc::Sender<master_pb::Heartbeat>,
    mut heartbeat: master_pb::Heartbeat,
    state: &VolumeServerState,
    silenced: &mut tokio::sync::watch::Receiver<Option<Duration>>,
    current_master: &str,
) -> Option<Result<Option<String>, Box<dyn std::error::Error>>> {
    let room = tokio::select! {
        room = tx.reserve() => room.ok(),
        Ok(after) = silenced.wait_for(Option::is_some) => {
            let after = (*after).unwrap_or_default();
            return Some(Err(master_silent(current_master, after)));
        }
    };
    // The select can take the room that frees up after the silence is
    // recorded, and the stream ends once the reader finds the master silent,
    // so the queue can also close with the silence before the select sees
    // it: either way the silence is what ends the attempt.
    let silent_for = *silenced.borrow();
    match (room, silent_for) {
        (_, Some(after)) => Some(Err(master_silent(current_master, after))),
        (Some(room), None) => {
            // Read again, so as not to undo what a keepalive told meanwhile.
            if heartbeat.state.is_some() {
                heartbeat.state = Some(server_state(state));
            }
            room.send(heartbeat);
            None
        }
        (None, None) => Some(Ok(None)),
    }
}

fn master_silent(master: &str, after: Duration) -> Box<dyn std::error::Error> {
    format!(
        "{}: no answer from {} for {:?}",
        MASTER_SILENT_MESSAGE, master, after
    )
    .into()
}

/// Aborts a task when dropped, so that it does not outlive what it serves.
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Queues the deregistration heartbeat, unless the master takes no heartbeat
/// for `within`: a stream the master no longer reads must not hold up the
/// shutdown, and the master drops a server it stops hearing from anyway.
async fn send_deregister_heartbeat(
    config: &HeartbeatConfig,
    state: &Arc<VolumeServerState>,
    tx: &tokio::sync::mpsc::Sender<master_pb::Heartbeat>,
    within: Duration,
) {
    let empty = match off_runtime(config, state, deregister_heartbeat).await {
        Ok(empty) => empty,
        Err(e) => {
            warn!("Deregistration heartbeat not built: {}", e);
            return;
        }
    };
    match tokio::time::timeout(within, tx.send(empty)).await {
        Ok(_) => tokio::time::sleep(Duration::from_millis(200)).await,
        Err(_) => warn!(
            "Deregistration heartbeat not queued: the master took no heartbeat for {:?}",
            within
        ),
    }
}

fn deregister_heartbeat(
    config: &HeartbeatConfig,
    state: &Arc<VolumeServerState>,
) -> master_pb::Heartbeat {
    let store = state.store.read().unwrap();
    // Deregister: no effective max computed, fall back to configured max.
    let (location_uuids, disk_tags) = collect_location_metadata(&store, &[]);
    master_pb::Heartbeat {
        id: store.id.clone(),
        ip: config.ip.clone(),
        port: config.port as u32,
        public_url: config.public_url.clone(),
        max_file_key: 0,
        data_center: config.data_center.clone(),
        rack: config.rack.clone(),
        has_no_volumes: true,
        has_no_ec_shards: true,
        grpc_port: config.grpc_port as u32,
        location_uuids,
        disk_tags,
        ..Default::default()
    }
}

fn apply_metrics_push_settings(
    state: &VolumeServerState,
    address: &str,
    interval_seconds: u32,
) -> bool {
    let mut runtime = state.metrics_runtime.write().unwrap();
    if runtime.push_gateway.address == address
        && runtime.push_gateway.interval_seconds == interval_seconds
    {
        return false;
    }
    runtime.push_gateway.address = address.to_string();
    runtime.push_gateway.interval_seconds = interval_seconds;
    true
}

/// Registers the master's S3 storage backends in the process-wide tier
/// registry, the single place both the tier-move handlers and `Volume` itself
/// resolve a backend from.
fn apply_storage_backends(storage_backends: &[master_pb::StorageBackend]) {
    if storage_backends.is_empty() {
        return;
    }

    let mut registry = crate::remote_storage::s3_tier::global_s3_tier_registry()
        .write()
        .unwrap();
    for backend in storage_backends {
        if backend.r#type != "s3" {
            continue;
        }

        let properties = &backend.properties;
        let config = S3TierConfig {
            access_key: properties
                .get("aws_access_key_id")
                .cloned()
                .unwrap_or_default(),
            secret_key: properties
                .get("aws_secret_access_key")
                .cloned()
                .unwrap_or_default(),
            region: properties.get("region").cloned().unwrap_or_default(),
            bucket: properties.get("bucket").cloned().unwrap_or_default(),
            endpoint: properties.get("endpoint").cloned().unwrap_or_default(),
            storage_class: properties.get("storage_class").cloned().unwrap_or_default(),
            force_path_style: parse_bool_property(properties.get("force_path_style")),
        };

        let backend_id = if backend.id.is_empty() {
            "default"
        } else {
            backend.id.as_str()
        };
        register_s3_backend(&mut registry, backend, backend_id, &config);
    }
}

fn register_s3_backend(
    registry: &mut crate::remote_storage::s3_tier::S3TierRegistry,
    backend: &master_pb::StorageBackend,
    backend_id: &str,
    config: &S3TierConfig,
) {
    let qualified_name = format!("{}.{}", backend.r#type, backend_id);
    if registry.get(&qualified_name).is_none() {
        registry.register(qualified_name, S3TierBackend::new(config));
    }
    if backend_id == "default" && registry.get(&backend.r#type).is_none() {
        registry.register(backend.r#type.clone(), S3TierBackend::new(config));
    }
}

fn parse_bool_property(value: Option<&String>) -> bool {
    value
        .map(|v| {
            matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "1" | "t" | "true" | "y" | "yes" | "on"
            )
        })
        .unwrap_or(true)
}

/// What a mount or unmount delta has to name, which is far less than the
/// information message the heartbeat carries. A server holding millions of
/// volumes cannot keep a whole message for each just to notice one leave; the
/// Go report state keeps the same fields for the same reason.
#[derive(Clone, PartialEq)]
struct VolumeIdentity {
    collection: String,
    disk_type: String,
    version: u32,
    replica_placement: u32,
    ttl: u32,
    disk_id: u32,
    read_only: bool,
    read_only_can_delete: bool,
}

impl VolumeIdentity {
    fn of(v: &master_pb::VolumeInformationMessage) -> Self {
        Self {
            collection: v.collection.clone(),
            disk_type: v.disk_type.clone(),
            version: v.version,
            replica_placement: v.replica_placement,
            ttl: v.ttl,
            disk_id: v.disk_id,
            read_only: v.read_only,
            read_only_can_delete: v.read_only_can_delete,
        }
    }

    fn to_short_message(&self, id: u32) -> master_pb::VolumeShortInformationMessage {
        master_pb::VolumeShortInformationMessage {
            id,
            collection: self.collection.clone(),
            version: self.version,
            replica_placement: self.replica_placement,
            ttl: self.ttl,
            disk_type: self.disk_type.clone(),
            disk_id: self.disk_id,
            read_only: self.read_only,
            read_only_can_delete: self.read_only_can_delete,
        }
    }
}

fn volume_identities(
    volumes: &[master_pb::VolumeInformationMessage],
) -> HashMap<u32, VolumeIdentity> {
    volumes
        .iter()
        .map(|v| (v.id, VolumeIdentity::of(v)))
        .collect()
}

/// Runs a store pass on the blocking pool, so waiting for the store lock
/// parks no runtime worker.
async fn off_runtime<T: Send + 'static>(
    config: &HeartbeatConfig,
    state: &Arc<VolumeServerState>,
    pass: impl FnOnce(&HeartbeatConfig, &Arc<VolumeServerState>) -> T + Send + 'static,
) -> Result<T, tokio::task::JoinError> {
    let (config, state) = (config.clone(), state.clone());
    tokio::task::spawn_blocking(move || pass(&config, &state)).await
}

fn server_state(state: &VolumeServerState) -> volume_server_pb::VolumeServerState {
    volume_server_pb::VolumeServerState {
        maintenance: state.maintenance.load(Ordering::Relaxed),
        version: state.state_version.load(Ordering::Relaxed),
    }
}

/// Keeps the server known to the master while a store pass waits on volume and
/// disk locks: the master drops a server it has not heard from for three
/// pulses. Mirrors Go's collectKeptAlive.
struct KeepAlive<'a> {
    config: &'a HeartbeatConfig,
    state: &'a VolumeServerState,
    tx: &'a tokio::sync::mpsc::Sender<master_pb::Heartbeat>,
    /// Whether the master last answered without naming another leader. One that
    /// did can win the election next, and must not register the server from a
    /// heartbeat without its id or gRPC port.
    registered: &'a AtomicBool,
    period: Duration,
    limit: Duration,
}

impl KeepAlive<'_> {
    /// Waits for `pass`, queueing a heartbeat with only the server's address
    /// every `period` until it ends or `limit` has passed.
    async fn during<T>(&self, pass: impl Future<Output = T>) -> T {
        let started = tokio::time::Instant::now();
        let mut ticks = tokio::time::interval_at(started + self.period, self.period);
        let mut silent = false;
        tokio::pin!(pass);
        loop {
            tokio::select! {
                done = &mut pass => return done,
                _ = ticks.tick(), if !silent => {
                    if started.elapsed() >= self.limit {
                        warn!(
                            "heartbeat pass still running after {:?}, going silent until it ends",
                            self.limit
                        );
                        silent = true;
                        continue;
                    }
                    // A server told to leave lets the master drop it.
                    if !self.registered.load(Ordering::Relaxed) || is_stopping(self.state) {
                        continue;
                    }
                    // A full queue is heartbeats the master has yet to read.
                    let _ = self.tx.try_send(master_pb::Heartbeat {
                        ip: self.config.ip.clone(),
                        port: self.config.port as u32,
                        data_center: self.config.data_center.clone(),
                        rack: self.config.rack.clone(),
                        state: Some(server_state(self.state)),
                        ..Default::default()
                    });
                }
            }
        }
    }
}

/// Applies the master's volume options; whether they changed.
async fn volume_options_pass(
    config: &HeartbeatConfig,
    state: &Arc<VolumeServerState>,
    hb_resp: &master_pb::HeartbeatResponse,
) -> Result<bool, tokio::task::JoinError> {
    let hb_resp = hb_resp.clone();
    off_runtime(config, state, move |_, state| {
        apply_master_volume_options(&state.store.read().unwrap(), &hb_resp)
    })
    .await
}

/// The held volumes and EC shards a state notification is diffed from.
async fn notify_pass(
    config: &HeartbeatConfig,
    state: &Arc<VolumeServerState>,
) -> Result<
    (
        Vec<master_pb::VolumeInformationMessage>,
        HashMap<EcShardDeltaKey, master_pb::VolumeEcShardInformationMessage>,
    ),
    tokio::task::JoinError,
> {
    off_runtime(config, state, |config, state| {
        let volumes = collect_volume_snapshot(config, state);
        #[cfg(test)]
        {
            let store_id = state.store.read().unwrap().id.clone();
            read_phase_hook::park(read_phase_hook::Point::BeforeNotifyEcRead, &store_id);
        }
        let shards = collect_ec_shard_delta_messages(&state.store.read().unwrap());
        (volumes, shards)
    })
    .await
}

/// Go's MaybeAdjustVolumeMax: statvfs on every auto-sized disk, a stat per
/// writable volume.
async fn maybe_adjust_volume_max(
    config: &HeartbeatConfig,
    state: &Arc<VolumeServerState>,
) -> Result<bool, tokio::task::JoinError> {
    off_runtime(config, state, |_, state| {
        state.store.read().unwrap().maybe_adjust_volume_max()
    })
    .await
}

static EC_SHARD_CHECK_RUNNING: AtomicBool = AtomicBool::new(false);

/// Runs `check` over the mounted EC shards on its own thread, unless the
/// last one is still running; whether it started.
fn start_ec_shard_check(state: &Arc<VolumeServerState>, check: fn(&[EcShardDiskCheck])) -> bool {
    if EC_SHARD_CHECK_RUNNING.swap(true, Ordering::AcqRel) {
        return false;
    }
    let state = state.clone();
    // A plain thread, not spawn_blocking: runtime shutdown waits for
    // blocking tasks, and a stat on a hung disk may never return.
    let spawned = std::thread::Builder::new()
        .name("ec-shard-check".into())
        .spawn(move || {
            let shards = state.store.read().unwrap().ec_shard_disk_checks();
            check(&shards);
            EC_SHARD_CHECK_RUNNING.store(false, Ordering::Release);
        });
    if spawned.is_err() {
        EC_SHARD_CHECK_RUNNING.store(false, Ordering::Release);
        return false;
    }
    true
}

/// The EC heartbeat and the shard list later deltas are diffed against,
/// under one guard so no mount lands between them unreported.
async fn ec_tick_pass(
    config: &HeartbeatConfig,
    state: &Arc<VolumeServerState>,
) -> Result<
    (
        master_pb::Heartbeat,
        HashMap<EcShardDeltaKey, master_pb::VolumeEcShardInformationMessage>,
    ),
    tokio::task::JoinError,
> {
    start_ec_shard_check(state, |shards| {
        Store::check_mounted_ec_shards(shards);
    });
    off_runtime(config, state, |config, state| {
        let store = state.store.read().unwrap();
        (
            collect_ec_heartbeat(config, &store),
            collect_ec_shard_delta_messages(&store),
        )
    })
    .await
}

/// The guard of the store ends with its own statement, before the wait.
fn reset_reporting_and_wait(store: &std::sync::RwLock<Store>) {
    let volumes = store.read().unwrap().reset_volume_reporting();
    await_first_statuses(volumes);
}

/// Waits for the writes that hold a volume, without the store: a volume that
/// hangs is given up on here, and the report leaves it out at once.
fn await_first_statuses(volumes: Vec<Arc<Volume>>) {
    for vol in &volumes {
        vol.prepare_status();
    }
    for vol in &volumes {
        vol.collect_status();
    }
}

/// Collect volume information into a Heartbeat message.
fn collect_heartbeat_with_snapshot(
    config: &HeartbeatConfig,
    state: &Arc<VolumeServerState>,
) -> (
    master_pb::Heartbeat,
    Vec<master_pb::VolumeInformationMessage>,
) {
    let (_, expired_ec, mut deleted_ec_shards) =
        state.store.read().unwrap().find_expired_ec_volumes();
    if !expired_ec.is_empty() {
        deleted_ec_shards.extend(
            state
                .store
                .write()
                .unwrap()
                .remove_expired_ec_volumes(expired_ec)
                .0,
        );
    }
    #[cfg(test)]
    {
        let store_id = state.store.read().unwrap().id.clone();
        read_phase_hook::park(read_phase_hook::Point::BeforeVolumePass, &store_id);
    }
    let (mut heartbeat, volumes, actions) = {
        let store = state.store.read().unwrap();
        #[cfg(test)]
        read_phase_hook::park(read_phase_hook::Point::VolumePass, &store.id);
        // Taken with the volume list: a shard mounted since the EC phase must
        // not go out as "no EC shards", which clears it on the master.
        let has_no_ec_shards = !has_reportable_ec_shards(&store);
        build_heartbeat_with_ec_status(config, &store, deleted_ec_shards, has_no_ec_shards, true)
    };
    apply_volume_actions(state, actions);
    // On every report, so that a master that just took the lead learns of it.
    heartbeat.state = Some(server_state(state));
    (heartbeat, volumes)
}

/// Lists the volumes the server holds without touching reporting state or
/// expiring anything, for callers that only need to diff against a previous
/// snapshot and send a message of their own.
fn collect_volume_snapshot(
    config: &HeartbeatConfig,
    state: &Arc<VolumeServerState>,
) -> Vec<master_pb::VolumeInformationMessage> {
    let (_, volumes, actions) = build_heartbeat_with_ec_status(
        config,
        &state.store.read().unwrap(),
        Vec::new(),
        true,
        false,
    );
    apply_volume_actions(state, actions);
    volumes
}

/// Store changes a heartbeat pass decides on under the read lock, applied
/// under a short write lock afterwards. Entries are (disk index, volume id).
#[derive(Default)]
struct VolumeActions {
    delete_expired: Vec<(usize, VolumeId)>,
    quarantine: Vec<(usize, VolumeId)>,
}

fn apply_volume_actions(state: &VolumeServerState, actions: VolumeActions) {
    if actions.delete_expired.is_empty() && actions.quarantine.is_empty() {
        return;
    }
    apply_volume_actions_to(&mut state.store.write().unwrap(), actions);
}

/// Each target is re-checked: it may have been written to, replaced or removed
/// since the read pass chose it. A volume is checked for expiry inside the
/// delete, under its own locks: the status the read pass chose it by does not
/// wait for a write in progress, and that write renews the volume's TTL only
/// once it is done.
fn apply_volume_actions_to(store: &mut Store, actions: VolumeActions) {
    let volume_size_limit = store.volume_size_limit.load(Ordering::Relaxed);
    for (disk_id, vid) in actions.delete_expired {
        let Some(loc) = store.locations.get_mut(disk_id) else {
            continue;
        };
        if loc
            .find_volume(vid)
            .is_some_and(|vol| !vol.should_quarantine())
        {
            let _ = loc.delete_expired_volume(vid, volume_size_limit, MAX_TTL_VOLUME_REMOVAL_DELAY);
        }
    }
    for (disk_id, vid) in actions.quarantine {
        if let Some(vol) = store
            .locations
            .get_mut(disk_id)
            .and_then(|loc| loc.find_volume(vid))
            && vol.should_quarantine()
        {
            vol.set_no_write_or_delete(true);
        }
    }
}

#[cfg(test)]
mod read_phase_hook {
    use std::sync::Mutex;
    use std::sync::mpsc::Receiver;
    use tokio::sync::oneshot::Sender;

    #[derive(Clone, Copy, PartialEq)]
    pub(super) enum Point {
        /// Between the EC phase and the volume pass, holding no lock.
        BeforeVolumePass,
        /// Inside the volume pass, holding the store read lock.
        VolumePass,
        /// Between the notify branch's volume snapshot and its EC read.
        BeforeNotifyEcRead,
    }

    type Park = (Point, String, Sender<()>, Receiver<()>);
    static ARMED: Mutex<Vec<Park>> = Mutex::new(Vec::new());

    /// Parks the next pass over the store with this id at `point`, announcing
    /// itself on `entered` and waiting until `release` is dropped.
    pub(super) fn arm(point: Point, store_id: &str, entered: Sender<()>, release: Receiver<()>) {
        ARMED
            .lock()
            .unwrap()
            .push((point, store_id.to_string(), entered, release));
    }

    pub(super) fn park(point: Point, store_id: &str) {
        let armed = {
            let mut armed = ARMED.lock().unwrap();
            armed
                .iter()
                .position(|(p, id, _, _)| *p == point && !id.is_empty() && id == store_id)
                .map(|i| armed.swap_remove(i))
        };
        if let Some((_, _, entered, release)) = armed {
            let _ = entered.send(());
            let _ = release.recv();
        }
    }
}

/// The heartbeat alone, without the volume snapshot the send loop pairs it
/// with. Only the tests want it that way; the loop calls
/// collect_heartbeat_with_snapshot directly.
#[cfg(test)]
fn collect_heartbeat(
    config: &HeartbeatConfig,
    state: &Arc<VolumeServerState>,
) -> master_pb::Heartbeat {
    collect_heartbeat_with_snapshot(config, state).0
}

fn collect_location_metadata(
    store: &Store,
    disk_max_by_id: &[i32],
) -> (Vec<String>, Vec<master_pb::DiskTag>) {
    let location_uuids = store
        .locations
        .iter()
        .map(|loc| loc.directory_uuid.clone())
        .collect();
    let disk_tags = store
        .locations
        .iter()
        .enumerate()
        .map(|(disk_id, loc)| {
            let max_volume_count = disk_max_by_id
                .get(disk_id)
                .copied()
                .unwrap_or_else(|| loc.max_volume_count.load(Ordering::Relaxed));
            let write_stalled = loc.iter_volumes().any(|(_, v)| v.write_stalled());
            if loc.write_stalled.swap(write_stalled, Ordering::Relaxed) != write_stalled {
                warn!(
                    "disk {} stalled (a write running for over {:?}): {}",
                    loc.directory,
                    crate::storage::volume::STALLED_WRITE_TIME,
                    write_stalled
                );
            }
            master_pb::DiskTag {
                disk_id: disk_id as u32,
                tags: loc.tags.clone(),
                r#type: loc.disk_type.to_string(),
                max_volume_count: max_volume_count as i64,
                total_bytes: loc.disk_total_bytes.load(Ordering::Relaxed),
                free_bytes: loc.disk_free_bytes.load(Ordering::Relaxed),
                write_stalled,
            }
        })
        .collect();
    (location_uuids, disk_tags)
}

/// Whether a heartbeat would report any EC shard: Go's non-empty
/// `ecVolumeMessages` from `deleteExpiredEcVolumes`.
fn has_reportable_ec_shards(store: &Store) -> bool {
    store.locations.iter().any(|loc| {
        loc.ec_volumes().any(|(_, ec_vol)| {
            !ec_vol.is_time_to_destroy()
                && !ec_vol.should_quarantine()
                && ec_vol.shards.iter().any(Option::is_some)
        })
    })
}

#[cfg(test)]
fn build_heartbeat(config: &HeartbeatConfig, store: &mut Store) -> master_pb::Heartbeat {
    let has_no_ec_shards = collect_live_ec_shards(store, false).is_empty();
    let (heartbeat, _, actions) =
        build_heartbeat_with_ec_status(config, store, Vec::new(), has_no_ec_shards, true);
    apply_volume_actions_to(store, actions);
    heartbeat
}

/// Returns the heartbeat to send, every volume held, and the store changes
/// the pass decided on. The caller derives mount and unmount deltas by diffing
/// successive snapshots, so it must not be handed the partial list a heartbeat
/// may carry.
fn build_heartbeat_with_ec_status(
    config: &HeartbeatConfig,
    store: &Store,
    deleted_ec_shards: Vec<master_pb::VolumeEcShardInformationMessage>,
    has_no_ec_shards: bool,
    commit_report: bool,
) -> (
    master_pb::Heartbeat,
    Vec<master_pb::VolumeInformationMessage>,
    VolumeActions,
) {
    #[derive(Default)]
    struct ReadOnlyCounts {
        is_read_only: u32,
        no_write_or_delete: u32,
        no_write_can_delete: u32,
        is_disk_space_low: u32,
    }

    let mut volumes = Vec::new();
    // Covers every volume held, whether or not this heartbeat names it, so the
    // master can tell whether applying what it was sent leaves it current.
    // Volumes skipped below -- quarantined, phantom, expired -- are in neither.
    let mut volume_digest: u64 = 0;
    let mut quarantined_volumes: u32 = 0;
    let (send_full_list, report_generation, report_pass) = store.volume_report.begin();
    let mut changed_volumes = Vec::new();
    let mut max_file_key = NeedleId(0);
    let mut max_volume_counts: HashMap<String, u32> = HashMap::new();
    let mut disk_total_bytes: HashMap<String, u64> = HashMap::new();
    let mut disk_free_bytes: HashMap<String, u64> = HashMap::new();

    // Collect per-collection disk size and read-only counts for metrics
    let mut disk_sizes: HashMap<String, (u64, u64)> = HashMap::new(); // (normal, deleted)
    let mut ro_counts: HashMap<String, ReadOnlyCounts> = HashMap::new();

    let volume_size_limit = store.volume_size_limit.load(Ordering::Relaxed);

    // Per-disk effective max for DiskTag, captured alongside the per-type sum.
    let mut disk_max_by_id = vec![0i32; store.locations.len()];
    let mut actions = VolumeActions::default();

    for (disk_id, loc) in store.locations.iter().enumerate() {
        let disk_type_str = loc.disk_type.to_string();
        let mut effective_max_count = loc.max_volume_count.load(Ordering::Relaxed);
        if loc.is_disk_space_low.load(Ordering::Relaxed) || loc.read_only_mount {
            let used_slots = loc.volumes_len() as i32
                + loc
                    .ec_shard_count()
                    .div_ceil(crate::storage::erasure_coding::ec_shard::DATA_SHARDS_COUNT)
                    as i32;
            effective_max_count = used_slots;
        }
        if effective_max_count < 0 {
            effective_max_count = 0;
        }
        *max_volume_counts.entry(disk_type_str.clone()).or_insert(0) += effective_max_count as u32;
        disk_max_by_id[disk_id] = effective_max_count;
        // Sum capacity per disk type; assumes one location per filesystem. Locations
        // sharing a mount over-report absolute bytes but not the used ratio the gate
        // uses. Mirrors weed/storage/store.go.
        *disk_total_bytes.entry(disk_type_str.clone()).or_insert(0) +=
            loc.disk_total_bytes.load(Ordering::Relaxed);
        *disk_free_bytes.entry(disk_type_str).or_insert(0) +=
            loc.disk_free_bytes.load(Ordering::Relaxed);

        for (_, vol) in loc.iter_volumes() {
            let Some(status) = vol.collect_status() else {
                warn!(
                    "Volume {}: held by a write for over {:?} - not reporting to master",
                    vol.id.0, FIRST_STATUS_WAIT
                );
                // The master goes on from the largest needle id with new ones.
                if vol.max_file_key_read() > max_file_key {
                    max_file_key = vol.max_file_key_read();
                }
                continue;
            };
            if status.max_file_key > max_file_key {
                max_file_key = status.max_file_key;
            }

            let volume_size = status.dat_file_size;
            let mut should_delete_volume = false;

            if vol.should_quarantine() {
                let (_, io_count, io_quarantined) = vol.get_io_error_state();
                if !io_quarantined {
                    vol.mark_io_quarantined();
                    warn!(
                        "Volume {} quarantined after {} consecutive IO errors",
                        vol.id.0, io_count
                    );
                }
                quarantined_volumes += 1;
                actions.quarantine.push((disk_id, vol.id));
                continue;
            } else if vol.being_written() || !vol.is_expired(volume_size, volume_size_limit) {
                // A volume a write holds is reported and left alone: its
                // status is the one read before that write, which renews a
                // TTL volume's modified time only once it is done, so the
                // next pulse decides with the renewed time.
                //
                // Detect phantom volumes: the .dat was unlinked from disk but is still
                // held open as a deleted FD, so the volume keeps serving and heartbeating
                // while no disk-path operation can ever succeed. Skip remote-tiered volumes,
                // whose .dat legitimately lives in cloud storage. Only a present .dat is
                // cached for 30s; a missing one is re-checked every heartbeat so the volume
                // stays suppressed until the file returns. See issues/10004
                if status.file_count > 0 && !vol.has_remote_file() {
                    const DISK_CHECK_INTERVAL_NS: i64 = 30 * 1_000_000_000;
                    let now_ns = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap_or(Duration::ZERO)
                        .as_nanos() as i64;
                    if now_ns - vol.last_disk_check_ns.load(Ordering::Relaxed)
                        > DISK_CHECK_INTERVAL_NS
                    {
                        let (missing, settled) = vol.data_file_missing();
                        if missing {
                            warn!(
                                "Volume {}: data file {} missing (held open as deleted FD) - not reporting to master",
                                vol.id.0,
                                vol.file_name(".dat")
                            );
                            continue;
                        }
                        if settled {
                            vol.last_disk_check_ns.store(now_ns, Ordering::Relaxed);
                        }
                    }
                }

                let (remote_storage_name, remote_storage_key) = vol.remote_storage_name_key();
                let (read_only, read_only_can_delete) = vol.reported_read_only();
                let volume_message = master_pb::VolumeInformationMessage {
                    id: vol.id.0,
                    size: volume_size,
                    collection: vol.collection.clone(),
                    file_count: status.file_count as u64,
                    delete_count: status.deleted_count as u64,
                    deleted_byte_count: status.deleted_size,
                    read_only,
                    read_only_can_delete,
                    replica_placement: vol.super_block().replica_placement.to_byte() as u32,
                    version: vol.super_block().version.0 as u32,
                    ttl: vol.super_block().ttl.to_u32(),
                    compact_revision: status.compaction_revision as u32,
                    // The .dat mtime, as Go reports: the shell's quiet-period
                    // gates read this as "last touched", which a delete has to
                    // count towards even though the TTL clock ignores it.
                    modified_at_second: status.dat_file_mod_time as i64,
                    disk_type: loc.disk_type.to_string(),
                    disk_id: disk_id as u32,
                    remote_storage_name,
                    remote_storage_key,
                };
                let hash = report_hash(&volume_message);
                volume_digest ^= hash;
                let key: VolumeReportKey = (volume_message.disk_id, volume_message.id);
                // A snapshot must leave the reporting state as it found it, so
                // it asks rather than marks.
                let is_news = if commit_report {
                    store.volume_report.record(key, hash, report_pass)
                } else {
                    store.volume_report.changed(key, hash)
                };
                if send_full_list || is_news {
                    changed_volumes.push(volume_message.clone());
                }
                volumes.push(volume_message);
            } else if vol.is_expired_long_enough(MAX_TTL_VOLUME_REMOVAL_DELAY) {
                actions.delete_expired.push((disk_id, vol.id));
                should_delete_volume = true;
            }

            // Track disk size by collection. A volume on its way out is left
            // out: an entry here is also what says the collection is still on
            // this server.
            if !should_delete_volume {
                let entry = disk_sizes.entry(vol.collection.clone()).or_insert((0, 0));
                entry.0 += volume_size;
                entry.1 += status.deleted_size;
            }

            // An entry here is what says the collection is still on this
            // server, so a volume on its way out must not make one.
            if !should_delete_volume {
                let read_only = ro_counts.entry(vol.collection.clone()).or_default();
                if vol.is_read_only() {
                    read_only.is_read_only += 1;
                    if vol.is_no_write_or_delete() {
                        read_only.no_write_or_delete += 1;
                    }
                    if vol.is_no_write_can_delete() {
                        read_only.no_write_can_delete += 1;
                    }
                    if loc.is_disk_space_low.load(Ordering::Relaxed) {
                        read_only.is_disk_space_low += 1;
                    }
                }
            }
        }
    }

    // Update disk size and read-only gauges
    for (col, (normal, deleted)) in &disk_sizes {
        crate::metrics::DISK_SIZE_GAUGE
            .with_label_values(&[col, crate::metrics::DISK_SIZE_LABEL_NORMAL])
            .set(*normal as f64);
        crate::metrics::DISK_SIZE_GAUGE
            .with_label_values(&[col, crate::metrics::DISK_SIZE_LABEL_DELETED_BYTES])
            .set(*deleted as f64);
    }
    for (col, counts) in &ro_counts {
        crate::metrics::READ_ONLY_VOLUME_GAUGE
            .with_label_values(&[col, crate::metrics::READ_ONLY_LABEL_IS_READ_ONLY])
            .set(counts.is_read_only as f64);
        crate::metrics::READ_ONLY_VOLUME_GAUGE
            .with_label_values(&[col, crate::metrics::READ_ONLY_LABEL_NO_WRITE_OR_DELETE])
            .set(counts.no_write_or_delete as f64);
        crate::metrics::READ_ONLY_VOLUME_GAUGE
            .with_label_values(&[col, crate::metrics::READ_ONLY_LABEL_NO_WRITE_CAN_DELETE])
            .set(counts.no_write_can_delete as f64);
        crate::metrics::READ_ONLY_VOLUME_GAUGE
            .with_label_values(&[col, crate::metrics::READ_ONLY_LABEL_IS_DISK_SPACE_LOW])
            .set(counts.is_disk_space_low as f64);
    }
    // ro_counts has an entry for every collection that kept a volume through
    // this pass, including the ones counting zero read-only volumes.
    {
        let mut reported = store.reported_collections.lock().unwrap();
        for col in reported.iter() {
            if !ro_counts.contains_key(col) {
                crate::metrics::delete_volume_server_collection_metrics(col);
            }
        }
        *reported = ro_counts.keys().cloned().collect();
    }
    // Update max volumes gauge
    let total_max: i64 = max_volume_counts.values().map(|v| *v as i64).sum();
    crate::metrics::MAX_VOLUMES.set(total_max);

    // Only when this heartbeat is going to be sent: marking volumes reported
    // and then discarding the message would leave the master never told.
    if commit_report {
        store.volume_report.commit(report_pass, report_generation);
    }

    // has_no_volumes says the server holds nothing, so it may only be derived
    // from a full list. Deriving it from a changed-only heartbeat would make a
    // quiet one read as an empty server and drop every volume on it.
    let (heartbeat_volumes, changed_volumes, has_no_volumes) = if send_full_list {
        (changed_volumes, Vec::new(), volumes.is_empty())
    } else {
        (Vec::new(), changed_volumes, false)
    };
    let (location_uuids, disk_tags) = collect_location_metadata(store, &disk_max_by_id);

    let mut quarantined_ec_shards: u32 = 0;
    for loc in &store.locations {
        for (_, ec_vol) in loc.ec_volumes() {
            let (_, _, quarantined) = ec_vol.get_io_error_state();
            if quarantined {
                quarantined_ec_shards += ec_vol.shard_count() as u32;
            }
        }
    }

    crate::metrics::IO_QUARANTINE_GAUGE
        .with_label_values(&["volume"])
        .set(quarantined_volumes as i64);
    crate::metrics::IO_QUARANTINE_GAUGE
        .with_label_values(&["ec_shard"])
        .set(quarantined_ec_shards as i64);

    let heartbeat = master_pb::Heartbeat {
        id: store.id.clone(),
        ip: config.ip.clone(),
        port: config.port as u32,
        public_url: config.public_url.clone(),
        max_file_key: max_file_key.0,
        data_center: config.data_center.clone(),
        rack: config.rack.clone(),
        admin_port: config.port as u32,
        volumes: heartbeat_volumes,
        changed_volumes,
        volume_digest: Some(volume_digest),
        deleted_ec_shards,
        has_no_volumes,
        has_no_ec_shards,
        max_volume_counts,
        disk_total_bytes,
        disk_free_bytes,
        grpc_port: config.grpc_port as u32,
        location_uuids,
        disk_tags,
        max_volume_id_seen: store.max_volume_id_seen(),
        last_seen_topology_id: store.last_seen_topology_id(),
        ..Default::default()
    };
    (heartbeat, volumes, actions)
}

fn collect_live_ec_shards(
    store: &Store,
    update_metrics: bool,
) -> Vec<master_pb::VolumeEcShardInformationMessage> {
    let mut ec_shards = Vec::new();
    let mut ec_sizes: HashMap<String, u64> = HashMap::new();

    for (disk_id, loc) in store.locations.iter().enumerate() {
        for (_, ec_vol) in loc.ec_volumes() {
            let (_, _, quarantined) = ec_vol.get_io_error_state();
            if quarantined {
                continue;
            }
            for message in ec_vol.to_volume_ec_shard_information_messages(disk_id as u32) {
                if update_metrics {
                    let total_size: u64 = message
                        .shard_sizes
                        .iter()
                        .map(|size| (*size).max(0) as u64)
                        .sum();
                    *ec_sizes.entry(message.collection.clone()).or_insert(0) += total_size;
                }
                ec_shards.push(message);
            }
        }
    }

    if update_metrics {
        for (col, size) in &ec_sizes {
            crate::metrics::DISK_SIZE_GAUGE
                .with_label_values(&[col, crate::metrics::DISK_SIZE_LABEL_EC])
                .set(*size as f64);
        }
        let mut reported = store.reported_ec_collections.lock().unwrap();
        for col in reported.iter() {
            if !ec_sizes.contains_key(col) {
                let _ = crate::metrics::DISK_SIZE_GAUGE
                    .remove_label_values(&[col, crate::metrics::DISK_SIZE_LABEL_EC]);
            }
        }
        *reported = ec_sizes.keys().cloned().collect();
    }

    ec_shards
}

/// Collect EC shard information into a Heartbeat message.
fn collect_ec_heartbeat(config: &HeartbeatConfig, store: &Store) -> master_pb::Heartbeat {
    let ec_shards = collect_live_ec_shards(store, true);

    let has_no = ec_shards.is_empty();
    master_pb::Heartbeat {
        ip: config.ip.clone(),
        port: config.port as u32,
        grpc_port: config.grpc_port as u32,
        data_center: config.data_center.clone(),
        rack: config.rack.clone(),
        ec_shards,
        has_no_ec_shards: has_no,
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::MinFreeSpace;
    use crate::config::ReadMode;
    use crate::metrics::{
        DISK_SIZE_GAUGE, DISK_SIZE_LABEL_DELETED_BYTES, DISK_SIZE_LABEL_EC, DISK_SIZE_LABEL_NORMAL,
        READ_ONLY_LABEL_IS_DISK_SPACE_LOW, READ_ONLY_LABEL_IS_READ_ONLY,
        READ_ONLY_LABEL_NO_WRITE_CAN_DELETE, READ_ONLY_LABEL_NO_WRITE_OR_DELETE,
        READ_ONLY_VOLUME_GAUGE,
    };
    use crate::security::{Guard, SigningKey};
    use crate::storage::needle_map::NeedleMapKind;
    use crate::storage::types::{DiskType, VolumeId};
    use crate::storage::volume::VolumeSpec;
    use std::sync::RwLock;
    use std::sync::atomic::Ordering;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn test_config() -> HeartbeatConfig {
        HeartbeatConfig {
            ip: "127.0.0.1".to_string(),
            port: 8080,
            grpc_port: 18080,
            public_url: "127.0.0.1:8080".to_string(),
            data_center: "dc1".to_string(),
            rack: "rack1".to_string(),
            master_addresses: Vec::new(),
            pulse_seconds: 5,
        }
    }

    fn test_state_with_store(store: Store) -> Arc<VolumeServerState> {
        Arc::new(VolumeServerState {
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
            is_heartbeating: std::sync::atomic::AtomicBool::new(false),
            has_master: true,
            pre_stop_seconds: 0,
            volume_state_notify: tokio::sync::Notify::new(),
            write_queue: std::sync::OnceLock::new(),
            read_mode: ReadMode::Local,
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
            metrics_runtime: std::sync::RwLock::new(Default::default()),
            metrics_notify: tokio::sync::Notify::new(),
            fix_jpg_orientation: false,
            has_slow_read: true,
            read_buffer_size_bytes: 4 * 1024 * 1024,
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
        })
    }

    #[test]
    fn test_to_grpc_address_default_offset() {
        assert_eq!(to_grpc_address("10.0.0.1:9333"), "10.0.0.1:19333");
        assert_eq!(to_grpc_address("localhost:9333"), "localhost:19333");
    }

    #[test]
    fn test_to_grpc_address_explicit_grpc_port() {
        // host:port.grpcPort form — gRPC port is what's after the dot.
        assert_eq!(to_grpc_address("10.85.183.6:5300.6300"), "10.85.183.6:6300");
        assert_eq!(
            to_grpc_address("master.local:9333.19333"),
            "master.local:19333"
        );
    }

    #[test]
    fn test_to_grpc_address_returns_input_when_unparseable() {
        assert_eq!(to_grpc_address(""), "");
        assert_eq!(to_grpc_address("no-port"), "no-port");
        assert_eq!(to_grpc_address("host:not-a-port"), "host:not-a-port");
    }

    // Mirrors Go's TestMastersAskingLast: the just-lost master is asked last
    // so an unreachable one cannot spend the whole refresh budget.
    #[test]
    fn test_masters_asking_last() {
        let seeds = vec![
            "a:9333".to_string(),
            "b:9333".to_string(),
            "c:9333".to_string(),
        ];
        assert_eq!(
            masters_asking_last(&seeds, "a:9333.19333"),
            vec![
                "b:9333".to_string(),
                "c:9333".to_string(),
                "a:9333".to_string()
            ]
        );
        assert_eq!(masters_asking_last(&seeds[..2], ""), seeds[..2]);
    }

    #[test]
    fn test_build_heartbeat_includes_store_identity_and_disk_metadata() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_str().unwrap();

        let mut store = Store::new(NeedleMapKind::InMemory);
        store.id = "volume-node-a".to_string();
        store
            .add_location(
                dir,
                dir,
                3,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                vec!["fast".to_string(), "ssd".to_string()],
            )
            .unwrap();
        store
            .add_volume(
                VolumeId(7),
                DiskType::HardDrive,
                &VolumeSpec {
                    collection: "pics",
                    ..Default::default()
                },
            )
            .unwrap();

        let heartbeat = build_heartbeat(&test_config(), &mut store);

        assert_eq!(heartbeat.id, "volume-node-a");
        assert_eq!(heartbeat.volumes.len(), 1);
        assert!(!heartbeat.has_no_volumes);
        assert_eq!(
            heartbeat.location_uuids,
            vec![store.locations[0].directory_uuid.clone()]
        );
        assert_eq!(heartbeat.disk_tags.len(), 1);
        assert_eq!(heartbeat.disk_tags[0].disk_id, 0);
        assert_eq!(
            heartbeat.disk_tags[0].tags,
            vec!["fast".to_string(), "ssd".to_string()]
        );
        assert_eq!(
            heartbeat.disk_tags[0].r#type,
            DiskType::HardDrive.to_string()
        );
        assert_eq!(heartbeat.disk_tags[0].max_volume_count, 3);
    }

    /// A heartbeat names a disk on which a write does not finish, and until it
    /// does a new volume goes to another disk. Mirrors Go's
    /// TestHeartbeatNamesAStalledDisk.
    #[test]
    fn test_heartbeat_names_a_stalled_disk() {
        use crate::storage::needle::needle::{Needle, get_actual_size};
        use crate::storage::types::{COOKIE_SIZE, NEEDLE_ID_SIZE, Size};
        use crate::storage::volume::Volume;

        let needle = || Needle {
            id: NeedleId(1),
            data: b"data".to_vec(),
            data_size: 4,
            ..Needle::default()
        };
        type Mutation = fn(&Volume, Needle);
        let mutations: [(&str, Mutation); 5] = [
            ("write", |v, mut n| {
                v.write_needle(&mut n, true, false).unwrap();
            }),
            ("durable write", |v, mut n| {
                v.write_needle(&mut n, true, true).unwrap();
            }),
            ("unsynced write", |v, mut n| {
                v.write_needle_unsynced_or_refused(&mut n).unwrap().unwrap();
            }),
            ("delete", |v, mut n| {
                v.delete_needle(&mut n, false).unwrap();
            }),
            ("blob", |v, n| {
                let mut blob = vec![0; get_actual_size(Size(0), v.version()) as usize];
                n.id.to_bytes(&mut blob[COOKIE_SIZE..COOKIE_SIZE + NEEDLE_ID_SIZE]);
                v.write_needle_blob_and_index(n.id, &blob, Size(0)).unwrap();
            }),
        ];
        for (name, mutate) in mutations {
            let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
            let mut store = Store::new(NeedleMapKind::InMemory);
            for dir in &dirs {
                let dir = dir.path().to_str().unwrap();
                store
                    .add_location(
                        dir,
                        dir,
                        100,
                        DiskType::HardDrive,
                        MinFreeSpace::Percent(1.0),
                        vec![],
                    )
                    .unwrap();
            }
            // the disk the volume went to
            let add = |store: &mut Store, vid: u32| {
                store
                    .add_volume(VolumeId(vid), DiskType::HardDrive, &VolumeSpec::default())
                    .unwrap();
                store
                    .locations
                    .iter()
                    .position(|loc| loc.find_volume(VolumeId(vid)).is_some())
                    .unwrap() as u32
            };
            let stalled = |store: &mut Store| -> Vec<u32> {
                build_heartbeat(&test_config(), store)
                    .disk_tags
                    .iter()
                    .filter(|disk| disk.write_stalled)
                    .map(|disk| disk.disk_id)
                    .collect()
            };
            let first = add(&mut store, 1);
            assert!(stalled(&mut store).is_empty(), "{name}: before it");

            let volume = store.locations[first as usize]
                .iter_volumes()
                .next()
                .unwrap()
                .1
                .clone();
            let access = volume.instance();
            let lease = access.read_lock(); // the write waits for this
            let writer = std::thread::spawn({
                let volume = volume.clone();
                let needle = needle();
                move || mutate(&volume, needle)
            });
            volume.age_write_for_test();
            assert_eq!(stalled(&mut store), [first], "{name}: while it runs");
            // also when a volume is being created on the other disk
            let in_creation = store
                .place_volume(VolumeId(6), DiskType::HardDrive, &VolumeSpec::default())
                .unwrap();
            assert!(!in_creation.is_on(&store.locations[first as usize]));
            for vid in 2..=4 {
                assert_ne!(add(&mut store, vid), first, "{name}: volume {vid}");
            }
            drop(in_creation);

            drop(lease);
            writer.join().unwrap();
            assert!(stalled(&mut store).is_empty(), "{name}: once it is done");
            assert_eq!(add(&mut store, 5), first, "{name}: the emptier disk");
        }
    }

    #[test]
    fn test_build_heartbeat_disk_tag_reflects_disk_space_low_override() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_str().unwrap();

        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                dir,
                3,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                vec![],
            )
            .unwrap();
        store
            .add_volume(
                VolumeId(7),
                DiskType::HardDrive,
                &VolumeSpec {
                    collection: "pics",
                    ..Default::default()
                },
            )
            .unwrap();

        // Low disk space caps the per-disk max at used slots (1 volume, 0 EC).
        store.locations[0]
            .is_disk_space_low
            .store(true, std::sync::atomic::Ordering::Relaxed);

        let heartbeat = build_heartbeat(&test_config(), &mut store);
        assert_eq!(heartbeat.disk_tags[0].max_volume_count, 1);
        assert_eq!(
            heartbeat.max_volume_counts[&DiskType::HardDrive.to_string()],
            1
        );
    }

    #[test]
    fn test_build_heartbeat_low_disk_volume_reports_can_delete() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_str().unwrap();

        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                dir,
                3,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                vec![],
            )
            .unwrap();
        store
            .add_volume(VolumeId(7), DiskType::HardDrive, &VolumeSpec::default())
            .unwrap();
        store.locations[0]
            .is_disk_space_low
            .store(true, std::sync::atomic::Ordering::Relaxed);

        let heartbeat = build_heartbeat(&test_config(), &mut store);
        assert!(heartbeat.volumes[0].read_only);
        assert!(heartbeat.volumes[0].read_only_can_delete);

        store
            .find_volume(VolumeId(7))
            .unwrap()
            .1
            .set_no_write_or_delete(true);
        let heartbeat = build_heartbeat(&test_config(), &mut store);
        assert!(heartbeat.volumes[0].read_only);
        assert!(!heartbeat.volumes[0].read_only_can_delete);
    }

    #[test]
    fn test_build_heartbeat_marks_empty_store_as_has_no_volumes() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_str().unwrap();

        let mut store = Store::new(NeedleMapKind::InMemory);
        store.id = "volume-node-b".to_string();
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

        let heartbeat = build_heartbeat(&test_config(), &mut store);

        assert!(heartbeat.volumes.is_empty());
        assert!(heartbeat.has_no_volumes);
    }

    // The digest must cover exactly the volumes the heartbeat carries. A volume
    // reported but left out of the digest, or the reverse, makes the master's
    // comparison disagree forever. An empty store still reports a digest, so
    // the master can tell it from a server that computes none.
    fn reporting_store(dir: &str, count: u32) -> Store {
        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                dir,
                16,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();
        for id in 1..=count {
            store
                .add_volume(
                    VolumeId(id),
                    DiskType::HardDrive,
                    &VolumeSpec {
                        collection: "pics",
                        ..Default::default()
                    },
                )
                .unwrap();
        }
        store.volume_report.reset();
        store
    }

    /// The first report to a master waits for the volumes being written, but
    /// not for one on a disk that hangs: the server's other volumes are
    /// reported without it.
    #[test]
    fn test_first_report_leaves_out_a_volume_whose_write_hangs() {
        use crate::storage::needle::needle::Needle;
        use crate::storage::types::Cookie;
        use std::time::Instant;

        let temp_dir = tempfile::tempdir().unwrap();
        let store = Arc::new(reporting_store(temp_dir.path().to_str().unwrap(), 3));
        let mut n = Needle {
            id: NeedleId(77),
            cookie: Cookie(1),
            data_size: 4,
            data: b"live".to_vec(),
            ..Needle::default()
        };
        store
            .write_volume_needle(VolumeId(2), &mut n, false)
            .unwrap();
        let report = |volumes: Vec<Arc<Volume>>| {
            let (reported, heartbeat) = std::sync::mpsc::channel();
            let store = store.clone();
            std::thread::spawn(move || {
                await_first_statuses(volumes);
                let (hb, ..) =
                    build_heartbeat_with_ec_status(&test_config(), &store, Vec::new(), true, true);
                let _ = reported.send(hb);
            });
            let hb = heartbeat
                .recv_timeout(Duration::from_secs(8))
                .expect("the report waits for the write that hangs");
            let mut ids: Vec<u32> = hb.volumes.iter().map(|v| v.id).collect();
            ids.sort();
            (ids, hb.max_file_key)
        };
        assert_eq!(report(store.reset_volume_reporting()).0, [1, 2, 3]);

        let hanging = store.find_volume(VolumeId(2)).unwrap().1.clone();
        let io = hanging.io_write_for_test();
        let volumes = store.reset_volume_reporting();
        hanging.end_first_status_wait_for_test();
        assert_eq!(report(volumes), (vec![1, 3], 77));
        drop(io);

        let deadline = Instant::now() + Duration::from_secs(10);
        while report(Vec::new()).0 != [1, 2, 3] {
            assert!(
                Instant::now() < deadline,
                "the volume was not reported once the write was done"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    #[test]
    fn test_first_report_waits_for_a_write_without_the_store() {
        let temp_dir = tempfile::tempdir().unwrap();
        let store = Arc::new(std::sync::RwLock::new(reporting_store(
            temp_dir.path().to_str().unwrap(),
            1,
        )));
        let volume = store
            .read()
            .unwrap()
            .find_volume(VolumeId(1))
            .unwrap()
            .1
            .clone();
        let io = volume.io_write_for_test();
        let waiting = {
            let store = store.clone();
            std::thread::spawn(move || reset_reporting_and_wait(&store))
        };
        std::thread::sleep(Duration::from_millis(300));
        let waits = !waiting.is_finished();
        let store_is_free = store.try_write().is_ok();
        drop(io);
        waiting.join().unwrap();
        assert!(waits, "the report did not wait for the write");
        assert!(store_is_free, "the wait holds the store");
    }

    // Until the master says it compares digests it may be one that reads a
    // partial list as the whole truth, so it keeps getting the whole list.
    #[test]
    fn test_heartbeat_sends_full_list_until_the_master_accepts() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut store = reporting_store(temp_dir.path().to_str().unwrap(), 2);

        for _ in 0..3 {
            let heartbeat = build_heartbeat(&test_config(), &mut store);
            assert_eq!(heartbeat.volumes.len(), 2);
            assert!(heartbeat.changed_volumes.is_empty());
        }
    }

    // The one that would be catastrophic: a heartbeat with nothing to report
    // must not look like a server that has lost every volume.
    #[test]
    fn test_quiet_heartbeat_does_not_look_like_an_empty_server() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut store = reporting_store(temp_dir.path().to_str().unwrap(), 2);
        store.volume_report.accept_deltas();
        let full = build_heartbeat(&test_config(), &mut store);

        let quiet = build_heartbeat(&test_config(), &mut store);
        assert!(quiet.volumes.is_empty());
        assert!(quiet.changed_volumes.is_empty());
        assert!(!quiet.has_no_volumes);
        // The digest still covers everything held, not just what was sent.
        assert_eq!(quiet.volume_digest, full.volume_digest);
    }

    #[test]
    fn test_heartbeat_reports_only_what_changed() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut store = reporting_store(temp_dir.path().to_str().unwrap(), 2);
        store.volume_report.accept_deltas();
        build_heartbeat(&test_config(), &mut store);

        store
            .add_volume(
                VolumeId(3),
                DiskType::HardDrive,
                &VolumeSpec {
                    collection: "pics",
                    ..Default::default()
                },
            )
            .unwrap();

        let heartbeat = build_heartbeat(&test_config(), &mut store);
        assert!(heartbeat.volumes.is_empty());
        assert_eq!(heartbeat.changed_volumes.len(), 1);
        assert_eq!(heartbeat.changed_volumes[0].id, 3);
    }

    #[test]
    fn test_heartbeat_returns_to_the_full_list_on_request() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut store = reporting_store(temp_dir.path().to_str().unwrap(), 2);
        store.volume_report.accept_deltas();
        build_heartbeat(&test_config(), &mut store);

        store.volume_report.request_full_list();
        let resent = build_heartbeat(&test_config(), &mut store);
        assert_eq!(resent.volumes.len(), 2);
        assert!(resent.changed_volumes.is_empty());

        let next = build_heartbeat(&test_config(), &mut store);
        assert!(next.volumes.is_empty());
    }

    // A request that lands while a heartbeat is being built asked about a later
    // state than that heartbeat carries, so it must survive being committed over.
    #[test]
    fn test_full_list_request_during_collection_survives() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut store = reporting_store(temp_dir.path().to_str().unwrap(), 2);
        store.volume_report.accept_deltas();
        build_heartbeat(&test_config(), &mut store);

        let (full, generation, pass) = store.volume_report.begin();
        assert!(!full);
        store.volume_report.request_full_list();
        store.volume_report.commit(pass, generation);

        let heartbeat = build_heartbeat(&test_config(), &mut store);
        assert_eq!(heartbeat.volumes.len(), 2);
    }

    // Taking a snapshot must not mark volumes as told to a master that is
    // getting a different message.
    #[test]
    fn test_snapshot_does_not_mark_volumes_reported() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut store = reporting_store(temp_dir.path().to_str().unwrap(), 2);
        store.volume_report.accept_deltas();
        build_heartbeat(&test_config(), &mut store);

        store
            .add_volume(
                VolumeId(3),
                DiskType::HardDrive,
                &VolumeSpec {
                    collection: "pics",
                    ..Default::default()
                },
            )
            .unwrap();

        // What the notify path does: collect a snapshot, send a message of its own.
        let snapshot =
            build_heartbeat_with_ec_status(&test_config(), &store, Vec::new(), true, false).1;
        assert_eq!(snapshot.len(), 3);

        let heartbeat = build_heartbeat(&test_config(), &mut store);
        assert_eq!(heartbeat.changed_volumes.len(), 1);
        assert_eq!(heartbeat.changed_volumes[0].id, 3);
    }

    #[test]
    fn test_build_heartbeat_digests_exactly_what_it_reports() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_str().unwrap();

        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                dir,
                8,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();

        let empty = build_heartbeat(&test_config(), &mut store);
        assert_eq!(empty.volume_digest, Some(0));

        for vid in [VolumeId(1), VolumeId(2)] {
            store
                .add_volume(
                    vid,
                    DiskType::HardDrive,
                    &VolumeSpec {
                        collection: "pics",
                        ..Default::default()
                    },
                )
                .unwrap();
        }

        let heartbeat = build_heartbeat(&test_config(), &mut store);
        assert_eq!(heartbeat.volumes.len(), 2);

        let expected = heartbeat.volumes.iter().fold(0u64, |acc, m| {
            acc ^ crate::storage::volume_report_hash::report_hash(m)
        });
        assert_eq!(heartbeat.volume_digest, Some(expected));
        assert_ne!(heartbeat.volume_digest, Some(0));
    }

    #[test]
    fn test_build_heartbeat_tracks_go_read_only_labels_and_disk_id() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_str().unwrap();

        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                dir,
                8,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();
        store
            .add_volume(
                VolumeId(17),
                DiskType::HardDrive,
                &VolumeSpec {
                    collection: "heartbeat_metrics_case",
                    ..Default::default()
                },
            )
            .unwrap();
        store.locations[0]
            .is_disk_space_low
            .store(true, Ordering::Relaxed);

        {
            let (_, volume) = store.find_volume(VolumeId(17)).unwrap();
            volume.set_read_only().unwrap();
            volume
                .update_remote_files(|files| files.push(Default::default()))
                .unwrap();
        }

        let heartbeat = build_heartbeat(&test_config(), &mut store);
        let collection = "heartbeat_metrics_case";
        let disk_type = store.locations[0].disk_type.to_string();

        assert_eq!(heartbeat.volumes.len(), 1);
        assert_eq!(heartbeat.volumes[0].disk_id, 0);
        assert_eq!(heartbeat.max_volume_counts[&disk_type], 1);
        assert_eq!(
            READ_ONLY_VOLUME_GAUGE
                .with_label_values(&[collection, READ_ONLY_LABEL_IS_READ_ONLY])
                .get(),
            1.0
        );
        assert_eq!(
            READ_ONLY_VOLUME_GAUGE
                .with_label_values(&[collection, READ_ONLY_LABEL_NO_WRITE_OR_DELETE])
                .get(),
            0.0
        );
        assert_eq!(
            READ_ONLY_VOLUME_GAUGE
                .with_label_values(&[collection, READ_ONLY_LABEL_NO_WRITE_CAN_DELETE])
                .get(),
            1.0
        );
        assert_eq!(
            READ_ONLY_VOLUME_GAUGE
                .with_label_values(&[collection, READ_ONLY_LABEL_IS_DISK_SPACE_LOW])
                .get(),
            1.0
        );
        assert_eq!(
            DISK_SIZE_GAUGE
                .with_label_values(&[collection, DISK_SIZE_LABEL_NORMAL])
                .get(),
            crate::storage::super_block::SUPER_BLOCK_SIZE as f64
        );
        assert_eq!(
            DISK_SIZE_GAUGE
                .with_label_values(&[collection, DISK_SIZE_LABEL_DELETED_BYTES])
                .get(),
            0.0
        );
    }

    fn collection_series(gauge: &prometheus::GaugeVec, collection: &str) -> usize {
        use prometheus::core::Collector;
        gauge
            .collect()
            .iter()
            .flat_map(|family| family.get_metric().to_vec())
            .filter(|metric| {
                metric.get_label().iter().any(|label| {
                    label.get_name() == "collection" && label.get_value() == collection
                })
            })
            .count()
    }

    // The per-collection gauges are only ever set for collections the heartbeat
    // still finds on this server. A volume.balance that moves a collection's
    // last volume off a server used to leave its read-only count - marked
    // read-only for the move, moments before it went - standing on that server
    // until a restart, with nothing in volume.list to match it.
    #[test]
    fn test_build_heartbeat_clears_metrics_of_departed_collection() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_str().unwrap();
        let collection = "heartbeat_departed_case";

        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                dir,
                8,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();
        store
            .add_volume(
                VolumeId(21),
                DiskType::HardDrive,
                &VolumeSpec {
                    collection,
                    ..Default::default()
                },
            )
            .unwrap();
        {
            let (_, volume) = store.find_volume(VolumeId(21)).unwrap();
            volume.set_read_only().unwrap();
        }

        build_heartbeat(&test_config(), &mut store);
        assert_eq!(
            READ_ONLY_VOLUME_GAUGE
                .with_label_values(&[collection, READ_ONLY_LABEL_IS_READ_ONLY])
                .get(),
            1.0
        );

        assert!(store.unmount_volume(VolumeId(21)).unwrap());
        build_heartbeat(&test_config(), &mut store);

        assert_eq!(
            collection_series(&READ_ONLY_VOLUME_GAUGE, collection),
            0,
            "read-only series left after the collection left the server"
        );
        assert_eq!(
            collection_series(&DISK_SIZE_GAUGE, collection),
            0,
            "disk size series left after the collection left the server"
        );
    }

    #[test]
    fn test_build_heartbeat_reports_disk_bytes() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_str().unwrap();

        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                dir,
                8,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();
        // Populate the cached physical-capacity fields from a real statvfs probe.
        store.locations[0].check_disk_space();

        let heartbeat = build_heartbeat(&test_config(), &mut store);
        let disk_type = store.locations[0].disk_type.to_string();

        assert!(
            heartbeat
                .disk_total_bytes
                .get(&disk_type)
                .copied()
                .unwrap_or(0)
                > 0,
            "expected nonzero disk_total_bytes for the temp filesystem"
        );
        assert!(
            heartbeat.disk_free_bytes.contains_key(&disk_type),
            "expected a disk_free_bytes entry for the disk type"
        );
    }

    #[test]
    fn test_build_heartbeat_reports_bytes_per_disk() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut store = Store::new(NeedleMapKind::InMemory);
        for (name, free) in [("full", 10), ("empty", 1000)] {
            let dir = temp_dir.path().join(name);
            std::fs::create_dir(&dir).unwrap();
            let dir = dir.to_str().unwrap();
            store
                .add_location(
                    dir,
                    dir,
                    8,
                    DiskType::HardDrive,
                    MinFreeSpace::Percent(1.0),
                    Vec::new(),
                )
                .unwrap();
            let loc = store.locations.last().unwrap();
            loc.disk_total_bytes.store(1000, Ordering::Relaxed);
            loc.disk_free_bytes.store(free, Ordering::Relaxed);
        }

        let heartbeat = build_heartbeat(&test_config(), &mut store);
        let bytes: Vec<_> = heartbeat
            .disk_tags
            .iter()
            .map(|tag| (tag.disk_id, tag.total_bytes, tag.free_bytes))
            .collect();
        assert_eq!(bytes, vec![(0, 1000, 10), (1, 1000, 1000)]);

        let disk_type = DiskType::HardDrive.to_string();
        assert_eq!(heartbeat.disk_total_bytes[&disk_type], 2000);
        assert_eq!(heartbeat.disk_free_bytes[&disk_type], 1010);
    }

    #[test]
    fn test_collect_ec_heartbeat_sets_go_metadata_and_ec_metrics() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_str().unwrap();

        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                dir,
                8,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();

        let shard_path = format!("{}/ec_metrics_case_27.ec00", dir);
        std::fs::write(&shard_path, b"ec-shard").unwrap();
        // An EC volume needs its .ecx to mount.
        std::fs::write(format!("{}/ec_metrics_case_27.ecx", dir), [0u8; 16]).unwrap();
        store.locations[0]
            .mount_ec_shards(VolumeId(27), "ec_metrics_case", &[0], "")
            .unwrap();

        let state = test_state_with_store(store);
        let heartbeat = collect_ec_heartbeat(&test_config(), &state.store.read().unwrap());

        assert_eq!(heartbeat.ec_shards.len(), 1);
        assert!(!heartbeat.has_no_ec_shards);
        assert_eq!(heartbeat.ec_shards[0].disk_id, 0);
        assert_eq!(
            heartbeat.ec_shards[0].disk_type,
            state.store.read().unwrap().locations[0]
                .disk_type
                .to_string()
        );
        assert_eq!(heartbeat.ec_shards[0].ec_index_bits, 1);
        assert_eq!(heartbeat.ec_shards[0].shard_sizes, vec![8]);
        assert_eq!(
            DISK_SIZE_GAUGE
                .with_label_values(&["ec_metrics_case", DISK_SIZE_LABEL_EC])
                .get(),
            8.0
        );
    }

    #[test]
    fn test_collect_heartbeat_deletes_expired_ec_volumes() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_str().unwrap();

        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                dir,
                8,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();

        std::fs::write(format!("{}/expired_heartbeat_ec_31.ec00", dir), b"expired").unwrap();
        // An EC volume needs its .ecx to mount.
        std::fs::write(format!("{}/expired_heartbeat_ec_31.ecx", dir), [0u8; 16]).unwrap();
        store.locations[0]
            .mount_ec_shards(VolumeId(31), "expired_heartbeat_ec", &[0], "")
            .unwrap();
        store
            .find_ec_volume_mut(VolumeId(31))
            .unwrap()
            .expire_at_sec = 1;

        let state = test_state_with_store(store);
        let heartbeat = collect_heartbeat(&test_config(), &state);

        assert!(heartbeat.has_no_ec_shards);
        assert_eq!(heartbeat.deleted_ec_shards.len(), 1);
        assert_eq!(heartbeat.deleted_ec_shards[0].id, 31);
        assert!(!state.store.read().unwrap().has_ec_volume(VolumeId(31)));
    }

    #[test]
    fn test_collect_heartbeat_excludes_expired_volume_until_removal_delay() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_str().unwrap();

        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                dir,
                8,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();
        store.volume_size_limit.store(1, Ordering::Relaxed);
        store
            .add_volume(
                VolumeId(41),
                DiskType::HardDrive,
                &VolumeSpec {
                    collection: "expired_volume_case",
                    ttl: Some(crate::storage::needle::ttl::TTL::read("20m").unwrap()),
                    preallocate: 1024,
                    ..Default::default()
                },
            )
            .unwrap();
        let dat_path = {
            let (_, volume) = store.find_volume(VolumeId(41)).unwrap();
            volume.set_last_io_error_for_test(None);
            volume.set_last_modified_ts_for_test(
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs()
                    .saturating_sub(21 * 60),
            );
            volume.dat_path()
        };
        std::fs::OpenOptions::new()
            .write(true)
            .open(&dat_path)
            .unwrap()
            .set_len((crate::storage::super_block::SUPER_BLOCK_SIZE + 1) as u64)
            .unwrap();
        let volume_size_limit = store.volume_size_limit.load(Ordering::Relaxed);
        let (_, volume) = store.find_volume(VolumeId(41)).unwrap();
        assert!(volume.is_expired(volume.dat_file_size().unwrap_or(0), volume_size_limit));
        assert!(!volume.is_expired_long_enough(10));

        let heartbeat = build_heartbeat(&test_config(), &mut store);

        assert!(heartbeat.volumes.is_empty());
        assert!(store.has_volume(VolumeId(41)));
    }

    #[test]
    fn test_collect_heartbeat_deletes_io_error_volume() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_str().unwrap();

        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                dir,
                8,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();
        store
            .add_volume(
                VolumeId(51),
                DiskType::HardDrive,
                &VolumeSpec {
                    collection: "io_error_case",
                    ..Default::default()
                },
            )
            .unwrap();
        let (_, volume) = store.find_volume(VolumeId(51)).unwrap();
        volume.set_last_io_error_for_test(Some("input/output error"));

        let heartbeat = build_heartbeat(&test_config(), &mut store);

        // A sustained IO error quarantines the volume: it stays mounted
        // (so healthz can observe the quarantine state) but is not
        // advertised to the master.
        assert!(heartbeat.volumes.is_empty());
        assert!(store.has_volume(VolumeId(51)));
        let (_, volume) = store.find_volume(VolumeId(51)).unwrap();
        assert!(volume.is_no_write_or_delete());
    }

    // A master that is down is redialed after about a second for a pulse after
    // the stream to it was lost, since a restarting master is usually back by
    // then, and at the pulse pace once the loss is older. Mirrors Go's
    // TestHeartbeatOnceKeepsPulseBackoffOnceLossIsOld.
    #[tokio::test]
    async fn test_heartbeat_once_redials_promptly_only_for_a_pulse_after_a_loss() {
        let down = start_closing_master().await;
        let pulse = Duration::from_secs(3);
        let mut config = test_config();
        config.master_addresses = vec![down.clone()];
        config.pulse_seconds = pulse.as_secs();
        let temp_dir = tempfile::tempdir().unwrap();
        let state = test_state_with_store(reporting_store(temp_dir.path().to_str().unwrap(), 0));
        let (_shutdown_tx, mut shutdown_rx) = broadcast::channel(1);

        for (lost_ago, prompt) in [(Duration::ZERO, true), (pulse, false)] {
            let mut leader_lost_at = Some(tokio::time::Instant::now() - lost_ago);
            let mut duplicate_retry_count = 0;
            let started = tokio::time::Instant::now();
            heartbeat_once(
                &config,
                &state,
                &down,
                pulse,
                &mut shutdown_rx,
                &mut leader_lost_at,
                &mut duplicate_retry_count,
                &mut SilentMasterSkip::new(SILENT_MASTER_SKIP),
            )
            .await;
            let elapsed = started.elapsed();
            if prompt {
                assert!(
                    elapsed >= Duration::from_millis(900) && elapsed < Duration::from_secs(2),
                    "redial right after a loss took {:?}",
                    elapsed
                );
            } else {
                assert!(
                    elapsed >= Duration::from_millis(2500),
                    "redial a pulse after a loss took {:?}",
                    elapsed
                );
            }
        }
    }

    /// A master that confirms each heartbeat stream and then ends it, the way
    /// one killed right after registering this server looks. It answers
    /// nothing else, so no peer names a leader.
    #[derive(Clone)]
    struct DroppingLeader;

    impl tonic::server::NamedService for DroppingLeader {
        const NAME: &'static str = "master_pb.Seaweed";
    }

    impl tonic::codegen::Service<tonic::codegen::http::Request<tonic::body::Body>> for DroppingLeader {
        type Response = tonic::codegen::http::Response<tonic::body::Body>;
        type Error = std::convert::Infallible;
        type Future = tonic::codegen::BoxFuture<Self::Response, Self::Error>;

        fn poll_ready(
            &mut self,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn call(&mut self, req: tonic::codegen::http::Request<tonic::body::Body>) -> Self::Future {
            Box::pin(async move {
                if req.uri().path() != "/master_pb.Seaweed/SendHeartbeat" {
                    return Ok(tonic::Status::unimplemented("").into_http());
                }
                let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
                Ok(grpc.streaming(ConfirmThenDrop, req).await)
            })
        }
    }

    struct ConfirmThenDrop;

    impl tonic::server::StreamingService<master_pb::Heartbeat> for ConfirmThenDrop {
        type Response = master_pb::HeartbeatResponse;
        type ResponseStream = tokio_stream::Iter<
            std::vec::IntoIter<Result<master_pb::HeartbeatResponse, tonic::Status>>,
        >;
        type Future =
            tonic::codegen::BoxFuture<tonic::Response<Self::ResponseStream>, tonic::Status>;

        fn call(
            &mut self,
            request: tonic::Request<tonic::Streaming<master_pb::Heartbeat>>,
        ) -> Self::Future {
            Box::pin(async move {
                let _ = request.into_inner().message().await;
                Ok(tonic::Response::new(tokio_stream::iter(vec![
                    Ok(master_pb::HeartbeatResponse {
                        volume_size_limit: 1 << 30,
                        ..Default::default()
                    }),
                    Err(tonic::Status::unavailable("master stopped")),
                ])))
            })
        }
    }

    // A server registered long ago whose master just dropped the stream
    // redials after about a second, not a pulse. Mirrors Go's
    // TestHeartbeatOnceRedialsPromptlyAfterLosingRegisteredStream.
    #[tokio::test]
    async fn test_heartbeat_once_redials_promptly_after_losing_a_registered_stream() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let master = format!("127.0.0.1:{}.{}", port, port);
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(DroppingLeader)
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        let pulse = Duration::from_secs(3);
        let mut config = test_config();
        config.master_addresses = vec![master.clone()];
        config.pulse_seconds = pulse.as_secs();
        let temp_dir = tempfile::tempdir().unwrap();
        let state = test_state_with_store(reporting_store(temp_dir.path().to_str().unwrap(), 0));
        let (_shutdown_tx, mut shutdown_rx) = broadcast::channel(1);
        let registered_long_ago = tokio::time::Instant::now() - 10 * pulse;
        let mut leader_lost_at = Some(registered_long_ago);
        let mut duplicate_retry_count = 0;
        let disconnections = crate::metrics::MASTER_DISCONNECTIONS
            .with_label_values(&[&format!("127.0.0.1:{}", port)]);
        let disconnections_before = disconnections.get();

        let started = tokio::time::Instant::now();
        heartbeat_once(
            &config,
            &state,
            &master,
            pulse,
            &mut shutdown_rx,
            &mut leader_lost_at,
            &mut duplicate_retry_count,
            &mut SilentMasterSkip::new(SILENT_MASTER_SKIP),
        )
        .await;
        let elapsed = started.elapsed();

        assert!(
            leader_lost_at.is_some_and(|at| at >= started),
            "the end of the confirmed stream was not recorded"
        );
        assert!(
            elapsed >= Duration::from_millis(900) && elapsed < Duration::from_secs(2),
            "redial after losing a registered stream took {:?}",
            elapsed
        );
        assert_eq!(disconnections.get() - disconnections_before, 1);
    }

    // The master sends the push gateway settings only with its configuration,
    // so a heartbeat answer, whose metrics fields are never set, must leave
    // them alone. Mirrors Go, which reads them only in checkWithMaster.
    #[tokio::test]
    async fn test_heartbeat_answer_keeps_metrics_push_settings() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let master = format!("127.0.0.1:{}.{}", port, port);
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(DroppingLeader)
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        let mut config = test_config();
        config.master_addresses = vec![master.clone()];
        let temp_dir = tempfile::tempdir().unwrap();
        let state = test_state_with_store(reporting_store(temp_dir.path().to_str().unwrap(), 0));
        assert!(apply_metrics_push_settings(&state, "pushgateway:9091", 15));
        let (_shutdown_tx, mut shutdown_rx) = broadcast::channel(1);

        heartbeat_once(
            &config,
            &state,
            &master,
            Duration::from_secs(3),
            &mut shutdown_rx,
            &mut None,
            &mut 0,
            &mut SilentMasterSkip::new(SILENT_MASTER_SKIP),
        )
        .await;

        assert_eq!(
            state
                .store
                .read()
                .unwrap()
                .volume_size_limit
                .load(Ordering::Relaxed),
            1 << 30,
            "the heartbeat answer was not handled"
        );
        let runtime = state.metrics_runtime.read().unwrap();
        assert_eq!(runtime.push_gateway.address, "pushgateway:9091");
        assert_eq!(runtime.push_gateway.interval_seconds, 15);
    }

    /// How a master looks to the heartbeat stream: `Pulses` answers the first
    /// heartbeat with its pulse period, pulses every period (`pulses` times,
    /// or for as long as the stream lasts when `None`), and then sends
    /// nothing, without closing the stream, as a stopped process does; a zero
    /// period is an older master, which answers only when something changes.
    /// `Mute` takes the stream and sends nothing at all, not even the headers;
    /// `HeadersOnly` notes in `taken` when it takes the stream, sends the
    /// headers `after_ms` later, and nothing more.
    #[derive(Clone, Copy)]
    enum Silent {
        Pulses {
            period_ms: u32,
            pulses: Option<usize>,
        },
        Mute,
        HeadersOnly {
            after_ms: u64,
            taken: &'static std::sync::OnceLock<tokio::time::Instant>,
        },
    }

    /// Serves `Silent`, counting the heartbeat streams it takes.
    #[derive(Clone)]
    struct SilentMaster(Silent, Arc<std::sync::atomic::AtomicUsize>);

    impl tonic::server::NamedService for SilentMaster {
        const NAME: &'static str = "master_pb.Seaweed";
    }

    impl tonic::codegen::Service<tonic::codegen::http::Request<tonic::body::Body>> for SilentMaster {
        type Response = tonic::codegen::http::Response<tonic::body::Body>;
        type Error = std::convert::Infallible;
        type Future = tonic::codegen::BoxFuture<Self::Response, Self::Error>;

        fn poll_ready(
            &mut self,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn call(&mut self, req: tonic::codegen::http::Request<tonic::body::Body>) -> Self::Future {
            let silent = self.0;
            let streams = self.1.clone();
            Box::pin(async move {
                if req.uri().path() != "/master_pb.Seaweed/SendHeartbeat" {
                    return Ok(tonic::Status::unimplemented("").into_http());
                }
                streams.fetch_add(1, Ordering::SeqCst);
                let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
                Ok(grpc.streaming(AnswerThenSilence(silent), req).await)
            })
        }
    }

    struct AnswerThenSilence(Silent);

    type HeartbeatAnswers = std::pin::Pin<
        Box<
            dyn tokio_stream::Stream<Item = Result<master_pb::HeartbeatResponse, tonic::Status>>
                + Send,
        >,
    >;

    impl tonic::server::StreamingService<master_pb::Heartbeat> for AnswerThenSilence {
        type Response = master_pb::HeartbeatResponse;
        type ResponseStream = HeartbeatAnswers;
        type Future =
            tonic::codegen::BoxFuture<tonic::Response<Self::ResponseStream>, tonic::Status>;

        fn call(
            &mut self,
            request: tonic::Request<tonic::Streaming<master_pb::Heartbeat>>,
        ) -> Self::Future {
            let silent = self.0;
            Box::pin(async move {
                if let Silent::HeadersOnly { after_ms, taken } = silent {
                    let _ = taken.set(tokio::time::Instant::now());
                    tokio::time::sleep(Duration::from_millis(after_ms)).await;
                    let mut heartbeats = request.into_inner();
                    tokio::spawn(
                        async move { while let Ok(Some(_)) = heartbeats.message().await {} },
                    );
                    let answers: HeartbeatAnswers = Box::pin(tokio_stream::pending());
                    return Ok(tonic::Response::new(answers));
                }
                let (period_ms, pulses) = match silent {
                    Silent::Mute => std::future::pending::<(u32, Option<usize>)>().await,
                    Silent::Pulses { period_ms, pulses } => (period_ms, pulses),
                    Silent::HeadersOnly { .. } => unreachable!(),
                };
                // Keep reading, so the server's heartbeats never back up.
                let mut heartbeats = request.into_inner();
                tokio::spawn(async move { while let Ok(Some(_)) = heartbeats.message().await {} });
                let answer = move || master_pb::HeartbeatResponse {
                    volume_size_limit: 1 << 30,
                    pulse_period_ms: period_ms,
                    ..Default::default()
                };
                let (tx, rx) = tokio::sync::mpsc::channel(4);
                tokio::spawn(async move {
                    if tx.send(Ok(answer())).await.is_err() {
                        return;
                    }
                    let mut sent = 0;
                    while period_ms > 0 && pulses.map_or(true, |n| sent < n) {
                        tokio::time::sleep(Duration::from_millis(period_ms as u64)).await;
                        if tx.send(Ok(answer())).await.is_err() {
                            return;
                        }
                        sent += 1;
                    }
                    // Silent from here on, with the stream still open.
                    tx.closed().await;
                });
                let answers: HeartbeatAnswers =
                    Box::pin(tokio_stream::wrappers::ReceiverStream::new(rx));
                Ok(tonic::Response::new(answers))
            })
        }
    }

    /// Returns the address of a master that closes every connection, which
    /// fails each dial at once, where Windows takes about two seconds to
    /// refuse a closed port.
    async fn start_closing_master() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((conn, _)) = listener.accept().await {
                drop(conn);
            }
        });
        format!("127.0.0.1:{}.{}", port, port)
    }

    /// Serves `silent` on a port of its own and returns its master address.
    async fn start_silent_master(silent: Silent) -> String {
        start_counted_silent_master(silent).await.0
    }

    /// `start_silent_master`, with the count of heartbeat streams it takes.
    async fn start_counted_silent_master(
        silent: Silent,
    ) -> (String, Arc<std::sync::atomic::AtomicUsize>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let streams = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(SilentMaster(silent, streams.clone()))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        (format!("127.0.0.1:{}.{}", port, port), streams)
    }

    /// A follower that names whom `.0` holds, on the heartbeat stream and to
    /// configuration lookups alike. Mirrors Go's namingFollower.
    #[derive(Clone)]
    struct NamingFollower(
        Arc<std::sync::Mutex<String>>,
        Duration,
        Option<Arc<LookupGate>>,
    );

    /// Holds a configuration lookup until released, and tells when one comes.
    #[derive(Default)]
    struct LookupGate {
        entered: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }

    /// Waits for the lookup to reach the gate, checks that the skip lasting
    /// until `skip_until` is still on, and lets the lookup be answered once
    /// it is over: the skip runs out during the lookup.
    async fn release_once_skip_is_over(gate: &LookupGate, skip_until: tokio::time::Instant) {
        tokio::time::timeout(Duration::from_secs(5), gate.entered.notified())
            .await
            .expect("test setup: the lookup did not reach the follower");
        assert!(
            tokio::time::Instant::now() < skip_until,
            "test setup: the skip ran out before the lookup began"
        );
        tokio::time::sleep_until(skip_until).await;
        gate.release.notify_one();
    }

    impl tonic::server::NamedService for NamingFollower {
        const NAME: &'static str = "master_pb.Seaweed";
    }

    impl tonic::codegen::Service<tonic::codegen::http::Request<tonic::body::Body>> for NamingFollower {
        type Response = tonic::codegen::http::Response<tonic::body::Body>;
        type Error = std::convert::Infallible;
        type Future = tonic::codegen::BoxFuture<Self::Response, Self::Error>;

        fn poll_ready(
            &mut self,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn call(&mut self, req: tonic::codegen::http::Request<tonic::body::Body>) -> Self::Future {
            let named = self.0.clone();
            let leader = named.lock().unwrap().clone();
            let (delay, gate) = (self.1, self.2.clone());
            Box::pin(async move {
                match req.uri().path() {
                    "/master_pb.Seaweed/GetMasterConfiguration" => {
                        let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
                        Ok(grpc
                            .unary(NameInConfiguration(leader, delay, gate), req)
                            .await)
                    }
                    "/master_pb.Seaweed/SendHeartbeat" => {
                        let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
                        Ok(grpc.streaming(NameOnHeartbeat(named, delay), req).await)
                    }
                    _ => Ok(tonic::Status::unimplemented("").into_http()),
                }
            })
        }
    }

    /// Names the leader in a configuration lookup after a delay.
    struct NameInConfiguration(String, Duration, Option<Arc<LookupGate>>);

    impl tonic::server::UnaryService<master_pb::GetMasterConfigurationRequest> for NameInConfiguration {
        type Response = master_pb::GetMasterConfigurationResponse;
        type Future = tonic::codegen::BoxFuture<tonic::Response<Self::Response>, tonic::Status>;

        fn call(
            &mut self,
            _request: tonic::Request<master_pb::GetMasterConfigurationRequest>,
        ) -> Self::Future {
            let (leader, delay, gate) = (self.0.clone(), self.1, self.2.clone());
            Box::pin(async move {
                if let Some(gate) = gate {
                    gate.entered.notify_one();
                    gate.release.notified().await;
                }
                tokio::time::sleep(delay).await;
                Ok(tonic::Response::new(
                    master_pb::GetMasterConfigurationResponse {
                        leader,
                        ..Default::default()
                    },
                ))
            })
        }
    }

    /// Names the leader in answer to each heartbeat of a stream, after a delay.
    struct NameOnHeartbeat(Arc<std::sync::Mutex<String>>, Duration);

    impl tonic::server::StreamingService<master_pb::Heartbeat> for NameOnHeartbeat {
        type Response = master_pb::HeartbeatResponse;
        type ResponseStream = HeartbeatAnswers;
        type Future =
            tonic::codegen::BoxFuture<tonic::Response<Self::ResponseStream>, tonic::Status>;

        fn call(
            &mut self,
            request: tonic::Request<tonic::Streaming<master_pb::Heartbeat>>,
        ) -> Self::Future {
            let (named, delay) = (self.0.clone(), self.1);
            Box::pin(async move {
                tokio::time::sleep(delay).await;
                let mut heartbeats = request.into_inner();
                let (answers, answered) = tokio::sync::mpsc::unbounded_channel();
                tokio::spawn(async move {
                    while let Ok(Some(_)) = heartbeats.message().await {
                        let leader = named.lock().unwrap().clone();
                        let _ = answers.send(Ok(master_pb::HeartbeatResponse {
                            leader,
                            ..Default::default()
                        }));
                    }
                });
                let answers: HeartbeatAnswers = Box::pin(
                    tokio_stream::wrappers::UnboundedReceiverStream::new(answered),
                );
                Ok(tonic::Response::new(answers))
            })
        }
    }

    /// Serves a `NamingFollower` naming `leader` and returns its address and
    /// the handle that changes whom it names.
    async fn start_naming_follower(leader: &str) -> (String, Arc<std::sync::Mutex<String>>) {
        start_naming_follower_after(leader, Duration::ZERO).await
    }

    /// Like `start_naming_follower`, but it answers a heartbeat stream or a
    /// lookup only after `delay`.
    async fn start_naming_follower_after(
        leader: &str,
        delay: Duration,
    ) -> (String, Arc<std::sync::Mutex<String>>) {
        let named = Arc::new(std::sync::Mutex::new(leader.to_string()));
        let addr = serve_naming_follower(NamingFollower(named.clone(), delay, None)).await;
        (addr, named)
    }

    /// Like `start_naming_follower`, but it holds each lookup at the gate it
    /// returns.
    async fn start_gated_naming_follower(leader: &str) -> (String, Arc<LookupGate>) {
        let gate = Arc::new(LookupGate::default());
        let named = Arc::new(std::sync::Mutex::new(leader.to_string()));
        let addr =
            serve_naming_follower(NamingFollower(named, Duration::ZERO, Some(gate.clone()))).await;
        (addr, gate)
    }

    async fn serve_naming_follower(follower: NamingFollower) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(follower)
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        format!("127.0.0.1:{}.{}", port, port)
    }

    /// Runs one heartbeat stream against a master that goes silent, and
    /// returns how it ended, or `None` while it is still open after `within`,
    /// and when: deleting the store's directory can take seconds on a busy disk.
    async fn heartbeat_to_silent_master(
        silent: Silent,
        pulse: Duration,
        within: Duration,
    ) -> (Option<Result<Option<String>, String>>, tokio::time::Instant) {
        let master = start_silent_master(silent).await;
        let mut config = test_config();
        config.master_addresses = vec![master.clone()];
        let temp_dir = tempfile::tempdir().unwrap();
        let state = test_state_with_store(reporting_store(temp_dir.path().to_str().unwrap(), 0));
        let (_shutdown_tx, mut shutdown_rx) = broadcast::channel(1);
        let mut confirmed_leader = false;
        let grpc_addr = to_grpc_address(&master);
        let no_skip = SilentMasterSkip::new(Duration::ZERO);
        let heartbeat = do_heartbeat(
            &config,
            &state,
            &grpc_addr,
            &master,
            pulse,
            &mut shutdown_rx,
            &mut confirmed_leader,
            &no_skip,
        );
        let ended = tokio::time::timeout(within, heartbeat)
            .await
            .ok()
            .map(|ended| ended.map_err(|e| e.to_string()));
        (ended, tokio::time::Instant::now())
    }

    // A master that pulses and then stops, without closing the connection (a
    // stopped process, a hung host), is left once three of its pulse periods
    // pass in silence. Mirrors Go's TestHeartbeatLeavesAMasterThatStopsPulsing.
    #[tokio::test]
    async fn test_heartbeat_leaves_a_master_that_stops_pulsing() {
        let (ended, _) = heartbeat_to_silent_master(
            Silent::Pulses {
                period_ms: 100,
                pulses: Some(3),
            },
            Duration::from_millis(100),
            Duration::from_secs(5),
        )
        .await;
        match ended {
            Some(Err(e)) => assert!(e.contains(MASTER_SILENT_MESSAGE), "{}", e),
            other => panic!("want a silent master, the stream ended with {:?}", other),
        }
    }

    // A master that keeps pulsing keeps the volume server, however long its
    // own heartbeats go unanswered. Mirrors Go's
    // TestHeartbeatKeepsAMasterThatPulses.
    #[tokio::test]
    async fn test_heartbeat_keeps_a_master_that_pulses() {
        let (ended, _) = heartbeat_to_silent_master(
            Silent::Pulses {
                period_ms: 500,
                pulses: None,
            },
            Duration::from_millis(100),
            Duration::from_secs(3),
        )
        .await;
        assert!(
            ended.is_none(),
            "a master that pulses was left: {:?}",
            ended
        );
    }

    // An older master answers the first heartbeat and then only when
    // something changes, so its silence says nothing. Mirrors Go's
    // TestHeartbeatKeepsAMasterThatDoesNotPulse.
    #[tokio::test]
    async fn test_heartbeat_keeps_a_master_that_does_not_pulse() {
        let (ended, _) = heartbeat_to_silent_master(
            Silent::Pulses {
                period_ms: 0,
                pulses: None,
            },
            Duration::from_millis(100),
            Duration::from_secs(1),
        )
        .await;
        assert!(
            ended.is_none(),
            "a master that does not pulse was left: {:?}",
            ended
        );
    }

    // A follower that has not seen the election yet still names the master
    // this server just left because it stopped answering, and dialing that
    // master again would only wait out another timeout. Until the skip is over
    // the server asks the other masters instead, and goes to the leader they
    // name. Mirrors Go's TestHeartbeatAsksAroundAMasterThatJustWentSilent.
    #[tokio::test]
    async fn test_heartbeat_asks_around_a_master_that_just_went_silent() {
        let (silent, silent_streams) = start_counted_silent_master(Silent::Pulses {
            period_ms: 100,
            pulses: Some(2),
        })
        .await;
        let successor = start_silent_master(Silent::Pulses {
            period_ms: 100,
            pulses: None,
        })
        .await;
        let (follower, named) = start_naming_follower(&silent).await;
        let pulse = Duration::from_millis(200);
        let mut config = test_config();
        config.master_addresses = vec![silent.clone(), follower];
        let temp_dir = tempfile::tempdir().unwrap();
        let state = test_state_with_store(reporting_store(temp_dir.path().to_str().unwrap(), 0));
        let (_shutdown_tx, mut shutdown_rx) = broadcast::channel(1);
        let mut leader_lost_at = None;
        let mut duplicate_retry_count = 0;
        let mut silent_master = SilentMasterSkip::new(Duration::from_secs(3));
        macro_rules! heartbeat_once_to_silent {
            () => {
                heartbeat_once(
                    &config,
                    &state,
                    &silent,
                    pulse,
                    &mut shutdown_rx,
                    &mut leader_lost_at,
                    &mut duplicate_retry_count,
                    &mut silent_master,
                )
                .await
            };
        }

        for _ in 0..2 {
            let named_now = heartbeat_once_to_silent!();
            assert_eq!(
                named_now, None,
                "named a leader while the follower still names the silent master"
            );
        }
        assert_eq!(
            silent_streams.load(Ordering::SeqCst),
            1,
            "the master that went silent was dialed again while a follower still named it"
        );

        *named.lock().unwrap() = successor.clone();
        let named_now = heartbeat_once_to_silent!();
        assert_eq!(named_now.as_deref(), Some(successor.as_str()));
        assert_eq!(silent_streams.load(Ordering::SeqCst), 1);
        assert_eq!(state.current_master().await, successor);

        let until = silent_master.left[to_http_address(&silent).as_ref()];
        tokio::time::sleep_until(until).await;
        heartbeat_once_to_silent!();
        assert_eq!(
            silent_streams.load(Ordering::SeqCst),
            2,
            "the master that went silent was not dialed again once the skip was over"
        );
    }

    // With no other master to ask, a master that went silent is dialed again.
    // Mirrors Go's TestHeartbeatRedialsAnOnlyMasterThatWentSilent.
    #[tokio::test]
    async fn test_heartbeat_redials_an_only_master_that_went_silent() {
        let (silent, silent_streams) = start_counted_silent_master(Silent::Pulses {
            period_ms: 100,
            pulses: Some(2),
        })
        .await;
        let mut config = test_config();
        config.master_addresses = vec![silent.clone()];
        let temp_dir = tempfile::tempdir().unwrap();
        let state = test_state_with_store(reporting_store(temp_dir.path().to_str().unwrap(), 0));
        let (_shutdown_tx, mut shutdown_rx) = broadcast::channel(1);
        let mut leader_lost_at = None;
        let mut duplicate_retry_count = 0;
        let mut silent_master = SilentMasterSkip::new(Duration::from_secs(3600));
        for _ in 0..2 {
            heartbeat_once(
                &config,
                &state,
                &silent,
                Duration::from_millis(200),
                &mut shutdown_rx,
                &mut leader_lost_at,
                &mut duplicate_retry_count,
                &mut silent_master,
            )
            .await;
        }
        assert_eq!(
            silent_streams.load(Ordering::SeqCst),
            2,
            "the only master was not dialed again after it went silent"
        );
    }

    // A follower that still names the master this server just left for
    // silence does not keep it from one that already names the new leader.
    // Mirrors Go's TestHeartbeatAsksPastAFollowerThatStillNamesTheSilentMaster.
    #[tokio::test]
    async fn test_heartbeat_asks_past_a_follower_that_still_names_the_silent_master() {
        let (silent, silent_streams) = start_counted_silent_master(Silent::Pulses {
            period_ms: 100,
            pulses: Some(2),
        })
        .await;
        let successor = start_silent_master(Silent::Pulses {
            period_ms: 100,
            pulses: None,
        })
        .await;
        let (stale, _) = start_naming_follower(&silent).await;
        let (knowing, _) = start_naming_follower(&successor).await;
        let mut config = test_config();
        config.master_addresses = vec![silent.clone(), stale, knowing];
        let temp_dir = tempfile::tempdir().unwrap();
        let state = test_state_with_store(reporting_store(temp_dir.path().to_str().unwrap(), 0));
        let (_shutdown_tx, mut shutdown_rx) = broadcast::channel(1);
        let mut leader_lost_at = None;
        let mut duplicate_retry_count = 0;
        let mut silent_master = SilentMasterSkip::new(Duration::from_secs(3600));
        for _ in 0..2 {
            let named = heartbeat_once(
                &config,
                &state,
                &silent,
                Duration::from_secs(5),
                &mut shutdown_rx,
                &mut leader_lost_at,
                &mut duplicate_retry_count,
                &mut silent_master,
            )
            .await;
            assert_eq!(named.as_deref(), Some(successor.as_str()));
        }
        assert_eq!(
            silent_streams.load(Ordering::SeqCst),
            1,
            "the master that went silent was dialed again"
        );
    }

    #[tokio::test]
    async fn test_slow_pass_keeps_the_server_alive_until_the_limit() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(32);
        let (release, released) = tokio::sync::oneshot::channel::<()>();
        let config = test_config();
        let temp_dir = tempfile::tempdir().unwrap();
        let state = test_state_with_store(reporting_store(temp_dir.path().to_str().unwrap(), 0));
        state.maintenance.store(true, Ordering::Relaxed);
        let period = Duration::from_millis(20);
        let alive = KeepAlive {
            config: &config,
            state: &state,
            tx: &tx,
            registered: &AtomicBool::new(true),
            period,
            limit: period * 5,
        };
        let mut pass = Box::pin(alive.during(async {
            let _ = released.await;
            7
        }));

        assert!(
            tokio::time::timeout(period * 20, &mut pass).await.is_err(),
            "the pass is still held"
        );
        let mut sent = 0;
        while let Ok(heartbeat) = rx.try_recv() {
            assert_eq!(heartbeat.ip, config.ip);
            assert!(heartbeat.volume_digest.is_none() && !heartbeat.has_no_volumes);
            assert!(!heartbeat.has_no_ec_shards);
            assert!(heartbeat.state.unwrap().maintenance);
            sent += 1;
        }
        assert!((1..=5).contains(&sent), "sent {sent} in five periods");

        let _ = release.send(());
        assert_eq!(pass.await, 7);
        assert!(rx.try_recv().is_err(), "nothing is sent past the limit");
    }

    // Mirrors Go's TestStuckVolumeKeepalivesStopOnLeave.
    #[tokio::test]
    async fn test_slow_pass_sends_no_keepalive_once_leaving() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(32);
        let temp_dir = tempfile::tempdir().unwrap();
        let state = test_state_with_store(reporting_store(temp_dir.path().to_str().unwrap(), 0));
        let period = Duration::from_millis(20);
        let alive = KeepAlive {
            config: &test_config(),
            state: &state,
            tx: &tx,
            registered: &AtomicBool::new(true),
            period,
            limit: Duration::from_secs(60),
        };
        let mut pass = Box::pin(alive.during(std::future::pending::<()>()));
        assert!(tokio::time::timeout(period * 5, &mut pass).await.is_err());
        assert!(rx.try_recv().is_ok(), "no keepalive during a slow pass");

        *state.is_stopping.write().unwrap() = true;
        while rx.try_recv().is_ok() {}
        assert!(tokio::time::timeout(period * 5, &mut pass).await.is_err());
        assert!(rx.try_recv().is_err(), "a keepalive after the server left");
    }

    #[tokio::test]
    async fn test_report_carries_the_state_set_during_its_pass() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut store = reporting_store(temp_dir.path().to_str().unwrap(), 1);
        store.id = "state-set-during-pass".to_string();
        let store_id = store.id.clone();
        let state = test_state_with_store(store);
        let (entered_tx, entered) = tokio::sync::oneshot::channel();
        let (release, release_rx) = std::sync::mpsc::channel();
        read_phase_hook::arm(
            read_phase_hook::Point::VolumePass,
            &store_id,
            entered_tx,
            release_rx,
        );
        let pass_state = state.clone();
        let pass =
            tokio::task::spawn_blocking(move || collect_heartbeat(&test_config(), &pass_state));
        entered.await.unwrap();
        state.maintenance.store(true, Ordering::Relaxed);
        drop(release);
        assert!(pass.await.unwrap().state.unwrap().maintenance);
    }

    #[tokio::test]
    async fn test_quick_pass_sends_no_keepalive() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let temp_dir = tempfile::tempdir().unwrap();
        let state = test_state_with_store(reporting_store(temp_dir.path().to_str().unwrap(), 0));
        let alive = KeepAlive {
            config: &test_config(),
            state: &state,
            tx: &tx,
            registered: &AtomicBool::new(true),
            period: Duration::from_secs(60),
            limit: Duration::from_secs(60),
        };
        assert_eq!(alive.during(async { 7 }).await, 7);
        assert!(rx.try_recv().is_err());
    }

    // A master that named the leader, at once or after it registered the server,
    // gets no heartbeat it could register the server from. Mirrors Go's
    // TestStuckVolumeKeepsHeartbeatAliveOnlyWhereRegistered and
    // TestStuckVolumeKeepalivesTellTheStateUntilARedirect.
    #[tokio::test]
    async fn test_slow_pass_keeps_alive_only_where_registered() {
        let temp_dir = tempfile::tempdir().unwrap();
        let state = test_state_with_store(reporting_store(temp_dir.path().to_str().unwrap(), 0));
        let leader = "leader.example.com:9333.19333";
        for (answered, registers) in [
            (vec![""], true),
            (vec![leader], false),
            (vec!["", leader], false),
        ] {
            let (master, named) = start_naming_follower(answered[0]).await;
            let channel = connect_channel(&to_grpc_address(&master), None, GrpcDialOptions::long())
                .await
                .unwrap();
            let (stream_tx, stream_rx) = tokio::sync::mpsc::channel(1);
            stream_tx
                .send(master_pb::Heartbeat::default())
                .await
                .unwrap();
            let stream = master_client(channel)
                .send_heartbeat(tokio_stream::wrappers::ReceiverStream::new(stream_rx))
                .await
                .unwrap()
                .into_inner();
            let registered = Arc::new(AtomicBool::new(false));
            let (answers_tx, mut answers) = tokio::sync::mpsc::unbounded_channel();
            let (silenced_tx, _silenced) = tokio::sync::watch::channel(None);
            let first_answer = Duration::from_secs(5);
            let _reader = AbortOnDrop(tokio::spawn(read_answers(
                stream,
                (tokio::time::Instant::now() + first_answer, first_answer),
                registered.clone(),
                answers_tx,
                silenced_tx,
            )));
            assert!(matches!(answers.recv().await, Some(Answer::Response(_))));
            for leader in &answered[1..] {
                *named.lock().unwrap() = leader.to_string();
                stream_tx
                    .send(master_pb::Heartbeat::default())
                    .await
                    .unwrap();
                assert!(matches!(answers.recv().await, Some(Answer::Response(_))));
            }

            let (tx, mut rx) = tokio::sync::mpsc::channel(32);
            let period = Duration::from_millis(20);
            let alive = KeepAlive {
                config: &test_config(),
                state: &state,
                tx: &tx,
                registered: &registered,
                period,
                limit: period * 100,
            };
            alive.during(tokio::time::sleep(period * 10)).await;
            assert_eq!(rx.try_recv().is_ok(), registers, "answered {answered:?}");
        }
    }

    // A heartbeat that cannot be queued, the stream to a silent master stalled,
    // does not hold the attempt once the master is found silent.
    #[tokio::test]
    async fn test_queue_heartbeat_gives_up_on_a_silent_master() {
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        tx.send(master_pb::Heartbeat::default()).await.unwrap();
        let temp_dir = tempfile::tempdir().unwrap();
        let state = test_state_with_store(reporting_store(temp_dir.path().to_str().unwrap(), 0));
        let (silenced_tx, mut silenced) = tokio::sync::watch::channel(None);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let _ = silenced_tx.send(Some(Duration::from_secs(15)));
        });
        let queued = tokio::time::timeout(
            Duration::from_secs(5),
            queue_heartbeat(
                &tx,
                master_pb::Heartbeat::default(),
                &state,
                &mut silenced,
                "m",
            ),
        )
        .await
        .expect("queuing the heartbeat waited past the silence");
        match queued {
            Some(Err(e)) => assert!(e.to_string().contains(MASTER_SILENT_MESSAGE), "{}", e),
            other => panic!("queuing ended with {:?}, want a silent master", other),
        }
    }

    // Mirrors Go's TestCollectKeptAliveReportsNoOlderState.
    #[tokio::test]
    async fn test_queue_heartbeat_sends_the_state_set_after_the_report() {
        let temp_dir = tempfile::tempdir().unwrap();
        let state = test_state_with_store(reporting_store(temp_dir.path().to_str().unwrap(), 0));
        let (tx, mut rx) = tokio::sync::mpsc::channel(2);
        let (_silenced_tx, mut silenced) = tokio::sync::watch::channel(None);
        let report = collect_heartbeat(&test_config(), &state);
        assert!(!report.state.as_ref().unwrap().maintenance);
        state.maintenance.store(true, Ordering::Relaxed);

        queue_heartbeat(&tx, report, &state, &mut silenced, "m").await;
        queue_heartbeat(
            &tx,
            master_pb::Heartbeat::default(),
            &state,
            &mut silenced,
            "m",
        )
        .await;
        assert!(rx.try_recv().unwrap().state.unwrap().maintenance);
        assert!(rx.try_recv().unwrap().state.is_none());
    }

    // A reader that ends without finding the master silent leaves queuing to
    // the send.
    #[tokio::test]
    async fn test_queue_heartbeat_queues_once_the_reader_is_gone() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let (silenced_tx, mut silenced) = tokio::sync::watch::channel(None);
        let temp_dir = tempfile::tempdir().unwrap();
        let state = test_state_with_store(reporting_store(temp_dir.path().to_str().unwrap(), 0));
        drop(silenced_tx);
        let queued = queue_heartbeat(
            &tx,
            master_pb::Heartbeat::default(),
            &state,
            &mut silenced,
            "m",
        )
        .await;
        assert!(queued.is_none(), "queuing ended the attempt: {:?}", queued);
        assert!(rx.try_recv().is_ok(), "the heartbeat was not queued");
    }

    // The headers and the first answer share one deadline: a master that sends
    // the headers shortly before it and then nothing is left at the deadline,
    // not a whole window after the headers. Timed from when the master takes
    // the stream, so the connect and the volume collection before it don't count.
    #[tokio::test]
    async fn test_heartbeat_times_the_headers_and_the_first_answer_together() {
        static TAKEN: std::sync::OnceLock<tokio::time::Instant> = std::sync::OnceLock::new();
        let (ended, left) = heartbeat_to_silent_master(
            Silent::HeadersOnly {
                after_ms: 500,
                taken: &TAKEN,
            },
            Duration::from_millis(200),
            Duration::from_secs(5),
        )
        .await;
        match ended {
            Some(Err(e)) => assert!(e.contains(MASTER_SILENT_MESSAGE), "{}", e),
            other => panic!("want a silent master, the stream ended with {:?}", other),
        }
        let elapsed = left - *TAKEN.get().expect("the master never took the stream");
        assert!(
            elapsed < Duration::from_millis(900),
            "left the master {:?} after it took the stream, want within the 600ms first-answer window",
            elapsed
        );
    }

    // While a master is skipped for silence, the lookup after another master
    // fails does not ask it or publish it either. Mirrors Go's
    // TestHeartbeatAsksAroundTheSilentMasterWhenAnotherMasterFails.
    #[tokio::test]
    async fn test_heartbeat_asks_around_the_silent_master_when_another_master_fails() {
        let (silent, names) = start_naming_follower("").await;
        *names.lock().unwrap() = silent.clone();
        let successor = "successor.example.com:9333.19333".to_string();
        let (knowing, _) = start_naming_follower(&successor).await;
        let failing = start_closing_master().await;
        let mut config = test_config();
        config.master_addresses = vec![silent.clone(), failing.clone(), knowing];
        let temp_dir = tempfile::tempdir().unwrap();
        let state = test_state_with_store(reporting_store(temp_dir.path().to_str().unwrap(), 0));
        let (_shutdown_tx, mut shutdown_rx) = broadcast::channel(1);
        let mut leader_lost_at = None;
        let mut duplicate_retry_count = 0;
        let mut silent_master = SilentMasterSkip::new(Duration::from_secs(3600));
        silent_master.left(&silent);

        let named = heartbeat_once(
            &config,
            &state,
            &failing,
            Duration::from_secs(5),
            &mut shutdown_rx,
            &mut leader_lost_at,
            &mut duplicate_retry_count,
            &mut silent_master,
        )
        .await;
        assert_eq!(named.as_deref(), Some(successor.as_str()));
        assert_eq!(state.current_master().await, successor);
    }

    // A follower that still names the master skipped for silence redirects the
    // loop to it, but lookups are not sent there. Mirrors Go's
    // TestHeartbeatDoesNotPublishARedirectToTheSilentMaster.
    #[tokio::test]
    async fn test_heartbeat_does_not_publish_a_redirect_to_the_silent_master() {
        let silent = start_silent_master(Silent::Mute).await;
        let (follower, _) = start_naming_follower(&silent).await;
        let mut config = test_config();
        config.master_addresses = vec![silent.clone(), follower.clone()];
        let temp_dir = tempfile::tempdir().unwrap();
        let state = test_state_with_store(reporting_store(temp_dir.path().to_str().unwrap(), 0));
        let (_shutdown_tx, mut shutdown_rx) = broadcast::channel(1);
        let mut leader_lost_at = None;
        let mut duplicate_retry_count = 0;
        let mut silent_master = SilentMasterSkip::new(Duration::from_secs(3600));
        silent_master.left(&silent);

        let named = heartbeat_once(
            &config,
            &state,
            &follower,
            Duration::from_millis(200),
            &mut shutdown_rx,
            &mut leader_lost_at,
            &mut duplicate_retry_count,
            &mut silent_master,
        )
        .await;
        assert_eq!(named.as_deref(), Some(silent.as_str()));
        assert_ne!(
            state.current_master().await,
            silent,
            "the redirect to the master skipped for silence was published"
        );
    }

    // A skip that runs out while a stream is open no longer holds back a
    // redirect to that master: the skip is checked as the redirect comes.
    #[tokio::test]
    async fn test_heartbeat_publishes_a_redirect_to_the_silent_master_once_its_skip_is_over() {
        let silent = start_silent_master(Silent::Mute).await;
        let (follower, _) = start_naming_follower_after(&silent, Duration::from_millis(500)).await;
        let mut config = test_config();
        config.master_addresses = vec![silent.clone(), follower.clone()];
        let temp_dir = tempfile::tempdir().unwrap();
        let state = test_state_with_store(reporting_store(temp_dir.path().to_str().unwrap(), 0));
        let (_shutdown_tx, mut shutdown_rx) = broadcast::channel(1);
        let mut leader_lost_at = None;
        let mut duplicate_retry_count = 0;
        let mut silent_master = SilentMasterSkip::new(Duration::from_millis(200));
        silent_master.left(&silent);

        let named = heartbeat_once(
            &config,
            &state,
            &follower,
            Duration::from_secs(1),
            &mut shutdown_rx,
            &mut leader_lost_at,
            &mut duplicate_retry_count,
            &mut silent_master,
        )
        .await;
        assert_eq!(named.as_deref(), Some(silent.as_str()));
        assert_eq!(
            state.current_master().await,
            silent,
            "the redirect to a master whose skip ran out during the stream was not published"
        );
    }

    // Lookups stop going to the master a stream just left for silence as soon
    // as its skip starts, not only once the other masters have answered,
    // which can take a whole pulse. Mirrors Go's
    // TestHeartbeatStopsPublishingTheSilentMasterAsItsSkipStarts.
    #[tokio::test]
    async fn test_heartbeat_stops_publishing_the_silent_master_as_its_skip_starts() {
        let silent = start_silent_master(Silent::Pulses {
            period_ms: 100,
            pulses: Some(2),
        })
        .await;
        // Never accepted: a lookup there waits out its whole share.
        let unresponsive = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = unresponsive.local_addr().unwrap().port();
        let mut config = test_config();
        config.master_addresses = vec![silent.clone(), format!("127.0.0.1:{}.{}", port, port)];
        let temp_dir = tempfile::tempdir().unwrap();
        let state = test_state_with_store(reporting_store(temp_dir.path().to_str().unwrap(), 0));
        let watched = state.clone();
        let target = silent.clone();
        let run = tokio::spawn(async move {
            let (_shutdown_tx, mut shutdown_rx) = broadcast::channel(1);
            let mut leader_lost_at = None;
            let mut duplicate_retry_count = 0;
            let mut silent_master = SilentMasterSkip::new(Duration::from_secs(3600));
            heartbeat_once(
                &config,
                &state,
                &target,
                Duration::from_secs(2),
                &mut shutdown_rx,
                &mut leader_lost_at,
                &mut duplicate_retry_count,
                &mut silent_master,
            )
            .await
        });

        tokio::time::timeout(Duration::from_secs(2), async {
            while watched.current_master().await != silent {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("test setup: the leader was not published");
        tokio::time::timeout(Duration::from_millis(1500), async {
            while watched.current_master().await == silent {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the master left for silence stayed published while the other masters were asked");
        assert!(
            !run.is_finished(),
            "test setup: the lookup among the other masters ended before the check"
        );
        run.await.unwrap();
        drop(unresponsive);
    }

    // With every master skipped none is, and the lookup after a stream went
    // silent asks them all, the silent one too; that master still stops
    // being published as soon as the stream is left, not once the lookup is
    // over. Mirrors Go's
    // TestHeartbeatStopsPublishingTheSilentMasterWithEveryMasterSkipped.
    #[tokio::test]
    async fn test_heartbeat_stops_publishing_the_silent_master_with_every_master_skipped() {
        let silent = start_silent_master(Silent::Pulses {
            period_ms: 100,
            pulses: Some(2),
        })
        .await;
        // Never accepted: a lookup there waits out its whole share.
        let unresponsive = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = unresponsive.local_addr().unwrap().port();
        let unresponsive_addr = format!("127.0.0.1:{}.{}", port, port);
        let mut config = test_config();
        config.master_addresses = vec![silent.clone(), unresponsive_addr.clone()];
        let temp_dir = tempfile::tempdir().unwrap();
        let state = test_state_with_store(reporting_store(temp_dir.path().to_str().unwrap(), 0));
        let watched = state.clone();
        let target = silent.clone();
        let run = tokio::spawn(async move {
            let (_shutdown_tx, mut shutdown_rx) = broadcast::channel(1);
            let mut leader_lost_at = None;
            let mut duplicate_retry_count = 0;
            let mut silent_master = SilentMasterSkip::new(Duration::from_secs(3600));
            silent_master.left(&unresponsive_addr);
            heartbeat_once(
                &config,
                &state,
                &target,
                Duration::from_secs(2),
                &mut shutdown_rx,
                &mut leader_lost_at,
                &mut duplicate_retry_count,
                &mut silent_master,
            )
            .await
        });

        tokio::time::timeout(Duration::from_secs(2), async {
            while watched.current_master().await != silent {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("test setup: the leader was not published");
        tokio::time::timeout(Duration::from_secs(1), async {
            while watched.current_master().await == silent {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the master left for silence stayed published while every master was asked");
        assert!(
            !run.is_finished(),
            "test setup: the lookup ended before the check"
        );
        run.await.unwrap();
        drop(unresponsive);
    }

    // A master that takes the lookup and never answers uses up only its share
    // of the time, so the master after it, which names the new leader, is
    // asked too. Mirrors Go's TestHeartbeatAsksPastAMasterThatNeverAnswersTheLookup.
    #[tokio::test]
    async fn test_heartbeat_asks_past_a_master_that_never_answers_the_lookup() {
        let silent = start_silent_master(Silent::Mute).await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((conn, _)) = listener.accept().await {
                held.push(conn);
            }
        });
        let unresponsive = format!("127.0.0.1:{}.{}", port, port);
        let successor = "successor.example.com:9333.19333".to_string();
        let (knowing, _) = start_naming_follower(&successor).await;
        let mut config = test_config();
        config.master_addresses = vec![silent.clone(), unresponsive, knowing];
        let temp_dir = tempfile::tempdir().unwrap();
        let state = test_state_with_store(reporting_store(temp_dir.path().to_str().unwrap(), 0));

        let mut silent_master = SilentMasterSkip::new(Duration::from_secs(3600));
        silent_master.left(&silent);
        let named =
            ask_about_silent_master(&config, &state, &silent_master, Duration::from_secs(1)).await;
        assert_eq!(named.as_deref(), Some(successor.as_str()));
    }

    // A skip that runs out while a lookup waits no longer holds back an
    // answer naming that master: answers are checked against the skips as
    // they come. Mirrors Go's
    // TestHeartbeatAcceptsAnAnswerNamingAMasterWhoseSkipRanOutDuringTheLookup.
    #[tokio::test]
    async fn test_heartbeat_accepts_a_master_whose_skip_ran_out_during_the_lookup() {
        let recovered = "recovered.example.com:9333.19333".to_string();
        let (slow, gate) = start_gated_naming_follower(&recovered).await;
        let mut config = test_config();
        config.master_addresses = vec![recovered.clone(), slow];
        let temp_dir = tempfile::tempdir().unwrap();
        let state = test_state_with_store(reporting_store(temp_dir.path().to_str().unwrap(), 0));
        let mut silent_master = SilentMasterSkip::new(Duration::from_secs(1));
        silent_master.left(&recovered);
        let skip_until = silent_master.left[to_http_address(&recovered).as_ref()];

        let lookup = tokio::spawn(async move {
            ask_about_silent_master(&config, &state, &silent_master, Duration::from_secs(5)).await
        });
        release_once_skip_is_over(&gate, skip_until).await;
        let named = lookup.await.unwrap();
        assert_eq!(named.as_deref(), Some(recovered.as_str()));
    }

    // With every master skipped none is and all are asked, but a skip that
    // runs out during the lookup makes the others skipped again: an answer
    // naming one of them is passed over, not published. Mirrors Go's
    // TestHeartbeatPassesOverAMasterSkippedAgainDuringTheLookup.
    #[tokio::test]
    async fn test_heartbeat_passes_over_a_master_skipped_again_during_the_lookup() {
        let down = start_closing_master().await;
        let (slow, gate) = start_gated_naming_follower(&down).await;
        let mut config = test_config();
        config.master_addresses = vec![slow.clone(), down.clone()];
        let temp_dir = tempfile::tempdir().unwrap();
        let state = test_state_with_store(reporting_store(temp_dir.path().to_str().unwrap(), 0));
        let watched = state.clone();
        let mut silent_master = SilentMasterSkip::new(Duration::from_secs(3600));
        let now = tokio::time::Instant::now();
        let slow_skip_until = now + Duration::from_secs(1);
        silent_master
            .left
            .insert(to_http_address(&slow).into_owned(), slow_skip_until);
        silent_master.left.insert(
            to_http_address(&down).into_owned(),
            now + Duration::from_secs(3600),
        );

        let target = down.clone();
        let run = tokio::spawn(async move {
            let (_shutdown_tx, mut shutdown_rx) = broadcast::channel(1);
            let mut leader_lost_at = None;
            let mut duplicate_retry_count = 0;
            heartbeat_once(
                &config,
                &state,
                &target,
                Duration::from_secs(5),
                &mut shutdown_rx,
                &mut leader_lost_at,
                &mut duplicate_retry_count,
                &mut silent_master,
            )
            .await
        });
        release_once_skip_is_over(&gate, slow_skip_until).await;
        run.await.unwrap();
        assert_ne!(
            watched.current_master().await,
            down,
            "a master still skipped once the other master's skip ran out during the lookup was published"
        );
    }

    // A master asked because every master was skipped, and skipped again
    // once another master's skip runs out during the lookup, is not asked any
    // more: it would only use up the time left. Mirrors Go's
    // TestHeartbeatDoesNotAskAMasterSkippedAgainDuringTheLookup.
    #[tokio::test]
    async fn test_heartbeat_does_not_ask_a_master_skipped_again_during_the_lookup() {
        // Never accepted: a lookup there waits out its whole share.
        let unresponsive = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = unresponsive.local_addr().unwrap().port();
        let unresponsive_addr = format!("127.0.0.1:{}.{}", port, port);
        let (slow, gate) = start_gated_naming_follower(&unresponsive_addr).await;
        let mut config = test_config();
        config.master_addresses = vec![slow.clone(), unresponsive_addr.clone()];
        let temp_dir = tempfile::tempdir().unwrap();
        let state = test_state_with_store(reporting_store(temp_dir.path().to_str().unwrap(), 0));
        let mut silent_master = SilentMasterSkip::new(Duration::from_secs(3600));
        let now = tokio::time::Instant::now();
        let slow_skip_until = now + Duration::from_secs(1);
        silent_master
            .left
            .insert(to_http_address(&slow).into_owned(), slow_skip_until);
        silent_master.left.insert(
            to_http_address(&unresponsive_addr).into_owned(),
            now + Duration::from_secs(3600),
        );

        let lookup = tokio::spawn(async move {
            leader_other_than(&config, &state, &silent_master, "", Duration::from_secs(10)).await
        });
        release_once_skip_is_over(&gate, slow_skip_until).await;
        tokio::time::timeout(Duration::from_secs(2), lookup)
            .await
            .expect("the lookup went on to ask the master skipped again during it")
            .unwrap();
        drop(unresponsive);
    }

    // Each master left for silence keeps its own skip: when a second one goes
    // silent, a follower that still names the first does not lead back to
    // it. With every master left for silence, none is skipped. Mirrors Go's
    // TestHeartbeatKeepsSkippingASilentMasterWhenAnotherGoesSilent.
    #[tokio::test]
    async fn test_heartbeat_keeps_skipping_a_silent_master_when_another_goes_silent() {
        let first = "first.example.com:9333.19333".to_string();
        let second = "second.example.com:9333.19333".to_string();
        let successor = "successor.example.com:9333.19333".to_string();
        let (stale, _) = start_naming_follower(&first).await;
        let (knowing, _) = start_naming_follower(&successor).await;
        let mut config = test_config();
        config.master_addresses = vec![
            first.clone(),
            second.clone(),
            stale.clone(),
            knowing.clone(),
        ];
        let temp_dir = tempfile::tempdir().unwrap();
        let state = test_state_with_store(reporting_store(temp_dir.path().to_str().unwrap(), 0));
        let mut silent_master = SilentMasterSkip::new(Duration::from_secs(3600));

        silent_master.left(&first);
        silent_master.left(&second);
        assert!(
            silent_master.skips(&config.master_addresses, &first),
            "the first master left for silence is no longer skipped once a second one went silent"
        );
        let named =
            ask_about_silent_master(&config, &state, &silent_master, Duration::from_secs(1)).await;
        assert_eq!(named.as_deref(), Some(successor.as_str()));

        silent_master.left(&stale);
        silent_master.left(&knowing);
        for master in &config.master_addresses {
            assert!(
                !silent_master.skips(&config.master_addresses, master),
                "with every master left for silence, {} is still skipped",
                master
            );
        }
    }

    // A slow handler is not a silent master: the reader goes on reading the
    // stream while do_heartbeat is still busy with an earlier answer.
    #[tokio::test]
    async fn test_read_answers_does_not_time_a_slow_handler() {
        let master = start_silent_master(Silent::Pulses {
            period_ms: 100,
            pulses: None,
        })
        .await;
        let channel = connect_channel(&to_grpc_address(&master), None, GrpcDialOptions::long())
            .await
            .unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        tx.send(master_pb::Heartbeat::default()).await.unwrap();
        let stream = master_client(channel)
            .send_heartbeat(tokio_stream::wrappers::ReceiverStream::new(rx))
            .await
            .unwrap()
            .into_inner();
        let (answers_tx, mut answers) = tokio::sync::mpsc::unbounded_channel();
        let (silenced_tx, _silenced) = tokio::sync::watch::channel(None);
        let first_answer = Duration::from_millis(300);
        let _reader = AbortOnDrop(tokio::spawn(read_answers(
            stream,
            (tokio::time::Instant::now() + first_answer, first_answer),
            Arc::new(AtomicBool::new(false)),
            answers_tx,
            silenced_tx,
        )));
        for _ in 0..4 {
            match answers.recv().await {
                Some(Answer::Response(_)) => {}
                Some(Answer::Silent(after)) => {
                    panic!("a slow handler passed for a master silent for {:?}", after)
                }
                Some(Answer::Failed(e)) => panic!("the stream failed: {}", e),
                Some(Answer::Closed) | None => panic!("the stream ended"),
            }
            // Longer than three of the master's pulse periods.
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    // The stream ends once the reader finds the master silent, so a heartbeat
    // can fail to queue just then: that is the silence too, not a stream the
    // master closed, whichever of the two the select sees first.
    #[tokio::test]
    async fn test_queue_heartbeat_reports_the_silence_when_the_queue_closes_with_it() {
        let temp_dir = tempfile::tempdir().unwrap();
        let state = test_state_with_store(reporting_store(temp_dir.path().to_str().unwrap(), 0));
        let (silenced_tx, mut silenced) = tokio::sync::watch::channel(None);
        silenced_tx.send(Some(Duration::from_millis(300))).unwrap();
        for _ in 0..64 {
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            drop(rx);
            match queue_heartbeat(
                &tx,
                master_pb::Heartbeat::default(),
                &state,
                &mut silenced,
                "master:9333",
            )
            .await
            {
                Some(Err(e)) => assert!(e.to_string().contains(MASTER_SILENT_MESSAGE), "{}", e),
                other => panic!(
                    "want the silence, the heartbeat ended with {:?}",
                    other.map(|r| r.map_err(|e| e.to_string()))
                ),
            }
        }
    }

    // Once the silence is recorded, a heartbeat is not queued on the stream
    // even when the queue has room, whichever of the two the select sees
    // first.
    #[tokio::test]
    async fn test_queue_heartbeat_queues_nothing_once_the_silence_is_recorded() {
        let temp_dir = tempfile::tempdir().unwrap();
        let state = test_state_with_store(reporting_store(temp_dir.path().to_str().unwrap(), 0));
        let (silenced_tx, mut silenced) = tokio::sync::watch::channel(None);
        silenced_tx.send(Some(Duration::from_millis(300))).unwrap();
        for _ in 0..64 {
            let (tx, mut rx) = tokio::sync::mpsc::channel(1);
            match queue_heartbeat(
                &tx,
                master_pb::Heartbeat::default(),
                &state,
                &mut silenced,
                "master:9333",
            )
            .await
            {
                Some(Err(e)) => assert!(e.to_string().contains(MASTER_SILENT_MESSAGE), "{}", e),
                other => panic!(
                    "want the silence, the heartbeat ended with {:?}",
                    other.map(|r| r.map_err(|e| e.to_string()))
                ),
            }
            assert!(
                rx.try_recv().is_err(),
                "a heartbeat was queued after the silence was recorded"
            );
        }
    }

    // A stream the master no longer reads does not hold up the shutdown: the
    // deregistration heartbeat is given up once the master takes no heartbeat
    // for the time it is given.
    #[tokio::test]
    async fn test_deregister_heartbeat_gives_up_on_a_queue_the_master_does_not_drain() {
        let state = test_state_with_store(Store::new(NeedleMapKind::InMemory));
        let (tx, _queued) = tokio::sync::mpsc::channel(1);
        tx.send(master_pb::Heartbeat::default()).await.unwrap();

        tokio::time::timeout(
            Duration::from_secs(2),
            send_deregister_heartbeat(&test_config(), &state, &tx, Duration::from_millis(200)),
        )
        .await
        .expect("the deregistration heartbeat held up the shutdown behind a full queue");
    }

    // A heartbeat that cannot be queued, the master no longer reading the
    // stream, still ends once the master falls silent, also when it pulsed
    // more than once after the loop last took an answer: the reader does not
    // wait for the loop, so it goes on timing the stream.
    #[tokio::test]
    async fn test_queue_heartbeat_gives_up_on_a_master_that_pulsed_before_going_silent() {
        let master = start_silent_master(Silent::Pulses {
            period_ms: 100,
            pulses: Some(3),
        })
        .await;
        let channel = connect_channel(&to_grpc_address(&master), None, GrpcDialOptions::long())
            .await
            .unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        tx.send(master_pb::Heartbeat::default()).await.unwrap();
        let stream = master_client(channel)
            .send_heartbeat(tokio_stream::wrappers::ReceiverStream::new(rx))
            .await
            .unwrap()
            .into_inner();
        // Kept, but not read from, as by a loop waiting to queue a heartbeat.
        let (answers_tx, _answers) = tokio::sync::mpsc::unbounded_channel();
        let (silenced_tx, mut silenced) = tokio::sync::watch::channel(None);
        let first_answer = Duration::from_millis(300);
        let _reader = AbortOnDrop(tokio::spawn(read_answers(
            stream,
            (tokio::time::Instant::now() + first_answer, first_answer),
            Arc::new(AtomicBool::new(false)),
            answers_tx,
            silenced_tx,
        )));
        let temp_dir = tempfile::tempdir().unwrap();
        let state = test_state_with_store(reporting_store(temp_dir.path().to_str().unwrap(), 0));
        let (full, _queued) = tokio::sync::mpsc::channel(1);
        full.send(master_pb::Heartbeat::default()).await.unwrap();

        let ended = tokio::time::timeout(
            Duration::from_secs(3),
            queue_heartbeat(
                &full,
                master_pb::Heartbeat::default(),
                &state,
                &mut silenced,
                &master,
            ),
        )
        .await;
        match ended {
            Ok(Some(Err(e))) => assert!(e.to_string().contains(MASTER_SILENT_MESSAGE), "{}", e),
            Ok(other) => panic!(
                "want a silent master, the heartbeat ended with {:?}",
                other.map(|r| r.map_err(|e| e.to_string()))
            ),
            Err(_) => {
                panic!("the heartbeat still waited to be queued long after the master went silent")
            }
        }
    }

    // Any master answers the first heartbeat at once: one that takes the
    // stream and sends nothing, a master stopped just after it came up, is
    // left once three of the server's pulses pass. Mirrors Go's
    // TestHeartbeatLeavesAMasterThatNeverAnswers.
    #[tokio::test]
    async fn test_heartbeat_leaves_a_master_that_never_answers() {
        let (ended, _) = heartbeat_to_silent_master(
            Silent::Mute,
            Duration::from_millis(100),
            Duration::from_secs(5),
        )
        .await;
        match ended {
            Some(Err(e)) => assert!(e.contains(MASTER_SILENT_MESSAGE), "{}", e),
            other => panic!("want a silent master, the stream ended with {:?}", other),
        }
    }

    // The pass only reads the store, so it must not shut out the readers that
    // serve traffic while it stats every volume.
    #[tokio::test]
    async fn test_heartbeat_collection_leaves_the_store_readable() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut store = reporting_store(temp_dir.path().to_str().unwrap(), 2);
        store.id = "heartbeat-read-phase-park".to_string();
        let state = test_state_with_store(store);

        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        read_phase_hook::arm(
            read_phase_hook::Point::VolumePass,
            "heartbeat-read-phase-park",
            entered_tx,
            release_rx,
        );
        let collection = {
            let state = state.clone();
            tokio::spawn(async move {
                off_runtime(&test_config(), &state, collect_heartbeat_with_snapshot).await
            })
        };
        tokio::time::timeout(Duration::from_secs(10), entered_rx)
            .await
            .expect("the pass never reached its read phase")
            .unwrap();

        let readable = state.store.try_read().is_ok();
        drop(release_tx);
        let (heartbeat, volumes) = collection.await.unwrap().unwrap();

        assert!(readable, "a parked heartbeat pass shut out store readers");
        assert_eq!(heartbeat.volumes.len(), 2);
        assert_eq!(volumes.len(), 2);
    }

    /// Holds the store write lock on another thread until `release` is
    /// dropped, or for 3s so a parked runtime fails the test instead of
    /// hanging it. The flag turns true just before the lock is let go.
    fn hold_store_write_lock(
        state: &Arc<VolumeServerState>,
    ) -> (
        std::sync::mpsc::Sender<()>,
        Arc<std::sync::atomic::AtomicBool>,
        std::thread::JoinHandle<()>,
    ) {
        let (held_tx, held_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writer = {
            let (state, released) = (state.clone(), released.clone());
            std::thread::spawn(move || {
                let guard = state.store.write().unwrap();
                held_tx.send(()).unwrap();
                let _ = release_rx.recv_timeout(Duration::from_secs(3));
                released.store(true, Ordering::SeqCst);
                drop(guard);
            })
        };
        held_rx.recv().unwrap();
        (release_tx, released, writer)
    }

    // The heartbeat task shares a worker with other tasks; on this
    // single-threaded runtime, a pass that waits for the store on the worker
    // stops everything else until the writer lets go.
    #[tokio::test]
    async fn test_ec_tick_pass_waits_for_the_store_off_the_runtime() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_str().unwrap();
        let mut store = reporting_store(dir, 0);
        std::fs::write(format!("{}/ec_tick_off_runtime_41.ec00", dir), b"shard").unwrap();
        std::fs::write(format!("{}/ec_tick_off_runtime_41.ecx", dir), [0u8; 16]).unwrap();
        store.locations[0]
            .mount_ec_shards(VolumeId(41), "ec_tick_off_runtime", &[0], "")
            .unwrap();
        let state = test_state_with_store(store);

        let (release, released, writer) = hold_store_write_lock(&state);
        let pass = {
            let state = state.clone();
            tokio::spawn(async move { ec_tick_pass(&test_config(), &state).await })
        };
        tokio::time::sleep(Duration::from_millis(100)).await;
        let ran_while_held = !released.load(Ordering::SeqCst);
        drop(release);
        writer.join().unwrap();
        let (heartbeat, shards) = pass.await.unwrap().unwrap();

        assert!(
            ran_while_held,
            "the EC pass parked the runtime on the store lock"
        );
        assert_eq!(heartbeat.ec_shards.len(), 1);
        assert_eq!(shards.len(), 1);
    }

    static STALLED_CHECK_STARTED: AtomicBool = AtomicBool::new(false);
    static STALLED_CHECK_RELEASED: AtomicBool = AtomicBool::new(false);

    fn stalled_ec_shard_check(_: &[EcShardDiskCheck]) {
        STALLED_CHECK_STARTED.store(true, Ordering::SeqCst);
        while !STALLED_CHECK_RELEASED.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    // A disk check stuck on a hung disk holds no store guard: a writer gets
    // the store, the tick still reports, and no second check starts.
    #[tokio::test]
    async fn test_ec_tick_pass_runs_past_a_stalled_disk_check() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_str().unwrap();
        let mut store = reporting_store(dir, 0);
        std::fs::write(format!("{}/ec_tick_stalled_check_43.ec00", dir), b"shard").unwrap();
        std::fs::write(format!("{}/ec_tick_stalled_check_43.ecx", dir), [0u8; 16]).unwrap();
        store.locations[0]
            .mount_ec_shards(VolumeId(43), "ec_tick_stalled_check", &[0], "")
            .unwrap();
        let state = test_state_with_store(store);

        while !start_ec_shard_check(&state, stalled_ec_shard_check) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        while !STALLED_CHECK_STARTED.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        let (wrote_tx, wrote_rx) = std::sync::mpsc::channel();
        {
            let state = state.clone();
            std::thread::spawn(move || {
                drop(state.store.write().unwrap());
                let _ = wrote_tx.send(());
            });
        }
        wrote_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("the stalled disk check kept the store guard");
        let (heartbeat, shards) = tokio::time::timeout(
            Duration::from_secs(10),
            ec_tick_pass(&test_config(), &state),
        )
        .await
        .expect("the EC tick waited for the stalled disk check")
        .unwrap();
        let still_one_check = EC_SHARD_CHECK_RUNNING.load(Ordering::SeqCst);
        STALLED_CHECK_RELEASED.store(true, Ordering::SeqCst);

        assert_eq!(heartbeat.ec_shards.len(), 1);
        assert_eq!(shards.len(), 1);
        assert!(
            still_one_check,
            "a second disk check ran beside the stalled one"
        );
        tokio::time::timeout(Duration::from_secs(10), async {
            while EC_SHARD_CHECK_RUNNING.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the released check did not finish");
    }

    #[tokio::test]
    async fn test_volume_max_adjustment_waits_for_the_store_off_the_runtime() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut store = reporting_store(temp_dir.path().to_str().unwrap(), 1);
        // Auto-sized, so the adjustment stats the disk and the volume.
        store.locations[0].original_max_volume_count = 0;
        store.locations[0]
            .max_volume_count
            .store(0, Ordering::Relaxed);
        store
            .volume_size_limit
            .store(1024 * 1024, Ordering::Relaxed);
        let state = test_state_with_store(store);

        let (release, released, writer) = hold_store_write_lock(&state);
        let adjust = {
            let state = state.clone();
            tokio::spawn(async move { maybe_adjust_volume_max(&test_config(), &state).await })
        };
        tokio::time::sleep(Duration::from_millis(100)).await;
        let ran_while_held = !released.load(Ordering::SeqCst);
        drop(release);
        writer.join().unwrap();
        let changed = adjust.await.unwrap().unwrap();

        assert!(
            ran_while_held,
            "the adjustment parked the runtime on the store lock"
        );
        assert!(changed);
        assert!(
            state.store.read().unwrap().locations[0]
                .max_volume_count
                .load(Ordering::Relaxed)
                >= 1
        );
    }

    #[tokio::test]
    async fn test_volume_options_wait_for_the_store_off_the_runtime() {
        let state = test_state_with_store(Store::new(NeedleMapKind::InMemory));
        state
            .store
            .read()
            .unwrap()
            .volume_size_limit
            .store(1024, Ordering::Relaxed);
        let hb_resp = master_pb::HeartbeatResponse {
            volume_size_limit: 2048,
            preallocate: true,
            ..Default::default()
        };

        let (release, released, writer) = hold_store_write_lock(&state);
        let apply = {
            let state = state.clone();
            tokio::spawn(async move { volume_options_pass(&test_config(), &state, &hb_resp).await })
        };
        tokio::time::sleep(Duration::from_millis(100)).await;
        let ran_while_held = !released.load(Ordering::SeqCst);
        drop(release);
        writer.join().unwrap();
        let changed = apply.await.unwrap().unwrap();

        assert!(
            ran_while_held,
            "applying volume options parked the runtime on the store lock"
        );
        assert!(changed);
        let store = state.store.read().unwrap();
        assert!(store.get_preallocate());
        assert_eq!(store.volume_size_limit.load(Ordering::Relaxed), 2048);
    }

    // The writer arrives between the volume snapshot and the EC read.
    #[tokio::test]
    async fn test_state_notification_waits_for_the_store_off_the_runtime() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_str().unwrap();
        let mut store = reporting_store(dir, 1);
        store.id = "notify-off-runtime".to_string();
        let state = test_state_with_store(store);
        mount_test_ec_shard(&state, dir, "notify_off_runtime", 42);

        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel::<()>();
        read_phase_hook::arm(
            read_phase_hook::Point::BeforeNotifyEcRead,
            "notify-off-runtime",
            entered_tx,
            resume_rx,
        );
        let (held_tx, held_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writer = {
            let (state, released) = (state.clone(), released.clone());
            std::thread::spawn(move || {
                entered_rx.blocking_recv().unwrap();
                let guard = state.store.write().unwrap();
                drop(resume_tx);
                held_tx.send(()).unwrap();
                let _ = release_rx.recv_timeout(Duration::from_secs(3));
                released.store(true, Ordering::SeqCst);
                drop(guard);
            })
        };
        let pass = {
            let state = state.clone();
            tokio::spawn(async move { notify_pass(&test_config(), &state).await })
        };
        tokio::time::timeout(Duration::from_secs(10), held_rx)
            .await
            .expect("the notify pass never reached its EC read")
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let ran_while_held = !released.load(Ordering::SeqCst);
        drop(release_tx);
        writer.join().unwrap();
        let (volumes, shards) = pass.await.unwrap().unwrap();

        assert!(
            ran_while_held,
            "the notify pass parked the runtime on the store lock"
        );
        assert_eq!(volumes.len(), 1);
        assert_eq!(shards.len(), 1);
    }

    #[tokio::test]
    async fn test_deregister_heartbeat_waits_for_the_store_off_the_runtime() {
        let mut store = Store::new(NeedleMapKind::InMemory);
        store.id = "deregister-off-runtime".to_string();
        let state = test_state_with_store(store);
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);

        let (release, released, writer) = hold_store_write_lock(&state);
        let deregister = {
            let state = state.clone();
            tokio::spawn(async move {
                send_deregister_heartbeat(&test_config(), &state, &tx, Duration::from_secs(5)).await
            })
        };
        tokio::time::sleep(Duration::from_millis(100)).await;
        let ran_while_held = !released.load(Ordering::SeqCst);
        drop(release);
        writer.join().unwrap();
        deregister.await.unwrap();
        let heartbeat = rx.recv().await.unwrap();

        assert!(
            ran_while_held,
            "the deregistration heartbeat parked the runtime on the store lock"
        );
        assert_eq!(heartbeat.id, "deregister-off-runtime");
        assert!(heartbeat.has_no_volumes && heartbeat.has_no_ec_shards);
    }

    // What the read pass decided on can go stale before the write lock is
    // taken: each action must re-check its target, not act on whatever now
    // holds the id.
    #[test]
    fn test_volume_actions_skip_volumes_changed_since_the_read_pass() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_str().unwrap();

        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                dir,
                8,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();
        store.volume_size_limit.store(1, Ordering::Relaxed);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        for id in [61, 62, 63] {
            store
                .add_volume(
                    VolumeId(id),
                    DiskType::HardDrive,
                    &VolumeSpec {
                        collection: "stale_action_case",
                        ttl: Some(crate::storage::needle::ttl::TTL::read("20m").unwrap()),
                        ..Default::default()
                    },
                )
                .unwrap();
            let (_, volume) = store.find_volume(VolumeId(id)).unwrap();
            volume.set_last_io_error_for_test(None);
            volume.set_last_modified_ts_for_test(now.saturating_sub(60 * 60));
            std::fs::OpenOptions::new()
                .write(true)
                .open(volume.dat_path())
                .unwrap()
                .set_len((crate::storage::super_block::SUPER_BLOCK_SIZE + 1) as u64)
                .unwrap();
        }
        store
            .add_volume(
                VolumeId(64),
                DiskType::HardDrive,
                &VolumeSpec {
                    collection: "stale_action_case",
                    ..Default::default()
                },
            )
            .unwrap();
        let (_, volume) = store.find_volume(VolumeId(64)).unwrap();
        volume.set_last_io_error_for_test(Some("input/output error"));

        let (heartbeat, _, actions) =
            build_heartbeat_with_ec_status(&test_config(), &store, Vec::new(), true, true);
        assert!(heartbeat.volumes.is_empty());
        assert_eq!(actions.delete_expired.len(), 3);
        assert_eq!(actions.quarantine, vec![(0, VolumeId(64))]);

        // Between the phases: 61 is deleted by someone else, 62 and 64 are
        // replaced by fresh copies under the same ids; 63 is left alone.
        store
            .delete_volume(VolumeId(61), false, false, false)
            .unwrap();
        for id in [62, 64] {
            store
                .delete_volume(VolumeId(id), false, false, false)
                .unwrap();
            store
                .add_volume(
                    VolumeId(id),
                    DiskType::HardDrive,
                    &VolumeSpec {
                        collection: "stale_action_case",
                        ..Default::default()
                    },
                )
                .unwrap();
        }

        apply_volume_actions_to(&mut store, actions);

        assert!(!store.has_volume(VolumeId(61)));
        assert!(store.has_volume(VolumeId(62)), "a fresh copy was deleted");
        assert!(
            !store.has_volume(VolumeId(63)),
            "the expired volume survived"
        );
        let (_, fresh) = store.find_volume(VolumeId(64)).unwrap();
        assert!(
            !fresh.is_no_write_or_delete(),
            "a fresh copy was quarantined"
        );
    }

    // The recheck runs under the store write lock inside the heartbeat, so a
    // TTL volume that comes due mid-commit must not wait out the reload.
    #[test]
    fn test_expiry_recheck_does_not_wait_for_a_commit() {
        use crate::storage::needle::needle::Needle;
        use crate::storage::types::{Cookie, NeedleId};
        use std::sync::Mutex;
        use std::sync::mpsc::channel;
        use std::time::Duration;

        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_str().unwrap();
        let vid = VolumeId(1366);
        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                dir,
                8,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();
        store.volume_size_limit.store(1, Ordering::Relaxed);
        store
            .add_volume(
                vid,
                DiskType::HardDrive,
                &VolumeSpec {
                    ttl: Some(crate::storage::needle::ttl::TTL::read("20m").unwrap()),
                    ..Default::default()
                },
            )
            .unwrap();
        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(1),
            data_size: 4,
            data: b"live".to_vec(),
            ..Needle::default()
        };
        store.write_volume_needle(vid, &mut n, true).unwrap();
        store.compact_volume(vid, 0, 0, |_| true).unwrap();
        let (_, vol) = store.find_volume(vid).unwrap();
        vol.set_last_modified_ts_for_test(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs()
                .saturating_sub(30 * 60),
        );

        let (entered, in_window) = channel();
        let (release, released) = channel::<()>();
        let (entered, released) = (Mutex::new(entered), Mutex::new(released));
        let _hook = crate::storage::volume::commit_swap_hook::register(vid, move || {
            entered.lock().unwrap().send(()).unwrap();
            released.lock().unwrap().recv().unwrap();
        });
        let committing = vol.clone();
        let commit = std::thread::spawn(move || {
            let claim = committing.claim_compaction()?;
            let _sync_guard = committing.data_file_sync_lock().lock().unwrap();
            let _lease = committing.instance().write_lock();
            committing.commit_compact_held(&claim)
        });
        in_window
            .recv_timeout(Duration::from_secs(10))
            .expect("the commit never reached its swap window");
        let reload = vol.io_write_for_test();

        let (applied, done) = channel();
        let recheck = std::thread::spawn(move || {
            apply_volume_actions_to(
                &mut store,
                VolumeActions {
                    delete_expired: vec![(0, vid)],
                    ..Default::default()
                },
            );
            let _ = applied.send(());
            store
        });
        let waited = done.recv_timeout(Duration::from_secs(5)).is_err();
        drop(reload);
        release.send(()).unwrap();
        commit.join().unwrap().unwrap();
        let store = recheck.join().unwrap();
        assert!(!waited, "the expiry recheck waited for the commit");
        assert!(store.has_volume(vid), "the volume was deleted mid-commit");
    }

    // The heartbeat reads every writable volume in turn, twice per pulse:
    // its footprint for the volume count, then its status. A write holding
    // one volume for seconds must not hold up the pass past the master's
    // timeout once that volume has been read before.
    #[test]
    fn test_heartbeat_does_not_wait_for_a_write_in_progress() {
        use crate::storage::needle::needle::Needle;
        use crate::storage::types::{Cookie, NeedleId};
        use std::sync::mpsc::channel;
        use std::time::Duration;

        const LIMIT: u64 = 1 << 30;
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_str().unwrap();
        let vid = VolumeId(1368);
        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                dir,
                8,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();
        store.volume_size_limit.store(LIMIT, Ordering::Relaxed);
        store
            .add_volume(vid, DiskType::HardDrive, &VolumeSpec::default())
            .unwrap();
        for id in 1..=3 {
            let mut n = Needle {
                id: NeedleId(id),
                cookie: Cookie(1),
                data_size: 4,
                data: b"live".to_vec(),
                ..Needle::default()
            };
            store.write_volume_needle(vid, &mut n, true).unwrap();
        }
        let idle = store.locations[0].unused_space(LIMIT);
        build_heartbeat(&test_config(), &mut store);

        let (_, vol) = store.find_volume(vid).unwrap();
        let (unused, volumes) = std::thread::scope(|scope| {
            let write = vol.io_write_for_test();
            let (reported, during) = channel();
            let store = &store;
            scope.spawn(move || {
                let unused = store.locations[0].unused_space(LIMIT);
                let (_, volumes, _) =
                    build_heartbeat_with_ec_status(&test_config(), store, Vec::new(), true, false);
                let _ = reported.send((unused, volumes));
            });
            let during = during.recv_timeout(Duration::from_secs(5));
            drop(write);
            during.expect("the heartbeat waited for the write in progress")
        });
        assert_eq!(unused, idle);
        assert_eq!(volumes.len(), 1);
        assert_eq!(volumes[0].file_count, 3);
    }

    // The vacuum-commit RPC takes the sync lock and then waits out leased
    // readers before it marks the volume compacting; an expiry deletion in
    // that window must not wait for it under the store write lock.
    #[test]
    fn test_expiry_deletion_does_not_wait_for_a_commit_waiting_on_readers() {
        use crate::storage::needle::needle::Needle;
        use crate::storage::types::{Cookie, NeedleId};
        use std::sync::mpsc::channel;
        use std::time::Duration;

        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_str().unwrap();
        let vid = VolumeId(1367);
        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                dir,
                8,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();
        store.volume_size_limit.store(1, Ordering::Relaxed);
        store
            .add_volume(
                vid,
                DiskType::HardDrive,
                &VolumeSpec {
                    ttl: Some(crate::storage::needle::ttl::TTL::read("20m").unwrap()),
                    ..Default::default()
                },
            )
            .unwrap();
        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(1),
            data_size: 4,
            data: b"live".to_vec(),
            ..Needle::default()
        };
        store.write_volume_needle(vid, &mut n, true).unwrap();
        store.compact_volume(vid, 0, 0, |_| true).unwrap();
        let (_, vol) = store.find_volume(vid).unwrap();
        vol.set_last_modified_ts_for_test(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs()
                .saturating_sub(30 * 60),
        );

        let reader = vol.instance().read_lock();
        let committing = vol.clone();
        let commit = std::thread::spawn(move || {
            let claim = committing.claim_compaction()?;
            let _sync_guard = committing.data_file_sync_lock().lock().unwrap();
            let _lease = committing.instance().write_lock();
            committing.commit_compact_held(&claim)
        });
        while vol.data_file_sync_lock().try_lock().is_ok() {
            std::thread::sleep(Duration::from_millis(1));
        }

        let (applied, done) = channel();
        let recheck = std::thread::spawn(move || {
            apply_volume_actions_to(
                &mut store,
                VolumeActions {
                    delete_expired: vec![(0, vid)],
                    ..Default::default()
                },
            );
            let _ = applied.send(());
            store
        });
        let waited = done.recv_timeout(Duration::from_secs(5)).is_err();
        drop(reader);
        commit.join().unwrap().unwrap();
        let store = recheck.join().unwrap();
        assert!(!waited, "the expiry deletion waited for the commit");
        assert!(store.has_volume(vid), "the volume was deleted mid-commit");
    }

    // The read pass picks the volumes it deletes for expiry from the status
    // last read, which does not wait for a write in progress, and that write
    // renews the volume's TTL only once it is done. A volume picked while a
    // write holds it is kept for that pulse, without the delete waiting for
    // the write under the store's write lock, and a write that lands before
    // the next delete keeps it for good: the client was told the write
    // succeeded.
    #[test]
    fn test_expired_volume_written_during_the_heartbeat_is_kept() {
        use crate::storage::needle::needle::Needle;
        use crate::storage::types::{Cookie, NeedleId};
        use std::sync::mpsc::channel;
        use std::time::Duration;

        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_str().unwrap();
        let vid = VolumeId(1369);
        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                dir,
                8,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();
        store.volume_size_limit.store(1, Ordering::Relaxed);
        store
            .add_volume(
                vid,
                DiskType::HardDrive,
                &VolumeSpec {
                    ttl: Some(crate::storage::needle::ttl::TTL::read("20m").unwrap()),
                    ..Default::default()
                },
            )
            .unwrap();
        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(1),
            data_size: 4,
            data: b"live".to_vec(),
            ..Needle::default()
        };
        store.write_volume_needle(vid, &mut n, true).unwrap();
        let (_, vol) = store.find_volume(vid).unwrap();
        let vol = vol.clone();
        vol.collect_status();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        vol.set_last_modified_ts_for_test(now.saturating_sub(30 * 60));

        // A write in progress: what a write holds while it appends. The read
        // pass reports the volume and leaves it alone.
        let sync = vol.sync_lock_for_test();
        let write = vol.io_write_for_test();
        let (hb, _, actions) =
            build_heartbeat_with_ec_status(&test_config(), &store, Vec::new(), true, false);
        assert!(
            hb.volumes.iter().any(|v| v.id == vid.0),
            "the volume a write holds was not reported"
        );
        assert!(
            actions.delete_expired.is_empty(),
            "the read pass picked the volume a write holds"
        );

        // A delete picked from a status read before the write, applied while
        // the write is in progress, neither waits nor deletes.
        let (applied, done) = channel();
        let delete = std::thread::spawn(move || {
            apply_volume_actions_to(
                &mut store,
                VolumeActions {
                    delete_expired: vec![(0, vid)],
                    ..Default::default()
                },
            );
            let _ = applied.send(());
            store
        });
        let waited = done.recv_timeout(Duration::from_secs(5)).is_err();
        // The write lands, renewing the volume's TTL as finish_write does,
        // before the next pulse.
        vol.set_last_modified_ts_for_test(now);
        drop(write);
        drop(sync);
        let mut store = delete.join().unwrap();
        assert!(!waited, "the delete waited for the write in progress");
        assert!(store.has_volume(vid), "the volume was deleted mid-write");
        assert!(!vol.is_compacting(), "the delete kept the volume claimed");

        // A delete that still goes by the earlier status checks the volume
        // live.
        apply_volume_actions_to(
            &mut store,
            VolumeActions {
                delete_expired: vec![(0, vid)],
                ..Default::default()
            },
        );
        assert!(store.has_volume(vid), "the written volume was deleted");
        assert!(!vol.is_closed(), "the written volume was closed");
        assert!(
            std::path::Path::new(&vol.file_name(".dat")).exists(),
            "the written volume's .dat was removed"
        );
    }

    // An expired TTL volume a write holds is reported, both before and after
    // its removal delay, and while a durable write's fsync runs without `io`:
    // the write renews its modified time only once it is done. Mirrors Go's
    // TestExpiredVolumeBeingWrittenIsReported.
    #[test]
    fn test_expired_volume_being_written_is_reported() {
        use crate::storage::needle::needle::Needle;
        use crate::storage::types::{Cookie, NeedleId};

        for (name, minutes_ago, holds_io) in [
            ("within the removal delay", 21u64, true),
            ("past it", 60, true),
            ("during the fsync", 60, false),
        ] {
            let temp_dir = tempfile::tempdir().unwrap();
            let dir = temp_dir.path().to_str().unwrap();
            let vid = VolumeId(1370);
            let mut store = Store::new(NeedleMapKind::InMemory);
            store
                .add_location(
                    dir,
                    dir,
                    8,
                    DiskType::HardDrive,
                    MinFreeSpace::Percent(1.0),
                    Vec::new(),
                )
                .unwrap();
            store.volume_size_limit.store(1, Ordering::Relaxed);
            store
                .add_volume(
                    vid,
                    DiskType::HardDrive,
                    &VolumeSpec {
                        ttl: Some(crate::storage::needle::ttl::TTL::read("20m").unwrap()),
                        ..Default::default()
                    },
                )
                .unwrap();
            let mut n = Needle {
                id: NeedleId(1),
                cookie: Cookie(1),
                data_size: 4,
                data: b"live".to_vec(),
                ..Needle::default()
            };
            store.write_volume_needle(vid, &mut n, true).unwrap();
            let (_, vol) = store.find_volume(vid).unwrap();
            let vol = vol.clone();
            vol.collect_status();
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
            vol.set_last_modified_ts_for_test(now.saturating_sub(minutes_ago * 60));

            let sync = vol.sync_lock_for_test();
            let write = holds_io.then(|| vol.io_write_for_test());
            let (hb, _, actions) =
                build_heartbeat_with_ec_status(&test_config(), &store, Vec::new(), true, false);
            drop(write);
            drop(sync);
            assert!(
                hb.volumes.iter().any(|v| v.id == vid.0),
                "{name}: the expired volume a write holds was not reported"
            );
            assert!(
                actions.delete_expired.is_empty(),
                "{name}: the expired volume a write holds was picked for deletion"
            );
            apply_volume_actions_to(&mut store, actions);
            assert!(store.has_volume(vid), "{name}: the volume was removed");
        }
    }

    // The commit-start status keeps the volume reported while a commit runs,
    // so the missing-.dat check must not drop it in the gap of a Windows swap.
    #[test]
    fn test_compacting_volume_is_not_taken_for_phantom() {
        use crate::storage::needle::needle::Needle;
        use crate::storage::types::{Cookie, NeedleId};

        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_str().unwrap();
        let vid = VolumeId(1368);
        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                dir,
                8,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();
        store
            .add_volume(vid, DiskType::HardDrive, &VolumeSpec::default())
            .unwrap();
        let mut n = Needle {
            id: NeedleId(1),
            cookie: Cookie(1),
            data_size: 4,
            data: b"live".to_vec(),
            ..Needle::default()
        };
        store.write_volume_needle(vid, &mut n, true).unwrap();
        let (_, vol) = store.find_volume(vid).unwrap();
        let dat = vol.file_name(".dat");
        let swapping = format!("{dat}.swapping");
        std::fs::rename(&dat, &swapping).unwrap();

        let claim = vol.claim_compaction().unwrap();
        let during = build_heartbeat(&test_config(), &mut store);
        drop(claim);
        let after = build_heartbeat(&test_config(), &mut store);
        std::fs::rename(&swapping, &dat).unwrap();
        assert_eq!(
            during.volumes.len(),
            1,
            "a compacting volume was dropped from the report"
        );
        assert!(
            after.volumes.is_empty(),
            "a volume whose .dat is missing was reported"
        );
    }

    // A shard mounted after the EC phase is held when the volume list is
    // taken; reporting "no EC shards" alongside it would clear it on the master.
    #[tokio::test]
    async fn test_ec_shard_mounted_after_the_ec_phase_is_not_reported_absent() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_str().unwrap();
        let mut store = reporting_store(dir, 1);
        store.id = "heartbeat-ec-mount-between-passes".to_string();
        let state = test_state_with_store(store);
        std::fs::write(format!("{}/ec_mount_race_73.ec00", dir), b"shard").unwrap();
        std::fs::write(format!("{}/ec_mount_race_73.ecx", dir), [0u8; 16]).unwrap();

        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        read_phase_hook::arm(
            read_phase_hook::Point::BeforeVolumePass,
            "heartbeat-ec-mount-between-passes",
            entered_tx,
            release_rx,
        );
        let collection = {
            let state = state.clone();
            tokio::spawn(async move {
                off_runtime(&test_config(), &state, collect_heartbeat_with_snapshot).await
            })
        };
        tokio::time::timeout(Duration::from_secs(10), entered_rx)
            .await
            .expect("the pass never finished its EC phase")
            .unwrap();

        state.store.write().unwrap().locations[0]
            .mount_ec_shards(VolumeId(73), "ec_mount_race", &[0], "")
            .unwrap();
        drop(release_tx);
        let (heartbeat, _) = collection.await.unwrap().unwrap();

        assert!(
            !heartbeat.has_no_ec_shards,
            "a mounted EC shard was reported absent"
        );
    }

    fn mount_test_ec_shard(state: &VolumeServerState, dir: &str, collection: &str, id: u32) {
        std::fs::write(format!("{}/{}_{}.ec00", dir, collection, id), b"shard").unwrap();
        std::fs::write(format!("{}/{}_{}.ecx", dir, collection, id), [0u8; 16]).unwrap();
        state.store.write().unwrap().locations[0]
            .mount_ec_shards(VolumeId(id), collection, &[0], "")
            .unwrap();
    }

    /// One pass of the loop's volume tick, then of its notify branch: the
    /// EC delta the notify branch would send.
    fn ec_delta_after_volume_tick(
        state: &Arc<VolumeServerState>,
        last_ec_shards: &mut HashMap<EcShardDeltaKey, master_pb::VolumeEcShardInformationMessage>,
    ) -> (
        master_pb::Heartbeat,
        Vec<master_pb::VolumeEcShardInformationMessage>,
        Vec<master_pb::VolumeEcShardInformationMessage>,
    ) {
        let (heartbeat, _) = collect_heartbeat_with_snapshot(&test_config(), state);
        forget_reported_ec_deletions(last_ec_shards, &heartbeat);
        let current = collect_ec_shard_delta_messages(&state.store.read().unwrap());
        let (new_ec_shards, deleted_ec_shards) =
            diff_ec_shard_delta_messages(last_ec_shards, &current);
        (heartbeat, new_ec_shards, deleted_ec_shards)
    }

    // A volume heartbeat carries no shard list, so a mount or unmount it
    // collects past must still go out as the notify branch's delta.
    #[test]
    fn test_ec_shard_change_before_a_volume_heartbeat_still_goes_out_as_a_delta() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_str().unwrap();
        let state = test_state_with_store(reporting_store(dir, 1));
        mount_test_ec_shard(&state, dir, "ec_delta_kept", 91);
        mount_test_ec_shard(&state, dir, "ec_delta_unmounted", 92);
        let mut last_ec_shards = collect_ec_shard_delta_messages(&state.store.read().unwrap());

        mount_test_ec_shard(&state, dir, "ec_delta_mounted", 93);
        state
            .store
            .write()
            .unwrap()
            .unmount_ec_shards(VolumeId(92), &[0]);
        let (heartbeat, new_ec_shards, deleted_ec_shards) =
            ec_delta_after_volume_tick(&state, &mut last_ec_shards);

        assert!(heartbeat.ec_shards.is_empty() && !heartbeat.has_no_ec_shards);
        assert_eq!(
            new_ec_shards.iter().map(|s| s.id).collect::<Vec<_>>(),
            vec![93],
            "a mount collected past by the volume heartbeat was never sent"
        );
        assert_eq!(
            deleted_ec_shards.iter().map(|s| s.id).collect::<Vec<_>>(),
            vec![92],
            "an unmount collected past by the volume heartbeat was never sent"
        );
    }

    // The volume heartbeat already told the master about the expired EC
    // volume it destroyed; the next delta must not repeat it.
    #[test]
    fn test_ec_volume_expired_by_a_volume_heartbeat_is_not_deleted_again() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_str().unwrap();
        let state = test_state_with_store(reporting_store(dir, 0));
        mount_test_ec_shard(&state, dir, "ec_delta_kept", 94);
        mount_test_ec_shard(&state, dir, "ec_delta_expired", 95);
        let mut last_ec_shards = collect_ec_shard_delta_messages(&state.store.read().unwrap());
        state
            .store
            .write()
            .unwrap()
            .find_ec_volume_mut(VolumeId(95))
            .unwrap()
            .expire_at_sec = 1;

        let (heartbeat, new_ec_shards, deleted_ec_shards) =
            ec_delta_after_volume_tick(&state, &mut last_ec_shards);

        assert_eq!(heartbeat.deleted_ec_shards.len(), 1);
        assert_eq!(heartbeat.deleted_ec_shards[0].id, 95);
        assert!(new_ec_shards.is_empty());
        assert!(
            deleted_ec_shards.is_empty(),
            "an expired EC volume was reported deleted twice"
        );
        assert_eq!(last_ec_shards.len(), 1);
    }

    // The volume heartbeat that quarantines an EC volume tells the master its
    // shards are gone, once; neither the next delta nor the next heartbeat
    // repeats it.
    #[test]
    fn test_ec_volume_quarantined_by_a_volume_heartbeat_is_reported_deleted_once() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_str().unwrap();
        let state = test_state_with_store(reporting_store(dir, 0));
        mount_test_ec_shard(&state, dir, "ec_delta_kept", 96);
        mount_test_ec_shard(&state, dir, "ec_delta_quarantined", 97);
        let mut last_ec_shards = collect_ec_shard_delta_messages(&state.store.read().unwrap());
        {
            let store = state.store.read().unwrap();
            let ec_vol = store.find_ec_volume(VolumeId(97)).unwrap();
            let eio = crate::storage::volume::media_error_for_test();
            for _ in 0..crate::storage::io_error::IO_ERROR_TOLERANCE {
                ec_vol.check_read_write_error(Some(&eio));
            }
        }

        let (heartbeat, new_ec_shards, deleted_ec_shards) =
            ec_delta_after_volume_tick(&state, &mut last_ec_shards);
        assert_eq!(
            heartbeat
                .deleted_ec_shards
                .iter()
                .map(|s| s.id)
                .collect::<Vec<_>>(),
            vec![97]
        );
        assert!(new_ec_shards.is_empty());
        assert!(
            deleted_ec_shards.is_empty(),
            "a quarantined EC volume was reported deleted twice"
        );

        let (heartbeat, _, _) = ec_delta_after_volume_tick(&state, &mut last_ec_shards);
        assert!(heartbeat.deleted_ec_shards.is_empty());
    }

    #[test]
    fn test_expired_ec_volume_gone_before_removal_is_not_reported_deleted() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_str().unwrap();

        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                dir,
                8,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();
        for id in [71, 72] {
            std::fs::write(format!("{}/stale_ec_case_{}.ec00", dir, id), b"expired").unwrap();
            std::fs::write(format!("{}/stale_ec_case_{}.ecx", dir, id), [0u8; 16]).unwrap();
            store.locations[0]
                .mount_ec_shards(VolumeId(id), "stale_ec_case", &[0], "")
                .unwrap();
            store
                .find_ec_volume_mut(VolumeId(id))
                .unwrap()
                .expire_at_sec = 1;
        }

        let (ec_shards, mut expired, _) = store.find_expired_ec_volumes();
        expired.sort();
        assert!(ec_shards.is_empty());
        assert_eq!(expired, vec![(0, VolumeId(71)), (0, VolumeId(72))]);

        // Between the phases: 71 is destroyed by someone else, 72 is remounted
        // without an expiry.
        store.remove_ec_volume(VolumeId(71)).unwrap().destroy();
        store.remove_ec_volume(VolumeId(72)).unwrap();
        store.locations[0]
            .mount_ec_shards(VolumeId(72), "stale_ec_case", &[0], "")
            .unwrap();
        let (deleted, still_held) = store.remove_expired_ec_volumes(expired);

        assert!(deleted.is_empty());
        assert_eq!(still_held.len(), 1);
        assert_eq!(still_held[0].id, 72);
        assert!(store.has_ec_volume(VolumeId(72)));
    }

    #[test]
    fn test_build_heartbeat_includes_remote_storage_name_and_key() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_str().unwrap();

        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                dir,
                8,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();
        store
            .add_volume(
                VolumeId(71),
                DiskType::HardDrive,
                &VolumeSpec {
                    collection: "remote_volume_case",
                    ..Default::default()
                },
            )
            .unwrap();
        let (_, volume) = store.find_volume(VolumeId(71)).unwrap();
        volume
            .update_remote_files(|files| {
                files.push(crate::storage::volume::PbRemoteFile {
                    backend_type: "s3".to_string(),
                    backend_id: "archive".to_string(),
                    key: "volumes/71.dat".to_string(),
                    ..Default::default()
                })
            })
            .unwrap();

        let heartbeat = build_heartbeat(&test_config(), &mut store);

        assert_eq!(heartbeat.volumes.len(), 1);
        assert_eq!(heartbeat.volumes[0].remote_storage_name, "s3.archive");
        assert_eq!(heartbeat.volumes[0].remote_storage_key, "volumes/71.dat");
    }

    // Not hermetic, and cannot be made so cheaply: `register_s3_backend` skips
    // a name that is already registered, so had another test put `s3` or
    // `s3.default` in the process-wide registry first, this would pass without
    // proving that this call registered anything. Removing them afterwards is
    // no better — unlike the tier tests' unique ids, the bare `s3` alias is the
    // production one. Nothing else in the tree registers those two names.
    #[test]
    fn test_apply_storage_backends_registers_s3_default_aliases() {
        // Do not call clear() on the global registry — other tests may be
        // running concurrently.  Just register our entries and verify them.

        apply_storage_backends(&[master_pb::StorageBackend {
            r#type: "s3".to_string(),
            id: "default".to_string(),
            properties: std::collections::HashMap::from([
                ("aws_access_key_id".to_string(), "access".to_string()),
                ("aws_secret_access_key".to_string(), "secret".to_string()),
                ("bucket".to_string(), "bucket-a".to_string()),
                ("region".to_string(), "us-west-2".to_string()),
                ("endpoint".to_string(), "http://127.0.0.1:8333".to_string()),
                ("storage_class".to_string(), "STANDARD".to_string()),
                ("force_path_style".to_string(), "false".to_string()),
            ]),
        }]);

        let registry = crate::remote_storage::s3_tier::global_s3_tier_registry()
            .read()
            .unwrap();
        assert!(registry.get("s3.default").is_some());
        assert!(registry.get("s3").is_some());
    }

    #[test]
    fn test_apply_storage_backends_ignores_unsupported_types() {
        // Do not call clear() on the global registry — other tests may be
        // running concurrently.

        apply_storage_backends(&[master_pb::StorageBackend {
            r#type: "rclone".to_string(),
            id: "default".to_string(),
            properties: std::collections::HashMap::new(),
        }]);

        // Only check that the unsupported type was not added to the global
        // registry.  Other tests may have their own entries present.
        let registry = crate::remote_storage::s3_tier::global_s3_tier_registry()
            .read()
            .unwrap();
        assert!(registry.get("rclone.default").is_none());
        assert!(registry.get("rclone").is_none());
    }

    #[test]
    fn test_apply_metrics_push_settings_updates_runtime_state() {
        let store = Store::new(NeedleMapKind::InMemory);
        let state = test_state_with_store(store);

        assert!(apply_metrics_push_settings(&state, "pushgateway:9091", 15,));
        {
            let runtime = state.metrics_runtime.read().unwrap();
            assert_eq!(runtime.push_gateway.address, "pushgateway:9091");
            assert_eq!(runtime.push_gateway.interval_seconds, 15);
        }

        assert!(!apply_metrics_push_settings(&state, "pushgateway:9091", 15,));
    }

    #[test]
    fn test_duplicate_uuid_retry_delay_matches_go_backoff() {
        assert_eq!(duplicate_uuid_retry_delay(0), Duration::from_secs(2));
        assert_eq!(duplicate_uuid_retry_delay(1), Duration::from_secs(4));
        assert_eq!(duplicate_uuid_retry_delay(2), Duration::from_secs(8));
    }

    #[test]
    fn test_duplicate_directories_maps_master_uuids_to_paths() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_str().unwrap();

        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                dir,
                1,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();

        let duplicate_dirs = duplicate_directories(
            &store,
            &[
                store.locations[0].directory_uuid.clone(),
                "missing-uuid".to_string(),
            ],
        );

        assert_eq!(duplicate_dirs, vec![dir.to_string()]);
    }

    #[test]
    fn test_apply_master_volume_options_updates_preallocate_and_size_limit() {
        let store = Store::new(NeedleMapKind::InMemory);
        store.volume_size_limit.store(1024, Ordering::Relaxed);

        let changed = apply_master_volume_options(
            &store,
            &master_pb::HeartbeatResponse {
                volume_size_limit: 2048,
                preallocate: true,
                ..Default::default()
            },
        );

        assert!(store.get_preallocate());
        assert_eq!(store.volume_size_limit.load(Ordering::Relaxed), 2048);
        assert!(changed);
    }

    #[test]
    fn test_diff_ec_shard_delta_messages_reports_mounts_and_unmounts() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_str().unwrap();

        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                dir,
                8,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();

        let previous = collect_ec_shard_delta_messages(&store);

        std::fs::write(format!("{}/ec_delta_case_81.ec00", dir), b"delta").unwrap();
        // An EC volume needs its .ecx to mount.
        std::fs::write(format!("{}/ec_delta_case_81.ecx", dir), [0u8; 16]).unwrap();
        store.locations[0]
            .mount_ec_shards(VolumeId(81), "ec_delta_case", &[0], "")
            .unwrap();
        let current = collect_ec_shard_delta_messages(&store);
        let (new_ec_shards, deleted_ec_shards) = diff_ec_shard_delta_messages(&previous, &current);

        assert_eq!(new_ec_shards.len(), 1);
        assert!(deleted_ec_shards.is_empty());
        assert_eq!(new_ec_shards[0].ec_index_bits, 1);
        assert_eq!(new_ec_shards[0].shard_sizes, vec![5]);

        let (new_after_delete, deleted_after_delete) =
            diff_ec_shard_delta_messages(&current, &HashMap::new());
        assert!(new_after_delete.is_empty());
        assert_eq!(deleted_after_delete.len(), 1);
        assert_eq!(deleted_after_delete[0].ec_index_bits, 1);
        assert_eq!(deleted_after_delete[0].shard_sizes, vec![0]);
    }

    #[test]
    fn test_diff_ec_shard_delta_messages_ignores_count_changes() {
        let key = (81, "ec_delta_case".to_string(), 0, 0);
        let previous = HashMap::from([(
            key.clone(),
            master_pb::VolumeEcShardInformationMessage {
                id: 81,
                collection: "ec_delta_case".to_string(),
                ec_index_bits: 1,
                shard_sizes: vec![5],
                file_count: 3,
                ..Default::default()
            },
        )]);

        let mut current = previous.clone();
        current.get_mut(&key).unwrap().file_count = 4;
        current.get_mut(&key).unwrap().delete_count = 1;
        let (new_ec_shards, deleted_ec_shards) = diff_ec_shard_delta_messages(&previous, &current);
        assert!(new_ec_shards.is_empty());
        assert!(deleted_ec_shards.is_empty());

        current.get_mut(&key).unwrap().shard_sizes = vec![6];
        let (new_ec_shards, _) = diff_ec_shard_delta_messages(&previous, &current);
        assert_eq!(new_ec_shards.len(), 1);
        assert_eq!(new_ec_shards[0].delete_count, 1);
    }

    /// Both EC emission paths report the counts the Go server's
    /// `EcVolume.FileAndDeleteCount` defines: file_count is every entry in the
    /// active .ecx (live and tombstoned alike), delete_count the needles this
    /// holder deleted.
    #[test]
    fn test_ec_shard_messages_carry_file_and_delete_counts() {
        use crate::storage::types::{NEEDLE_MAP_ENTRY_SIZE, Offset, Size, idx_entry_to_bytes};

        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_str().unwrap();

        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                dir,
                dir,
                8,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();

        std::fs::write(format!("{}/ec_counts_case_91.ec00", dir), b"shard").unwrap();
        let mut ecx = Vec::new();
        for (key, offset) in [(1u64, 8u32), (5, 200), (10, 500)] {
            let mut entry = [0u8; NEEDLE_MAP_ENTRY_SIZE];
            idx_entry_to_bytes(
                &mut entry,
                NeedleId(key),
                Offset::from_actual_offset(offset as i64),
                Size(100),
            );
            ecx.extend_from_slice(&entry);
        }
        std::fs::write(format!("{}/ec_counts_case_91.ecx", dir), &ecx).unwrap();
        store.locations[0]
            .mount_ec_shards(VolumeId(91), "ec_counts_case", &[0], "")
            .unwrap();

        let ec_vol = store.locations[0].find_ec_volume_mut(VolumeId(91)).unwrap();
        ec_vol.journal_delete(NeedleId(1)).unwrap();

        let delta = collect_ec_shard_delta_messages(&store);
        let message = delta
            .get(&(91, "ec_counts_case".to_string(), 0, 0))
            .expect("delta message for the mounted shard");
        assert_eq!(message.file_count, 3);
        assert_eq!(message.delete_count, 1);

        let heartbeat = collect_ec_heartbeat(&test_config(), &store);
        assert_eq!(heartbeat.ec_shards.len(), 1);
        assert_eq!(heartbeat.ec_shards[0].file_count, 3);
        assert_eq!(heartbeat.ec_shards[0].delete_count, 1);
    }
}
