//! Metadata-subscription follower for the kernel-module cache and the NFS
//! forwarding index.
//!
//! Runs on its own thread with its own filer connection, streaming
//! `SubscribeMetadata`. Two consumers per event:
//!
//! * **Cache invalidation**: for entries *another* client changed, push the
//!   affected inodes to the kernel so it drops stale attrs, page cache, and
//!   dentries without waiting out the attr TTL. Our own mutations (carrying our
//!   signature) are skipped — the module has them in the mount that made them,
//!   and drops what its other mounts cached.
//! * **Forwarding index** ([`crate::fwd`]): every rename/link/delete — our own
//!   *included* — updates the rename-forwarding records that keep NFS handles
//!   resolving (docs/nfs-stale-inode.md).
//!
//! It resumes each reconnect from the last event it processed (not the wall
//! clock), and checkpoints that cursor to the filer KV so a *restarted* daemon
//! replays what it missed while down (bounded by the filer's log retention).

use std::collections::HashMap;
use std::fs::File;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use sw_client::filer_pb::EventNotification;
use sw_client::{only_indexed, FilerClient};
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc::UnboundedReceiver;

use crate::fwd;
use crate::proto::{self, ino_for, SwvfsReply};
use crate::{ino_for_entry, split_path, stores_dir_inos};
use crate::{ReadEntryCache, WriteBufs};

/// How often the follower persists its cursor to the filer KV. A crash loses at
/// most this much processing, which the next start replays (idempotently).
const CHECKPOINT_EVERY: Duration = Duration::from_secs(5);

/// Index-writer election. The filer KV has no compare-and-set, so concurrent
/// index writers could interleave a read-compare-write and regress a record
/// (arbitrarily far apart under network delay — not just "the same instant").
/// Instead a single follower is elected via the filer's distributed lock
/// service and is the ONLY one that applies index writes and advances the
/// persisted cursor; the rest push cache invalidations only. On promotion the
/// new writer re-subscribes from the persisted cursor, replaying (idempotently,
/// in stream order) everything the previous writer had not applied.
///
/// Pause fencing: a successor can only be elected once the previous lease has
/// EXPIRED, i.e. at least `WRITER_TTL_SECS` after the deposed writer's last
/// successful renew. So a writer that cannot confirm its lease is within
/// `WRITE_MARGIN` (< TTL) of a renew stops before applying the event: it
/// relinquishes and reconnects, so the next writer replays the event from the
/// persisted cursor. It never advances the cursor past an unapplied event and
/// never notes a directory move it did not record — losing the event (the old
/// silent-skip) or racing a successor (a blind late write) are both avoided.
/// Each index KV write is additionally bounded by the lease margin as an RPC
/// deadline (see `fwd::within_lease`), so a *put that stalls* after the check
/// is cancelled rather than landing past the TTL. The residual (a
/// cancellation-ignoring backend landing a late write) is bounded to a spurious
/// `ESTALE` — never a wrong object — because `fwd::resolve` re-verifies every
/// candidate's stored inode. A server-enforced CAS keyed on the DLM `generation`
/// would be the only hard fence, but the filer KV has none.
const WRITER_LOCK_NAME: &str = "swvfs-index-writer";
const WRITER_TTL_SECS: i64 = 10;
const WRITER_TICK: Duration = Duration::from_secs(3);
const WRITE_MARGIN: Duration = Duration::from_secs(5);

struct WriterLease {
    owner: String,
    /// `Some(renew_token)` while we hold the lock (== we are the index writer).
    token: Option<String>,
    /// When the lease was last successfully acquired/renewed.
    last_renew: Instant,
}

impl WriterLease {
    /// Acquire or renew the lease; any failure immediately demotes us.
    /// The filer FORWARDS the request when the lock lives on another filer and
    /// returns a valid `renew_token` while also setting `lock_host_moved_to` —
    /// that field is informational, so a granted forwarded lease is accepted
    /// (rejecting it would strand a ghost lease and leave the deployment
    /// without an index writer until it expires).
    async fn tick(&mut self, client: &mut FilerClient) {
        let tok = self.token.clone().unwrap_or_default();
        match client
            .distributed_lock(WRITER_LOCK_NAME, WRITER_TTL_SECS, &tok, &self.owner)
            .await
        {
            Ok(resp) if resp.error.is_empty() && !resp.renew_token.is_empty() => {
                if self.token.is_none() {
                    log::info!("elected index writer (owner {})", self.owner);
                }
                self.token = Some(resp.renew_token);
                self.last_renew = Instant::now();
            }
            _ => {
                if self.token.is_some() {
                    log::warn!("lost the index-writer lease (owner {})", self.owner);
                }
                self.token = None;
            }
        }
    }

    fn is_writer(&self) -> bool {
        self.token.is_some()
    }

    /// Drop writer status without contacting the filer. Used when we cannot
    /// confirm the lease is safely live: we stop applying index writes and let
    /// the lock expire (or be re-acquired on reconnect) rather than write blind.
    fn relinquish(&mut self) {
        if self.token.is_some() {
            log::warn!(
                "relinquishing index-writer lease (owner {}): lease liveness unconfirmed",
                self.owner
            );
        }
        self.token = None;
    }

    /// Index writes are permitted only until this deadline; see the pause-
    /// fencing note above. In the past whenever we are not the writer.
    fn write_deadline(&self) -> Instant {
        if self.token.is_some() {
            self.last_renew + WRITE_MARGIN
        } else {
            Instant::now() - Duration::from_secs(1)
        }
    }
}

/// Spawn the follower on a detached thread. `dev` is a writable handle to the
/// kernel device (a dup of the daemon's fd) used only for invalidation pushes.
/// `since_ns` is the initial subscription cursor; the caller MUST capture it
/// (`now_ns()`) before it starts serving kernel requests, so a remote change
/// between startup and the subscription connecting is replayed rather than lost.
#[allow(clippy::too_many_arguments)]
pub fn spawn(
    filer: FilerClient,
    signature: i32,
    dev: File,
    since_ns: i64,
    read_entry: Arc<ReadEntryCache>,
    bufs: WriteBufs,
    copies_told: Arc<AtomicU64>,
    outdated: UnboundedReceiver<u64>,
) {
    let res = std::thread::Builder::new()
        .name("sw-kd-inval".into())
        .spawn(move || {
            let rt = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(e) => {
                    log::error!("inval follower runtime: {e}");
                    return;
                }
            };
            rt.block_on(run(
                filer,
                signature,
                dev,
                since_ns,
                read_entry,
                bufs,
                copies_told,
                outdated,
            ));
        });
    if let Err(e) = res {
        log::error!("failed to spawn inval follower: {e}");
    }
}

#[allow(clippy::too_many_arguments)]
async fn run(
    filer: FilerClient,
    signature: i32,
    dev: File,
    mut since_ns: i64,
    read_entry: Arc<ReadEntryCache>,
    bufs: WriteBufs,
    copies_told: Arc<AtomicU64>,
    mut outdated: UnboundedReceiver<u64>,
) {
    // A tokio File routes device writes through the blocking pool, so a slow
    // invalidation can't stall this single-threaded runtime's subscription stream.
    let mut dev = tokio::fs::File::from_std(dev);
    // Directory-move suppression state survives reconnects (the filer may split
    // a rename burst across a reconnect).
    let mut window = fwd::DirMoveWindow::new();
    let mut lease = WriterLease {
        owner: format!("sw-kd-{:08x}", signature as u32),
        token: None,
        last_renew: Instant::now(),
    };
    // `since_ns` was captured by the caller before it began serving kernel
    // requests, so no change between startup and the subscription connecting is
    // missed (we resume from it; the filer replays its log). Thereafter we advance
    // it per processed event and resume each reconnect from it — otherwise every
    // change during the reconnect delay would be skipped permanently, which is
    // worse than a stale attr (the attr TTL expires cached attrs but never purges
    // page data, so a missed same-size overwrite could stay stale indefinitely).
    // client_epoch must strictly increase across reconnects for the same id.
    let mut epoch: i64 = 1;
    loop {
        match follow(
            &filer,
            signature,
            epoch,
            &mut dev,
            &mut since_ns,
            &mut window,
            &mut lease,
            &read_entry,
            &bufs,
            &copies_told,
            &mut outdated,
        )
        .await
        {
            // Promoted to index writer mid-stream: reconnect immediately —
            // follow() will rewind to the persisted cursor and replay (in
            // stream order) the index maintenance we skipped as a non-writer.
            Ok(true) => {
                epoch = epoch.wrapping_add(1).max(1);
                continue;
            }
            Ok(false) => log::info!("inval subscription closed; reconnecting"),
            Err(e) => log::warn!("inval subscription error: {e:#}; reconnecting in 3s"),
        }
        epoch = epoch.wrapping_add(1).max(1);
        tokio::time::sleep(Duration::from_secs(3)).await;
    }
}

/// One subscription session. Returns `Ok(true)` when this daemon was just
/// promoted to index writer (the caller reconnects so the session restarts from
/// the persisted cursor), `Ok(false)` when the stream ended normally.
#[allow(clippy::too_many_arguments)]
async fn follow(
    filer: &FilerClient,
    signature: i32,
    epoch: i64,
    dev: &mut tokio::fs::File,
    since_ns: &mut i64,
    window: &mut fwd::DirMoveWindow,
    lease: &mut WriterLease,
    read_entry: &ReadEntryCache,
    bufs: &WriteBufs,
    copies_told: &AtomicU64,
    outdated: &mut UnboundedReceiver<u64>,
) -> Result<bool> {
    let filer_addr = filer.addr();
    let mut client = filer.connect_to(filer_addr).await?;
    // Separate handle for KV/index/lease traffic (cheap clone, shared channel),
    // so it never contends with the subscription stream's client state.
    let mut kv = client.clone();

    lease.tick(&mut kv).await;
    if lease.is_writer() {
        // The writer resumes from the persisted checkpoint: it marks where the
        // previous writer stopped applying index writes, so starting there
        // replays every rename since — the index catches up instead of losing
        // them. Only ever REWIND (a checkpoint ahead of our capture point must
        // not skip invalidation pushes for the gap); replayed index writes are
        // idempotent and replayed invalidations are harmless cache drops.
        if let Some(cursor) = fwd::load_cursor(&mut kv).await {
            if cursor < *since_ns {
                log::info!("index writer resuming from checkpoint {cursor} (at {since_ns})");
                *since_ns = cursor;
            }
        }
    }

    let mut stream = client
        .subscribe("sw-vfs", signature, epoch, *since_ns)
        .await?;
    log::info!(
        "kernel-cache invalidation subscriber connected to {filer_addr} \
         (epoch {epoch}, since {since_ns}, writer {})",
        lease.is_writer()
    );

    let mut tick = tokio::time::interval(WRITER_TICK);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    tick.tick().await; // consume the immediate first tick (lease just ran)

    let mut dirs = DirNumbers::default();
    let mut last_checkpoint = Instant::now();
    // Sweep idle-gate: when the last real event (not heartbeat) arrived.
    loop {
        tokio::select! {
            msg = stream.message() => {
                let Some(resp) = msg? else { return Ok(false) };
                if let Some(ev) = resp.event_notification.as_ref() {
                    // Index maintenance is the elected writer's job alone (the
                    // KV has no CAS; see WriterLease). It sees EVERY event —
                    // our own included; only the invalidation push below skips
                    // those. A KV failure propagates so the outer loop
                    // reconnects and replays from since_ns (not yet advanced
                    // past this event) rather than losing the update.
                    if lease.is_writer() {
                        // A flood of events can starve the timer arm below, so
                        // renew the lease inline once it has aged a tick; this
                        // keeps write_deadline() honest under load.
                        if lease.last_renew.elapsed() >= WRITER_TICK {
                            lease.tick(&mut kv).await;
                        }
                        // Once the lease is not safely live a successor may
                        // exist. Stop here: relinquish and reconnect so the next
                        // writer replays this event from the persisted cursor.
                        // Advancing the cursor past it (silent skip) would lose
                        // it, and noting its directory move without writing the
                        // record would wrongly suppress the descendant burst.
                        if !lease.is_writer() || Instant::now() >= lease.write_deadline() {
                            lease.relinquish();
                            return Ok(true);
                        }
                        fwd::apply_event(
                            &mut kv,
                            window,
                            &resp.directory,
                            ev,
                            resp.ts_ns,
                            lease.write_deadline(),
                        )
                        .await?;
                    }
                    let unchanged = matches!((&ev.old_entry, &ev.new_entry),
                        (Some(old), Some(new)) if only_indexed(old, new));
                    if ev.old_entry.as_ref().is_some_and(|e| e.is_directory) {
                        dirs.numbers.clear(); // it may have another path now
                    }
                    mark_replaced_name(bufs, copies_told, &resp.directory, ev, signature);
                    if !ev.signatures.contains(&signature) && !unchanged {
                        // Another client's change. Evict our own read-entry
                        // cache BEFORE the kernel push: the kernel re-reads as
                        // soon as its pages drop, and a hit on the pre-change
                        // entry would hand back the old chunk list — which the
                        // kernel then re-caches with no further push coming,
                        // turning a <=TTL staleness sticky. invalidate_all also
                        // bumps the cache generation, so a read that resolved
                        // its entry before this event cannot re-store it after
                        // the eviction (store_if refuses).
                        read_entry.invalidate_all();
                        // Push each affected inode; propagate a device-write
                        // failure for the same replay-not-drop reason.
                        for stale in invalidations(&resp.directory, ev) {
                            match stale {
                                Stale::Inode(ino) => {
                                    drop_saved(bufs, ino);
                                    push_inval(dev, ino).await?
                                }
                                Stale::Dir(path) => {
                                    // The kernel can have it by its path hash
                                    // from before a restart of this daemon.
                                    push_inval(dev, ino_for(&path)).await?;
                                    if let Some(ino) = dirs.stored(&mut kv, &path).await? {
                                        push_inval(dev, ino).await?;
                                    }
                                }
                            }
                        }
                    }
                    // else: our own mutation, which the module told its mounts.
                }
                // Advance the cursor only after the event is fully handled, so
                // a failure above leaves it pointing before this event for
                // replay. Idle heartbeats (no event_notification) still carry
                // a ts to advance past.
                if resp.ts_ns != 0 {
                    *since_ns = resp.ts_ns;
                    // Only the writer persists the shared cursor: it tracks
                    // "applied to the index up to here", which is exactly what
                    // the next writer must resume from. Reaching here means the
                    // liveness gate above passed for this event; the write is
                    // additionally lease-bounded inside store_cursor.
                    if lease.is_writer() && last_checkpoint.elapsed() >= CHECKPOINT_EVERY {
                        fwd::store_cursor(&mut kv, *since_ns, lease.write_deadline()).await;
                        last_checkpoint = Instant::now();
                    }
                }
            }
            Some(ino) = outdated.recv() => push_inval(dev, ino).await?,
            _ = tick.tick() => {
                let was_writer = lease.is_writer();
                lease.tick(&mut kv).await;
                if !was_writer && lease.is_writer() {
                    return Ok(true); // promoted: resubscribe from the checkpoint
                }
            }
        }
    }
}

/// Drop the write buffer of a file that is open and saved: it has the content of
/// that time. One with changes to save, or being saved, goes after that.
pub(crate) fn drop_saved(bufs: &WriteBufs, ino: u64) {
    let mut bufs = bufs.lock().unwrap();
    bufs.retain(|file, b| {
        if file.ino == ino {
            b.outdated = true;
        }
        file.ino != ino || b.dirty
    });
}

/// Another client can have put a copy, with the inode of the original, at a name of the
/// original. A rename here, by `signature`, can have moved the copy before its event came.
pub(crate) fn mark_replaced_name(
    bufs: &WriteBufs,
    copies_told: &AtomicU64,
    directory: &str,
    ev: &EventNotification,
    signature: i32,
) {
    let Some(entry) = ev.new_entry.as_ref() else {
        return;
    };
    let path = child_path(new_parent(directory, ev), &entry.name);
    let old = ev.old_entry.as_ref();
    let moved = old.is_some_and(|old| child_path(directory, &old.name) != path);
    if ev.signatures.contains(&signature) && !moved {
        return;
    }
    let ino = ino_for_entry(&path, entry);
    let mut bufs = bufs.lock().unwrap();
    if moved || old.is_none_or(|old| old.hard_link_id != entry.hard_link_id) {
        copies_told.fetch_add(1, Ordering::Relaxed);
    }
    for (file, b) in bufs.iter_mut() {
        // A request can be about to add the name.
        if b.is_copy(entry) && (b.names.contains(&path) || file.ino == ino) {
            b.replaced.insert(path.clone());
            b.replacements += 1;
        }
    }
}

fn new_parent<'a>(directory: &'a str, ev: &'a EventNotification) -> &'a str {
    if ev.new_parent_path.is_empty() {
        directory
    } else {
        &ev.new_parent_path
    }
}

/// What a remote change makes the kernel's cache of stale.
#[derive(Debug, PartialEq)]
enum Stale {
    /// The entries of the directory at this path. The kernel then prunes its
    /// cached child dentries so the next lookup re-fetches, which is what makes
    /// remote creates/deletes/renames visible (the attr TTL never did: there is
    /// no dentry expiry).
    Dir(String),
    /// The inode with this number.
    Inode(u64),
}

/// The stored numbers of the directories that events name by their paths.
#[derive(Default)]
struct DirNumbers {
    numbers: HashMap<String, u64>,
}

impl DirNumbers {
    const MAX: usize = 4096;

    /// None when the kernel has directories by their path hashes, or the path has
    /// no directory by now: the event of what became of it is then still to come.
    async fn stored(&mut self, client: &mut FilerClient, path: &str) -> Result<Option<u64>> {
        if path == "/" || !stores_dir_inos() {
            return Ok(None);
        }
        if let Some(&ino) = self.numbers.get(path) {
            return Ok(Some(ino));
        }
        let (dir, name) = split_path(path);
        let ino = match client.lookup_entry(dir, name).await? {
            Some(entry) if entry.is_directory => ino_for_entry(path, &entry),
            _ => return Ok(None),
        };
        if self.numbers.len() >= Self::MAX {
            self.numbers.clear();
        }
        self.numbers.insert(path.to_string(), ino);
        Ok(Some(ino))
    }
}

/// An in-place change (old+new entry at one path) hits the entry itself; a
/// namespace change (create, delete, rename) hits the affected parent directory.
fn invalidations(directory: &str, ev: &EventNotification) -> Vec<Stale> {
    let mut out = Vec::new();
    match (ev.old_entry.as_ref(), ev.new_entry.as_ref()) {
        (Some(oe), Some(ne)) => {
            let new_parent = new_parent(directory, ev);
            let ino = ino_for_entry(&child_path(new_parent, &ne.name), ne);
            if new_parent != directory || ne.name != oe.name {
                // Rename: both the source and destination directory listings (and
                // any cached dentries under them) are now stale.
                out.push(Stale::Dir(directory.to_string()));
                if new_parent != directory {
                    out.push(Stale::Dir(new_parent.to_string()));
                }
                // What changed in a directory just before it moved could not be
                // told by its old path.
                if ne.is_directory {
                    out.push(Stale::Inode(ino));
                }
            } else {
                // In-place change: the entry's own metadata/data changed.
                out.push(Stale::Inode(ino));
            }
        }
        // Create or delete: the parent directory's listing changed.
        (None, Some(_)) | (Some(_), None) => out.push(Stale::Dir(directory.to_string())),
        (None, None) => {}
    }
    out
}

/// Join a directory and child name (kernel paths are filer-absolute).
fn child_path(dir: &str, name: &str) -> String {
    if dir == "/" {
        format!("/{name}")
    } else {
        format!("{dir}/{name}")
    }
}

/// Push an invalidation for `ino`: a 96-byte reply with tag 0 (the kernel's
/// invalidation marker) carrying the target inode in `attr.ino`.
async fn push_inval(dev: &mut tokio::fs::File, ino: u64) -> Result<()> {
    let mut msg = SwvfsReply::ok(0);
    msg.attr.ino = ino;
    let bytes = proto::as_bytes(&msg).to_vec();
    dev.write_all(&bytes)
        .await
        .with_context(|| format!("push inval ino={ino}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use sw_client::{filer_pb::Entry, shown_inode};

    fn entry(name: &str) -> Entry {
        Entry {
            name: name.to_string(),
            ..Default::default()
        }
    }

    fn dir(path: &str) -> Stale {
        Stale::Dir(path.to_string())
    }

    #[test]
    fn create_invalidates_parent_dir() {
        // Remote create of /a/x → invalidate the parent directory /a.
        let ev = EventNotification {
            new_entry: Some(entry("x")),
            ..Default::default()
        };
        assert_eq!(invalidations("/a", &ev), vec![dir("/a")]);
    }

    #[test]
    fn root_namespace_change_targets_root_ino() {
        // A create/delete directly under "/" must invalidate the root inode,
        // whose number is the kernel-pinned ROOT_INO (1), not hash("/").
        assert_eq!(ino_for("/"), proto::ROOT_INO);
        let create = EventNotification {
            new_entry: Some(entry("x")),
            ..Default::default()
        };
        assert_eq!(invalidations("/", &create), vec![dir("/")]);
        let delete = EventNotification {
            old_entry: Some(entry("x")),
            ..Default::default()
        };
        assert_eq!(invalidations("/", &delete), vec![dir("/")]);
    }

    #[test]
    fn delete_invalidates_parent_dir() {
        let ev = EventNotification {
            old_entry: Some(entry("x")),
            ..Default::default()
        };
        assert_eq!(invalidations("/a", &ev), vec![dir("/a")]);
    }

    #[test]
    fn in_place_change_invalidates_entry_itself() {
        // old+new at the same path → the entry's own data/metadata changed.
        let ev = EventNotification {
            old_entry: Some(entry("x")),
            new_entry: Some(entry("x")),
            ..Default::default()
        };
        assert_eq!(
            invalidations("/a", &ev),
            vec![Stale::Inode(shown_inode("/a/x", &entry("x")))]
        );
    }

    #[test]
    fn rename_invalidates_both_parent_dirs() {
        // /a/x → /b/y touches both the source and destination directories.
        let ev = EventNotification {
            old_entry: Some(entry("x")),
            new_entry: Some(entry("y")),
            new_parent_path: "/b".to_string(),
            ..Default::default()
        };
        assert_eq!(invalidations("/a", &ev), vec![dir("/a"), dir("/b")]);
    }

    #[test]
    fn rename_within_one_dir_invalidates_it_once() {
        // /a/x → /a/y: same parent, so a single invalidation.
        let ev = EventNotification {
            old_entry: Some(entry("x")),
            new_entry: Some(entry("y")),
            new_parent_path: "/a".to_string(),
            ..Default::default()
        };
        assert_eq!(invalidations("/a", &ev), vec![dir("/a")]);
    }
}
