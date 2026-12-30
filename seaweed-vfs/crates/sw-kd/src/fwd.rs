//! Rename-forwarding index for NFS handle resolution (docs/nfs-stale-inode.md).
//!
//! An NFS handle encodes `[inode][kind][path]`; a rename invalidates the path.
//! This module maintains and queries the repair layer in the filer's key-value
//! store (out of the namespace: no metadata-log events, not path-reachable):
//!
//! ```text
//! swvfs/fwd/<ino>        -> live link paths   one per renamed/hardlinked FILE
//! swvfs/redir/<dir path> -> new dir path      one per DIRECTORY move
//! swvfs/cursor           -> last event ts     follower checkpoint (restart replay)
//! ```
//!
//! The filer finds an object whose handle was given out by its inode number
//! (`IndexInodes`, `LookupInode`). These records are for what it does not find:
//! handles of an older kernel module, and filers without that index.
//!
//! Cost model: O(1) KV writes per rename (file or directory, independent of
//! subtree size); KV reads only on the resolve *miss* path. Every failure mode
//! degrades to `ESTALE` — the stored-inode verification here (and the kernel's
//! re-check after the walk) means a reused path can never resolve to the wrong
//! object.
//!
//! A `fwd` record holds the known **live link paths** of its inode:
//! for a plain file that is one path; for a hard-linked file each link
//! create/rename/unlink event merges into the list, so a handle whose own link
//! was unlinked repoints to a surviving link instead of going stale.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use anyhow::Result;
use sw_client::filer_pb::EventNotification;
use sw_client::{bucket_dir, FilerClient};

use crate::ino_for_entry;
use crate::proto::{RESOLVE_DIR, RESOLVE_DIR_GEN, RESOLVE_FILE};

/// Max redirect hops per candidate: bounds chained directory moves and makes
/// rename-back cycles terminate (→ `ESTALE`). Chains are not compressed
/// (resolve is read-only), so this must exceed any realistic number of
/// repeated moves of one directory while old handles are still in use.
const HOP_BOUND: usize = 16;

/// How long a directory move stays in the suppression window. The filer emits
/// the recursive per-descendant rename burst immediately after (or around) the
/// directory's own event; anything later is treated as an independent rename.
const DIR_MOVE_WINDOW: Duration = Duration::from_secs(30);
const DIR_MOVE_WINDOW_CAP: usize = 64;

pub const CURSOR_KEY: &[u8] = b"swvfs/cursor";

fn fwd_key(ino: u64) -> Vec<u8> {
    format!("swvfs/fwd/{ino}").into_bytes()
}

fn redir_key(dir_path: &str) -> Vec<u8> {
    let mut k = b"swvfs/redir/".to_vec();
    k.extend_from_slice(dir_path.as_bytes());
    k
}

/// `path` and every proper ancestor, longest first, excluding "/". The path
/// itself is included because a *directory* handle's encoded path is exactly
/// the key a move of that directory wrote.
fn prefixes_longest_first(path: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut p = path;
    while p.len() > 1 {
        out.push(p);
        match p.rfind('/') {
            Some(0) | None => break,
            Some(i) => p = &p[..i],
        }
    }
    out
}

/// Rewrite `path` under the redirect `from -> to`. Caller guarantees `from` is
/// `path` itself or an ancestor on a component boundary (it came from
/// [`prefixes_longest_first`]), so plain prefix arithmetic is safe.
fn rewrite_prefix(path: &str, from: &str, to: &str) -> String {
    let mut out = String::with_capacity(to.len() + path.len() - from.len());
    out.push_str(to);
    out.push_str(&path[from.len()..]);
    out
}

/// Recently seen directory moves, so the follower can skip the filer's
/// recursive per-descendant rename burst (each descendant event is a pure
/// prefix consequence of the directory's own event). Best-effort by design: a
/// descendant event processed anyway just writes a redundant-but-correct `fwd`
/// record, so expiry, capacity eviction, or a restart mid-burst are all safe.
pub struct DirMoveWindow {
    recent: VecDeque<(String, String, Instant)>,
}

impl DirMoveWindow {
    pub fn new() -> Self {
        Self {
            recent: VecDeque::new(),
        }
    }

    fn note(&mut self, old: String, new: String) {
        self.recent.push_back((old, new, Instant::now()));
        while self.recent.len() > DIR_MOVE_WINDOW_CAP {
            self.recent.pop_front();
        }
    }

    fn is_consequence(&mut self, old_path: &str, new_path: &str) -> bool {
        let now = Instant::now();
        while matches!(self.recent.front(), Some((_, _, t)) if now.duration_since(*t) > DIR_MOVE_WINDOW)
        {
            self.recent.pop_front();
        }
        self.recent.iter().any(|(o, n, _)| {
            old_path.len() > o.len()
                && old_path.starts_with(o.as_str())
                && old_path.as_bytes()[o.len()] == b'/'
                && new_path == rewrite_prefix(old_path, o, n)
        })
    }
}

/// Does `path` (as a filer entry) match the handle's identity? `Ok(false)` is a
/// definitive miss (absent or a different object); `Err` is an RPC failure and
/// must not trigger any reactive cleanup. With `RESOLVE_DIR_GEN` `ino` carries a
/// directory handle's 32-bit GENERATION (see `crate::dir_gen`); 0 = a legacy handle with
/// no generation, which accepts any directory at the path (the pre-generation
/// semantics those handles were issued under).
async fn verify(client: &mut FilerClient, ino: u64, kind: u32, path: &str) -> Result<bool> {
    if path == "/" {
        return Ok(kind != RESOLVE_FILE); // the export root cannot be recreated out from under us
    }
    let (dir, name) = crate::split_path(path);
    Ok(match client.lookup_entry(dir, name).await? {
        Some(e) if kind == RESOLVE_DIR_GEN => {
            e.is_directory && (ino == 0 || u64::from(crate::dir_gen(&e)) == ino)
        }
        Some(e) => e.is_directory == (kind == RESOLVE_DIR) && ino_for_entry(path, &e) == ino,
        None => false,
    })
}

/// Cap on the live link paths a `fwd` record retains. Overflow drops the oldest
/// entry: resolution falls back to the handle's own encoded path, so a dropped
/// path only loses the repoint optimization for that link, never correctness.
pub(crate) const MAX_LINK_PATHS: usize = 16;

/// Record value codec: `"<event_ts_ns> <path>[\0<path>...]"`. `redir` records
/// hold exactly one target; `fwd` records hold the inode's known live link
/// paths, NUL-separated (NUL is the one byte a POSIX path cannot contain), so a
/// older single-path value decodes as a one-element list unchanged. An empty
/// list is an unlink tombstone. The timestamp orders writers — the follower
/// only applies an event whose ts is newer than the stored record, so a replay
/// after a restart or promotion can never regress a record.
fn encode_rec(ts_ns: i64, path: &str) -> Vec<u8> {
    format!("{ts_ns} {path}").into_bytes()
}

fn decode_rec(v: &[u8]) -> Option<(i64, String)> {
    let s = std::str::from_utf8(v).ok()?;
    let (ts, path) = s.split_once(' ')?;
    Some((ts.parse().ok()?, path.to_string()))
}

fn encode_rec_list(ts_ns: i64, paths: &[String]) -> Vec<u8> {
    format!("{ts_ns} {}", paths.join("\0")).into_bytes()
}

fn decode_rec_list(v: &[u8]) -> Option<(i64, Vec<String>)> {
    let (ts, joined) = decode_rec(v)?;
    let paths = joined
        .split('\0')
        .filter(|p| !p.is_empty())
        .map(str::to_string)
        .collect();
    Some((ts, paths))
}

async fn read_rec(client: &mut FilerClient, key: &[u8]) -> Result<Option<(i64, String)>> {
    Ok(client.kv_get(key).await?.and_then(|v| decode_rec(&v)))
}

async fn read_fwd(client: &mut FilerClient, key: &[u8]) -> Result<Option<(i64, Vec<String>)>> {
    Ok(client.kv_get(key).await?.and_then(|v| decode_rec_list(&v)))
}

/// Run one guarded KV mutation bounded by the writer-lease `deadline`: the whole
/// read-compare-write must finish before the lease could expire (`deadline` is
/// the writer's last renew + a margin well under the lock TTL).
///
/// Why a bound and not a pre-check: the filer KV has no compare-and-swap and no
/// cross-filer coordination (each filer writes its own store; a shared external
/// store is last-write-wins), so nothing at the server rejects a stale write. A
/// pre-`kv_put` timestamp check does not fence a deposed writer whose *put* then
/// stalls past the TTL — a successor could write newer state and the stalled put
/// land on top. Bounding the RPC by the lease margin closes most of that: on
/// timeout the future is dropped, cancelling the gRPC stream, so a ctx-respecting
/// filer backend (SQL `ExecContext`, etc.) does not apply a write that would
/// outlive the lease; the call returns `Err`, and the follower reconnects and
/// replays from the persisted cursor rather than losing or racing the event.
///
/// This is still not a hard fence (a backend that ignores cancellation could
/// land a late write). The ultimate safety net is elsewhere: [`resolve`]
/// re-verifies the stored inode of every candidate path, so a regressed record
/// can only ever cause a spurious `ESTALE`, never a wrong-object result. The
/// only true fence — a server-enforced CAS keyed on the DLM `generation` — is
/// deferred (it would need the conditional put pushed into all ~19 filer store
/// backends, none of which has one today).
async fn within_lease<F, T>(deadline: Instant, fut: F) -> Result<T>
where
    F: std::future::Future<Output = Result<T>>,
{
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        anyhow::bail!("index-writer lease past its safe margin; deferring KV write for replay");
    }
    match tokio::time::timeout(remaining, fut).await {
        Ok(r) => r,
        Err(_) => Err(anyhow::anyhow!(
            "KV write exceeded the writer-lease margin; reconnecting to replay"
        )),
    }
}

/// Write `key = (ts, path)` unless the stored record is already as new. Bounded
/// by the writer lease (see [`within_lease`]); the read-compare-write serializes
/// the single elected writer's own replays (a lagging replay of an older event
/// is rejected by the ts compare). Used for `redir` records (single target).
async fn put_if_newer(
    client: &mut FilerClient,
    key: &[u8],
    ts_ns: i64,
    path: &str,
    deadline: Instant,
) -> Result<()> {
    within_lease(deadline, async {
        if let Some((cur_ts, _)) = read_rec(client, key).await? {
            if cur_ts >= ts_ns {
                return Ok(());
            }
        }
        client.kv_put(key, &encode_rec(ts_ns, path)).await
    })
    .await
}

/// Merge one event into a `fwd` record's live-link list: read the current list
/// (absent/tombstone -> empty), skip if the stored ts is as new (a replay whose
/// effect the record already contains — the single writer applies events in
/// stream order, so a record at ts T reflects every event <= T for its key),
/// else apply `f` and write back with the event's ts. An unchanged list skips
/// the write (the older stored ts then lets an intermediate replay re-apply,
/// which the idempotent merge absorbs). A result exceeding [`MAX_LINK_PATHS`]
/// drops oldest-first. Lease-bounded like every index write.
async fn update_fwd_if_newer(
    client: &mut FilerClient,
    ino: u64,
    ts_ns: i64,
    deadline: Instant,
    f: impl FnOnce(&mut Vec<String>),
) -> Result<()> {
    within_lease(deadline, async {
        let key = fwd_key(ino);
        let cur = read_fwd(client, &key).await?;
        if let Some((cur_ts, _)) = &cur {
            if *cur_ts >= ts_ns {
                return Ok(());
            }
        }
        let cur_paths = cur.map(|(_, p)| p).unwrap_or_default();
        let mut paths = cur_paths.clone();
        f(&mut paths);
        while paths.len() > MAX_LINK_PATHS {
            paths.remove(0);
        }
        if paths == cur_paths {
            return Ok(()); // nothing new to record (covers absent + no-op edits)
        }
        client.kv_put(&key, &encode_rec_list(ts_ns, &paths)).await
    })
    .await
}

/// List edit: append `path` if absent. Deliberately NOT move-to-back for an
/// already-listed path — reordering would make the merge a content change, and
/// the in-place event that fires on every write to a hard-linked file would
/// then cost a KV write each time instead of a skipped no-op. Appends land in
/// event order, so the back of the list is the most recently added link.
fn add_link(paths: &mut Vec<String>, path: &str) {
    if !paths.iter().any(|p| p == path) {
        paths.push(path.to_string());
    }
}

/// "Delete" `key` by writing a timestamped **tombstone** (empty path) unless the
/// stored record is newer. A raw key removal would lose the version: a lagging
/// rename event from before the unlink would then see no record and resurrect
/// the path. The tombstone keeps the unlink's ts, so `put_if_newer` rejects that
/// replay; resolution treats a tombstone as absent. Tombstones persist until a
/// newer write reuses the key.
/// Bounded by the writer lease, as [`put_if_newer`].
async fn delete_if_not_newer(
    client: &mut FilerClient,
    key: &[u8],
    ts_ns: i64,
    deadline: Instant,
) -> Result<()> {
    within_lease(deadline, async {
        if let Some((cur_ts, _)) = read_rec(client, key).await? {
            if cur_ts > ts_ns {
                return Ok(());
            }
        }
        client.kv_put(key, &encode_rec(ts_ns, "")).await
    })
    .await
}

/// Resolve a (possibly renamed) handle to its verified current path, or `None`
/// (→ `ESTALE`). The filer's index knows an object whose handle was given out;
/// else tries the freshest information first (`fwd[ino]`'s live link
/// paths, most recently confirmed first, then the handle's encoded path),
/// expanding each candidate through directory-move redirects: longest-prefix
/// probe per hop, `HOP_BOUND` hops. `linked` are names that the index may not
/// have yet.
///
/// Strictly **read-only**: all index writes happen in the follower, serialized
/// by the event stream. Resolve-time maintenance (chain compression, `fwd`
/// compaction, record deletion) is deliberately absent — computed from a
/// point-in-time read, such writes race the follower and can overwrite or
/// delete a record a concurrent rename just wrote, permanently stranding the
/// handle. The costs are small and bounded: a
/// stale `fwd` entry is skipped via verification (one wasted lookup), chains
/// re-expand on each resolve, and records persist until their unlink event.
pub async fn resolve(
    client: &mut FilerClient,
    dir_buckets: &str,
    ino: u64,
    kind: u32,
    encoded: &str,
    linked: Vec<String>,
) -> Result<Option<String>> {
    // Two buckets can have the same number, but nothing moves between them.
    let bucket = bucket_dir(dir_buckets, encoded);
    if kind != RESOLVE_DIR_GEN && ino > 1 {
        if let Some(path) = client.lookup_inode(ino, bucket).await? {
            if bucket_dir(dir_buckets, &path) == bucket && verify(client, ino, kind, &path).await? {
                log::debug!("resolve ino={ino}: -> {path} (by its number)");
                return Ok(Some(path));
            }
        }
    }

    // An empty record is an unlink tombstone (see delete_if_not_newer): the
    // identity is gone; treat as no forwarding information.
    let fwd_paths = read_fwd(client, &fwd_key(ino))
        .await?
        .map(|(_, p)| p)
        .unwrap_or_default();

    // Most recently confirmed link first (merges append to the back).
    let mut candidates: Vec<String> = fwd_paths.into_iter().rev().collect();
    for name in linked.into_iter().rev().chain([encoded.to_string()]) {
        if !candidates.contains(&name) {
            candidates.push(name);
        }
    }

    log::debug!("resolve ino={ino} kind={kind}: candidates {candidates:?}");
    for cand in candidates {
        if let Some(found) = expand_verify(client, ino, kind, cand).await? {
            log::debug!("resolve ino={ino}: -> {found}");
            return Ok(Some(found));
        }
    }
    log::debug!("resolve ino={ino}: no candidate verified (ESTALE)");
    Ok(None)
}

/// Expand one candidate path through directory-move redirects (longest-prefix
/// probe per hop, `HOP_BOUND` hops), verifying identity at each step; the
/// verified current path, or `None`.
async fn expand_verify(
    client: &mut FilerClient,
    ino: u64,
    kind: u32,
    mut path: String,
) -> Result<Option<String>> {
    let mut hops = 0;
    loop {
        if verify(client, ino, kind, &path).await? {
            return Ok(Some(path));
        }
        if hops >= HOP_BOUND {
            return Ok(None);
        }
        match next_redirect(client, &path).await? {
            Some((prefix, target)) => {
                path = rewrite_prefix(&path, &prefix, &target);
                hops += 1;
            }
            None => return Ok(None),
        }
    }
}

/// Longest-prefix redirect probe for `path`: one `KvGet` per prefix, longest
/// first. The hop is taken WITHOUT checking that the target still exists — in a
/// chained move (`/a → /b → /c`) the intermediate `/b` legitimately no longer
/// exists, so target-absence cannot distinguish a dangling redirect from a live
/// chain link; the full-path verify at the top of the hop loop is the real
/// gate. Dangling redirects cost one wasted probe and are only ever overwritten
/// (source-path reuse); volume is one record per directory move.
async fn next_redirect(client: &mut FilerClient, path: &str) -> Result<Option<(String, String)>> {
    for prefix in prefixes_longest_first(path) {
        if let Some((_, target)) = read_rec(client, &redir_key(prefix)).await? {
            if !target.is_empty() {
                return Ok(Some((prefix.to_string(), target)));
            }
        }
    }
    Ok(None)
}

/// Apply one metadata event to the index. Called by the subscription follower
/// for **every** event — including the daemon's own (only invalidation pushes
/// skip those). Directories never get `fwd` records (path-hash inode); files
/// under a recognized directory-move burst are skipped as pure consequences.
/// `ts_ns` is the event's stream timestamp; every write is guarded by it
/// (apply-if-newer), so replays and lagging co-daemons cannot regress a record.
pub async fn apply_event(
    client: &mut FilerClient,
    window: &mut DirMoveWindow,
    directory: &str,
    ev: &EventNotification,
    ts_ns: i64,
    write_deadline: Instant,
) -> Result<()> {
    match (ev.old_entry.as_ref(), ev.new_entry.as_ref()) {
        (Some(oe), Some(ne)) => {
            let new_parent = if ev.new_parent_path.is_empty() {
                directory
            } else {
                ev.new_parent_path.as_str()
            };
            if new_parent == directory && ne.name == oe.name {
                // In-place change: identity and path unchanged. For a
                // hard-linked file this is where its ORIGINAL path enters the
                // list — creating a link updates the source entry in place
                // (hard_link_id assigned, counter bumped). The merge is a no-op (skipped write) when the
                // path is already listed, so steady-state I/O to hard-linked
                // files costs one KV read here, and plain files none.
                if !ne.is_directory
                    && !ne.hard_link_id.is_empty()
                    && (oe.hard_link_counter != ne.hard_link_counter || oe.hard_link_id.is_empty())
                {
                    // Only when the link topology changed (counter bump or the
                    // id's first assignment): steady-state writes to a
                    // hard-linked file update the entry in place too, and
                    // merging on every such event would cost a KV read each.
                    // Older records gain links on such events only.
                    let path = child_path(directory, &ne.name);
                    let ino = ino_for_entry(&path, ne);
                    if ino > 1 {
                        log::debug!("fwd[{ino}] += {path} (hard-link source update)");
                        update_fwd_if_newer(client, ino, ts_ns, write_deadline, |paths| {
                            add_link(paths, &path)
                        })
                        .await?;
                    }
                }
                return Ok(());
            }
            let old_path = child_path(directory, &oe.name);
            let new_path = child_path(new_parent, &ne.name);
            if window.is_consequence(&old_path, &new_path) {
                // Part of a recognized directory-move burst: a descendant FILE
                // is already covered by the root redirect's prefix rewrite, and
                // a descendant DIRECTORY must not add its own redirect (or
                // window entry) — that would burn O(subtree) writes and evict
                // the root move from the window on large trees.
                return Ok(());
            }
            if oe.is_directory {
                // One redirect covers the whole moved subtree.
                put_if_newer(
                    client,
                    &redir_key(&old_path),
                    ts_ns,
                    &new_path,
                    write_deadline,
                )
                .await?;
                window.note(old_path, new_path);
            } else {
                let ino = ino_for_entry(&old_path, oe);
                if ino > 1 {
                    if oe.hard_link_id.is_empty() {
                        // Plain file: the list is (at most) this one path.
                        // Replace outright — self-heals any stale content.
                        log::debug!("fwd[{ino}] = [{new_path}] (rename {old_path})");
                        update_fwd_if_newer(client, ino, ts_ns, write_deadline, |paths| {
                            paths.clear();
                            paths.push(new_path.clone());
                        })
                        .await?;
                    } else {
                        // One link of a hard-linked file moved: repoint that
                        // link, keep the others alive in the list.
                        log::debug!("fwd[{ino}]: {old_path} -> {new_path} (link rename)");
                        update_fwd_if_newer(client, ino, ts_ns, write_deadline, |paths| {
                            paths.retain(|p| p != &old_path);
                            add_link(paths, &new_path);
                        })
                        .await?;
                    }
                }
            }
        }
        (Some(oe), None) if !oe.is_directory => {
            let old_path = child_path(directory, &oe.name);
            let ino = ino_for_entry(&old_path, oe);
            if ino > 1 {
                if oe.hard_link_counter <= 1 {
                    // Final link gone (incl. the implicit unlink of an
                    // overwritten rename target): the identity is dead.
                    log::debug!("fwd[{ino}]: tombstone ({old_path} unlinked, final link)");
                    delete_if_not_newer(client, &fwd_key(ino), ts_ns, write_deadline).await?;
                } else {
                    // One link of several unlinked: drop just that path so a
                    // handle for it repoints to a surviving link instead of
                    // going stale. The list only knows links
                    // that produced an event since the live-link list shipped —
                    // an older record cannot be backfilled (the filer keeps no
                    // reverse hard_link_id→paths index), so if no OTHER link is
                    // listed the handle degrades to `ESTALE`,
                    // never to a wrong object (see *Limitations*).
                    log::debug!(
                        "fwd[{ino}]: -= {old_path} (unlinked, {} links remain)",
                        oe.hard_link_counter - 1
                    );
                    update_fwd_if_newer(client, ino, ts_ns, write_deadline, |paths| {
                        paths.retain(|p| p != &old_path);
                    })
                    .await?;
                }
            }
        }
        (None, Some(ne)) if !ne.is_directory && !ne.hard_link_id.is_empty() => {
            // New hard link: add the live link path under the shared identity.
            let path = child_path(directory, &ne.name);
            let ino = ino_for_entry(&path, ne);
            if ino > 1 {
                log::debug!("fwd[{ino}] += {path} (new hard link)");
                update_fwd_if_newer(client, ino, ts_ns, write_deadline, |paths| {
                    add_link(paths, &path)
                })
                .await?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Persisted follower checkpoint: the last fully processed event timestamp.
/// Written throttled by the follower; read at startup so a restarted daemon
/// replays what it missed (the filer replays its log from here).
pub async fn load_cursor(client: &mut FilerClient) -> Option<i64> {
    let v = client.kv_get(CURSOR_KEY).await.ok()??;
    std::str::from_utf8(&v).ok()?.parse().ok()
}

/// Persist the follower checkpoint, bounded by the writer lease. Best-effort: a
/// lost or timed-out cursor write only costs extra idempotent replay next time,
/// and a stale write can at worst *rewind* the cursor (also safe — replay is
/// idempotent), so a failure is ignored rather than propagated.
pub async fn store_cursor(client: &mut FilerClient, ts_ns: i64, deadline: Instant) {
    let _ = within_lease(deadline, async {
        client
            .kv_put(CURSOR_KEY, ts_ns.to_string().as_bytes())
            .await
    })
    .await;
}

/// Join a directory and child name (filer paths are absolute).
fn child_path(dir: &str, name: &str) -> String {
    if dir == "/" {
        format!("/{name}")
    } else {
        format!("{dir}/{name}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefixes_are_longest_first_and_skip_root() {
        assert_eq!(
            prefixes_longest_first("/a/b/c"),
            vec!["/a/b/c", "/a/b", "/a"]
        );
        assert_eq!(prefixes_longest_first("/a"), vec!["/a"]);
        assert!(prefixes_longest_first("/").is_empty());
    }

    #[test]
    fn rewrite_replaces_exact_and_ancestor_prefixes() {
        assert_eq!(rewrite_prefix("/a/x", "/a", "/b"), "/b/x");
        assert_eq!(rewrite_prefix("/a", "/a", "/b"), "/b");
        assert_eq!(rewrite_prefix("/a/b/x", "/a/b", "/q"), "/q/x");
    }

    #[test]
    fn window_recognizes_descendant_consequences() {
        let mut w = DirMoveWindow::new();
        w.note("/a".into(), "/b".into());
        assert!(w.is_consequence("/a/x", "/b/x"));
        assert!(w.is_consequence("/a/s/y", "/b/s/y"));
        // Same names but not the recorded rewrite: independent renames.
        assert!(!w.is_consequence("/a/x", "/c/x"));
        // Component boundary: /ab is not under /a.
        assert!(!w.is_consequence("/ab/x", "/bb/x"));
        // The directory's own event is not a consequence of itself.
        assert!(!w.is_consequence("/a", "/b"));
    }

    #[test]
    fn window_expires_and_bounds() {
        let mut w = DirMoveWindow::new();
        for i in 0..(DIR_MOVE_WINDOW_CAP + 10) {
            w.note(format!("/d{i}"), format!("/e{i}"));
        }
        assert!(w.recent.len() <= DIR_MOVE_WINDOW_CAP);
        // The oldest entries were evicted; their consequences now count as
        // independent renames — redundant-but-correct fwd writes.
        assert!(!w.is_consequence("/d0/x", "/e0/x"));
        assert!(w.is_consequence(
            &format!("/d{}/x", DIR_MOVE_WINDOW_CAP + 9),
            &format!("/e{}/x", DIR_MOVE_WINDOW_CAP + 9)
        ));
    }

    #[test]
    fn keys_are_stable() {
        assert_eq!(fwd_key(42), b"swvfs/fwd/42".to_vec());
        assert_eq!(redir_key("/a/b"), b"swvfs/redir//a/b".to_vec());
    }

    #[test]
    fn record_codec_round_trips_and_rejects_garbage() {
        assert_eq!(
            decode_rec(&encode_rec(123456789, "/a/b c")),
            Some((123456789, "/a/b c".to_string())) // path may contain spaces
        );
        assert_eq!(decode_rec(b"no-timestamp"), None);
        assert_eq!(decode_rec(b"notanum /a"), None);
        assert_eq!(decode_rec(b""), None);
    }

    #[test]
    fn list_codec_round_trips_and_reads_single_path_records() {
        let paths = vec!["/a/one".to_string(), "/b/t wo".to_string()];
        assert_eq!(
            decode_rec_list(&encode_rec_list(42, &paths)),
            Some((42, paths))
        );
        // A single-path record is a one-element list.
        assert_eq!(
            decode_rec_list(&encode_rec(7, "/plain/file")),
            Some((7, vec!["/plain/file".to_string()]))
        );
        // A tombstone (no paths) stays an empty list both ways.
        assert_eq!(decode_rec_list(&encode_rec_list(9, &[])), Some((9, vec![])));
        assert_eq!(decode_rec_list(&encode_rec(9, "")), Some((9, vec![])));
        assert_eq!(decode_rec_list(b"garbage"), None);
    }

    #[test]
    fn add_link_appends_only_when_absent() {
        let mut paths = vec!["/a".to_string(), "/b".to_string()];
        // Present: untouched — no reorder, so the follower's merge stays a
        // skipped no-op for steady-state writes to hard-linked files.
        add_link(&mut paths, "/a");
        assert_eq!(paths, vec!["/a".to_string(), "/b".to_string()]);
        add_link(&mut paths, "/c");
        assert_eq!(
            paths,
            vec!["/a".to_string(), "/b".to_string(), "/c".to_string()]
        );
    }

    fn rt() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    #[test]
    fn within_lease_refuses_a_write_past_the_margin() {
        // Deadline already in the past: the guarded KV op must NOT run (no blind
        // write once a successor could exist) and the call errors so the follower
        // reconnects and replays from the persisted cursor.
        rt().block_on(async {
            let ran = std::cell::Cell::new(false);
            let r: Result<()> = within_lease(Instant::now() - Duration::from_secs(1), async {
                ran.set(true);
                Ok(())
            })
            .await;
            assert!(r.is_err());
            assert!(!ran.get());
        });
    }

    #[test]
    fn within_lease_runs_a_write_before_the_margin() {
        rt().block_on(async {
            let r: Result<i32> =
                within_lease(Instant::now() + Duration::from_secs(30), async { Ok(7) }).await;
            assert_eq!(r.unwrap(), 7);
        });
    }
}
