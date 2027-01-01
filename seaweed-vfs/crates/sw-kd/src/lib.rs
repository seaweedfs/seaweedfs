//! `sw-kd` — the userspace daemon for the seaweedvfs kernel module.
//!
//! It opens `/dev/seaweedvfs`, reads requests the kernel enqueues, services them
//! against the SeaweedFS filer (via `sw-client`), and writes back tagged replies.
//! It is the networking half; the kernel owns the VFS and
//! page cache and does no networking.
//!
//! Stateless / path-based: every request carries the FS-relative path(s) of its
//! target (the kernel reconstructs them from dentries), so this daemon keeps no
//! inode map — a restart is transparent. Inode numbers are the ones stored with
//! the entries. The only per-file state is a write buffer (keyed by path) used to
//! coalesce writes.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::fs::OpenOptions;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::{Read, Write};
use std::os::fd::AsRawFd;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use clap::Parser;
use sw_client::filer_pb::{Entry, FileChunk, FuseAttributes, PosixLockRange};
use sw_client::{
    bucket_dir, compact_shadowed, file_id_string, in_different_buckets, mode, new_inode, now_ns,
    now_unix, read_file, seek_page, shown_inode, upload_pieces_with_options, AssignVolumeOptions,
    EntryChange, FilerClient, InlineChanged, PatchRefused, SealPiece, Seek, SentSave,
    StreamingWriteBuffer, UnsavedWrites, VolumeReader, Writer, XattrMust,
};

mod fwd;
mod index;
mod invalidate;
mod proto;
mod shutdown;
use proto::{
    ino_for, SwvfsAttr, SwvfsDirent, SwvfsReply, SwvfsReq, SwvfsStatfs, SwvfsUringCmd, CREATE_EXCL,
    EXPECT_DIR, FEATURE_STORED_DIR_INO, GETATTR_DIR, HDR_LEN, LOCK_FLOCK, LOCK_GETLK, LOCK_UNLOCK,
    MAX_WRITE, MODE_NO_CAPS, MODE_STORED_INO, OP_CREATE, OP_FLUSH, OP_GETATTR, OP_GETXATTR,
    OP_INDEX, OP_LINK, OP_LISTXATTR, OP_LOCK, OP_LOOKUP, OP_MKDIR, OP_MKNOD, OP_READ, OP_READDIR,
    OP_READLINK, OP_RELEASE, OP_RENAME, OP_RESOLVE, OP_RMDIR, OP_SETATTR, OP_SETXATTR, OP_STATFS,
    OP_SYMLINK, OP_UNLINK, OP_WRITE, PATH_MAX, RELEASE_KEEP, RESOLVE_FILE, RING_BUF, RING_QD,
    SET_ATIME, SET_GID, SET_MODE, SET_MTIME, SET_SIZE, SET_UID, URING_COMMIT_AND_FETCH,
    URING_FETCH, XATTR_REMOVE,
};

/// filer_pb::PosixLockOp values we use (TRY_LOCK=0, UNLOCK=1, KEEP_ALIVE=5).
const POSIX_OP_KEEP_ALIVE: i32 = 5;
/// Held advisory locks per key, kept so the keepalive task can re-assert the
/// session's leases before the filer's TTL expires.
type LockTable = std::sync::Arc<std::sync::Mutex<HashMap<String, Vec<PosixLockRange>>>>;

fn lock_key(path: &str) -> String {
    format!("s3.fuse.lock:{path}")
}

const XATTR_PREFIX: &str = "xattr-";

/// The single-slot read-entry cache — (path, entry, cache time) — plus an
/// invalidation GENERATION. The subscriber bumps the generation and clears the
/// slot on any other-client event BEFORE pushing the kernel invalidation (see
/// invalidate.rs); local mutations bump it too. The read path snapshots the
/// generation before resolving an entry and stores the result only if it is
/// unchanged: a slow read that resolved the pre-change entry would otherwise
/// re-cache it AFTER the eviction — resurrecting the stale chunk list with no
/// further push coming. (The same snapshot-and-recheck the kernel module does
/// with its per-inode cache_gen around slow getattr upcalls.)
#[derive(Default)]
pub(crate) struct ReadEntryCache {
    inner: Mutex<(u64, Option<(String, Entry, i64)>)>,
}

impl ReadEntryCache {
    /// Generation snapshot plus a clone of the slot if it caches `path`,
    /// atomically (the snapshot must precede the entry resolution it guards).
    fn snapshot_for(&self, path: &str) -> (u64, Option<(Entry, i64)>) {
        let g = self.inner.lock().unwrap();
        let hit = match &g.1 {
            Some((p, e, ts)) if p == path => Some((e.clone(), *ts)),
            _ => None,
        };
        (g.0, hit)
    }

    /// Local mutation of `path`: bump the generation (refusing any in-flight
    /// racer's store), and drop the slot if it caches this path.
    fn invalidate_path(&self, path: &str) {
        let mut g = self.inner.lock().unwrap();
        g.0 += 1;
        if g.1.as_ref().is_some_and(|(p, _, _)| p == path) {
            g.1 = None;
        }
    }

    /// Remote change (any path): bump the generation and drop the slot.
    pub(crate) fn invalidate_all(&self) {
        let mut g = self.inner.lock().unwrap();
        g.0 += 1;
        g.1 = None;
    }

    /// Store `entry` only if no invalidation landed since `gen` was
    /// snapshotted — a racer's entry may predate that invalidation.
    fn store_if(&self, gen: u64, path: &str, entry: Entry, ts: i64) {
        let mut g = self.inner.lock().unwrap();
        if g.0 == gen {
            g.1 = Some((path.to_string(), entry, ts));
        }
    }
}

/// Legacy READDIR batch, sent when the kernel doesn't advertise a capacity
/// (`req.size == 0`, pre-negotiation kernels).
const MAX_DIRENTS: usize = 32;
/// Upper bound on a kernel-advertised READDIR batch (`req.size`). Keeps a bad
/// value from ballooning the reply; 512 dirents ≈ 172 KiB, well inside the
/// ring slot buffer.
const MAX_DIRENTS_CAP: usize = 512;

#[derive(Parser, Debug)]
#[command(name = "sw-kd", about = "SeaweedFS kernel-module userspace daemon")]
pub struct Args {
    /// Filer gRPC address, host:port.
    #[arg(long, default_value = "127.0.0.1:18888")]
    pub filer: String,
    /// Character device exposed by the kernel module.
    #[arg(long, default_value = "/dev/seaweedvfs")]
    pub dev: String,
    /// Serve advisory locks (flock) through the filer's distributed lock service
    /// so they are honoured across mounts/clients. Requires the kernel module
    /// loaded with `distributed_locks=1`. Off by default (local-only VFS locks).
    ///
    /// This is the *advisory* half of distributed locking, and it is free until
    /// an application takes a lock. The write half — one mount writing a file at
    /// a time — is a separate concern this daemon does not implement (sw-fuse
    /// spells it `--dlm-writes`; the Go mount bundles both under `-dlm`). The
    /// `--dlm-locks` alias names the halves consistently; the original spelling
    /// keeps working, so deployed configs and the module parameter are unchanged.
    #[arg(long, visible_alias = "dlm-locks")]
    pub distributed_locks: bool,
    /// Drive the channel with an io_uring_cmd ring (ublk-style) instead of
    /// read()/write() syscalls. Opt-in while the ring is proven out; the kernel
    /// module supports both and latches the transport per open.
    #[arg(long)]
    pub io_uring: bool,
    /// Upload chunk size in MiB, capped by the filer's `max_mb`. 0 uses the
    /// default (2 MiB), which uploads much faster than the filer's typical 4 MiB.
    #[arg(long, default_value_t = 0)]
    pub chunk_mb: u32,
    /// Whole-chunk read-cache capacity in MiB. Bounds resident read-prefetch
    /// memory; a browse/metadata-heavy mount can run a much smaller cache than a
    /// streaming one. 0 disables the read cache.
    #[arg(long, default_value_t = DEFAULT_CHUNK_CACHE_MB)]
    pub chunk_cache_mb: u32,
}

/// Seal (upload + free) staged chunks once this many full chunks accumulate, so
/// the uploads run concurrently — matching the old flush's batch parallelism —
/// while resident memory stays ~this × chunk_size instead of the whole file.
const WRITE_SEAL_BATCH: usize = 8;
/// Force-seal staged data above this resident size even if no chunk is full, so a
/// sparse/random writer that never completes a chunk can't grow unbounded.
const MAX_STAGED_BYTES: usize = 64 * 1024 * 1024;
/// A write() seals full chunks in the background and returns without waiting for
/// the upload, so staging the next batch overlaps uploading this one. The writer
/// may get this many bytes ahead of the in-flight uploads before it backpressures,
/// bounding resident memory while keeping the volume server saturated.
const MAX_INFLIGHT_SEAL_BYTES: usize = 64 * 1024 * 1024;
/// Default upload chunk size (MiB) when `--chunk-mb` is unset. Smaller chunks
/// upload markedly faster than the filer's typical `max_mb` (4 MiB) — more,
/// smaller needles parallelize better through the volume HTTP path (~2.4x on a
/// 1 GiB write in testing). 2 MiB matches the Go mount's `chunkSizeLimitMB`.
const DEFAULT_CHUNK_MB: u32 = 2;

/// Default whole-chunk read-cache capacity (MiB) when `--chunk-cache-mb` is
/// unset. This is resident, capacity-bounded LRU memory (not a leak): it holds
/// prefetched/recently-read immutable needles so sequential reads and repeated
/// reads hit memory. A large fraction of a streaming mount's RSS is this cache;
/// lower it with `--chunk-cache-mb` on a memory-constrained or browse-heavy mount.
const DEFAULT_CHUNK_CACHE_MB: u32 = 256;

/// Streaming write buffer of a file, which all its names share. Stages dirty
/// bytes by chunk and seals completed chunks to overlay `FileChunk`s *during* the write (uploading + then
/// freeing them), so resident memory stays bounded (a few chunks) regardless of
/// file size — instead of holding the whole file. On flush the partial tail is
/// sealed and the session's chunks are appended to the entry in one UpdateEntry
/// (newest wins by `modified_ts_ns`; fully-shadowed chunks are dropped).
struct WriteBuf {
    /// The paths it was written through. One can name another file since: compare
    /// `ino_for_entry`.
    names: BTreeSet<String>,
    /// The paths that a copy was put at, says an event. It can be late, so the next
    /// request looks the file up, and a save still tries those in `names`.
    replaced: BTreeSet<String>,
    /// Counts the events for `replaced`, to notice one that comes during a lookup.
    replacements: u64,
    /// What renames here turned into one of `names`. A descriptor of another mount
    /// can still have such a name.
    old_names: BTreeSet<String>,
    /// The hard link id of the file, which a copy does not have. Empty if the file had
    /// none when it was read or last saved.
    link: Vec<u8>,
    stager: StreamingWriteBuffer,
    /// Overlay chunks uploaded this session, not yet persisted to the filer.
    uploaded: Vec<FileChunk>,
    /// The entry's committed chunks captured at first write, for read overlay.
    base: Vec<FileChunk>,
    /// Session has changes not yet persisted via UpdateEntry.
    dirty: bool,
    /// Another client changed the file while this was dirty. The flush drops it.
    outdated: bool,
    /// A RELEASE could not save it and left it to the other writers.
    kept: bool,
    /// Set by a truncate, until the flush: where the chunks stored at the time
    /// end now, by file id. The flush leaves others alone, as another client
    /// wrote them later.
    cuts: Option<HashMap<String, u64>>,
    /// The first save with the `cuts` that got no answer: the entry it changed,
    /// and the size it sent.
    sent_cuts: Option<(Entry, u64)>,
    /// The file's size when the session began, last saved or was truncated.
    saved_size: u64,
    /// The saves since then that got no answer.
    sent: Vec<SentSave>,
    /// Inline content of the entry the session began with, staged since.
    inline: Vec<u8>,
    /// The mtime set since the last write, which the flush keeps.
    mtime: Option<(i64, i32)>,
    /// Chunk indices whose bytes are uploading in a background seal. They stay in
    /// the stager (readable) until the upload confirms; a write that would modify
    /// one waits for that seal so its bytes aren't dropped underfoot.
    sealing: HashSet<u64>,
    /// Resident bytes held by in-flight background seals, for write backpressure.
    inflight_bytes: usize,
}

impl WriteBuf {
    /// Start a buffer from the entry's current state. The existing size seeds the
    /// logical size; inline small-file content is staged so it survives as a
    /// chunk; a large chunked file loads only its chunk *metadata*, not its data.
    fn from_entry(entry: &Entry, chunk_size: usize) -> Self {
        let size = entry.attributes.as_ref().map_or(0, |a| a.file_size);
        let mut stager = StreamingWriteBuffer::with_size(chunk_size, size);
        if !entry.content.is_empty() {
            stager.write(0, &entry.content);
        }
        WriteBuf {
            names: BTreeSet::new(),
            replaced: BTreeSet::new(),
            replacements: 0,
            old_names: BTreeSet::new(),
            link: entry.hard_link_id.clone(),
            stager,
            uploaded: Vec::new(),
            base: entry.chunks.clone(),
            dirty: false,
            outdated: false,
            kept: false,
            cuts: None,
            sent_cuts: None,
            saved_size: size,
            sent: Vec::new(),
            inline: entry.content.clone(),
            mtime: None,
            sealing: HashSet::new(),
            inflight_bytes: 0,
        }
    }

    /// Whether `path` is known to name the file.
    fn is_named(&self, path: &str) -> bool {
        self.names.contains(path) && !self.replaced.contains(path)
    }

    /// The names follow a rename here, also those below a directory. `replacements` is
    /// the count before it, if there was a buffer: a mark made since can be of a copy
    /// that was renamed.
    fn renamed(&mut self, old: &str, new: &str, replacements: Option<u64>) {
        for n in std::mem::take(&mut self.names) {
            let Some(moved) = rekey_renamed(old, new, &n) else {
                self.names.insert(n);
                continue;
            };
            if self.replaced.remove(&n) {
                self.replaced.insert(moved.clone());
            } else if replacements == Some(self.replacements) {
                self.replaced.remove(&moved);
            }
            self.names.insert(moved);
            self.old_names.insert(n);
        }
    }

    /// Whether `entry`, which has the inode, is of a copy.
    fn is_copy(&self, entry: &Entry) -> bool {
        !self.link.is_empty() && entry.hard_link_id != self.link
    }

    /// A synthetic entry exposing the file's currently-readable committed content
    /// (base chunks + session-uploaded overlay chunks) for the read path. Staged
    /// (not-yet-uploaded) bytes are overlaid separately by [`StreamingWriteBuffer::overlay_read`].
    fn read_view(&self) -> Entry {
        let mut chunks = self.base.clone();
        chunks.extend(self.uploaded.iter().cloned());
        Entry {
            chunks,
            content: Vec::new(),
            attributes: Some(FuseAttributes {
                file_size: self.stager.size(),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    /// Truncate to `new_size`: trim staged bytes AND the already-sealed
    /// `uploaded`/`base` chunks, so data beyond the new end can't reappear in a
    /// hole if the file is later grown or sparse-written.
    fn truncate(&mut self, new_size: u64, stored: &Entry) {
        self.stager.truncate(new_size);
        self.saved_size = new_size;
        let cuts_stored = self.cuts_stored(stored).is_some();
        self.sent_cuts = None;
        if SentSave::settle(&mut self.sent, &mut self.uploaded, stored) || cuts_stored {
            self.base = stored.chunks.clone();
            self.inline.clear();
        }
        if new_size == 0 {
            self.inline = stored.content.clone();
        }
        let cuts = self.cuts.get_or_insert_with(HashMap::new);
        cuts.values_mut().for_each(|end| *end = new_size.min(*end));
        for id in stored.chunks.iter().filter_map(file_id_string) {
            cuts.entry(id).or_insert(new_size);
        }
        trim_chunks(&mut self.base, new_size);
        trim_chunks(&mut self.uploaded, new_size);
    }

    /// The size sent with the `cuts` if `entry` shows that they need not be made
    /// again: nothing is left to cut, and there was before, or another client set
    /// the size since. It did if the file is shorter, or longer without a chunk up
    /// to its end, which an append leaves.
    fn cuts_stored(&self, entry: &Entry) -> Option<u64> {
        let ((read, size), cuts) = (self.sent_cuts.as_ref()?, self.cuts.as_ref()?);
        let end_of = |c: &FileChunk| c.offset.max(0) as u64 + c.size;
        let uncut = |e: &Entry| {
            let beyond = |c: &FileChunk| {
                let cut = file_id_string(c).and_then(|id| cuts.get(&id));
                cut.is_some_and(|&end| end_of(c) > end)
            };
            !e.content.is_empty() || e.chunks.iter().any(beyond)
        };
        let size_of = |e: &Entry| e.attributes.as_ref().map_or(0, |a| a.file_size);
        let (now, before) = (size_of(entry), size_of(read));
        let set = now < before || now > before && entry.chunks.iter().all(|c| end_of(c) < now);
        let stored = !uncut(entry) && (uncut(read) || set);
        stored.then_some(*size)
    }

    /// Add what the session has not saved to `entry`, as the filer has it now.
    fn apply(&self, entry: &mut Entry, mtime: (i64, i32)) -> Result<(), InlineChanged> {
        let cuts_stored = self.cuts_stored(entry);
        let inline = match cuts_stored {
            Some(_) => &[],
            None => self.inline.as_slice(),
        };
        let writes = UnsavedWrites {
            uploaded: &self.uploaded,
            inline,
            saved_size: cuts_stored.unwrap_or(self.saved_size),
            size: self.stager.size(),
            sent: &self.sent,
            mtime: Some(mtime),
        };
        // A save that was stored has made the cuts.
        if let Some(cuts) = self
            .cuts
            .as_ref()
            .filter(|_| cuts_stored.is_none())
            .filter(|_| SentSave::stored(&self.sent, &self.uploaded, entry).is_none())
        {
            let mut size = self.saved_size;
            entry.chunks.retain_mut(|c| {
                let cut = file_id_string(c).and_then(|id| cuts.get(&id));
                if cut.is_none() {
                    size = size.max(c.offset.max(0) as u64 + c.size);
                }
                cut.is_none_or(|&end| trim_chunk(c, end))
            });
            entry.attributes.get_or_insert_default().file_size = size;
        }
        writes.apply(entry)
    }

    /// The session goes on from the `entry` just stored.
    fn saved(&mut self, entry: &Entry) {
        self.link = entry.hard_link_id.clone();
        self.saved_size = entry.attributes.as_ref().map_or(0, |a| a.file_size);
        self.stager.truncate(self.saved_size);
        self.base = compact_shadowed(entry.chunks.clone());
        self.uploaded.clear();
        self.inline.clear();
        self.sent.clear();
        self.cuts = None;
        self.sent_cuts = None;
        self.dirty = false;
    }
}

/// Tells the files with unsaved changes apart. A copy can have the inode of the
/// original, in another bucket or in the same one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct FileKey {
    /// A hash of the bucket's directory.
    bucket: u64,
    ino: u64,
    /// Another number for each write buffer, from 1.
    copy: u64,
}

impl FileKey {
    fn new(dir_buckets: &str, path: &str, ino: u64) -> Self {
        let mut hasher = DefaultHasher::new();
        bucket_dir(dir_buckets, path).hash(&mut hasher);
        let bucket = hasher.finish();
        Self {
            bucket,
            ino,
            copy: 0,
        }
    }
}

type WriteBufs = Arc<Mutex<BTreeMap<FileKey, WriteBuf>>>;

/// The buffers of a file and its copies, given the key without `copy`.
fn copies(
    bufs: &BTreeMap<FileKey, WriteBuf>,
    file: FileKey,
) -> impl Iterator<Item = (&FileKey, &WriteBuf)> {
    let last = FileKey {
        copy: u64::MAX,
        ..file
    };
    bufs.range(file..=last)
}

/// The names of the files that were linked here lately. The forwarding index has
/// them only once the follower has seen the event, and a descriptor whose name is
/// removed right after the link needs another one before that.
#[derive(Default)]
struct Links(Mutex<VecDeque<(FileKey, Vec<String>)>>);

impl Links {
    const FILES: usize = 1024;

    fn note(&self, file: FileKey, old: &str, new: &str) {
        let mut files = self.0.lock().unwrap();
        let known = files.iter().position(|(f, _)| *f == file);
        let mut names = known
            .and_then(|i| files.remove(i))
            .map_or_else(Vec::new, |(_, names)| names);
        names.retain(|n| n != old && n != new);
        names.extend([old.to_string(), new.to_string()]);
        if names.len() > fwd::MAX_LINK_PATHS {
            names.drain(..names.len() - fwd::MAX_LINK_PATHS);
        }
        files.push_back((file, names));
        if files.len() > Self::FILES {
            files.pop_front();
        }
    }

    fn renamed(&self, old: &str, new: &str) {
        for (_, names) in self.0.lock().unwrap().iter_mut() {
            for n in names {
                if let Some(moved) = rekey_renamed(old, new, n) {
                    *n = moved;
                }
            }
        }
    }

    fn of(&self, file: FileKey) -> Vec<String> {
        let files = self.0.lock().unwrap();
        let known = files.iter().find(|(f, _)| *f == file);
        known.map_or_else(Vec::new, |(_, names)| names.clone())
    }
}

/// Daemon state, cloned per request so handlers run concurrently. Networking
/// clients are cheap clones (HTTP/2 multiplexes); the caches are interior-mutable
/// (`Arc<Mutex<…>>`) so all clones share them. No inode map — stateless on paths.
#[derive(Clone)]
struct State {
    client: FilerClient,
    volumes: VolumeReader,
    writer: Writer,
    bufs: WriteBufs,
    /// Held shared by a rename or unlink until the names in `bufs` are right again.
    names_change: Arc<tokio::sync::RwLock<()>>,
    saves: Arc<Saves>,
    links: Arc<Links>,
    chunk_size: usize,
    /// Volume class used for STATFS (filer Statistics RPC), from filer config.
    collection: String,
    replication: String,
    dir_buckets: String,
    /// Objects whose handles went to NFS clients, for the filer to index.
    indexer: index::Indexer,
    /// Transient one-directory listing window so a multi-batch readdir lists the
    /// filer once per page instead of once per batch (O(n^2)). Best-effort and
    /// rebuilt on demand, so it doesn't compromise the stateless/restart model.
    readdir_cache: Arc<Mutex<Option<DirStream>>>,
    /// Transient last-read file entry (path, entry, cached-at ns). A sequential
    /// read issues one READ upcall per chunk; without this the daemon would
    /// re-`lookup_entry` (a filer RPC) on every chunk just to re-read the same
    /// chunk list. Short TTL + invalidated on local writes; bounded staleness
    /// matches the kernel's 1s attr cache.
    read_entry: Arc<ReadEntryCache>,
    /// Files poisoned by an ambiguous write (commit status unknown):
    /// retrying could duplicate data, so later writes fail.
    fatal_writes: Arc<Mutex<HashMap<FileKey, String>>>,
    /// Distributed advisory locking (off unless --distributed-locks).
    dlm: bool,
    /// Per-mount session id namespacing this client's lock owners on the filer.
    sid: u64,
    /// Per-mount signature stamped on our filer mutations, so the metadata
    /// subscription can skip our own changes and only push-invalidate remote ones.
    signature: i32,
    /// Held locks (for keepalive); shared with the keepalive task.
    locks: LockTable,
    /// Woken whenever a background seal finishes, so a writer waiting on
    /// backpressure or a sealing chunk — and flush/truncate waiting for all seals
    /// to land — can re-check its condition.
    seal_notify: Arc<tokio::sync::Notify>,
    /// Held shared by each request until the module has its reply. The shutdown takes
    /// it for good, so what arrives later goes unanswered and fails when the device
    /// closes.
    serving: Arc<tokio::sync::RwLock<()>>,
    /// Orders what the kernel module is told of unsaved changes. Starts at the
    /// time, to be above what the last daemon told. Moved under the `bufs` lock.
    save_count: Arc<AtomicU64>,
    /// Counts the events that can have put a copy at a name. Moved under the `bufs` lock.
    copies_told: Arc<AtomicU64>,
    /// Inodes for the module to forget what it read from outdated write buffers.
    outdated: tokio::sync::mpsc::UnboundedSender<u64>,
}

impl State {
    fn key(&self, path: &str, ino: u64) -> FileKey {
        FileKey::new(&self.dir_buckets, path, ino)
    }

    /// The files with a write buffer that a request works on: the one with the inode
    /// `ino` and the name `path`, or those written through `path` if the kernel did
    /// not send `ino`.
    async fn buffered(&self, path: &str, mut ino: u64) -> Result<Vec<FileKey>> {
        if ino <= 1 {
            let mut files = written_through(&self.bufs, path);
            let written = !files.is_empty();
            {
                let bufs = self.bufs.lock().unwrap();
                files.retain(|f| bufs.get(f).is_some_and(|b| b.is_named(path)));
            }
            if !written || !files.is_empty() {
                return Ok(files);
            }
            // The event of another file can have marked the name.
            ino = self.inode(path, ino).await?;
        }
        let mut names_settled = None;
        'lookup: loop {
            let mut others = Vec::new();
            for (file, b) in copies(&self.bufs.lock().unwrap(), self.key(path, ino)) {
                if b.is_named(path) {
                    return Ok(vec![*file]);
                }
                let marked = |n: &String| (n.clone(), b.replaced.contains(n));
                let names: Vec<_> = b.names.iter().map(marked).collect();
                let was_named = b.old_names.contains(path);
                others.push((*file, names, was_named, b.link.clone(), b.replacements));
            }
            if others.is_empty() {
                return Ok(Vec::new());
            }
            // Another name of a file written to, or a copy: a hard link has the same
            // link id. A name that is gone was a link if there are links.
            let entry = self.lookup_inode(path, ino).await?;
            let mut moved = None;
            for (file, names, was_named, link, replacements) in others {
                if let Some(e) = entry.as_ref().filter(|_| !link.is_empty()) {
                    if e.hard_link_id == link {
                        if let Some(b) = self.bufs.lock().unwrap().get_mut(&file) {
                            if b.replacements != replacements {
                                continue 'lookup;
                            }
                            b.replaced.remove(path);
                        }
                        return Ok(vec![file]);
                    }
                    continue;
                }
                let mut named = false;
                for (name, replaced) in &names {
                    // Another client can have put a copy at one of the names.
                    let Some(other) = self.lookup_inode(name, ino).await? else {
                        continue;
                    };
                    named = true;
                    let linked = if link.is_empty() {
                        !replaced && !other.hard_link_id.is_empty()
                    } else {
                        other.hard_link_id == link
                    };
                    if match &entry {
                        Some(e) => linked && e.hard_link_id == other.hard_link_id,
                        None => linked || was_named && link.is_empty(),
                    } {
                        return Ok(vec![file]);
                    }
                }
                if !named {
                    moved = moved.or(Some(file));
                }
            }
            // Its names are gone, so another client renamed the file to `path`. Or
            // they are being changed here: look again after that.
            if moved.is_none() || names_settled.is_some() {
                return Ok(moved.into_iter().collect());
            }
            names_settled = Some(self.names_change.write().await);
        }
    }

    /// As `buffered`, but with the inode of the entry if the kernel did not send `ino`,
    /// to find a file written through another name.
    async fn buffered_by_inode(&self, path: &str, ino: u64) -> Result<Vec<FileKey>> {
        self.buffered(path, self.inode(path, ino).await?).await
    }

    /// `ino`, or the inode of the entry at `path` if the kernel did not send it.
    async fn inode(&self, path: &str, ino: u64) -> Result<u64> {
        if ino > 1 {
            return Ok(ino);
        }
        let (dir, name) = split_path(path);
        let entry = self.client.clone().lookup_entry(dir, name).await?;
        Ok(entry.map_or(ino, |e| ino_for_entry(path, &e)))
    }

    /// The entry at `path` if it has the inode `ino`.
    async fn lookup_inode(&self, path: &str, ino: u64) -> Result<Option<Entry>> {
        let (dir, name) = split_path(path);
        let entry = self.client.clone().lookup_entry(dir, name).await?;
        Ok(entry.filter(|e| ino_for_entry(path, e) == ino))
    }

    /// The key for a new write buffer. A file that was poisoned stays so: it gets the
    /// key of the buffer that was.
    fn new_key(&self, path: &str, ino: u64) -> FileKey {
        static COPIES: AtomicU64 = AtomicU64::new(1);
        let file = self.key(path, ino);
        let bufs = self.bufs.lock().unwrap();
        let fatal = self.fatal_writes.lock().unwrap();
        let mut poisoned = fatal.keys().filter(|f| FileKey { copy: 0, ..**f } == file);
        match poisoned.find(|f| !bufs.contains_key(f)) {
            Some(gone) => *gone,
            None => FileKey {
                copy: COPIES.fetch_add(1, Ordering::Relaxed),
                ..file
            },
        }
    }

    /// Say in `reply` whether the inode has changes left to save. The kernel module
    /// does not tell copies apart.
    fn tell_saved(&self, reply: SwvfsReply, path: &str, ino: u64) -> SwvfsReply {
        let bufs = self.bufs.lock().unwrap();
        let saved = !(copies(&bufs, self.key(path, ino)).any(|(_, b)| b.dirty)
            || bufs.iter().any(|(f, b)| f.ino == ino && b.dirty));
        let count = self.save_count.fetch_add(1, Ordering::Relaxed) + 1;
        reply.saved(saved, count)
    }
}

fn written_through(bufs: &Mutex<BTreeMap<FileKey, WriteBuf>>, path: &str) -> Vec<FileKey> {
    let bufs = bufs.lock().unwrap();
    let named = bufs.iter().filter(|(_, b)| b.names.contains(path));
    named.map(|(file, _)| *file).collect()
}

/// A directory listing in progress: the one page of entries currently in hand,
/// plus where it sits in the listing. Each page replaces the last, so a readdir
/// costs one page of memory whatever the directory's size — a directory of
/// millions of entries would otherwise be gigabytes of decoded `Entry` resident
/// for as long as the slot holds it.
struct DirStream {
    dir: String,
    entries: Vec<Entry>,
    /// Offset of `entries[0]` within the listing.
    base: usize,
    /// Snapshot the filer echoed for this listing. Carried across pages, though
    /// the filer does not isolate the listing on it (see `list_entries_page`),
    /// so a directory mutated mid-readdir can drop or repeat an entry.
    snapshot_ts_ns: i64,
    /// Name the next page resumes after.
    cursor: String,
    /// `entries` runs to the end of the directory.
    eof: bool,
}

/// Read-entry cache validity (ns); matches the kernel's 1s attr TTL.
const READ_ENTRY_TTL_NS: i64 = 1_000_000_000;

/// Split a full path into `(directory, name)`.
fn split_path(path: &str) -> (&str, &str) {
    match path.rfind('/') {
        Some(0) => ("/", &path[1..]),
        Some(i) => (&path[..i], &path[i + 1..]),
        None => ("/", path),
    }
}

/// Whether `e` reports a write whose commit state is unknown. The marker is
/// normally attached as an anyhow context (`.context(CommitAmbiguous)`), and a
/// context sits inside anyhow's own
/// wrapper, so `chain().any(is::<_>)` cannot see it; `downcast_ref` looks
/// through the contexts. The chain check still covers a plain source error.
fn is_commit_unknown_error(e: &anyhow::Error) -> bool {
    e.downcast_ref::<sw_client::CommitAmbiguous>().is_some()
        || e.chain()
            .any(|cause| cause.is::<sw_client::CommitAmbiguous>())
}

fn remember_fatal_write(st: &State, file: FileKey, error: &anyhow::Error) {
    st.fatal_writes
        .lock()
        .unwrap()
        .insert(file, format!("{error:#}"));
}

fn fatal_write_reason(st: &State, file: FileKey) -> Option<String> {
    st.fatal_writes.lock().unwrap().get(&file).cloned()
}

/// Drop chunks at/after `size` and trim a straddling chunk to end at `size`,
/// in place (u64 math, so no overflow on a huge size).
fn trim_chunks(chunks: &mut Vec<FileChunk>, size: u64) {
    chunks.retain_mut(|c| trim_chunk(c, size));
}

/// False if nothing of the chunk is before `size`.
fn trim_chunk(c: &mut FileChunk, size: u64) -> bool {
    let left = size.saturating_sub(c.offset.max(0) as u64);
    c.size = c.size.min(left);
    left > 0
}

fn truncate_entry(entry: &mut Entry, new_size: u64) {
    trim_chunks(&mut entry.chunks, new_size);
    if entry.content.len() as u64 > new_size {
        entry.content.truncate(new_size as usize);
    }
    if let Some(a) = entry.attributes.as_mut() {
        a.file_size = new_size;
    }
}

fn attr_from_entry(ino: u64, entry: &Entry) -> SwvfsAttr {
    let a = entry.attributes.clone().unwrap_or_default();
    let mut m = mode::go_mode_to_linux(a.file_mode);
    if entry.is_directory {
        m = (m & !mode::S_IFMT) | mode::S_IFDIR;
        if stores_dir_inos() {
            m |= MODE_STORED_INO;
        }
    } else if !entry
        .extended
        .contains_key(&format!("{XATTR_PREFIX}security.capability"))
    {
        m |= MODE_NO_CAPS;
    }
    let nlink = if entry.is_directory {
        2
    } else {
        entry.hard_link_counter.max(1) as u32
    };
    SwvfsAttr {
        ino,
        size: a.file_size,
        mtime_sec: a.mtime,
        ctime_sec: a.ctime,
        atime_sec: a.atime,
        mode: m,
        uid: a.uid,
        gid: a.gid,
        nlink,
        // For directories rdev is meaningless as a device: it carries the
        // 32-bit generation instead (see dir_gen), which the kernel stores in
        // i_generation and embeds in directory handles.
        rdev: match m & mode::S_IFMT {
            mode::S_IFDIR => dir_gen(entry),
            mode::S_IFREG | mode::S_IFLNK if LINK_IDS.load(Ordering::Relaxed) => link_id(entry),
            _ => a.rdev,
        },
        mtime_nsec: a.mtime_ns.max(0) as u32,
        ctime_nsec: a.ctime_ns.max(0) as u32,
        atime_nsec: a.atime_ns.max(0) as u32,
    }
}

/// A directory's GENERATION: a 32-bit fold of its stored `attributes.inode`
/// (assigned by the filer at creation from path+create-time, preserved across
/// renames, fresh on recreate). For a kernel module that has the path hash of a
/// directory as its `st_ino`. It travels separately — in `swvfs_attr.rdev`,
/// meaningless for dirs — into the kernel's standard 32-bit `i_generation`, and from there into
/// directory handles. 0 = unknown (no stored inode / legacy handle): callers
/// must treat it as "don't check". 32 bits matches mainstream NFS practice
/// (ext4's i_generation); a recreate collision is p≈2^-32 vs certain before.
pub(crate) fn dir_gen(entry: &Entry) -> u32 {
    let i = entry.attributes.as_ref().map_or(0, |a| a.inode);
    let g = (i ^ (i >> 32)) as u32;
    g // 0 stays 0 = "no generation"
}

/// Tells the names of one hard-linked file from those of a copy, which can have
/// the same inode number: the same for all names, and 0 without a hard link id.
fn link_id(entry: &Entry) -> u32 {
    if entry.hard_link_id.is_empty() {
        return 0;
    }
    let id = proto::ino_for_bytes(&entry.hard_link_id);
    ((id ^ (id >> 32)) as u32).max(1)
}

/// Does `entry` satisfy the GETATTR handle identity? `mode` is the type the
/// handle expected (`proto::GETATTR_FILE`/`GETATTR_DIR`; 0 = an older kernel
/// that sent none, so the type is inferred from `entry`). The **type change is
/// rejected first**, independent of the identity value: otherwise a file
/// crafted with `inode == an old directory's generation` (clients may choose
/// their own non-zero inodes) would satisfy that directory's handle. Then
/// identity, with a type-specific "unstamped" sentinel:
/// - A **directory**'s `expected_ino` is its generation (`dir_gen`), a raw
///   32-bit fold where ONLY 0 means "no generation". 1 is a *legitimate*
///   generation (`dir_gen` folds e.g. a client-pinned inode of 1 to 1), so it
///   must be validated — matching `fwd::verify` and the kernel's `walk_verify`,
///   which both key accept-any off `== 0`, not `<= 1`.
/// - A **file**'s `expected_ino` is its inode, where both 0 (unstamped /
///   old-kernel padding) and 1 (root, never a file) are reserved.
fn getattr_identity_ok(path: &str, expected_ino: u64, mode: u32, entry: &Entry) -> bool {
    if mode == proto::GETATTR_FILE && entry.is_directory {
        return false;
    }
    if mode == proto::GETATTR_DIR && !entry.is_directory {
        return false;
    }
    if entry.is_directory {
        expected_ino == 0 || u64::from(dir_gen(entry)) == expected_ino
    } else {
        expected_ino <= 1 || ino_for_entry(path, entry) == expected_ino
    }
}

/// The object type a SETXATTR/GETXATTR/LISTXATTR request expects, for
/// [`getattr_identity_ok`]. These ops can't use `req.mode` (SETXATTR needs it
/// for the xattr flags), so the directory case rides the `EXPECT_DIR` valid
/// bit; a file carries its inode in `expected_ino`, and an older untyped kernel
/// (no bit, no inode) maps to 0 = accept.
fn expect_type(req: &SwvfsReq) -> u32 {
    if req.valid & EXPECT_DIR != 0 {
        proto::GETATTR_DIR
    } else if req.expected_ino > 1 {
        proto::GETATTR_FILE
    } else {
        0
    }
}

/// Whether the kernel module takes the stored numbers of directories. One that
/// does not finds the inode of a directory by the hash of its path.
static STORED_DIR_INOS: AtomicBool = AtomicBool::new(false);

/// Whether the kernel module takes the `link_id` of files.
static LINK_IDS: AtomicBool = AtomicBool::new(false);

pub(crate) fn stores_dir_inos() -> bool {
    STORED_DIR_INOS.load(Ordering::Relaxed)
}

fn read_kernel_features() {
    let status = std::fs::read_to_string("/proc/fs/seaweedvfs/status").unwrap_or_default();
    let has = |feature| {
        status
            .lines()
            .filter_map(|line| line.strip_prefix("features:"))
            .any(|features| features.split_whitespace().any(|f| f == feature))
    };
    STORED_DIR_INOS.store(has(FEATURE_STORED_DIR_INO), Ordering::Relaxed);
    LINK_IDS.store(has(proto::FEATURE_LINK_ID), Ordering::Relaxed);
}

/// Inode number for an existing entry: the one stored with it (see
/// [`shown_inode`]), but the path hash for a directory if the kernel module
/// needs that.
fn ino_for_entry(path: &str, entry: &Entry) -> u64 {
    ino_of(path, entry, stores_dir_inos())
}

fn ino_of(path: &str, entry: &Entry, stored_dir_inos: bool) -> u64 {
    if path == "/" || entry.is_directory && !stored_dir_inos {
        ino_for(path)
    } else {
        shown_inode(path, entry)
    }
}

fn dirent_type(entry: &Entry) -> u32 {
    if entry.is_directory {
        libc::DT_DIR as u32
    } else {
        let t = mode::go_type_to_linux(entry.attributes.as_ref().map_or(0, |a| a.file_mode));
        match t {
            mode::S_IFLNK => libc::DT_LNK as u32,
            mode::S_IFIFO => libc::DT_FIFO as u32,
            mode::S_IFSOCK => libc::DT_SOCK as u32,
            mode::S_IFBLK => libc::DT_BLK as u32,
            mode::S_IFCHR => libc::DT_CHR as u32,
            _ => libc::DT_REG as u32,
        }
    }
}

/// Map a filer error message to an errno.
fn errno_for(msg: &str) -> i32 {
    if msg.contains("not empty") || msg.contains("non-empty") {
        libc::ENOTEMPTY
    } else if msg.contains("exist") {
        libc::EEXIST
    } else {
        libc::EIO
    }
}

/// `attr_from_entry` with the size written so far: the kernel takes the size of
/// any reply, and the stored entry has it only after the flush.
fn unflushed_attr(st: &State, path: &str, entry: &Entry, file: Option<FileKey>) -> SwvfsAttr {
    let ino = ino_for_entry(path, entry);
    let mut attr = attr_from_entry(ino, entry);
    // A saved buffer may be behind what other clients wrote.
    let bufs = st.bufs.lock().unwrap();
    if let Some(b) = file.and_then(|f| bufs.get(&f)).filter(|b| b.dirty) {
        attr.size = b.stager.size();
    }
    attr
}

/// The reply to a LOOKUP or GETATTR that found `entry` at `path`.
async fn attr_reply(st: &State, req: &SwvfsReq, path: &str, entry: &Entry) -> SwvfsReply {
    match st.buffered(path, ino_for_entry(path, entry)).await {
        Ok(files) => {
            let mut reply = SwvfsReply::ok(req.tag);
            reply.attr = unflushed_attr(st, path, entry, files.first().copied());
            reply
        }
        Err(e) => {
            log::error!("getattr {path}: {e:#}");
            SwvfsReply::err(req.tag, -libc::EIO)
        }
    }
}

/// When each inode was last saved, counted in saves of the mount. Inodes may share
/// a slot, which only makes a reader ask once more. Outlives the write buffers.
struct Saves {
    count: AtomicU64,
    last: [AtomicU64; 1024],
}

impl Saves {
    fn new() -> Self {
        Saves {
            count: AtomicU64::new(0),
            last: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }

    fn slot(&self, ino: u64) -> &AtomicU64 {
        &self.last[(ino % self.last.len() as u64) as usize]
    }

    fn now(&self) -> u64 {
        self.count.load(Ordering::SeqCst)
    }

    /// Call after the entry is stored and before its buffer stops being dirty.
    fn note(&self, ino: u64) {
        let n = self.count.fetch_add(1, Ordering::SeqCst) + 1;
        self.slot(ino).fetch_max(n, Ordering::SeqCst);
    }

    fn since(&self, start: u64, ino: u64) -> bool {
        self.slot(ino).load(Ordering::SeqCst) > start
    }
}

/// LOOKUP and GETATTR run beside a FLUSH. If one saves the file meanwhile, the entry
/// may be from before it, and the buffer no longer tells the size: ask again.
async fn handle_attr(st: &mut State, req: &SwvfsReq, path: &str) -> (SwvfsReply, Vec<u8>) {
    loop {
        let start = st.saves.now();
        let answer = if req.op == OP_LOOKUP {
            handle_lookup(st, req, path).await
        } else {
            handle_getattr(st, req, path).await
        };
        if !st.saves.since(start, answer.0.attr.ino) {
            return answer;
        }
    }
}

async fn handle_lookup(st: &mut State, req: &SwvfsReq, path: &str) -> (SwvfsReply, Vec<u8>) {
    let (dir, name) = split_path(path);
    match st.client.lookup_entry(dir, name).await {
        Ok(Some(entry)) => (attr_reply(st, req, path, &entry).await, Vec::new()),
        Ok(None) => (SwvfsReply::err(req.tag, -libc::ENOENT), Vec::new()),
        Err(e) => {
            log::error!("lookup {path}: {e:#}");
            (SwvfsReply::err(req.tag, -libc::EIO), Vec::new())
        }
    }
}

async fn handle_getattr(st: &mut State, req: &SwvfsReq, path: &str) -> (SwvfsReply, Vec<u8>) {
    let (dir, name) = split_path(path);
    let looked_up = match st.client.lookup_entry(dir, name).await {
        Ok(v) => v,
        Err(e) => {
            log::error!("getattr {path}: {e:#}");
            return (SwvfsReply::err(req.tag, -libc::EIO), Vec::new());
        }
    };
    // Identity check + repoint, as for READ: a stat carrying a stale handle or
    // pre-invalidation dentry must not report a recreated object's attributes,
    // and a stat through a held-open descriptor whose link was unlinked (others
    // surviving) should follow the forwarding index to the survivor. The kernel
    // stamps the type it expects (`req.mode`) plus a FILE's inode or a
    // DIRECTORY's generation in `expected_ino`; the check rejects a type change
    // before comparing identity (see `getattr_identity_ok`).
    //
    // The EXPECTED type (not the found entry's) decides whether to repoint: only
    // a file handle has a forwarding record. An older kernel sends no type
    // (mode 0) — infer it from the entry, as before.
    let expect_dir = match req.mode {
        GETATTR_DIR => true,
        proto::GETATTR_FILE => false,
        _ => looked_up.as_ref().is_some_and(|e| e.is_directory),
    };
    let (eff_path, entry) = match looked_up {
        Some(e) if getattr_identity_ok(path, req.expected_ino, req.mode, &e) => {
            (path.to_string(), e)
        }
        other => {
            // A directory handle has no forwarding record: a wrong generation
            // or a type change is stale (something else is at the path) or gone
            // (absent). It re-resolves via fh_to_dentry (which re-checks gen).
            if expect_dir {
                let e = if other.is_some() {
                    -libc::ESTALE
                } else {
                    -libc::ENOENT
                };
                return (SwvfsReply::err(req.tag, e), Vec::new());
            }
            if req.expected_ino <= 1 {
                return (SwvfsReply::err(req.tag, -libc::ENOENT), Vec::new());
            }
            // RPC failures surface as EIO; a resolve to any verified path
            // (including the request path, if it was recreated back) is served,
            // as in the read repoint.
            let linked = st.links.of(st.key(path, req.expected_ino));
            let repointed = match fwd::resolve(
                &mut st.client,
                &st.dir_buckets,
                req.expected_ino,
                RESOLVE_FILE,
                path,
                linked,
            )
            .await
            {
                // Re-verify identity on the re-lookup: a delete+recreate between
                // resolve's verify and this fetch could otherwise report another
                // object's attributes (see the read repoint).
                Ok(Some(cur)) => {
                    let (cdir, cname) = split_path(&cur);
                    match st.client.lookup_entry(cdir, cname).await {
                        Ok(Some(e)) if ino_for_entry(&cur, &e) == req.expected_ino => {
                            Some((cur, e))
                        }
                        Ok(_) => None,
                        Err(e) => {
                            log::error!("getattr repoint lookup {cur}: {e:#}");
                            return (SwvfsReply::err(req.tag, -libc::EIO), Vec::new());
                        }
                    }
                }
                Ok(None) => None,
                Err(e) => {
                    log::error!("getattr repoint resolve {path}: {e:#}");
                    return (SwvfsReply::err(req.tag, -libc::EIO), Vec::new());
                }
            };
            match repointed {
                Some(v) => v,
                None if other.is_some() => {
                    return (SwvfsReply::err(req.tag, -libc::ESTALE), Vec::new())
                }
                None => return (SwvfsReply::err(req.tag, -libc::ENOENT), Vec::new()),
            }
        }
    };
    (attr_reply(st, req, &eff_path, &entry).await, Vec::new())
}

async fn handle_readdir(st: &mut State, req: &SwvfsReq, dir: &str) -> (SwvfsReply, Vec<u8>) {
    let start = req.offset as usize;
    // Take the in-progress listing out of the shared slot for the duration of the
    // call: READDIR requests serialize on `READDIR_KEY`, so no other handler can
    // be mid-listing, and owning the value keeps the lock off the awaits below.
    let mut stream = st.readdir_cache.lock().unwrap().take();

    // Start the listing over at the start of a readdir (offset 0) or when the
    // slot holds a different directory. Otherwise continue from the page in
    // hand, so a 2000-entry dir lists the filer twice, not 63 times.
    if req.offset == 0 || !stream.as_ref().is_some_and(|s| s.dir == dir) {
        stream = None;
    }

    // Page forward until the window covers `start`. Each page drops the previous
    // one, so peak memory is a page rather than the whole directory. A backward
    // seek into a huge directory re-pages from the beginning to get there, which
    // is why the common cases — sequential reads and rewind to 0 — are the cheap
    // ones.
    let from = loop {
        let (cursor, snapshot, base) = match &stream {
            Some(s) => match seek_page(s.base, s.entries.len(), s.eof, start) {
                Seek::Serve(at) => break at,
                Seek::Advance => (s.cursor.clone(), s.snapshot_ts_ns, s.base + s.entries.len()),
                // A backward seek: page from the top again, which the next
                // iteration then walks forward to `start`.
                Seek::Restart => (String::new(), 0, 0),
            },
            None => (String::new(), 0, 0),
        };
        let page = match st.client.list_entries_page(dir, &cursor, snapshot).await {
            Ok(p) => p,
            Err(e) => {
                log::error!("readdir {dir}: {e:#}");
                // Put the window back: the kernel retries the same offset, and
                // resuming from the page in hand costs it one fetch instead of
                // re-paging the whole directory to get back to where it was.
                *st.readdir_cache.lock().unwrap() = stream;
                return (SwvfsReply::err(req.tag, -libc::EIO), Vec::new());
            }
        };
        stream = Some(DirStream {
            dir: dir.to_string(),
            base,
            snapshot_ts_ns: page.snapshot_ts_ns,
            cursor: page.cursor,
            eof: page.eof,
            entries: page.entries,
        });
    };
    let Some(s) = &stream else {
        // Unreachable: the loop only breaks once a page is installed.
        log::error!("readdir {dir}: no page at offset {start}");
        return (SwvfsReply::err(req.tag, -libc::EIO), Vec::new());
    };

    // The kernel advertises its per-batch reply capacity in req.size; 0 is a
    // pre-negotiation kernel that allocated the legacy 32-dirent buffer.
    let batch = match req.size as usize {
        0 => MAX_DIRENTS,
        n => n.min(MAX_DIRENTS_CAP),
    };
    // A page holds at least one full batch, so a batch is never split across two
    // pages; were it ever split, the short reply is still correct and the kernel
    // simply comes back for the rest. Past the end of an exhausted listing the
    // clamp makes this an empty range, replying with no entries and EOF.
    let from = from.min(s.entries.len());
    let end = (from + batch).min(s.entries.len());
    let mut payload = Vec::new();
    let mut count = 0u32;
    for entry in &s.entries[from..end] {
        let child = if dir == "/" {
            format!("/{}", entry.name)
        } else {
            format!("{dir}/{}", entry.name)
        };
        let attr = attr_from_entry(ino_for_entry(&child, entry), entry);
        let d = SwvfsDirent::new(attr, dirent_type(entry), &entry.name);
        payload.extend_from_slice(proto::as_bytes(&d));
        count += 1;
    }
    let mut reply = SwvfsReply::ok(req.tag);
    reply.nentries = count;
    reply.eof = (s.eof && end >= s.entries.len()) as u32;

    // Keep the exhausted page rather than dropping it at EOF: a kernel that
    // re-reads past the end would otherwise re-page the whole directory to
    // rediscover that there is nothing there.
    *st.readdir_cache.lock().unwrap() = stream;
    (reply, payload)
}

async fn handle_read(st: &mut State, req: &SwvfsReq, path: &str) -> (SwvfsReply, Vec<u8>) {
    // An open write buffer holds the authoritative current content: read its
    // committed view (base + session-uploaded chunks) from the volumes, then
    // overlay any still-staged (not-yet-uploaded) bytes on top.
    let buffered = match st.buffered(path, req.expected_ino).await {
        Ok(files) => files,
        Err(e) => {
            log::error!("read lookup {path}: {e:#}");
            return (SwvfsReply::err(req.tag, -libc::EIO), Vec::new());
        }
    };
    let view = buffered
        .first()
        .and_then(|file| Some((*file, st.bufs.lock().unwrap().get(file)?.read_view())));
    if let Some((file, entry)) = view {
        let mut data =
            match read_file(&mut st.client, &st.volumes, &entry, req.offset, req.size).await {
                Ok(d) => d,
                Err(e) => {
                    log::error!("read(buffered) {path} off={}: {e:#}", req.offset);
                    return (SwvfsReply::err(req.tag, -libc::EIO), Vec::new());
                }
            };
        if let Some(b) = st.bufs.lock().unwrap().get(&file) {
            b.stager.overlay_read(req.offset, &mut data);
        }
        log_vfs_read_diag(path, req, data.len());
        let mut reply = SwvfsReply::ok(req.tag);
        reply.datalen = data.len() as u32;
        return (reply, data);
    }
    let (dir, name) = split_path(path);
    // Reuse the entry from the last read of this path (the chunk list doesn't
    // change between the many READ upcalls of one read), avoiding a filer RPC
    // per chunk. Keep the original cache time so it still expires after the TTL.
    let now = now_ns();
    // The single-slot cache is keyed by path but MUST also match the reader's
    // expected identity: a repointed entry cached under a reused path (or a
    // stale entry from before a delete+recreate) has a different inode, and
    // serving it to (or repointing from it for) a reader of the current object
    // would wrongly ESTALE a valid read. An identity miss is treated as a cache
    // miss → fresh lookup below.
    // The generation snapshot precedes the entry resolution below: if an
    // invalidation lands while the (possibly slow) read runs, store_if at the
    // end refuses to re-cache the entry we resolved here.
    let (entry_gen, slot) = st.read_entry.snapshot_for(path);
    let cached = match slot {
        Some((e, ts))
            if now - ts < READ_ENTRY_TTL_NS
                && e.hard_link_id.is_empty()
                && (req.expected_ino <= 1 || ino_for_entry(path, &e) == req.expected_ino) =>
        {
            Some((e, ts))
        }
        _ => None,
    };
    let looked_up = match cached {
        Some(v) => Some(v),
        None => match st.client.lookup_entry(dir, name).await {
            Ok(Some(e)) => Some((e, now)),
            Ok(None) => None,
            Err(e) => {
                log::error!("read lookup {path}: {e:#}");
                return (SwvfsReply::err(req.tag, -libc::EIO), Vec::new());
            }
        },
    };
    // Identity check: the kernel stamps the inode it expects this path to name
    // (0 from older kernels = don't check). If a remote delete+recreate swapped
    // the object under a pre-invalidation cached dentry — or a stale NFS handle
    // walked onto the replacement — do not return this object's data.
    //
    // An identified reader whose path is dead gets one more chance: REPOINT
    // through the forwarding index. An open descriptor outlives its path — an
    // NFSv4 READ goes through the open stateid's struct file, whose pinned
    // dentry still reconstructs the unlinked name (a rename updates the pinned
    // dentry via d_move; an unlink cannot) — so a read of an unlinked hard
    // link must find the surviving link, exactly like handle resolution.
    // `fwd::resolve` returns only identity-verified paths, so serving from the
    // repointed path is as safe as serving the original. The repointed entry
    // is cached under the REQUEST path: the many READ upcalls of one stream
    // then cost one resolve total, not one each.
    let (entry, ts) = match looked_up {
        Some((e, ts)) if req.expected_ino <= 1 || ino_for_entry(path, &e) == req.expected_ino => {
            (e, ts)
        }
        other => {
            if req.expected_ino <= 1 {
                return (SwvfsReply::err(req.tag, -libc::ENOENT), Vec::new());
            }
            // RPC failures must surface as EIO (the client retries), not be
            // conflated with a definitive ESTALE/ENOENT (the client drops
            // handle state).
            let linked = st.links.of(st.key(path, req.expected_ino));
            let repointed = match fwd::resolve(
                &mut st.client,
                &st.dir_buckets,
                req.expected_ino,
                RESOLVE_FILE,
                path,
                linked,
            )
            .await
            {
                // resolve verified `cur` held the expected object at resolve
                // time, but we must lookup_entry(cur) again to READ it, and a
                // delete+recreate can slip in between — so re-check identity on
                // the fetched entry (a mismatch/absence is a definitive miss,
                // not an RPC failure). Never serve an unverified re-lookup.
                Ok(Some(cur)) => {
                    let (cdir, cname) = split_path(&cur);
                    match st.client.lookup_entry(cdir, cname).await {
                        Ok(Some(e)) if ino_for_entry(&cur, &e) == req.expected_ino => Some(e),
                        Ok(_) => None,
                        Err(e) => {
                            log::error!("read repoint lookup {cur}: {e:#}");
                            return (SwvfsReply::err(req.tag, -libc::EIO), Vec::new());
                        }
                    }
                }
                Ok(None) => None,
                Err(e) => {
                    log::error!("read repoint resolve {path}: {e:#}");
                    return (SwvfsReply::err(req.tag, -libc::EIO), Vec::new());
                }
            };
            match repointed {
                Some(e) => (e, now),
                None if other.is_some() => {
                    return (SwvfsReply::err(req.tag, -libc::ESTALE), Vec::new())
                }
                None => return (SwvfsReply::err(req.tag, -libc::ENOENT), Vec::new()),
            }
        }
    };
    let result = read_file(&mut st.client, &st.volumes, &entry, req.offset, req.size).await;
    // Never cache a hard-linked entry: the cache is invalidated by PATH on a
    // local mutation, but a hard-linked file is written through any sibling
    // name — a cached sibling would keep serving the old chunk list until the
    // TTL, and the kernel would then re-cache those stale bytes. (The guard on
    // the hit side covers an entry that gained a link while cached.) Hard
    // links are rare; their reads take the filer lookup every time.
    // store_if additionally refuses the store when an invalidation landed
    // after the snapshot above — this entry may predate that change.
    if entry.hard_link_id.is_empty() {
        st.read_entry.store_if(entry_gen, path, entry, ts);
    }
    match result {
        Ok(data) => {
            log_vfs_read_diag(path, req, data.len());
            let mut reply = SwvfsReply::ok(req.tag);
            reply.datalen = data.len() as u32;
            (reply, data)
        }
        Err(e) => {
            log::error!("read {path} off={} size={}: {e:#}", req.offset, req.size);
            (SwvfsReply::err(req.tag, -libc::EIO), Vec::new())
        }
    }
}

fn log_vfs_read_diag(path: &str, req: &SwvfsReq, bytes: usize) {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    let enabled = *ENABLED.get_or_init(|| {
        std::env::var("SW_VFS_READ_DIAG")
            .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
            .unwrap_or(false)
    });
    if enabled {
        log::info!(
            "vfs read diag: path={} offset={} requested={} bytes={}",
            path,
            req.offset,
            req.size,
            bytes
        );
    }
}

/// Drop the cached read entry for `path` after a local mutation (and bump the
/// cache generation, so a read that resolved its entry before this mutation
/// cannot re-cache it afterwards), so the next read re-fetches the fresh
/// chunk list instead of serving stale data.
fn invalidate_read_entry(st: &mut State, path: &str) {
    st.read_entry.invalidate_path(path);
}

async fn handle_create(
    st: &mut State,
    req: &SwvfsReq,
    path: &str,
    is_dir: bool,
) -> (SwvfsReply, Vec<u8>) {
    let (dir, name) = split_path(path);
    let (sec, nsec) = now_unix();
    let file_mode = if is_dir {
        mode::GO_MODE_DIR | (req.mode & mode::PERM_MASK)
    } else {
        mode::linux_mode_to_go(req.mode)
    };
    let attrs = FuseAttributes {
        file_size: 0,
        file_mode,
        uid: req.uid,
        gid: req.gid,
        mtime: sec,
        mtime_ns: nsec,
        crtime: sec,
        crtime_ns: nsec,
        ctime: sec,
        ctime_ns: nsec,
        atime: sec,
        atime_ns: nsec,
        // Another number each time, so that what is created anew at the path is
        // told apart. A directory's is the source of its generation too.
        inode: new_inode(path, now_ns()),
        ..Default::default()
    };
    let entry = Entry {
        name: name.to_string(),
        is_directory: is_dir,
        attributes: Some(attrs),
        ..Default::default()
    };
    let o_excl = req.valid & CREATE_EXCL != 0;
    match st
        .client
        .create_entry(dir, entry.clone(), st.signature, o_excl, false)
        .await
    {
        Ok(_) => {
            let mut reply = SwvfsReply::ok(req.tag);
            reply.attr = attr_from_entry(ino_for_entry(path, &entry), &entry);
            (reply, Vec::new())
        }
        Err(e) => {
            let msg = format!("{e:#}");
            log::error!("create {path}: {msg}");
            (SwvfsReply::err(req.tag, -errno_for(&msg)), Vec::new())
        }
    }
}

async fn handle_remove(
    st: &mut State,
    req: &SwvfsReq,
    path: &str,
    is_dir: bool,
) -> (SwvfsReply, Vec<u8>) {
    invalidate_read_entry(st, path);
    let names_change = st.names_change.clone();
    let _changing = names_change.read().await;
    let replaced = match save_replaced(st, req.tag, path).await {
        Ok(file) => file,
        Err(reply) => return (reply, Vec::new()),
    };
    let (dir, name) = split_path(path);
    match st
        .client
        .delete_entry(dir, name, false, !is_dir, st.signature)
        .await
    {
        Ok(()) => {
            drop_replaced(st, path, replaced);
            (SwvfsReply::ok(req.tag), Vec::new())
        }
        Err(e) => {
            let msg = format!("{e:#}");
            log::error!("remove {path}: {msg}");
            (SwvfsReply::err(req.tag, -errno_for(&msg)), Vec::new())
        }
    }
}

/// Before `path` stops to name a file: save what was written to the file if it has
/// other names, as a flush by the path does not find it afterwards. Returns the file
/// if nothing is left of it. An error keeps the name, so that the save can be tried
/// again.
async fn save_replaced(
    st: &mut State,
    tag: u64,
    path: &str,
) -> Result<Option<FileKey>, SwvfsReply> {
    let mut files = written_through(&st.bufs, path);
    {
        let bufs = st.bufs.lock().unwrap();
        files.retain(|f| bufs.get(f).is_some_and(|b| b.dirty));
    }
    if files.is_empty() {
        return Ok(None);
    }
    let (dir, name) = split_path(path);
    let entry = match st.client.lookup_entry(dir, name).await {
        Ok(Some(e)) => e,
        Ok(None) => return Ok(None),
        Err(e) => {
            log::error!("lookup {path}: {e:#}");
            return Err(SwvfsReply::err(tag, -libc::EIO));
        }
    };
    let ino = ino_for_entry(path, &entry);
    let file = {
        let bufs = st.bufs.lock().unwrap();
        files.retain(|f| f.ino == ino && bufs.get(f).is_some_and(|b| !b.is_copy(&entry)));
        files.first().copied()
    };
    if entry.hard_link_counter <= 1 {
        return Ok(file);
    }
    // What was poisoned cannot be saved: its writers are told.
    if let Some(file) = file.filter(|f| fatal_write_reason(st, *f).is_none()) {
        let saved = flush_file(st, tag, path, file).await;
        if saved.error == -libc::EIO && fatal_write_reason(st, file).is_none() {
            return Err(saved);
        }
    }
    Ok(None)
}

/// Drop the write buffers of what `path` named, but for changes that their writers
/// have to be told of.
fn drop_replaced(st: &State, path: &str, gone: Option<FileKey>) {
    let mut bufs = st.bufs.lock().unwrap();
    bufs.retain(|file, b| !b.names.contains(path) || b.dirty && gone != Some(*file));
}

/// Without the inode, the scheduler lets requests through two names of a file run at
/// once. Held by a write that makes the buffer for both, and by a SETATTR.
static NO_INODE_ORDER: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn handle_setattr(st: &mut State, req: &SwvfsReq, path: &str) -> (SwvfsReply, Vec<u8>) {
    invalidate_read_entry(st, path);
    let _order = match req.expected_ino {
        0 | 1 => Some(NO_INODE_ORDER.lock().await),
        _ => None,
    };
    let (dir, name) = split_path(path);
    if req.valid & SET_SIZE != 0 {
        // Wait for background seals to land first, so a chunk uploaded past the new
        // size can't reappear in `uploaded` after we trim the buffer below. An old
        // module sends no inode.
        let mut files: Vec<FileKey> = st.bufs.lock().unwrap().keys().copied().collect();
        files.retain(|f| req.expected_ino <= 1 || f.ino == req.expected_ino);
        for file in files {
            wait_sealed(st, file).await;
        }
    }
    let file = match st.buffered_by_inode(path, req.expected_ino).await {
        Ok(files) => files.first().copied(),
        Err(e) => {
            log::error!("setattr lookup {path}: {e:#}");
            return (SwvfsReply::err(req.tag, -libc::EIO), Vec::new());
        }
    };
    let file_of = |entry: &Entry| file.filter(|f| f.ino == ino_for_entry(path, entry));
    // The filer's stored inode of the object first read. Distinct from
    // `ino_for_entry` (which is a path hash for directories).
    let mut stored_inode = None;
    let mut client = st.client.clone();
    let changed = client
        .change_entry(dir, name, st.signature, |entry| {
            // Identity gate (as for READ/WRITE): a chmod/chown/truncate carrying a
            // stale handle must not mutate the object that now occupies this path
            // after a remote delete+recreate, before or after the first lookup. A
            // size change here would truncate the replacement.
            let inode = entry.attributes.as_ref().map_or(0, |a| a.inode);
            let first = *stored_inode.get_or_insert(inode);
            if req.expected_ino > 1 && ino_for_entry(path, entry) != req.expected_ino
                || first != 0 && inode != first
            {
                return Err(SwvfsReply::err(req.tag, -libc::ESTALE));
            }
            let file = file_of(entry);
            apply_setattr(st, req, path, entry, file)
        })
        .await;
    let reply = match changed {
        Ok(EntryChange::Stored(entry, _)) => {
            let file = file_of(&entry);
            if req.valid & SET_MTIME != 0 {
                let mut bufs = st.bufs.lock().unwrap();
                if let Some(b) = file.and_then(|f| bufs.get_mut(&f)) {
                    b.mtime = set_mtime(req);
                }
            }
            let mut reply = SwvfsReply::ok(req.tag);
            reply.attr = unflushed_attr(st, path, &entry, file);
            reply
        }
        Ok(EntryChange::Refused(reply)) => reply,
        Ok(EntryChange::Missing) => SwvfsReply::err(req.tag, -libc::ENOENT),
        Ok(EntryChange::Contended) => SwvfsReply::err(req.tag, -libc::EAGAIN),
        Err(e) => {
            log::error!("setattr {path}: {e:#}");
            SwvfsReply::err(req.tag, -libc::EIO)
        }
    };
    (reply, Vec::new())
}

/// The mtime that a SETATTR sets, for the flush to keep.
fn set_mtime(req: &SwvfsReq) -> Option<(i64, i32)> {
    (req.valid & SET_MTIME != 0).then_some((req.mtime_sec, req.mtime_nsec as i32))
}

/// Apply a SETATTR to `entry` and to `file`, the write buffer open on it. `Err` is the
/// reply when the entry is not to be stored now.
fn apply_setattr(
    st: &State,
    req: &SwvfsReq,
    path: &str,
    entry: &mut Entry,
    file: Option<FileKey>,
) -> std::result::Result<(), SwvfsReply> {
    {
        let a = entry.attributes.get_or_insert_with(Default::default);
        if req.valid & SET_MODE != 0 {
            a.file_mode = (a.file_mode & !mode::PERM_MASK) | (req.mode & mode::PERM_MASK);
        }
        if req.valid & SET_UID != 0 {
            a.uid = req.uid;
        }
        if req.valid & SET_GID != 0 {
            a.gid = req.gid;
        }
        if req.valid & SET_MTIME != 0 {
            a.mtime = req.mtime_sec;
            a.mtime_ns = req.mtime_nsec as i32;
        }
        if req.valid & SET_ATIME != 0 {
            a.atime = req.atime_sec;
            a.atime_ns = req.atime_nsec as i32;
        }
    }
    if req.valid & SET_SIZE != 0 {
        let uncut = entry.clone();
        truncate_entry(entry, req.size);
        // Keep an open write buffer consistent with an explicit truncate: trim
        // staged bytes AND already-sealed/base chunks, so a later grow/sparse
        // write reads zeros in the hole instead of resurrecting old data.
        let mut bufs = st.bufs.lock().unwrap();
        let open_write = match file.and_then(|f| bufs.get_mut(&f)) {
            Some(b) => {
                b.truncate(req.size, &uncut);
                b.mtime = set_mtime(req);
                b.names.insert(path.to_string());
                b.dirty = true;
                true
            }
            None => false,
        };
        drop(bufs);
        if open_write {
            // Do not publish a size update while a streaming write is open. The
            // fetched entry omits chunks sealed in this session but not yet
            // flushed; sending it to the filer can make cleanup delete those
            // newly uploaded needles. FLUSH/RELEASE persists the complete list.
            let mut reply = SwvfsReply::ok(req.tag);
            reply.attr = unflushed_attr(st, path, entry, file);
            return Err(reply);
        }
    }
    // POSIX: any successful attribute change bumps ctime; a truncate also bumps
    // mtime (unless the caller set mtime explicitly). The kernel forwards no
    // ctime field, so the daemon is the only place this can happen.
    if req.valid != 0 {
        let (sec, nsec) = now_unix();
        let a = entry.attributes.get_or_insert_with(Default::default);
        a.ctime = sec;
        a.ctime_ns = nsec;
        if req.valid & SET_SIZE != 0 && req.valid & SET_MTIME == 0 {
            a.mtime = sec;
            a.mtime_ns = nsec;
        }
    }
    Ok(())
}

/// Upload the given staged chunk indices as overlay needles and drop them from
/// the buffer. The bytes stay readable (via the stager) until the upload
/// confirms, so a concurrent read never misses them. WRITE/FLUSH of a file are
/// serialised by the mutation scheduler, so no other mutation races this.
async fn seal_indices(
    st: &State,
    path: &str,
    file: FileKey,
    indices: Vec<u64>,
) -> anyhow::Result<()> {
    if indices.is_empty() {
        return Ok(());
    }
    let (_, name) = split_path(path);
    // Snapshot the pieces to upload (clone) without removing them yet, so a
    // concurrent read still sees the bytes while the upload is in flight.
    let pieces: Vec<SealPiece> = {
        let bufs = st.bufs.lock().unwrap();
        match bufs.get(&file) {
            Some(b) => indices
                .iter()
                .flat_map(|&idx| b.stager.pieces_for(idx))
                .collect(),
            None => return Ok(()),
        }
    };
    let chunks = if pieces.is_empty() {
        Vec::new()
    } else {
        upload_pieces_with_options(
            &st.client,
            &st.writer,
            path,
            name,
            pieces,
            &AssignVolumeOptions {
                collection: st.collection.clone(),
                replication: st.replication.clone(),
                data_node: String::new(),
            },
        )
        .await?
    };
    let mut bufs = st.bufs.lock().unwrap();
    if let Some(b) = bufs.get_mut(&file) {
        for idx in indices {
            b.stager.drop_chunk(idx);
        }
        b.uploaded.extend(chunks);
    }
    Ok(())
}

/// Upload the snapshotted `pieces` for `indices` in a background task so the
/// `write()` returns without waiting for the network. The bytes stay in the
/// stager (readable) until the upload confirms; on success they become overlay
/// chunks and are freed, on failure they stay staged for the flush to retry (a
/// commit-ambiguous failure poisons the file, matching the inline seal). The
/// caller must already have marked `indices` sealing and added their bytes to
/// `inflight_bytes`; both are cleared here when the upload settles.
///
/// The buffer can be gone by then, if the file was removed: the uploaded needles
/// are then merely orphaned.
fn spawn_seal(st: &State, path: String, file: FileKey, indices: Vec<u64>, pieces: Vec<SealPiece>) {
    let st = st.clone();
    let bytes: usize = pieces.iter().map(|p| p.data.len()).sum();
    tokio::spawn(async move {
        let name = split_path(&path).1.to_string();
        let result = upload_pieces_with_options(
            &st.client,
            &st.writer,
            &path,
            &name,
            pieces,
            &AssignVolumeOptions {
                collection: st.collection.clone(),
                replication: st.replication.clone(),
                data_node: String::new(),
            },
        )
        .await;
        if let Some(b) = st.bufs.lock().unwrap().get_mut(&file) {
            match &result {
                Ok(chunks) => {
                    for idx in &indices {
                        b.stager.drop_chunk(*idx);
                    }
                    b.uploaded.extend(chunks.iter().cloned());
                }
                Err(e) => log::warn!("background seal {path}: {e:#} (retried at flush)"),
            }
            for idx in &indices {
                b.sealing.remove(idx);
            }
            b.inflight_bytes = b.inflight_bytes.saturating_sub(bytes);
        }
        if let Err(e) = result {
            if is_commit_unknown_error(&e) {
                remember_fatal_write(&st, file, &e);
            }
        }
        st.seal_notify.notify_waiters();
    });
}

/// Wait — releasing the bufs lock each round and woken by each background-seal
/// completion — until `ready` holds for the file's buffer (or the buffer is gone).
async fn wait_seal(st: &State, file: FileKey, mut ready: impl FnMut(&WriteBuf) -> bool) {
    loop {
        let notified = st.seal_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable(); // register before checking, so no wakeup is lost
        {
            let bufs = st.bufs.lock().unwrap();
            match bufs.get(&file) {
                Some(b) if !ready(b) => {}
                _ => return,
            }
        }
        notified.await;
    }
}

/// Wait until the background seals of a file have landed.
async fn wait_sealed(st: &State, file: FileKey) {
    wait_seal(st, file, |b| b.inflight_bytes == 0 && b.sealing.is_empty()).await;
}

/// Keep the write buffer of `file` for a write: one that is saved goes when another
/// client changes the file. False if there is none.
fn mark_unsaved(st: &State, file: FileKey) -> bool {
    let mut bufs = st.bufs.lock().unwrap();
    bufs.get_mut(&file).map(|b| b.dirty = true).is_some()
}

async fn handle_write(
    st: &mut State,
    req: &SwvfsReq,
    path: &str,
    data: &[u8],
) -> (SwvfsReply, Vec<u8>) {
    invalidate_read_entry(st, path);
    let mut buffered = st.buffered(path, req.expected_ino).await;
    let mut first = None;
    if req.expected_ino <= 1 && matches!(&buffered, Ok(files) if files.is_empty()) {
        first = Some(NO_INODE_ORDER.lock().await);
        buffered = st.buffered_by_inode(path, req.expected_ino).await;
    }
    let buffered = match buffered {
        Ok(files) => files,
        Err(e) => {
            log::error!("write lookup {path}: {e:#}");
            return (SwvfsReply::err(req.tag, -libc::EIO), Vec::new());
        }
    };
    // On first write, capture the entry's size + chunk *metadata* (never the
    // file's data — large files are never loaded into memory) to seed the buffer.
    let (file, new_buf) = match buffered.first() {
        Some(&file) if mark_unsaved(st, file) => (file, None),
        _ => {
            let (dir, name) = split_path(path);
            let told = st.copies_told.load(Ordering::Relaxed);
            let entry = match st.client.lookup_entry(dir, name).await {
                Ok(Some(e)) => e,
                Ok(None) => return (SwvfsReply::err(req.tag, -libc::ENOENT), Vec::new()),
                Err(e) => {
                    log::error!("write lookup {path}: {e:#}");
                    return (SwvfsReply::err(req.tag, -libc::EIO), Vec::new());
                }
            };
            // A writer expecting a different object (stale NFS handle /
            // pre-invalidation dentry after a remote delete+recreate) must not
            // modify this one.
            let ino = ino_for_entry(path, &entry);
            if req.expected_ino > 1 && ino != req.expected_ino {
                return (SwvfsReply::err(req.tag, -libc::ESTALE), Vec::new());
            }
            let buf = WriteBuf::from_entry(&entry, st.chunk_size);
            (st.new_key(path, ino), Some((buf, told)))
        }
    };
    if let Some(reason) = fatal_write_reason(st, file) {
        log::error!("write blocked after fatal write state {path}: {reason}");
        return (SwvfsReply::err(req.tag, -libc::EIO), Vec::new());
    }
    if let Some((mut buf, told)) = new_buf {
        buf.dirty = true;
        buf.names.insert(path.to_string());
        let mut bufs = st.bufs.lock().unwrap();
        // A copy can have the name since the lookup: the next request looks it up again.
        if !buf.link.is_empty() && st.copies_told.load(Ordering::Relaxed) != told {
            buf.replaced.insert(path.to_string());
        }
        bufs.insert(file, buf);
    }
    drop(first);
    // A write that would modify a chunk still uploading must wait for that seal,
    // so its bytes aren't dropped when the seal completes. Sequential writes append
    // past the sealed chunks, so this never blocks them.
    let cs = st.chunk_size as u64;
    let touched = req.offset / cs..=(req.offset + data.len().saturating_sub(1) as u64) / cs;
    wait_seal(st, file, |b| {
        !touched.clone().any(|i| b.sealing.contains(&i))
    })
    .await;

    // Stage the bytes, then pick full chunks to seal so resident memory stays
    // bounded — and seal them in the *background* so staging the next batch
    // overlaps uploading this one, instead of the write blocking on the upload.
    let (to_seal, pieces): (Vec<u64>, Vec<SealPiece>) = {
        let mut bufs = st.bufs.lock().unwrap();
        let b = bufs.get_mut(&file).unwrap();
        if !b.names.contains(path) {
            b.names.insert(path.to_string());
        }
        b.stager.write(req.offset, data);
        b.dirty = true;
        b.mtime = None;
        let full: Vec<u64> = b
            .stager
            .full_chunk_indices()
            .into_iter()
            .filter(|i| !b.sealing.contains(i))
            .collect();
        let indices = if full.len() >= WRITE_SEAL_BATCH || b.stager.staged_len() > MAX_STAGED_BYTES
        {
            if full.is_empty() {
                // Over budget but no complete chunk yet: seal the lowest partial.
                b.stager
                    .lowest_index()
                    .filter(|i| !b.sealing.contains(i))
                    .into_iter()
                    .collect()
            } else {
                full
            }
        } else {
            Vec::new()
        };
        let pieces: Vec<SealPiece> = indices
            .iter()
            .flat_map(|&i| b.stager.pieces_for(i))
            .collect();
        b.inflight_bytes += pieces.iter().map(|p| p.data.len()).sum::<usize>();
        for &i in &indices {
            b.sealing.insert(i);
        }
        (indices, pieces)
    };
    if !to_seal.is_empty() {
        spawn_seal(st, path.to_string(), file, to_seal, pieces);
    }
    // Backpressure: let the writer get a bounded amount ahead of the uploads, then
    // wait for some to land so resident memory and the upload queue stay bounded.
    wait_seal(st, file, |b| b.inflight_bytes <= MAX_INFLIGHT_SEAL_BYTES).await;
    (SwvfsReply::ok(req.tag), Vec::new())
}

/// FLUSH and RELEASE.
async fn handle_flush(st: &mut State, req: &SwvfsReq, path: &str) -> (SwvfsReply, Vec<u8>) {
    let mut reply = SwvfsReply::ok(req.tag);
    let files = match st.buffered(path, req.expected_ino).await {
        Ok(mut files) => {
            // The descriptor can be of the file that had the name before a copy.
            let asked = st.key(path, req.expected_ino);
            let bufs = st.bufs.lock().unwrap();
            let replaced = bufs
                .iter()
                .filter(|(f, b)| {
                    let named = b.names.contains(path);
                    let renamed = !b.link.is_empty() && b.old_names.contains(path);
                    !files.contains(f)
                        && (named && req.expected_ino <= 1
                            || (named || renamed) && FileKey { copy: 0, ..**f } == asked)
                })
                .map(|(f, _)| *f)
                .collect::<Vec<_>>();
            files.extend(replaced);
            files
        }
        Err(e) => {
            log::error!("flush lookup {path}: {e:#}");
            reply = SwvfsReply::err(req.tag, -libc::EIO);
            Vec::new()
        }
    };
    for file in files {
        let flushed = flush_file(st, req.tag, path, file).await;
        let keep = flushed.error != 0 && req.valid & RELEASE_KEEP != 0;
        // Only ESTALE tells all writers of the inode that writes are lost.
        if flushed.error != 0 && reply.error != -libc::ESTALE {
            reply = flushed;
        }
        if req.op == OP_RELEASE {
            let mut bufs = st.bufs.lock().unwrap();
            if !keep {
                bufs.remove(&file);
            } else if let Some(b) = bufs.get_mut(&file) {
                b.kept = true;
            }
        }
    }
    // The other writers can have had the file of a copied bucket, which has the
    // same inode. None are left now.
    if req.op == OP_RELEASE && req.valid & RELEASE_KEEP == 0 && req.expected_ino > 1 {
        let mut bufs = st.bufs.lock().unwrap();
        bufs.retain(|file, b| file.ino != req.expected_ino || !b.kept);
    }
    (reply, Vec::new())
}

/// Add what `file` has not saved to the entry at `path`, or at another name it was
/// written through if that one is gone.
async fn save_writes(
    st: &mut State,
    tag: u64,
    path: &str,
    file: FileKey,
) -> Result<Entry, SwvfsReply> {
    let (names, mtime) = match st.bufs.lock().unwrap().get(&file) {
        Some(b) => (b.names.clone(), b.mtime.unwrap_or_else(now_unix)),
        None => return Err(SwvfsReply::ok(tag)),
    };
    let others = names.iter().map(String::as_str).filter(|n| *n != path);
    let mut client = st.client.clone();
    let mut errno = libc::ENOENT;
    for name in std::iter::once(path).chain(others) {
        invalidate_read_entry(st, name);
        let (dir, base) = split_path(name);
        let mut read = None;
        let saved = client
            .change_entry(dir, base, st.signature, |entry| {
                if ino_for_entry(name, entry) != file.ino {
                    return Err(libc::ESTALE);
                }
                match st.bufs.lock().unwrap().get(&file) {
                    Some(b) if b.is_copy(entry) => Err(libc::ESTALE),
                    Some(b) => {
                        read = b.cuts.is_some().then(|| entry.clone());
                        b.apply(entry, mtime).map_err(|_| libc::EIO)
                    }
                    None => Err(libc::EIO),
                }
            })
            .await;
        match saved {
            Ok(EntryChange::Stored(entry, _)) => return Ok(entry),
            Ok(EntryChange::Missing) => {}
            Ok(EntryChange::Refused(libc::ESTALE)) => errno = libc::ESTALE,
            Ok(EntryChange::Refused(e)) => {
                log::error!("flush {name}: its inline content was replaced");
                return Err(SwvfsReply::err(tag, -e));
            }
            Ok(EntryChange::Contended) => {
                log::error!("flush {name}: it keeps changing");
                return Err(SwvfsReply::err(tag, -libc::EIO));
            }
            Err(e) => {
                log::error!("flush {name}: {e:#}");
                if let Some(b) = st.bufs.lock().unwrap().get_mut(&file) {
                    SentSave::note(&mut b.sent, b.uploaded.len(), b.stager.size());
                    if b.sent_cuts.is_none() {
                        // Uploads that replace inline content tell it themselves.
                        b.sent_cuts = read
                            .filter(|_| b.inline.is_empty() || b.uploaded.is_empty())
                            .map(|read| (read, b.stager.size()));
                    }
                }
                return Err(SwvfsReply::err(tag, -libc::EIO));
            }
        }
    }
    // Committing our chunk list to a DIFFERENT object that has the path now would
    // corrupt it. Drop the buffer and report the handle stale.
    if errno == libc::ESTALE {
        log::warn!("flush {path}: object replaced under the write session; dropping buffer");
        st.bufs.lock().unwrap().remove(&file);
    }
    Err(SwvfsReply::err(tag, -errno))
}

async fn flush_file(st: &mut State, tag: u64, path: &str, file: FileKey) -> SwvfsReply {
    if let Some(reason) = fatal_write_reason(st, file) {
        log::error!("flush blocked after fatal write state {path}: {reason}");
        return SwvfsReply::err(tag, -libc::EIO);
    }
    match st.bufs.lock().unwrap().get(&file) {
        Some(b) if b.dirty => {}
        _ => return SwvfsReply::ok(tag),
    }
    // Let background seals land so their chunks are in `uploaded` (and durable on
    // the volumes) before we commit the chunk list; a seal that poisoned the file
    // while we waited surfaces here.
    wait_sealed(st, file).await;
    if let Some(reason) = fatal_write_reason(st, file) {
        log::error!("flush blocked after fatal write state {path}: {reason}");
        return SwvfsReply::err(tag, -libc::EIO);
    }
    // Seal the partial tail (and anything still staged) so the whole file is on
    // the volumes before we persist the chunk list.
    let remaining = st
        .bufs
        .lock()
        .unwrap()
        .get(&file)
        .map(|b| b.stager.staged_indices())
        .unwrap_or_default();
    if let Err(e) = seal_indices(st, path, file, remaining).await {
        if is_commit_unknown_error(&e) {
            remember_fatal_write(st, file, &e);
            log::error!("flush seal {path}: {e:#} (fatal; no retry)");
            return SwvfsReply::err(tag, -libc::EIO);
        }
        log::error!("flush seal {path}: {e:#}");
        return SwvfsReply::err(tag, -libc::EIO);
    }
    let entry = match save_writes(st, tag, path, file).await {
        Ok(entry) => entry,
        Err(reply) => return reply,
    };
    let mut bufs = st.bufs.lock().unwrap();
    if let Some(b) = bufs.get_mut(&file) {
        st.saves.note(file.ino);
        b.saved(&entry);
        if b.outdated {
            bufs.remove(&file);
            let _ = st.outdated.send(file.ino);
        }
    }
    SwvfsReply::ok(tag)
}

async fn handle_symlink(
    st: &mut State,
    req: &SwvfsReq,
    path: &str,
    target: &str,
) -> (SwvfsReply, Vec<u8>) {
    let (dir, name) = split_path(path);
    let (sec, nsec) = now_unix();
    let attrs = FuseAttributes {
        file_size: target.len() as u64,
        file_mode: mode::GO_MODE_SYMLINK | 0o777,
        uid: req.uid,
        gid: req.gid,
        symlink_target: target.to_string(),
        mtime: sec,
        mtime_ns: nsec,
        crtime: sec,
        crtime_ns: nsec,
        ctime: sec,
        ctime_ns: nsec,
        atime: sec,
        atime_ns: nsec,
        inode: new_inode(path, now_ns()),
        ..Default::default()
    };
    let entry = Entry {
        name: name.to_string(),
        is_directory: false,
        attributes: Some(attrs),
        ..Default::default()
    };
    match st
        .client
        .create_entry(dir, entry.clone(), st.signature, false, false)
        .await
    {
        Ok(_) => {
            let mut reply = SwvfsReply::ok(req.tag);
            reply.attr = attr_from_entry(ino_for_entry(path, &entry), &entry);
            (reply, Vec::new())
        }
        Err(e) => {
            let msg = format!("{e:#}");
            log::error!("symlink {path} -> {target}: {msg}");
            (SwvfsReply::err(req.tag, -errno_for(&msg)), Vec::new())
        }
    }
}

/// Resolve a (possibly renamed) NFS handle to its verified current path via the
/// forwarding index (docs/nfs-stale-inode.md). path1 = the handle's encoded
/// path, req.offset = its inode, req.mode = kind (0 file, 1 dir). Any failure
/// is ESTALE — the kernel then reports the handle stale; it never resolves a
/// wrong object (the daemon verifies against the stored inode before answering,
/// and the kernel re-checks after its walk).
async fn handle_resolve(st: &mut State, req: &SwvfsReq, path: &str) -> (SwvfsReply, Vec<u8>) {
    match fwd::resolve(
        &mut st.client,
        &st.dir_buckets,
        req.offset,
        req.mode,
        path,
        Vec::new(),
    )
    .await
    {
        Ok(Some(current)) => {
            let data = current.into_bytes();
            let mut reply = SwvfsReply::ok(req.tag);
            reply.datalen = data.len() as u32;
            (reply, data)
        }
        Ok(None) => (SwvfsReply::err(req.tag, -libc::ESTALE), Vec::new()),
        Err(e) => {
            log::warn!("resolve ino={} {path}: {e:#}", req.offset);
            (SwvfsReply::err(req.tag, -libc::ESTALE), Vec::new())
        }
    }
}

async fn handle_index(st: &mut State, req: &SwvfsReq, path: &str) -> (SwvfsReply, Vec<u8>) {
    st.indexer.add(path, req.offset).await;
    (SwvfsReply::ok(req.tag), Vec::new())
}

async fn handle_readlink(st: &mut State, req: &SwvfsReq, path: &str) -> (SwvfsReply, Vec<u8>) {
    let (dir, name) = split_path(path);
    match st.client.lookup_entry(dir, name).await {
        Ok(Some(entry)) => {
            let target = entry
                .attributes
                .map(|a| a.symlink_target)
                .unwrap_or_default();
            let data = target.into_bytes();
            let mut reply = SwvfsReply::ok(req.tag);
            reply.datalen = data.len() as u32;
            (reply, data)
        }
        Ok(None) => (SwvfsReply::err(req.tag, -libc::ENOENT), Vec::new()),
        Err(e) => {
            log::error!("readlink {path}: {e:#}");
            (SwvfsReply::err(req.tag, -libc::EIO), Vec::new())
        }
    }
}

async fn handle_getxattr(
    st: &mut State,
    req: &SwvfsReq,
    path: &str,
    name: &str,
) -> (SwvfsReply, Vec<u8>) {
    let (dir, fname) = split_path(path);
    match st.client.lookup_entry(dir, fname).await {
        Ok(Some(entry)) => {
            // Caller identity (like READ/GETATTR): don't disclose a recreated
            // object's xattrs to a stale handle. Files by inode, directories by
            // generation (EXPECT_DIR valid bit) — same check as SETXATTR.
            if !getattr_identity_ok(path, req.expected_ino, expect_type(req), &entry) {
                return (SwvfsReply::err(req.tag, -libc::ESTALE), Vec::new());
            }
            match entry.extended.get(&format!("{XATTR_PREFIX}{name}")) {
                Some(v) => {
                    let mut reply = SwvfsReply::ok(req.tag);
                    reply.datalen = v.len() as u32;
                    (reply, v.clone())
                }
                None => (SwvfsReply::err(req.tag, -libc::ENODATA), Vec::new()),
            }
        }
        Ok(None) => (SwvfsReply::err(req.tag, -libc::ENOENT), Vec::new()),
        Err(e) => {
            log::error!("getxattr {path} {name}: {e:#}");
            (SwvfsReply::err(req.tag, -libc::EIO), Vec::new())
        }
    }
}

async fn handle_setxattr(
    st: &mut State,
    req: &SwvfsReq,
    path: &str,
    name: &str,
    value: &[u8],
) -> (SwvfsReply, Vec<u8>) {
    let (dir, fname) = split_path(path);
    let entry = match st.client.lookup_entry(dir, fname).await {
        Ok(Some(e)) => e,
        Ok(None) => return (SwvfsReply::err(req.tag, -libc::ENOENT), Vec::new()),
        Err(e) => {
            log::error!("setxattr lookup {path}: {e:#}");
            return (SwvfsReply::err(req.tag, -libc::EIO), Vec::new());
        }
    };
    // Caller identity (same check GETATTR uses): the kernel stamps the target's
    // inode (file) or generation (directory, flagged by the EXPECT_DIR valid
    // bit, since req.mode carries the xattr flags). Refuse if the path was
    // delete+recreated BEFORE this lookup so the xattr can't land on — or type-
    // confuse onto — a replacement; the server-side patch below re-guards on the
    // stored inode under the filer's lock, closing the lookup→patch window.
    if !getattr_identity_ok(path, req.expected_ino, expect_type(req), &entry) {
        return (SwvfsReply::err(req.tag, -libc::ESTALE), Vec::new());
    }
    let key = format!("{XATTR_PREFIX}{name}");
    let guard_inode = entry.attributes.as_ref().map_or(0, |a| a.inode);
    // Apply the xattr as a SERVER-SIDE delta (PATCH_EXTENDED): the filer merges
    // just this key into the current entry under its per-path lock, so a
    // concurrent write to the file's data or another metadata field is never
    // clobbered, and XATTR_CREATE/REPLACE (and remove's ENODATA-on-absent) are
    // enforced atomically.
    let (value, must) = if req.valid & XATTR_REMOVE != 0 {
        (None, Some(XattrMust::Exist))
    } else if req.mode & libc::XATTR_CREATE as u32 != 0 {
        (Some(value.to_vec()), Some(XattrMust::NotExist))
    } else if req.mode & libc::XATTR_REPLACE as u32 != 0 {
        (Some(value.to_vec()), Some(XattrMust::Exist))
    } else {
        (Some(value.to_vec()), None)
    };
    match st
        .client
        .patch_extended(dir, fname, st.signature, guard_inode, &key, value, must)
        .await
    {
        Ok(Ok(())) => (SwvfsReply::ok(req.tag), Vec::new()),
        Ok(Err(refused)) => {
            let errno = match (refused, must) {
                (PatchRefused::StaleInode, _) => libc::ESTALE,
                (PatchRefused::Xattr, Some(XattrMust::NotExist)) => libc::EEXIST,
                (PatchRefused::Xattr, _) => libc::ENODATA,
            };
            (SwvfsReply::err(req.tag, -errno), Vec::new())
        }
        Err(e) => {
            log::error!("setxattr {path} {name}: {e:#}");
            (SwvfsReply::err(req.tag, -libc::EIO), Vec::new())
        }
    }
}

async fn handle_listxattr(st: &mut State, req: &SwvfsReq, path: &str) -> (SwvfsReply, Vec<u8>) {
    let (dir, fname) = split_path(path);
    match st.client.lookup_entry(dir, fname).await {
        Ok(Some(entry)) => {
            // Caller identity (see getxattr): don't list a recreated object's
            // xattr keys for a stale handle.
            if !getattr_identity_ok(path, req.expected_ino, expect_type(req), &entry) {
                return (SwvfsReply::err(req.tag, -libc::ESTALE), Vec::new());
            }
            let mut out = Vec::new();
            for k in entry.extended.keys() {
                if let Some(name) = k.strip_prefix(XATTR_PREFIX) {
                    out.extend_from_slice(name.as_bytes());
                    out.push(0);
                }
            }
            let mut reply = SwvfsReply::ok(req.tag);
            reply.datalen = out.len() as u32;
            (reply, out)
        }
        Ok(None) => (SwvfsReply::err(req.tag, -libc::ENOENT), Vec::new()),
        Err(e) => {
            log::error!("listxattr {path}: {e:#}");
            (SwvfsReply::err(req.tag, -libc::EIO), Vec::new())
        }
    }
}

/// Distributed advisory lock op via the filer's PosixLock service. The kernel
/// only sends these when loaded with distributed_locks=1; the daemon must also
/// be started with --distributed-locks.
async fn handle_lock(st: &mut State, req: &SwvfsReq, path: &str) -> (SwvfsReply, Vec<u8>) {
    if !st.dlm {
        // Daemon not configured for distributed locks: tell the kernel to fall
        // back to local VFS locking.
        return (SwvfsReply::err(req.tag, -libc::ENOSYS), Vec::new());
    }
    let key = lock_key(path);
    let range = PosixLockRange {
        start: req.offset,
        end: req.size,
        r#type: req.uid,
        sid: st.sid,
        owner: req.mtime_sec as u64,
        pid: req.gid,
        is_flock: req.valid & LOCK_FLOCK != 0,
    };
    // req.mode maps directly to PosixLockOp: TRY_LOCK(0), UNLOCK(1), GET_LK(2).
    let op = req.mode as i32;
    match st.client.posix_lock(&key, op, range, Vec::new()).await {
        Ok(resp) => {
            if req.mode == LOCK_GETLK {
                let mut reply = SwvfsReply::ok(req.tag);
                if let Some(c) = resp.conflict.filter(|_| resp.has_conflict) {
                    reply.nentries = 1; // signals "conflict present"
                    reply.attr.mode = c.r#type; // 1 rd / 2 wr / 3 unlock
                    reply.attr.size = c.start;
                    reply.attr.mtime_sec = c.end as i64;
                    reply.attr.uid = c.pid;
                }
                (reply, Vec::new())
            } else if req.mode == LOCK_UNLOCK {
                if let Some(v) = st.locks.lock().unwrap().get_mut(&key) {
                    v.retain(|l| !(l.owner == range.owner && l.is_flock == range.is_flock));
                }
                (SwvfsReply::ok(req.tag), Vec::new())
            } else if resp.granted {
                st.locks.lock().unwrap().entry(key).or_default().push(range);
                (SwvfsReply::ok(req.tag), Vec::new())
            } else {
                (SwvfsReply::err(req.tag, -libc::EAGAIN), Vec::new())
            }
        }
        Err(e) => {
            log::error!("lock {path}: {e:#}");
            (SwvfsReply::err(req.tag, -libc::EIO), Vec::new())
        }
    }
}

/// The key a path-keyed record moves to when `old` is renamed to `new`: the
/// renamed entry itself, or a descendant when a directory moved. None when the
/// rename does not touch it — a sibling sharing `old` as a name prefix stays.
fn rekey_renamed(old: &str, new: &str, key: &str) -> Option<String> {
    if key == old {
        return Some(new.to_string());
    }
    key.strip_prefix(old)
        .and_then(|rest| rest.strip_prefix('/'))
        .map(|rest| format!("{new}/{rest}"))
}

/// Whether a file that is being written would be in another bucket after the rename,
/// as when the directory of all buckets moves. Its write buffer would not be found.
fn changes_bucket(st: &State, old: &str, new: &str) -> bool {
    let bufs = st.bufs.lock().unwrap();
    bufs.iter().any(|(file, b)| {
        let mut moved = b.names.iter().filter_map(|n| rekey_renamed(old, new, n));
        moved.any(|n| st.key(&n, file.ino).bucket != file.bucket)
    })
}

async fn handle_rename(
    st: &mut State,
    req: &SwvfsReq,
    old: &str,
    new: &str,
) -> (SwvfsReply, Vec<u8>) {
    let (old_dir, old_name) = split_path(old);
    let (new_dir, new_name) = split_path(new);
    if in_different_buckets(&st.dir_buckets, old_dir, new_dir) {
        return (SwvfsReply::err(req.tag, -libc::EXDEV), Vec::new());
    }
    invalidate_read_entry(st, old);
    invalidate_read_entry(st, new);
    let names_change = st.names_change.clone();
    let _changing = names_change.read().await;
    if changes_bucket(st, old, new) {
        return (SwvfsReply::err(req.tag, -libc::EBUSY), Vec::new());
    }
    let replaced = match save_replaced(st, req.tag, new).await {
        Ok(file) => file,
        Err(reply) => return (reply, Vec::new()),
    };
    let replacements: HashMap<_, _> = {
        let bufs = st.bufs.lock().unwrap();
        bufs.iter().map(|(f, b)| (*f, b.replacements)).collect()
    };
    match st
        .client
        .rename(old_dir, old_name, new_dir, new_name, st.signature)
        .await
    {
        Ok(()) => {
            drop_replaced(st, new, replaced);
            st.links.renamed(old, new);
            for (file, b) in st.bufs.lock().unwrap().iter_mut() {
                b.renamed(old, new, replacements.get(file).copied());
            }
            (SwvfsReply::ok(req.tag), Vec::new())
        }
        Err(e) => {
            let msg = format!("{e:#}");
            log::error!("rename {old} -> {new}: {msg}");
            (SwvfsReply::err(req.tag, -errno_for(&msg)), Vec::new())
        }
    }
}

/// Create a special file (device node / fifo / socket). The kernel sends the
/// full `st_mode` in `req.mode` and the encoded device number in `req.size`.
async fn handle_mknod(st: &mut State, req: &SwvfsReq, path: &str) -> (SwvfsReply, Vec<u8>) {
    let (dir, name) = split_path(path);
    let (sec, nsec) = now_unix();
    let attrs = FuseAttributes {
        file_size: 0,
        file_mode: mode::linux_mode_to_go(req.mode),
        uid: req.uid,
        gid: req.gid,
        rdev: req.size as u32,
        mtime: sec,
        mtime_ns: nsec,
        crtime: sec,
        crtime_ns: nsec,
        ctime: sec,
        ctime_ns: nsec,
        atime: sec,
        atime_ns: nsec,
        inode: new_inode(path, now_ns()),
        ..Default::default()
    };
    let entry = Entry {
        name: name.to_string(),
        is_directory: false,
        attributes: Some(attrs),
        ..Default::default()
    };
    match st
        .client
        .create_entry(dir, entry.clone(), st.signature, false, true)
        .await
    {
        Ok(_) => {
            let mut reply = SwvfsReply::ok(req.tag);
            reply.attr = attr_from_entry(ino_for_entry(path, &entry), &entry);
            (reply, Vec::new())
        }
        Err(e) => {
            let msg = format!("{e:#}");
            log::error!("mknod {path}: {msg}");
            (SwvfsReply::err(req.tag, -errno_for(&msg)), Vec::new())
        }
    }
}

/// Hard link: `old` is the existing target, `new` the new name. Mirrors
/// `weed mount`'s Link — promote the source to hard-link mode, bump the shared
/// counter, then create the new name sharing chunks/extended/hard_link_id.
async fn handle_link(
    st: &mut State,
    req: &SwvfsReq,
    old: &str,
    new: &str,
) -> (SwvfsReply, Vec<u8>) {
    let (old_dir, old_name) = split_path(old);
    let (new_dir, new_name) = split_path(new);
    if in_different_buckets(&st.dir_buckets, old_dir, new_dir) {
        return (SwvfsReply::err(req.tag, -libc::EXDEV), Vec::new());
    }

    let old_entry = match st.client.lookup_entry(old_dir, old_name).await {
        Ok(Some(e)) => e,
        Ok(None) => return (SwvfsReply::err(req.tag, -libc::ENOENT), Vec::new()),
        Err(e) => {
            log::error!("link lookup {old}: {e:#}");
            return (SwvfsReply::err(req.tag, -libc::EIO), Vec::new());
        }
    };
    // Hard links to directories are not permitted.
    if old_entry.is_directory {
        return (SwvfsReply::err(req.tag, -libc::EPERM), Vec::new());
    }
    // Caller identity: the kernel stamps the source file's inode. Refuse if
    // `old` was delete+recreated before this lookup. The stored inode we read
    // here re-guards the server-side link against a recreate in the window.
    if req.expected_ino > 1 && ino_for_entry(old, &old_entry) != req.expected_ino {
        return (SwvfsReply::err(req.tag, -libc::ESTALE), Vec::new());
    }
    let src_inode = old_entry.attributes.as_ref().map_or(0, |a| a.inode);

    // The ENTIRE link is done server-side under the source's per-path lock: the
    // filer reads the current source, mints/reuses the shared id authoritatively,
    // bumps the counter, and creates the new name as a complete clone — so a
    // client-generated id can't split the link and a stale client copy can't
    // corrupt (or roll back) the shared hard-link blob.
    match st
        .client
        .hard_link(
            old_dir,
            old_name,
            new_dir,
            new_name,
            st.signature,
            src_inode,
        )
        .await
    {
        // Empty reply: the kernel reuses the source inode and inc_nlink()s it.
        Ok(()) => {
            // The link just converted `old` into hard-link mode, but a clone
            // cached before it still shows an empty hard_link_id and would
            // pass the hard-link cache guard forever — and the subscriber
            // skips our own signed event, so nothing else evicts it. Doing
            // this AFTER the RPC covers every interleaving: a read that
            // resolved the pre-link entry either stored already (dropped here
            // by path match) or stores later (refused by the generation
            // bump), and a fresh lookup now sees the hard-linked entry, which
            // is never cached.
            invalidate_read_entry(st, old);
            st.links
                .note(st.key(old, ino_for_entry(old, &old_entry)), old, new);
            (SwvfsReply::ok(req.tag), Vec::new())
        }
        Err(e) => {
            let msg = format!("{e:#}");
            // Match the filer's full, distinctive error phrases, not bare words:
            // the server embeds the caller's paths in the message, so a plain
            // "directory"/"exist" test would misclassify a link whose path
            // merely contains that substring (e.g. `/vol/subdirectory/name`).
            let errno = if msg.contains("stale inode") {
                libc::ESTALE
            } else if msg.contains("hard link to a directory") {
                libc::EPERM
            } else if msg.contains("already exists") {
                libc::EEXIST
            } else {
                log::error!("link {old} -> {new}: {msg}");
                libc::EIO
            };
            (SwvfsReply::err(req.tag, -errno), Vec::new())
        }
    }
}

/// Filesystem-wide statistics (filer Statistics RPC), mirroring `weed mount`'s
/// StatFs: 512-byte blocks, files = i64::MAX. Returned as the reply data payload.
async fn handle_statfs(st: &mut State, req: &SwvfsReq) -> (SwvfsReply, Vec<u8>) {
    const BLOCK_SIZE: u64 = 512;
    let (collection, replication) = (st.collection.clone(), st.replication.clone());
    let resp = match st.client.statistics(&replication, &collection, "0s").await {
        Ok(r) => r,
        Err(e) => {
            log::error!("statfs: {e:#}");
            return (SwvfsReply::err(req.tag, -libc::EIO), Vec::new());
        }
    };
    let blocks = (resp.total_size / BLOCK_SIZE).max(1);
    let used = resp.used_size / BLOCK_SIZE;
    let free = blocks.saturating_sub(used);
    let files = i64::MAX as u64;
    let sfs = SwvfsStatfs {
        blocks,
        bfree: free,
        bavail: free,
        files,
        ffree: files.saturating_sub(resp.file_count),
        bsize: BLOCK_SIZE as u32,
        namelen: 255,
    };
    let data = proto::as_bytes(&sfs).to_vec();
    let mut reply = SwvfsReply::ok(req.tag);
    reply.datalen = data.len() as u32;
    (reply, data)
}

/// Read-only ops have no shared mutable state beyond the interior-mutable caches,
/// so they can run concurrently (spawned). Mutations and READDIR go through the
/// [`MutationScheduler`], which runs non-conflicting ones concurrently and keeps
/// conflicting ones (same path, or one a parent of the other) in arrival order.
fn is_read_only(op: u32) -> bool {
    matches!(
        op,
        OP_LOOKUP
            | OP_GETATTR
            | OP_READ
            | OP_READLINK
            | OP_GETXATTR
            | OP_LISTXATTR
            | OP_STATFS
            | OP_RESOLVE
            | OP_INDEX
    )
}

/// Max metadata mutations dispatched to the filer concurrently. Bounds the load
/// the daemon puts on the filer and the number of in-flight per-path handlers;
/// non-conflicting creates/writes across files run up to this many at a time.
const MUTATION_CONCURRENCY: usize = 16;

/// Synthetic conflict key shared by every READDIR. They must serialize with one
/// another (the single-slot readdir cache is not concurrency-safe) but need not
/// order against path-based mutations. It is not a `/`-rooted path, so
/// [`is_ancestor_or_self`] never relates it to a real path — only to itself.
const READDIR_KEY: &str = "\0readdir";

/// Does `a` name `b` or an ancestor directory of `b`? Paths are filer-absolute and
/// already clean (the kernel sends normalized paths), so this is a prefix test on
/// `/`-delimited components — `/a/b` is an ancestor of `/a/b/c` but not `/a/bc`.
fn is_ancestor_or_self(a: &str, b: &str) -> bool {
    if a == b {
        return true;
    }
    if a == "/" {
        // Root is an ancestor of every real (non-root) path, but not of the
        // READDIR sentinel, which is not `/`-rooted.
        return b.len() > 1 && b.starts_with('/');
    }
    b.len() > a.len() && b.starts_with(a) && b.as_bytes()[a.len()] == b'/'
}

/// Two mutations conflict — must run in arrival order rather than concurrently —
/// when any path one touches equals, is an ancestor of, or is a descendant of any
/// path the other touches. Equal paths protect the write buffer and the
/// read-entry cache from interleaving; ancestor/descendant preserves namespace
/// dependencies, e.g. `mkdir /a/b` completes before `create /a/b/c`, and `rmdir
/// /a/b` only after entries beneath it are gone.
fn paths_conflict(a: &[String], b: &[String]) -> bool {
    a.iter().any(|x| {
        b.iter()
            .any(|y| is_ancestor_or_self(x, y) || is_ancestor_or_self(y, x))
    })
}

/// Marks, with the path, a request that works on the write buffers of a path but
/// came without the inode. Older kernel modules send none to flush or release.
const NO_INODE: &str = "\0noino";

fn inode_key(ino: u64) -> String {
    format!("\0ino{ino}")
}

/// The paths a mutation touches, used for conflict detection. Rename and link act
/// on two paths (both must be free of conflicts); READDIR uses the shared
/// sentinel; everything else touches its single target path. What changes a
/// file's data or size also touches its inode, as its names share a write buffer.
/// If the kernel did not send `ino`, [`MutationScheduler::find_inodes`] adds it.
fn touched_paths(op: u32, ino: u64, path1: &str, path2: &str) -> Vec<String> {
    match op {
        OP_READDIR => vec![READDIR_KEY.to_string()],
        OP_RENAME | OP_LINK => {
            let mut v = vec![path1.to_string()];
            if !path2.is_empty() {
                v.push(path2.to_string());
            }
            if op == OP_RENAME {
                v.push(format!("{NO_INODE}{path2}")); // the file it replaces
            }
            v
        }
        OP_WRITE | OP_FLUSH | OP_RELEASE | OP_SETATTR if ino > 1 => {
            vec![path1.to_string(), inode_key(ino)]
        }
        OP_FLUSH | OP_RELEASE | OP_UNLINK => vec![path1.to_string(), format!("{NO_INODE}{path1}")],
        _ => vec![path1.to_string()],
    }
}

/// A mutation awaiting dispatch: a monotonic id, the paths it touches, and the
/// transport-specific payload needed to actually run it.
struct Pending<T> {
    id: u64,
    touched: Vec<String>,
    payload: T,
}

/// Conflict-gated mutation scheduler — owned by a single driver task, so it needs
/// no internal locking. It replaces the former single serial executor: mutations
/// whose touched-path sets do not conflict run concurrently (up to `cap`), while
/// conflicting ones (same path, or parent/child) stay in arrival order. This lets
/// independent files — many creates in one directory, or spread across a tree —
/// parallelize their filer round-trips, the throughput win over strict serial
/// dispatch, without reordering a directory create ahead of its children.
struct MutationScheduler<T> {
    queue: VecDeque<Pending<T>>,
    inflight: Vec<(u64, Vec<String>)>,
    next_id: u64,
    cap: usize,
}

impl<T> MutationScheduler<T> {
    fn new(cap: usize) -> Self {
        Self {
            queue: VecDeque::new(),
            inflight: Vec::new(),
            next_id: 0,
            cap,
        }
    }

    /// Enqueue a mutation, preserving arrival order.
    fn submit(&mut self, touched: Vec<String>, payload: T) {
        let id = self.next_id;
        self.next_id += 1;
        self.queue.push_back(Pending {
            id,
            touched,
            payload,
        });
    }

    /// Look up the inodes that the kernel did not send. What can start has no
    /// earlier request on its path left, so these are the buffers it works on.
    fn find_inodes(&mut self, bufs: &Mutex<BTreeMap<FileKey, WriteBuf>>) {
        for p in &mut self.queue {
            if let Some(i) = p.touched.iter().position(|k| k.starts_with(NO_INODE)) {
                p.touched.truncate(i + 1);
                let files = written_through(bufs, &p.touched[i][NO_INODE.len()..]);
                p.touched.extend(files.iter().map(|f| inode_key(f.ino)));
            }
        }
    }

    /// Mark an in-flight mutation finished, freeing its concurrency slot and any
    /// ops that were blocked behind it.
    fn complete(&mut self, id: u64) {
        self.inflight.retain(|(i, _)| *i != id);
    }

    /// Nothing queued and nothing in flight — the driver can stop once it is
    /// also done accepting new work (used to drain cleanly on shutdown).
    fn is_idle(&self) -> bool {
        self.queue.is_empty() && self.inflight.is_empty()
    }

    /// Remove and return every queued mutation that may start now: it conflicts
    /// with no in-flight op and no still-blocked earlier op (so conflicting ops
    /// keep arrival order), and a concurrency slot is free. A blocked op also
    /// blocks any later op that conflicts with it, so an independent op may pass a
    /// blocked one but a dependent op may not.
    fn drain_runnable(&mut self) -> Vec<(u64, T)> {
        let mut started = Vec::new();
        let mut blockers: Vec<Vec<String>> = self.inflight.iter().map(|(_, t)| t.clone()).collect();
        let mut i = 0;
        while i < self.queue.len() {
            if self.inflight.len() >= self.cap {
                break;
            }
            let touches = self.queue[i].touched.clone();
            if blockers.iter().any(|b| paths_conflict(b, &touches)) {
                blockers.push(touches);
                i += 1;
            } else {
                let p = self.queue.remove(i).unwrap();
                self.inflight.push((p.id, p.touched.clone()));
                blockers.push(p.touched);
                started.push((p.id, p.payload));
                // queue shifted left under index i; do not advance.
            }
        }
        started
    }
}

/// A request that the shutdown waits for.
type Serving = tokio::sync::OwnedRwLockReadGuard<()>;

/// Route one request to its handler. Drop the guard once the module has the reply.
async fn dispatch(
    st: &mut State,
    req: &SwvfsReq,
    path1: &str,
    path2: &str,
    data: &[u8],
) -> (SwvfsReply, Vec<u8>, Serving) {
    let serving = st.serving.clone().read_owned().await;
    let (reply, payload) = serve(st, req, path1, path2, data).await;
    let buffers = matches!(req.op, OP_WRITE | OP_FLUSH | OP_RELEASE)
        || req.op == OP_SETATTR && req.valid & SET_SIZE != 0;
    if buffers {
        let reply = st.tell_saved(reply, path1, req.expected_ino);
        return (reply, payload, serving);
    }
    (reply, payload, serving)
}

async fn serve(
    st: &mut State,
    req: &SwvfsReq,
    path1: &str,
    path2: &str,
    data: &[u8],
) -> (SwvfsReply, Vec<u8>) {
    match req.op {
        OP_LOOKUP | OP_GETATTR => handle_attr(st, req, path1).await,
        OP_READDIR => handle_readdir(st, req, path1).await,
        OP_READ => handle_read(st, req, path1).await,
        OP_CREATE => handle_create(st, req, path1, false).await,
        OP_MKDIR => handle_create(st, req, path1, true).await,
        OP_UNLINK => handle_remove(st, req, path1, false).await,
        OP_RMDIR => handle_remove(st, req, path1, true).await,
        OP_SETATTR => handle_setattr(st, req, path1).await,
        OP_WRITE => handle_write(st, req, path1, data).await,
        OP_FLUSH | OP_RELEASE => handle_flush(st, req, path1).await,
        OP_RENAME => handle_rename(st, req, path1, path2).await,
        OP_SYMLINK => handle_symlink(st, req, path1, path2).await,
        OP_READLINK => handle_readlink(st, req, path1).await,
        OP_GETXATTR => handle_getxattr(st, req, path1, path2).await,
        OP_SETXATTR => handle_setxattr(st, req, path1, path2, data).await,
        OP_LISTXATTR => handle_listxattr(st, req, path1).await,
        OP_LINK => handle_link(st, req, path1, path2).await,
        OP_MKNOD => handle_mknod(st, req, path1).await,
        OP_STATFS => handle_statfs(st, req).await,
        OP_RESOLVE => handle_resolve(st, req, path1).await,
        OP_INDEX => handle_index(st, req, path1).await,
        OP_LOCK => handle_lock(st, req, path1).await,
        other => {
            log::warn!("unknown op {other}");
            (SwvfsReply::err(req.tag, -libc::ENOSYS), Vec::new())
        }
    }
}

/// A request's two paths. Bytes that are not UTF-8 are refused, not rewritten:
/// the filer keeps names in proto strings, and a lossy decode maps different
/// names onto one entry. Making such a name fails with EILSEQ; one that has to
/// exist already cannot, so it is not found.
fn request_paths(req: &SwvfsReq, path1: &[u8], path2: &[u8]) -> Result<(String, String), i32> {
    let op = req.op;
    let xattr_must_exist = op == OP_GETXATTR
        || (op == OP_SETXATTR
            && (req.valid & XATTR_REMOVE != 0 || req.mode & libc::XATTR_REPLACE as u32 != 0));
    match (std::str::from_utf8(path1), std::str::from_utf8(path2)) {
        (Ok(p1), Ok(p2)) => Ok((p1.to_owned(), p2.to_owned())),
        (Err(_), _) if matches!(op, OP_CREATE | OP_MKDIR | OP_MKNOD | OP_SYMLINK) => {
            Err(libc::EILSEQ)
        }
        (Err(_), _) => Err(libc::ENOENT),
        (Ok(_), Err(_)) if xattr_must_exist => Err(libc::ENODATA),
        (Ok(_), Err(_)) => Err(libc::EILSEQ),
    }
}

/// Serialise a reply (header + payload) for the device.
fn encode_reply(reply: &SwvfsReply, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(std::mem::size_of::<SwvfsReply>() + payload.len());
    out.extend_from_slice(proto::as_bytes(reply));
    out.extend_from_slice(payload);
    out
}

/// Run the daemon: connect to the filer, open the kernel char device, and serve
/// requests until the device closes, using `transport` for the volume data
/// plane. The caller parses [`Args`], initializes logging, and selects the
/// transport, volume HTTP in `sw-kd`.
pub fn run(
    args: Args,
    security: Arc<sw_client::Security>,
    transport: Arc<dyn sw_client::VolumeTransport>,
) -> Result<()> {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_name("sw-kd-io")
        .build()
        .context("tokio runtime")?;

    log::info!("connecting to filer {}", args.filer);
    let mut client = rt
        .block_on(FilerClient::connect_with(&args.filer, &security))
        .context("connecting to filer")?;
    let config = rt
        .block_on(client.get_configuration())
        .context("fetching filer config")?;
    sw_client::enforce_inode_condition(&config).with_context(|| args.filer.clone())?;
    // Upload chunk size: a client-side choice (default DEFAULT_CHUNK_MB), capped
    // by the filer's configured maximum so we never exceed the cluster limit.
    let cap = if config.max_mb > 0 {
        config.max_mb
    } else {
        u32::MAX
    };
    let want_mb = if args.chunk_mb > 0 {
        args.chunk_mb
    } else {
        DEFAULT_CHUNK_MB
    };
    let chunk_size = want_mb.min(cap).max(1) as usize * 1024 * 1024;

    let dev = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&args.dev)
        .with_context(|| format!("opening {}", args.dev))?;
    log::info!(
        "connected to kernel module via {} (stateless/path-based)",
        args.dev
    );

    let dlm = args.distributed_locks;
    // Per-mount session id (no rand dep): mix the clock and pid.
    let sid = {
        let n = sw_client::now_ns() as u64;
        let pid = std::process::id() as u64;
        (n.rotate_left(17) ^ (pid << 32) ^ pid).max(1)
    };
    // Non-zero per-mount mutation signature (0 means "unsigned"; the subscriber
    // skips events carrying it).
    let signature = (sid as i32) | 1;
    let locks: LockTable = std::sync::Arc::new(std::sync::Mutex::new(HashMap::new()));
    // Clone a filer client for the keepalive task before `client` moves into State.
    let keepalive_client = if dlm { Some(client.clone()) } else { None };

    let chunk_cache_bytes = args.chunk_cache_mb as usize * 1024 * 1024;
    log::info!(
        "whole-chunk read cache: {} MiB (--chunk-cache-mb)",
        args.chunk_cache_mb
    );
    read_kernel_features();
    let (outdated_tx, outdated_rx) = tokio::sync::mpsc::unbounded_channel();
    let st = State {
        indexer: index::Indexer::spawn(rt.handle(), client.clone()),
        client,
        volumes: VolumeReader::with_transport_capped(transport.clone(), chunk_cache_bytes)
            .with_read_key(security.read_key.clone()),
        writer: Writer::with_transport(transport),
        bufs: Arc::default(),
        names_change: Arc::default(),
        saves: Arc::new(Saves::new()),
        links: Arc::default(),
        chunk_size,
        collection: config.collection.clone(),
        replication: config.replication.clone(),
        dir_buckets: config.dir_buckets.clone(),
        readdir_cache: Arc::new(Mutex::new(None)),
        read_entry: Arc::new(ReadEntryCache::default()),
        fatal_writes: Arc::new(Mutex::new(HashMap::new())),
        dlm,
        sid,
        signature,
        locks: locks.clone(),
        seal_notify: Arc::new(tokio::sync::Notify::new()),
        serving: Arc::new(tokio::sync::RwLock::new(())),
        save_count: Arc::new(AtomicU64::new(now_ns() as u64)),
        copies_told: Arc::default(),
        outdated: outdated_tx,
    };
    shutdown::spawn(
        rt.handle(),
        st.clone(),
        dev.try_clone().context("dup device fd for the shutdown")?,
    )?;

    // Renew held lock leases well within the filer's session TTL (~15s).
    if let Some(mut kc) = keepalive_client {
        log::info!("distributed advisory locks: ON (sid={sid:#x})");
        let locks_ka = locks.clone();
        rt.spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_secs(5));
            loop {
                tick.tick().await;
                let held: Vec<(String, Vec<PosixLockRange>)> = locks_ka
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|(_, v)| !v.is_empty())
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                for (key, ranges) in held {
                    let head = ranges[0];
                    if let Err(e) = kc.posix_lock(&key, POSIX_OP_KEEP_ALIVE, head, ranges).await {
                        log::warn!("lock keepalive {key}: {e:#}");
                    }
                }
            }
        });
    }

    // Follow filer metadata changes and push cache invalidations to the kernel
    // module for other clients' changes (our own are skipped by signature). A dup
    // of the device fd carries the pushes, independent of the request transport.
    // Capture the subscription cursor BEFORE serving any kernel request below:
    // the follower thread connects asynchronously, so sampling "now" inside it
    // could race request serving repopulating the cache, permanently skipping a
    // remote change made in that window. Resuming from this pre-serving cursor
    // (the filer replays its log) closes that gap.
    let inval_since_ns = now_ns();
    invalidate::spawn(
        st.client.clone(),
        signature,
        dev.try_clone().context("dup device fd for invalidation")?,
        inval_since_ns,
        st.read_entry.clone(),
        st.bufs.clone(),
        st.copies_told.clone(),
        outdated_rx,
    );

    if args.io_uring {
        log::info!(
            "transport: io_uring ring (QD={}, {} KiB/slot)",
            RING_QD,
            RING_BUF / 1024
        );
        #[cfg(target_os = "linux")]
        {
            let fd = dev.as_raw_fd();
            rt.block_on(run_ring(rt.handle().clone(), fd, st))?;
            drop(dev); /* keep the fd (hence dev) alive across run_ring */
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (&dev, &st);
            anyhow::bail!("--io-uring transport requires Linux");
        }
    } else {
        log::info!("transport: read()/write()");
        run_legacy(&rt, dev, st)?;
    }
    Ok(())
}

/// The read()/write() transport: a blocking read loop dispatching to a dedicated
/// reply-writer thread. Read-only ops run concurrently on the runtime; mutations
/// and READDIR go through the conflict-gated [`MutationScheduler`] so independent
/// ones overlap while same-path and parent/child ops stay ordered.
fn run_legacy(rt: &tokio::runtime::Runtime, mut dev: std::fs::File, st: State) -> Result<()> {
    // A dup of the same fd (not a second open, so no -EBUSY) used by a dedicated
    // writer thread; replies are matched by tag, so out-of-order writes from
    // concurrent handlers are fine.
    let mut dev_w = dev.try_clone().context("dup device fd")?;
    let (reply_tx, reply_rx) = std::sync::mpsc::channel::<(Vec<u8>, Option<Serving>)>();
    let writer = std::thread::spawn(move || {
        while let Ok((bytes, _serving)) = reply_rx.recv() {
            if let Err(e) = dev_w.write_all(&bytes) {
                log::error!("writing reply: {e}");
            }
        }
    });

    // The mutation scheduler runs on the runtime: the read loop submits each
    // mutation (with the paths it touches) and keeps reading, never blocking on a
    // filer round-trip. The driver spawns non-conflicting handlers concurrently
    // and is woken by handler completions to release ops that were waiting.
    type LegacyMut = (SwvfsReq, String, String, Vec<u8>);
    let (mut_tx, mut mut_rx) = tokio::sync::mpsc::unbounded_channel::<(Vec<String>, LegacyMut)>();
    let (done_tx, mut done_rx) = tokio::sync::mpsc::unbounded_channel::<u64>();
    {
        let st = st.clone();
        let reply_tx = reply_tx.clone();
        let rt_handle = rt.handle().clone();
        rt.spawn(async move {
            let mut sched = MutationScheduler::new(MUTATION_CONCURRENCY);
            // On shutdown (read loop gone, `mut_rx` closed) keep draining queued and
            // in-flight mutations rather than dropping them — a queued FLUSH/RELEASE
            // must still reach the filer. Stop accepting new work, then exit once
            // everything submitted has run.
            let mut shutting_down = false;
            loop {
                if shutting_down && sched.is_idle() {
                    break;
                }
                tokio::select! {
                    m = mut_rx.recv(), if !shutting_down => match m {
                        Some((touched, payload)) => sched.submit(touched, payload),
                        None => shutting_down = true,
                    },
                    d = done_rx.recv() => match d {
                        Some(id) => sched.complete(id),
                        None => break,
                    },
                }
                sched.find_inodes(&st.bufs);
                for (id, (req, p1, p2, data)) in sched.drain_runnable() {
                    let mut sst = st.clone();
                    let reply_tx = reply_tx.clone();
                    let done_tx = done_tx.clone();
                    rt_handle.spawn(async move {
                        let (reply, payload, serving) =
                            dispatch(&mut sst, &req, &p1, &p2, &data).await;
                        let _ = reply_tx.send((encode_reply(&reply, &payload), Some(serving)));
                        let _ = done_tx.send(id);
                    });
                }
            }
        });
    }

    // Big enough for a header + two paths + a full WRITE payload.
    let mut rbuf = vec![0u8; HDR_LEN + 2 * PATH_MAX + MAX_WRITE];

    loop {
        let n = match dev.read(&mut rbuf) {
            Ok(0) => {
                log::warn!("device EOF; exiting");
                break;
            }
            Ok(n) if n >= HDR_LEN => n,
            Ok(n) => {
                log::error!("short device read ({n} bytes); skipping");
                continue;
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e).context("reading from device"),
        };

        // SAFETY: the kernel writes exactly a swvfs_req header with this layout.
        let req: SwvfsReq = unsafe { std::ptr::read_unaligned(rbuf.as_ptr() as *const SwvfsReq) };

        let (p1, p2, dl) = (req.plen1 as usize, req.plen2 as usize, req.dlen as usize);
        if n < HDR_LEN + p1 + p2 + dl {
            log::error!("short payload (n={n}, need {})", HDR_LEN + p1 + p2 + dl);
            continue;
        }
        let (path1, path2) = match request_paths(
            &req,
            &rbuf[HDR_LEN..HDR_LEN + p1],
            &rbuf[HDR_LEN + p1..HDR_LEN + p1 + p2],
        ) {
            Ok(paths) => paths,
            Err(errno) => {
                let reply = encode_reply(&SwvfsReply::err(req.tag, -errno), &[]);
                let _ = reply_tx.send((reply, None));
                continue;
            }
        };
        let data = rbuf[HDR_LEN + p1 + p2..HDR_LEN + p1 + p2 + dl].to_vec();

        log::debug!("op={} path={}", req.op, path1);

        if is_read_only(req.op) {
            // Concurrent: clone the (cheap) state and handle on the runtime so
            // multiple reads/lookups overlap their network round-trips.
            let mut st = st.clone();
            let tx = reply_tx.clone();
            rt.spawn(async move {
                let (reply, payload, serving) =
                    dispatch(&mut st, &req, &path1, &path2, &data).await;
                let _ = tx.send((encode_reply(&reply, &payload), Some(serving)));
            });
        } else {
            // Mutations + READDIR: hand to the scheduler, which orders conflicting
            // ones and runs the rest concurrently. If the scheduler is gone the
            // daemon is tearing down, so dropping the request is fine.
            let touched = touched_paths(req.op, req.expected_ino, &path1, &path2);
            let _ = mut_tx.send((touched, (req, path1, path2, data)));
        }
    }
    drop(reply_tx);
    drop(mut_tx); // let the scheduler task drain and exit
    let _ = writer.join();
    Ok(())
}

#[cfg(target_os = "linux")]
type Ring = io_uring::IoUring<io_uring::squeue::Entry128, io_uring::cqueue::Entry>;

/// Build a uring_cmd SQE carrying a swvfs_uring_cmd in its inline cmd[] area,
/// tagged with the slot index as user_data.
#[cfg(target_os = "linux")]
fn build_cmd(
    dev_fd: std::os::fd::RawFd,
    op: u32,
    slot: usize,
    addr: usize,
    buf_len: usize,
    reply_len: usize,
) -> io_uring::squeue::Entry128 {
    let c = SwvfsUringCmd {
        buf_addr: addr as u64,
        buf_len: buf_len as u32,
        slot: slot as u32,
        reply_len: reply_len as u32,
        _pad: 0,
    };
    let mut cmd = [0u8; 80];
    let cb = proto::as_bytes(&c);
    cmd[..cb.len()].copy_from_slice(cb);
    io_uring::opcode::UringCmd80::new(io_uring::types::Fd(dev_fd), op)
        .cmd(cmd)
        .build()
        .user_data(slot as u64)
}

/// Push an SQE, submitting to drain the queue if it is momentarily full.
#[cfg(target_os = "linux")]
fn push_sqe(ring: &mut Ring, sqe: &io_uring::squeue::Entry128) {
    loop {
        // SAFETY: sqe is a complete, owned entry; the buffers it points at
        // outlive the in-flight command (owned by the ring driver for the run).
        if unsafe { ring.submission().push(sqe) }.is_ok() {
            return;
        }
        let _ = ring.submit();
    }
}

/// Read a delivered slot's op code and path(s) without consuming it, so the
/// scheduler can compute conflicts before a handler runs. SAFETY: as for
/// `serve_slot`, the caller owns [addr, addr+req_len) until the slot's COMMIT.
#[cfg(target_os = "linux")]
unsafe fn read_req_paths(addr: usize, req_len: usize) -> (u32, u64, String, String) {
    if req_len < HDR_LEN {
        return (0, 0, String::new(), String::new());
    }
    let inbuf = std::slice::from_raw_parts(addr as *const u8, req_len);
    let req: SwvfsReq = std::ptr::read_unaligned(inbuf.as_ptr() as *const SwvfsReq);
    let (p1, p2) = (req.plen1 as usize, req.plen2 as usize);
    // checked_add so a corrupt header can't overflow the bound check (and then
    // out-of-bounds-slice) on a 32-bit usize.
    let end = HDR_LEN.checked_add(p1).and_then(|s| s.checked_add(p2));
    if end.is_none_or(|need| req_len < need) {
        return (req.op, req.expected_ino, String::new(), String::new());
    }
    let path1 = String::from_utf8_lossy(&inbuf[HDR_LEN..HDR_LEN + p1]).into_owned();
    let path2 = String::from_utf8_lossy(&inbuf[HDR_LEN + p1..HDR_LEN + p1 + p2]).into_owned();
    (req.op, req.expected_ino, path1, path2)
}

/// Decode the request in slot buffer [addr, addr+req_len), dispatch it, and write
/// the reply (header + payload) back into the same buffer; returns the reply
/// length. SAFETY: the caller guarantees exclusive access to [addr, addr+cap) for
/// the duration (the kernel owns it only while a FETCH/COMMIT for the slot is
/// in flight, which is not the case between its delivery CQE and our COMMIT).
#[cfg(target_os = "linux")]
async unsafe fn serve_slot(
    st: &mut State,
    addr: usize,
    cap: usize,
    req_len: usize,
) -> (usize, Option<Serving>) {
    let refuse = |tag, errno: i32| {
        let n = unsafe { write_reply(addr, cap, &SwvfsReply::err(tag, -errno), &[]) };
        (n, None)
    };
    if req_len < HDR_LEN {
        return refuse(0, libc::EIO);
    }
    let inbuf = std::slice::from_raw_parts(addr as *const u8, req_len);
    let req: SwvfsReq = std::ptr::read_unaligned(inbuf.as_ptr() as *const SwvfsReq);
    let (p1, p2, dl) = (req.plen1 as usize, req.plen2 as usize, req.dlen as usize);
    if req_len < HDR_LEN + p1 + p2 + dl {
        return refuse(req.tag, libc::EIO);
    }
    let (path1, path2) = match request_paths(
        &req,
        &inbuf[HDR_LEN..HDR_LEN + p1],
        &inbuf[HDR_LEN + p1..HDR_LEN + p1 + p2],
    ) {
        Ok(paths) => paths,
        Err(errno) => return refuse(req.tag, errno),
    };
    let data = inbuf[HDR_LEN + p1 + p2..HDR_LEN + p1 + p2 + dl].to_vec();
    // We no longer read inbuf; safe to overwrite the slot with the reply below.
    let (reply, payload, serving) = dispatch(st, &req, &path1, &path2, &data).await;
    (write_reply(addr, cap, &reply, &payload), Some(serving))
}

/// Write a reply header + payload directly into the slot buffer; returns bytes
/// written. SAFETY: caller owns [addr, addr+cap); RING_BUF is sized to hold any
/// reply, so the clamp is purely defensive.
#[cfg(target_os = "linux")]
unsafe fn write_reply(addr: usize, cap: usize, reply: &SwvfsReply, payload: &[u8]) -> usize {
    let hdr = proto::as_bytes(reply);
    let outbuf = std::slice::from_raw_parts_mut(addr as *mut u8, cap);
    let total = hdr.len() + payload.len();
    if total > cap {
        let n = cap.min(hdr.len());
        outbuf[..n].copy_from_slice(&hdr[..n]);
        return n;
    }
    outbuf[..hdr.len()].copy_from_slice(hdr);
    outbuf[hdr.len()..total].copy_from_slice(payload);
    total
}

/// The io_uring_cmd transport: a single-owner ring driver. It arms a FETCH per
/// slot, routes each delivered request (read-only -> spawned; mutation/READDIR ->
/// the conflict-gated scheduler, which runs non-conflicting ops concurrently and
/// keeps conflicting ones in arrival order), and on each handler completion
/// submits COMMIT_AND_FETCH to re-arm the slot. Slot buffers are owned here for
/// the whole run (stable addresses); the kernel copies requests into / replies
/// out of them.
#[cfg(target_os = "linux")]
async fn run_ring(rt: tokio::runtime::Handle, dev_fd: std::os::fd::RawFd, st: State) -> Result<()> {
    use io_uring::IoUring;
    use std::os::fd::{FromRawFd, OwnedFd};
    use tokio::io::unix::AsyncFd;

    let qd = RING_QD;
    let buf_len = RING_BUF;

    let mut bufs: Vec<Box<[u8]>> = (0..qd)
        .map(|_| vec![0u8; buf_len].into_boxed_slice())
        .collect();
    let addrs: Vec<usize> = bufs.iter_mut().map(|b| b.as_mut_ptr() as usize).collect();

    let mut ring: Ring = IoUring::builder()
        .build((qd * 2) as u32)
        .context("building io_uring")?;

    // Wake the driver when CQEs are posted, without a busy loop.
    let efd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
    if efd < 0 {
        return Err(std::io::Error::last_os_error()).context("eventfd");
    }
    let efd = unsafe { OwnedFd::from_raw_fd(efd) };
    let efd_raw = efd.as_raw_fd();
    ring.submitter()
        .register_eventfd(efd_raw)
        .context("register_eventfd")?;
    let async_efd = AsyncFd::new(efd).context("AsyncFd")?;

    // Replies flow back from handlers as (slot, (reply_len, guard)); only this driver
    // submits to the ring.
    let (compl_tx, mut compl_rx) =
        tokio::sync::mpsc::unbounded_channel::<(u32, (usize, Option<Serving>))>();
    // Mutations + READDIR go to the conflict-gated scheduler: non-conflicting ops
    // run concurrently, while same-path and parent/child ops keep arrival order
    // (so the single-slot readdir cache and per-path write buffer stay correct and
    // a directory is created before its children). Handlers signal completion on
    // `done_tx` so the driver releases any ops that were waiting behind them.
    let (mut_tx, mut mut_rx) = tokio::sync::mpsc::unbounded_channel::<(u32, usize, usize)>();
    let (done_tx, mut done_rx) = tokio::sync::mpsc::unbounded_channel::<u64>();
    {
        let st = st.clone();
        let ctx = compl_tx.clone();
        let spawn = rt.clone();
        rt.spawn(async move {
            let mut sched: MutationScheduler<(u32, usize, usize)> =
                MutationScheduler::new(MUTATION_CONCURRENCY);
            // On shutdown keep draining so a queued FLUSH/RELEASE still reaches the
            // filer; stop accepting new work, then exit once everything has run.
            let mut shutting_down = false;
            loop {
                if shutting_down && sched.is_idle() {
                    break;
                }
                tokio::select! {
                    m = mut_rx.recv(), if !shutting_down => match m {
                        // SAFETY: we own the slot at `addr` until its COMMIT, which
                        // only happens after the handler we'll spawn replies.
                        Some((slot, addr, req_len)) => {
                            let (op, ino, p1, p2) = unsafe { read_req_paths(addr, req_len) };
                            sched.submit(touched_paths(op, ino, &p1, &p2), (slot, addr, req_len));
                        }
                        None => shutting_down = true,
                    },
                    d = done_rx.recv() => match d {
                        Some(id) => sched.complete(id),
                        None => break,
                    },
                }
                sched.find_inodes(&st.bufs);
                for (id, (slot, addr, req_len)) in sched.drain_runnable() {
                    let mut sst = st.clone();
                    let ctx = ctx.clone();
                    let done_tx = done_tx.clone();
                    spawn.spawn(async move {
                        let n = unsafe { serve_slot(&mut sst, addr, buf_len, req_len).await };
                        let _ = ctx.send((slot, n));
                        let _ = done_tx.send(id);
                    });
                }
            }
        });
    }

    for (slot, &addr) in addrs.iter().enumerate() {
        push_sqe(
            &mut ring,
            &build_cmd(dev_fd, URING_FETCH, slot, addr, buf_len, 0),
        );
    }
    ring.submit().context("initial submit")?;

    let mut shutting_down = false;
    let mut replied = Vec::new();
    loop {
        ring.submit().context("submit")?;
        // The module took the replies before the call above returned.
        replied.clear();
        if shutting_down {
            break;
        }
        tokio::select! {
            g = async_efd.readable() => {
                let mut g = g.context("efd readable")?;
                let mut cnt = [0u8; 8];
                // Drain the eventfd counter (level -> edge).
                let _ = unsafe { libc::read(efd_raw, cnt.as_mut_ptr().cast(), 8) };
                g.clear_ready();
            }
            Some((slot, (len, serving))) = compl_rx.recv() => {
                replied.push(serving);
                push_sqe(&mut ring, &build_cmd(dev_fd, URING_COMMIT_AND_FETCH, slot as usize, addrs[slot as usize], buf_len, len));
                while let Ok((slot, (len, serving))) = compl_rx.try_recv() {
                    replied.push(serving);
                    push_sqe(&mut ring, &build_cmd(dev_fd, URING_COMMIT_AND_FETCH, slot as usize, addrs[slot as usize], buf_len, len));
                }
                continue;
            }
        }

        // Drain CQEs (collect first to drop the borrow before pushing SQEs).
        let cqes: Vec<(u64, i32)> = {
            let mut cq = ring.completion();
            cq.sync();
            cq.map(|c| (c.user_data(), c.result())).collect()
        };
        for (ud, res) in cqes {
            let slot = ud as usize;
            if res == -libc::ENODEV {
                log::warn!("ring: channel shutting down");
                shutting_down = true;
                continue;
            }
            if res < 0 {
                log::error!("ring: fetch on slot {slot} failed ({res}); re-arming");
                push_sqe(
                    &mut ring,
                    &build_cmd(dev_fd, URING_FETCH, slot, addrs[slot], buf_len, 0),
                );
                continue;
            }
            let req_len = res as usize;
            let addr = addrs[slot];
            // Route by op (the u32 at offset 40 in swvfs_req) without disturbing
            // the buffer the handler is about to consume.
            let op = unsafe { std::ptr::read_unaligned((addr + 40) as *const u32) };
            if is_read_only(op) {
                let mut sst = st.clone();
                let ctx = compl_tx.clone();
                rt.spawn(async move {
                    let n = unsafe { serve_slot(&mut sst, addr, buf_len, req_len).await };
                    let _ = ctx.send((slot as u32, n));
                });
            } else {
                let _ = mut_tx.send((slot as u32, addr, req_len));
            }
        }
        while let Ok((slot, (len, serving))) = compl_rx.try_recv() {
            replied.push(serving);
            push_sqe(
                &mut ring,
                &build_cmd(
                    dev_fd,
                    URING_COMMIT_AND_FETCH,
                    slot as usize,
                    addrs[slot as usize],
                    buf_len,
                    len,
                ),
            );
        }
    }

    // Shutdown == the channel is gone (process is exiting). Leak the ring and the
    // slot buffers rather than racing in-flight handlers that may still be writing
    // into a slot; the process exit closes the fd (kernel cancels parked cmds) and
    // reclaims the memory.
    std::mem::forget(async_efd);
    std::mem::forget(ring);
    std::mem::forget(bufs);
    Ok(())
}

#[cfg(test)]
mod sched_tests {
    use super::*;

    fn req_for(op: u32, valid: u32, mode: u32) -> SwvfsReq {
        let mut req: SwvfsReq = unsafe { std::mem::zeroed() };
        req.op = op;
        req.valid = valid;
        req.mode = mode;
        req
    }

    #[test]
    fn a_flush_during_a_lookup_is_noticed() {
        let saves = Saves::new();
        saves.note(7);
        let start = saves.now();
        assert!(!saves.since(start, 7), "saved before");
        saves.note(7);
        assert!(saves.since(start, 7));
        assert!(!saves.since(start, 8), "another file");
        saves.note(8);
        assert!(saves.since(start, 7), "a later save of another file");
        assert!(!saves.since(saves.now(), 7), "asked again");
    }

    #[test]
    fn invalid_utf8_names_are_refused_not_rewritten() {
        let bad: &[u8] = b"/d/a\xff.txt";
        let good: &[u8] = b"/d/b.txt";
        let bad_xattr: &[u8] = b"user.\xfe";
        for op in [OP_CREATE, OP_MKDIR, OP_MKNOD, OP_SYMLINK] {
            assert_eq!(
                request_paths(&req_for(op, 0, 0), bad, b""),
                Err(libc::EILSEQ),
                "op {op}"
            );
        }
        for op in [
            OP_LOOKUP, OP_GETATTR, OP_UNLINK, OP_RMDIR, OP_RENAME, OP_LINK,
        ] {
            assert_eq!(
                request_paths(&req_for(op, 0, 0), bad, good),
                Err(libc::ENOENT),
                "op {op}"
            );
        }
        for op in [OP_RENAME, OP_LINK, OP_SYMLINK, OP_SETXATTR] {
            assert_eq!(
                request_paths(&req_for(op, 0, 0), good, bad),
                Err(libc::EILSEQ),
                "op {op}"
            );
        }
        let create = libc::XATTR_CREATE as u32;
        let replace = libc::XATTR_REPLACE as u32;
        assert_eq!(
            request_paths(&req_for(OP_SETXATTR, 0, create), good, bad_xattr),
            Err(libc::EILSEQ)
        );
        for (op, valid, mode) in [
            (OP_GETXATTR, 0, 0),
            (OP_SETXATTR, XATTR_REMOVE, 0),
            (OP_SETXATTR, 0, replace),
        ] {
            assert_eq!(
                request_paths(&req_for(op, valid, mode), good, bad_xattr),
                Err(libc::ENODATA),
                "op {op} valid {valid} mode {mode}"
            );
        }
        assert_eq!(
            request_paths(
                &req_for(OP_RENAME, 0, 0),
                good,
                "/d/\u{e9}t\u{e9}".as_bytes()
            ),
            Ok(("/d/b.txt".to_string(), "/d/\u{e9}t\u{e9}".to_string()))
        );
    }

    /// The error of an unknown commit (`error.context(CommitAmbiguous)`),
    /// wrapped by later contexts on its way up, must poison the path; the chain
    /// check alone never sees a marker attached as a context.
    #[test]
    fn commit_unknown_is_found_under_contexts() {
        use anyhow::Context;
        let fallback: anyhow::Result<()> =
            Err(anyhow::anyhow!("commit outcome lost")).context(sw_client::CommitAmbiguous);
        let sealed = fallback
            .context("upload 38,03e1 to 10.0.2.3:19601")
            .context("seal /d/k")
            .unwrap_err();
        assert!(is_commit_unknown_error(&sealed), "{sealed:#}");

        let source = anyhow::Error::new(sw_client::CommitAmbiguous).context("seal /d/k");
        assert!(is_commit_unknown_error(&source));

        let refused: anyhow::Result<()> =
            Err(anyhow::anyhow!("prepare rejected")).context(sw_client::NotWritten);
        assert!(!is_commit_unknown_error(
            &refused.context("seal").unwrap_err()
        ));
        assert!(!is_commit_unknown_error(&anyhow::anyhow!("HTTP 500")));
    }

    fn p(s: &str) -> Vec<String> {
        vec![s.to_string()]
    }

    #[test]
    fn ancestor_basics() {
        assert!(is_ancestor_or_self("/a", "/a")); // self
        assert!(is_ancestor_or_self("/a", "/a/b"));
        assert!(is_ancestor_or_self("/a/b", "/a/b/c"));
        assert!(!is_ancestor_or_self("/a/b", "/a/c")); // siblings
        assert!(!is_ancestor_or_self("/a/b", "/a/bc")); // component boundary, not a prefix match
        assert!(!is_ancestor_or_self("/a/b", "/a")); // a child is not an ancestor of its parent
        assert!(is_ancestor_or_self("/", "/a")); // root is an ancestor of everything
        assert!(is_ancestor_or_self("/", "/a/b"));
        assert!(!is_ancestor_or_self("/a", "/")); // ...but nothing is an ancestor of root
    }

    #[test]
    fn read_entry_cache_generation_refuses_raced_store() {
        let c = ReadEntryCache::default();
        let (g0, hit) = c.snapshot_for("/f");
        assert!(hit.is_none());
        // An unraced store lands.
        c.store_if(g0, "/f", Entry::default(), 1);
        assert_eq!(c.snapshot_for("/f").1.map(|(_, ts)| ts), Some(1));
        // A remote invalidation between snapshot and store refuses the store:
        // the racer's entry may predate the change the invalidation announced.
        let (g1, _) = c.snapshot_for("/f");
        c.invalidate_all();
        c.store_if(g1, "/f", Entry::default(), 2);
        assert!(c.snapshot_for("/f").1.is_none());
        // A local mutation of ANOTHER path keeps the slot but still refuses a
        // raced store (the racer resolved before that mutation, too).
        let (g2, _) = c.snapshot_for("/f");
        c.store_if(g2, "/f", Entry::default(), 3);
        let (g3, _) = c.snapshot_for("/f");
        c.invalidate_path("/other");
        assert_eq!(c.snapshot_for("/f").1.map(|(_, ts)| ts), Some(3));
        c.store_if(g3, "/f", Entry::default(), 4);
        assert_eq!(c.snapshot_for("/f").1.map(|(_, ts)| ts), Some(3));
        // A mutation of the cached path drops the slot.
        c.invalidate_path("/f");
        assert!(c.snapshot_for("/f").1.is_none());
    }

    #[test]
    fn ino_for_entry_identity() {
        let entry = |is_directory, inode, hard_link_id: &[u8]| Entry {
            is_directory,
            hard_link_id: hard_link_id.to_vec(),
            attributes: Some(FuseAttributes {
                inode,
                ..Default::default()
            }),
            ..Default::default()
        };

        // Directory: the path hash for a kernel module that looks for that.
        assert_eq!(ino_of("/d", &entry(true, 123, &[]), false), ino_for("/d"));
        assert_eq!(ino_of("/d", &entry(true, 123, &[]), true), 123);
        assert_eq!(ino_of("/", &entry(true, 123, &[]), true), proto::ROOT_INO);

        // A hard-linked file with a stored inode keeps it: gaining a hard link
        // must not change identity.
        assert_eq!(ino_for_entry("/d/f", &entry(false, 99, &[])), 99);
        assert_eq!(ino_for_entry("/d/h", &entry(false, 99, &[1, 2, 3])), 99);

        // Without a stored inode the names of a hard-linked file share one.
        let link = entry(false, 0, &[1, 2, 3]);
        assert_eq!(ino_for_entry("/d/h", &link), ino_for_entry("/e/i", &link));
    }

    #[test]
    fn link_id_tells_copies_apart() {
        let entry = |hard_link_id: &[u8]| Entry {
            hard_link_id: hard_link_id.to_vec(),
            ..Default::default()
        };
        assert_eq!(link_id(&entry(&[])), 0);
        assert_ne!(link_id(&entry(&[1, 2, 3])), 0);
        assert_eq!(link_id(&entry(&[1, 2, 3])), link_id(&entry(&[1, 2, 3])));
        assert_ne!(link_id(&entry(&[1, 2, 3])), link_id(&entry(&[1, 2, 4])));
    }

    #[test]
    fn links_know_the_names_of_a_file() {
        let links = Links::default();
        let file = |bucket, ino| FileKey {
            bucket,
            ino,
            copy: 0,
        };
        links.note(file(1, 7), "/d/a", "/d/b");
        links.note(file(1, 7), "/d/b", "/d/c");
        assert_eq!(links.of(file(1, 7)), ["/d/a", "/d/b", "/d/c"]);
        links.renamed("/d", "/e");
        assert_eq!(links.of(file(1, 7)), ["/e/a", "/e/b", "/e/c"]);
        assert!(links.of(file(2, 7)).is_empty(), "a copy in another bucket");
        for ino in 0..Links::FILES as u64 {
            links.note(file(3, ino), "/x", "/y");
        }
        assert!(links.of(file(1, 7)).is_empty(), "the oldest is dropped");
    }

    #[test]
    fn getattr_identity_rejects_type_change() {
        use proto::{GETATTR_DIR, GETATTR_FILE};
        let with_ino = |i| {
            Some(FuseAttributes {
                inode: i,
                ..Default::default()
            })
        };
        let dir = Entry {
            is_directory: true,
            attributes: with_ino(0xdead_beef),
            ..Default::default()
        };
        let gen = u64::from(dir_gen(&dir));

        // A directory handle matches its own generation...
        assert!(getattr_identity_ok("/d", gen, GETATTR_DIR, &dir));
        // ...and rejects a wrong generation.
        assert!(!getattr_identity_ok("/d", gen ^ 1, GETATTR_DIR, &dir));

        // The core P1: a FILE crafted with stored inode == the directory's
        // generation must NOT satisfy the directory handle — the type check
        // rejects it before the (colliding) identity comparison.
        let evil = Entry {
            attributes: with_ino(gen),
            ..Default::default()
        };
        assert_eq!(
            ino_for_entry("/d", &evil),
            gen,
            "precondition: inode collides with the gen"
        );
        assert!(!getattr_identity_ok("/d", gen, GETATTR_DIR, &evil));

        // Symmetric: a directory can't satisfy a file handle whose inode folds
        // to the same value; and a file handle matches its own inode.
        let f = Entry {
            attributes: with_ino(42_000_000_000),
            ..Default::default()
        };
        assert!(getattr_identity_ok("/f", 42_000_000_000, GETATTR_FILE, &f));
        assert!(!getattr_identity_ok("/d", gen, GETATTR_FILE, &dir));

        // Untyped (older kernel, mode 0): falls back to entry-type inference.
        assert!(getattr_identity_ok("/d", gen, 0, &dir));
        assert!(getattr_identity_ok("/f", 42_000_000_000, 0, &f));
        // Only generation 0 disables the directory check.
        assert!(getattr_identity_ok("/d", 0, GETATTR_DIR, &dir));

        // Generation 1 is a REAL generation (a dir whose stored inode folds to
        // 1, e.g. a client-pinned inode of 1), not the "unstamped" sentinel — a
        // recreated directory must NOT be waved through by the `<= 1` reserved
        // range that applies to file inodes.
        let gen1 = Entry {
            is_directory: true,
            attributes: with_ino(1),
            ..Default::default()
        };
        assert_eq!(
            dir_gen(&gen1),
            1,
            "precondition: inode 1 folds to generation 1"
        );
        assert!(getattr_identity_ok("/d", 1, GETATTR_DIR, &gen1)); // same dir, matches
        let recreated = Entry {
            is_directory: true,
            attributes: with_ino(2),
            ..Default::default()
        };
        assert_ne!(dir_gen(&recreated), 1);
        assert!(!getattr_identity_ok("/d", 1, GETATTR_DIR, &recreated)); // recreated, rejected
    }

    #[test]
    fn readdir_sentinel_isolated() {
        let rd = touched_paths(OP_READDIR, 0, "/x", "");
        assert!(!paths_conflict(&rd, &p("/x"))); // readdir does not order against a path
        assert!(!paths_conflict(&rd, &p("/"))); // ...not even root
        assert!(paths_conflict(&rd, &rd)); // but two readdirs serialize
    }

    #[test]
    fn touched_for_rename_is_both_paths() {
        let t = touched_paths(OP_RENAME, 0, "/a", "/b");
        assert_eq!(t[..2], ["/a".to_string(), "/b".to_string()]);
        assert!(paths_conflict(&t, &p("/a/x"))); // an op under the source serializes
        assert!(paths_conflict(&t, &p("/b/y"))); // ...and under the destination
        assert!(!paths_conflict(&t, &p("/c"))); // unrelated subtree runs concurrently
    }

    #[test]
    fn names_of_one_inode_serialize() {
        let a = touched_paths(OP_SETATTR, 12, "/a", "");
        assert!(paths_conflict(&a, &touched_paths(OP_FLUSH, 12, "/b", "")));
        assert!(!paths_conflict(&a, &touched_paths(OP_FLUSH, 1, "/b", "")));
        assert!(!paths_conflict(&a, &touched_paths(OP_FLUSH, 0, "/b", "")));
        assert!(!paths_conflict(&a, &touched_paths(OP_WRITE, 123, "/b", "")));
    }

    #[test]
    fn flush_without_inode_waits_for_other_names() {
        let entry = Entry::default();
        let bufs = Mutex::new(BTreeMap::new());
        let mut s = MutationScheduler::new(MUTATION_CONCURRENCY);
        s.submit(touched_paths(OP_WRITE, 12, "/b", ""), "write b");
        s.submit(touched_paths(OP_FLUSH, 0, "/b", ""), "flush b");
        s.submit(touched_paths(OP_FLUSH, 0, "/c", ""), "flush c");
        s.find_inodes(&bufs);
        let r = s.drain_runnable();
        let names = |r: &[(u64, &'static str)]| r.iter().map(|(_, v)| *v).collect::<Vec<_>>();
        assert_eq!(names(&r), vec!["write b", "flush c"]);

        // The write has made the buffer that tells the inode.
        let mut buf = WriteBuf::from_entry(&entry, 1 << 20);
        buf.names.insert("/b".to_string());
        bufs.lock()
            .unwrap()
            .insert(FileKey::new("/buckets", "/b", 12), buf);
        s.complete(r[0].0);
        s.find_inodes(&bufs);
        let flush = s.drain_runnable();
        assert_eq!(names(&flush), vec!["flush b"]);
        s.submit(touched_paths(OP_SETATTR, 12, "/a", ""), "truncate a");
        s.submit(touched_paths(OP_SETATTR, 13, "/d", ""), "truncate d");
        s.find_inodes(&bufs);
        assert_eq!(names(&s.drain_runnable()), vec!["truncate d"]);
        s.complete(flush[0].0);
        assert_eq!(names(&s.drain_runnable()), vec!["truncate a"]);
    }

    #[test]
    fn a_copied_bucket_has_its_own_files() {
        let key = |path, ino| FileKey::new("/buckets", path, ino);
        assert_eq!(key("/buckets/a/x", 12), key("/buckets/a/d/y", 12));
        assert_ne!(key("/buckets/a/x", 12), key("/buckets/b/x", 12));
        assert_ne!(key("/buckets/a/x", 12), key("/x", 12));
        assert_ne!(key("/buckets/a/x", 12), key("/buckets/a/x", 13));
    }

    #[test]
    fn siblings_run_concurrently() {
        let mut s = MutationScheduler::new(MUTATION_CONCURRENCY);
        s.submit(p("/d/a"), "a");
        s.submit(p("/d/b"), "b");
        assert_eq!(s.drain_runnable().len(), 2); // same dir, different files: parallel
    }

    #[test]
    fn parent_before_child() {
        let mut s = MutationScheduler::new(MUTATION_CONCURRENCY);
        s.submit(p("/d"), "mkdir");
        s.submit(p("/d/f"), "create");
        let r = s.drain_runnable();
        assert_eq!(r.iter().map(|(_, v)| *v).collect::<Vec<_>>(), vec!["mkdir"]);
        let mkdir_id = r[0].0;
        assert!(s.drain_runnable().is_empty()); // child blocked until parent completes
        s.complete(mkdir_id);
        assert_eq!(
            s.drain_runnable()
                .iter()
                .map(|(_, v)| *v)
                .collect::<Vec<_>>(),
            vec!["create"]
        );
    }

    #[test]
    fn same_path_serializes_in_order() {
        let mut s = MutationScheduler::new(MUTATION_CONCURRENCY);
        s.submit(p("/f"), 1);
        s.submit(p("/f"), 2);
        let r = s.drain_runnable();
        assert_eq!(r.iter().map(|(_, v)| *v).collect::<Vec<_>>(), vec![1]);
        let id = r[0].0;
        s.complete(id);
        assert_eq!(
            s.drain_runnable()
                .iter()
                .map(|(_, v)| *v)
                .collect::<Vec<_>>(),
            vec![2]
        );
    }

    #[test]
    fn independent_op_passes_a_blocked_one() {
        let mut s = MutationScheduler::new(MUTATION_CONCURRENCY);
        s.submit(p("/f"), "f1");
        s.submit(p("/f"), "f2"); // blocked behind f1 (same path)
        s.submit(p("/g"), "g"); // independent: must be allowed to overtake f2
        let mut started: Vec<&str> = s.drain_runnable().into_iter().map(|(_, v)| v).collect();
        started.sort_unstable();
        assert_eq!(started, vec!["f1", "g"]);
    }

    #[test]
    fn cap_limits_concurrency() {
        let mut s = MutationScheduler::new(2);
        s.submit(p("/a"), 1);
        s.submit(p("/b"), 2);
        s.submit(p("/c"), 3);
        let r = s.drain_runnable();
        assert_eq!(r.len(), 2); // capped at 2 in-flight
        let id = r[0].0;
        s.complete(id);
        assert_eq!(s.drain_runnable().len(), 1); // freeing a slot releases the third
    }

    #[test]
    fn idle_tracks_queue_and_inflight() {
        let mut s = MutationScheduler::new(MUTATION_CONCURRENCY);
        assert!(s.is_idle());
        s.submit(p("/a"), 1);
        assert!(!s.is_idle()); // queued
        let r = s.drain_runnable();
        assert_eq!(r.len(), 1);
        assert!(!s.is_idle()); // in flight
        s.complete(r[0].0);
        assert!(s.is_idle()); // fully drained
    }

    #[test]
    fn drain_terminates_through_blocked_items() {
        // A blocked op keeps the scheduler non-idle until its blocker completes,
        // then becomes runnable — the property the shutdown drain relies on to run
        // every queued mutation (e.g. a FLUSH behind a WRITE) before exiting.
        let mut s = MutationScheduler::new(MUTATION_CONCURRENCY);
        s.submit(p("/f"), 1);
        s.submit(p("/f"), 2); // blocked behind #1
        let first = s.drain_runnable();
        assert_eq!(first.len(), 1);
        assert!(!s.is_idle()); // #2 still waiting
        s.complete(first[0].0);
        let second = s.drain_runnable();
        assert_eq!(second.len(), 1); // now released
        s.complete(second[0].0);
        assert!(s.is_idle());
    }

    #[test]
    fn rekey_moves_the_entry_and_its_descendants_only() {
        assert_eq!(rekey_renamed("/a/b", "/c/d", "/a/b"), Some("/c/d".into()));
        assert_eq!(
            rekey_renamed("/a/b", "/c/d", "/a/b/x/y"),
            Some("/c/d/x/y".into())
        );
        // A sibling sharing the name as a string prefix stays put.
        assert_eq!(rekey_renamed("/a/b", "/c/d", "/a/bc"), None);
        assert_eq!(rekey_renamed("/a/b", "/c/d", "/other"), None);
    }
}

#[cfg(test)]
#[path = "../../sw-client/tests/fake_filer/mod.rs"]
mod fake_filer;

#[cfg(test)]
mod setattr_tests {
    use super::fake_filer::{append, chunks, file, FakeFiler};
    use super::*;

    fn state(client: FilerClient) -> State {
        let transport = Arc::new(sw_client::HttpTransport::new());
        State {
            indexer: index::Indexer::spawn(&tokio::runtime::Handle::current(), client.clone()),
            client,
            volumes: VolumeReader::with_transport_capped(transport.clone(), 0),
            writer: Writer::with_transport(transport),
            bufs: Default::default(),
            names_change: Default::default(),
            saves: Arc::new(Saves::new()),
            links: Arc::default(),
            chunk_size: 1024,
            collection: String::new(),
            replication: String::new(),
            dir_buckets: String::new(),
            readdir_cache: Default::default(),
            read_entry: Default::default(),
            fatal_writes: Default::default(),
            dlm: false,
            sid: 1,
            signature: 1,
            locks: Default::default(),
            seal_notify: Default::default(),
            serving: Default::default(),
            save_count: Default::default(),
            copies_told: Default::default(),
            outdated: tokio::sync::mpsc::unbounded_channel().0,
        }
    }

    /// The write buffer of inode `ino`, written through `name`.
    fn open(st: &State, name: &str, ino: u64, entry: &Entry) -> FileKey {
        let mut buf = WriteBuf::from_entry(entry, st.chunk_size);
        buf.names.insert(name.to_string());
        let file = st.key(name, ino);
        st.bufs.lock().unwrap().insert(file, buf);
        file
    }

    /// Inode 9 with the chunk `1,a` and a hard link id.
    fn linked(name: &str, id: &str) -> Entry {
        let mut entry = file(name, 9, &["1,a"]);
        entry.hard_link_id = id.into();
        entry
    }

    /// A request for inode 9.
    async fn ask(st: &mut State, op: u32, path: &str, data: &[u8]) -> SwvfsReply {
        let mut req: SwvfsReq = unsafe { std::mem::zeroed() };
        (req.op, req.expected_ino, req.mode) = (op, 9, proto::GETATTR_FILE);
        dispatch(st, &req, path, "", data).await.0
    }

    async fn truncate(st: &mut State, path: &str, size: u64) -> SwvfsReply {
        let mut req: SwvfsReq = unsafe { std::mem::zeroed() };
        (req.op, req.expected_ino) = (OP_SETATTR, 9);
        (req.valid, req.size) = (SET_SIZE, size);
        dispatch(st, &req, path, "", &[]).await.0
    }

    /// The state with 5 bytes written through `/a`, a hard link of any other name.
    async fn written_to_a() -> (FakeFiler, State) {
        let (filer, client) = FakeFiler::serve(linked("f", "id"), |_| ()).await;
        let mut st = state(client);
        assert_eq!(ask(&mut st, OP_WRITE, "/a", b"AAAAA").await.error, 0);
        (filer, st)
    }

    /// The names known to be of the file of each write buffer.
    fn names(st: &State) -> Vec<Vec<String>> {
        let bufs = st.bufs.lock().unwrap();
        bufs.values()
            .map(|b| b.names.difference(&b.replaced).cloned().collect())
            .collect()
    }

    /// SETATTR of `/f`, inode 9 with the chunk `1,a`, to which another client
    /// does `interfere` between the lookup and the update.
    async fn setattr(
        valid: u32,
        set: impl FnOnce(&mut SwvfsReq),
        mut interfere: impl FnMut(&mut Entry) + Send + 'static,
    ) -> (SwvfsReply, Entry) {
        let mut raced = false;
        let (filer, client) = FakeFiler::serve(file("f", 9, &["1,a"]), move |stored| {
            if !std::mem::replace(&mut raced, true) {
                interfere(stored.as_mut().unwrap());
            }
        })
        .await;
        let mut req: SwvfsReq = unsafe { std::mem::zeroed() };
        req.valid = valid;
        set(&mut req);
        let (reply, _) = handle_setattr(&mut state(client), &req, "/f").await;
        (reply, filer.entry().unwrap())
    }

    #[tokio::test]
    async fn attributes_keep_what_another_client_wrote_meanwhile() {
        for (valid, mode, uid, gid) in [
            (SET_MODE, 0o600, 0, 0),
            (SET_UID, 0o644, 5, 0),
            (SET_GID, 0o644, 0, 6),
        ] {
            let set = |req: &mut SwvfsReq| (req.mode, req.uid, req.gid) = (0o600, 5, 6);
            let (reply, stored) = setattr(valid, set, |e| append(e, "2,b")).await;
            assert_eq!(reply.error, 0);
            assert_eq!(reply.attr.size, 20);
            assert_eq!(chunks(&stored), [("1,a", 10), ("2,b", 10)]);
            let a = stored.attributes.unwrap();
            assert_eq!((a.file_mode, a.uid, a.gid), (mode, uid, gid));
        }
    }

    /// The next flush of the file must not store times whose change failed.
    #[tokio::test]
    async fn the_buffer_takes_new_times_only_once_they_are_stored() {
        for (contended, error, mtime) in [(false, 0, Some((7, 0))), (true, -libc::EAGAIN, None)] {
            let entry = file("f", 9, &["1,a"]);
            let (_filer, client) = FakeFiler::serve(entry.clone(), move |stored| {
                if contended {
                    append(stored.as_mut().unwrap(), "2,b");
                }
            })
            .await;
            let mut st = state(client);
            let file = open(&st, "/f", 9, &entry);
            let mut req: SwvfsReq = unsafe { std::mem::zeroed() };
            (req.valid, req.mtime_sec) = (SET_MTIME, 7);
            let (reply, _) = handle_setattr(&mut st, &req, "/f").await;
            assert_eq!(reply.error, error);
            assert_eq!(st.bufs.lock().unwrap()[&file].mtime, mtime);
        }
    }

    /// As if the write came first: what it wrote before the new end stays, what
    /// it wrote after goes, and chunks it replaced do not come back.
    #[tokio::test]
    async fn a_truncate_cuts_what_another_client_wrote_meanwhile() {
        let (reply, stored) = setattr(SET_SIZE, |r| r.size = 15, |e| append(e, "2,b")).await;
        assert_eq!((reply.error, reply.attr.size), (0, 15));
        assert_eq!(chunks(&stored), [("1,a", 10), ("2,b", 5)]);
        assert_eq!(stored.attributes.unwrap().file_size, 15);

        let rewrite = |e: &mut Entry| *e = file("f", 9, &["3,c"]);
        let (reply, stored) = setattr(SET_SIZE, |r| r.size = 4, rewrite).await;
        assert_eq!((reply.error, reply.attr.size), (0, 4));
        assert_eq!(chunks(&stored), [("3,c", 4)]);
    }

    #[tokio::test]
    async fn a_truncate_cuts_what_was_written_through_another_name() {
        let entry = linked("f", "id");
        let (_filer, client) = FakeFiler::serve(entry.clone(), |_| ()).await;
        let mut st = state(client);
        let (link, other) = (
            open(&st, "/link", 9, &entry),
            open(&st, "/other", 8, &entry),
        );
        let mut req: SwvfsReq = unsafe { std::mem::zeroed() };
        (req.valid, req.size, req.expected_ino) = (SET_SIZE, 4, 9);
        let (reply, _) = handle_setattr(&mut st, &req, "/f").await;
        assert_eq!((reply.error, reply.attr.size), (0, 4));
        let bufs = st.bufs.lock().unwrap();
        let cut = &bufs[&link];
        assert_eq!((cut.stager.size(), cut.dirty), (4, true));
        assert_eq!(cut.cuts.as_ref().unwrap().get("1,a"), Some(&4));
        assert!(cut.names.contains("/f"), "to save it if /link is gone");
        assert_eq!(bufs[&other].stager.size(), 10);
    }

    /// An old module sends no inode.
    #[tokio::test]
    async fn a_truncate_without_an_inode_finds_the_file_of_the_entry() {
        let (filer, mut st) = written_to_a().await;
        let mut req: SwvfsReq = unsafe { std::mem::zeroed() };
        (req.op, req.valid, req.size) = (OP_SETATTR, SET_SIZE, 2);
        let reply = dispatch(&mut st, &req, "/b", "", &[]).await.0;
        assert_eq!((reply.error, reply.attr.size), (0, 2));
        assert_eq!(names(&st), [["/a", "/b"]]);

        // Another client puts a new file there: the unsaved one is not touched.
        filer.put("/a", Some(file("a", 10, &["3,c"])));
        (req.valid, req.mtime_sec) = (SET_MTIME, 7);
        let reply = dispatch(&mut st, &req, "/a", "", &[]).await.0;
        assert_eq!((reply.error, reply.attr.size), (0, 10));
        let bufs = st.bufs.lock().unwrap();
        assert!(bufs.values().all(|b| b.mtime.is_none()));
    }

    #[tokio::test]
    async fn a_first_write_waits_for_a_truncate_without_an_inode() {
        let (filer, client) = FakeFiler::serve(linked("f", "id"), |_| ()).await;
        let mut st = state(client);
        let mut req: SwvfsReq = unsafe { std::mem::zeroed() };
        (req.op, req.valid, req.size) = (OP_SETATTR, SET_SIZE, 2);
        let (has_read, answer) = filer.hold_next_lookup();
        let mut other = st.clone();
        let truncated =
            tokio::spawn(async move { dispatch(&mut other, &req, "/b", "", &[]).await.0 });
        // The truncate has looked for a buffer when it reads the entry again.
        has_read.await.unwrap();
        let (has_read, answer_again) = filer.hold_next_lookup();
        answer.send(()).unwrap();
        has_read.await.unwrap();
        req.op = OP_WRITE;
        let mut other = st.clone();
        let written =
            tokio::spawn(async move { dispatch(&mut other, &req, "/a", "", b"x").await.0 });
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        answer_again.send(()).unwrap();
        assert_eq!(truncated.await.unwrap().error, 0);
        assert_eq!(written.await.unwrap().error, 0);
        assert_eq!(ask(&mut st, OP_GETATTR, "/a", &[]).await.attr.size, 2);
    }

    #[tokio::test]
    async fn writes_without_an_inode_share_the_buffer_of_the_file() {
        let (_filer, client) = FakeFiler::serve(linked("f", "id"), |_| ()).await;
        let st = state(client);
        let mut req: SwvfsReq = unsafe { std::mem::zeroed() };
        req.op = OP_WRITE;
        let write = |path: &'static str| {
            let mut st = st.clone();
            async move { dispatch(&mut st, &req, path, "", b"x").await.0.error }
        };
        assert_eq!(tokio::join!(write("/a"), write("/b")), (0, 0));
        assert_eq!(write("/c").await, 0);
        assert_eq!(names(&st), [["/a", "/b", "/c"]]);
    }

    #[tokio::test]
    async fn a_file_and_its_copy_do_not_share_writes() {
        let entry = file("f", 9, &["1,a"]);
        let (filer, client) = FakeFiler::serve(entry.clone(), |_| ()).await;
        let mut st = state(client);
        for path in ["/orig/f", "/copy/f"] {
            filer.put(path, Some(entry.clone()));
        }
        assert_eq!(ask(&mut st, OP_WRITE, "/orig/f", b"AAAAA").await.error, 0);
        // Nothing of the copy is unsaved yet.
        for op in [OP_FLUSH, OP_RELEASE] {
            assert_eq!(ask(&mut st, op, "/copy/f", &[]).await.error, 0);
            assert_eq!(names(&st), [["/orig/f"]]);
        }
        assert_eq!(filer.updates(), 0);
        assert_eq!(truncate(&mut st, "/copy/f", 7).await.error, 0);
        assert_eq!(names(&st), [["/orig/f"]]);
        assert_eq!(
            filer.get("/copy/f").unwrap().attributes.unwrap().file_size,
            7
        );

        assert_eq!(ask(&mut st, OP_WRITE, "/copy/f", b"CC").await.error, 0);
        assert_eq!(names(&st), [["/orig/f"], ["/copy/f"]]);
        assert_eq!(truncate(&mut st, "/copy/f", 3).await.error, 0);
        for (path, start, size) in [("/orig/f", b"AAAAA", 10), ("/copy/f", b"CC\0\0\0", 3)] {
            let file = st.buffered(path, 9).await.unwrap()[0];
            let mut data = vec![0; 5];
            st.bufs.lock().unwrap()[&file]
                .stager
                .overlay_read(0, &mut data);
            assert_eq!(data, start, "{path}");
            for op in [OP_LOOKUP, OP_GETATTR] {
                assert_eq!(ask(&mut st, op, path, &[]).await.attr.size, size, "{path}");
            }
        }
    }

    #[tokio::test]
    async fn a_hard_link_shares_writes_also_if_the_name_used_is_gone() {
        let (filer, client) = FakeFiler::serve(linked("f", "id"), |_| ()).await;
        let mut st = state(client);
        assert_eq!(ask(&mut st, OP_WRITE, "/a", b"A").await.error, 0);
        assert_eq!(ask(&mut st, OP_WRITE, "/b", b"B").await.error, 0);
        filer.put("/gone", None);
        assert_eq!(ask(&mut st, OP_WRITE, "/gone", b"G").await.error, 0);
        assert_eq!(names(&st), [["/a", "/b", "/gone"]]);
        filer.put("/copy", Some(linked("copy", "other id")));
        assert_eq!(ask(&mut st, OP_WRITE, "/copy", b"C").await.error, 0);
        assert_eq!(names(&st).len(), 2);
    }

    #[tokio::test]
    async fn a_hard_link_shares_writes_also_if_a_copy_took_another_name() {
        let (filer, mut st) = written_to_a().await;
        assert_eq!(ask(&mut st, OP_WRITE, "/b", b"B").await.error, 0);
        filer.put("/a", Some(linked("a", "other id")));
        assert_eq!(ask(&mut st, OP_WRITE, "/c", b"C").await.error, 0);
        assert_eq!(names(&st), [["/a", "/b", "/c"]]);
    }

    /// Another client renames a copy over `/a`, which was written through here.
    fn copy_takes_a(filer: &FakeFiler, st: &State) {
        filer.put("/a", Some(linked("a", "other id")));
        tell_replaced(st, linked("a", "other id"));
    }

    /// The event of a copy renamed to a name in the root directory.
    fn tell_replaced(st: &State, copy: Entry) {
        let renamed = sw_client::filer_pb::EventNotification {
            old_entry: Some(linked("copy", "other id")),
            new_entry: Some(copy),
            new_parent_path: "/".to_string(),
            ..Default::default()
        };
        invalidate::mark_replaced_name(&st.bufs, &st.copies_told, "/", &renamed, st.signature);
    }

    #[tokio::test]
    async fn a_copy_that_took_a_written_name_does_not_share_writes() {
        let (filer, mut st) = written_to_a().await;
        assert_eq!(ask(&mut st, OP_WRITE, "/b", b"B").await.error, 0);
        // Through another hard link of the copy, before the event comes.
        for name in ["/a", "/copy2"] {
            filer.put(name, Some(linked("copy", "other id")));
        }
        assert_eq!(ask(&mut st, OP_WRITE, "/copy2", b"C").await.error, 0);
        assert_eq!(names(&st), [vec!["/a", "/b"], vec!["/copy2"]]);
        copy_takes_a(&filer, &st);
        assert_eq!(names(&st), [["/b"], ["/copy2"]]);
        assert_eq!(ask(&mut st, OP_WRITE, "/a", b"C").await.error, 0);
        assert_eq!(names(&st), [vec!["/b"], vec!["/a", "/copy2"]]);
        assert_eq!(ask(&mut st, OP_WRITE, "/c", b"B").await.error, 0);
        assert_eq!(names(&st), [["/b", "/c"], ["/a", "/copy2"]]);
    }

    #[tokio::test]
    async fn a_copy_whose_name_is_gone_does_not_share_writes() {
        for (id, told) in [
            ("other id", false),
            ("other id", true),
            ("", false),
            ("", true),
        ] {
            let (filer, mut st) = written_to_a().await;
            let copy = linked("a", id);
            filer.put("/copy", None);
            filer.put("/a", Some(copy.clone()));
            if told {
                tell_replaced(&st, copy);
            }
            let written = ask(&mut st, OP_WRITE, "/copy", b"C").await;
            assert_eq!(written.error, -libc::ENOENT, "{id:?} {told}");
            let bufs = st.bufs.lock().unwrap();
            let original: Vec<_> = bufs.values().map(|b| b.names.clone()).collect();
            assert_eq!(original, [BTreeSet::from(["/a".to_string()])]);
        }
    }

    #[tokio::test]
    async fn a_copy_renamed_here_does_not_share_writes_through_its_old_name() {
        for told in [false, true] {
            let (filer, mut st) = written_to_a().await;
            let original = st.buffered("/a", 9).await.unwrap()[0];
            if told {
                tell_replaced(&st, linked("a", "other id"));
            }
            st.bufs
                .lock()
                .unwrap()
                .get_mut(&original)
                .unwrap()
                .renamed("/a", "/c", Some(0));
            filer.put("/a", None);

            // The original is still found by the name it had.
            filer.put("/c", Some(linked("c", "id")));
            assert_eq!(st.buffered("/a", 9).await.unwrap(), [original], "{told}");

            filer.put("/c", Some(linked("c", "other id")));
            let written = ask(&mut st, OP_WRITE, "/a", b"C").await;
            assert_eq!(written.error, -libc::ENOENT, "{told}");
            let bufs = st.bufs.lock().unwrap();
            let names: Vec<_> = bufs.values().map(|b| b.names.clone()).collect();
            assert_eq!(names, [BTreeSet::from(["/c".to_string()])]);
        }
    }

    #[tokio::test]
    async fn a_copy_renamed_here_before_its_event_does_not_share_writes() {
        for (old, new, from, to) in [("/a", "/c", "/a", "/c"), ("/d", "/e", "/d/a", "/e/a")] {
            // Which events come before the rename is answered: of the copy, of the rename.
            for during in [[false, false], [true, true], [false, true]] {
                let (filer, client) = FakeFiler::serve(linked("f", "id"), |_| ()).await;
                let mut st = state(client);
                for name in [from, "/b"] {
                    assert_eq!(ask(&mut st, OP_WRITE, name, b"B").await.error, 0);
                }
                let (from_dir, name) = split_path(from);
                let (to_dir, new_name) = split_path(to);
                filer.put(from, Some(linked(name, "other id")));
                let signature = st.signature;
                let (bufs, told) = (st.bufs.clone(), st.copies_told.clone());
                let tell = move |directory: &str, old: &str, new_dir: &str, new: &str, by| {
                    let ev = sw_client::filer_pb::EventNotification {
                        old_entry: Some(linked(old, "other id")),
                        new_entry: Some(linked(new, "other id")),
                        new_parent_path: new_dir.to_string(),
                        signatures: vec![by],
                        ..Default::default()
                    };
                    invalidate::mark_replaced_name(&bufs, &told, directory, &ev, signature);
                };

                let (is_renamed, answer) = filer.hold_next_rename();
                let mut other = st.clone();
                let renamed = tokio::spawn(async move {
                    let req: SwvfsReq = unsafe { std::mem::zeroed() };
                    handle_rename(&mut other, &req, old, new).await.0.error
                });
                is_renamed.await.unwrap();
                filer.put(from, None);
                filer.put(to, Some(linked(new_name, "other id")));
                let tell_if = |now: [bool; 2]| {
                    if now[0] {
                        tell("/", "copy", from_dir, name, signature + 1);
                    }
                    if now[1] {
                        tell(from_dir, name, to_dir, new_name, signature);
                    }
                };
                tell_if(during);
                answer.send(()).unwrap();
                assert_eq!(renamed.await.unwrap(), 0);
                tell_if(during.map(|told| !told));
                assert_eq!(ask(&mut st, OP_WRITE, to, b"C").await.error, 0);
                assert_eq!(names(&st), [["/b"], [to]], "{during:?}");
            }
        }
    }

    #[tokio::test]
    async fn an_event_during_the_lookup_of_a_name_counts() {
        for written_before in [false, true] {
            let (filer, mut st) = written_to_a().await;
            if written_before {
                assert_eq!(ask(&mut st, OP_WRITE, "/b", b"B").await.error, 0);
                tell_replaced(&st, linked("b", "other id"));
            }
            let (has_read, answer) = filer.hold_next_lookup();
            let mut other = st.clone();
            let written =
                tokio::spawn(async move { ask(&mut other, OP_WRITE, "/b", b"C").await.error });
            has_read.await.unwrap();
            let copy = linked("b", "other id");
            filer.put("/b", Some(copy.clone()));
            tell_replaced(&st, copy);
            answer.send(()).unwrap();
            assert_eq!(written.await.unwrap(), 0);
            assert_eq!(ask(&mut st, OP_WRITE, "/b", b"C").await.error, 0);
            assert_eq!(names(&st), [["/a"], ["/b"]], "{written_before}");
        }
    }

    #[tokio::test]
    async fn an_event_during_the_first_write_counts() {
        let write_while = |entry: Entry, copy: Option<Entry>, ino: u64| async move {
            let (filer, client) = FakeFiler::serve(entry.clone(), |_| ()).await;
            let mut st = state(client);
            let (has_read, answer) = filer.hold_next_lookup();
            let mut other = st.clone();
            let written =
                tokio::spawn(async move { ask(&mut other, OP_WRITE, "/a", b"A").await.error });
            has_read.await.unwrap();
            if let Some(copy) = copy {
                filer.put("/a", Some(copy));
            }
            tell_replaced(&st, linked("a", "other id"));
            answer.send(()).unwrap();
            assert_eq!(written.await.unwrap(), 0);
            let found = st.buffered("/a", ino).await.unwrap().len();
            assert_eq!(ask(&mut st, OP_WRITE, "/a", b"C").await.error, 0);
            (found, names(&st))
        };
        let (original, plain) = (linked("a", "id"), file("a", 9, &["1,a"]));
        let copy = linked("a", "other id");
        for ino in [0, 9] {
            let (found, files) = write_while(original.clone(), Some(copy.clone()), ino).await;
            assert_eq!(found, 0, "{ino}");
            assert_eq!(files, [vec![], vec!["/a"]], "{ino}");
            for entry in [&original, &plain] {
                // The file is still there.
                let (found, files) = write_while(entry.clone(), None, ino).await;
                assert_eq!(found, 1, "{ino}");
                assert_eq!(files, [["/a"]], "{ino}");
            }
        }
    }

    #[tokio::test]
    async fn a_save_does_not_go_into_a_copy_that_took_the_name() {
        for told in [false, true] {
            // Another name was written through as well: the save goes there.
            let (filer, mut st) = written_to_a().await;
            let file = st.buffered("/a", 9).await.unwrap()[0];
            assert_eq!(truncate(&mut st, "/b", 5).await.error, 0);
            unstage(&st, file);
            let copy = Some(linked("a", "other id"));
            filer.put("/a", copy.clone());
            if told {
                copy_takes_a(&filer, &st);
            }
            assert_eq!(ask(&mut st, OP_FLUSH, "/a", &[]).await.error, 0);
            assert_eq!(filer.get("/a"), copy);
            assert_eq!(filer.updates(), 1);

            // No other name is known: the writer is told.
            let (filer, mut st) = written_to_a().await;
            let file = st.buffered("/a", 9).await.unwrap()[0];
            unstage(&st, file);
            filer.put("/a", copy.clone());
            if told {
                copy_takes_a(&filer, &st);
            }
            let flushed = ask(&mut st, OP_FLUSH, "/a", &[]).await;
            assert_eq!(flushed.error, -libc::ESTALE);
            assert_eq!(filer.get("/a"), copy);
            assert!(st.bufs.lock().unwrap().is_empty());
        }
    }

    /// Leave nothing to upload, as there is no volume server.
    fn unstage(st: &State, file: FileKey) {
        let mut bufs = st.bufs.lock().unwrap();
        bufs.get_mut(&file).unwrap().stager.truncate(0);
    }

    /// Inode 9 written through `/a`, with an event that a copy took the name.
    async fn told_late() -> (FakeFiler, State, FileKey) {
        let mut entry = linked("a", "id");
        entry.hard_link_counter = 2;
        let (filer, client) = FakeFiler::serve(entry, |_| ()).await;
        let mut st = state(client);
        assert_eq!(ask(&mut st, OP_WRITE, "/a", b"A").await.error, 0);
        let file = st.buffered("/a", 9).await.unwrap()[0];
        unstage(&st, file);
        tell_replaced(&st, linked("a", "other id"));
        assert_eq!(names(&st), [[""; 0]]);
        (filer, st, file)
    }

    #[tokio::test]
    async fn a_save_tries_a_name_that_a_copy_had_for_a_while() {
        let (filer, mut st, file) = told_late().await;
        filer.put("/b", Some(linked("b", "id")));
        assert_eq!(ask(&mut st, OP_WRITE, "/b", b"B").await.error, 0);
        unstage(&st, file);
        tell_replaced(&st, linked("b", "other id"));
        copy_takes_a(&filer, &st);
        assert_eq!(ask(&mut st, OP_FLUSH, "/a", &[]).await.error, 0);
        assert_eq!(filer.updates(), 1);
        assert_eq!(filer.get("/a"), Some(linked("a", "other id")));
    }

    #[tokio::test]
    async fn an_unlink_saves_a_file_whose_name_a_copy_had_for_a_while() {
        let (filer, mut st, file) = told_late().await;
        assert!(matches!(save_replaced(&mut st, 0, "/a").await, Ok(None)));
        assert_eq!(filer.updates(), 1);
        assert!(!st.bufs.lock().unwrap()[&file].dirty);
    }

    #[tokio::test]
    async fn an_unlink_of_a_copy_keeps_the_writes_of_the_original() {
        for told in [false, true] {
            let (filer, mut st) = written_to_a().await;
            filer.put("/a", Some(linked("a", "other id")));
            if told {
                copy_takes_a(&filer, &st);
            }
            let gone = save_replaced(&mut st, 0, "/a").await;
            assert!(matches!(gone, Ok(None)));
            drop_replaced(&st, "/a", None);
            assert_eq!(st.bufs.lock().unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn the_shutdown_saves_a_file_whose_name_a_copy_had_for_a_while() {
        let (filer, st, _) = told_late().await;
        let mut dev = std::fs::File::options()
            .write(true)
            .open("/dev/null")
            .unwrap();
        assert!(shutdown::save_all(&st, &mut dev).await);
        assert_eq!(filer.updates(), 1);
    }

    #[tokio::test]
    async fn the_shutdown_tells_that_an_inode_is_saved_if_nothing_is_lost() {
        for lost in [false, true] {
            let (filer, mut st) = written_to_a().await;
            filer.put("/copy", Some(linked("copy", "other id")));
            assert_eq!(ask(&mut st, OP_WRITE, "/copy", b"C").await.error, 0);
            for path in ["/a", "/copy"] {
                let file = st.buffered(path, 9).await.unwrap()[0];
                unstage(&st, file);
            }
            if lost {
                filer.put("/a", Some(linked("a", "other id")));
            }
            let (mut told, dev) = std::io::pipe().unwrap();
            let mut dev = std::fs::File::from(std::os::fd::OwnedFd::from(dev));
            assert_eq!(shutdown::save_all(&st, &mut dev).await, !lost);
            drop(dev);
            let mut pushes = Vec::new();
            std::io::Read::read_to_end(&mut told, &mut pushes).unwrap();
            let pushes = pushes.len() / std::mem::size_of::<SwvfsReply>();
            assert_eq!(pushes, usize::from(!lost));
        }
    }

    /// As from an older kernel module.
    #[tokio::test]
    async fn requests_without_the_inode_tell_a_copy_apart() {
        let (filer, mut st, file) = told_late().await;
        filer.put("/b", Some(linked("b", "id")));
        assert_eq!(ask(&mut st, OP_WRITE, "/b", b"B").await.error, 0);
        unstage(&st, file);
        copy_takes_a(&filer, &st);
        let mut req: SwvfsReq = unsafe { std::mem::zeroed() };
        req.op = OP_WRITE;
        let written = dispatch(&mut st, &req, "/a", "", b"C").await.0;
        assert_eq!(written.error, 0);
        assert_eq!(names(&st), [["/b"], ["/a"]]);
        let copy = st.buffered("/a", 9).await.unwrap()[0];
        unstage(&st, copy);
        req.op = OP_FLUSH;
        assert_eq!(dispatch(&mut st, &req, "/a", "", &[]).await.0.error, 0);
        assert_eq!(filer.updates(), 2);
        assert!(!st.bufs.lock().unwrap()[&file].dirty);
    }

    #[tokio::test]
    async fn a_flush_tells_that_writes_are_lost_also_if_another_save_fails() {
        let (filer, mut st, _) = told_late().await;
        copy_takes_a(&filer, &st);
        assert_eq!(ask(&mut st, OP_WRITE, "/a", b"C").await.error, 0);
        let copy = st.buffered("/a", 9).await.unwrap()[0];
        remember_fatal_write(&st, copy, &anyhow::anyhow!("unknown"));
        filer.put("/a", Some(linked("a", "third id")));
        tell_replaced(&st, linked("a", "third id"));
        let flushed = ask(&mut st, OP_FLUSH, "/a", &[]).await;
        assert_eq!(flushed.error, -libc::ESTALE);
    }

    #[tokio::test]
    async fn a_file_without_an_id_is_not_found_by_the_name_of_a_copy() {
        let (filer, mut st, file) = told_late().await;
        assert_eq!(ask(&mut st, OP_WRITE, "/b", b"B").await.error, 0);
        copy_takes_a(&filer, &st);
        st.bufs.lock().unwrap().get_mut(&file).unwrap().link.clear();
        assert_eq!(st.buffered("/a", 9).await.unwrap(), []);
    }

    #[test]
    fn a_rename_here_keeps_what_is_known_of_the_names() {
        let mut b = WriteBuf::from_entry(&linked("a", "id"), 1024);
        b.names = ["/a", "/b", "/d/c"].map(String::from).into();
        b.replaced = ["/a", "/d/c"].map(String::from).into();
        b.renamed("/d", "/e", Some(0));
        b.renamed("/b", "/a", Some(0));
        assert_eq!(b.names, ["/a", "/e/c"].map(String::from).into());
        assert_eq!(b.replaced, ["/e/c".to_string()].into());
        b.renamed("/e/c", "/a", Some(0));
        assert!(!b.is_named("/a"));
    }

    /// An event can be older than the buffer.
    #[tokio::test]
    async fn a_late_event_does_not_part_a_file_from_its_writes() {
        let (filer, mut st) = written_to_a().await;
        copy_takes_a(&filer, &st);
        filer.put("/a", Some(linked("a", "id")));
        assert_eq!(ask(&mut st, OP_WRITE, "/a", b"A").await.error, 0);
        assert_eq!(names(&st), [["/a"]]);
    }

    #[tokio::test]
    async fn a_renamed_file_keeps_its_unsaved_writes() {
        let entry = file("f", 9, &["1,a"]);
        let (filer, client) = FakeFiler::serve(entry.clone(), |_| ()).await;
        let mut st = state(client);
        assert_eq!(ask(&mut st, OP_WRITE, "/a", b"A").await.error, 0);
        filer.put("/a", None); // by another client
        assert_eq!(ask(&mut st, OP_WRITE, "/b", b"B").await.error, 0);
        assert_eq!(names(&st), [["/a", "/b"]]);
        // A removed copy is not taken for it.
        filer.put("/copy", None);
        let removed = ask(&mut st, OP_WRITE, "/copy", b"C").await;
        assert_eq!(removed.error, -libc::ENOENT);
        // Another mount can still have the name from before a rename here.
        for b in st.bufs.lock().unwrap().values_mut() {
            b.old_names.insert("/copy".to_string());
        }
        assert_eq!(ask(&mut st, OP_WRITE, "/copy", b"C").await.error, 0);
        assert_eq!(names(&st).len(), 1);
    }

    /// The filer has the new name of the original, and its write buffer does not yet.
    #[tokio::test]
    async fn a_copy_is_told_apart_while_the_original_is_renamed() {
        let entry = file("f", 9, &["1,a"]);
        let (filer, client) = FakeFiler::serve(entry.clone(), |_| ()).await;
        let mut st = state(client);
        assert_eq!(ask(&mut st, OP_WRITE, "/orig", b"A").await.error, 0);
        filer.put("/orig", None);
        let names_change = st.names_change.clone();
        let changing = names_change.read().await;
        let copy = st.clone();
        let asked = tokio::spawn(async move { copy.buffered("/copy", 9).await.unwrap() });
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(!asked.is_finished());
        for b in st.bufs.lock().unwrap().values_mut() {
            b.names = BTreeSet::from(["/new".to_string()]);
        }
        drop(changing);
        assert_eq!(asked.await.unwrap(), []);
    }

    #[tokio::test]
    async fn a_poisoned_file_stays_so_once_its_buffer_is_gone() {
        let (_filer, client) = FakeFiler::serve(file("f", 9, &["1,a"]), |_| ()).await;
        let mut st = state(client);
        assert_eq!(ask(&mut st, OP_WRITE, "/f", b"A").await.error, 0);
        let written = st.buffered("/f", 9).await.unwrap()[0];
        remember_fatal_write(&st, written, &anyhow::anyhow!("unknown"));
        assert_eq!(ask(&mut st, OP_WRITE, "/copy", b"C").await.error, 0);
        assert_eq!(ask(&mut st, OP_RELEASE, "/f", &[]).await.error, -libc::EIO);
        assert_eq!(names(&st), [["/copy"]]);
        assert_eq!(ask(&mut st, OP_WRITE, "/f", b"A").await.error, -libc::EIO);
    }

    /// Otherwise the next append goes over what the other name saved.
    #[tokio::test]
    async fn the_size_saved_through_one_name_shows_under_a_written_other() {
        let entry = linked("f", "id");
        let (filer, client) = FakeFiler::serve(entry.clone(), |_| ()).await;
        let mut st = state(client);
        let buf = open(&st, "/f", 9, &entry);
        st.bufs.lock().unwrap().get_mut(&buf).unwrap().dirty = true;

        let mut req: SwvfsReq = unsafe { std::mem::zeroed() };
        req.expected_ino = 9;
        (req.op, req.valid, req.size) = (OP_SETATTR, SET_SIZE, 20);
        assert_eq!(dispatch(&mut st, &req, "/g", "", &[]).await.0.error, 0);
        req.op = OP_FLUSH;
        assert_eq!(dispatch(&mut st, &req, "/g", "", &[]).await.0.error, 0);
        assert_eq!(filer.entry().unwrap().attributes.unwrap().file_size, 20);

        req.op = OP_WRITE;
        assert_eq!(dispatch(&mut st, &req, "/f", "", b"x").await.0.error, 0);
        req.op = OP_GETATTR;
        for name in ["/f", "/g"] {
            let (reply, ..) = dispatch(&mut st, &req, name, "", &[]).await;
            assert_eq!((reply.error, reply.attr.size), (0, 20), "{name}");
        }
    }

    #[tokio::test]
    async fn the_last_release_drops_what_is_kept_also_if_the_filer_is_gone() {
        let (_filer, mut st) = written_to_a().await;
        st.client = FilerClient::connect_lazy("127.0.0.1:1").unwrap();
        let mut req: SwvfsReq = unsafe { std::mem::zeroed() };
        (req.op, req.expected_ino, req.valid) = (OP_RELEASE, 9, RELEASE_KEEP);
        let kept = dispatch(&mut st, &req, "/a", "", &[]).await.0;
        assert_eq!((kept.error, names(&st).len()), (-libc::EIO, 1));
        let last = ask(&mut st, OP_RELEASE, "/b", &[]).await;
        assert_eq!((last.error, names(&st).len()), (-libc::EIO, 0));
    }

    /// The change can come after our update, whose reply is still to be handled.
    #[tokio::test]
    async fn a_change_elsewhere_during_a_flush_drops_the_buffer() {
        for changed in [false, true] {
            let entry = file("f", 9, &["1,a"]);
            let bufs = WriteBufs::default();
            let shared = bufs.clone();
            let (_filer, client) = FakeFiler::serve(entry.clone(), move |_| {
                if changed {
                    invalidate::drop_saved(&shared, 9);
                }
            })
            .await;
            let mut st = state(client);
            st.bufs = bufs;
            let (tx, mut outdated) = tokio::sync::mpsc::unbounded_channel();
            st.outdated = tx;
            let file = open(&st, "/f", 9, &entry);
            st.bufs.lock().unwrap().get_mut(&file).unwrap().dirty = true;
            assert_eq!(flush_file(&mut st, 0, "/f", file).await.error, 0);
            assert_eq!(st.bufs.lock().unwrap().contains_key(&file), !changed);
            assert_eq!(outdated.try_recv().ok(), changed.then_some(9));
        }
    }

    /// Only the reply tells the module of a save by the last RELEASE.
    #[tokio::test]
    async fn the_shutdown_waits_for_the_reply_of_a_request() {
        let entry = file("f", 9, &["1,a"]);
        let (_filer, client) = FakeFiler::serve(entry.clone(), |_| ()).await;
        let mut st = state(client);
        let file = open(&st, "/f", 9, &entry);
        st.bufs.lock().unwrap().get_mut(&file).unwrap().dirty = true;
        let mut req: SwvfsReq = unsafe { std::mem::zeroed() };
        (req.op, req.expected_ino) = (OP_RELEASE, 9);
        let (reply, _, serving) = dispatch(&mut st, &req, "/f", "", &[]).await;
        assert_eq!((reply.error, reply.nentries), (0, proto::SAVED));
        assert!(st.bufs.lock().unwrap().is_empty());
        assert!(st.serving.try_write().is_err());
        drop(serving);
        assert!(st.serving.try_write().is_ok());
    }

    #[tokio::test]
    async fn a_failed_release_keeps_the_buffer_while_the_inode_has_writers() {
        let entry = file("f", 9, &["1,a"]);
        let (_filer, client) = FakeFiler::serve(entry.clone(), |_| ()).await;
        let mut st = state(client);
        st.dir_buckets = "/buckets".to_string();
        let mut req: SwvfsReq = unsafe { std::mem::zeroed() };
        (req.op, req.expected_ino) = (OP_RELEASE, 9);
        // The last writer has the same file, or the one of a copied bucket.
        for last in ["/buckets/a/f", "/buckets/b/f"] {
            let left = open(&st, "/buckets/a/f", 9, &entry);
            st.bufs.lock().unwrap().get_mut(&left).unwrap().dirty = true;
            let full = "no space".to_string();
            st.fatal_writes.lock().unwrap().insert(left, full);
            req.valid = RELEASE_KEEP;
            let (reply, _, _) = dispatch(&mut st, &req, "/buckets/a/f", "", &[]).await;
            assert_eq!((reply.error, reply.nentries), (-libc::EIO, proto::UNSAVED));
            assert!(st.bufs.lock().unwrap().contains_key(&left));

            // An older module does not say who is left.
            let other = open(&st, "/buckets/c/f", 9, &entry);
            req.valid = 0;
            let (reply, _, _) = dispatch(&mut st, &req, last, "", &[]).await;
            assert_eq!(reply.nentries, proto::SAVED);
            let files: Vec<FileKey> = st.bufs.lock().unwrap().keys().copied().collect();
            assert_eq!(files, [other]);
            st.bufs.lock().unwrap().clear();
        }
    }

    /// The file is written and saved after the filer read the entry for the answer.
    #[tokio::test]
    async fn a_save_during_a_lookup_or_getattr_is_in_the_answer() {
        for op in [OP_LOOKUP, OP_GETATTR] {
            let entry = file("f", 9, &["1,a"]);
            let (filer, client) = FakeFiler::serve(entry.clone(), |_| ()).await;
            let mut st = state(client);
            let file = open(&st, "/f", 9, &entry);
            let mut req: SwvfsReq = unsafe { std::mem::zeroed() };
            req.op = op;

            let (has_read, answer) = filer.hold_next_lookup();
            let mut asking = st.clone();
            let asked = tokio::spawn(async move { handle_attr(&mut asking, &req, "/f").await.0 });
            has_read.await.unwrap();
            {
                let mut bufs = st.bufs.lock().unwrap();
                let b = bufs.get_mut(&file).unwrap();
                b.truncate(20, &Entry::default());
                b.dirty = true;
            }
            assert_eq!(flush_file(&mut st, 0, "/f", file).await.error, 0);
            assert!(!st.bufs.lock().unwrap()[&file].dirty);
            answer.send(()).unwrap();

            let reply = asked.await.unwrap();
            assert_eq!((reply.error, reply.attr.size), (0, 20), "op {op}");
        }
    }

    /// `/f`, inode 9 with the chunk `1,a`, with a buffer that `write` changed. Its
    /// updates meet what `interfere` does, given their count.
    async fn unsaved(
        write: impl FnOnce(&mut WriteBuf, &Entry),
        mut interfere: impl FnMut(usize, &mut Entry) + Send + 'static,
    ) -> (FakeFiler, State, FileKey) {
        let entry = file("f", 9, &["1,a"]);
        let mut updates = 0;
        let (filer, client) = FakeFiler::serve(entry.clone(), move |stored| {
            updates += 1;
            interfere(updates, stored.as_mut().unwrap());
        })
        .await;
        let st = state(client);
        let file = open(&st, "/f", 9, &entry);
        {
            let mut bufs = st.bufs.lock().unwrap();
            let b = bufs.get_mut(&file).unwrap();
            write(b, &entry);
            b.dirty = true;
        }
        (filer, st, file)
    }

    fn overwrite(fid: &str, ts: i64) -> FileChunk {
        FileChunk {
            file_id: fid.to_string(),
            size: 1,
            modified_ts_ns: ts,
            ..Default::default()
        }
    }

    fn append_and_chmod_once(update: usize, stored: &mut Entry) {
        if update == 1 {
            append(stored, "2,b");
            stored.attributes.as_mut().unwrap().file_mode = 0o700;
        }
    }

    #[tokio::test]
    async fn a_save_keeps_what_another_client_stored_meanwhile() {
        let write = |b: &mut WriteBuf, _: &Entry| b.uploaded.push(overwrite("3,c", 7));
        let (filer, mut st, file) = unsaved(write, append_and_chmod_once).await;
        assert_eq!(flush_file(&mut st, 0, "/f", file).await.error, 0);
        let stored = filer.entry().unwrap();
        assert_eq!(chunks(&stored), [("1,a", 10), ("3,c", 1), ("2,b", 10)]);
        let a = stored.attributes.as_ref().unwrap();
        assert_eq!((a.file_size, a.file_mode), (20, 0o700));
        let bufs = st.bufs.lock().unwrap();
        let b = &bufs[&file];
        assert_eq!((b.dirty, b.stager.size(), b.uploaded.len()), (false, 20, 0));
        assert_eq!(b.read_view().chunks, stored.chunks);
    }

    /// The append was made after the truncate, so it stays where it is.
    #[tokio::test]
    async fn a_save_of_a_truncate_cuts_only_what_was_there() {
        let cut = |b: &mut WriteBuf, entry: &Entry| b.truncate(4, entry);
        let (filer, mut st, file) = unsaved(cut, append_and_chmod_once).await;
        assert_eq!(flush_file(&mut st, 0, "/f", file).await.error, 0);
        let stored = filer.entry().unwrap();
        assert_eq!(chunks(&stored), [("1,a", 4), ("2,b", 10)]);
        assert_eq!(stored.attributes.unwrap().file_size, 20);

        let (filer, mut st, file) = unsaved(cut, |_, _| ()).await;
        assert_eq!(flush_file(&mut st, 0, "/f", file).await.error, 0);
        let stored = filer.entry().unwrap();
        assert_eq!(chunks(&stored), [("1,a", 4)]);
        assert_eq!(stored.attributes.unwrap().file_size, 4);
    }

    /// A save that got no answer had stored the cut; the file was cut again since.
    #[test]
    fn a_save_sent_again_does_not_undo_a_later_cut() {
        let mut entry = file("f", 9, &["1,a"]);
        let mut b = WriteBuf::from_entry(&entry, 1024);
        b.truncate(8, &entry);
        b.uploaded.push(overwrite("3,c", 7));
        b.apply(&mut entry, (5, 6)).unwrap();
        assert_eq!(entry.attributes.as_ref().unwrap().file_size, 8);
        SentSave::note(&mut b.sent, 1, 8);
        truncate_entry(&mut entry, 3);
        let cut = entry.clone();
        b.apply(&mut entry, (5, 6)).unwrap();
        assert_eq!(entry, cut);
        // Truncated here after that, the file is cut again.
        b.truncate(2, &entry);
        b.apply(&mut entry, (5, 6)).unwrap();
        assert_eq!(chunks(&entry), [("1,a", 2), ("3,c", 1)]);
        assert_eq!(entry.attributes.unwrap().file_size, 2);
    }

    /// The first save is stored without an answer, and nothing was uploaded for it.
    #[tokio::test]
    async fn a_truncate_sent_again_does_not_undo_a_later_one() {
        for (end, left) in [(8, 3), (10, 3), (40, 3), (40, 30), (8, 0)] {
            let cut = |b: &mut WriteBuf, entry: &Entry| b.truncate(end, entry);
            let (filer, mut st, file) = unsaved(cut, |_, _| ()).await;
            filer.lose_answers(1);
            assert_eq!(flush_file(&mut st, 0, "/f", file).await.error, -libc::EIO);
            filer.change(|stored| truncate_entry(stored, left));
            assert_eq!(flush_file(&mut st, 0, "/f", file).await.error, 0);
            let stored = filer.entry().unwrap();
            assert_eq!(stored.attributes.unwrap().file_size, left, "{end}");
        }
    }

    /// The filer did not get the first save; another client changed the file since.
    #[test]
    fn a_truncate_that_was_not_stored_is_made_again() {
        for (end, size) in [(4, 20), (40, 40)] {
            let mut entry = file("f", 9, &["1,a"]);
            let mut b = WriteBuf::from_entry(&entry, 1024);
            b.truncate(end, &entry);
            b.sent_cuts = Some((entry.clone(), end));
            append(&mut entry, "2,b");
            b.apply(&mut entry, (5, 6)).unwrap();
            assert_eq!(chunks(&entry), [("1,a", end.min(10)), ("2,b", 10)]);
            assert_eq!(entry.attributes.unwrap().file_size, size);
        }
    }

    #[tokio::test]
    async fn inline_content_cut_by_a_save_without_an_answer_is_not_missed() {
        let mut entry = file("f", 9, &[]);
        entry.content = b"hello".to_vec();
        entry.attributes.as_mut().unwrap().file_size = 5;
        let (filer, client) = FakeFiler::serve(entry.clone(), |_| ()).await;
        let mut st = state(client);
        let file = open(&st, "/f", 9, &entry);
        {
            let mut bufs = st.bufs.lock().unwrap();
            let b = bufs.get_mut(&file).unwrap();
            b.truncate(0, &entry);
            b.dirty = true;
        }
        filer.lose_answers(2);
        assert_eq!(flush_file(&mut st, 0, "/f", file).await.error, -libc::EIO);
        let write = |b: &mut WriteBuf| b.uploaded.push(overwrite("3,c", 7));
        write(st.bufs.lock().unwrap().get_mut(&file).unwrap());
        assert_eq!(flush_file(&mut st, 0, "/f", file).await.error, -libc::EIO);
        assert_eq!(flush_file(&mut st, 0, "/f", file).await.error, 0);
        let stored = filer.entry().unwrap();
        assert_eq!(chunks(&stored), [("3,c", 1)]);
        assert_eq!(stored.attributes.unwrap().file_size, 1);
    }

    /// Another client removed the content that the first save had stored.
    #[tokio::test]
    async fn cut_inline_content_does_not_come_back_when_sent_again() {
        let mut entry = file("f", 9, &[]);
        entry.content = b"hello".to_vec();
        entry.attributes.as_mut().unwrap().file_size = 5;
        let (filer, client) = FakeFiler::serve(entry.clone(), |_| ()).await;
        let mut st = state(client);
        let file = open(&st, "/f", 9, &entry);
        {
            let mut bufs = st.bufs.lock().unwrap();
            let b = bufs.get_mut(&file).unwrap();
            b.stager = StreamingWriteBuffer::with_size(1024, 5);
            b.truncate(1, &entry);
            b.uploaded.push(overwrite("3,c", 7));
            b.dirty = true;
        }
        filer.lose_answers(2);
        for _ in 0..2 {
            assert_eq!(flush_file(&mut st, 0, "/f", file).await.error, -libc::EIO);
        }
        assert_eq!(chunks(&filer.entry().unwrap()), [("3,c", 1)]);
        filer.change(|stored| truncate_entry(stored, 0));
        assert_eq!(flush_file(&mut st, 0, "/f", file).await.error, -libc::EIO);
        assert!(filer.entry().unwrap().chunks.is_empty());
    }

    /// The save had "3,c" and "3,d", and another client cut "3,d" off.
    #[test]
    fn a_truncate_does_not_bring_back_what_another_client_removed() {
        let mut b = WriteBuf::from_entry(&file("f", 9, &["1,a"]), 1024);
        let mut removed = overwrite("3,d", 8);
        removed.offset = 10;
        b.uploaded = vec![overwrite("3,c", 7), removed];
        SentSave::note(&mut b.sent, 2, 11);
        let mut entry = file("f", 9, &["3,c"]);
        b.truncate(40, &entry);
        assert_eq!(b.read_view().chunks, entry.chunks);
        b.apply(&mut entry, (5, 6)).unwrap();
        assert_eq!(chunks(&entry), [("3,c", 10)]);
        assert_eq!(entry.attributes.unwrap().file_size, 40);
    }

    #[tokio::test]
    async fn a_failed_save_can_be_sent_again() {
        let write = |b: &mut WriteBuf, _: &Entry| b.uploaded.push(overwrite("3,c", 7));
        let (filer, mut st, file) = unsaved(write, |update, stored| {
            if update <= 30 {
                append(stored, "2,b");
            }
        })
        .await;
        let mut failures = 0;
        while flush_file(&mut st, 0, "/f", file).await.error != 0 {
            assert!(st.bufs.lock().unwrap()[&file].dirty);
            failures += 1;
        }
        assert!(failures > 0);
        let stored = filer.entry().unwrap();
        assert_eq!(stored.chunks.len(), 32);
        assert!(chunks(&stored).contains(&("3,c", 1)));
    }

    #[tokio::test]
    async fn a_save_does_not_go_into_another_file_of_the_name() {
        let write = |b: &mut WriteBuf, _: &Entry| b.uploaded.push(overwrite("3,c", 7));
        let replace = |_, stored: &mut Entry| *stored = file("f", 10, &["2,b"]);
        let (filer, mut st, file_key) = unsaved(write, replace).await;
        let reply = flush_file(&mut st, 0, "/f", file_key).await;
        assert_eq!(reply.error, -libc::ESTALE);
        assert_eq!(filer.entry(), Some(file("f", 10, &["2,b"])));
        assert!(st.bufs.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_file_that_replaced_the_one_meant_is_not_changed() {
        for expected_ino in [0, 9] {
            let set = |req: &mut SwvfsReq| req.expected_ino = expected_ino;
            let replacement = file("f", 10, &["3,c"]);
            let replace = {
                let replacement = replacement.clone();
                move |e: &mut Entry| *e = replacement.clone()
            };
            let (reply, stored) = setattr(SET_SIZE, set, replace).await;
            assert_eq!(reply.error, -libc::ESTALE);
            assert_eq!(stored, replacement);
        }
    }
}
