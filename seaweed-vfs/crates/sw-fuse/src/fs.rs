//! FUSE filesystem implementation.
//!
//! `lookup` and `getattr` resolve against the SeaweedFS filer, using an
//! inode↔path map and the Go↔Linux mode translation.

use std::collections::{HashMap, HashSet};
use std::ffi::OsStr;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fuser::{
    consts::{FOPEN_KEEP_CACHE, FUSE_AUTO_INVAL_DATA, FUSE_DO_READDIRPLUS, FUSE_PARALLEL_DIROPS},
    FileAttr, FileType, Filesystem, KernelConfig, ReplyAttr, ReplyCreate, ReplyData,
    ReplyDirectory, ReplyDirectoryPlus, ReplyEmpty, ReplyEntry, ReplyOpen, ReplyStatfs, ReplyWrite,
    ReplyXattr, Request, TimeOrNow,
};
use sw_client::filer_pb;
use sw_client::mode;
use sw_client::{
    compact_shadowed, in_different_buckets, new_inode, now_ns, now_unix, read_file, seek_page,
    shown_inode, upload_pieces, EntryChange, FilerClient, FilerConfig, LiveLock, LockClient,
    LogPos, SealPiece, Security, Seek, SentSave, StreamingWriteBuffer, UnsavedWrites, VolumeReader,
    Writer, LIVE_LOCK_TTL,
};
use tokio::runtime::Runtime;

use crate::inode::{child_path, ino_for, split_path, InodeMap, ROOT_INO};

/// Attribute/entry cache TTL handed back to the kernel.
const TTL: Duration = Duration::from_secs(1);

/// Preferred I/O block size reported in stat.
const BLKSIZE: u32 = 4096;

/// Extended attributes live in the entry's `extended` map under this key prefix,
/// matching the filer and the Go mount.
const XATTR_PREFIX: &str = "xattr-";

pub struct SeaweedFs {
    /// Async runtime used to drive the filer gRPC / volume HTTP clients from the
    /// (synchronous) FUSE dispatch thread via `block_on`.
    rt: Runtime,
    /// Filer metadata-plane client.
    client: FilerClient,
    /// Cluster configuration captured at mount time.
    config: FilerConfig,
    /// This mount's self-signature, tagged on our mutations so the metadata
    /// follower can skip our own echoes (distinct from the filer's signature).
    signature: i32,
    /// Inode ↔ path map, shared with the metadata follower.
    inodes: Arc<Mutex<InodeMap>>,
    /// Volume-server reader (data plane) with a vid→URL cache.
    volumes: VolumeReader,
    /// Volume-server writer (chunk uploads).
    writer: Writer,
    /// Target chunk size for writes (from the filer's max_mb).
    chunk_size: usize,
    /// Open directory handles: fh → the listing in progress on that handle.
    dir_handles: HashMap<u64, DirStream>,
    /// Open file handles: fh → handle state. Shared with the metadata
    /// follower, which refreshes them from remote change events.
    file_handles: FileHandles,
    /// Monotonic file-handle allocator.
    next_fh: u64,
    /// Distributed-lock client for cross-mount write coordination.
    lock_client: LockClient,
    /// This mount's lock owner id (`mount-<signature>`).
    lock_owner: String,
    /// Per-inode write locks, refcounted by the number of writable handles open
    /// on the inode (the filer rejects a second acquire of a held lock, so the
    /// lock is shared per inode, not per handle). Empty unless `dlm_writes`.
    inode_locks: HashMap<u64, InodeLock>,
    /// Take the cross-mount write lock on writable opens (`--dlm-writes`, the
    /// write half of the Go mount's -dlm). Off by default: it is an implicit
    /// lock no application asked for, it blocks the single-threaded session
    /// while acquiring, and it proceeds unlocked on timeout — so it costs a
    /// mount-wide stall for a guarantee it does not actually deliver. Default
    /// coherence is close-to-open, matching sw-kd, which takes no such lock.
    dlm_writes: bool,
    /// Last-known entry of a directory removed while the kernel still
    /// references its inode. A directory has no file handle to live on
    /// through, so this is what serves fstat/fchmod/f*xattr on a still-open
    /// descriptor, from rmdir until the final forget. Touched only by the
    /// FUSE dispatch thread, whose sequential handling is the reason a forget
    /// can never slip between the reference check and the insert.
    removed_dirs: HashMap<u64, filer_pb::Entry>,
}

/// A held per-inode write lock and the writable handles keeping it. Tracked as a
/// set of handle ids (not a count) so a handle that opened without acquiring the
/// lock — the bounded acquire can fail — does not release another handle's lock
/// when it closes.
struct InodeLock {
    lock: LiveLock,
    holders: HashSet<u64>,
}

/// A single readdir result. `attr` lets `readdirplus` prime the kernel's
/// attribute cache so a following `ls -l`/`stat` needs no per-entry getattr
/// upcall.
struct DirEntry {
    ino: u64,
    kind: FileType,
    name: String,
    attr: FileAttr,
    file: u64,
    is_link: bool,
}

/// The listing in progress on an open directory handle: the one page of entries
/// currently in hand, plus where it sits in the listing.
///
/// Only a page is held, never the whole directory. Listing a directory of
/// millions of entries in one shot costs gigabytes — the decoded entries, and
/// again the converted dirents — and holds them for as long as the handle stays
/// open, which is the whole of an `ls`.
struct DirStream {
    /// The directory's inode, NOT its path. A listing now spans many readdir
    /// calls, so the path can change under it: a rename of this directory or
    /// any ancestor would leave a captured string pointing at the old name —
    /// fetching later pages from a directory that no longer exists, or from a
    /// different one if the name got reused. The inode survives renames, so the
    /// current path is resolved from it per request instead.
    ino: u64,
    entries: Vec<DirEntry>,
    /// Offset of `entries[0]` within the listing, excluding "." and "..".
    base: usize,
    /// The snapshot the filer echoed back for this listing (0 until the first
    /// page). Passed to later pages, but see [`FilerClient::list_entries_page`]:
    /// the filer does not currently isolate the listing on it.
    snapshot_ts_ns: i64,
    /// Name the next page resumes after. A rename of the directory itself does
    /// not disturb this — children keep their names, so resuming against the
    /// new path is correct.
    cursor: String,
    /// `entries` runs to the end of the directory.
    eof: bool,
}

impl DirStream {
    /// A listing positioned before the first entry, which the first readdir
    /// fills. Also how a rewind resets one: page again from the top.
    fn new(ino: u64) -> Self {
        Self {
            ino,
            entries: Vec::new(),
            base: 0,
            snapshot_ts_ns: 0,
            cursor: String::new(),
            eof: false,
        }
    }
}

/// Seal staged chunks once this many full chunks accumulate, so uploads run
/// concurrently while resident memory stays ~this × chunk_size, not the whole
/// file. Matches the sw-kd kernel daemon.
const WRITE_SEAL_BATCH: usize = 8;
/// Force-seal staged data above this resident size even if no chunk is full.
const MAX_STAGED_BYTES: usize = 64 * 1024 * 1024;

/// Streaming write state for a writable handle: dirty bytes are staged by chunk
/// and full chunks are sealed (uploaded + freed) as the file is written, so a
/// large file never lives in RAM. See [`StreamingWriteBuffer`].
struct StreamWrite {
    stager: StreamingWriteBuffer,
    /// Overlay chunks uploaded this session, not yet persisted to the filer.
    uploaded: Vec<filer_pb::FileChunk>,
    /// The file's committed chunks these overlay (captured at first write/open).
    /// Owned here — not read from the handle entry — so a truncate can trim it
    /// together with `uploaded`/`stager`.
    base: Vec<filer_pb::FileChunk>,
    /// The mtime of the handle's entry was set after the last write, and the
    /// flush keeps it.
    mtime_set: bool,
    /// The file's size when this session began or last met the stored entry.
    saved_size: u64,
    /// The saves since then that got no answer.
    sent: Vec<SentSave>,
    /// Inline content of the entry this session began with, staged since.
    inline: Vec<u8>,
}

impl StreamWrite {
    /// Empty buffer for a freshly created file.
    fn empty(chunk_size: usize) -> Self {
        Self {
            stager: StreamingWriteBuffer::new(chunk_size),
            uploaded: Vec::new(),
            base: Vec::new(),
            mtime_set: false,
            saved_size: 0,
            sent: Vec::new(),
            inline: Vec::new(),
        }
    }

    /// Buffer seeded from an existing entry: its size, inline content, and chunk
    /// metadata (not the data — large files load only metadata).
    fn from_entry(entry: &filer_pb::Entry, chunk_size: usize) -> Self {
        let size = entry.attributes.as_ref().map_or(0, |a| a.file_size);
        let mut stager = StreamingWriteBuffer::with_size(chunk_size, size);
        if !entry.content.is_empty() {
            stager.write(0, &entry.content);
        }
        Self {
            stager,
            uploaded: Vec::new(),
            base: entry.chunks.clone(),
            mtime_set: false,
            saved_size: size,
            sent: Vec::new(),
            inline: entry.content.clone(),
        }
    }

    /// Synthetic entry exposing the currently-committed readable content
    /// (`base` chunks + session-uploaded overlay) for the read path; staged bytes
    /// are overlaid separately by the caller.
    fn read_view(&self) -> filer_pb::Entry {
        let mut chunks = self.base.clone();
        chunks.extend(self.uploaded.iter().cloned());
        filer_pb::Entry {
            chunks,
            content: Vec::new(),
            attributes: Some(filer_pb::FuseAttributes {
                file_size: self.stager.size(),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    /// Truncate to `new_size`: trim staged bytes AND the already-sealed
    /// `uploaded`/`base` chunks, so data beyond the new end can't reappear in a
    /// hole if the file is later grown or sparse-written.
    fn truncate(&mut self, new_size: u64) {
        if new_size < self.stager.size() {
            self.sent.clear();
        }
        self.stager.truncate(new_size);
        self.mtime_set = false;
        self.inline
            .truncate(usize::try_from(new_size).unwrap_or(usize::MAX));
        trim_chunks(&mut self.base, new_size);
        trim_chunks(&mut self.uploaded, new_size);
    }

    /// The filer's entry got `new_size`: it was `read`, and is `stored` now. A
    /// save without an answer that `read` shows to be stored is settled with it.
    fn resized(&mut self, new_size: u64, read: &filer_pb::Entry, stored: &filer_pb::Entry) {
        let settled = SentSave::settle(&mut self.sent, &mut self.uploaded, read);
        self.truncate(new_size);
        self.saved_size = new_size;
        if settled {
            self.base = stored.chunks.clone();
            self.inline.clear();
        }
    }
}

/// Drop chunks at/after `size` and trim a straddling chunk to end at `size`,
/// in place (u64 math, so no overflow on a huge size).
fn trim_chunks(chunks: &mut Vec<filer_pb::FileChunk>, size: u64) {
    chunks.retain_mut(|c| {
        let offset = c.offset.max(0) as u64;
        if offset >= size {
            return false;
        }
        let remaining = size - offset;
        if c.size > remaining {
            c.size = remaining;
        }
        true
    });
}

/// State for an open file. Writable handles stream their writes via a
/// [`StreamWrite`] (chunks uploaded incrementally), so even a huge file stays
/// memory-bounded; `entry` holds the committed chunk list these overlay.
pub struct FileHandle {
    /// Inode this handle was opened on (so getattr can find an open handle even
    /// after the path is unlinked).
    ino: u64,
    /// Parent directory path (for UpdateEntry).
    dir: String,
    /// Last-known entry (its chunks back reads, and are the streaming base).
    entry: filer_pb::Entry,
    /// Filer log position the installed entry view reflects: a lookup or
    /// mutation ack for a local install, the event's own position for a remote
    /// one. Remote changes an already-covered handle would roll back are
    /// dropped; see [`apply_remote_change`]. Unknown (the filer supplied no
    /// position) leaves the handle open to every event, which is what a filer
    /// predating the field degrades to.
    entry_pos: LogPos,
    writable: bool,
    write: Option<StreamWrite>,
    dirty: bool,
    /// The handle's path was unlinked or overwritten by a rename; its flush is
    /// suppressed so it can't clobber whatever now lives at that path. Reads
    /// still serve from the handle's own buffer.
    orphaned: bool,
}

impl FileHandle {
    /// Record where the entry now installed sits in the filer's log.
    ///
    /// An unknown position leaves the existing one alone rather than clearing
    /// it. Clearing would look honest — we cannot vouch for the new entry's
    /// position — but it only ever loses: the events the stale fence hides are
    /// older than the state just installed, so hiding them is right, while
    /// wiping the fence exposes the handle to every one of them. The same
    /// reasoning makes this never regress within a filer's own clock; a
    /// position from a different clock is not comparable, so it replaces.
    fn stamp(&mut self, pos: LogPos) {
        if !pos.is_known() {
            return;
        }
        if self.entry_pos.signature == pos.signature && pos.ts_ns <= self.entry_pos.ts_ns {
            return;
        }
        self.entry_pos = pos;
    }

    /// Take the entry of a save, unless an event has installed a later one.
    fn install(&mut self, entry: &filer_pb::Entry, pos: LogPos) {
        let same_clock = self.entry_pos.is_known() && self.entry_pos.signature == pos.signature;
        if !(same_clock && self.entry_pos.ts_ns > pos.ts_ns) {
            self.entry = entry.clone();
            self.stamp(pos);
        }
    }

    /// Advance the fence after installing an event's entry. An event's
    /// timestamp belongs to whichever filer logged it, which the event does not
    /// name, so it is usable only when the filer that stamped the current fence
    /// is among the signatures — the same imperfect attribution
    /// [`LogPos::covers`] makes, and no worse than the comparison that let this
    /// event through. Otherwise the fence is left alone: recording an
    /// unattributable position would drop the handle's guard against every
    /// older event from its own filer.
    fn stamp_from_event(&mut self, ev: EventPos) {
        let signature = self.entry_pos.signature;
        if signature != 0 && ev.signatures.contains(&signature) {
            self.stamp(LogPos {
                ts_ns: ev.ts_ns,
                signature,
            });
        }
    }
}

/// Grow a writable handle to `new_size`, staging the extension the way a
/// truncate up would; a range already inside the file leaves it alone. Returns
/// the errno to fail with, or `0`.
fn allocate_handle(
    handles: &mut HashMap<u64, FileHandle>,
    fh: u64,
    mode: i32,
    new_size: u64,
    chunk_size: usize,
) -> i32 {
    let Some(h) = handles.get_mut(&fh) else {
        return libc::EBADF;
    };
    if !h.writable {
        return libc::EBADF;
    }
    if mode & libc::FALLOC_FL_KEEP_SIZE != 0 {
        return 0;
    }
    // Decide the no-op before seeding a write state. A handle that holds one
    // owns its size — `refresh_handles` leaves the stager alone — so seeding it
    // for a request that allocates nothing would let a later flush publish a
    // size a remote write has since moved past.
    let size = match h.write.as_ref() {
        Some(w) => w.stager.size(),
        None => h.entry.attributes.as_ref().map_or(0, |a| a.file_size),
    };
    if new_size <= size {
        return 0;
    }
    let w = h
        .write
        .get_or_insert_with(|| StreamWrite::from_entry(&h.entry, chunk_size));
    w.truncate(new_size);
    h.dirty = true;
    0
}

/// Open file handles, shared between the FUSE dispatch (which owns their
/// lifecycle) and the metadata follower (which refreshes them from remote
/// events via [`apply_remote_change`]). Lock scopes are short and never nest
/// with the inode map's.
pub type FileHandles = Arc<Mutex<HashMap<u64, FileHandle>>>;

/// The filer's stable per-entry identity, when it supplied one. The filer
/// assigns `attributes.inode` on create and carries it through in-place
/// updates and renames, so a delete-and-recreate at one path yields a
/// different value — which is what tells an event about the object a handle
/// holds apart from one about its predecessor. `None` (0, and the reserved 1)
/// means the filer stamped no identity, or this mount built the entry locally
/// and has not read it back; callers must read that as "cannot tell", never as
/// a mismatch. Mirrors sw-kd's `ino_for_entry` identity rule.
pub fn entry_identity(entry: &filer_pb::Entry) -> Option<u64> {
    entry
        .attributes
        .as_ref()
        .map(|a| a.inode)
        .filter(|&ino| ino > 1)
}

/// Whether a change about `subject` may act on this handle: only when the two
/// identities are known to differ is it about some other object.
fn identity_allows(h: &FileHandle, subject: Option<u64>) -> bool {
    match (subject, entry_identity(&h.entry)) {
        (Some(event), Some(held)) => event == held,
        _ => true,
    }
}

/// A remote client's change at one path, as it applies to open handles. Local
/// mutations refresh handles inline at each call site; remote ones arrive here
/// via the metadata follower, carrying the entry from the event itself — a
/// filer lookup at event time could fail transiently and, with the stream
/// cursor already advanced, would leave the handle stale with no retry.
///
/// The destructive variants carry the identity of the object they are about,
/// so a late delete or rename cannot act on a handle holding whatever took the
/// path over since.
pub enum RemoteChange<'a> {
    /// The entry changed in place (or was created over the path): refresh the
    /// handle so reads see the new chunks and size, and a later flush writes
    /// back current attributes instead of stale ones.
    Update(&'a filer_pb::Entry),
    /// The path was vacated by a delete: orphan its handles, as a local unlink
    /// would (reads keep serving the last entry; flush is suppressed).
    /// `subject` identifies the removed object.
    Vacate { subject: Option<u64> },
    /// The entry moved to `to`: handles follow, as on a local rename, and
    /// handles already at `to` were overwritten so they are orphaned.
    /// `subject` identifies the moved object.
    Move {
        to: String,
        entry: &'a filer_pb::Entry,
        subject: Option<u64>,
    },
}

/// Where an event sits in the filer log, with the signatures of the filers
/// that logged it — the clock domain its timestamp belongs to.
#[derive(Clone, Copy)]
pub struct EventPos<'a> {
    pub ts_ns: i64,
    pub signatures: &'a [i32],
}

impl EventPos<'_> {
    /// A mutation this mount just performed. It supersedes whatever any handle
    /// holds by construction, so no recorded position fences it out.
    pub fn local() -> Self {
        Self {
            ts_ns: 0,
            signatures: &[],
        }
    }

    /// Whether `h` already reflects this event, so applying it would roll the
    /// handle back to state it has moved past.
    fn covered_by(&self, h: &FileHandle) -> bool {
        h.entry_pos.covers(self.ts_ns, self.signatures)
    }
}

/// Apply a remote change to any open handles at `path`.
///
/// Two guards keep a late-delivered event from acting on state it predates —
/// the stream lags the filer log, so an event serialized before a local
/// install can arrive after it, and the local change's own echo is
/// signature-skipped, leaving nothing to heal a rollback.
///
/// *Position* compares the event against the filer log position the handle's
/// entry reflects, stamped by the filer on the lookup or ack that installed it.
/// Both sides are filer log positions — no client clock enters the decision —
/// and the comparison is exact while one filer serves the mount. Across filers
/// it is only a heuristic, and [`LogPos::covers`] documents why the signature
/// test cannot make it more than that.
///
/// *Identity* is what the destructive paths actually rest on, precisely
/// because the position may be absent (a filer predating the fields), not
/// comparable (another filer's clock), or wrong (a relayed peer event). The
/// filer's per-entry inode travels with the value, so an event about an object
/// a handle no longer holds is recognised with no clock involved at all.
///
/// Where both fall silent — no identity on either side and no usable position
/// — the change applies. That is the pre-existing behaviour, and it is the
/// direction that loses reads rather than writes: a redundant refresh, versus
/// a wrongly withheld one that would leave a handle stale for its whole life.
pub fn apply_remote_change(
    handles: &mut HashMap<u64, FileHandle>,
    path: &str,
    change: RemoteChange,
    ev: EventPos,
) {
    match change {
        RemoteChange::Update(entry) => refresh_handles(handles, path, entry, ev),
        RemoteChange::Vacate { subject } => orphan_handles(handles, path, ev, subject),
        RemoteChange::Move { to, entry, subject } => {
            // The overwritten occupant of `to` is a different object than the
            // one that moved, and the event does not describe it, so only the
            // position guards that orphan.
            orphan_handles(handles, &to, ev, None);
            retarget_handles(handles, path, &to, ev, subject);
            refresh_handles(handles, &to, entry, ev);
        }
    }
}

/// Set the last-known entry of non-orphaned handles at `path` whose view
/// predates `ts_ns`, stamping the install (an orphaned handle's view stays
/// pinned to the object it was opened on). The write state's own `base` chunks
/// are untouched: staged writes still overlay the base captured when writing
/// began; only the entry side refreshes.
fn refresh_handles(
    handles: &mut HashMap<u64, FileHandle>,
    path: &str,
    entry: &filer_pb::Entry,
    ev: EventPos,
) {
    let subject = entry_identity(entry);
    for h in handles.values_mut() {
        if !h.orphaned
            && !ev.covered_by(h)
            && child_path(&h.dir, &h.entry.name) == path
            && identity_allows(h, subject)
        {
            h.entry = entry.clone();
            h.stamp_from_event(ev);
        }
    }
}

/// Suppress flush on any open handle whose file is at `path`: the path was
/// unlinked or overwritten, so buffered writes must not land there (where a
/// different file may now live). Reads still serve from the handle's own
/// buffer. A handle survives when it holds a different object than `subject`,
/// or when it already reflects `ev` — a late-delivered remote delete orphaning
/// a handle opened after it would silently suppress a recreated file's flush.
/// Local unlink/rename-over pass [`EventPos::local`] and no subject: a local
/// removal is unconditionally newest and needs no identity proof.
fn orphan_handles(
    handles: &mut HashMap<u64, FileHandle>,
    path: &str,
    ev: EventPos,
    subject: Option<u64>,
) {
    for h in handles.values_mut() {
        if !ev.covered_by(h)
            && child_path(&h.dir, &h.entry.name) == path
            && identity_allows(h, subject)
        {
            h.orphaned = true;
        }
    }
}

/// Re-point any open handle at `old_path` (or under it, for a renamed
/// directory) so a later flush writes to the new location. Only handles that do
/// not already reflect `ev` move (a late-delivered remote rename must not
/// retarget a newer handle); local renames pass [`EventPos::local`] and no
/// subject. Retargeting does not stamp: the exact-path handle's refresh,
/// guarded by the same `ev`, follows it in [`apply_remote_change`].
fn retarget_handles(
    handles: &mut HashMap<u64, FileHandle>,
    old_path: &str,
    new_path: &str,
    ev: EventPos,
    subject: Option<u64>,
) {
    let under = format!("{old_path}/");
    for h in handles.values_mut() {
        if ev.covered_by(h) {
            continue;
        }
        let full = child_path(&h.dir, &h.entry.name);
        let moved = if full == old_path {
            // Identity speaks for the moved entry alone: a descendant of a
            // renamed directory has its own, unrelated to the directory's.
            if !identity_allows(h, subject) {
                continue;
            }
            Some(new_path.to_string())
        } else {
            full.strip_prefix(&under)
                .map(|rest| format!("{new_path}/{rest}"))
        };
        if let Some(nf) = moved {
            let (nd, nn) = split_path(&nf);
            h.dir = nd.to_string();
            h.entry.name = nn.to_string();
        }
    }
}

impl SeaweedFs {
    pub fn new(
        rt: Runtime,
        client: FilerClient,
        config: FilerConfig,
        signature: i32,
        inodes: Arc<Mutex<InodeMap>>,
        file_handles: FileHandles,
        dlm_writes: bool,
        security: &Security,
    ) -> anyhow::Result<Self> {
        let chunk_size = (config.max_mb.max(1) as usize) * 1024 * 1024;
        let lock_client = LockClient::new(client.clone(), rt.handle().clone());
        let lock_owner = format!("mount-{signature}");
        let transport = Arc::new(security.transport()?);
        Ok(Self {
            rt,
            client,
            config,
            signature,
            inodes,
            volumes: VolumeReader::with_transport(transport.clone())
                .with_read_key(security.read_key.clone()),
            writer: Writer::with_transport(transport),
            chunk_size,
            dir_handles: HashMap::new(),
            file_handles,
            next_fh: 1,
            lock_client,
            lock_owner,
            inode_locks: HashMap::new(),
            dlm_writes,
            removed_dirs: HashMap::new(),
        })
    }

    /// Full path for an inode (locks the shared map briefly).
    fn ino_path(&self, ino: u64) -> Option<String> {
        self.inodes.lock().unwrap().path(ino).map(str::to_owned)
    }

    /// Inode for the entry just looked up or made at `path`, counting the kernel
    /// lookup that the reply hands out.
    fn reference(&self, path: &str, entry: &filer_pb::Entry) -> u64 {
        self.inodes.lock().unwrap().lookup(
            path,
            shown_inode(path, entry),
            !entry.hard_link_id.is_empty(),
        )
    }

    /// Whether `path`, a name of `ino`, has become another file's, which `entry`
    /// is. The inode then loses the name, and may have others.
    fn lost_name(&self, ino: u64, path: &str, entry: &filer_pb::Entry) -> bool {
        let mut map = self.inodes.lock().unwrap();
        if map.get_inode(path) == Some(ino) && map.has_name(path, shown_inode(path, entry)) {
            return false;
        }
        map.drop_name(ino, path);
        true
    }

    /// Advance the listing on `fh` so its page covers entry `index`, dropping the
    /// page it replaces, and return `index`'s offset within that page. An offset
    /// at or past the page's length means the listing ran out — the directory
    /// has no such entry — which ends the readdir. `Err` is the errno to fail on.
    ///
    /// Paging only ever moves forward, so a seek backwards (`rewinddir`, or a
    /// `seekdir` to an earlier cookie) restarts the listing and pages up to the
    /// target. Rewinding to the top — the case that actually happens — is a
    /// single page; seeking backwards into the middle of a huge directory is the
    /// one expensive path, and no real workload takes it.
    ///
    /// The directory's path is resolved from its inode on every fetch, so a
    /// rename between pages retargets the listing instead of paging on from a
    /// name that has moved.
    fn seek_dir_page(&mut self, fh: u64, index: usize) -> Result<usize, i32> {
        loop {
            let Some(s) = self.dir_handles.get(&fh) else {
                log::warn!("readdir: unknown handle {fh}");
                return Err(libc::EBADF);
            };
            // Clone what a fetch needs so no borrow of the handle is held across
            // it — `dir_entry` below takes the shared inode map.
            let (cursor, snapshot, base) = match seek_page(s.base, s.entries.len(), s.eof, index) {
                // Past the last entry of an exhausted listing, this offset is
                // out of range and the caller ends the readdir.
                Seek::Serve(at) => return Ok(at),
                Seek::Advance => (s.cursor.clone(), s.snapshot_ts_ns, s.base + s.entries.len()),
                Seek::Restart => (String::new(), 0, 0),
            };
            let dir_ino = s.ino;
            let Some(dir) = self.ino_path(dir_ino) else {
                // The directory went away mid-listing (unlinked, and the kernel
                // has forgotten it). Nothing left to page.
                log::warn!("readdir: directory inode {dir_ino} no longer resolves");
                return Err(libc::ENOENT);
            };
            let page = match self
                .rt
                .block_on(self.client.list_entries_page(&dir, &cursor, snapshot))
            {
                Ok(p) => p,
                Err(e) => {
                    log::error!("readdir {dir}: {e:#}");
                    return Err(libc::EIO);
                }
            };
            let mut entries = Vec::with_capacity(page.entries.len());
            for entry in &page.entries {
                let path = child_path(&dir, &entry.name);
                entries.push(dir_entry(&self.inodes.lock().unwrap(), &path, entry));
            }

            // releasedir cannot interleave with a readdir on the same handle, so
            // the handle is still here; were it gone, the next iteration reports
            // the closed handle rather than installing a page into nothing.
            if let Some(s) = self.dir_handles.get_mut(&fh) {
                s.base = base;
                s.entries = entries;
                s.snapshot_ts_ns = page.snapshot_ts_ns;
                s.cursor = page.cursor;
                s.eof = page.eof;
            }
        }
    }

    /// Acquire (or share) the inode's cross-mount write lock for `path`, on
    /// behalf of writable handle `fh`. The filer rejects a second acquire of a
    /// held lock, so the lock is shared per inode (one acquire, then each
    /// writable handle joins as a holder), not per handle.
    ///
    /// A no-op unless `--dlm-writes`. When enabled, note that `acquire` blocks
    /// the FUSE session thread for up to the deadline below, so a file another
    /// mount is writing stalls every operation on this mount, not just this one.
    fn lock_inode(&mut self, ino: u64, fh: u64, path: &str) {
        if !self.dlm_writes {
            return;
        }
        if let Some(l) = self.inode_locks.get_mut(&ino) {
            l.holders.insert(fh);
            return;
        }
        let deadline = LIVE_LOCK_TTL + Duration::from_secs(1);
        match self
            .lock_client
            .acquire(path.to_string(), self.lock_owner.clone(), deadline)
        {
            Some(lock) => {
                self.inode_locks.insert(
                    ino,
                    InodeLock {
                        lock,
                        holders: HashSet::from([fh]),
                    },
                );
            }
            None => log::warn!("write lock for {path} not acquired in time; proceeding without it"),
        }
    }

    /// Drop writable handle `fh`'s hold on the inode's write lock, releasing the
    /// distributed lock when the last holder closes. A handle that never
    /// acquired the lock (not a holder) leaves other holders' lock intact.
    fn unlock_inode(&mut self, ino: u64, fh: u64) {
        let release = match self.inode_locks.get_mut(&ino) {
            Some(l) => {
                l.holders.remove(&fh);
                l.holders.is_empty()
            }
            None => return,
        };
        if release {
            if let Some(l) = self.inode_locks.remove(&ino) {
                l.lock.stop();
            }
        }
    }

    /// Drop an inode's write lock outright (the file was unlinked or overwritten,
    /// so its orphaned writers no longer need exclusivity and must not block a
    /// new file at the same path).
    fn force_unlock_inode(&mut self, ino: u64) {
        if let Some(l) = self.inode_locks.remove(&ino) {
            l.lock.stop();
        }
    }

    /// Move an inode's held write lock to `new_path` after a rename, keeping the
    /// refcount. Acquires the new lock before releasing the old.
    fn migrate_lock(&mut self, ino: u64, new_path: &str) {
        if !self.inode_locks.contains_key(&ino) {
            return;
        }
        let deadline = LIVE_LOCK_TTL + Duration::from_secs(1);
        match self
            .lock_client
            .acquire(new_path.to_string(), self.lock_owner.clone(), deadline)
        {
            Some(new_lock) => match self.inode_locks.get_mut(&ino) {
                Some(l) => std::mem::replace(&mut l.lock, new_lock).stop(),
                None => new_lock.stop(),
            },
            // Could not re-take the lock on the new path; release the stale old
            // one so it does not linger under the wrong name.
            None => {
                if let Some(l) = self.inode_locks.remove(&ino) {
                    l.lock.stop();
                }
            }
        }
    }

    /// EXDEV has `mv` copy the file instead.
    fn crosses_buckets(&self, old_dir: &str, new_dir: &str) -> bool {
        in_different_buckets(&self.config.dir_buckets, old_dir, new_dir)
    }

    /// Inode of `dir_path`'s parent, for the `..` entry: the referenced value if
    /// known (so a renamed parent keeps its inode), else the path hash —
    /// directories are never hard links.
    fn parent_ino(&self, dir_path: &str) -> u64 {
        let parent = split_path(dir_path).0;
        self.inodes
            .lock()
            .unwrap()
            .get_inode(parent)
            .unwrap_or_else(|| ino_for(parent))
    }

    /// Upload the given staged chunk indices of a handle as overlay needles and
    /// drop them from the buffer. Serial (`fuser` dispatches `&mut self`), so no
    /// read can race the in-flight upload.
    fn seal_handle(&mut self, fh: u64, indices: Vec<u64>) -> anyhow::Result<()> {
        if indices.is_empty() {
            return Ok(());
        }
        let (path, name, pieces) = {
            let handles = self.file_handles.lock().unwrap();
            match handles.get(&fh) {
                Some(h) => match &h.write {
                    Some(w) => {
                        let pieces: Vec<SealPiece> = indices
                            .iter()
                            .flat_map(|&i| w.stager.pieces_for(i))
                            .collect();
                        (
                            child_path(&h.dir, &h.entry.name),
                            h.entry.name.clone(),
                            pieces,
                        )
                    }
                    None => return Ok(()),
                },
                None => return Ok(()),
            }
        };
        let chunks = if pieces.is_empty() {
            Vec::new()
        } else {
            self.rt.block_on(upload_pieces(
                &self.client,
                &self.writer,
                &path,
                &name,
                pieces,
            ))?
        };
        let mut handles = self.file_handles.lock().unwrap();
        if let Some(w) = handles.get_mut(&fh).and_then(|h| h.write.as_mut()) {
            for i in indices {
                w.stager.drop_chunk(i);
            }
            w.uploaded.extend(chunks);
        }
        Ok(())
    }

    /// Seal the partial tail, then add what this session wrote to the entry as
    /// the filer has it now, so that another client's writes and attribute
    /// changes since the session began stay. The entry must still be the object
    /// the handle holds.
    fn flush_handle(&mut self, fh: u64) -> anyhow::Result<()> {
        let remaining = {
            let handles = self.file_handles.lock().unwrap();
            if !matches!(handles.get(&fh), Some(h) if h.dirty && !h.orphaned) {
                return Ok(());
            }
            handles
                .get(&fh)
                .and_then(|h| h.write.as_ref().map(|w| w.stager.staged_indices()))
                .unwrap_or_default()
        };
        self.seal_handle(fh, remaining)?;

        let (dir, name, stored_inode, uploaded, inline, saved_size, sent, size, mtime_set) = {
            let mut handles = self.file_handles.lock().unwrap();
            match handles.get_mut(&fh) {
                // Re-check orphaned: a remote delete or rename-over may have
                // landed while the tail was sealing.
                Some(h) if !h.orphaned => {
                    let Some(w) = &mut h.write else {
                        return Ok(());
                    };
                    let size = w.stager.size();
                    let sent = w.sent.clone();
                    SentSave::note(&mut w.sent, w.uploaded.len(), size);
                    (
                        h.dir.clone(),
                        h.entry.name.clone(),
                        h.entry.attributes.as_ref().map_or(0, |a| a.inode),
                        w.uploaded.clone(),
                        w.inline.clone(),
                        w.saved_size,
                        sent,
                        size,
                        w.mtime_set,
                    )
                }
                _ => return Ok(()),
            }
        };
        let writes = UnsavedWrites {
            uploaded: &uploaded,
            inline: &inline,
            saved_size,
            size,
            sent: &sent,
            mtime: (!mtime_set).then(now_unix),
        };
        let saved =
            self.rt.block_on(
                self.client
                    .change_entry(&dir, &name, self.signature, |entry| {
                        let inode = entry.attributes.as_ref().map_or(0, |a| a.inode);
                        if stored_inode != 0 && inode != stored_inode {
                            return Err("another file has its name");
                        }
                        writes
                            .apply(entry)
                            .map_err(|_| "its inline content was replaced")
                    }),
            )?;
        let (mut entry, pos) = match saved {
            EntryChange::Stored(entry, pos) => (entry, pos),
            EntryChange::Refused(why) => anyhow::bail!("save {dir}/{name}: {why}"),
            EntryChange::Missing => anyhow::bail!("save {dir}/{name}: it is gone"),
            EntryChange::Contended => anyhow::bail!("save {dir}/{name}: it keeps changing"),
        };
        entry.chunks = compact_shadowed(entry.chunks);
        let mut handles = self.file_handles.lock().unwrap();
        let ino = handles.get(&fh).map(|h| h.ino);
        // The mount skips its own events, so a handle that has not written yet
        // would begin its session from the entry before this save.
        for (_, h) in handles.iter_mut().filter(|(other, _)| **other != fh) {
            if h.write.is_none()
                && !h.orphaned
                && Some(h.ino) == ino
                && h.dir == dir
                && h.entry.name == name
                && identity_allows(h, entry_identity(&entry))
            {
                h.install(&entry, pos);
            }
        }
        if let Some(h) = handles.get_mut(&fh) {
            // The session goes on from the entry just stored.
            h.install(&entry, pos);
            let write = StreamWrite::from_entry(&h.entry, self.chunk_size);
            h.write = Some(StreamWrite { mtime_set, ..write });
            h.dirty = false;
        }
        Ok(())
    }

    /// Create a non-directory special entry (symlink / device / fifo / socket)
    /// from pre-built attributes, then reference its inode and reply. Shared by
    /// `symlink` and `mknod`.
    fn create_special(
        &mut self,
        dir: &str,
        name: &str,
        mut attrs: filer_pb::FuseAttributes,
        op: &str,
        reply: ReplyEntry,
    ) {
        attrs.inode = new_inode(&child_path(dir, name), now_ns());
        let entry = filer_pb::Entry {
            name: name.to_string(),
            is_directory: false,
            attributes: Some(attrs),
            ..Default::default()
        };
        // o_excl: symlink/mknod must fail (EEXIST) rather than overwrite an
        // existing name, per POSIX.
        match self.rt.block_on(self.client.create_entry(
            dir,
            entry.clone(),
            self.signature,
            true,
            false,
        )) {
            Ok(_) => {
                let path = child_path(dir, name);
                let ino = self.reference(&path, &entry);
                self.touch_dir_times(dir);
                reply.entry(&TTL, &entry_to_attr(ino, &entry), 0);
            }
            Err(e) => {
                let msg = format!("{e:#}");
                log::error!("{op} {dir}/{name}: {msg}");
                if msg.contains("exist") {
                    reply.error(libc::EEXIST);
                } else {
                    reply.error(libc::EIO);
                }
            }
        }
    }

    /// Give `attrs`, of what `req` makes in `dir`, what the directory passes on.
    fn inherit_group(
        &mut self,
        req: &Request<'_>,
        dir: &str,
        attrs: &mut filer_pb::FuseAttributes,
    ) -> Result<(), i32> {
        if dir == "/" {
            return Ok(()); // see root_attr: never has the bit
        }
        let (parent, name) = split_path(dir);
        match self.rt.block_on(self.client.lookup_entry(parent, name)) {
            Ok(Some(entry)) => {
                let dir = entry.attributes.unwrap_or_default();
                pass_on_group(&dir, attrs, |gid| has_group(req.pid(), gid));
                Ok(())
            }
            Ok(None) => Err(libc::ENOENT),
            Err(e) => {
                log::error!("lookup of the directory {dir}: {e:#}");
                Err(libc::EIO)
            }
        }
    }

    /// Bump a directory's mtime and ctime to now (best-effort), after a child is
    /// added or removed — POSIX requires the containing directory's times to
    /// advance. Mirrors the Go mount's `touchDirMtimeCtime`.
    fn touch_dir_times(&mut self, dir: &str) {
        if dir == "/" {
            return; // the mount root has no parent entry to update
        }
        let (parent, name) = split_path(dir);
        let _ =
            self.rt.block_on(
                self.client
                    .change_entry(parent, name, self.signature, touch_times()),
            );
    }

    /// Attributes for an inode served from an open handle when the path is gone
    /// (unlinked-but-open): the handle's cached entry with `nlink` 0 and the
    /// handle's in-flight size. Returns None if no handle is open on `ino`.
    fn open_handle_attr(&self, ino: u64) -> Option<FileAttr> {
        let handles = self.file_handles.lock().unwrap();
        let h = handles.values().find(|h| h.ino == ino)?;
        let mut attr = entry_to_attr(ino, &h.entry);
        if let Some(w) = h.write.as_ref() {
            attr.size = w.stager.size();
            attr.blocks = attr.size.div_ceil(512);
        }
        attr.nlink = 0; // the last link is gone; the inode lives only via this fd
        Some(attr)
    }

    /// Attributes of `ino`, with the size an open handle has written up to: the
    /// kernel takes the size of any reply, and `entry` has it after the flush.
    fn inflight_attr(&self, ino: u64, entry: &filer_pb::Entry) -> FileAttr {
        let mut attr = entry_to_attr(ino, entry);
        let handles = self.file_handles.lock().unwrap();
        let mut sizes = handles
            .values()
            .filter(|h| h.ino == ino)
            .filter_map(|h| h.write.as_ref().map(|w| w.stager.size()));
        if let Some(size) = sizes.next() {
            attr.size = size;
            attr.blocks = size.div_ceil(512);
        }
        attr
    }

    /// Last-known entry for an inode no name points at any more: an open
    /// handle's, else a removed directory's retained one. Serves the metadata
    /// reads that stay legal on an unlinked-but-open descriptor.
    fn unlinked_entry(&self, ino: u64) -> Option<filer_pb::Entry> {
        let handles = self.file_handles.lock().unwrap();
        handles
            .values()
            .find(|h| h.ino == ino)
            .map(|h| h.entry.clone())
            .or_else(|| self.removed_dirs.get(&ino).cloned())
    }

    /// Load `ino`'s entry, mutate it via `f` (which returns an errno to fail
    /// with, or `0` to proceed), and persist it. `f` runs again on the entry as
    /// it is then when another client changed it. Used by the xattr writers.
    fn mutate_entry(
        &mut self,
        ino: u64,
        op: &str,
        f: &dyn Fn(&mut filer_pb::Entry) -> i32,
        reply: ReplyEmpty,
    ) {
        let Some(path) = self.ino_path(ino) else {
            // Unlinked but open: mutate the handles' entries — or a removed
            // directory's retained one — which is where the reads on this
            // descriptor are served from until release.
            let mut handles = self.file_handles.lock().unwrap();
            if let Some(h) = handles.values_mut().find(|h| h.ino == ino) {
                let errno = f(&mut h.entry);
                if errno != 0 {
                    reply.error(errno);
                    return;
                }
                let entry = h.entry.clone();
                // Install on every handle of the inode, as the named path
                // does, so no descriptor reads back a stale copy.
                for h in handles.values_mut().filter(|h| h.ino == ino) {
                    h.entry = entry.clone();
                }
                reply.ok();
                return;
            }
            drop(handles);
            let Some(entry) = self.removed_dirs.get_mut(&ino) else {
                reply.error(pathless_errno(&self.inodes.lock().unwrap(), ino));
                return;
            };
            let errno = f(entry);
            if errno != 0 {
                reply.error(errno);
            } else {
                reply.ok();
            }
            return;
        };
        let (dir, name) = split_path(&path);
        let mut client = self.client.clone();
        let changed = self
            .rt
            .block_on(client.change_entry(dir, name, self.signature, |entry| {
                if self.lost_name(ino, &path, entry) {
                    return Err(None);
                }
                match f(entry) {
                    0 => Ok(()),
                    errno => Err(Some(errno)),
                }
            }));
        match changed {
            Ok(EntryChange::Stored(entry, pos)) => {
                // Refresh any open handle's cached entry so a later flush doesn't
                // write back the pre-mutation copy and revert the change.
                for h in self.file_handles.lock().unwrap().values_mut() {
                    if child_path(&h.dir, &h.entry.name) == path {
                        h.entry = entry.clone();
                        h.stamp(pos);
                    }
                }
                reply.ok();
            }
            Ok(EntryChange::Refused(None)) => self.mutate_entry(ino, op, f, reply),
            Ok(EntryChange::Refused(Some(errno))) => reply.error(errno),
            Ok(EntryChange::Missing) => reply.error(libc::ENOENT),
            Ok(EntryChange::Contended) => reply.error(libc::EAGAIN),
            Err(e) => {
                log::error!("{op} {path}: {e:#}");
                reply.error(libc::EIO);
            }
        }
    }

    /// Shared unlink/rmdir: delete a child entry. `is_dir` selects rmdir
    /// semantics (non-recursive, keep data) vs unlink (delete data).
    fn remove(&mut self, parent: u64, name: &OsStr, is_dir: bool, reply: ReplyEmpty) {
        let Some(name) = name.to_str() else {
            reply.error(libc::EINVAL);
            return;
        };
        if name_too_long(name) {
            reply.error(libc::ENAMETOOLONG);
            return;
        }
        let Some(dir) = self.ino_path(parent) else {
            reply.error(libc::ENOENT);
            return;
        };
        // A directory the kernel still references (an open descriptor, most
        // likely) keeps receiving requests after this delete, and has no handle
        // to answer them from; fetch its entry now — the delete leaves nothing
        // to fetch — to retain below.
        let path = child_path(&dir, name);
        let keep_entry = if is_dir && {
            let inodes = self.inodes.lock().unwrap();
            inodes
                .get_inode(&path)
                .is_some_and(|i| inodes.nlookup(i) > 0)
        } {
            self.rt
                .block_on(self.client.lookup_entry(&dir, name))
                .ok()
                .flatten()
        } else {
            None
        };
        let delete_data = !is_dir;
        match self.rt.block_on(self.client.delete_entry(
            &dir,
            name,
            false,
            delete_data,
            self.signature,
        )) {
            Ok(()) => {
                let ino = self.inodes.lock().unwrap().get_inode(&path);
                // Drop just this name; a hard link's siblings keep the inode.
                self.inodes.lock().unwrap().remove_path(&path);
                // An open handle for the removed name must not flush onto a file
                // later created at the same path, and its write lock must not
                // block one either.
                orphan_handles(
                    &mut self.file_handles.lock().unwrap(),
                    &path,
                    EventPos::local(),
                    None,
                );
                if let Some(ino) = ino {
                    self.force_unlock_inode(ino);
                    if let Some(entry) = keep_entry {
                        self.removed_dirs.insert(ino, entry);
                    }
                }
                self.touch_dir_times(&dir);
                reply.ok()
            }
            Err(e) => {
                let msg = format!("{e:#}");
                log::error!("remove {dir}/{name}: {msg}");
                if msg.contains("not empty") || msg.contains("non-empty") {
                    reply.error(libc::ENOTEMPTY);
                } else {
                    reply.error(libc::EIO);
                }
            }
        }
    }

    /// Synthetic attributes for the root directory. The filer's root has no
    /// parent entry to `LookupDirectoryEntry`, so we present it ourselves.
    fn root_attr(&self) -> FileAttr {
        let now = SystemTime::now();
        FileAttr {
            ino: ROOT_INO,
            size: 0,
            blocks: 0,
            atime: now,
            mtime: now,
            ctime: now,
            crtime: now,
            kind: FileType::Directory,
            perm: 0o755,
            nlink: 2,
            uid: unsafe { libc::getuid() },
            gid: unsafe { libc::getgid() },
            rdev: 0,
            blksize: BLKSIZE,
            flags: 0,
        }
    }
}

/// Build a Unix `SystemTime` from a (seconds, nanoseconds) pair.
fn to_systemtime(sec: i64, nsec: i32) -> SystemTime {
    let nsec = nsec.clamp(0, 999_999_999) as u32;
    if sec >= 0 {
        UNIX_EPOCH + Duration::new(sec as u64, nsec)
    } else {
        UNIX_EPOCH - Duration::from_secs((-sec) as u64)
    }
}

fn filetype_from_linux(t: u32) -> FileType {
    match t {
        mode::S_IFDIR => FileType::Directory,
        mode::S_IFLNK => FileType::Symlink,
        mode::S_IFIFO => FileType::NamedPipe,
        mode::S_IFSOCK => FileType::Socket,
        mode::S_IFBLK => FileType::BlockDevice,
        mode::S_IFCHR => FileType::CharDevice,
        _ => FileType::RegularFile,
    }
}

/// FUSE file type of a filer entry.
fn entry_filetype(entry: &filer_pb::Entry) -> FileType {
    if entry.is_directory {
        FileType::Directory
    } else {
        let fm = entry.attributes.as_ref().map_or(0, |a| a.file_mode);
        filetype_from_linux(mode::go_type_to_linux(fm))
    }
}

/// POSIX `NAME_MAX`: a single path component may be at most this many bytes
/// (also what `statfs` reports as `namelen`). Over-long names get ENAMETOOLONG.
const NAME_MAX: usize = 255;

/// True if `name` exceeds `NAME_MAX` and the op should fail with ENAMETOOLONG
/// (matching the Go mount's `checkName`), rather than falling through to ENOENT.
fn name_too_long(name: &str) -> bool {
    name.len() > NAME_MAX
}

/// Errno for an inode-addressed op on an inode with no name here. While the
/// kernel still holds the inode, a rename replaced or removed its name after
/// the kernel resolved it: ESTALE makes the Linux VFS redo the path walk and
/// reach the current entry (as the Go mount does), where ENOENT would fail the
/// call although the name exists. FUSE on other platforms has no such retry.
fn pathless_errno(inodes: &InodeMap, ino: u64) -> i32 {
    if cfg!(target_os = "linux") && inodes.nlookup(ino) > 0 {
        libc::ESTALE
    } else {
        libc::ENOENT
    }
}

/// The readdir result for `entry` at `path`.
fn dir_entry(map: &InodeMap, path: &str, entry: &filer_pb::Entry) -> DirEntry {
    let (file, is_link) = (shown_inode(path, entry), !entry.hard_link_id.is_empty());
    let ino = map.ino_for(path, file, is_link);
    DirEntry {
        ino,
        kind: entry_filetype(entry),
        name: entry.name.clone(),
        attr: entry_to_attr(ino, entry),
        file,
        is_link,
    }
}

/// Attributes for listed entry `d` at `path`, numbered against the inode map as
/// it is now: a forget or lookup since the page was fetched can change which
/// inode the name gets.
fn listed_attr(map: &InodeMap, path: &str, d: &DirEntry) -> FileAttr {
    FileAttr {
        ino: map.ino_for(path, d.file, d.is_link),
        ..d.attr
    }
}

/// Convert a filer `Entry` into FUSE attributes for inode `ino`.
fn entry_to_attr(ino: u64, entry: &filer_pb::Entry) -> FileAttr {
    let a = entry.attributes.clone().unwrap_or_default();
    let fm = a.file_mode;

    let kind = if entry.is_directory {
        FileType::Directory
    } else {
        filetype_from_linux(mode::go_type_to_linux(fm))
    };

    // POSIX: a symlink's size is the length of its target.
    let size = if kind == FileType::Symlink {
        a.symlink_target.len() as u64
    } else {
        a.file_size
    };
    let nlink = if entry.is_directory {
        2
    } else {
        (entry.hard_link_counter.max(1)) as u32
    };

    FileAttr {
        ino,
        size,
        blocks: size.div_ceil(512),
        atime: to_systemtime(a.atime, a.atime_ns),
        mtime: to_systemtime(a.mtime, a.mtime_ns),
        ctime: to_systemtime(a.ctime, a.ctime_ns),
        crtime: to_systemtime(a.crtime, a.crtime_ns),
        kind,
        perm: (fm & mode::PERM_MASK) as u16,
        nlink,
        uid: a.uid,
        gid: a.gid,
        rdev: a.rdev,
        blksize: BLKSIZE,
        flags: 0,
    }
}

/// A minimal directory `FileAttr` for the synthetic "." and ".." entries a
/// `readdirplus` reply must carry (the kernel already holds these inodes).
fn dir_stub_attr(ino: u64) -> FileAttr {
    let now = SystemTime::now();
    FileAttr {
        ino,
        size: 0,
        blocks: 0,
        atime: now,
        mtime: now,
        ctime: now,
        crtime: now,
        kind: FileType::Directory,
        perm: 0o755,
        nlink: 2,
        uid: unsafe { libc::getuid() },
        gid: unsafe { libc::getgid() },
        rdev: 0,
        blksize: BLKSIZE,
        flags: 0,
    }
}

fn systemtime_to_unix(st: SystemTime) -> (i64, i32) {
    match st.duration_since(UNIX_EPOCH) {
        Ok(d) => (d.as_secs() as i64, d.subsec_nanos() as i32),
        Err(e) => (-(e.duration().as_secs() as i64), 0),
    }
}

fn timeornow_to_unix(t: TimeOrNow) -> (i64, i32) {
    match t {
        TimeOrNow::Now => now_unix(),
        TimeOrNow::SpecificTime(st) => systemtime_to_unix(st),
    }
}

/// A directory with the set-group-ID bit passes on its group, and the bit to a
/// directory; the kernel leaves that to a FUSE file system. A program of a caller
/// outside that group loses the bit, which Linux sees to only since 6.0. Linux lets
/// one with CAP_FSETID keep it, but not here: /proc shows a capability also if it
/// only counts in the user namespace of the caller.
fn pass_on_group(
    dir: &filer_pb::FuseAttributes,
    attrs: &mut filer_pb::FuseAttributes,
    has_group: impl FnOnce(u32) -> bool,
) {
    if dir.file_mode & 0o2000 == 0 {
        return;
    }
    if mode::is_dir(attrs.file_mode) {
        attrs.file_mode |= 0o2000;
    } else if attrs.file_mode & 0o2010 == 0o2010
        && attrs.uid != 0
        && attrs.gid != dir.gid
        && !has_group(dir.gid)
    {
        attrs.file_mode &= !0o2000;
    }
    attrs.gid = dir.gid;
}

/// True if `gid` is a supplementary group of `pid`, false if that is not known.
fn has_group(pid: u32, gid: u32) -> bool {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap_or_default();
    let groups = status.lines().find_map(|l| l.strip_prefix("Groups:"));
    groups.is_some_and(|g| g.split_whitespace().any(|g| g.parse() == Ok(gid)))
}

/// Apply a setattr request's changes to an entry: permission bits, ownership,
/// times, and size, with the POSIX side effects — a non-root chown clears
/// setuid/setgid, a truncate bumps mtime, any change bumps ctime.
#[allow(clippy::too_many_arguments)]
fn apply_setattr(
    entry: &mut filer_pb::Entry,
    req_uid: u32,
    mode: Option<u32>,
    uid: Option<u32>,
    gid: Option<u32>,
    size: Option<u64>,
    atime: Option<TimeOrNow>,
    mtime: Option<TimeOrNow>,
    ctime: Option<SystemTime>,
) {
    {
        let a = entry.attributes.get_or_insert_with(Default::default);
        if let Some(m) = mode {
            // Replace only the permission bits; keep the Go type bits.
            a.file_mode = (a.file_mode & !mode::PERM_MASK) | (m & mode::PERM_MASK);
        }
        if let Some(u) = uid {
            a.uid = u;
        }
        if let Some(g) = gid {
            a.gid = g;
        }
        // POSIX: a chown(2) by a non-root caller clears the set-user-ID and
        // set-group-ID bits.
        if (uid.is_some() || gid.is_some()) && req_uid != 0 {
            a.file_mode &= !0o6000;
        }
        if let Some(t) = atime {
            let (s, n) = timeornow_to_unix(t);
            a.atime = s;
            a.atime_ns = n;
        }
        if let Some(t) = mtime {
            let (s, n) = timeornow_to_unix(t);
            a.mtime = s;
            a.mtime_ns = n;
        }
        if let Some(t) = ctime {
            let (s, n) = systemtime_to_unix(t);
            a.ctime = s;
            a.ctime_ns = n;
        }
    }
    if let Some(new_size) = size {
        truncate_entry(entry, new_size);
        // POSIX: a successful truncate bumps mtime; FUSE doesn't pass it on a
        // size-only change, so stamp it here.
        if mtime.is_none() {
            let (sec, nsec) = now_unix();
            let a = entry.attributes.get_or_insert_with(Default::default);
            a.mtime = sec;
            a.mtime_ns = nsec;
        }
    }
    // POSIX: any successful metadata change (chmod/chown/utimes/truncate)
    // bumps ctime; stamp it now unless the caller supplied one explicitly.
    if ctime.is_none() {
        let (sec, nsec) = now_unix();
        let a = entry.attributes.get_or_insert_with(Default::default);
        a.ctime = sec;
        a.ctime_ns = nsec;
    }
}

/// Truncate (or sparse-extend) an entry to `new_size` by trimming its chunk
/// list and inline content. Growing leaves a zero-filled gap (read as zeros).
fn truncate_entry(entry: &mut filer_pb::Entry, new_size: u64) {
    let ns = new_size as i64;
    let mut kept = Vec::new();
    for mut c in std::mem::take(&mut entry.chunks) {
        if c.offset >= ns {
            continue; // entirely beyond the new end
        }
        if c.offset + c.size as i64 > ns {
            c.size = (ns - c.offset) as u64; // crosses the boundary: trim
        }
        kept.push(c);
    }
    entry.chunks = kept;
    if entry.content.len() as u64 > new_size {
        entry.content.truncate(new_size as usize);
    }
    if let Some(a) = entry.attributes.as_mut() {
        a.file_size = new_size;
    }
}

impl Filesystem for SeaweedFs {
    fn init(&mut self, _req: &Request<'_>, config: &mut KernelConfig) -> Result<(), libc::c_int> {
        // Match the kernel module's data-plane tuning so the comparison is
        // apples-to-apples: a 1 MiB read-ahead window and 1 MiB max write,
        // rather than fuser's smaller defaults (~128 KiB).
        let _ = config.set_max_readahead(1024 * 1024);
        let _ = config.set_max_write(1024 * 1024);
        // Match the Go client / kernel module's kernel-side caching:
        // - AUTO_INVAL_DATA: the kernel drops cached pages when a file's
        //   mtime/size changes, which makes FOPEN_KEEP_CACHE (set per open)
        //   coherence-safe — warm re-reads then hit the page cache instead of
        //   re-fetching every chunk over the network.
        // - DO_READDIRPLUS: readdir carries attrs, priming the attr cache so a
        //   following `ls -l`/`stat` issues no per-entry getattr upcall.
        // - PARALLEL_DIROPS: let the kernel issue concurrent lookups/readdir.
        // Added individually so one unsupported cap doesn't drop the others.
        // (FUSE_MAX_PAGES is auto-negotiated by fuser at abi-7-28+, so the 1 MiB
        // max_write above is honored rather than clamped to 128 KiB.)
        for (cap, name) in [
            (FUSE_AUTO_INVAL_DATA, "auto_inval_data"),
            (FUSE_DO_READDIRPLUS, "readdirplus"),
            (FUSE_PARALLEL_DIROPS, "parallel_dirops"),
        ] {
            if config.add_capabilities(cap).is_err() {
                log::warn!("kernel lacks FUSE capability {name}; caching/listing reduced");
            }
        }
        log::info!(
            "seaweedfs mounted (filer={}, cluster_id={:?}, cipher={})",
            self.client.addr(),
            self.config.cluster_id,
            self.config.cipher,
        );
        Ok(())
    }

    fn forget(&mut self, _req: &Request<'_>, ino: u64, nlookup: u64) {
        if self.inodes.lock().unwrap().forget(ino, nlookup) {
            self.removed_dirs.remove(&ino);
        }
    }

    fn lookup(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEntry) {
        let Some(name) = name.to_str() else {
            reply.error(libc::EINVAL);
            return;
        };
        if name_too_long(name) {
            reply.error(libc::ENAMETOOLONG);
            return;
        }
        let Some(dir) = self.ino_path(parent) else {
            log::warn!("lookup: unknown parent inode {parent}");
            reply.error(libc::ENOENT);
            return;
        };

        match self.rt.block_on(self.client.lookup_entry(&dir, name)) {
            Ok(Some(entry)) => {
                let path = child_path(&dir, name);
                let ino = self.reference(&path, &entry);
                reply.entry(&TTL, &entry_to_attr(ino, &entry), 0);
            }
            Ok(None) => reply.error(libc::ENOENT),
            Err(e) => {
                log::error!("lookup {dir}/{name}: {e:#}");
                reply.error(libc::EIO);
            }
        }
    }

    fn getattr(&mut self, req: &Request<'_>, ino: u64, fh: Option<u64>, reply: ReplyAttr) {
        if ino == ROOT_INO {
            reply.attr(&TTL, &self.root_attr());
            return;
        }
        let Some(path) = self.ino_path(ino) else {
            // Path gone (e.g. unlinked) but the inode may still be open: serve
            // from its handle, or a removed directory's retained entry, with
            // nlink 0.
            let attr = self.open_handle_attr(ino).or_else(|| {
                self.removed_dirs.get(&ino).map(|entry| {
                    let mut attr = entry_to_attr(ino, entry);
                    attr.nlink = 0;
                    attr
                })
            });
            if let Some(attr) = attr {
                reply.attr(&TTL, &attr);
            } else {
                reply.error(pathless_errno(&self.inodes.lock().unwrap(), ino));
            }
            return;
        };
        let (dir, name) = split_path(&path);

        match self.rt.block_on(self.client.lookup_entry(dir, name)) {
            Ok(Some(entry)) if self.lost_name(ino, &path, &entry) => {
                self.getattr(req, ino, fh, reply);
            }
            Ok(Some(entry)) => reply.attr(&TTL, &self.inflight_attr(ino, &entry)),
            Ok(None) => match self.open_handle_attr(ino) {
                Some(attr) => reply.attr(&TTL, &attr),
                None => reply.error(libc::ENOENT),
            },
            Err(e) => {
                log::error!("getattr {path}: {e:#}");
                reply.error(libc::EIO);
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn setattr(
        &mut self,
        req: &Request<'_>,
        ino: u64,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        atime: Option<TimeOrNow>,
        mtime: Option<TimeOrNow>,
        ctime: Option<SystemTime>,
        fh: Option<u64>,
        crtime: Option<SystemTime>,
        chgtime: Option<SystemTime>,
        bkuptime: Option<SystemTime>,
        flags: Option<u32>,
        reply: ReplyAttr,
    ) {
        if ino == ROOT_INO {
            reply.attr(&TTL, &self.root_attr());
            return;
        }
        let Some(path) = self.ino_path(ino) else {
            // Path gone but the inode may still be open (unlinked, or a rename
            // overwrote the name): the handles' entries — or a removed
            // directory's retained one — are all there is to change, and all a
            // later fstat reads.
            let mut handles = self.file_handles.lock().unwrap();
            let updated = handles.values_mut().find(|h| h.ino == ino).map(|h| {
                apply_setattr(
                    &mut h.entry,
                    req.uid(),
                    mode,
                    uid,
                    gid,
                    size,
                    atime,
                    mtime,
                    ctime,
                );
                h.entry.clone()
            });
            if let Some(entry) = updated {
                // Every handle on the inode serves reads from its own cached
                // entry; install the change on all of them, as the named path
                // does.
                for h in handles.values_mut().filter(|h| h.ino == ino) {
                    h.entry = entry.clone();
                    if let (Some(w), Some(ns)) = (h.write.as_mut(), size) {
                        w.truncate(ns);
                        h.dirty = true;
                    }
                }
                let mut attr = entry_to_attr(ino, &entry);
                attr.nlink = 0;
                reply.attr(&TTL, &attr);
                return;
            }
            drop(handles);
            let Some(entry) = self.removed_dirs.get_mut(&ino) else {
                reply.error(pathless_errno(&self.inodes.lock().unwrap(), ino));
                return;
            };
            apply_setattr(entry, req.uid(), mode, uid, gid, size, atime, mtime, ctime);
            let mut attr = entry_to_attr(ino, entry);
            attr.nlink = 0;
            reply.attr(&TTL, &attr);
            return;
        };
        let (dir, name) = split_path(&path);
        let mut client = self.client.clone();
        let mut read = filer_pb::Entry::default();
        let changed = self
            .rt
            .block_on(client.change_entry(dir, name, self.signature, |entry| {
                if self.lost_name(ino, &path, entry) {
                    return Err(());
                }
                if size.is_some() {
                    read = entry.clone();
                }
                apply_setattr(entry, req.uid(), mode, uid, gid, size, atime, mtime, ctime);
                Ok(())
            }));

        match changed {
            Ok(EntryChange::Stored(entry, pos)) => {
                // Refresh any open handles for this path so the change isn't
                // reverted: a not-yet-written handle would otherwise seed its
                // write buffer from the stale entry (resurrecting truncated
                // content), and a dirty handle's flush would write back stale
                // attributes (mode/uid/gid/times) over this update.
                for h in self.file_handles.lock().unwrap().values_mut() {
                    if child_path(&h.dir, &h.entry.name) == path {
                        if let (Some(w), Some(ns)) = (h.write.as_mut(), size) {
                            w.resized(ns, &read, &entry);
                            h.dirty = true;
                        }
                        if let (Some(w), Some(_)) = (h.write.as_mut(), mtime) {
                            w.mtime_set = true;
                        }
                        h.entry = entry.clone();
                        h.stamp(pos);
                    }
                }
                reply.attr(&TTL, &self.inflight_attr(ino, &entry))
            }
            Ok(EntryChange::Refused(())) => self.setattr(
                req, ino, mode, uid, gid, size, atime, mtime, ctime, fh, crtime, chgtime, bkuptime,
                flags, reply,
            ),
            Ok(EntryChange::Missing) => reply.error(libc::ENOENT),
            Ok(EntryChange::Contended) => reply.error(libc::EAGAIN),
            Err(e) => {
                log::error!("setattr {path}: {e:#}");
                reply.error(libc::EIO);
            }
        }
    }

    fn mkdir(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        reply: ReplyEntry,
    ) {
        let Some(name) = name.to_str() else {
            reply.error(libc::EINVAL);
            return;
        };
        if name_too_long(name) {
            reply.error(libc::ENAMETOOLONG);
            return;
        }
        let Some(dir) = self.ino_path(parent) else {
            reply.error(libc::ENOENT);
            return;
        };

        let (sec, nsec) = now_unix();
        let perm = mode & !umask & mode::PERM_MASK;
        let mut attrs = filer_pb::FuseAttributes {
            inode: new_inode(&child_path(&dir, name), now_ns()),
            file_mode: mode::GO_MODE_DIR | perm,
            uid: req.uid(),
            gid: req.gid(),
            mtime: sec,
            mtime_ns: nsec,
            crtime: sec,
            crtime_ns: nsec,
            ctime: sec,
            ctime_ns: nsec,
            atime: sec,
            atime_ns: nsec,
            ..Default::default()
        };
        if let Err(errno) = self.inherit_group(req, &dir, &mut attrs) {
            reply.error(errno);
            return;
        }
        let entry = filer_pb::Entry {
            name: name.to_string(),
            is_directory: true,
            attributes: Some(attrs),
            ..Default::default()
        };

        match self.rt.block_on(self.client.create_entry(
            &dir,
            entry.clone(),
            self.signature,
            true,
            false,
        )) {
            Ok(_) => {
                let path = child_path(&dir, name);
                let ino = self.reference(&path, &entry);
                self.touch_dir_times(&dir);
                reply.entry(&TTL, &entry_to_attr(ino, &entry), 0);
            }
            Err(e) => {
                log::error!("mkdir {dir}/{name}: {e:#}");
                reply.error(libc::EIO);
            }
        }
    }

    fn symlink(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        link_name: &OsStr,
        target: &Path,
        reply: ReplyEntry,
    ) {
        let (Some(name), Some(target)) = (link_name.to_str(), target.to_str()) else {
            reply.error(libc::EINVAL);
            return;
        };
        if name_too_long(name) {
            reply.error(libc::ENAMETOOLONG);
            return;
        }
        let Some(dir) = self.ino_path(parent) else {
            reply.error(libc::ENOENT);
            return;
        };
        let (sec, nsec) = now_unix();
        let mut attrs = filer_pb::FuseAttributes {
            // A symlink is a regular entry whose mode carries the symlink bit and
            // whose target lives in `symlink_target` (perms are always 0777).
            file_mode: mode::GO_MODE_SYMLINK | 0o777,
            uid: req.uid(),
            gid: req.gid(),
            symlink_target: target.to_string(),
            mtime: sec,
            mtime_ns: nsec,
            crtime: sec,
            crtime_ns: nsec,
            ctime: sec,
            ctime_ns: nsec,
            atime: sec,
            atime_ns: nsec,
            ..Default::default()
        };
        if let Err(errno) = self.inherit_group(req, &dir, &mut attrs) {
            reply.error(errno);
            return;
        }
        self.create_special(&dir, name, attrs, "symlink", reply);
    }

    fn readlink(&mut self, _req: &Request<'_>, ino: u64, reply: ReplyData) {
        let Some(path) = self.ino_path(ino) else {
            reply.error(libc::ENOENT);
            return;
        };
        let (dir, name) = split_path(&path);
        match self.rt.block_on(self.client.lookup_entry(dir, name)) {
            Ok(Some(entry)) => {
                let target = entry
                    .attributes
                    .map(|a| a.symlink_target)
                    .unwrap_or_default();
                if target.is_empty() {
                    reply.error(libc::EINVAL); // not a symlink
                } else {
                    reply.data(target.as_bytes());
                }
            }
            Ok(None) => reply.error(libc::ENOENT),
            Err(e) => {
                log::error!("readlink {path}: {e:#}");
                reply.error(libc::EIO);
            }
        }
    }

    fn mknod(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        rdev: u32,
        reply: ReplyEntry,
    ) {
        let Some(name) = name.to_str() else {
            reply.error(libc::EINVAL);
            return;
        };
        if name_too_long(name) {
            reply.error(libc::ENAMETOOLONG);
            return;
        }
        let Some(dir) = self.ino_path(parent) else {
            reply.error(libc::ENOENT);
            return;
        };
        let (sec, nsec) = now_unix();
        let mut attrs = filer_pb::FuseAttributes {
            // `mode` carries the type bits (fifo/socket/dev/regular) plus perms;
            // umask only clears perms. rdev applies to device nodes.
            file_mode: mode::linux_mode_to_go(mode & !umask),
            rdev,
            uid: req.uid(),
            gid: req.gid(),
            mtime: sec,
            mtime_ns: nsec,
            crtime: sec,
            crtime_ns: nsec,
            ctime: sec,
            ctime_ns: nsec,
            atime: sec,
            atime_ns: nsec,
            ..Default::default()
        };
        if let Err(errno) = self.inherit_group(req, &dir, &mut attrs) {
            reply.error(errno);
            return;
        }
        self.create_special(&dir, name, attrs, "mknod", reply);
    }

    fn statfs(&mut self, _req: &Request<'_>, _ino: u64, reply: ReplyStatfs) {
        match self.rt.block_on(self.client.statistics(
            &self.config.replication,
            &self.config.collection,
            "",
        )) {
            Ok(s) => {
                let frsize = BLKSIZE as u64;
                let blocks = s.total_size / frsize;
                let used = s.used_size / frsize;
                let free = blocks.saturating_sub(used);
                // namelen 255; free-inode count is unknown, so report `free`.
                reply.statfs(
                    blocks,
                    free,
                    free,
                    s.file_count,
                    free,
                    BLKSIZE,
                    255,
                    BLKSIZE,
                );
            }
            Err(e) => {
                log::error!("statfs: {e:#}");
                reply.error(libc::EIO);
            }
        }
    }

    fn getxattr(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        name: &OsStr,
        size: u32,
        reply: ReplyXattr,
    ) {
        let Some(name) = name.to_str() else {
            reply.error(libc::EINVAL);
            return;
        };
        let key = format!("{XATTR_PREFIX}{name}");
        let entry = if let Some(path) = self.ino_path(ino) {
            let (dir, fname) = split_path(&path);
            match self.rt.block_on(self.client.lookup_entry(dir, fname)) {
                Ok(Some(entry)) => entry,
                Ok(None) => {
                    reply.error(libc::ENOENT);
                    return;
                }
                Err(e) => {
                    log::error!("getxattr {path}: {e:#}");
                    reply.error(libc::EIO);
                    return;
                }
            }
        } else if let Some(entry) = self.unlinked_entry(ino) {
            entry
        } else {
            reply.error(pathless_errno(&self.inodes.lock().unwrap(), ino));
            return;
        };
        match entry.extended.get(&key) {
            None => reply.error(libc::ENODATA),
            Some(value) if size == 0 => reply.size(value.len() as u32),
            Some(value) if (size as usize) < value.len() => reply.error(libc::ERANGE),
            Some(value) => reply.data(value),
        }
    }

    fn listxattr(&mut self, _req: &Request<'_>, ino: u64, size: u32, reply: ReplyXattr) {
        let entry = if let Some(path) = self.ino_path(ino) {
            let (dir, fname) = split_path(&path);
            match self.rt.block_on(self.client.lookup_entry(dir, fname)) {
                Ok(Some(entry)) => entry,
                Ok(None) => {
                    reply.error(libc::ENOENT);
                    return;
                }
                Err(e) => {
                    log::error!("listxattr {path}: {e:#}");
                    reply.error(libc::EIO);
                    return;
                }
            }
        } else if let Some(entry) = self.unlinked_entry(ino) {
            entry
        } else {
            reply.error(pathless_errno(&self.inodes.lock().unwrap(), ino));
            return;
        };
        // A NUL-terminated name per attribute, prefix stripped.
        let mut buf = Vec::new();
        for k in entry.extended.keys() {
            if let Some(n) = k.strip_prefix(XATTR_PREFIX) {
                buf.extend_from_slice(n.as_bytes());
                buf.push(0);
            }
        }
        if size == 0 {
            reply.size(buf.len() as u32);
        } else if (size as usize) < buf.len() {
            reply.error(libc::ERANGE);
        } else {
            reply.data(&buf);
        }
    }

    fn setxattr(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        name: &OsStr,
        value: &[u8],
        flags: i32,
        _position: u32,
        reply: ReplyEmpty,
    ) {
        let Some(name) = name.to_str() else {
            reply.error(libc::EINVAL);
            return;
        };
        let key = format!("{XATTR_PREFIX}{name}");
        self.mutate_entry(
            ino,
            "setxattr",
            &|entry| {
                let exists = entry.extended.contains_key(&key);
                if flags == libc::XATTR_CREATE && exists {
                    return libc::EEXIST;
                }
                if flags == libc::XATTR_REPLACE && !exists {
                    return libc::ENODATA;
                }
                entry.extended.insert(key.clone(), value.to_vec());
                0
            },
            reply,
        );
    }

    fn removexattr(&mut self, _req: &Request<'_>, ino: u64, name: &OsStr, reply: ReplyEmpty) {
        let Some(name) = name.to_str() else {
            reply.error(libc::EINVAL);
            return;
        };
        let key = format!("{XATTR_PREFIX}{name}");
        self.mutate_entry(
            ino,
            "removexattr",
            &|entry| {
                if entry.extended.remove(&key).is_none() {
                    libc::ENODATA
                } else {
                    0
                }
            },
            reply,
        );
    }

    fn unlink(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        self.remove(parent, name, false, reply);
    }

    fn rmdir(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        self.remove(parent, name, true, reply);
    }

    fn rename(
        &mut self,
        _req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        newparent: u64,
        newname: &OsStr,
        flags: u32,
        reply: ReplyEmpty,
    ) {
        // Only a plain rename; RENAME_EXCHANGE/RENAME_NOREPLACE are unsupported.
        if flags != 0 {
            reply.error(libc::ENOSYS);
            return;
        }
        let (Some(name), Some(newname)) = (name.to_str(), newname.to_str()) else {
            reply.error(libc::EINVAL);
            return;
        };
        if name_too_long(name) || name_too_long(newname) {
            reply.error(libc::ENAMETOOLONG);
            return;
        }
        let (Some(old_dir), Some(new_dir)) = (self.ino_path(parent), self.ino_path(newparent))
        else {
            reply.error(libc::ENOENT);
            return;
        };
        let old_path = child_path(&old_dir, name);
        let new_path = child_path(&new_dir, newname);
        if self.crosses_buckets(&old_dir, &new_dir) {
            reply.error(libc::EXDEV);
            return;
        }

        match self.rt.block_on(self.client.rename(
            &old_dir,
            name,
            &new_dir,
            newname,
            self.signature,
        )) {
            Ok(()) => {
                // The file keeps its inode; the map just re-keys old -> new.
                let (source_inode, target_inode) =
                    self.inodes.lock().unwrap().move_path(&old_path, &new_path);
                // If the rename replaced an existing target, an open handle for
                // that target must not flush onto the file just moved into place,
                // and the target's write lock (on the now-reused path) must go so
                // the source can take it.
                if let Some(ti) = target_inode {
                    orphan_handles(
                        &mut self.file_handles.lock().unwrap(),
                        &new_path,
                        EventPos::local(),
                        None,
                    );
                    self.force_unlock_inode(ti);
                }
                retarget_handles(
                    &mut self.file_handles.lock().unwrap(),
                    &old_path,
                    &new_path,
                    EventPos::local(),
                    None,
                );
                // Carry the renamed file's write lock to its new path.
                if let Some(si) = source_inode {
                    self.migrate_lock(si, &new_path);
                }
                // Both directories changed (an entry left old_dir, entered new_dir).
                self.touch_dir_times(&old_dir);
                if new_dir != old_dir {
                    self.touch_dir_times(&new_dir);
                }
                reply.ok();
            }
            Err(e) => {
                let msg = format!("{e:#}");
                log::error!("rename {old_path} -> {new_path}: {msg}");
                if msg.contains("not found") {
                    reply.error(libc::ENOENT);
                } else if msg.contains("not empty") || msg.contains("non-empty") {
                    reply.error(libc::ENOTEMPTY);
                } else if msg.contains("not directory") {
                    reply.error(libc::ENOTDIR);
                } else {
                    reply.error(libc::EIO);
                }
            }
        }
    }

    fn link(
        &mut self,
        req: &Request<'_>,
        ino: u64,
        newparent: u64,
        new_name: &OsStr,
        reply: ReplyEntry,
    ) {
        let Some(newname) = new_name.to_str() else {
            reply.error(libc::EINVAL);
            return;
        };
        if name_too_long(newname) {
            reply.error(libc::ENAMETOOLONG);
            return;
        }
        let (Some(src_path), Some(new_parent)) = (self.ino_path(ino), self.ino_path(newparent))
        else {
            reply.error(libc::ENOENT);
            return;
        };
        let (src_dir, src_name) = split_path(&src_path);

        let entry = match self
            .rt
            .block_on(self.client.lookup_entry(src_dir, src_name))
        {
            Ok(Some(e)) => e,
            Ok(None) => {
                reply.error(libc::ENOENT);
                return;
            }
            Err(e) => {
                log::error!("link lookup {src_path}: {e:#}");
                reply.error(libc::EIO);
                return;
            }
        };
        if entry.is_directory {
            reply.error(libc::EPERM); // hard links to directories are not allowed
            return;
        }
        if self.lost_name(ino, &src_path, &entry) {
            self.link(req, ino, newparent, new_name, reply);
            return;
        }
        if self.crosses_buckets(src_dir, &new_parent) {
            reply.error(libc::EXDEV);
            return;
        }

        let new_path = child_path(&new_parent, newname);
        let expected_inode = entry.attributes.as_ref().map_or(0, |a| a.inode);
        if let Err(e) = self.rt.block_on(self.client.hard_link(
            src_dir,
            src_name,
            &new_parent,
            newname,
            self.signature,
            expected_inode,
        )) {
            let msg = format!("{e:#}");
            reply.error(if msg.contains("stale inode") {
                libc::ESTALE
            } else if msg.contains("already exists") {
                libc::EEXIST
            } else {
                log::error!("link {src_path} -> {new_path}: {msg}");
                libc::EIO
            });
            return;
        }
        let linked = self
            .rt
            .block_on(self.client.lookup_entry(&new_parent, newname));
        let linked = linked.ok().flatten().unwrap_or_else(|| filer_pb::Entry {
            hard_link_counter: entry.hard_link_counter.max(1) + 1,
            ..entry
        });

        // Refresh any open handle of the file so a later flush keeps the new
        // hard-link metadata instead of reverting it from a stale cached entry.
        // Only these two fields are taken: the handle's own chunks and size are
        // its live write state, which the entry read above does not describe.
        if !linked.hard_link_id.is_empty() {
            for h in self.file_handles.lock().unwrap().values_mut() {
                if h.ino == ino {
                    h.entry.hard_link_id = linked.hard_link_id.clone();
                    h.entry.hard_link_counter = linked.hard_link_counter;
                }
            }
        }

        // The new name joins the source's inode.
        let file = shown_inode(&new_path, &linked);
        self.inodes.lock().unwrap().reference(ino, &new_path, file);
        self.touch_dir_times(&new_parent);
        reply.entry(&TTL, &entry_to_attr(ino, &linked), 0);
    }

    fn opendir(&mut self, _req: &Request<'_>, ino: u64, _flags: i32, reply: ReplyOpen) {
        if self.ino_path(ino).is_none() {
            log::warn!("opendir: unknown inode {ino}");
            reply.error(libc::ENOENT);
            return;
        }

        // No listing here: the handle starts empty and readdir pages it in. A
        // directory of any size opens in constant time and constant memory.
        // Only the inode is captured; the path is resolved per request so a
        // rename mid-listing retargets rather than stranding the stream.
        let fh = self.next_fh;
        self.next_fh += 1;
        self.dir_handles.insert(fh, DirStream::new(ino));
        reply.opened(fh, 0);
    }

    fn readdir(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        fh: u64,
        offset: i64,
        mut reply: ReplyDirectory,
    ) {
        if offset < 0 {
            reply.error(libc::EINVAL);
            return;
        }
        let dotdot_ino = match self.ino_path(ino) {
            Some(p) => self.parent_ino(&p),
            None => ino,
        };
        if !self.dir_handles.contains_key(&fh) {
            log::warn!("readdir: unknown handle {fh} (ino {ino})");
            reply.error(libc::EBADF);
            return;
        }

        // "." and ".." come first (cookies 0 and 1), then the listing. The cookie
        // is always the offset to resume *after* the entry it is attached to.
        let mut next = offset;
        while next < 2 {
            let (e_ino, name) = match next {
                0 => (ino, "."),
                _ => (dotdot_ino, ".."),
            };
            if reply.add(e_ino, next + 1, FileType::Directory, name) {
                reply.ok(); // kernel buffer full; it will re-call from `next`
                return;
            }
            next += 1;
        }
        // Serve out the page in hand, then page forward and continue, so memory
        // stays at one page however far the kernel reads.
        loop {
            let from = match self.seek_dir_page(fh, (next - 2) as usize) {
                Ok(from) => from,
                Err(e) => {
                    reply.error(e);
                    return;
                }
            };
            let Some(s) = self.dir_handles.get(&fh) else {
                reply.error(libc::EBADF);
                return;
            };
            if from >= s.entries.len() {
                break; // end of the directory
            }
            let mut full = false;
            for d in &s.entries[from..] {
                if reply.add(d.ino, next + 1, d.kind, &d.name) {
                    full = true;
                    break;
                }
                next += 1;
            }
            if full {
                break;
            }
        }
        reply.ok();
    }

    fn readdirplus(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        fh: u64,
        offset: i64,
        mut reply: ReplyDirectoryPlus,
    ) {
        if offset < 0 {
            reply.error(libc::EINVAL);
            return;
        }
        let dotdot_ino = match self.ino_path(ino) {
            Some(p) => self.parent_ino(&p),
            None => ino,
        };
        if !self.dir_handles.contains_key(&fh) {
            log::warn!("readdirplus: unknown handle {fh} (ino {ino})");
            reply.error(libc::EBADF);
            return;
        }

        // Each entry carries its attrs + a TTL, priming the kernel's dcache and
        // attr cache so a following `ls -l`/`stat` needs no per-entry
        // lookup/getattr upcall.
        let mut next = offset;
        while next < 2 {
            let (e_ino, name) = match next {
                0 => (ino, "."),
                _ => (dotdot_ino, ".."),
            };
            if reply.add(e_ino, next + 1, name, &TTL, &dir_stub_attr(e_ino), 0) {
                reply.ok(); // kernel buffer full; it will re-call from `next`
                return;
            }
            next += 1;
        }
        loop {
            let from = match self.seek_dir_page(fh, (next - 2) as usize) {
                Ok(from) => from,
                Err(e) => {
                    reply.error(e);
                    return;
                }
            };
            let Some(s) = self.dir_handles.get(&fh) else {
                reply.error(libc::EBADF);
                return;
            };
            if from >= s.entries.len() {
                break; // end of the directory
            }
            // Children we hand back become referenced inodes: unlike readdir,
            // readdirplus gives the kernel a usable nodeid it can getattr/open
            // without a separate lookup, so the reverse mapping must exist.
            // Referenced per page, so only what the kernel was actually handed
            // is recorded — a page it never reaches costs nothing.
            //
            // The parent path is re-resolved from `ino` here rather than taken
            // from the stream: a rename between pages would otherwise record
            // these children under the directory's old name.
            let mut map = self.inodes.lock().unwrap();
            let Some(dir) = map.path(ino).map(str::to_owned) else {
                drop(map);
                reply.error(libc::ENOENT);
                return;
            };
            let mut full = false;
            for d in &s.entries[from..] {
                let path = child_path(&dir, &d.name);
                let attr = listed_attr(&map, &path, d);
                if reply.add(attr.ino, next + 1, &d.name, &TTL, &attr, 0) {
                    full = true;
                    break;
                }
                map.reference(attr.ino, &path, d.file);
                next += 1;
            }
            drop(map);
            if full {
                break;
            }
        }
        reply.ok();
    }

    fn releasedir(
        &mut self,
        _req: &Request<'_>,
        _ino: u64,
        fh: u64,
        _flags: i32,
        reply: ReplyEmpty,
    ) {
        self.dir_handles.remove(&fh);
        reply.ok();
    }

    fn open(&mut self, req: &Request<'_>, ino: u64, flags: i32, reply: ReplyOpen) {
        let Some(path) = self.ino_path(ino) else {
            reply.error(pathless_errno(&self.inodes.lock().unwrap(), ino));
            return;
        };
        let (dir, name) = split_path(&path);
        // The lookup's log position is the handle's starting version: every
        // event at or below it is already reflected in this entry.
        let (entry, pos) = match self.rt.block_on(self.client.lookup_entry_at(dir, name)) {
            Ok((Some(e), pos)) => (e, pos),
            Ok((None, _)) => {
                reply.error(libc::ENOENT);
                return;
            }
            Err(e) => {
                log::error!("open {path}: {e:#}");
                reply.error(libc::EIO);
                return;
            }
        };
        if self.lost_name(ino, &path, &entry) {
            self.open(req, ino, flags, reply);
            return;
        }

        let writable = (flags & libc::O_ACCMODE) != libc::O_RDONLY;
        let fh = self.next_fh;
        self.next_fh += 1;
        self.file_handles.lock().unwrap().insert(
            fh,
            FileHandle {
                ino,
                dir: dir.to_string(),
                entry,
                entry_pos: pos,
                writable,
                // The kernel truncates for O_TRUNC through setattr, before.
                write: None,
                dirty: false,
                orphaned: false,
            },
        );
        // A writable open takes the inode's cross-mount write lock (blocks until
        // any other mount writing this file releases it).
        if writable {
            self.lock_inode(ino, fh, &path);
        }
        // Keep the page cache across opens; AUTO_INVAL_DATA drops it when the
        // file's mtime/size changes, so this stays coherent.
        reply.opened(fh, FOPEN_KEEP_CACHE);
    }

    fn create(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        _flags: i32,
        reply: ReplyCreate,
    ) {
        let Some(name) = name.to_str() else {
            reply.error(libc::EINVAL);
            return;
        };
        if name_too_long(name) {
            reply.error(libc::ENAMETOOLONG);
            return;
        }
        let Some(dir) = self.ino_path(parent) else {
            reply.error(libc::ENOENT);
            return;
        };

        let (sec, nsec) = now_unix();
        let mut attrs = filer_pb::FuseAttributes {
            file_size: 0,
            file_mode: mode::linux_mode_to_go(mode & !umask),
            uid: req.uid(),
            gid: req.gid(),
            mtime: sec,
            mtime_ns: nsec,
            crtime: sec,
            crtime_ns: nsec,
            ctime: sec,
            ctime_ns: nsec,
            atime: sec,
            atime_ns: nsec,
            // Give the new file an identity up front (the filer keeps a
            // non-zero one), so the handle this create opens can be told apart
            // from whatever previously occupied the path — the guard that has
            // to hold when no usable log position does.
            inode: new_inode(&child_path(&dir, name), now_ns()),
            ..Default::default()
        };
        if let Err(errno) = self.inherit_group(req, &dir, &mut attrs) {
            reply.error(errno);
            return;
        }
        let entry = filer_pb::Entry {
            name: name.to_string(),
            is_directory: false,
            attributes: Some(attrs),
            ..Default::default()
        };

        // The create's ack positions the handle: the filer stamped it under the
        // path lock, so a subscription event predating it is already reflected.
        let pos = match self.rt.block_on(self.client.create_entry(
            &dir,
            entry.clone(),
            self.signature,
            false,
            false,
        )) {
            Ok(pos) => pos,
            Err(e) => {
                log::error!("create {dir}/{name}: {e:#}");
                reply.error(libc::EIO);
                return;
            }
        };

        let path = child_path(&dir, name);
        let ino = self.reference(&path, &entry);
        self.touch_dir_times(&dir);
        let attr = entry_to_attr(ino, &entry);
        let fh = self.next_fh;
        self.next_fh += 1;
        self.file_handles.lock().unwrap().insert(
            fh,
            FileHandle {
                ino,
                dir,
                entry,
                entry_pos: pos,
                writable: true,
                write: Some(StreamWrite::empty(self.chunk_size)),
                dirty: false,
                orphaned: false,
            },
        );
        // A create is a write; take the inode's write lock.
        self.lock_inode(ino, fh, &path);
        reply.created(&TTL, &attr, 0, fh, FOPEN_KEEP_CACHE);
    }

    fn read(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        fh: u64,
        offset: i64,
        size: u32,
        _flags: i32,
        _lock_owner: Option<u64>,
        reply: ReplyData,
    ) {
        let off = offset.max(0) as u64;
        // A buffering handle reads its committed view (entry chunks + session
        // overlay) from the volumes, then overlays still-staged bytes on top.
        let entry = {
            let handles = self.file_handles.lock().unwrap();
            match handles.get(&fh) {
                Some(h) => match &h.write {
                    Some(w) => w.read_view(),
                    None => h.entry.clone(),
                },
                None => {
                    log::warn!("read: unknown handle {fh} (ino {ino})");
                    reply.error(libc::EBADF);
                    return;
                }
            }
        };
        match self.rt.block_on(read_file(
            &mut self.client,
            &self.volumes,
            &entry,
            off,
            size as u64,
        )) {
            Ok(mut data) => {
                {
                    let handles = self.file_handles.lock().unwrap();
                    if let Some(w) = handles.get(&fh).and_then(|h| h.write.as_ref()) {
                        w.stager.overlay_read(off, &mut data);
                    }
                }
                reply.data(&data);
            }
            Err(e) => {
                log::error!("read ino={ino} off={off} size={size}: {e:#}");
                reply.error(libc::EIO);
            }
        }
    }

    fn write(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        fh: u64,
        offset: i64,
        data: &[u8],
        _write_flags: u32,
        _flags: i32,
        _lock_owner: Option<u64>,
        reply: ReplyWrite,
    ) {
        let off = offset.max(0) as u64;
        let chunk_size = self.chunk_size;
        // Stage the bytes, then decide which chunks to seal now so resident memory
        // stays bounded while writing a large file.
        let to_seal: Vec<u64> = {
            let mut handles = self.file_handles.lock().unwrap();
            let Some(h) = handles.get_mut(&fh) else {
                reply.error(libc::EBADF);
                return;
            };
            if !h.writable {
                reply.error(libc::EBADF);
                return;
            }
            // First write to a non-truncating handle: seed from the entry's size +
            // chunk metadata (not its data — large files never load into memory).
            if h.write.is_none() {
                h.write = Some(StreamWrite::from_entry(&h.entry, chunk_size));
            }
            let w = h.write.as_mut().unwrap();
            w.stager.write(off, data);
            w.mtime_set = false;
            h.dirty = true;
            let full = w.stager.full_chunk_indices();
            if full.len() >= WRITE_SEAL_BATCH || w.stager.staged_len() > MAX_STAGED_BYTES {
                if full.is_empty() {
                    w.stager.lowest_index().into_iter().collect()
                } else {
                    full
                }
            } else {
                Vec::new()
            }
        };
        // Best-effort: on failure the bytes stay staged and are retried at flush.
        if let Err(e) = self.seal_handle(fh, to_seal) {
            log::warn!("write seal ino={ino}: {e:#} (retried at flush)");
        }
        reply.written(data.len() as u32);
    }

    fn flush(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        fh: u64,
        _lock_owner: u64,
        reply: ReplyEmpty,
    ) {
        match self.flush_handle(fh) {
            Ok(()) => reply.ok(),
            Err(e) => {
                log::error!("flush ino={ino}: {e:#}");
                reply.error(libc::EIO);
            }
        }
    }

    fn fsync(&mut self, _req: &Request<'_>, ino: u64, fh: u64, _datasync: bool, reply: ReplyEmpty) {
        match self.flush_handle(fh) {
            Ok(()) => reply.ok(),
            Err(e) => {
                log::error!("fsync ino={ino}: {e:#}");
                reply.error(libc::EIO);
            }
        }
    }

    /// Volume space is assigned when a write is flushed, so nothing can be
    /// reserved up front: a range inside the file is answered OK untouched, and
    /// one past the end grows the file the way a truncate would.
    fn fallocate(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        fh: u64,
        offset: i64,
        length: i64,
        mode: i32,
        reply: ReplyEmpty,
    ) {
        // ENOSYS makes the kernel stop sending FUSE_FALLOCATE for every mode, so
        // a mode we cannot honor has to be refused on its own.
        if mode & !libc::FALLOC_FL_KEEP_SIZE != 0 {
            reply.error(libc::EOPNOTSUPP);
            return;
        }
        if offset < 0 || length <= 0 {
            reply.error(libc::EINVAL);
            return;
        }
        let new_size = (offset as u64).saturating_add(length as u64);
        let chunk_size = self.chunk_size;
        let mut handles = self.file_handles.lock().unwrap();
        match allocate_handle(&mut handles, fh, mode, new_size, chunk_size) {
            0 => reply.ok(),
            err => {
                log::debug!("fallocate ino={ino} fh={fh} to {new_size}: errno {err}");
                reply.error(err)
            }
        }
    }

    fn release(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        fh: u64,
        _flags: i32,
        _lock_owner: Option<u64>,
        _flush: bool,
        reply: ReplyEmpty,
    ) {
        if let Err(e) = self.flush_handle(fh) {
            log::error!("release flush ino={ino}: {e:#}");
        }
        let was_writable = self
            .file_handles
            .lock()
            .unwrap()
            .remove(&fh)
            .is_some_and(|h| h.writable);
        if was_writable {
            self.unlock_inode(ino, fh);
        }
        reply.ok();
    }
}

/// Sets the mtime and ctime of an entry to now. Called again, because another
/// client changed the entry meanwhile, it refuses if that already moved both
/// times past the first call: there is nothing left to store.
fn touch_times() -> impl FnMut(&mut filer_pb::Entry) -> Result<(), ()> {
    let start = now_unix();
    let mut again = false;
    move |entry| {
        let retry = std::mem::replace(&mut again, true);
        let (sec, nsec) = now_unix();
        if let Some(a) = entry.attributes.as_mut() {
            if retry && (a.mtime, a.mtime_ns).min((a.ctime, a.ctime_ns)) >= start {
                return Err(());
            }
            a.mtime = sec;
            a.mtime_ns = nsec;
            a.ctime = sec;
            a.ctime_ns = nsec;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "../../sw-client/tests/fake_filer/mod.rs"]
mod fake_filer;

#[cfg(test)]
mod tests {
    use super::fake_filer::{append, chunks, file, FakeFiler};
    use super::*;

    /// A mount of a filer that holds `stored`, with a dirty handle 1 on it that
    /// has uploaded `uploaded`. `interfere` runs before each update.
    fn mount_with_unsaved(
        stored: filer_pb::Entry,
        uploaded: Vec<filer_pb::FileChunk>,
        interfere: impl FnMut(&mut Option<filer_pb::Entry>) + Send + 'static,
    ) -> (FakeFiler, SeaweedFs) {
        let rt = Runtime::new().unwrap();
        let (filer, client) = rt.block_on(FakeFiler::serve(stored.clone(), interfere));
        let mut write = StreamWrite::from_entry(&stored, 1024);
        write.uploaded = uploaded;
        let mut h = handle("/d", "f", 0);
        h.entry = stored;
        h.write = Some(write);
        h.dirty = true;
        let security = Security::default();
        let handles = Arc::new(Mutex::new(HashMap::from([(1, h)])));
        let fs = SeaweedFs::new(
            rt,
            client,
            FilerConfig::default(),
            FILER,
            Arc::default(),
            handles,
            false,
            &security,
        );
        (filer, fs.unwrap())
    }

    fn overwrite(fid: &str, ts: i64) -> filer_pb::FileChunk {
        filer_pb::FileChunk {
            file_id: fid.to_string(),
            size: 1,
            modified_ts_ns: ts,
            ..Default::default()
        }
    }

    #[test]
    fn a_setgid_directory_passes_on_its_group() {
        let attrs = |uid, gid, file_mode| filer_pb::FuseAttributes {
            uid,
            gid,
            file_mode,
            ..Default::default()
        };
        let made = |dir_mode, uid, gid, file_mode| {
            let mut a = attrs(uid, gid, file_mode);
            pass_on_group(&attrs(99, 100, dir_mode), &mut a, |gid| {
                uid == 124 && gid == 100
            });
            (a.gid, a.file_mode)
        };
        let (plain, setgid) = (mode::GO_MODE_DIR | 0o777, mode::GO_MODE_DIR | 0o2777);
        let (dir, link) = (mode::GO_MODE_DIR | 0o755, mode::GO_MODE_SYMLINK | 0o777);
        assert_eq!(made(plain, 123, 456, dir), (456, dir));
        assert_eq!(made(plain, 123, 456, 0o2755), (456, 0o2755));
        assert_eq!(made(setgid, 123, 456, dir), (100, dir | 0o2000));
        assert_eq!(made(setgid, 123, 456, link), (100, link));
        assert_eq!(made(setgid, 123, 456, 0o644), (100, 0o644));
        // A program runs as the group only if its maker is in it.
        assert_eq!(made(setgid, 123, 456, 0o2755), (100, 0o755));
        assert_eq!(made(setgid, 123, 456, 0o2745), (100, 0o2745));
        for (uid, gid) in [(123, 100), (124, 456), (0, 0)] {
            assert_eq!(made(setgid, uid, gid, 0o2755), (100, 0o2755));
        }
    }

    #[test]
    fn the_groups_of_a_process() {
        let n = unsafe { libc::getgroups(0, std::ptr::null_mut()) };
        let mut groups = vec![0; n as usize];
        assert_eq!(unsafe { libc::getgroups(n, groups.as_mut_ptr()) }, n);
        let pid = std::process::id();
        assert!(groups.iter().all(|&g| has_group(pid, g)));
        let other = (1..).find(|g| !groups.contains(g)).unwrap();
        assert!(!has_group(pid, other));
        assert!(!has_group(u32::MAX, other));
    }

    #[test]
    fn a_save_keeps_what_another_client_stored_since_the_open() {
        let mut updates = 0;
        let (filer, mut fs) = mount_with_unsaved(
            file("f", 9, &["1,a"]),
            vec![overwrite("3,c", 7)],
            move |stored| {
                updates += 1;
                if updates == 1 {
                    let stored = stored.as_mut().unwrap();
                    append(stored, "2,b");
                    stored.attributes.as_mut().unwrap().file_mode = 0o700;
                }
            },
        );
        fs.flush_handle(1).unwrap();
        let stored = filer.entry().unwrap();
        assert_eq!(chunks(&stored), [("1,a", 10), ("3,c", 1), ("2,b", 10)]);
        assert_eq!(stored.attributes.as_ref().unwrap().file_mode, 0o700);
        assert_eq!(stored.attributes.as_ref().unwrap().file_size, 20);
        {
            let mut handles = fs.file_handles.lock().unwrap();
            let h = handles.get_mut(&1).unwrap();
            assert!(!h.dirty);
            assert_eq!(h.entry, stored);
            let w = h.write.as_mut().unwrap();
            assert_eq!((w.stager.size(), w.uploaded.len()), (20, 0));
            assert_eq!(w.read_view().chunks, stored.chunks);
            w.uploaded.push(overwrite("3,d", 8));
            h.dirty = true;
        }
        fs.flush_handle(1).unwrap();
        let stored = filer.entry().unwrap();
        assert_eq!(chunks(&stored), [("1,a", 10), ("3,d", 1), ("2,b", 10)]);
        assert_eq!(filer.updates(), 3);
    }

    #[test]
    fn a_save_does_not_go_into_another_file_of_the_name() {
        let (filer, mut fs) = mount_with_unsaved(
            file("f", 9, &["1,a"]),
            vec![overwrite("3,c", 7)],
            |stored| *stored = Some(file("f", 10, &["2,b"])),
        );
        assert!(fs.flush_handle(1).is_err());
        assert_eq!(filer.entry(), Some(file("f", 10, &["2,b"])));
        assert!(fs.file_handles.lock().unwrap()[&1].dirty);
    }

    #[test]
    fn a_handle_that_writes_after_the_save_of_another_begins_from_it() {
        let mut inline = file("f", 9, &[]);
        inline.content = b"abc".to_vec();
        inline.attributes.as_mut().unwrap().file_size = 3;
        let (filer, mut fs) = mount_with_unsaved(inline.clone(), vec![overwrite("3,c", 7)], |_| {});
        let mut second = handle("/d", "f", 0);
        second.entry = inline;
        fs.file_handles.lock().unwrap().insert(2, second);
        // of a file that had the name before
        let mut third = handle("/d", "f", 0);
        third.entry = file("f", 8, &["9,z"]);
        fs.file_handles.lock().unwrap().insert(3, third);
        // of one without a stored inode
        let mut fourth = handle("/d", "f", 0);
        (fourth.ino, fourth.entry) = (12, file("f", 0, &["9,y"]));
        fs.file_handles.lock().unwrap().insert(4, fourth);
        // The upload stands for the staged inline content.
        fs.file_handles.lock().unwrap().get_mut(&1).unwrap().write = Some(StreamWrite {
            uploaded: vec![overwrite("3,c", 7)],
            inline: b"abc".to_vec(),
            ..StreamWrite::empty(1024)
        });
        fs.flush_handle(1).unwrap();
        {
            let mut handles = fs.file_handles.lock().unwrap();
            let h = handles.get_mut(&2).unwrap();
            assert_eq!(h.entry, filer.entry().unwrap());
            let mut write = StreamWrite::from_entry(&h.entry, 1024);
            write.uploaded = vec![overwrite("3,d", 8)];
            h.write = Some(write);
            h.dirty = true;
        }
        fs.flush_handle(2).unwrap();
        assert_eq!(
            fs.file_handles.lock().unwrap()[&3].entry,
            file("f", 8, &["9,z"])
        );
        assert_eq!(
            fs.file_handles.lock().unwrap()[&4].entry,
            file("f", 0, &["9,y"])
        );
        assert_eq!(chunks(&filer.entry().unwrap()), [("3,d", 1)]);
    }

    #[test]
    fn a_save_does_not_replace_a_later_entry() {
        let mut h = handle("/d", "f", 10);
        h.stamp(pos(300));
        h.install(&entry("f", 5), pos(200));
        assert_eq!((size_of(&h), h.entry_pos.ts_ns), (10, 300));
        h.install(&entry("f", 5), pos(400));
        assert_eq!((size_of(&h), h.entry_pos.ts_ns), (5, 400));
    }

    #[test]
    fn a_failed_save_can_be_sent_again() {
        let mut updates = 0;
        let (filer, mut fs) = mount_with_unsaved(
            file("f", 9, &["1,a"]),
            vec![overwrite("3,c", 7)],
            move |stored| {
                updates += 1;
                if updates <= 30 {
                    append(stored.as_mut().unwrap(), "2,b");
                }
            },
        );
        assert!(fs.flush_handle(1).is_err());
        fs.flush_handle(1).unwrap();
        let stored = filer.entry().unwrap();
        assert_eq!(stored.chunks.len(), 32);
        assert!(chunks(&stored).contains(&("3,c", 1)));
    }

    /// Handle 1 has sent its uploads in a save whose answer was lost, and then a
    /// setattr reads the entry as `read` and sets `size`.
    fn resize_after_a_lost_answer(
        fs: &SeaweedFs,
        read: &filer_pb::Entry,
        size: u64,
    ) -> filer_pb::Entry {
        let mut stored = read.clone();
        truncate_entry(&mut stored, size);
        let mut handles = fs.file_handles.lock().unwrap();
        let h = handles.get_mut(&1).unwrap();
        let w = h.write.as_mut().unwrap();
        SentSave::note(&mut w.sent, w.uploaded.len(), w.stager.size());
        w.resized(size, read, &stored);
        h.entry = stored.clone();
        stored
    }

    #[test]
    fn a_write_after_a_resize_is_sent_again_when_its_save_failed() {
        let first = file("f", 9, &["3,c"]);
        let mut updates = 0;
        let (filer, mut fs) =
            mount_with_unsaved(first.clone(), vec![overwrite("3,c", 7)], move |stored| {
                updates += 1;
                if updates <= 30 {
                    stored.as_mut().unwrap().attributes.as_mut().unwrap().gid += 1;
                }
            });
        resize_after_a_lost_answer(&fs, &first, 10);
        {
            let mut handles = fs.file_handles.lock().unwrap();
            let w = handles.get_mut(&1).unwrap().write.as_mut().unwrap();
            assert_eq!(w.read_view().chunks, first.chunks);
            w.uploaded.push(overwrite("3,d", 8));
        }
        assert!(fs.flush_handle(1).is_err());
        fs.flush_handle(1).unwrap();
        assert_eq!(chunks(&filer.entry().unwrap()), [("3,c", 10), ("3,d", 1)]);
    }

    #[test]
    fn a_resize_does_not_bring_back_what_another_client_removed() {
        // The save had "3,c" and "3,d", and another client cut "3,d" off.
        let cut = file("f", 9, &["3,c"]);
        let mut removed = overwrite("3,d", 8);
        removed.offset = 10;
        let uploaded = vec![overwrite("3,c", 7), removed];
        let mut grown = cut.clone();
        truncate_entry(&mut grown, 40);
        let (filer, mut fs) = mount_with_unsaved(grown, uploaded, |_| {});
        resize_after_a_lost_answer(&fs, &cut, 40);
        fs.flush_handle(1).unwrap();
        let stored = filer.entry().unwrap();
        assert_eq!(chunks(&stored), [("3,c", 10)]);
        assert_eq!(stored.attributes.unwrap().file_size, 40);
    }

    fn entry(name: &str, size: u64) -> filer_pb::Entry {
        filer_pb::Entry {
            name: name.to_string(),
            attributes: Some(filer_pb::FuseAttributes {
                file_size: size,
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn handle(dir: &str, name: &str, size: u64) -> FileHandle {
        FileHandle {
            ino: ino_for(&child_path(dir, name)),
            dir: dir.to_string(),
            entry: entry(name, size),
            entry_pos: LogPos::default(),
            writable: false,
            write: None,
            dirty: false,
            orphaned: false,
        }
    }

    fn size_of(h: &FileHandle) -> u64 {
        h.entry.attributes.as_ref().unwrap().file_size
    }

    /// The filer these tests pretend to be talking to.
    const FILER: i32 = 7;

    /// A handle position stamped by FILER, as a lookup or mutation ack does.
    fn pos(ts_ns: i64) -> LogPos {
        LogPos {
            ts_ns,
            signature: FILER,
        }
    }

    /// An event FILER logged at `ts_ns`, so its position is comparable with
    /// one FILER stamped.
    fn ev(ts_ns: i64) -> EventPos<'static> {
        const SIGS: &[i32] = &[FILER];
        EventPos {
            ts_ns,
            signatures: SIGS,
        }
    }

    /// An event another filer logged, carrying no signature this mount's
    /// positions can be compared against.
    fn ev_foreign(ts_ns: i64) -> EventPos<'static> {
        const SIGS: &[i32] = &[9];
        EventPos {
            ts_ns,
            signatures: SIGS,
        }
    }

    #[test]
    fn update_refreshes_only_the_event_path() {
        let mut handles = HashMap::from([(1, handle("/a", "x", 88)), (2, handle("/a", "y", 7))]);
        apply_remote_change(
            &mut handles,
            "/a/x",
            RemoteChange::Update(&entry("x", 180_020)),
            ev(100),
        );
        assert_eq!(size_of(&handles[&1]), 180_020);
        assert_eq!(size_of(&handles[&2]), 7);
    }

    #[test]
    fn update_skips_orphaned_handles() {
        let mut handles = HashMap::from([(1, handle("/a", "x", 88))]);
        handles.get_mut(&1).unwrap().orphaned = true;
        apply_remote_change(
            &mut handles,
            "/a/x",
            RemoteChange::Update(&entry("x", 180_020)),
            ev(100),
        );
        assert_eq!(size_of(&handles[&1]), 88);
    }

    #[test]
    fn update_leaves_the_write_base_alone() {
        // Staged writes overlay the base captured when writing began; a remote
        // refresh must not swap it out from under them.
        let mut handles = HashMap::from([(1, handle("/a", "x", 88))]);
        let mut base_entry = entry("x", 88);
        base_entry.chunks.push(filer_pb::FileChunk {
            file_id: "1,ab".to_string(),
            size: 88,
            ..Default::default()
        });
        handles.get_mut(&1).unwrap().write = Some(StreamWrite::from_entry(&base_entry, 1024));
        let mut remote = entry("x", 180_020);
        remote.chunks.push(filer_pb::FileChunk {
            file_id: "2,cd".to_string(),
            size: 180_020,
            ..Default::default()
        });
        apply_remote_change(&mut handles, "/a/x", RemoteChange::Update(&remote), ev(100));
        let h = &handles[&1];
        assert_eq!(h.entry.chunks[0].file_id, "2,cd");
        assert_eq!(h.write.as_ref().unwrap().base[0].file_id, "1,ab");
    }

    #[test]
    fn vacate_orphans_but_keeps_the_last_entry() {
        let mut handles = HashMap::from([(1, handle("/a", "x", 88))]);
        apply_remote_change(
            &mut handles,
            "/a/x",
            RemoteChange::Vacate { subject: None },
            ev(100),
        );
        assert!(handles[&1].orphaned);
        assert_eq!(size_of(&handles[&1]), 88);
    }

    #[test]
    fn move_retargets_and_refreshes_the_source_handle() {
        let mut handles = HashMap::from([(1, handle("/a", "x", 88)), (2, handle("/b", "y", 7))]);
        apply_remote_change(
            &mut handles,
            "/a/x",
            RemoteChange::Move {
                to: "/b/y".to_string(),
                entry: &entry("y", 180_020),
                subject: None,
            },
            ev(100),
        );
        let moved = &handles[&1];
        assert_eq!((moved.dir.as_str(), moved.entry.name.as_str()), ("/b", "y"));
        assert_eq!(size_of(moved), 180_020);
        assert!(!moved.orphaned);
        // The overwritten occupant of /b/y must not flush there any more.
        assert!(handles[&2].orphaned);
        assert_eq!(size_of(&handles[&2]), 7);
    }

    #[test]
    fn move_follows_children_of_a_renamed_directory() {
        let mut handles = HashMap::from([(1, handle("/a/d", "f", 88))]);
        apply_remote_change(
            &mut handles,
            "/a/d",
            RemoteChange::Move {
                to: "/b/e".to_string(),
                entry: &entry("e", 0),
                subject: None,
            },
            ev(100),
        );
        let h = &handles[&1];
        assert_eq!((h.dir.as_str(), h.entry.name.as_str()), ("/b/e", "f"));
        // The event entry is the directory's own, not the child's.
        assert_eq!(size_of(h), 88);
    }

    #[test]
    fn late_events_are_dropped_and_refreshes_advance_the_stamp() {
        // The stream lags the log: an event older than the handle's installed
        // view (here as if a local flush stamped 200) must not roll it back.
        let mut handles = HashMap::from([(1, handle("/a", "x", 88))]);
        handles.get_mut(&1).unwrap().entry_pos = pos(200);
        apply_remote_change(
            &mut handles,
            "/a/x",
            RemoteChange::Update(&entry("x", 7)),
            ev(100),
        );
        assert_eq!(size_of(&handles[&1]), 88);
        // A genuinely newer event applies and advances the stamp...
        apply_remote_change(
            &mut handles,
            "/a/x",
            RemoteChange::Update(&entry("x", 300)),
            ev(300),
        );
        assert_eq!(size_of(&handles[&1]), 300);
        // ...so an event between the old and new stamps stays dropped.
        apply_remote_change(
            &mut handles,
            "/a/x",
            RemoteChange::Update(&entry("x", 250)),
            ev(250),
        );
        assert_eq!(size_of(&handles[&1]), 300);
    }

    #[test]
    fn late_vacate_does_not_orphan_a_newer_handle() {
        // A remote delete delivered after a local recreate at the same path
        // must not orphan the new handle (that would suppress its flush).
        let mut handles = HashMap::from([(1, handle("/a", "x", 88))]);
        handles.get_mut(&1).unwrap().entry_pos = pos(200);
        apply_remote_change(
            &mut handles,
            "/a/x",
            RemoteChange::Vacate { subject: None },
            ev(100),
        );
        assert!(!handles[&1].orphaned);
        apply_remote_change(
            &mut handles,
            "/a/x",
            RemoteChange::Vacate { subject: None },
            ev(300),
        );
        assert!(handles[&1].orphaned);
    }

    #[test]
    fn late_move_leaves_newer_handles_alone() {
        let mut handles = HashMap::from([(1, handle("/a", "x", 88)), (2, handle("/b", "y", 7))]);
        handles.get_mut(&1).unwrap().entry_pos = pos(200);
        handles.get_mut(&2).unwrap().entry_pos = pos(200);
        apply_remote_change(
            &mut handles,
            "/a/x",
            RemoteChange::Move {
                to: "/b/y".to_string(),
                entry: &entry("y", 1),
                subject: None,
            },
            ev(100),
        );
        let h = &handles[&1];
        assert_eq!((h.dir.as_str(), h.entry.name.as_str()), ("/a", "x"));
        assert_eq!(size_of(h), 88);
        assert!(!handles[&2].orphaned);
    }

    /// An entry the filer stamped with a per-entry identity.
    fn identified_entry(name: &str, size: u64, ino: u64) -> filer_pb::Entry {
        let mut e = entry(name, size);
        e.attributes.as_mut().unwrap().inode = ino;
        e
    }

    #[test]
    fn identity_is_only_read_when_the_filer_supplied_one() {
        assert_eq!(entry_identity(&identified_entry("x", 0, 42)), Some(42));
        // 0 = unstamped, 1 = reserved: both mean "cannot tell".
        assert_eq!(entry_identity(&identified_entry("x", 0, 0)), None);
        assert_eq!(entry_identity(&identified_entry("x", 0, 1)), None);
        assert_eq!(entry_identity(&filer_pb::Entry::default()), None);
    }

    #[test]
    fn vacate_spares_a_handle_holding_a_different_object() {
        // A remote delete of the object that USED to be at /a/x, delivered
        // after this mount opened the recreated file there. Orphaning would
        // silently suppress the new file's flush.
        let mut handles = HashMap::from([(1, handle("/a", "x", 88))]);
        handles.get_mut(&1).unwrap().entry = identified_entry("x", 88, 777);
        apply_remote_change(
            &mut handles,
            "/a/x",
            RemoteChange::Vacate { subject: Some(555) },
            ev(100),
        );
        assert!(!handles[&1].orphaned);
        // The delete of the object it actually holds still orphans it.
        apply_remote_change(
            &mut handles,
            "/a/x",
            RemoteChange::Vacate { subject: Some(777) },
            ev(100),
        );
        assert!(handles[&1].orphaned);
    }

    #[test]
    fn identity_guards_hold_when_the_clock_does_not() {
        // Skew put the handle's stamp behind the event's, so time alone would
        // apply it; identity still recognises a different object.
        let mut handles = HashMap::from([(1, handle("/a", "x", 88))]);
        handles.get_mut(&1).unwrap().entry = identified_entry("x", 88, 777);
        handles.get_mut(&1).unwrap().entry_pos = pos(1);
        apply_remote_change(
            &mut handles,
            "/a/x",
            RemoteChange::Vacate { subject: Some(555) },
            ev(i64::MAX - 1),
        );
        assert!(!handles[&1].orphaned);
    }

    #[test]
    fn update_skips_an_entry_for_a_different_object() {
        // A create event for the file that replaced ours must not graft its
        // chunks onto our still-open fd.
        let mut handles = HashMap::from([(1, handle("/a", "x", 88))]);
        handles.get_mut(&1).unwrap().entry = identified_entry("x", 88, 777);
        apply_remote_change(
            &mut handles,
            "/a/x",
            RemoteChange::Update(&identified_entry("x", 180_020, 555)),
            ev(100),
        );
        assert_eq!(size_of(&handles[&1]), 88);
        // Same object: applied.
        apply_remote_change(
            &mut handles,
            "/a/x",
            RemoteChange::Update(&identified_entry("x", 180_020, 777)),
            ev(100),
        );
        assert_eq!(size_of(&handles[&1]), 180_020);
    }

    #[test]
    fn unknown_identity_on_either_side_still_applies() {
        // A handle whose entry this mount built locally (inode 0) must keep
        // taking refreshes — identity abstains rather than blocks.
        let mut handles = HashMap::from([(1, handle("/a", "x", 88))]);
        apply_remote_change(
            &mut handles,
            "/a/x",
            RemoteChange::Update(&identified_entry("x", 180_020, 555)),
            ev(100),
        );
        assert_eq!(size_of(&handles[&1]), 180_020);
    }

    #[test]
    fn move_retargets_only_the_object_that_moved() {
        // A late rename of the previous occupant must not drag the handle for
        // the file that now lives at the source path.
        let mut handles = HashMap::from([(1, handle("/a", "x", 88))]);
        handles.get_mut(&1).unwrap().entry = identified_entry("x", 88, 777);
        apply_remote_change(
            &mut handles,
            "/a/x",
            RemoteChange::Move {
                to: "/b/y".to_string(),
                entry: &identified_entry("y", 88, 555),
                subject: Some(555),
            },
            ev(100),
        );
        let h = &handles[&1];
        assert_eq!((h.dir.as_str(), h.entry.name.as_str()), ("/a", "x"));
    }

    #[test]
    fn move_still_carries_children_of_a_renamed_directory() {
        // A descendant's identity is its own and says nothing about the
        // directory that moved, so the prefix match must not consult it.
        let mut handles = HashMap::from([(1, handle("/a/d", "f", 88))]);
        handles.get_mut(&1).unwrap().entry = identified_entry("f", 88, 777);
        apply_remote_change(
            &mut handles,
            "/a/d",
            RemoteChange::Move {
                to: "/b/e".to_string(),
                entry: &identified_entry("e", 0, 555),
                subject: Some(555),
            },
            ev(100),
        );
        let h = &handles[&1];
        assert_eq!((h.dir.as_str(), h.entry.name.as_str()), ("/b/e", "f"));
    }

    #[test]
    fn a_position_from_another_filer_does_not_fence() {
        // The handle was positioned by filer 7; the event came from filer 9,
        // whose clock says nothing about 7's. Skipping would leave the handle
        // stale for good, so the event applies — a redundant refresh at worst.
        let mut handles = HashMap::from([(1, handle("/a", "x", 88))]);
        handles.get_mut(&1).unwrap().entry_pos = pos(200);
        apply_remote_change(
            &mut handles,
            "/a/x",
            RemoteChange::Update(&entry("x", 300)),
            ev_foreign(100),
        );
        assert_eq!(size_of(&handles[&1]), 300);
    }

    #[test]
    fn an_event_advances_the_fence_only_within_its_own_domain() {
        // An event carrying the filer that stamped the fence advances it, so
        // the handle stays guarded against that filer's older events...
        let mut handles = HashMap::from([(1, handle("/a", "x", 88))]);
        handles.get_mut(&1).unwrap().entry_pos = pos(200);
        apply_remote_change(
            &mut handles,
            "/a/x",
            RemoteChange::Update(&entry("x", 300)),
            ev(400),
        );
        assert_eq!(handles[&1].entry_pos, pos(400));
        apply_remote_change(
            &mut handles,
            "/a/x",
            RemoteChange::Update(&entry("x", 1)),
            ev(399),
        );
        assert_eq!(size_of(&handles[&1]), 300);
    }

    #[test]
    fn a_foreign_event_leaves_the_fence_alone() {
        // ...while an event this mount cannot attribute to that filer applies
        // but must not overwrite the fence: recording its unattributable
        // position would drop the guard the handle still needs.
        let mut handles = HashMap::from([(1, handle("/a", "x", 88))]);
        handles.get_mut(&1).unwrap().entry_pos = pos(200);
        apply_remote_change(
            &mut handles,
            "/a/x",
            RemoteChange::Update(&entry("x", 300)),
            ev_foreign(400),
        );
        assert_eq!(size_of(&handles[&1]), 300);
        assert_eq!(handles[&1].entry_pos, pos(200));
        // The fence still fences its own filer's older events.
        apply_remote_change(
            &mut handles,
            "/a/x",
            RemoteChange::Update(&entry("x", 1)),
            ev(100),
        );
        assert_eq!(size_of(&handles[&1]), 300);
    }

    #[test]
    fn a_stamp_never_regresses_or_clears_within_a_domain() {
        // An unknown position (a filer predating the fields) must not wipe a
        // fence: the events it would then admit are older than what the handle
        // just installed. Nor may a later ack lower it.
        let mut h = handle("/a", "x", 88);
        h.entry_pos = pos(200);
        h.stamp(LogPos::default());
        assert_eq!(h.entry_pos, pos(200));
        h.stamp(pos(150));
        assert_eq!(h.entry_pos, pos(200));
        h.stamp(pos(250));
        assert_eq!(h.entry_pos, pos(250));
    }

    #[test]
    fn an_equal_position_is_not_covered() {
        // The filer stamps before the read it fences, so a coarse clock can log
        // a later event in the same tick. An equal timestamp is ambiguous and
        // must apply rather than be dropped as already reflected.
        let mut handles = HashMap::from([(1, handle("/a", "x", 88))]);
        handles.get_mut(&1).unwrap().entry_pos = pos(200);
        apply_remote_change(
            &mut handles,
            "/a/x",
            RemoteChange::Update(&entry("x", 300)),
            ev(200),
        );
        assert_eq!(size_of(&handles[&1]), 300);
        // Strictly below still is covered.
        apply_remote_change(
            &mut handles,
            "/a/x",
            RemoteChange::Update(&entry("x", 400)),
            ev(199),
        );
        assert_eq!(size_of(&handles[&1]), 300);
    }

    #[test]
    fn an_unpositioned_handle_takes_every_event() {
        // A filer too old to stamp positions leaves handles unversioned; they
        // must keep refreshing rather than fence everything out.
        let mut handles = HashMap::from([(1, handle("/a", "x", 88))]);
        assert!(!handles[&1].entry_pos.is_known());
        apply_remote_change(
            &mut handles,
            "/a/x",
            RemoteChange::Update(&entry("x", 300)),
            ev(100),
        );
        assert_eq!(size_of(&handles[&1]), 300);
    }

    #[test]
    fn an_unpositioned_event_always_applies() {
        // Symmetrically, an event with no position cannot be judged stale.
        let mut handles = HashMap::from([(1, handle("/a", "x", 88))]);
        handles.get_mut(&1).unwrap().entry_pos = pos(200);
        apply_remote_change(
            &mut handles,
            "/a/x",
            RemoteChange::Update(&entry("x", 300)),
            ev(0),
        );
        assert_eq!(size_of(&handles[&1]), 300);
    }

    #[test]
    fn an_unpositioned_handle_is_not_given_a_position_by_an_event() {
        // With nothing to attribute the event's clock to, the handle stays
        // unpositioned rather than adopting a timestamp it cannot compare
        // against anything later.
        let mut handles = HashMap::from([(1, handle("/a", "x", 88))]);
        apply_remote_change(
            &mut handles,
            "/a/x",
            RemoteChange::Update(&entry("x", 300)),
            ev(100),
        );
        assert_eq!(size_of(&handles[&1]), 300);
        assert!(!handles[&1].entry_pos.is_known());
    }

    #[test]
    fn local_orphan_and_retarget_are_unconditional() {
        // A local unlink/rename supersedes whatever the handle holds, so no
        // recorded position — however high — fences it out.
        let mut handles = HashMap::from([(1, handle("/a", "x", 88))]);
        handles.get_mut(&1).unwrap().entry_pos = pos(i64::MAX - 1);
        retarget_handles(&mut handles, "/a/x", "/b/y", EventPos::local(), None);
        let h = &handles[&1];
        assert_eq!((h.dir.as_str(), h.entry.name.as_str()), ("/b", "y"));
        orphan_handles(&mut handles, "/b/y", EventPos::local(), None);
        assert!(handles[&1].orphaned);
    }

    /// A writable handle, as `open` with write access leaves one before the
    /// first write stages anything.
    fn writable_handle(dir: &str, name: &str, size: u64) -> FileHandle {
        let mut h = handle(dir, name, size);
        h.writable = true;
        h
    }

    #[test]
    fn a_touch_is_done_once_another_client_moved_both_times() {
        let times = |mtime, ctime| filer_pb::Entry {
            attributes: Some(filer_pb::FuseAttributes {
                mtime,
                ctime,
                ..Default::default()
            }),
            ..Default::default()
        };
        let later = now_unix().0 + 100;
        // The first call stores, whatever the entry has.
        let mut touch = touch_times();
        let mut dir = times(later, later);
        assert_eq!(touch(&mut dir), Ok(()));
        assert!(dir.attributes.unwrap().mtime < later);
        // After that only an entry with an older mtime or ctime is stored.
        for (mtime, ctime) in [(1, 1), (later, 1), (1, later)] {
            let mut dir = times(mtime, ctime);
            assert_eq!(touch(&mut dir), Ok(()));
            let a = dir.attributes.unwrap();
            assert!(a.mtime > 1 && a.mtime < later);
            assert_eq!((a.mtime, a.mtime_ns), (a.ctime, a.ctime_ns));
        }
        assert_eq!(touch(&mut times(later, later)), Err(()));
    }

    #[test]
    fn allocate_inside_the_file_changes_nothing() {
        // The posix_fallocate case that used to fall back to a glibc emulation
        // reading through a write-only descriptor.
        let mut handles = HashMap::from([(1, writable_handle("/a", "x", 10))]);
        assert_eq!(allocate_handle(&mut handles, 1, 0, 1, 1 << 20), 0);
        let h = &handles[&1];
        assert!(h.write.is_none());
        assert!(!h.dirty);
    }

    #[test]
    fn allocate_inside_the_file_does_not_pin_a_stale_size() {
        // A no-op that seeded a write state would leave the handle owning a
        // size refresh_handles cannot move, and a later flush would publish it
        // over the remote extension.
        let mut handles = HashMap::from([(1, writable_handle("/a", "x", 10))]);
        assert_eq!(allocate_handle(&mut handles, 1, 0, 1, 1 << 20), 0);
        refresh_handles(&mut handles, "/a/x", &entry("x", 4096), ev(100));
        assert_eq!(allocate_handle(&mut handles, 1, 0, 2048, 1 << 20), 0);
        let h = &handles[&1];
        assert!(h.write.is_none());
        assert!(!h.dirty);
    }

    #[test]
    fn allocate_past_the_end_grows_the_file() {
        let mut handles = HashMap::from([(1, writable_handle("/a", "x", 10))]);
        assert_eq!(allocate_handle(&mut handles, 1, 0, 8192, 1 << 20), 0);
        let h = &handles[&1];
        assert_eq!(h.write.as_ref().map(|w| w.stager.size()), Some(8192));
        assert!(h.dirty);
    }

    #[test]
    fn allocate_keeping_the_size_leaves_the_handle_clean() {
        let mut handles = HashMap::from([(1, writable_handle("/a", "x", 10))]);
        let mode = libc::FALLOC_FL_KEEP_SIZE;
        assert_eq!(allocate_handle(&mut handles, 1, mode, 8192, 1 << 20), 0);
        let h = &handles[&1];
        assert!(h.write.is_none());
        assert!(!h.dirty);
    }

    #[test]
    fn allocate_needs_a_writable_handle() {
        let mut handles = HashMap::from([(1, handle("/a", "x", 10))]);
        let bad = libc::EBADF;
        assert_eq!(allocate_handle(&mut handles, 1, 0, 8192, 1 << 20), bad);
        assert_eq!(allocate_handle(&mut handles, 2, 0, 8192, 1 << 20), bad);
    }

    #[test]
    fn rename_over_target_leaves_old_inode_stale() {
        let mut inodes = InodeMap::new();
        let (source, target) = ("/run/active.json.tmp", "/run/active.json");
        inodes.reference(ino_for(source), source, ino_for(source));
        let old_target = ino_for(target);
        inodes.reference(old_target, target, old_target);
        inodes.move_path(source, target);

        let want = if cfg!(target_os = "linux") {
            libc::ESTALE
        } else {
            libc::ENOENT
        };
        assert!(inodes.path(old_target).is_none());
        assert_eq!(pathless_errno(&inodes, old_target), want);

        inodes.forget(old_target, 1);
        assert_eq!(pathless_errno(&inodes, old_target), libc::ENOENT);
    }

    #[test]
    fn a_listed_entry_takes_the_inode_its_name_has_at_reply_time() {
        let mut inodes = InodeMap::new();
        let path = "/d/z";
        let e = filer_pb::Entry {
            attributes: Some(filer_pb::FuseAttributes {
                inode: 50,
                file_size: 3,
                ..Default::default()
            }),
            ..entry("z", 3)
        };
        inodes.lookup("/other/z", 50, false);
        let listed = dir_entry(&inodes, path, &e);
        assert_eq!(listed.ino, 51, "another file is shown with the number");

        inodes.forget(50, 1);
        let looked_up = inodes.lookup(path, 50, false);
        assert_eq!(looked_up, 50);

        let attr = listed_attr(&inodes, path, &listed);
        assert_eq!(attr.ino, looked_up);
        assert_eq!(attr.size, 3);
    }
}
