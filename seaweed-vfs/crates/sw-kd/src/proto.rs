//! Rust mirror of `kernel/swvfs_proto.h` (#[repr(C)], identical field order and
//! padding). Keep in lock-step with that header.

pub const OP_LOOKUP: u32 = 1;
pub const OP_READDIR: u32 = 2;
pub const OP_READ: u32 = 3;
pub const OP_CREATE: u32 = 4;
pub const OP_MKDIR: u32 = 5;
pub const OP_UNLINK: u32 = 6;
pub const OP_RMDIR: u32 = 7;
pub const OP_SETATTR: u32 = 8;
pub const OP_WRITE: u32 = 9;
pub const OP_FLUSH: u32 = 10;
pub const OP_RELEASE: u32 = 11;
pub const OP_RENAME: u32 = 12;
pub const OP_GETATTR: u32 = 13;
pub const OP_SYMLINK: u32 = 14;
pub const OP_READLINK: u32 = 15;
pub const OP_GETXATTR: u32 = 16;
pub const OP_SETXATTR: u32 = 17;
pub const OP_LISTXATTR: u32 = 18;
pub const OP_LINK: u32 = 19;
pub const OP_MKNOD: u32 = 20;
pub const OP_STATFS: u32 = 21;
pub const OP_LOCK: u32 = 22;
/// Resolve a (possibly renamed) NFS handle: path1 = the handle's encoded path,
/// offset = its inode, mode = kind (`RESOLVE_*`). Reply data = the
/// verified current path, or error -ESTALE. See docs/nfs-stale-inode.md.
pub const OP_RESOLVE: u32 = 23;
/// A handle of path1 was given to an NFS client: offset = its inode.
pub const OP_INDEX: u32 = 24;

pub const RESOLVE_FILE: u32 = 0; /* the inode of a file */
pub const RESOLVE_DIR_GEN: u32 = 1; /* the generation of a directory, or 0 */
pub const RESOLVE_DIR: u32 = 2; /* the stored inode of a directory */

/// Bit of `SwvfsAttr::mode` of a directory: `ino` is the stored number.
pub const MODE_STORED_INO: u32 = 1 << 31;
/// Bit of `SwvfsAttr::mode` of a file: it has no `security.capability`.
pub const MODE_NO_CAPS: u32 = 1 << 30;
/// The feature of the module that lets `MODE_STORED_INO` be sent.
pub const FEATURE_STORED_DIR_INO: &str = "stored-dir-ino";
/// The feature of the module that lets the hash of a hard link id be sent.
pub const FEATURE_LINK_ID: &str = "link-id";

pub const LOCK_FLOCK: u32 = 1; /* req.valid bit: flock-style */
#[allow(dead_code)] // mirrors the kernel constant; daemon only checks UNLOCK/GETLK
pub const LOCK_TRY: u32 = 0; /* req.mode: try-acquire */
pub const LOCK_UNLOCK: u32 = 1; /* req.mode: release */
pub const LOCK_GETLK: u32 = 2; /* req.mode: report a conflict */

/// req.mode on GETATTR: the type the handle expects (so the daemon rejects a
/// type change before comparing identity). 0 = older kernel, no type sent.
pub const GETATTR_FILE: u32 = 1; // expected_ino is a file inode
pub const GETATTR_DIR: u32 = 2; // expected_ino is a directory generation

pub const XATTR_REMOVE: u32 = 1; /* req.valid bit for removexattr */
pub const RELEASE_KEEP: u32 = 1; /* req.valid bit: others write the file */
/// req.valid bit on SETXATTR: `expected_ino` is a directory generation, not a
/// file inode (req.mode is taken by the xattr flags, so the type rides here).
pub const EXPECT_DIR: u32 = 2;
/// Whether changes of the inode are left to save: nentries of the reply to a
/// WRITE, FLUSH, RELEASE or a SETATTR of the size, and of a tag-0 push.
pub const SAVED: u32 = 1;
pub const UNSAVED: u32 = 2;
pub const CREATE_EXCL: u32 = 1; /* req.valid bit on CREATE: fail if present */

pub const SET_MODE: u32 = 1 << 0;
pub const SET_UID: u32 = 1 << 1;
pub const SET_GID: u32 = 1 << 2;
pub const SET_SIZE: u32 = 1 << 3;
pub const SET_MTIME: u32 = 1 << 4;
pub const SET_ATIME: u32 = 1 << 5;

pub const NAME_BUF: usize = 256;
pub const PATH_MAX: usize = 8192; // mirrors SWVFS_PATH_MAX in swvfs_proto.h
pub const MAX_WRITE: usize = 1 << 20;
pub const HDR_LEN: usize = std::mem::size_of::<SwvfsReq>();

#[repr(C)]
#[derive(Clone, Copy)]
pub struct SwvfsAttr {
    pub ino: u64,
    pub size: u64,
    pub mtime_sec: i64,
    pub ctime_sec: i64,
    pub atime_sec: i64,
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub nlink: u32,
    /// Device number; for DIRECTORIES the 32-bit generation instead (see
    /// `dir_gen`) — kernel `i_generation`, embedded in directory handles. For
    /// regular files and symlinks a hash of the hard link id (see `link_id`).
    pub rdev: u32,
    pub mtime_nsec: u32,
    pub ctime_nsec: u32,
    pub atime_nsec: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct SwvfsDirent {
    pub attr: SwvfsAttr,
    pub type_: u32,
    pub namelen: u32,
    pub name: [u8; NAME_BUF],
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct SwvfsReq {
    pub tag: u64,
    pub offset: u64,
    pub size: u64,
    pub mtime_sec: i64,
    pub atime_sec: i64,
    pub op: u32,
    pub plen1: u32,
    pub plen2: u32,
    pub dlen: u32,
    pub valid: u32,
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub mtime_nsec: u32,
    pub atime_nsec: u32,
    /// READ/WRITE/SETATTR/GETATTR/SETXATTR (files)/LINK (source): the inode the
    /// kernel expects `path1` to name; 0 = don't check (older kernels send
    /// zeroed padding here). Mismatch -> -ESTALE, so a stale handle/dentry can
    /// neither read, write, stat, chmod/truncate, set an xattr on, nor link onto
    /// a recreated file; reads and getattr repoint through the forwarding index
    /// when the object still lives elsewhere.
    pub expected_ino: u64,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct SwvfsReply {
    pub tag: u64,
    pub attr: SwvfsAttr,
    pub error: i32,
    pub nentries: u32,
    pub eof: u32,
    pub datalen: u32,
}

/// STATFS reply data payload (returned in the reply's data bytes, like READ).
#[repr(C)]
#[derive(Clone, Copy)]
pub struct SwvfsStatfs {
    pub blocks: u64,
    pub bfree: u64,
    pub bavail: u64,
    pub files: u64,
    pub ffree: u64,
    pub bsize: u32,
    pub namelen: u32,
}

/// io_uring_cmd transport: cmd_op values and the inline SQE cmd[] payload
/// (mirrors `struct swvfs_uring_cmd` in kernel/swvfs_proto.h). See run_ring().
pub const URING_FETCH: u32 = 1;
pub const URING_COMMIT_AND_FETCH: u32 = 2;
pub const RING_QD: usize = 256;
/// Per-slot buffer floor (holds the largest request or reply); mirrors
/// SWVFS_RING_BUF.
pub const RING_BUF: usize = 88 + 2 * PATH_MAX + MAX_WRITE;

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct SwvfsUringCmd {
    pub buf_addr: u64,
    pub buf_len: u32,
    pub slot: u32,
    pub reply_len: u32,
    pub _pad: u32,
}

impl SwvfsAttr {
    pub fn zeroed() -> Self {
        // SAFETY: all-zero is a valid value for this POD struct.
        unsafe { std::mem::zeroed() }
    }
}

impl SwvfsReply {
    pub fn ok(tag: u64) -> Self {
        Self {
            tag,
            attr: SwvfsAttr::zeroed(),
            error: 0,
            nentries: 0,
            eof: 0,
            datalen: 0,
        }
    }
    pub fn err(tag: u64, errno: i32) -> Self {
        let mut r = Self::ok(tag);
        r.error = errno;
        r
    }

    /// Say whether the inode's changes are saved, as of `count`.
    pub fn saved(mut self, saved: bool, count: u64) -> Self {
        self.nentries = if saved { SAVED } else { UNSAVED };
        self.eof = (count >> 32) as u32;
        self.datalen = count as u32;
        self
    }
}

impl SwvfsDirent {
    pub fn new(attr: SwvfsAttr, type_: u32, name: &str) -> Self {
        let mut buf = [0u8; NAME_BUF];
        let bytes = name.as_bytes();
        let n = bytes.len().min(NAME_BUF - 1);
        buf[..n].copy_from_slice(&bytes[..n]);
        Self {
            attr,
            type_,
            namelen: n as u32,
            name: buf,
        }
    }
}

/// Stable inode number for raw bytes (FNV-1a 64-bit); 0/1 reserved.
pub fn ino_for_bytes(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in bytes {
        h ^= *b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    if h <= 1 {
        2
    } else {
        h
    }
}

/// Root inode number, pinned to match the kernel (SEAWEEDVFS_ROOT_INO) and
/// sw-fuse (inode::ROOT_INO). The kernel hard-codes its root inode, so a
/// path-hashed value for "/" would never resolve there — e.g. an invalidation
/// pushed for a root-level create/delete/rename would hit nothing.
pub const ROOT_INO: u64 = 1;

/// Stable inode number for a path (FNV-1a 64-bit). Deterministic across daemon
/// restarts; 0/1 are reserved (0 invalid, 1 root, see [`ROOT_INO`]). Hard links
/// instead hash their shared `hard_link_id` (via [`ino_for_bytes`]) so they
/// report one ino.
pub fn ino_for(path: &str) -> u64 {
    if path == "/" {
        ROOT_INO
    } else {
        ino_for_bytes(path.as_bytes())
    }
}

/// View a POD struct as bytes for writing to the device.
pub fn as_bytes<T: Copy>(v: &T) -> &[u8] {
    // SAFETY: T is repr(C) POD; we read size_of::<T> bytes from it.
    unsafe { std::slice::from_raw_parts(v as *const T as *const u8, std::mem::size_of::<T>()) }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn layout_sizes_match_c() {
        assert_eq!(std::mem::size_of::<SwvfsAttr>(), 72);
        assert_eq!(std::mem::size_of::<SwvfsDirent>(), 336);
        assert_eq!(std::mem::size_of::<SwvfsReq>(), 88);
        assert_eq!(std::mem::size_of::<SwvfsReply>(), 96);
        assert_eq!(std::mem::size_of::<SwvfsStatfs>(), 48);
        assert_eq!(std::mem::size_of::<SwvfsUringCmd>(), 24);
        // Must fit the 80-byte SQE128 inline cmd[] area.
        assert!(std::mem::size_of::<SwvfsUringCmd>() <= 80);
    }
    #[test]
    fn ino_stable_and_reserved() {
        assert_eq!(ino_for("/a/b"), ino_for("/a/b"));
        assert_ne!(ino_for("/a/b"), ino_for("/a/c"));
        assert!(ino_for("/a/b") > 1);
        // Root must be the pinned ROOT_INO the kernel hard-codes, not a hash.
        assert_eq!(ino_for("/"), ROOT_INO);
        assert_ne!(ino_for("/a"), ROOT_INO);
    }
}
