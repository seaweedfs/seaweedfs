/* SPDX-License-Identifier: GPL-2.0 */
/*
 * Wire protocol for the seaweedvfs kernel <-> userspace daemon channel
 * (the /dev/seaweedvfs character device).
 *
 * Path-based / stateless: every request carries the FS-relative path(s) of its
 * target (the kernel reconstructs them from dentries), so the daemon keeps no
 * inode map and a daemon restart is transparent. Inode numbers are a stable
 * hash of the path (computed by the daemon, returned in replies).
 *
 * A request is a fixed header followed by a variable payload:
 *     path1[plen1] path2[plen2] data[dlen]
 * (path2 only for RENAME; data only for WRITE.) A reply is a fixed header
 * followed, for READDIR, by nentries*swvfs_dirent, or for READ by datalen bytes.
 *
 * Structs use fixed-width fields with manual padding so the Rust daemon mirrors
 * the layout with #[repr(C)].
 */
#ifndef SWVFS_PROTO_H
#define SWVFS_PROTO_H

#ifdef __KERNEL__
#include <linux/types.h>
#endif

#define SWVFS_OP_LOOKUP 1
#define SWVFS_OP_READDIR 2
#define SWVFS_OP_READ 3
#define SWVFS_OP_CREATE 4
#define SWVFS_OP_MKDIR 5
#define SWVFS_OP_UNLINK 6
#define SWVFS_OP_RMDIR 7
#define SWVFS_OP_SETATTR 8
#define SWVFS_OP_WRITE 9
#define SWVFS_OP_FLUSH 10
#define SWVFS_OP_RELEASE 11
#define SWVFS_OP_RENAME 12
#define SWVFS_OP_GETATTR 13
#define SWVFS_OP_SYMLINK 14 /* path1=link path, path2=target */
#define SWVFS_OP_READLINK 15 /* path1=link path; target returned as reply data */
#define SWVFS_OP_GETXATTR 16 /* path1=file, path2=name; value -> reply data */
#define SWVFS_OP_SETXATTR 17 /* path1=file, path2=name, data=value; mode=flags */
#define SWVFS_OP_LISTXATTR 18 /* path1=file; NUL-separated names -> reply data */
#define SWVFS_OP_LINK 19 /* path1=existing target, path2=new link path */
#define SWVFS_OP_MKNOD 20 /* path1=node; mode=full st_mode; size=encoded rdev */
#define SWVFS_OP_STATFS 21 /* path1="/"; swvfs_statfs returned as reply data */
#define SWVFS_OP_LOCK 22 /* path1=file; advisory lock via the filer (distributed).
			  * mode=op (0 TRY_LOCK, 1 UNLOCK), uid=type (1 read, 2 write,
			  * 3 unlock), gid=holder pid, offset=range start, size=range
			  * end (inclusive; ~0 = EOF), mtime_sec=owner id, valid bit
			  * SWVFS_LOCK_FLOCK set for flock. reply.error: 0 granted/ok,
			  * -EAGAIN on conflict. */
#define SWVFS_OP_RESOLVE 23 /* resolve a (possibly renamed) NFS handle to its
			     * current path via the daemon's forwarding index
			     * (docs/nfs-stale-inode.md). path1 = the handle's
			     * encoded path, offset = its inode, mode = kind
			     * (0 file, 1 directory). Reply: verified current path
			     * as reply data, or error -ESTALE. Best-effort: the
			     * kernel falls back to ESTALE, never a wrong object
			     * (it re-checks the inode after walking the answer). */
/* A handle of path1 was given to an NFS client: offset = its inode number. The
 * daemon has the filer find the object by that number, so that the handle is
 * good after renames. One that does not know the op answers -ENOSYS. */
#define SWVFS_OP_INDEX 24

#define SWVFS_XATTR_REMOVE 1 /* req.valid bit: removexattr (value absent) */
#define SWVFS_RELEASE_KEEP 1 /* req.valid bit: others write the file, so keep
			      * what cannot be saved */
#define SWVFS_EXPECT_DIR 2 /* req.valid bit on SETXATTR: expected_ino is a
			    * directory generation, not a file inode (req.mode is
			    * taken by the xattr flags, so the type rides here). */
#define SWVFS_CREATE_EXCL 1 /* req.valid bit on CREATE: fail (EEXIST) if present */
#define SWVFS_LOCK_FLOCK 1 /* req.valid bit on LOCK: flock-style (vs fcntl) */
#define SWVFS_LOCK_TRY 0 /* req.mode on LOCK: try to acquire (non-blocking) */
#define SWVFS_LOCK_UNLOCK 1 /* req.mode on LOCK: release */
#define SWVFS_LOCK_GETLK 2 /* req.mode on LOCK: report a conflict, if any.
			    * reply: nentries=1 + attr{mode=type(1rd/2wr/3unlock),
			    * size=start, mtime_sec=end, uid=pid} if a conflict
			    * exists, else nentries=0. */

/* req.mode on GETATTR: the type the handle expects, so the daemon rejects a
 * type change before comparing identity (a file crafted with inode == an old
 * directory generation must not satisfy a directory handle). 0 = an older
 * kernel that sent no type (daemon infers from the entry). */
#define SWVFS_GETATTR_FILE 1 /* expected a file; expected_ino is its inode */
#define SWVFS_GETATTR_DIR 2  /* expected a dir; expected_ino is its generation */

/* SETATTR field mask (req.valid) */
#define SWVFS_SET_MODE (1u << 0)
#define SWVFS_SET_UID (1u << 1)
#define SWVFS_SET_GID (1u << 2)
#define SWVFS_SET_SIZE (1u << 3)
#define SWVFS_SET_MTIME (1u << 4)
#define SWVFS_SET_ATIME (1u << 5)

/* Big enough to hold the FS-relative path the kernel reconstructs from a
 * dentry. This must exceed POSIX PATH_MAX (4096): a syscall path argument is
 * itself capped at PATH_MAX *relative to cwd*, but our reconstructed absolute
 * (in-mount) path is cwd-depth + that argument, so it can approach 2*PATH_MAX.
 * The +1-over-PATH_MAX case is still rejected by the VFS getname() before it
 * reaches us, so this only needs to be large enough not to false-fail. */
#define SWVFS_PATH_MAX 8192
#define SWVFS_NAME_MAX 255
#define SWVFS_NAME_BUF 256
#define SWVFS_MAX_DIRENTS 32 /* legacy READDIR batch, assumed when req.size == 0 */
#define SWVFS_MAX_WRITE (1u << 20)

/*
 * Optional io_uring_cmd transport (a ublk-style ring). The daemon drives the
 * channel with IORING_OP_URING_CMD SQEs (IORING_SETUP_SQE128) instead of
 * read()/write() syscalls; the read()/write() fops remain as a fallback and the
 * transport is latched per open(). See kernel/IOURING_RING.md.
 *
 * cmd_op values (the io_uring_cmd cmd_op field):
 *   FETCH            - park to receive one request into buf_addr.
 *   COMMIT_AND_FETCH - ingest the reply in buf_addr, then re-park for the next.
 *
 * The inline SQE cmd[] payload is struct swvfs_uring_cmd (24 B; fits the 80 B
 * SQE128 cmd area). One slot buffer per slot index holds the request (kernel
 * writes it) and later the reply (kernel reads it); it must be >= SWVFS_RING_BUF
 * bytes so it holds the largest request or reply.
 *
 * CQE result (io_uring_cmd_done ret): > 0 a request of that many bytes was
 * delivered into buf_addr; -ENODEV the channel is shutting down (exit); other
 * < 0 the fetch failed, re-submit FETCH for the slot.
 */
#define SWVFS_URING_FETCH 1
#define SWVFS_URING_COMMIT_AND_FETCH 2
#define SWVFS_RING_QD 256 /* slots = max concurrent in-flight upcalls */

/* Per-slot buffer floor: holds the largest request (88 B header + two paths +
 * a full WRITE payload) or the largest reply (96 B header + 1 MiB READ data). */
#define SWVFS_RING_BUF \
	(88u + 2u * SWVFS_PATH_MAX + SWVFS_MAX_WRITE)

struct swvfs_uring_cmd {
	__u64 buf_addr; /* slot buffer; request written here, reply read from here */
	__u32 buf_len; /* must be >= SWVFS_RING_BUF */
	__u32 slot; /* 0..SWVFS_RING_QD-1, daemon-owned slot index */
	__u32 reply_len; /* COMMIT: total reply bytes in buf_addr (96 + data) */
	__u32 _pad;
}; /* 24 bytes */

/* In swvfs_attr.mode of a directory: `ino` is the number stored with it, which
 * a rename keeps, and not a hash of its path. A daemon sends it only to a module
 * with "stored-dir-ino" among the features of /proc/fs/seaweedvfs/status. */
#define SWVFS_MODE_STORED_INO (1u << 31)
/* In swvfs_attr.mode of a file: it has no security.capability, so a write has
 * none to remove. An older module ignores it. */
#define SWVFS_MODE_NO_CAPS (1u << 30)

/* RESOLVE mode: what the inode number in the offset is */
#define SWVFS_RESOLVE_FILE 0 /* a file's */
#define SWVFS_RESOLVE_DIR_GEN 1 /* a directory's generation, or 0 */
#define SWVFS_RESOLVE_DIR 2 /* a directory's stored number */

struct swvfs_attr {
	__u64 ino;
	__u64 size;
	__s64 mtime_sec;
	__s64 ctime_sec;
	__s64 atime_sec;
	__u32 mode; /* Linux st_mode (type | perm) */
	__u32 uid;
	__u32 gid;
	__u32 nlink;
	__u32 rdev; /* device (new_encode_dev); for DIRECTORIES: the 32-bit
		     * generation (fold of the filer's stored inode) -> kernel
		     * i_generation -> directory handles. 0 = unknown.
		     * For regular files and symlinks: a hash of the hard link id,
		     * which all names of the file have and a copy does not, or 0
		     * without one. A daemon sends it only to a module with
		     * "link-id" among its features. */
	__u32 mtime_nsec;
	__u32 ctime_nsec;
	__u32 atime_nsec;
}; /* 72 bytes */

struct swvfs_dirent {
	struct swvfs_attr attr; /* full attrs so readdir can prime the dcache */
	__u32 type; /* DT_* */
	__u32 namelen;
	char name[SWVFS_NAME_BUF];
}; /* 336 bytes */

struct swvfs_req {
	__u64 tag;
	__u64 offset; /* READDIR cookie / READ|WRITE byte offset / RESOLVE inode */
	__u64 size; /* READ count / SETATTR new size / READDIR: max dirents the
		     * kernel's reply buffer accepts (0 = a pre-negotiation
		     * kernel: send SWVFS_MAX_DIRENTS) */
	__s64 mtime_sec; /* SETATTR */
	__s64 atime_sec; /* SETATTR */
	__u32 op;
	__u32 plen1; /* bytes of path1 after the header (the target/old path) */
	__u32 plen2; /* bytes of path2 (RENAME new path), else 0 */
	__u32 dlen; /* bytes of WRITE data, else 0 */
	__u32 valid; /* SETATTR field mask (SWVFS_SET_*) */
	__u32 mode; /* CREATE/MKDIR/SETATTR mode */
	__u32 uid; /* CREATE/MKDIR/SETATTR */
	__u32 gid; /* CREATE/MKDIR/SETATTR */
	__u32 mtime_nsec; /* SETATTR */
	__u32 atime_nsec; /* SETATTR */
	/* READ/WRITE/SETATTR/GETATTR/SETXATTR (files)/LINK (source): the inode the
	 * kernel expects `path1` to name. 0 = don't check (older kernels sent
	 * zeroed padding here — wire-compatible). The daemon replies -ESTALE when
	 * the path meanwhile names a different object (and refuses to attach a
	 * write session/flush, an attr/xattr change, or a new hard link to it), so
	 * a pre-invalidation cached dentry or a stale NFS handle can neither read,
	 * write, stat, truncate/chmod, set an xattr on, nor link onto a recreated
	 * file. Reads and getattr additionally REPOINT through the forwarding index
	 * when the identified object still lives elsewhere (unlinked hard link with
	 * survivors). */
	__u64 expected_ino;
	/* followed by: path1[plen1], path2[plen2], data[dlen] */
}; /* 88 bytes header */

struct swvfs_statfs {
	__u64 blocks; /* f_blocks (in bsize units) */
	__u64 bfree; /* f_bfree */
	__u64 bavail; /* f_bavail */
	__u64 files; /* f_files */
	__u64 ffree; /* f_ffree */
	__u32 bsize; /* f_bsize */
	__u32 namelen; /* f_namelen */
}; /* 48 bytes; STATFS returns this as the reply data payload */

/* Daemon -> kernel messages reuse this struct. Normally it's a reply matched to
 * an in-flight request by `tag` (always >= 2). A write with `tag == 0` is instead
 * an unsolicited cache-invalidation push: `attr.ino` names the inode whose
 * metadata/data changed on another client, so the kernel drops it from the attr
 * and page caches. The daemon's metadata subscription emits these. */

/* nentries of a reply to WRITE, FLUSH, RELEASE and a SETATTR of the size: whether
 * the daemon still has changes of the inode to save, under any path, which it
 * loses if it goes away. eof and datalen are the halves of a count that grows
 * with each such answer, as replies can overtake each other. 0 is a daemon that
 * does not say. A tag-0 push with SWVFS_SAVED tells the same before the daemon
 * exits; an older module takes it for an invalidation.
 *
 * The module relies on the daemon for this: replies for one path come in the
 * order of the requests, so a failed RELEASE comes after the writes that it
 * drops. A FLUSH keeps what it could not save, unless it fails with ESTALE. And
 * only a file open for writing has unsaved changes: a RELEASE saves or drops
 * them (unless it has SWVFS_RELEASE_KEEP, and says that they are unsaved), and
 * without a write buffer a truncate is saved at once. */
#define SWVFS_SAVED 1
#define SWVFS_UNSAVED 2
struct swvfs_reply {
	__u64 tag;
	struct swvfs_attr attr; /* LOOKUP/GETATTR result; ino = target on a tag-0 push */
	__s32 error; /* 0 ok, else -errno */
	__u32 nentries; /* READDIR: entries that follow this header */
	__u32 eof; /* READDIR: 1 if this batch reaches end of dir */
	__u32 datalen; /* READ: data bytes that follow this header */
}; /* 96 bytes */

#endif /* SWVFS_PROTO_H */
