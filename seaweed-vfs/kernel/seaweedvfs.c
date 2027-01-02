// SPDX-License-Identifier: GPL-2.0
/*
 * seaweedvfs - a Linux kernel filesystem client for SeaweedFS.
 *
 * A registered in-kernel filesystem whose operations are served by a userspace
 * daemon over the /dev/seaweedvfs character device. The kernel owns the VFS
 * (inodes, dentries, page cache) and does zero networking; the daemon does all
 * SeaweedFS I/O.
 *
 * Path-based / stateless: every request carries the FS-relative path(s) of its
 * target (reconstructed from dentries via dentry_path_raw), so the daemon keeps
 * no inode map and a daemon restart is transparent. Inode numbers are a stable
 * hash of the path, computed by the daemon and returned in replies. See
 * swvfs_proto.h.
 *
 * Kernel modules link the Linux kernel and are GPL-2.0; the rest of the
 * seaweed-vfs project is Apache-2.0.
 */

#include <linux/atomic.h>
#include <linux/backing-dev.h>
#include <linux/completion.h>
#include <linux/cred.h>
#include <linux/dcache.h>
#include <linux/delay.h>
#include <linux/exportfs.h>	/* struct export_operations (NFS export) */
#include <linux/falloc.h>	/* FALLOC_FL_* */
#if __has_include(<linux/filelock.h>)
#include <linux/filelock.h>	/* split out of fs.h in 6.5; absent on older LTS */
#endif
#include <linux/fs.h>
#include <linux/fs_context.h>
#include <linux/hashtable.h>
#include <linux/init.h>
#include <linux/kernel.h>
#include <linux/kref.h>
#include <linux/list.h>
#include <linux/math64.h>	/* div64_u64 for the /proc status averages */
#include <linux/miscdevice.h>
#include <linux/module.h>
#include <linux/mutex.h>
#include <linux/namei.h>	/* lookup_one_len_unlocked / lookup_noperm_unlocked */
#include <linux/rcupdate.h>	/* rcu_barrier() before kmem_cache_destroy in exit */
#include <linux/sched.h>
#include <linux/sched/task.h>
#include <linux/pagemap.h>
#include <linux/proc_fs.h>
#include <linux/seq_file.h>
#include <linux/slab.h>
#include <linux/statfs.h>
#include <linux/string.h>
#include <linux/hash.h>		/* hash_64 for the iget identity chain */
#include <linux/stringhash.h>	/* full_name_hash for the iget identity key */
#include <linux/uaccess.h>
#include <linux/uidgid.h>
#include <linux/uio.h>
#include <linux/overflow.h>
#include <linux/wait.h>
#include <linux/workqueue.h>
#include <linux/xattr.h>

#include "swvfs_proto.h"
#include "compat.h"

#ifdef SWVFS_HAVE_URING
#include <linux/io_uring/cmd.h>
#else
struct io_uring_cmd;	/* fwd-decl only: swvfs_slot keeps a pointer to it */
#endif

/* When set (insmod distributed_locks=1), advisory locks (flock) are routed
 * through the daemon to the filer's lock service so they hold across mounts;
 * otherwise the VFS handles them locally (single-node, the default). */
static bool distributed_locks;
module_param(distributed_locks, bool, 0444);
MODULE_PARM_DESC(distributed_locks,
		 "route advisory locks (flock) through the filer for cross-mount locking");

#define SEAWEEDVFS_VERSION "0.2.11"
#define SEAWEEDVFS_MAGIC 0x53574653 /* "SWFS" */
#define SEAWEEDVFS_ROOT_INO 1
#define SWVFS_TIMEOUT_MS 30000
#define SWVFS_READAHEAD_MAX (1024 * 1024) /* bytes per READ upcall */
#define SWVFS_RA_PAGES (4 * 1024 * 1024 / PAGE_SIZE) /* 4 MiB read-ahead window
						       * = 4 concurrent 1 MiB upcalls */
/* Attr cache validity before a getattr re-fetches from the filer. The daemon's
 * metadata subscription push-invalidates changed inodes in ~ms, so this is only
 * a backstop for the gaps the subscription can't cover (startup, a reconnect
 * window, a dropped invalidation) — hence seconds, not the old sub-second TTL. */
#define SWVFS_ATTR_TTL_MS 30000
#define SWVFS_WRITE_WINDOW 4 /* concurrent WRITE upcalls per writer; bounds
			      * in-flight payload to 4 MiB, mirroring the 4 MiB
			      * read-ahead window. The daemon applies same-file
			      * writes in arrival order, so this only overlaps
			      * channel round-trips, never reorders data. */
#define SWVFS_READDIR_BATCH 128 /* dirents requested per READDIR upcall
				  * (advertised in req.size). The daemon caps by
				  * its own limit; older daemons ignore it and
				  * send SWVFS_MAX_DIRENTS (32). ~43 KiB reply,
				  * well within the ring slot buffer. */

/* inode/time/uid helpers come from linux/fs.h; current_fsuid from linux/cred.h. */

/* ------------------------------------------------------------------ */
/* Channel: kernel <-> userspace daemon                               */
/* ------------------------------------------------------------------ */

struct swvfs_request {
	struct list_head list;
	u64 tag;
	unsigned long start; /* submit time (jiffies) for the status latency counters */
	u64 changes; /* swvfs_changes at submit time */
	struct swvfs_req req; /* header */
	char *payload; /* path1|path2|data sent after the header, or NULL */
	u32 payload_len;
	struct swvfs_reply reply;
	struct swvfs_dirent *dirents; /* READDIR reply batch, or NULL */
	u32 max_dirents;
	void *data; /* READ reply buffer, or NULL */
	u32 max_data;
	struct swvfs_inode *si; /* the reply says if its changes are saved */
	bool told; /* fsync() or close() returns its error */
	bool on_pending;
	bool on_inflight;
	bool answered;
	struct completion done;
	struct kref refcount; /* 1 = caller's ref; a ring cb takes a transient ref
			       * across its lockless copy so a concurrent
			       * swvfs_wait() timeout cannot free r mid-copy. */
};

static DEFINE_MUTEX(swvfs_lock);
static LIST_HEAD(swvfs_pending);  /* awaiting delivery to the daemon */
static LIST_HEAD(swvfs_inflight); /* delivered, awaiting a reply */
static DECLARE_WAIT_QUEUE_HEAD(swvfs_read_wq);
static atomic64_t swvfs_tag = ATOMIC64_INIT(1);
static bool swvfs_connected;

/* ------------------------------------------------------------------ */
/* Introspection counters, served via /proc/fs/seaweedvfs/status      */
/* ------------------------------------------------------------------ */

#define SWVFS_NR_OPS (SWVFS_OP_INDEX + 1) /* opcodes are 1..SWVFS_OP_INDEX */

struct swvfs_op_stats {
	atomic64_t submitted;
	atomic64_t errors;   /* completed with a negative reply/channel error */
	atomic64_t timeouts; /* waits that hit SWVFS_TIMEOUT_MS */
	atomic64_t lat_ms;   /* cumulative submit-to-complete wait, ms */
};
static struct swvfs_op_stats swvfs_stats[SWVFS_NR_OPS];
static atomic64_t swvfs_stat_connects;    /* daemon connections since load */
static atomic64_t swvfs_stat_notconn;     /* submits refused: no daemon */
static atomic64_t swvfs_stat_inval_push;  /* tag-0 invalidation pushes received */
static atomic64_t swvfs_stat_inval_inode; /* cached inodes dropped by them and by other mounts */
static unsigned long swvfs_connect_jiffies; /* when the daemon connected */

/* Account a request's completion (or timeout/interrupt) for /proc status. */
static void swvfs_stat_done(struct swvfs_request *r, int err)
{
	u32 op = r->req.op < SWVFS_NR_OPS ? r->req.op : 0;
	struct swvfs_op_stats *s = &swvfs_stats[op];

	atomic64_add(jiffies_to_msecs(jiffies - r->start), &s->lat_ms);
	if (err == -ETIMEDOUT)
		atomic64_inc(&s->timeouts);
	else if (err < 0)
		atomic64_inc(&s->errors);
}

/* Workqueue for asynchronous read-ahead: a window's folios are fetched off the
 * read path so the fetch overlaps the application consuming earlier pages. */
static struct workqueue_struct *swvfs_ra_wq;

/* Optional io_uring_cmd (ublk-style) ring transport — a fast path beside the
 * read()/write() fops; see kernel/IOURING_RING.md. All of it is guarded by
 * swvfs_lock. The transport is latched per open: a daemon uses either the ring
 * or read()/write(), never both (both pop swvfs_pending, so memory-safe either
 * way, but mixing would break the FIFO ordering mutations/READDIR rely on). */
struct swvfs_slot {
	struct io_uring_cmd *cmd; /* parked cmd owning this slot, else NULL (the
				   * single claim token for exactly-once completion) */
	u64 buf_addr;
	u32 buf_len;
	bool scheduled; /* a task_work cb is already queued for this slot's cmd */
};

/* Stashed in io_uring_cmd.pdu[32] during ->uring_cmd; read by the cbs and the
 * cancel handler (which must not touch cmd->sqe — it is NULLed on cancel). */
struct swvfs_cmd_pdu {
	u32 slot;
	u32 reply_len;
	u64 buf_addr;
	u32 buf_len;
};

static struct swvfs_slot swvfs_slots[SWVFS_RING_QD];
static struct task_struct *swvfs_daemon; /* pinned ring-driver task, or NULL */
static enum { SWVFS_TP_NONE, SWVFS_TP_LEGACY, SWVFS_TP_RING } swvfs_transport;
/* Mounted superblocks, so a daemon-pushed invalidation reaches the cached inode
 * in every mount (inode numbers are hash(path), shared across mounts of the same
 * filer; a single global pointer invalidated only the most recent mount).
 * swvfs_sb_sem guards the list: an invalidation holds it for read across the whole
 * ilookup..iput so a sb can't be torn down underneath it (an inode ref does NOT
 * pin the sb — evict_inodes just warns and proceeds); fill_super/kill_sb take it
 * for write. Each sb's link hangs off sb->s_fs_info. */
struct swvfs_mount {
	struct list_head node;
	struct super_block *sb;
};
static LIST_HEAD(swvfs_mounts);
static DECLARE_RWSEM(swvfs_sb_sem);

/* Orders the writes to a file from all mounts, as an append asks for the size and
 * then writes there. Of the inodes in swvfs_writers with one number. */
struct swvfs_write_order {
	struct mutex lock;
	unsigned int users; /* under swvfs_lock */
};

/* Orders the changes of the names of a file from all mounts, by inode number: the
 * link count that is asked for before a name goes has to be right until then. */
static struct mutex swvfs_names_locks[256];

static struct mutex *swvfs_names_lock(const struct inode *inode)
{
	return &swvfs_names_locks[hash_64(inode->i_ino, 8)];
}

/* Per-inode state beyond the generic struct inode. cache_gen counts invalidations
 * pushed for this inode, and its writes and setattrs; a slow getattr upcall snapshots it before the call and
 * re-checks after, dropping a reply that raced an invalidation instead of
 * re-stamping stale attrs as fresh (see seaweedvfs_getattr). */
struct swvfs_inode {
	struct inode vfs_inode;
	atomic_t cache_gen;
	bool owner_outdated; /* more than names changed: i_mode and i_gid may be old */
	u64 ident; /* iget identity tiebreak (parent ino ^ name hash) for
		    * DIRECTORIES whose ino is a path hash: tells two colliding
		    * paths apart so they never fuse into one inode. 0 for files
		    * and directories with a stored ino (it is alias-shared/
		    * rename-stable — see swvfs_iget_key) and the root, except
		    * for copies (see swvfs_cached_inode). */
	bool stored; /* a directory whose ino is the stored one */
	u32 link_id; /* the same for all names of a hard-linked file, or 0 */
	s64 indexed; /* daemon connection told of a handle (SWVFS_OP_INDEX), or 0 */
	/* Files open for writing. While there are some, the inode is in
	 * swvfs_writers, and unsaved says if the daemon has changes that it loses
	 * if it goes away, as of its count; told, if an fsync() or close() has
	 * failed since the last of them. Under swvfs_lock. */
	unsigned int writers;
	unsigned int closing; /* those of them whose RELEASE is under way */
	struct hlist_node writers_node;
	struct swvfs_write_order *order;
	bool unsaved;
	bool told;
	u64 save_count;
	bool fetched; /* the times are from the daemon, and not of a write here */
	struct mutex flock_lock; /* see seaweedvfs_flock */
};
static struct kmem_cache *swvfs_inode_cachep;

/* Counts the changes that the mounts are told of, and has the count of the last one
 * by inode number: a reply to a request from before it is not to be cached as
 * fresh, also if the inode was in no cache by then. Numbers may share a slot,
 * which only makes a getattr fetch once more. */
static atomic64_t swvfs_changes = ATOMIC64_INIT(0);
static atomic64_t swvfs_last_change[1024];

static atomic64_t *swvfs_change_slot(u64 ino)
{
	return &swvfs_last_change[hash_64(ino, 10)];
}

static void swvfs_note_change(u64 ino)
{
	s64 n = atomic64_inc_return(&swvfs_changes);
	atomic64_t *slot = swvfs_change_slot(ino);
	s64 last = atomic64_read(slot);

	while (last < n && !atomic64_try_cmpxchg(slot, &last, n))
		;
	smp_mb(); /* pairs with swvfs_changed_since() */
}

/* Call with the inode in the cache: a change is either seen here, or finds it. */
static bool swvfs_changed_since(u64 ino, u64 changes)
{
	smp_mb();
	return atomic64_read(swvfs_change_slot(ino)) > (s64)changes;
}

/* The inodes open for writing in all mounts, by number: the daemon shares its
 * buffers between the mounts. Under swvfs_lock. */
static DEFINE_HASHTABLE(swvfs_writers, 10);

static inline struct swvfs_inode *SWVFS_I(struct inode *inode)
{
	return container_of(inode, struct swvfs_inode, vfs_inode);
}

static void swvfs_kick(void);
static struct inode *swvfs_next_inode(struct super_block *sb, u64 ino, u64 *from);

/* Allocate a request for `op` carrying path1 (+ optional path2, data). */
static struct swvfs_request *swvfs_make_req(u32 op, const char *p1, size_t l1,
					    const char *p2, size_t l2,
					    const void *d, size_t dl)
{
	struct swvfs_request *r = kzalloc(sizeof(*r), GFP_KERNEL);

	if (!r)
		return NULL;
	kref_init(&r->refcount);
	r->req.op = op;
	r->req.plen1 = l1;
	r->req.plen2 = l2;
	r->req.dlen = dl;
	r->payload_len = l1 + l2 + dl;
	if (r->payload_len) {
		r->payload = kvmalloc(r->payload_len, GFP_KERNEL);
		if (!r->payload) {
			kfree(r);
			return NULL;
		}
		memcpy(r->payload, p1, l1);
		if (l2)
			memcpy(r->payload + l1, p2, l2);
		if (dl)
			memcpy(r->payload + l1 + l2, d, dl);
	}
	return r;
}

static void swvfs_req_release(struct kref *kref)
{
	struct swvfs_request *r = container_of(kref, struct swvfs_request, refcount);

	kvfree(r->payload);
	kvfree(r->dirents); /* kvmalloc'd (a full readdir batch) */
	kvfree(r->data); /* may be kvmalloc'd (large READ buffers) */
	kfree(r);
}

static void swvfs_free_req(struct swvfs_request *r)
{
	if (r)
		kref_put(&r->refcount, swvfs_req_release);
}

/* Allocate a request whose single path is that of `dentry`. */
static struct swvfs_request *swvfs_req_from_dentry(u32 op, struct dentry *dentry)
{
	char *buf = kmalloc(SWVFS_PATH_MAX, GFP_KERNEL);
	struct swvfs_request *r;
	char *p;

	if (!buf)
		return ERR_PTR(-ENOMEM);
	p = dentry_path_raw(dentry, buf, SWVFS_PATH_MAX);
	if (IS_ERR(p)) {
		kfree(buf);
		return ERR_CAST(p);
	}
	r = swvfs_make_req(op, p, strlen(p), NULL, 0, NULL, 0);
	kfree(buf);
	return r ? r : ERR_PTR(-ENOMEM);
}

/* Take up, in every mount, what a reply or a push says of the inode's changes.
 * Replies can overtake each other, so the count decides which is newer. Under
 * swvfs_lock. */
static void swvfs_note_saved(u64 ino, const struct swvfs_reply *hdr)
{
	u64 count = (u64)hdr->eof << 32 | hdr->datalen;
	struct swvfs_inode *si;

	if (!hdr->nentries)
		return;
	hash_for_each_possible(swvfs_writers, si, writers_node, ino) {
		if (si->vfs_inode.i_ino != ino || count <= si->save_count)
			continue;
		si->save_count = count;
		si->unsaved = hdr->nentries == SWVFS_UNSAVED;
	}
}

/* The daemon dropped changes that it could not save: the next fsync() and close()
 * of the inode fail in every mount. After the last close of a mount, which is
 * `released`, that is for who opens it next, unless it was told. Under
 * swvfs_lock. */
static void swvfs_note_lost(u64 ino, struct swvfs_inode *released)
{
	struct swvfs_inode *si;

	hash_for_each_possible(swvfs_writers, si, writers_node, ino) {
		if (si->vfs_inode.i_ino == ino && si->unsaved &&
		    (si != released || si->writers > 1 || !si->told))
			mapping_set_error(si->vfs_inode.i_mapping, -EIO);
	}
}

/* Done with the reply and not by the waiter, so that it is before a daemon that
 * answers and exits is gone. Under swvfs_lock. */
static void swvfs_track_reply(struct swvfs_request *r)
{
	struct swvfs_inode *si;
	u64 ino;

	if (!r->si)
		return;
	ino = r->si->vfs_inode.i_ino;
	/* A release drops the daemon's buffer even if it could not save it, unless
	 * told to keep it, and both drop one whose file was replaced. UNSAVED can
	 * be about a copied bucket's file with this number. */
	if (r->req.op == SWVFS_OP_RELEASE && r->reply.error) {
		if (!(r->req.valid & SWVFS_RELEASE_KEEP) ||
		    r->reply.error == -ESTALE ||
		    r->reply.nentries != SWVFS_UNSAVED)
			swvfs_note_lost(ino, r->si);
	} else if (r->req.op == SWVFS_OP_FLUSH) {
		if (r->reply.error == -ESTALE)
			swvfs_note_lost(ino, NULL);
		if (r->reply.error && r->told)
			r->si->told = true;
	} else if (r->req.op != SWVFS_OP_RELEASE) {
		hash_for_each_possible(swvfs_writers, si, writers_node, ino) {
			if (si->vfs_inode.i_ino == ino)
				si->told = false;
		}
	}
	swvfs_note_saved(ino, &r->reply);
}

/* The daemon is gone, and with it what it had not saved: the next fsync() and
 * close() of these files fail. Under swvfs_lock. */
static void swvfs_track_disconnect(void)
{
	struct swvfs_inode *si;
	int bkt;

	hash_for_each(swvfs_writers, bkt, si, writers_node) {
		if (si->unsaved) {
			pr_warn_ratelimited("seaweedvfs: unsaved writes to inode %llu were lost with the daemon\n",
					    (unsigned long long)si->vfs_inode.i_ino);
			mapping_set_error(si->vfs_inode.i_mapping, -EIO);
		}
		si->unsaved = false;
		si->save_count = 0;
	}
}

/* Whether a file of the inode is open for writing, in any mount, that is not being
 * closed. Under swvfs_lock. */
static bool swvfs_has_writers(u64 ino)
{
	struct swvfs_inode *si;

	hash_for_each_possible(swvfs_writers, si, writers_node, ino) {
		if (si->vfs_inode.i_ino == ino && si->writers > si->closing)
			return true;
	}
	return false;
}

/* Queue a request for the daemon without blocking. Returns 0, or -ENOTCONN if
 * no daemon is connected. Pairs with swvfs_wait(); several requests can be in
 * flight at once (the daemon, which is concurrent, replies by tag). */
static int swvfs_submit(struct swvfs_request *r)
{
	mutex_lock(&swvfs_lock);
	if (!swvfs_connected) {
		mutex_unlock(&swvfs_lock);
		atomic64_inc(&swvfs_stat_notconn);
		return -ENOTCONN;
	}
	r->tag = atomic64_inc_return(&swvfs_tag);
	r->req.tag = r->tag;
	r->start = jiffies;
	r->changes = atomic64_read(&swvfs_changes);
	atomic64_inc(&swvfs_stats[r->req.op < SWVFS_NR_OPS ? r->req.op : 0]
			      .submitted);
	r->answered = false;
	init_completion(&r->done);
	/* Not earlier: who opens the file later also writes after this RELEASE. */
	if (r->req.op == SWVFS_OP_RELEASE &&
	    swvfs_has_writers(r->si->vfs_inode.i_ino))
		r->req.valid = SWVFS_RELEASE_KEEP;
	list_add_tail(&r->list, &swvfs_pending);
	r->on_pending = true;
	mutex_unlock(&swvfs_lock);

	wake_up_interruptible(&swvfs_read_wq); /* legacy read() transport */
	swvfs_kick(); /* ring transport: hand off to a parked uring_cmd, if any */
	return 0;
}

/* Block for a submitted request's reply. Returns reply.error (<= 0) or a
 * negative errno on timeout/interrupt. */
static int swvfs_wait(struct swvfs_request *r)
{
	unsigned long timeout = msecs_to_jiffies(SWVFS_TIMEOUT_MS);
	long left;
	int err;

	/* A kill does not end the wait for a RELEASE: one that is not delivered
	 * leaves the daemon's buffer behind, and only the reply says whether the
	 * buffer was saved. */
	if (r->req.op == SWVFS_OP_RELEASE)
		left = wait_for_completion_timeout(&r->done, timeout);
	else
		left = wait_for_completion_killable_timeout(&r->done, timeout);

	if (left > 0) {
		err = r->reply.error;
	} else {
		mutex_lock(&swvfs_lock);
		if (r->answered) {
			err = r->reply.error;
		} else {
			if (r->on_pending || r->on_inflight)
				list_del_init(&r->list);
			r->on_pending = false;
			r->on_inflight = false;
			r->answered = true;
			err = left == 0 ? -ETIMEDOUT : -EINTR;
		}
		mutex_unlock(&swvfs_lock);
	}
	swvfs_stat_done(r, err);
	return err;
}

/* Submit a request and block for the daemon's reply. */
static int swvfs_send(struct swvfs_request *r)
{
	int err = swvfs_submit(r);

	return err ? err : swvfs_wait(r);
}

static ssize_t swvfs_dev_read(struct file *f, char __user *buf, size_t len,
			      loff_t *off)
{
	struct swvfs_request *r;
	size_t total;

	if (len < sizeof(struct swvfs_req))
		return -EINVAL;

	mutex_lock(&swvfs_lock);
	if (swvfs_transport == SWVFS_TP_RING) {
		mutex_unlock(&swvfs_lock);
		return -EBUSY; /* this daemon already chose the io_uring transport */
	}
	swvfs_transport = SWVFS_TP_LEGACY;
	while (list_empty(&swvfs_pending)) {
		mutex_unlock(&swvfs_lock);
		if (wait_event_interruptible(swvfs_read_wq,
					     !list_empty(&swvfs_pending)))
			return -EINTR;
		mutex_lock(&swvfs_lock);
	}
	r = list_first_entry(&swvfs_pending, struct swvfs_request, list);
	list_del_init(&r->list);
	r->on_pending = false;
	list_add_tail(&r->list, &swvfs_inflight);
	r->on_inflight = true;
	kref_get(&r->refcount); /* pin across the lockless copy_to_user below */
	mutex_unlock(&swvfs_lock);

	/*
	 * Copy with swvfs_lock DROPPED. It can sleep (page fault), and if the
	 * daemon's read buffer is a private (COW) mapping of a file on this same
	 * mount, the fault recurses into read_folio -> swvfs_submit ->
	 * mutex_lock(&swvfs_lock) and self-deadlocks. The kref keeps r alive even
	 * if swvfs_send() times out and its caller returns meanwhile (the free is
	 * deferred to swvfs_req_release). Mirrors __swvfs_deliver (the ring path).
	 */
	total = sizeof(r->req) + r->payload_len;
	if (len < total)
		goto efault;
	if (copy_to_user(buf, &r->req, sizeof(r->req)))
		goto efault;
	if (r->payload_len &&
	    copy_to_user(buf + sizeof(r->req), r->payload, r->payload_len))
		goto efault;
	kref_put(&r->refcount, swvfs_req_release);
	return total;

efault:
	mutex_lock(&swvfs_lock);
	if (r->on_inflight && !r->answered) {
		list_del_init(&r->list);
		r->on_inflight = false;
		r->reply.error = -EIO;
		r->answered = true;
		complete(&r->done);
	}
	mutex_unlock(&swvfs_lock);
	kref_put(&r->refcount, swvfs_req_release);
	return -EFAULT;
}

/* Replies to requests from before now are not to be applied to the inode. */
static void swvfs_outdate_replies(struct inode *inode)
{
	spin_lock(&inode->i_lock);
	atomic_inc(&SWVFS_I(inode)->cache_gen);
	spin_unlock(&inode->i_lock);
}

/* The next getattr re-fetches. Also for a link count that was changed here, as a
 * change through another name or mount may be in it already, or not yet. */
static void swvfs_outdate_attr(struct inode *inode)
{
	spin_lock(&inode->i_lock);
	atomic_inc(&SWVFS_I(inode)->cache_gen);
	inode->i_private = NULL;
	spin_unlock(&inode->i_lock);
}

/* Also the next create in it does. The mark comes last: a getattr from before could
 * remove it. */
static void swvfs_outdate_owner(struct inode *inode)
{
	swvfs_outdate_attr(inode);
	WRITE_ONCE(SWVFS_I(inode)->owner_outdated, true);
}

static void swvfs_drop_cached(struct inode *inode)
{
	swvfs_outdate_owner(inode);
	/* another client may have set capabilities, which a write has to remove */
	inode_set_flags(inode, 0, S_NOSEC);
	invalidate_inode_pages2_range(inode->i_mapping, 0, -1);
}

/* Daemon-pushed cache invalidation (a write whose tag is 0, which is never a
 * request tag): the inode named by hdr.attr.ino changed on another client.
 *
 * For a file inode we drop its attr stamp (the next getattr re-fetches) and its
 * page cache. invalidate_inode_pages2_range (not invalidate_mapping_pages) is
 * deliberate: it locks each folio, so it waits out an in-flight read-ahead that
 * is about to install now-stale bytes, and it unmaps mmap'd folios — neither of
 * which invalidate_mapping_pages does, so that path lost races with reads/mmap.
 *
 * cache_gen is bumped first. For a file it makes getattr and in-flight reads
 * re-fetch. For a directory the same counter is its namespace generation: each
 * child dentry records the parent's gen when cached, and d_revalidate re-resolves
 * any child whose snapshot is now stale. The VFS calls d_revalidate on cached
 * dentries — positive AND negative — in the lookup and open paths (lookup_open /
 * lookup_fast), so the generation alone covers remote creates (stale negatives),
 * deletes, and renames, including names a process holds open or is looking up
 * concurrently. We deliberately do NOT shrink_dcache the subtree per event: it is
 * unnecessary given the generation check, and a single change (e.g. at the root)
 * would synchronously evict most of the mount's cache.
 *
 * invalidate_inode_pages2_range then drops the page cache (a no-op for a
 * directory mapping).
 *
 * Every mounted sb is visited (inode numbers are shared across mounts).
 * swvfs_sb_sem is held for read across the whole walk so kill_sb (which takes it
 * for write) can't free a sb while we still reference one of its inodes.
 * `changed` is the inode in the mount that made the change, which is left out.
 * With `names` only its names or those in it changed: the pages are kept, also
 * those of an open file without a name that has the number of a copy. */
static void swvfs_invalidate(u64 ino, const struct inode *changed, bool names)
{
	struct swvfs_mount *m;

	if (ino == 0)
		return;
	swvfs_note_change(ino);
	down_read(&swvfs_sb_sem);
	list_for_each_entry(m, &swvfs_mounts, node) {
		struct inode *inode;
		u64 from = 0;

		if (changed && m->sb == changed->i_sb)
			continue;
		while ((inode = swvfs_next_inode(m->sb, ino, &from))) {
			if (changed && !changed->i_nlink) {
				/* Its last name is gone: who has it open could not
				 * fetch it again. The replies come first, as one
				 * may tell of another link. */
				swvfs_outdate_replies(inode);
				if (!S_ISDIR(inode->i_mode) && inode->i_nlink > 1)
					swvfs_outdate_attr(inode);
			} else if (names) {
				swvfs_outdate_attr(inode);
			} else {
				atomic64_inc(&swvfs_stat_inval_inode);
				swvfs_drop_cached(inode);
			}
			iput(inode);
		}
	}
	up_read(&swvfs_sb_sem);
}

/* A request of this mount changed the inode, or with the second one its names or
 * those in it. The daemon only pushes what others than itself changed, so tell the
 * other mounts here. */
static void swvfs_tell_other_mounts(const struct inode *inode)
{
	swvfs_invalidate(inode->i_ino, inode, false);
}

static void swvfs_tell_of_names(const struct inode *inode)
{
	swvfs_invalidate(inode->i_ino, inode, true);
}

/* Invalidate every cached inode in one sb: bump each generation (re-fetching
 * attrs, re-resolving child names, discarding in-flight reads) and drop page
 * caches. Walks sb->s_inodes with the standard pin-the-cursor dance so the list
 * stays valid across the lock drops the per-inode work needs (cf.
 * drop_pagecache_sb). igrab skips inodes already being freed. */
static void swvfs_flush_sb(struct super_block *sb)
{
	struct inode *inode, *toput = NULL;

	spin_lock(&sb->s_inode_list_lock);
	list_for_each_entry(inode, &sb->s_inodes, i_sb_list) {
		struct inode *pinned = igrab(inode);

		if (!pinned)
			continue; /* being freed; list lock still held, cursor safe */
		spin_unlock(&sb->s_inode_list_lock);
		iput(toput);	/* release the previous iteration's anchor */
		toput = pinned;	/* keep this one pinned to anchor the cursor */
		swvfs_drop_cached(pinned);
		SWVFS_I(pinned)->link_id = 0; /* the next daemon may send none */
		cond_resched();
		spin_lock(&sb->s_inode_list_lock);
	}
	spin_unlock(&sb->s_inode_list_lock);
	iput(toput);
}

/* Drop all cached state in every mount. Called when the daemon disconnects: its
 * successor's subscription resumes from "now", so anything that changed during
 * the outage would otherwise be served stale forever. */
static void swvfs_flush_all(void)
{
	struct swvfs_mount *m;

	down_read(&swvfs_sb_sem);
	list_for_each_entry(m, &swvfs_mounts, node)
		swvfs_flush_sb(m->sb);
	up_read(&swvfs_sb_sem);
}

static ssize_t swvfs_dev_write(struct file *f, const char __user *buf,
			       size_t len, loff_t *off)
{
	struct swvfs_reply hdr;
	struct swvfs_request *r = NULL, *it;

	if (len < sizeof(hdr))
		return -EINVAL;
	if (copy_from_user(&hdr, buf, sizeof(hdr)))
		return -EFAULT;

	/* tag 0 is never a request tag (they start at 2): a message about the
	 * inode in hdr.attr.ino, not a reply. */
	if (hdr.tag == 0) {
		if (hdr.nentries == SWVFS_SAVED) {
			mutex_lock(&swvfs_lock);
			swvfs_note_saved(hdr.attr.ino, &hdr);
			mutex_unlock(&swvfs_lock);
		} else {
			atomic64_inc(&swvfs_stat_inval_push);
			swvfs_invalidate(hdr.attr.ino, NULL, false);
		}
		return len;
	}

	mutex_lock(&swvfs_lock);
	list_for_each_entry(it, &swvfs_inflight, list) {
		if (it->tag == hdr.tag) {
			r = it;
			break;
		}
	}
	if (!r) {
		mutex_unlock(&swvfs_lock);
		return -ESRCH;
	}
	/* Claim r off inflight and pin it, then DROP the lock before the data
	 * copy: copy_from_user may fault, and if the daemon's source buffer is a
	 * private (COW) mapping of a file on this same mount, the fault recurses
	 * into read_folio -> swvfs_submit -> mutex_lock(&swvfs_lock) and
	 * self-deadlocks the whole filesystem. Mirrors swvfs_commit_ingest (the
	 * ring path); a concurrent swvfs_wait() timeout can't also handle r once
	 * it is off the list, and the kref keeps it alive across the copy. */
	list_del_init(&r->list);
	r->on_inflight = false;
	kref_get(&r->refcount);
	mutex_unlock(&swvfs_lock);

	r->reply = hdr;
	if (hdr.error == 0 && r->req.op == SWVFS_OP_READDIR && hdr.nentries > 0) {
		u32 n = min_t(u32, hdr.nentries, r->max_dirents);
		size_t need = sizeof(hdr) +
			      (size_t)n * sizeof(struct swvfs_dirent);

		if (len < need || !r->dirents) {
			r->reply.error = -EIO;
			r->reply.nentries = 0;
		} else if (copy_from_user(r->dirents, buf + sizeof(hdr),
					  (size_t)n *
						  sizeof(struct swvfs_dirent))) {
			r->reply.error = -EFAULT;
			r->reply.nentries = 0;
		} else {
			r->reply.nentries = n;
		}
	} else if (hdr.error == 0 && r->data && hdr.datalen > 0) {
		/* READ/READLINK/GETXATTR/LISTXATTR: copy the reply data. */
		u32 n = min_t(u32, hdr.datalen, r->max_data);
		size_t need = sizeof(hdr) + n;

		if (len < need) {
			r->reply.error = -EIO;
			r->reply.datalen = 0;
		} else if (copy_from_user(r->data, buf + sizeof(hdr), n)) {
			r->reply.error = -EFAULT;
			r->reply.datalen = 0;
		} else {
			r->reply.datalen = n;
		}
	}

	mutex_lock(&swvfs_lock);
	if (!r->answered) {
		swvfs_track_reply(r);
		r->answered = true;
		complete(&r->done);
	}
	mutex_unlock(&swvfs_lock);
	kref_put(&r->refcount, swvfs_req_release);
	return len;
}

#ifdef SWVFS_HAVE_URING
/* ---- io_uring_cmd ring transport ------------------------------------------ */
/*
 * A ublk-style ring: the daemon arms FETCH commands that park until a request
 * is available, then commits replies with COMMIT_AND_FETCH which re-arms the
 * same slot. swvfs_submit()/swvfs_wait() and the pending/inflight lists are
 * reused unchanged; the ring is just a second delivery path. The hard part is
 * lifetime + teardown — see the invariants and lock ordering in IOURING_RING.md.
 *
 * Lock ordering: io_uring holds ctx->uring_lock across ->uring_cmd issue, the
 * task_work cbs, and the cancel walk; swvfs_lock nests strictly inside it. We
 * never hold swvfs_lock across io_uring_cmd_done or across a faulting copy in a
 * cb (the cb also holds uring_lock; faulting under two mutexes risks fs-recursion
 * self-deadlock). We kref-pin r across the lockless copy instead.
 */

/* Ingest a COMMIT reply from the daemon's slot buffer: read the 96-byte header,
 * match the inflight request by tag, copy the READDIR/READ payload, complete it.
 * Runs in the daemon's task_work (uring_lock held), so the data copy is done
 * with swvfs_lock dropped and r kref-pinned. */
static void swvfs_commit_ingest(const struct swvfs_cmd_pdu *pdu)
{
	const void __user *ubuf = (const void __user *)(unsigned long)pdu->buf_addr;
	struct swvfs_reply hdr;
	struct swvfs_request *r = NULL, *it;

	if (pdu->reply_len < sizeof(hdr) || pdu->reply_len > pdu->buf_len)
		return; /* malformed; original request will time out */
	if (copy_from_user(&hdr, ubuf, sizeof(hdr)))
		return;

	mutex_lock(&swvfs_lock);
	list_for_each_entry(it, &swvfs_inflight, list) {
		if (it->tag == hdr.tag) {
			r = it;
			break;
		}
	}
	if (!r) {
		mutex_unlock(&swvfs_lock); /* late commit for a timed-out request */
		return;
	}
	/* Claim r off inflight now so a concurrent swvfs_wait() timeout cannot also
	 * handle it; pin it across the lockless data copy below. */
	list_del_init(&r->list);
	r->on_inflight = false;
	kref_get(&r->refcount);
	mutex_unlock(&swvfs_lock);

	r->reply = hdr;
	if (hdr.error == 0 && r->req.op == SWVFS_OP_READDIR && hdr.nentries > 0) {
		u32 n = min_t(u32, hdr.nentries, r->max_dirents);
		size_t need = sizeof(hdr) +
			      (size_t)n * sizeof(struct swvfs_dirent);

		if (pdu->reply_len < need || !r->dirents) {
			r->reply.error = -EIO;
			r->reply.nentries = 0;
		} else if (copy_from_user(r->dirents, ubuf + sizeof(hdr),
					  (size_t)n *
						  sizeof(struct swvfs_dirent))) {
			r->reply.error = -EFAULT;
			r->reply.nentries = 0;
		} else {
			r->reply.nentries = n;
		}
	} else if (hdr.error == 0 && r->data && hdr.datalen > 0) {
		u32 n = min_t(u32, hdr.datalen, r->max_data);
		size_t need = sizeof(hdr) + n;

		if (pdu->reply_len < need) {
			r->reply.error = -EIO;
			r->reply.datalen = 0;
		} else if (copy_from_user(r->data, ubuf + sizeof(hdr), n)) {
			r->reply.error = -EFAULT;
			r->reply.datalen = 0;
		} else {
			r->reply.datalen = n;
		}
	}

	mutex_lock(&swvfs_lock);
	if (!r->answered) {
		swvfs_track_reply(r);
		r->answered = true;
		complete(&r->done);
	}
	mutex_unlock(&swvfs_lock);
	kref_put(&r->refcount, swvfs_req_release);
}

/* Deliver one pending request to the cmd parked on its slot, or leave it parked
 * if none is pending. Completes cmd iff it delivers a request or hits an error;
 * otherwise the cmd stays parked. task_work context (uring_lock held). */
static void __swvfs_deliver(struct io_uring_cmd *cmd, unsigned int issue_flags)
{
	struct swvfs_cmd_pdu *pdu = io_uring_cmd_to_pdu(cmd, struct swvfs_cmd_pdu);
	struct swvfs_slot *s = &swvfs_slots[pdu->slot];
	void __user *ubuf = (void __user *)(unsigned long)pdu->buf_addr;
	struct swvfs_request *r;
	size_t total;
	int ret;

	mutex_lock(&swvfs_lock);
	if (s->cmd != cmd) { /* cancel already claimed and completed this cmd */
		mutex_unlock(&swvfs_lock);
		return;
	}
	if (current != swvfs_daemon || (current->flags & PF_EXITING)) {
		/* PF_EXITING fallback runs the cb in a kworker with the wrong mm. */
		s->cmd = NULL;
		s->scheduled = false;
		mutex_unlock(&swvfs_lock);
		io_uring_cmd_done(cmd, -ENODEV, 0, issue_flags);
		return;
	}
	if (list_empty(&swvfs_pending)) {
		s->scheduled = false; /* stay parked; a later swvfs_kick() re-arms */
		mutex_unlock(&swvfs_lock);
		return; /* do NOT complete cmd */
	}
	r = list_first_entry(&swvfs_pending, struct swvfs_request, list);
	list_del_init(&r->list);
	r->on_pending = false;
	list_add_tail(&r->list, &swvfs_inflight);
	r->on_inflight = true;
	s->cmd = NULL; /* claim: this cb is the sole completer of cmd */
	s->scheduled = false;
	total = sizeof(r->req) + r->payload_len;
	kref_get(&r->refcount); /* pin across the lockless copy_to_user below */
	mutex_unlock(&swvfs_lock);

	if (pdu->buf_len < total) {
		ret = -EMSGSIZE;
	} else {
		ret = total;
		if (copy_to_user(ubuf, &r->req, sizeof(r->req)))
			ret = -EFAULT;
		else if (r->payload_len &&
			 copy_to_user(ubuf + sizeof(r->req), r->payload,
				      r->payload_len))
			ret = -EFAULT;
	}

	if (ret < 0) { /* delivery failed: wake the waiter with an error */
		mutex_lock(&swvfs_lock);
		if (r->on_inflight && !r->answered) {
			list_del_init(&r->list);
			r->on_inflight = false;
			r->reply.error = -EIO;
			r->answered = true;
			complete(&r->done);
		}
		mutex_unlock(&swvfs_lock);
	}
	kref_put(&r->refcount, swvfs_req_release);
	io_uring_cmd_done(cmd, ret, 0, issue_flags);
}

static void swvfs_deliver_cb(struct io_uring_cmd *cmd, unsigned int issue_flags)
{
	__swvfs_deliver(cmd, issue_flags);
}

static void swvfs_commit_cb(struct io_uring_cmd *cmd, unsigned int issue_flags)
{
	struct swvfs_cmd_pdu *pdu = io_uring_cmd_to_pdu(cmd, struct swvfs_cmd_pdu);
	struct swvfs_slot *s = &swvfs_slots[pdu->slot];

	if (current != swvfs_daemon || (current->flags & PF_EXITING)) {
		/* Complete cmd ONLY if we still hold the claim: the cancel walk
		 * (swvfs_uring_cancel) races this task_work on teardown and may
		 * have already claimed and completed cmd. A second io_uring_cmd_done
		 * on the recycled cmd is a UAF/double-CQE. Mirror the claim token
		 * honored by __swvfs_deliver / swvfs_uring_cancel. */
		bool claimed;
		mutex_lock(&swvfs_lock);
		claimed = s->cmd == cmd;
		if (claimed) {
			s->cmd = NULL;
			s->scheduled = false;
		}
		mutex_unlock(&swvfs_lock);
		if (claimed)
			io_uring_cmd_done(cmd, -ENODEV, 0, issue_flags);
		return;
	}
	swvfs_commit_ingest(pdu); /* deliver the reply to its inflight request */
	__swvfs_deliver(cmd, issue_flags); /* re-park this cmd / deliver the next */
}

/* Parse, validate, claim a slot, and park the cmd; schedule its task_work cb if
 * there is work (COMMIT always ingests; FETCH only when a request is waiting).
 * Returns -EIOCBQUEUED on success (parked) or a negative errno to complete
 * inline. Runs with uring_lock held (inline issue or the resubmit task_work). */
static int swvfs_uring_arm(struct io_uring_cmd *cmd, unsigned int issue_flags)
{
	const struct swvfs_uring_cmd *c = io_uring_sqe_cmd(cmd->sqe);
	struct swvfs_cmd_pdu *pdu = io_uring_cmd_to_pdu(cmd, struct swvfs_cmd_pdu);
	bool commit = cmd->cmd_op == SWVFS_URING_COMMIT_AND_FETCH;
	struct swvfs_slot *s;
	bool kick;

	if (!commit && cmd->cmd_op != SWVFS_URING_FETCH)
		return -EINVAL;
	if (c->slot >= SWVFS_RING_QD || c->buf_len < SWVFS_RING_BUF)
		return -EINVAL;

	pdu->slot = c->slot;
	pdu->reply_len = c->reply_len;
	pdu->buf_addr = c->buf_addr;
	pdu->buf_len = c->buf_len;

	mutex_lock(&swvfs_lock);
	if (swvfs_transport == SWVFS_TP_LEGACY) {
		mutex_unlock(&swvfs_lock);
		return -EBUSY; /* this daemon already chose read()/write() */
	}
	if (!swvfs_connected) {
		mutex_unlock(&swvfs_lock);
		return -ENOTCONN;
	}
	swvfs_transport = SWVFS_TP_RING;
	if (!swvfs_daemon && !(current->flags & PF_KTHREAD)) {
		get_task_struct(current);
		swvfs_daemon = current;
	}
	s = &swvfs_slots[c->slot];
	if (s->cmd) { /* the daemon double-armed this slot */
		mutex_unlock(&swvfs_lock);
		return -EEXIST;
	}
	s->cmd = cmd;
	s->buf_addr = c->buf_addr;
	s->buf_len = c->buf_len;
	kick = commit || !list_empty(&swvfs_pending);
	if (kick)
		s->scheduled = true;
	/* Mark cancelable LAST and only on the park path (after the slot is
	 * claimed): no inline-error return above reaches here, so io_uring never
	 * completes a cmd that is still on its cancelable list. Done before the cb
	 * is scheduled, so the cb (which calls io_uring_cmd_done ->
	 * del_cancelable) cannot run first. */
	io_uring_cmd_mark_cancelable(cmd, issue_flags);
	mutex_unlock(&swvfs_lock);

	if (kick)
		io_uring_cmd_complete_in_task(
			cmd, commit ? swvfs_commit_cb : swvfs_deliver_cb);
	return -EIOCBQUEUED;
}

static void swvfs_resubmit_cb(struct io_uring_cmd *cmd, unsigned int issue_flags)
{
	int ret = swvfs_uring_arm(cmd, issue_flags);

	if (ret != -EIOCBQUEUED)
		io_uring_cmd_done(cmd, ret, 0, issue_flags);
}

/* io_uring tears the ring down (daemon close/exit) by walking its cancelable
 * cmds and calling us with IO_URING_F_CANCEL for each. cmd->sqe may be NULL
 * here, so read only pdu. Complete the cmd exactly once via the claim token. */
static void swvfs_uring_cancel(struct io_uring_cmd *cmd, unsigned int issue_flags)
{
	struct swvfs_cmd_pdu *pdu = io_uring_cmd_to_pdu(cmd, struct swvfs_cmd_pdu);
	struct swvfs_slot *s = &swvfs_slots[pdu->slot];
	bool claimed;

	mutex_lock(&swvfs_lock);
	claimed = s->cmd == cmd;
	if (claimed) {
		s->cmd = NULL;
		s->scheduled = false;
	}
	mutex_unlock(&swvfs_lock);
	if (claimed)
		io_uring_cmd_done(cmd, -ENODEV, 0, issue_flags);
	/* else a deliver/commit cb already claimed and completed it */
}

static int swvfs_dev_uring_cmd(struct io_uring_cmd *cmd, unsigned int issue_flags)
{
	if (issue_flags & IO_URING_F_CANCEL) { /* FIRST, before any sqe deref */
		swvfs_uring_cancel(cmd, issue_flags);
		return 0;
	}
	if (issue_flags & IO_URING_F_UNLOCKED) {
		/* io-wq path (uring_lock not held): re-issue in task context where
		 * the lock ordering and completion rules hold. */
		io_uring_cmd_complete_in_task(cmd, swvfs_resubmit_cb);
		return -EIOCBQUEUED;
	}
	return swvfs_uring_arm(cmd, issue_flags);
}

/* From swvfs_submit(): wake one parked-and-unscheduled cmd to deliver the
 * freshly queued request. The scheduled flag (set here under swvfs_lock)
 * guarantees one task_work per parked cmd. Process context only. */
static void swvfs_kick(void)
{
	struct io_uring_cmd *cmd = NULL;
	int i;

	mutex_lock(&swvfs_lock);
	if (swvfs_transport != SWVFS_TP_RING || list_empty(&swvfs_pending)) {
		mutex_unlock(&swvfs_lock);
		return;
	}
	for (i = 0; i < SWVFS_RING_QD; i++) {
		if (swvfs_slots[i].cmd && !swvfs_slots[i].scheduled) {
			swvfs_slots[i].scheduled = true;
			cmd = swvfs_slots[i].cmd;
			break;
		}
	}
	mutex_unlock(&swvfs_lock);
	if (cmd)
		io_uring_cmd_complete_in_task(cmd, swvfs_deliver_cb);
}
#else
/* No io_uring ring transport on this kernel: char-device transport only. */
static void swvfs_kick(void) { }
#endif /* SWVFS_HAVE_URING */

static int swvfs_dev_open(struct inode *inode, struct file *f)
{
	mutex_lock(&swvfs_lock);
	if (swvfs_connected) {
		mutex_unlock(&swvfs_lock);
		return -EBUSY;
	}
	swvfs_connected = true;
	swvfs_transport = SWVFS_TP_NONE;
	swvfs_connect_jiffies = jiffies;
	atomic64_inc(&swvfs_stat_connects);
	mutex_unlock(&swvfs_lock);
	pr_info("seaweedvfs: daemon connected\n");
	return 0;
}

static int swvfs_dev_release(struct inode *inode, struct file *f)
{
	struct swvfs_request *r, *tmp;
	struct task_struct *d;
	int i;

	/*
	 * A parked uring_cmd pins req->file (this device file) via fget, so this
	 * final fput runs only AFTER io_ring_exit_work has driven swvfs_uring_cancel
	 * on every parked cmd. Release therefore must NOT complete cmds or clear
	 * slot->cmd as a teardown action (the claim-token xchg is owned by the
	 * deliver/commit/cancel paths); every slot must already be drained here.
	 */
	mutex_lock(&swvfs_lock);
	swvfs_connected = false;
	swvfs_transport = SWVFS_TP_NONE;
	swvfs_track_disconnect();
	list_for_each_entry_safe(r, tmp, &swvfs_pending, list) {
		list_del_init(&r->list);
		r->on_pending = false;
		if (!r->answered) {
			r->reply.error = -ENOTCONN;
			r->answered = true;
			complete(&r->done);
		}
	}
	list_for_each_entry_safe(r, tmp, &swvfs_inflight, list) {
		list_del_init(&r->list);
		r->on_inflight = false;
		if (!r->answered) {
			r->reply.error = -ENOTCONN;
			r->answered = true;
			complete(&r->done);
		}
	}
	for (i = 0; i < SWVFS_RING_QD; i++) {
		WARN_ON_ONCE(swvfs_slots[i].cmd); /* cancel walk should have drained */
		swvfs_slots[i].scheduled = false;
	}
	d = swvfs_daemon;
	swvfs_daemon = NULL;
	mutex_unlock(&swvfs_lock);
	if (d)
		put_task_struct(d);
	/* The daemon is gone and a successor's subscription resumes from "now", so
	 * drop every mount's caches; anything changed during the outage re-fetches on
	 * next access. Safe here: swvfs_connected is already false, so a racing read
	 * fails fast (ENOTCONN) rather than blocking with a folio locked. */
	swvfs_flush_all();
	pr_info("seaweedvfs: daemon disconnected\n");
	return 0;
}

static const struct file_operations swvfs_dev_fops = {
	.owner = THIS_MODULE,
	.open = swvfs_dev_open,
	.release = swvfs_dev_release,
	.read = swvfs_dev_read,
	.write = swvfs_dev_write,
#ifdef SWVFS_HAVE_URING
	.uring_cmd = swvfs_dev_uring_cmd,
#endif
	.llseek = noop_llseek,
};

static struct miscdevice swvfs_miscdev = {
	.minor = MISC_DYNAMIC_MINOR,
	.name = "seaweedvfs",
	.fops = &swvfs_dev_fops,
	.mode = 0600,
};

/* /proc/fs/seaweedvfs/status: channel state and per-op counters, so the daemon
 * channel can be triaged without instrumented builds (is the daemon connected,
 * which transport, is something queued/stuck, which op class is slow/failing). */
static int swvfs_status_show(struct seq_file *m, void *v)
{
	static const char *const op_names[SWVFS_NR_OPS] = {
		[SWVFS_OP_LOOKUP] = "LOOKUP",	  [SWVFS_OP_READDIR] = "READDIR",
		[SWVFS_OP_READ] = "READ",	  [SWVFS_OP_CREATE] = "CREATE",
		[SWVFS_OP_MKDIR] = "MKDIR",	  [SWVFS_OP_UNLINK] = "UNLINK",
		[SWVFS_OP_RMDIR] = "RMDIR",	  [SWVFS_OP_SETATTR] = "SETATTR",
		[SWVFS_OP_WRITE] = "WRITE",	  [SWVFS_OP_FLUSH] = "FLUSH",
		[SWVFS_OP_RELEASE] = "RELEASE",	  [SWVFS_OP_RENAME] = "RENAME",
		[SWVFS_OP_GETATTR] = "GETATTR",	  [SWVFS_OP_SYMLINK] = "SYMLINK",
		[SWVFS_OP_READLINK] = "READLINK", [SWVFS_OP_GETXATTR] = "GETXATTR",
		[SWVFS_OP_SETXATTR] = "SETXATTR", [SWVFS_OP_LISTXATTR] = "LISTXATTR",
		[SWVFS_OP_LINK] = "LINK",	  [SWVFS_OP_MKNOD] = "MKNOD",
		[SWVFS_OP_STATFS] = "STATFS",	  [SWVFS_OP_LOCK] = "LOCK",
		[SWVFS_OP_RESOLVE] = "RESOLVE",	  [SWVFS_OP_INDEX] = "INDEX",
	};
	static const char *const tp_names[] = { "none", "legacy", "ring" };
	struct swvfs_request *r;
	struct swvfs_mount *mnt;
	unsigned int pending = 0, inflight = 0, mounts = 0;
	unsigned long uptime = 0;
	bool connected;
	int transport, op;

	mutex_lock(&swvfs_lock);
	connected = swvfs_connected;
	transport = swvfs_transport;
	if (connected)
		uptime = (jiffies - swvfs_connect_jiffies) / HZ;
	list_for_each_entry(r, &swvfs_pending, list)
		pending++;
	list_for_each_entry(r, &swvfs_inflight, list)
		inflight++;
	mutex_unlock(&swvfs_lock);

	down_read(&swvfs_sb_sem);
	list_for_each_entry(mnt, &swvfs_mounts, node)
		mounts++;
	up_read(&swvfs_sb_sem);

	seq_printf(m, "version: %s\n", SEAWEEDVFS_VERSION);
	seq_puts(m, "features: stored-dir-ino link-id\n");
	seq_printf(m, "daemon: %s\n", connected ? "connected" : "disconnected");
	seq_printf(m, "transport: %s\n", tp_names[transport]);
	seq_printf(m, "daemon_uptime_s: %lu\n", uptime);
	seq_printf(m, "connects: %lld\n", atomic64_read(&swvfs_stat_connects));
	seq_printf(m, "mounts: %u\n", mounts);
	seq_printf(m, "pending: %u\n", pending);
	seq_printf(m, "inflight: %u\n", inflight);
	seq_printf(m, "notconn_errors: %lld\n", atomic64_read(&swvfs_stat_notconn));
	seq_printf(m, "inval_pushes: %lld\n", atomic64_read(&swvfs_stat_inval_push));
	seq_printf(m, "inval_inodes: %lld\n", atomic64_read(&swvfs_stat_inval_inode));
	seq_printf(m, "%-9s %12s %10s %10s %8s\n", "op", "count", "errors",
		   "timeouts", "avg_ms");
	for (op = 1; op < SWVFS_NR_OPS; op++) {
		u64 n = atomic64_read(&swvfs_stats[op].submitted);

		if (!n)
			continue;
		seq_printf(m, "%-9s %12llu %10lld %10lld %8llu\n", op_names[op],
			   n, atomic64_read(&swvfs_stats[op].errors),
			   atomic64_read(&swvfs_stats[op].timeouts),
			   div64_u64(atomic64_read(&swvfs_stats[op].lat_ms), n));
	}
	return 0;
}

static struct proc_dir_entry *swvfs_proc_dir;

/* ------------------------------------------------------------------ */
/* Filesystem                                                          */
/* ------------------------------------------------------------------ */

static const struct inode_operations seaweedvfs_dir_inode_ops;
static const struct file_operations seaweedvfs_dir_ops;
static const struct inode_operations seaweedvfs_file_inode_ops;
static const struct file_operations seaweedvfs_file_ops;
static const struct file_operations seaweedvfs_file_ops_dlm;
static const struct address_space_operations seaweedvfs_aops;
static const struct inode_operations seaweedvfs_symlink_inode_ops;

static u32 swvfs_link_id(const struct swvfs_attr *a)
{
	return S_ISREG(a->mode) || S_ISLNK(a->mode) ? a->rdev : 0;
}

/* Whether the attributes can be of this file: once it has a link id, it keeps it,
 * and without that a copy with its number answers for a file that is gone. */
static bool swvfs_may_be_of(struct inode *inode, const struct swvfs_attr *a)
{
	u32 id = SWVFS_I(inode)->link_id;

	return !id || id == swvfs_link_id(a);
}

static void swvfs_apply_attr(struct inode *inode, const struct swvfs_attr *a)
{
	inode->i_mode = a->mode;
	i_uid_write(inode, a->uid);
	i_gid_write(inode, a->gid);
	set_nlink(inode, a->nlink ? a->nlink : 1);
	if (S_ISDIR(a->mode)) {
		/* For directories rdev carries the daemon's 32-bit GENERATION
		 * (a fold of the filer's stored per-entry inode: preserved across
		 * renames, fresh on recreate). It lands in the standard
		 * i_generation — same width mainstream NFS-exported filesystems
		 * use — and from there into directory handles, so a recreated
		 * directory no longer satisfies a stale handle. 0 = unknown. */
		inode->i_generation = a->rdev;
		inode->i_rdev = 0;
	} else if (S_ISREG(a->mode) || S_ISLNK(a->mode)) {
		SWVFS_I(inode)->link_id = a->rdev;
		inode->i_rdev = 0;
	} else {
		/* a->rdev is the portable new_encode_dev() form (matching
		 * FUSE/SeaweedFS on-disk layout); decode into a kernel dev_t. */
		inode->i_rdev = new_decode_dev(a->rdev);
	}
	i_size_write(inode, a->size);
	SWVFS_I(inode)->fetched = true;
	SWVFS_INODE_SET_MTIME(inode, a->mtime_sec, a->mtime_nsec);
	inode_set_ctime(inode, a->ctime_sec, a->ctime_nsec);
	SWVFS_INODE_SET_ATIME(inode, a->atime_sec, a->atime_nsec);
	/* A regular file with no set-id bits and no capabilities has nothing for
	 * the write path to strip. Marked S_NOSEC, file_remove_privs() does not
	 * ask the daemon for security.capability. Without the mark it asks at the
	 * first write after this, and sets it if there are none. */
	if (S_ISREG(inode->i_mode) && (a->mode & SWVFS_MODE_NO_CAPS) &&
	    !(inode->i_mode & (S_ISUID | S_ISGID)))
		inode_set_flags(inode, S_NOSEC, S_NOSEC);
	else
		inode_set_flags(inode, 0, S_NOSEC);
	/* Stamp the attr-cache time (jiffies; 0 means "never", so avoid it). */
	inode->i_private = (void *)(jiffies | 1UL);
}

/* The inode-cache identity of a DIRECTORY that the daemon shows with a path hash
 * (without SWVFS_MODE_STORED_INO): that ino plus a tiebreak derived from the
 * parent's ino and the name.
 * Two distinct paths can collide on the 64-bit hash alone; keyed only by ino
 * (iget_locked) the pair would fuse into one inode — shared attrs and page
 * cache across two objects. For directories the tiebreak is alias-stable, so
 * it can split such a pair: a directory has no hard links, and a rename moves
 * its path-hash ino together with its (parent, name). The tiebreak chains the
 * parent's ident (see swvfs_ident), so it survives collision propagation:
 * FNV-collided parents produce colliding same-named children, whose keys then
 * differ only through the chained parent idents. (Userspace still sees
 * equal st_ino for a colliding pair.)
 *
 * FILES, and directories with a stored ino, keep ident 0, except for copies
 * (see swvfs_cached_inode) — identity
 * is the daemon ino alone, exactly the old
 * iget_locked semantics. A file's ino is NOT a path hash when the filer has
 * more to say: it is the stored per-entry inode (stable across renames) or
 * the hard-link id hash (deliberately shared by every link name), so a
 * name-derived tiebreak would split those aliases into distinct inodes with
 * distinct page caches — writes through one name leaving the other's cache
 * stale. File-file hash collisions therefore remain possible; closing that
 * needs an alias-stable per-object discriminator supplied by the daemon (a
 * protocol extension), not one derived kernel-side from the name. */
struct swvfs_iget_key {
	u64 ino;
	u64 ident;
};

#define SWVFS_IDENT_COPY BIT_ULL(63) /* the ident of a copy, with a count */

static u64 swvfs_ident(struct inode *dir, const struct qstr *name)
{
	/* Chain the parent's own ident into the child's. The daemon's path-hash
	 * ino runs suffix-forward (FNV), so two collided parent paths produce
	 * colliding same-named children too — with the parents' inos equal, a
	 * key mixing only dir->i_ino and the name would leave both children
	 * fused as well. The parents' idents differ wherever their chains
	 * first diverged (their own sibling names, or an ancestor's), so
	 * hashing them in keeps every descendant pair distinct; hash_64
	 * breaks the linearity a plain XOR chain would keep. */
	return (hash_64(SWVFS_I(dir)->ident ^ dir->i_ino, 64) ^
		full_name_hash(NULL, name->name, name->len)) &
	       ~SWVFS_IDENT_COPY;
}

static int swvfs_iget_test(struct inode *inode, void *data)
{
	const struct swvfs_iget_key *k = data;

	return inode->i_ino == k->ino && SWVFS_I(inode)->ident == k->ident;
}

static int swvfs_iget_set(struct inode *inode, void *data)
{
	const struct swvfs_iget_key *k = data;

	inode->i_ino = k->ino;
	SWVFS_I(inode)->ident = k->ident;
	return 0;
}

struct swvfs_scan {
	u64 ino;
	u64 from;
	u64 ident;
	bool found;
};

static int swvfs_scan_test(struct inode *inode, void *data)
{
	struct swvfs_scan *s = data;
	u64 ident = SWVFS_I(inode)->ident;

	if (inode->i_ino == s->ino && ident >= s->from &&
	    (!s->found || ident < s->ident)) {
		s->ident = ident;
		s->found = true;
	}
	return 0;
}

/* The cached inode with this number that has the lowest ident not below *from. */
static struct inode *swvfs_next_inode(struct super_block *sb, u64 ino, u64 *from)
{
	for (;;) {
		struct swvfs_scan scan = { .ino = ino, .from = *from };
		struct swvfs_iget_key key = { .ino = ino };
		struct inode *inode;

		ilookup5(sb, ino, swvfs_scan_test, &scan);
		if (!scan.found)
			return NULL;
		*from = scan.ident + 1;
		key.ident = scan.ident;
		inode = ilookup5(sb, ino, swvfs_iget_test, &key);
		if (inode)
			return inode;
	}
}

/* Get-or-create an inode with the daemon-assigned (hashed) number; `dir` and
 * `name` are the entry it was resolved under (the identity tiebreak above), and
 * `copy` is the ident if it is a copy of a cached one. */
/* `trust` says the attrs come from our own mutation (create/mkdir/mknod/symlink),
 * so reinitialize even a reused inode and drop its page cache: a path-hashed ino
 * can resolve to an unlink-while-open inode still cached at nlink 0 with stale
 * size/mode/pages, and recreating the name must not inherit them. An untrusted
 * reply (lookup/readdir) applies only to a fresh inode — re-stamping an existing
 * one risks masking an invalidation the reply raced, so the generation-guarded
 * getattr refreshes it instead. `changes` is of the request that got the attrs. */
static struct inode *swvfs_iget(struct super_block *sb,
				const struct swvfs_attr *a, struct inode *dir,
				const struct qstr *name, u64 copy, u64 changes,
				bool trust)
{
	struct swvfs_iget_key key = {
		.ino = a->ino,
		.ident = S_ISDIR(a->mode) && !(a->mode & SWVFS_MODE_STORED_INO) ?
				 swvfs_ident(dir, name) : copy,
	};
	struct inode *inode = iget5_locked(sb, a->ino, swvfs_iget_test,
					   swvfs_iget_set, &key);

	if (!inode)
		return ERR_PTR(-ENOMEM);

	if (SWVFS_I_STATE(inode) & I_NEW) {
		swvfs_apply_attr(inode, a);
		if (swvfs_changed_since(a->ino, changes))
			swvfs_outdate_owner(inode);
		if (S_ISDIR(inode->i_mode)) {
			SWVFS_I(inode)->stored = a->mode & SWVFS_MODE_STORED_INO;
			inode->i_op = &seaweedvfs_dir_inode_ops;
			inode->i_fop = &seaweedvfs_dir_ops;
		} else if (S_ISLNK(inode->i_mode)) {
			inode->i_op = &seaweedvfs_symlink_inode_ops;
		} else if (S_ISCHR(inode->i_mode) || S_ISBLK(inode->i_mode) ||
			   S_ISFIFO(inode->i_mode) || S_ISSOCK(inode->i_mode)) {
			init_special_inode(inode, inode->i_mode, inode->i_rdev);
		} else {
			inode->i_op = &seaweedvfs_file_inode_ops;
			inode->i_fop = distributed_locks ? &seaweedvfs_file_ops_dlm
							 : &seaweedvfs_file_ops;
			inode->i_mapping->a_ops = &seaweedvfs_aops;
		}
		unlock_new_inode(inode);
	} else if (trust) {
		swvfs_apply_attr(inode, a);
		if (swvfs_changed_since(a->ino, changes))
			swvfs_outdate_owner(inode);
		invalidate_inode_pages2_range(inode->i_mapping, 0, -1);
	}
	return inode;
}

/* Build one READ sub-request for [off, off+seg). `ino` is the identity the
 * caller expects at `path`: the daemon refuses (ESTALE) when the path meanwhile
 * names a different object (remote delete+recreate, stale NFS handle), so a
 * read can never return another file's data. */
static struct swvfs_request *swvfs_make_read(const char *path, size_t plen,
					     u64 ino, loff_t off, size_t seg)
{
	struct swvfs_request *r =
		swvfs_make_req(SWVFS_OP_READ, path, plen, NULL, 0, NULL, 0);

	if (!r)
		return NULL;
	r->data = kvmalloc(seg, GFP_KERNEL);
	if (!r->data) {
		swvfs_free_req(r);
		return NULL;
	}
	r->max_data = seg;
	r->req.offset = off;
	r->req.size = seg;
	r->req.expected_ino = ino;
	return r;
}

/* Copy a completed READ sub-request into dst[seg_off..], zero-filling a short
 * read. */
static void swvfs_read_copy(char *dst, size_t seg_off, size_t seg,
			    struct swvfs_request *r)
{
	size_t got = min_t(size_t, r->reply.datalen, seg);

	memcpy(dst + seg_off, r->data, got);
	if (got < seg)
		memset(dst + seg_off + got, 0, seg - got);
}

/* Read [off, off+len) for `path` into a kernel buffer in SWVFS_READAHEAD_MAX
 * chunks; short reads are zero-filled. A multi-chunk read submits all its
 * chunks at once so the concurrent daemon fetches them in parallel — a single
 * sequential reader then approaches the multi-stream aggregate. */
static int swvfs_read_into(const char *path, size_t plen, u64 ino, loff_t off,
			   char *dst, size_t len)
{
	size_t nseg, i;
	struct swvfs_request **reqs;
	int err = 0;
	size_t submitted = 0;

	if (len == 0)
		return 0;
	nseg = (len + SWVFS_READAHEAD_MAX - 1) / SWVFS_READAHEAD_MAX;

	if (nseg == 1) {
		struct swvfs_request *r = swvfs_make_read(path, plen, ino, off,
							  len);

		if (!r)
			return -ENOMEM;
		err = swvfs_send(r);
		if (!err)
			swvfs_read_copy(dst, 0, len, r);
		swvfs_free_req(r);
		return err;
	}

	reqs = kcalloc(nseg, sizeof(*reqs), GFP_KERNEL);
	if (!reqs)
		return -ENOMEM;

	/* Submit all chunks concurrently. */
	for (i = 0; i < nseg; i++) {
		size_t seg_off = i * SWVFS_READAHEAD_MAX;
		size_t seg = min_t(size_t, len - seg_off, SWVFS_READAHEAD_MAX);
		struct swvfs_request *r = swvfs_make_read(path, plen, ino,
							  off + seg_off, seg);

		if (!r) {
			err = -ENOMEM;
			break;
		}
		if (swvfs_submit(r)) {
			swvfs_free_req(r);
			err = -ENOTCONN;
			break;
		}
		reqs[i] = r;
		submitted++;
	}

	/* Wait for (and copy) everything submitted; reap all even on error. */
	for (i = 0; i < submitted; i++) {
		size_t seg_off = i * SWVFS_READAHEAD_MAX;
		size_t seg = min_t(size_t, len - seg_off, SWVFS_READAHEAD_MAX);
		int e = swvfs_wait(reqs[i]);

		if (e == 0 && err == 0)
			swvfs_read_copy(dst, seg_off, seg, reqs[i]);
		else if (e && err == 0)
			err = e;
		swvfs_free_req(reqs[i]);
	}
	kfree(reqs);
	return err;
}

/* Build one WRITE sub-request for [off, off+chunk), copying the data straight
 * from the caller's iov_iter into the request payload (no bounce buffer). The
 * iter is advanced by `chunk` on success. `ino` as in swvfs_make_read. */
static struct swvfs_request *swvfs_make_write(const char *path, size_t plen,
					      u64 ino, loff_t off,
					      struct iov_iter *from, size_t chunk)
{
	struct swvfs_request *r = kzalloc(sizeof(*r), GFP_KERNEL);

	if (!r)
		return ERR_PTR(-ENOMEM);
	kref_init(&r->refcount);
	r->req.op = SWVFS_OP_WRITE;
	r->req.plen1 = plen;
	r->req.dlen = chunk;
	r->req.offset = off;
	/* The identity this writer holds open: the daemon refuses (ESTALE) if the
	 * path meanwhile names a different object, so a stale NFS handle or
	 * pre-invalidation dentry can't modify a recreated file. */
	r->req.expected_ino = ino;
	r->payload_len = plen + chunk;
	r->payload = kvmalloc(r->payload_len, GFP_KERNEL);
	if (!r->payload) {
		kfree(r);
		return ERR_PTR(-ENOMEM);
	}
	memcpy(r->payload, path, plen);
	if (copy_from_iter(r->payload + plen, chunk, from) != chunk) {
		kvfree(r->payload);
		kfree(r);
		return ERR_PTR(-EFAULT);
	}
	return r;
}

static int seaweedvfs_read_folio(struct file *file, struct folio *folio)
{
	size_t len = folio_size(folio);
	char *pbuf, *path, *buf;
	int err;

	if (!file) {
		folio_unlock(folio);
		return -EIO;
	}
	pbuf = kmalloc(SWVFS_PATH_MAX, GFP_KERNEL);
	if (!pbuf) {
		folio_unlock(folio);
		return -ENOMEM;
	}
	path = dentry_path_raw(file->f_path.dentry, pbuf, SWVFS_PATH_MAX);
	if (IS_ERR(path)) {
		kfree(pbuf);
		folio_unlock(folio);
		return PTR_ERR(path);
	}
	buf = kvmalloc(len, GFP_KERNEL);
	err = buf ? swvfs_read_into(path, strlen(path),
				    folio->mapping->host->i_ino,
				    folio_pos(folio), buf, len)
		  : -ENOMEM;
	if (!err)
		SWVFS_MEMCPY_TO_FOLIO(folio, 0, buf, len);
	kvfree(buf);
	kfree(pbuf);
	if (!err)
		folio_mark_uptodate(folio);
	folio_unlock(folio);
	return err;
}

/* Fill one read-ahead folio from the window buffer (or zero-fill past EOF), mark
 * it uptodate, and unlock it. On a fetch error the folio is left not-uptodate so
 * the next access retries it synchronously via read_folio. */
static void swvfs_ra_fill_folio(struct folio *folio, const char *buf,
				loff_t start, size_t total, int err)
{
	if (!err) {
		size_t foff = folio_pos(folio) - start;
		size_t flen = folio_size(folio);
		size_t avail = foff < total ? min_t(size_t, flen, total - foff) : 0;

		if (avail)
			SWVFS_MEMCPY_TO_FOLIO(folio, 0, buf + foff, avail);
		if (avail < flen)
			folio_zero_range(folio, avail, flen - avail);
		folio_mark_uptodate(folio);
	}
	folio_unlock(folio);
}

/* Deferred read-ahead: holds a window's locked folios while the fetch runs. */
struct swvfs_ra_work {
	struct work_struct work;
	char *path;
	u64 ino; /* expected identity at path (see swvfs_make_read) */
	loff_t start;
	size_t total;
	unsigned int nr;
	struct folio *folios[]; /* each carries a ref (from __readahead_folio) */
};

static void swvfs_ra_worker(struct work_struct *w)
{
	struct swvfs_ra_work *r = container_of(w, struct swvfs_ra_work, work);
	char *buf = kvmalloc(r->total, GFP_KERNEL);
	int err = buf ? swvfs_read_into(r->path, strlen(r->path), r->ino,
					r->start, buf, r->total)
		      : -ENOMEM;
	unsigned int i;

	for (i = 0; i < r->nr; i++) {
		swvfs_ra_fill_folio(r->folios[i], buf, r->start, r->total, err);
		folio_put(r->folios[i]);
	}
	kvfree(buf);
	kfree(r->path);
	kfree(r);
}

/* Queue the window's folios for asynchronous fetch. Returns true if it took
 * ownership of (all) the folios; false (consuming none) so the caller falls back
 * to a synchronous fetch. */
static bool swvfs_try_async_readahead(struct readahead_control *rac, loff_t start,
				      size_t total)
{
	unsigned int count = readahead_count(rac);
	struct swvfs_ra_work *r;
	struct folio *folio;
	char *pbuf, *path;
	unsigned int i = 0;

	r = kmalloc(struct_size(r, folios, count), GFP_KERNEL);
	if (!r)
		return false;
	pbuf = kmalloc(SWVFS_PATH_MAX, GFP_KERNEL);
	if (!pbuf) {
		kfree(r);
		return false;
	}
	path = dentry_path_raw(rac->file->f_path.dentry, pbuf, SWVFS_PATH_MAX);
	r->path = IS_ERR(path) ? NULL : kstrdup(path, GFP_KERNEL);
	kfree(pbuf);
	if (!r->path) {
		kfree(r);
		return false;
	}
	r->ino = rac->mapping->host->i_ino;
	r->start = start;
	r->total = total;
	while (i < count && (folio = __readahead_folio(rac)) != NULL)
		r->folios[i++] = folio;
	r->nr = i;
	INIT_WORK(&r->work, swvfs_ra_worker);
	queue_work(swvfs_ra_wq, &r->work);
	return true;
}

static void seaweedvfs_readahead(struct readahead_control *rac)
{
	loff_t start = readahead_pos(rac);
	size_t total = readahead_length(rac);
	struct folio *folio;
	char *pbuf, *path, *buf = NULL;
	int err = -EIO;

	/* Asynchronous: hand the locked folios to the workqueue so the fetch
	 * overlaps the application consuming the previous window. */
	if (rac->file && swvfs_ra_wq &&
	    swvfs_try_async_readahead(rac, start, total))
		return;

	/* Synchronous fallback (no file / no workqueue / setup failed). */
	if (rac->file) {
		pbuf = kmalloc(SWVFS_PATH_MAX, GFP_KERNEL);
		if (pbuf) {
			path = dentry_path_raw(rac->file->f_path.dentry, pbuf,
					       SWVFS_PATH_MAX);
			if (!IS_ERR(path)) {
				buf = kvmalloc(total, GFP_KERNEL);
				err = buf ? swvfs_read_into(path, strlen(path),
							    rac->mapping->host->i_ino,
							    start, buf, total)
					  : -ENOMEM;
			}
			kfree(pbuf);
		}
	}

	while ((folio = readahead_folio(rac)) != NULL)
		swvfs_ra_fill_folio(folio, buf, start, total, err);
	kvfree(buf);
}

/* Snapshot the parent directory's namespace generation onto a child dentry (in
 * d_fsdata), so d_revalidate can later tell whether the parent changed under it.
 * Always pass the generation sampled BEFORE the upcall that confirmed the name
 * (lookup, readdir, or a create/mkdir/... mutation): if an invalidation races the
 * upcall and bumps the parent's generation first, the stale snapshot then fails
 * d_revalidate and the name is re-resolved, instead of silently inheriting the
 * bumped value and passing. */
static void swvfs_stamp_dentry(struct dentry *dentry, unsigned int gen)
{
	dentry->d_fsdata = (void *)(unsigned long)gen;
}

/* The dentry after `prev` (whose reference is dropped) that has the inode. */
static struct dentry *swvfs_next_alias(struct inode *inode, struct dentry *prev)
{
	struct dentry *next;

	spin_lock(&inode->i_lock);
	next = hlist_entry_safe(prev ? prev->SWVFS_D_ALIAS.next :
				       inode->i_dentry.first,
				struct dentry, SWVFS_D_ALIAS);
	dget(next);
	spin_unlock(&inode->i_lock);
	dput(prev);
	return next;
}

static bool swvfs_cached_at(struct inode *inode, struct inode *dir,
			    const struct qstr *name)
{
	struct dentry *alias;
	bool same = false;

	spin_lock(&inode->i_lock);
	hlist_for_each_entry(alias, &inode->i_dentry, SWVFS_D_ALIAS) {
		spin_lock(&alias->d_lock);
		same = d_inode(alias->d_parent) == dir &&
		       alias->d_name.len == name->len &&
		       !memcmp(alias->d_name.name, name->name, name->len);
		spin_unlock(&alias->d_lock);
		if (same)
			break;
	}
	spin_unlock(&inode->i_lock);
	return same;
}

/* Whether two files with one number are links of one file. A daemon that sends no
 * ids leaves only the link counts to tell. */
static bool swvfs_same_link(u32 id, u32 nlink, u32 other_id, u32 other_nlink)
{
	return id || other_id ? id == other_id : nlink > 1 && other_nlink > 1;
}

/* Whether `dentry`, which had what is in `a`, still has it and is not a link of the
 * file in `is`, which was read later: 1, 0 or an error. Gets its link id as of now. */
static int swvfs_is_copy(struct dentry *dentry, const struct swvfs_attr *a,
			 const struct swvfs_attr *is, u32 *id)
{
	struct swvfs_request *r = swvfs_req_from_dentry(SWVFS_OP_LOOKUP, dentry);
	const struct swvfs_attr *now;
	int err;

	if (IS_ERR(r))
		return PTR_ERR(r);
	now = &r->reply.attr;
	err = swvfs_send(r);
	if (err == -ENOENT ||
	    (!err && (now->ino != a->ino || ((now->mode ^ a->mode) & S_IFMT))))
		err = -ESTALE;
	if (!err) {
		*id = swvfs_link_id(now);
		err = S_ISDIR(a->mode) ||
		      !swvfs_same_link(swvfs_link_id(is), is->nlink, *id,
				       now->nlink);
	}
	swvfs_free_req(r);
	return err;
}

/* Ask the daemon if the name of `alias` still has the number that it gave with `a`
 * for `dentry`, and is not just another link of that file: 1, 0 or an error. */
static int swvfs_is_other_object(struct dentry *alias, struct dentry *dentry,
				 const struct swvfs_attr *a, u32 *id)
{
	struct swvfs_request *r = swvfs_req_from_dentry(SWVFS_OP_LOOKUP, alias);

	while (!IS_ERR(r)) {
		const struct swvfs_attr *is = &r->reply.attr;
		struct swvfs_request *again;
		int err = swvfs_send(r);
		bool moved;

		if (!err && is->ino == a->ino && !((is->mode ^ a->mode) & S_IFMT)) {
			err = swvfs_is_copy(dentry, a, is, id);
			swvfs_free_req(r);
			return err;
		}
		if (err && err != -ENOENT) {
			swvfs_free_req(r);
			return err;
		}
		/* Not there, unless a rename in this mount came between. */
		again = swvfs_req_from_dentry(SWVFS_OP_LOOKUP, alias);
		moved = !IS_ERR(again) &&
			(again->payload_len != r->payload_len ||
			 memcmp(again->payload, r->payload, r->payload_len));
		swvfs_free_req(r);
		if (!moved && !IS_ERR(again)) {
			swvfs_free_req(again);
			return 0;
		}
		r = again;
	}
	return PTR_ERR(r);
}

/* The cached inode for the entry `dentry` of `dir`, or NULL if it needs a new one,
 * with *copy as its ident.
 *
 * A number that is cached under another name does not say that this is the same
 * object. After a rename by another client it is, and so for a hard link. But
 * fs.meta.save and fs.meta.load copy a directory with its numbers, and a copy
 * that got the inode of the original would share its pages, and for a directory
 * d_splice_alias() would move the dentry of the original: files open below it
 * would be written to the copy. So ask if the other name still has the number.
 * Without `ask`, this is -EAGAIN. */
static struct inode *swvfs_cached_inode(struct inode *dir,
					struct dentry *dentry,
					const struct swvfs_attr *a, bool ask,
					u64 *copy)
{
	static atomic64_t copies;
	struct inode *inode;
	u64 from = 0;

	while ((inode = swvfs_next_inode(dir->i_sb, a->ino, &from))) {
		if (inode->i_nlink && !((inode->i_mode ^ a->mode) & S_IFMT) &&
		    swvfs_may_be_of(inode, a) &&
		    ((!S_ISDIR(a->mode) &&
		      swvfs_same_link(swvfs_link_id(a), a->nlink,
				      SWVFS_I(inode)->link_id, inode->i_nlink)) ||
		     swvfs_cached_at(inode, dir, &dentry->d_name)))
			return inode;
		iput(inode);
	}
	if (!from)
		return NULL;
	from = 0;
	while ((inode = swvfs_next_inode(dir->i_sb, a->ino, &from))) {
		struct dentry *alias = NULL;
		u32 id = swvfs_link_id(a);
		int other = 1;

		if (!ask) {
			iput(inode);
			return ERR_PTR(-EAGAIN);
		}
		/* Removed here, it was not renamed. */
		if (inode->i_nlink && !((inode->i_mode ^ a->mode) & S_IFMT) &&
		    swvfs_may_be_of(inode, a)) {
			while ((alias = swvfs_next_alias(inode, alias))) {
				other = swvfs_is_other_object(alias, dentry, a,
							      &id);
				if (other)
					break;
			}
			dput(alias);
		}
		if (!other) {
			if (!SWVFS_I(inode)->link_id)
				SWVFS_I(inode)->link_id = id;
			return inode;
		}
		iput(inode);
		if (other < 0)
			return ERR_PTR(other);
		*copy = SWVFS_IDENT_COPY | atomic64_inc_return(&copies);
	}
	return NULL;
}

/* The numbers being looked up: from the search for a cached inode until the dentry
 * has it. Another lookup of the number in this mount waits. */
struct swvfs_splicing {
	struct list_head node;
	struct super_block *sb;
	u64 ino;
};
static LIST_HEAD(swvfs_splicing);
static DEFINE_SPINLOCK(swvfs_splicing_lock);
static DECLARE_WAIT_QUEUE_HEAD(swvfs_spliced);

static bool swvfs_splice_begin(struct swvfs_splicing *mine)
{
	struct swvfs_splicing *s;
	bool busy = false;

	spin_lock(&swvfs_splicing_lock);
	list_for_each_entry(s, &swvfs_splicing, node)
		busy |= s->sb == mine->sb && s->ino == mine->ino;
	if (!busy)
		list_add(&mine->node, &swvfs_splicing);
	spin_unlock(&swvfs_splicing_lock);
	return !busy;
}

static void swvfs_splice_end(struct swvfs_splicing *mine)
{
	spin_lock(&swvfs_splicing_lock);
	list_del(&mine->node);
	spin_unlock(&swvfs_splicing_lock);
	wake_up_all(&swvfs_spliced);
}

/* Give the dentry the inode for what the daemon found under its name. */
static struct dentry *swvfs_splice(struct inode *dir, struct dentry *dentry,
				   const struct swvfs_attr *a, u64 changes,
				   bool ask)
{
	struct swvfs_splicing mine = { .sb = dir->i_sb, .ino = a->ino };
	struct inode *inode = NULL;
	struct dentry *res;
	u64 copy = 0;

	if (!swvfs_splice_begin(&mine)) {
		if (!ask)
			return ERR_PTR(-EAGAIN);
		if (wait_event_killable(swvfs_spliced, swvfs_splice_begin(&mine)))
			return ERR_PTR(-EINTR);
	}
	if (!S_ISDIR(a->mode) || (a->mode & SWVFS_MODE_STORED_INO))
		inode = swvfs_cached_inode(dir, dentry, a, ask, &copy);
	if (!inode)
		inode = swvfs_iget(dir->i_sb, a, dir, &dentry->d_name, copy,
				   changes, false);
	res = d_splice_alias(inode, dentry);
	swvfs_splice_end(&mine);
	return res;
}

/* readdirplus: instantiate the child dentry+inode with the attrs the daemon
 * already returned, so the follow-up lookup/getattr for `ls -l` hit the cache. */
static void swvfs_prime_dcache(struct dentry *parent, struct swvfs_dirent *d,
			       unsigned int gen, u64 changes)
{
	struct qstr name;
	struct dentry *dentry, *alias;

	name.name = d->name;
	name.len = min_t(u32, d->namelen, SWVFS_NAME_MAX);
	name.hash = full_name_hash(parent, name.name, name.len);

	dentry = d_lookup(parent, &name);
	if (dentry) {
		/* Already cached. Don't re-stamp its attrs from this readdir
		 * batch: the batch may predate a remote change whose invalidation
		 * already landed, and re-stamping would mask it until the TTL.
		 * A gen-guarded getattr refreshes it instead (seaweedvfs_getattr). */
		dput(dentry);
		return;
	}
	dentry = d_alloc(parent, &name);
	if (!dentry)
		return;
	alias = swvfs_splice(d_inode(parent), dentry, &d->attr, changes, false);
	if (!IS_ERR(alias))
		swvfs_stamp_dentry(alias ? alias : dentry, gen);
	if (!IS_ERR_OR_NULL(alias))
		dput(alias);
	dput(dentry);
}

static int seaweedvfs_readdir(struct file *file, struct dir_context *ctx)
{
	struct dentry *parent = file->f_path.dentry;
	char *pbuf, *dirpath;
	int err = 0;
	/* Snapshot the directory's namespace generation before the READDIR upcall(s),
	 * to stamp the primed child dentries (see swvfs_prime_dcache). */
	unsigned int gen = atomic_read(&SWVFS_I(d_inode(parent))->cache_gen);

	if (!dir_emit_dots(file, ctx))
		return 0;

	pbuf = kmalloc(SWVFS_PATH_MAX, GFP_KERNEL);
	if (!pbuf)
		return -ENOMEM;
	dirpath = dentry_path_raw(file->f_path.dentry, pbuf, SWVFS_PATH_MAX);
	if (IS_ERR(dirpath)) {
		kfree(pbuf);
		return PTR_ERR(dirpath);
	}

	while (1) {
		struct swvfs_request *r;
		u32 i;

		r = swvfs_make_req(SWVFS_OP_READDIR, dirpath, strlen(dirpath),
				   NULL, 0, NULL, 0);
		if (!r) {
			err = -ENOMEM;
			break;
		}
		r->dirents = kvmalloc_array(SWVFS_READDIR_BATCH,
					    sizeof(struct swvfs_dirent),
					    GFP_KERNEL);
		if (!r->dirents) {
			swvfs_free_req(r);
			err = -ENOMEM;
			break;
		}
		r->max_dirents = SWVFS_READDIR_BATCH;
		r->req.size = SWVFS_READDIR_BATCH; /* our per-batch capacity */
		r->req.offset = ctx->pos - 2; /* exclude "." and ".." */

		err = swvfs_send(r);
		if (err) {
			swvfs_free_req(r);
			break;
		}
		for (i = 0; i < r->reply.nentries; i++) {
			struct swvfs_dirent *d = &r->dirents[i];
			u32 nl = min_t(u32, d->namelen, SWVFS_NAME_MAX);

			swvfs_prime_dcache(parent, d, gen, r->changes);
			if (!dir_emit(ctx, d->name, nl, d->attr.ino, d->type)) {
				swvfs_free_req(r);
				goto out;
			}
			ctx->pos++;
		}
		if (r->reply.eof || r->reply.nentries == 0) {
			swvfs_free_req(r);
			break;
		}
		swvfs_free_req(r);
	}
out:
	kfree(pbuf);
	return err < 0 ? err : 0;
}

/* Ask whether the name still has the object of the dentry: 1, 0 or an error. A
 * dentry that is not valid loses what is mounted on it and below it, so it takes
 * more than a change of another name in the directory. `gen` is the parent's. */
static int swvfs_same_object(struct dentry *dentry, unsigned int gen)
{
	struct inode *inode = d_inode(dentry);
	struct swvfs_request *r = swvfs_req_from_dentry(SWVFS_OP_LOOKUP, dentry);
	const struct swvfs_attr *a;
	int err;

	if (IS_ERR(r))
		return PTR_ERR(r);
	a = &r->reply.attr;
	err = swvfs_send(r);
	if (err == -ENOENT) {
		err = 0;
	} else if (!err && a->ino == inode->i_ino &&
		   !((a->mode ^ inode->i_mode) & S_IFMT) &&
		   swvfs_may_be_of(inode, a) &&
		   (!S_ISDIR(inode->i_mode) || a->rdev == inode->i_generation)) {
		swvfs_stamp_dentry(dentry, gen);
		err = 1;
	}
	swvfs_free_req(r);
	return err;
}

/* A child dentry is valid while its parent directory's namespace generation still
 * matches the snapshot taken when the name was cached. A namespace change
 * (create/delete/rename) bumps the parent's gen via swvfs_invalidate, so a stale
 * name is re-resolved on next use — including a dentry still referenced by an open
 * file or a concurrent lookup, which shrink_dcache cannot reclaim. The compare is
 * lockless, so RCU-walk need not drop to ref-walk, except to ask for a directory. */
static int seaweedvfs_d_revalidate(SWVFS_D_REVALIDATE_ARGS)
{
	struct inode *pdir;
	unsigned int gen;

	if (IS_ROOT(dentry))
		return 1; /* the root always exists; no parent namespace to track */
	pdir = SWVFS_REVAL_DIR(dentry);
	if (!pdir)
		return -ECHILD;
	gen = atomic_read(&SWVFS_I(pdir)->cache_gen);
	if ((unsigned long)dentry->d_fsdata == (unsigned long)gen)
		return 1;
	if (!d_is_dir(dentry) && !d_mountpoint(dentry))
		return 0;
	if (flags & LOOKUP_RCU)
		return -ECHILD;
	return swvfs_same_object(dentry, gen);
}

static const struct dentry_operations seaweedvfs_dentry_ops = {
	.d_revalidate = seaweedvfs_d_revalidate,
};

static struct dentry *seaweedvfs_lookup(struct inode *dir,
					struct dentry *dentry,
					unsigned int flags)
{
	struct swvfs_request *r;
	struct dentry *res;
	unsigned int gen;
	int err;

	if (dentry->d_name.len > SWVFS_NAME_MAX)
		return ERR_PTR(-ENAMETOOLONG);

	r = swvfs_req_from_dentry(SWVFS_OP_LOOKUP, dentry);
	if (IS_ERR(r))
		return ERR_CAST(r);

	/* Sample the parent's namespace generation before the upcall; the resolved
	 * dentry (positive or negative) is stamped with it, so an invalidation that
	 * races this lookup makes d_revalidate re-resolve the name. */
	gen = atomic_read(&SWVFS_I(dir)->cache_gen);
	err = swvfs_send(r);
	if (err == 0)
		res = swvfs_splice(dir, dentry, &r->reply.attr, r->changes,
				   true);
	else if (err == -ENOENT)
		res = d_splice_alias(NULL, dentry); /* negative */
	else
		res = ERR_PTR(err);
	swvfs_free_req(r);
	if (!IS_ERR(res))
		swvfs_stamp_dentry(res ? res : dentry, gen);
	return res;
}

/* Fetch the attributes of `dentry` unless that was done within the TTL (e.g. by the
 * lookup/readdir that just populated this inode). -ENOENT and -ESTALE mean that it
 * is gone or names another object now, -EAGAIN that it changed meanwhile. With
 * `raced` such attributes are taken as well, but not as fresh. */
static int swvfs_refresh_attr(struct dentry *dentry, bool raced)
{
	struct inode *inode = d_inode(dentry);
	unsigned long last = (unsigned long)inode->i_private;
	struct swvfs_request *r;
	int gen, err;

	if (inode->i_ino == SEAWEEDVFS_ROOT_INO ||
	    (last &&
	     time_before(jiffies, last + msecs_to_jiffies(SWVFS_ATTR_TTL_MS))))
		return 0;
	r = swvfs_req_from_dentry(SWVFS_OP_GETATTR, dentry);
	if (IS_ERR(r))
		return PTR_ERR(r);
	gen = atomic_read(&SWVFS_I(inode)->cache_gen);

	/* The identity this stat targets, AND its type. The daemon
	 * must know the type the handle expected — not infer it from
	 * whatever now sits at the path — or a file crafted with
	 * inode == the old directory generation could satisfy a
	 * directory handle. So mode carries it: 1 = file (identity is
	 * i_ino), 2 = directory (identity is the generation, since a
	 * directory's path-hash i_ino moves on rename). The daemon
	 * rejects a type change, then compares identity, returning
	 * -ESTALE on a mismatch. mode 0 = an older kernel that sent no
	 * type (the daemon then infers, as before). Mirrors
	 * READ/WRITE/SETATTR (files) and fh_to_dentry (directories). */
	if (S_ISDIR(inode->i_mode)) {
		r->req.mode = SWVFS_GETATTR_DIR;
		r->req.expected_ino = inode->i_generation;
	} else {
		r->req.mode = SWVFS_GETATTR_FILE;
		r->req.expected_ino = inode->i_ino;
	}
	err = swvfs_send(r);

	/* Drop the reply if an invalidation raced this
	 * upcall: it may predate the change, and applying
	 * it would re-stamp stale attrs as fresh. Leaving
	 * i_private clear makes the next getattr re-fetch. */
	spin_lock(&inode->i_lock);
	if (atomic_read(&SWVFS_I(inode)->cache_gen) == gen)
		raced = false;
	else if (err == 0 && !raced)
		err = -EAGAIN;
	if (err == 0 && !swvfs_may_be_of(inode, &r->reply.attr)) {
		err = -ESTALE;
	} else if (err == 0 && r->reply.attr.ino) {
		swvfs_apply_attr(inode, &r->reply.attr);
		if (raced)
			inode->i_private = NULL;
		else
			WRITE_ONCE(SWVFS_I(inode)->owner_outdated, false);
	}
	spin_unlock(&inode->i_lock);
	swvfs_free_req(r);
	return err;
}

/* The size that an append goes after has to be the current one: a cached size
 * would put it over what another client appended. If the file never stops to
 * change, the last answer has a size from after the call, which has to do. */
static int swvfs_refresh_size(struct dentry *dentry)
{
	int tries = 30, err;

	do {
		err = swvfs_refresh_attr(dentry, tries == 1);
	} while (err == -EAGAIN && --tries);
	return err;
}

/* A read ends at the size, which a change that this mount was told of may have
 * moved. The lock keeps the size of a write here from being taken back by an
 * answer from before it. */
static void swvfs_refresh_outdated(struct file *file)
{
	struct inode *inode = file_inode(file);

	if (inode->i_private)
		return;
	inode_lock(inode);
	if (!inode->i_private)
		swvfs_refresh_attr(file->f_path.dentry, true);
	inode_unlock(inode);
}

static ssize_t seaweedvfs_read_iter(struct kiocb *iocb, struct iov_iter *to)
{
	swvfs_refresh_outdated(iocb->ki_filp);
	return generic_file_read_iter(iocb, to);
}

static loff_t seaweedvfs_llseek(struct file *file, loff_t offset, int whence)
{
	if (whence != SEEK_SET && whence != SEEK_CUR)
		swvfs_refresh_outdated(file);
	return generic_file_llseek(file, offset, whence);
}

static int seaweedvfs_getattr(SWVFS_IDMAP idmap, const struct path *path,
			      struct kstat *stat, u32 request_mask,
			      unsigned int flags)
{
	int err = swvfs_refresh_attr(path->dentry, false);

	if (err == -ENOENT || err == -ESTALE) {
		/* Stop serving the cached inode: re-resolve the name. */
		d_drop(path->dentry);
		return err;
	}
	/* Any OTHER upcall failure — a transient RPC timeout
	 * (-ETIMEDOUT), a brief daemon reconnect (-ENOTCONN),
	 * -EINTR, or an -EIO from a failed identity re-lookup —
	 * degrades to the cached attrs rather than failing
	 * the stat(): the same bounded-staleness the coherence
	 * window already accepts (a recreated object is caught by
	 * ESTALE or by the invalidation push), and it keeps
	 * `ls -l` from erroring mid-directory on a momentary hiccup.
	 * Only a DEFINITE identity/existence error
	 * refuses to serve the cache. */
	SWVFS_FILLATTR(idmap, request_mask, d_inode(path->dentry), stat);
	return 0;
}

/* Who owns what `r` makes in `parent`. A directory with the set-group-ID bit passes
 * on its group, and the bit to a directory, but not to a program of a caller outside
 * that group. The group is stored for good, so it must not be an outdated one. */
static int swvfs_set_owner(struct swvfs_request *r, struct dentry *parent)
{
	struct inode *dir = d_inode(parent);
	kgid_t gid = current_fsgid();
	int err = 0;

	if (READ_ONCE(SWVFS_I(dir)->owner_outdated))
		err = swvfs_refresh_attr(parent, true);
	if (err == -ENOENT || err == -ESTALE)
		d_drop(parent);
	if (err)
		return err;
	if (dir->i_mode & S_ISGID) {
		gid = dir->i_gid;
		/* The VFS did this with the attributes from before. */
		r->req.mode = mode_strip_sgid(SWVFS_NOP_IDMAP, dir, r->req.mode);
		if (S_ISDIR(r->req.mode))
			r->req.mode |= S_ISGID;
	}
	r->req.uid = from_kuid(&init_user_ns, current_fsuid());
	r->req.gid = from_kgid(&init_user_ns, gid);
	return 0;
}

static int swvfs_make(struct inode *dir, struct dentry *dentry, umode_t mode,
		      u32 op)
{
	struct swvfs_request *r;
	struct inode *inode;
	unsigned int gen;
	int err;

	if (dentry->d_name.len > SWVFS_NAME_MAX)
		return -ENAMETOOLONG;
	r = swvfs_req_from_dentry(op, dentry);
	if (IS_ERR(r))
		return PTR_ERR(r);
	r->req.mode = mode;
	err = swvfs_set_owner(r, dentry->d_parent);
	if (err) {
		swvfs_free_req(r);
		return err;
	}
	/* Both callers are exclusive by contract: mkdir(2) must fail on an existing
	 * name, and ->create is reached only through vfs_create(), which passes excl
	 * unconditionally (open(O_CREAT) goes through ->atomic_open). Without this
	 * the daemon's create is an upsert and two nodes racing a name both win. */
	r->req.valid = SWVFS_CREATE_EXCL;

	/* Parent generation sampled before the RPC (see swvfs_stamp_dentry). */
	gen = atomic_read(&SWVFS_I(dir)->cache_gen);
	err = swvfs_send(r);
	if (err == 0) {
		swvfs_tell_of_names(dir);
		inode = swvfs_iget(dir->i_sb, &r->reply.attr, dir,
				   &dentry->d_name, 0, r->changes, true);
		if (IS_ERR(inode)) {
			err = PTR_ERR(inode);
		} else {
			/*
			 * No inc_nlink(dir) for mkdir: directory link counts are
			 * owned by the daemon (a constant 2, applied to the inode
			 * by swvfs_apply_attr). Maintaining a parallel 2+subdirs
			 * count here races that set_nlink -- a concurrent
			 * lookup/getattr/readdir resets the parent to 2 -- and,
			 * with ino=hash(path) inode reuse, drives the parent nlink
			 * through 0, tripping WARN_ON in inc_nlink/drop_nlink.
			 */
			d_instantiate(dentry, inode);
			swvfs_stamp_dentry(dentry, gen);
		}
	}
	swvfs_free_req(r);
	return err;
}

static int seaweedvfs_create(SWVFS_CREATE_ARGS)
{
	return swvfs_make(dir, dentry, mode, SWVFS_OP_CREATE);
}

/* Decline to open the file ourselves, but first resolve the name when the VFS
 * handed us an unresolved (in-lookup) dentry. Because we provide ->atomic_open
 * the VFS does NOT fall back to ->lookup for an open, so without this a plain
 * open of a name not already in our dcache — e.g. a file another client just
 * created — would be reported absent (the in-lookup dentry stays negative).
 *
 * `force` additionally re-resolves a *cached* negative dentry: the caller already
 * learned the name exists on the filer (CREATE returned EEXIST), so the negative
 * is stale even though its invalidation may not have arrived yet — without this,
 * open(O_CREAT) without O_EXCL would wrongly return ENOENT. (lookup_open returns a
 * cached positive before calling ->atomic_open, so the dentry here is only ever
 * in-lookup or negative.) Drop the stale negative so it can be re-spliced. */
static int swvfs_finish_no_open(struct inode *dir, struct dentry *dentry,
				struct file *file, bool force)
{
	struct dentry *res = NULL;

	if (force && !d_in_lookup(dentry))
		d_drop(dentry);
	if (force || d_in_lookup(dentry)) {
		res = seaweedvfs_lookup(dir, dentry, 0);
		if (IS_ERR(res))
			return PTR_ERR(res);
	}
	return finish_no_open(file, res);
}

/* Combine create + open into a single upcall for open(O_CREAT). The VFS would
 * otherwise call ->lookup (a negative-LOOKUP upcall) before ->create; here we
 * try an exclusive CREATE directly and only fall back to the normal lookup+open
 * path if the file already exists. */
static int seaweedvfs_atomic_open(struct inode *dir, struct dentry *dentry,
				  struct file *file, unsigned int open_flag,
				  umode_t mode)
{
	struct swvfs_request *r;
	struct inode *inode;
	unsigned int gen;
	int err;

	/* Plain (non-create) open: resolve and open the existing name (or report it
	 * gone) — swvfs_finish_no_open does the lookup the VFS won't. A valid cached
	 * negative is trusted here (no filer evidence to the contrary). */
	if (!(open_flag & O_CREAT))
		return swvfs_finish_no_open(dir, dentry, file, false);
	if (dentry->d_name.len > SWVFS_NAME_MAX)
		return -ENAMETOOLONG;

	r = swvfs_req_from_dentry(SWVFS_OP_CREATE, dentry);
	if (IS_ERR(r))
		return PTR_ERR(r);
	r->req.mode = mode;
	err = swvfs_set_owner(r, dentry->d_parent);
	if (err) {
		swvfs_free_req(r);
		return err;
	}
	r->req.valid = SWVFS_CREATE_EXCL; /* fail with EEXIST if it already exists */
	/* Parent generation sampled before the RPC (see swvfs_stamp_dentry). */
	gen = atomic_read(&SWVFS_I(dir)->cache_gen);
	err = swvfs_send(r);
	if (err == 0) {
		struct dentry *alias = NULL;

		swvfs_tell_of_names(dir);
		inode = swvfs_iget(dir->i_sb, &r->reply.attr, dir,
				   &dentry->d_name, 0, r->changes, true);
		swvfs_free_req(r);
		if (IS_ERR(inode))
			return PTR_ERR(inode);
		/* The dentry may still be mid-lookup (DCACHE_PAR_LOOKUP, unhashed),
		 * since we skipped the VFS's negative lookup; d_instantiate would
		 * BUG on it, so use d_splice_alias which hashes + wakes it. A cached
		 * hashed-negative dentry takes the d_instantiate path. */
		if (d_in_lookup(dentry)) {
			alias = d_splice_alias(inode, dentry);
			if (IS_ERR(alias))
				return PTR_ERR(alias);
			if (alias)
				dentry = alias;
		} else {
			d_instantiate(dentry, inode);
		}
		swvfs_stamp_dentry(dentry, gen);
		file->f_mode |= FMODE_CREATED;
		err = finish_open(file, dentry, NULL);
		dput(alias);
		return err;
	}
	swvfs_free_req(r);

	/* Already exists: O_EXCL must fail; otherwise resolve and open it. Force the
	 * lookup — the filer just told us the name exists, so re-resolve even a cached
	 * negative whose invalidation is still in flight (else we'd return ENOENT). */
	if (err == -EEXIST && !(open_flag & O_EXCL))
		return swvfs_finish_no_open(dir, dentry, file, true);
	return err;
}

static SWVFS_MKDIR_RET seaweedvfs_mkdir(SWVFS_IDMAP idmap, struct inode *dir,
					struct dentry *dentry, umode_t mode)
{
	int err = swvfs_make(dir, dentry, mode | S_IFDIR, SWVFS_OP_MKDIR);

	return SWVFS_MKDIR_RESULT(err);
}

/* Create a special file (device node, fifo, or socket). The full st_mode
 * (type | perm) goes in req.mode; the encoded device number in req.size. */
static int seaweedvfs_mknod(SWVFS_IDMAP idmap, struct inode *dir,
			    struct dentry *dentry, umode_t mode, dev_t rdev)
{
	struct swvfs_request *r;
	struct inode *inode;
	unsigned int gen;
	int err;

	if (!S_ISCHR(mode) && !S_ISBLK(mode) && !S_ISFIFO(mode) &&
	    !S_ISSOCK(mode))
		return -EINVAL;
	if (dentry->d_name.len > SWVFS_NAME_MAX)
		return -ENAMETOOLONG;

	r = swvfs_req_from_dentry(SWVFS_OP_MKNOD, dentry);
	if (IS_ERR(r))
		return PTR_ERR(r);
	r->req.mode = mode;
	r->req.size = new_encode_dev(rdev);
	err = swvfs_set_owner(r, dentry->d_parent);
	if (err) {
		swvfs_free_req(r);
		return err;
	}

	/* Parent generation sampled before the RPC (see swvfs_stamp_dentry). */
	gen = atomic_read(&SWVFS_I(dir)->cache_gen);
	err = swvfs_send(r);
	if (err == 0) {
		swvfs_tell_of_names(dir);
		inode = swvfs_iget(dir->i_sb, &r->reply.attr, dir,
				   &dentry->d_name, 0, r->changes, true);
		if (IS_ERR(inode))
			err = PTR_ERR(inode);
		else {
			d_instantiate(dentry, inode);
			swvfs_stamp_dentry(dentry, gen);
		}
	}
	swvfs_free_req(r);
	return err;
}

/* The name `dentry` of a file is new or about to go. If the file stays in use, get
 * its current link count and id, by which a lookup of another name finds this inode:
 * another client may have linked it. Fails if there is no answer and the count here
 * is outdated. If another client took the name from the file, *other is the number of
 * what has it now, or of the file. The VFS itself has `refs` references to the name. */
static int swvfs_refresh_links(struct dentry *dentry, unsigned int refs, u64 *other)
{
	struct inode *inode = d_inode(dentry);
	const struct swvfs_attr *a;
	struct swvfs_request *r;
	bool used;
	int err;

	spin_lock(&inode->i_lock);
	used = d_count(dentry) > refs ||
	       !hlist_is_singular_node(&dentry->SWVFS_D_ALIAS, &inode->i_dentry);
	spin_unlock(&inode->i_lock);
	if (!used && inode->i_private)
		return 0;
	r = swvfs_req_from_dentry(SWVFS_OP_LOOKUP, dentry);
	if (IS_ERR(r))
		return PTR_ERR(r);
	a = &r->reply.attr;
	err = swvfs_send(r);
	if (err == 0 && a->ino == inode->i_ino && swvfs_may_be_of(inode, a)) {
		swvfs_outdate_replies(inode);
		spin_lock(&inode->i_lock);
		set_nlink(inode, a->nlink ?: 1);
		SWVFS_I(inode)->link_id = swvfs_link_id(a);
		spin_unlock(&inode->i_lock);
	} else if (err == 0 || err == -ENOENT) {
		*other = err ? inode->i_ino : a->ino;
		err = 0;
	} else if (inode->i_private) {
		err = 0;
	}
	swvfs_free_req(r);
	return err;
}

/* The links that the inode of `dentry` has without this name, or an error. */
static int swvfs_links_left(struct dentry *dentry, unsigned int refs, u64 *other)
{
	struct inode *inode = d_inode(dentry);
	int err;

	if (S_ISDIR(inode->i_mode))
		return 0;
	err = swvfs_refresh_links(dentry, refs, other);
	return err ?: max_t(int, inode->i_nlink, 1) - 1;
}

/* The daemon removed a name of the inode, which has `links` left. If the name was no
 * longer its own, it keeps its links: fetch those of both files again. */
static void swvfs_name_removed(struct inode *inode, int links, u64 other)
{
	if (other) {
		swvfs_invalidate(other, NULL, true);
		return;
	}
	if (links)
		swvfs_outdate_attr(inode);
	else
		swvfs_outdate_replies(inode);
	set_nlink(inode, links);
	inode_set_ctime_current(inode);
	swvfs_tell_of_names(inode);
}

static int swvfs_remove(struct inode *dir, struct dentry *dentry, u32 op)
{
	struct swvfs_request *r;
	struct inode *inode = d_inode(dentry);
	struct mutex *names = swvfs_names_lock(inode);
	u64 other = 0;
	int links, err;

	r = swvfs_req_from_dentry(op, dentry);
	if (IS_ERR(r))
		return PTR_ERR(r);
	mutex_lock(names);
	links = swvfs_links_left(dentry, 1, &other);
	err = links < 0 ? links : swvfs_send(r);
	if (err == 0) {
		/*
		 * Drop the removed entry to nlink 0 so the final iput evicts it
		 * (and, if a later ino=hash(path) create reuses the inode before
		 * eviction, swvfs_apply_attr re-inits the count via set_nlink).
		 * The parent directory's link count is left to the daemon (see
		 * swvfs_make): a drop_nlink(dir) here would underflow through 0
		 * and WARN once a concurrent attr refresh has reset it to 2.
		 */
		swvfs_name_removed(inode, links, other);
		swvfs_tell_of_names(dir);
	}
	mutex_unlock(names);
	swvfs_free_req(r);
	return err;
}

static int seaweedvfs_unlink(struct inode *dir, struct dentry *dentry)
{
	return swvfs_remove(dir, dentry, SWVFS_OP_UNLINK);
}

static int seaweedvfs_rmdir(struct inode *dir, struct dentry *dentry)
{
	return swvfs_remove(dir, dentry, SWVFS_OP_RMDIR);
}

static int seaweedvfs_setattr(SWVFS_IDMAP idmap, struct dentry *dentry,
			      struct iattr *iattr)
{
	struct inode *inode = d_inode(dentry);
	struct swvfs_request *r;
	unsigned int gen;
	int err;

	err = setattr_prepare(idmap, dentry, iattr);
	if (err)
		return err;

	r = swvfs_req_from_dentry(SWVFS_OP_SETATTR, dentry);
	if (IS_ERR(r))
		return PTR_ERR(r);
	if (iattr->ia_valid & ATTR_MODE) {
		r->req.valid |= SWVFS_SET_MODE;
		r->req.mode = iattr->ia_mode;
	}
	if (iattr->ia_valid & ATTR_UID) {
		r->req.valid |= SWVFS_SET_UID;
		r->req.uid = from_kuid(&init_user_ns, iattr->ia_uid);
	}
	if (iattr->ia_valid & ATTR_GID) {
		r->req.valid |= SWVFS_SET_GID;
		r->req.gid = from_kgid(&init_user_ns, iattr->ia_gid);
	}
	if (iattr->ia_valid & ATTR_SIZE) {
		r->req.valid |= SWVFS_SET_SIZE;
		r->req.size = iattr->ia_size;
	}
	if (iattr->ia_valid & ATTR_MTIME) {
		r->req.valid |= SWVFS_SET_MTIME;
		r->req.mtime_sec = iattr->ia_mtime.tv_sec;
		r->req.mtime_nsec = iattr->ia_mtime.tv_nsec;
	}
	if (iattr->ia_valid & ATTR_ATIME) {
		r->req.valid |= SWVFS_SET_ATIME;
		r->req.atime_sec = iattr->ia_atime.tv_sec;
		r->req.atime_nsec = iattr->ia_atime.tv_nsec;
	}

	/* The identity this attr change targets: the daemon refuses (ESTALE) if the
	 * path meanwhile names a different object, so a stale NFS truncate/chmod (or
	 * the suid-strip file_remove_privs runs before a WRITE) can't mutate a
	 * recreated file. Mirrors the WRITE/READ expected_ino stamp. */
	r->req.expected_ino = inode->i_ino;
	r->si = SWVFS_I(inode);

	/* Snapshot the generation before the RPC. If a remote invalidation races this
	 * setattr, apply NONE of the local state — not truncate_setsize, not the reply
	 * attrs, not setattr_copy. A concurrent remote write may have won on the filer
	 * after our truncate, so the requested size is no longer authoritative;
	 * installing it could make reads return premature EOF. The invalidation already
	 * cleared i_private and dropped the page cache, so the next getattr/read
	 * refreshes from the filer (the request itself still succeeded there). */
	gen = atomic_read(&SWVFS_I(inode)->cache_gen);
	err = swvfs_send(r);
	/* The daemon may have done what failed here, as after a kill or a timeout. For
	 * a directory that counts: its group is stored with what is made in it. */
	if (err == 0 || S_ISDIR(inode->i_mode))
		swvfs_tell_other_mounts(inode);
	/* The name has a copy now, which is what the daemon changed. */
	if (err == 0 && r->reply.attr.ino &&
	    !swvfs_may_be_of(inode, &r->reply.attr))
		err = -ESTALE;
	if (err == 0 && atomic_read(&SWVFS_I(inode)->cache_gen) == gen) {
		swvfs_outdate_replies(inode);
		if ((iattr->ia_valid & ATTR_SIZE) &&
		    iattr->ia_size != i_size_read(inode))
			truncate_setsize(inode, iattr->ia_size);
		if (r->reply.attr.ino)
			swvfs_apply_attr(inode, &r->reply.attr);
		else
			setattr_copy(idmap, inode, iattr);
		mark_inode_dirty(inode);
	} else if (S_ISDIR(inode->i_mode) && inode->i_nlink) {
		swvfs_outdate_owner(inode);
	}
	swvfs_free_req(r);
	return err;
}

/* Volume space is assigned when a write reaches the filer, so nothing can be
 * reserved up front: a range inside the file is answered OK untouched, and one
 * past the end grows the file the way a truncate would. Without this hook the
 * VFS answers EOPNOTSUPP and glibc's posix_fallocate falls back to an emulation
 * that preads through the caller's descriptor, which is EBADF when it was
 * opened write-only. */
static long seaweedvfs_fallocate(struct file *file, int mode, loff_t offset,
				 loff_t len)
{
	struct inode *inode = file_inode(file);
	struct swvfs_write_order *order = SWVFS_I(inode)->order;
	struct iattr iattr = {};
	long err;

	if (mode & ~FALLOC_FL_KEEP_SIZE)
		return -EOPNOTSUPP;
	if (mode & FALLOC_FL_KEEP_SIZE)
		return 0;

	iattr.ia_valid = ATTR_SIZE | ATTR_FILE;
	iattr.ia_size = offset + len;
	iattr.ia_file = file;

	/* setattr expects i_rwsem held for write, as notify_change takes it. With an
	 * outdated size it would cut off what another mount or client wrote. */
	inode_lock(inode);
	mutex_lock(&order->lock);
	err = swvfs_refresh_size(file->f_path.dentry);
	/* A file without a name has no other size than the one here. */
	if ((!err || err == -ENOENT || err == -ESTALE) &&
	    iattr.ia_size <= i_size_read(inode))
		err = 0;
	else if (!err)
		err = seaweedvfs_setattr(SWVFS_FILE_IDMAP(file),
					 file->f_path.dentry, &iattr);
	mutex_unlock(&order->lock);
	inode_unlock(inode);
	return err;
}

static int seaweedvfs_symlink(SWVFS_IDMAP idmap, struct inode *dir,
			      struct dentry *dentry, const char *symname)
{
	struct swvfs_request *r;
	struct inode *inode;
	char *buf, *path;
	unsigned int gen;
	int err;

	if (dentry->d_name.len > SWVFS_NAME_MAX)
		return -ENAMETOOLONG;
	buf = kmalloc(SWVFS_PATH_MAX, GFP_KERNEL);
	if (!buf)
		return -ENOMEM;
	path = dentry_path_raw(dentry, buf, SWVFS_PATH_MAX);
	if (IS_ERR(path)) {
		kfree(buf);
		return PTR_ERR(path);
	}
	r = swvfs_make_req(SWVFS_OP_SYMLINK, path, strlen(path), symname,
			   strlen(symname), NULL, 0);
	kfree(buf);
	if (!r)
		return -ENOMEM;
	err = swvfs_set_owner(r, dentry->d_parent);
	if (err) {
		swvfs_free_req(r);
		return err;
	}

	/* Parent generation sampled before the RPC (see swvfs_stamp_dentry). */
	gen = atomic_read(&SWVFS_I(dir)->cache_gen);
	err = swvfs_send(r);
	if (err == 0) {
		swvfs_tell_of_names(dir);
		inode = swvfs_iget(dir->i_sb, &r->reply.attr, dir,
				   &dentry->d_name, 0, r->changes, true);
		if (IS_ERR(inode))
			err = PTR_ERR(inode);
		else {
			d_instantiate(dentry, inode);
			swvfs_stamp_dentry(dentry, gen);
		}
	}
	swvfs_free_req(r);
	return err;
}

static const char *seaweedvfs_get_link(struct dentry *dentry,
				       struct inode *inode,
				       struct delayed_call *done)
{
	struct swvfs_request *r;
	char *target;
	u32 n;
	int err;

	if (!dentry)
		return ERR_PTR(-ECHILD);
	r = swvfs_req_from_dentry(SWVFS_OP_READLINK, dentry);
	if (IS_ERR(r))
		return ERR_CAST(r);
	r->data = kmalloc(SWVFS_PATH_MAX, GFP_KERNEL);
	if (!r->data) {
		swvfs_free_req(r);
		return ERR_PTR(-ENOMEM);
	}
	r->max_data = SWVFS_PATH_MAX - 1;

	err = swvfs_send(r);
	if (err) {
		swvfs_free_req(r);
		return ERR_PTR(err);
	}
	n = min_t(u32, r->reply.datalen, SWVFS_PATH_MAX - 1);
	target = kmalloc(n + 1, GFP_KERNEL);
	if (!target) {
		swvfs_free_req(r);
		return ERR_PTR(-ENOMEM);
	}
	memcpy(target, r->data, n);
	target[n] = '\0';
	swvfs_free_req(r);

	set_delayed_call(done, kfree_link, target);
	return target;
}

static int seaweedvfs_rename(SWVFS_IDMAP idmap, struct inode *old_dir,
			     struct dentry *old_dentry, struct inode *new_dir,
			     struct dentry *new_dentry, unsigned int flags)
{
	struct inode *target = d_inode(new_dentry);
	struct swvfs_request *r;
	char *obuf, *nbuf, *op, *np;
	struct mutex *names = NULL;
	u64 other = 0;
	int links = 0, err;

	if (flags & ~RENAME_NOREPLACE)
		return -EINVAL;

	obuf = kmalloc(SWVFS_PATH_MAX, GFP_KERNEL);
	nbuf = kmalloc(SWVFS_PATH_MAX, GFP_KERNEL);
	if (!obuf || !nbuf) {
		kfree(obuf);
		kfree(nbuf);
		return -ENOMEM;
	}
	op = dentry_path_raw(old_dentry, obuf, SWVFS_PATH_MAX);
	np = dentry_path_raw(new_dentry, nbuf, SWVFS_PATH_MAX);
	if (IS_ERR(op) || IS_ERR(np)) {
		err = IS_ERR(op) ? PTR_ERR(op) : PTR_ERR(np);
		kfree(obuf);
		kfree(nbuf);
		return err;
	}
	r = swvfs_make_req(SWVFS_OP_RENAME, op, strlen(op), np, strlen(np),
			   NULL, 0);
	kfree(obuf);
	kfree(nbuf);
	if (!r)
		return -ENOMEM;

	if (target) {
		names = swvfs_names_lock(target);
		mutex_lock(names);
		/* vfs_rename() has a reference beside that of its caller. */
		links = swvfs_links_left(new_dentry, 2, &other);
	}
	err = links < 0 ? links : swvfs_send(r);
	swvfs_free_req(r);
	if (target) {
		if (!err)
			swvfs_name_removed(target, links, other);
		mutex_unlock(names);
	}
	if (err)
		return err;
	/*
	 * Don't adjust old_dir/new_dir nlink when a directory moves between
	 * parents: directory link counts are owned by the daemon (constant 2,
	 * see swvfs_make). Manual inc/drop here would race set_nlink from a
	 * concurrent attr refresh and underflow to 0 -> WARN.
	 */
	SWVFS_INODE_SET_MTIME_TS(old_dir, inode_set_ctime_current(old_dir));
	if (new_dir != old_dir)
		SWVFS_INODE_SET_MTIME_TS(new_dir, inode_set_ctime_current(new_dir));
	swvfs_tell_of_names(old_dir);
	if (new_dir != old_dir)
		swvfs_tell_of_names(new_dir);
	return 0;
}

/* Hard link: path1 = existing target (old_dentry), path2 = new link path.
 * The new dentry is wired to the SAME inode (ihold + d_instantiate). */
static int seaweedvfs_link(struct dentry *old_dentry, struct inode *dir,
			   struct dentry *new_dentry)
{
	struct inode *inode = d_inode(old_dentry);
	struct mutex *names = swvfs_names_lock(inode);
	struct swvfs_request *r;
	char *obuf, *nbuf, *op, *np;
	unsigned int links, gen;
	u64 other;
	int err;

	if (new_dentry->d_name.len > SWVFS_NAME_MAX)
		return -ENAMETOOLONG;

	obuf = kmalloc(SWVFS_PATH_MAX, GFP_KERNEL);
	nbuf = kmalloc(SWVFS_PATH_MAX, GFP_KERNEL);
	if (!obuf || !nbuf) {
		kfree(obuf);
		kfree(nbuf);
		return -ENOMEM;
	}
	op = dentry_path_raw(old_dentry, obuf, SWVFS_PATH_MAX);
	np = dentry_path_raw(new_dentry, nbuf, SWVFS_PATH_MAX);
	if (IS_ERR(op) || IS_ERR(np)) {
		err = IS_ERR(op) ? PTR_ERR(op) : PTR_ERR(np);
		kfree(obuf);
		kfree(nbuf);
		return err;
	}
	r = swvfs_make_req(SWVFS_OP_LINK, op, strlen(op), np, strlen(np),
			   NULL, 0);
	kfree(obuf);
	kfree(nbuf);
	if (!r)
		return -ENOMEM;

	/* The source object this link must attach to (a hard link is always a
	 * file). The daemon refuses if `op` meanwhile names a different object, so
	 * a stale dentry can't link the new name onto a recreated file. */
	r->req.expected_ino = inode->i_ino;

	/* Parent generation sampled before the RPC (see swvfs_stamp_dentry). */
	gen = atomic_read(&SWVFS_I(dir)->cache_gen);
	mutex_lock(names);
	links = inode->i_nlink;
	err = swvfs_send(r);
	if (err == 0) {
		swvfs_outdate_attr(inode);
		set_nlink(inode, r->reply.attr.nlink ?: links + 1);
		inode_set_ctime_current(inode);
		ihold(inode);
		d_instantiate(new_dentry, inode);
		swvfs_stamp_dentry(new_dentry, gen);
		swvfs_refresh_links(new_dentry, 1, &other);
		swvfs_tell_of_names(dir);
		swvfs_tell_of_names(inode);
	}
	mutex_unlock(names);
	swvfs_free_req(r);
	return err;
}

/* Synchronous write-through: each write streams via WRITE upcalls (the daemon
 * buffers and flushes on close/fsync); cached pages for the range are then
 * invalidated so reads see the new data.
 *
 * Chunks are submitted a window at a time so the concurrent daemon overlaps
 * their channel round-trips (mirroring swvfs_read_into); it applies same-file
 * writes in arrival order, so the data cannot be reordered. The window is
 * reaped in submission order: each chunk's wait timeout starts only once the
 * chunks before it completed, so a window shares no timeout budget. On a
 * failure, only the contiguous prefix is reported written — a later chunk may
 * still have reached the daemon, which is the same ambiguity any short write
 * to a remote filesystem has (nothing is durable until flush either way). */
static ssize_t seaweedvfs_write_iter(struct kiocb *iocb, struct iov_iter *from)
{
	struct file *file = iocb->ki_filp;
	struct inode *inode = file_inode(file);
	struct swvfs_write_order *order = SWVFS_I(inode)->order;
	char *pbuf, *path;
	size_t plen;
	loff_t start, pos;
	ssize_t written = 0;
	int err = 0;

	pbuf = kmalloc(SWVFS_PATH_MAX, GFP_KERNEL);
	if (!pbuf)
		return -ENOMEM;
	path = dentry_path_raw(file->f_path.dentry, pbuf, SWVFS_PATH_MAX);
	if (IS_ERR(path)) {
		kfree(pbuf);
		return PTR_ERR(path);
	}
	plen = strlen(path);

	inode_lock(inode);
	mutex_lock(&order->lock);
	if (iocb->ki_flags & IOCB_APPEND)
		err = swvfs_refresh_size(file->f_path.dentry);
	/* As in generic_file_write_iter, which this replaces: the position of an
	 * append and the size limits, then the set-id bits and capabilities that
	 * a write clears. */
	if (!err)
		written = generic_write_checks(iocb, from);
	if (written > 0)
		err = file_remove_privs(file);
	/* The size may have changed meanwhile, which is where an append goes. */
	if (written > 0 && !err && (iocb->ki_flags & IOCB_APPEND)) {
		err = swvfs_refresh_size(file->f_path.dentry);
		if (!err)
			written = generic_write_checks(iocb, from);
	}
	if (written <= 0 || err) {
		mutex_unlock(&order->lock);
		inode_unlock(inode);
		kfree(pbuf);
		return err ? err : written;
	}
	written = 0;
	pos = iocb->ki_pos;
	start = pos;

	while (iov_iter_count(from) > 0 && !err) {
		struct swvfs_request *reqs[SWVFS_WRITE_WINDOW];
		size_t chunks[SWVFS_WRITE_WINDOW];
		unsigned int n = 0, i;
		int suberr = 0;

		while (n < SWVFS_WRITE_WINDOW && iov_iter_count(from) > 0) {
			size_t chunk = min_t(size_t, iov_iter_count(from),
					     SWVFS_MAX_WRITE);
			struct swvfs_request *r =
				swvfs_make_write(path, plen, inode->i_ino,
						 pos, from, chunk);

			if (IS_ERR(r)) {
				suberr = PTR_ERR(r);
				break;
			}
			r->si = SWVFS_I(inode);
			if (swvfs_submit(r)) {
				swvfs_free_req(r);
				suberr = -ENOTCONN;
				break;
			}
			reqs[n] = r;
			chunks[n] = chunk;
			n++;
			pos += chunk;
		}

		/* Reap before surfacing a build/submit failure: that failure
		 * sits logically AFTER the submitted chunks (they cover earlier
		 * file ranges), and those may complete — e.g. a bad iovec after
		 * a valid first chunk must return the short prefix as written,
		 * not an error that hides applied data (and would duplicate an
		 * append on retry). */
		for (i = 0; i < n; i++) {
			int e = swvfs_wait(reqs[i]);

			if (e && !err)
				err = e;
			else if (!err)
				written += chunks[i];
			swvfs_free_req(reqs[i]);
		}
		if (!err)
			err = suberr;
	}

	if (pos > start) {
		if (written > 0) {
			swvfs_outdate_replies(inode);
			if (start + written > i_size_read(inode))
				i_size_write(inode, start + written);
			SWVFS_INODE_SET_MTIME_TS(inode,
						 inode_set_ctime_current(inode));
			SWVFS_I(inode)->fetched = false;
			iocb->ki_pos = start + written;
		}
		/* Invalidate the whole attempted range, not just the reported
		 * prefix: on a mid-window failure a later chunk may have been
		 * applied, so cached pages past the prefix are suspect too. */
		invalidate_inode_pages2_range(inode->i_mapping,
					      start >> PAGE_SHIFT,
					      (pos - 1) >> PAGE_SHIFT);
	}
	inode_unlock(inode);
	/* Before the next write, which may be an append in another mount. */
	if (pos > start)
		swvfs_tell_other_mounts(inode);
	mutex_unlock(&order->lock);
	kfree(pbuf);
	return written > 0 ? generic_write_sync(iocb, written) : err;
}

/* Whether the daemon has unsaved changes of the inode, from any mount. */
static bool swvfs_is_unsaved(u64 ino)
{
	struct swvfs_inode *si;
	bool unsaved = false;

	mutex_lock(&swvfs_lock);
	hash_for_each_possible(swvfs_writers, si, writers_node, ino)
		unsaved |= si->vfs_inode.i_ino == ino && si->unsaved;
	mutex_unlock(&swvfs_lock);
	return unsaved;
}

/* Send a FLUSH or RELEASE. If there was something to save, that set the times of
 * the file, or a failure took back what was written. */
static int swvfs_send_save(struct swvfs_request *r)
{
	struct inode *inode = &r->si->vfs_inode;
	bool unsaved = swvfs_is_unsaved(inode->i_ino);
	int err = swvfs_send(r);

	if (unsaved) {
		if (r->si->fetched)
			swvfs_outdate_attr(inode);
		swvfs_tell_other_mounts(inode);
	}
	return err;
}

static int swvfs_buffer_op(struct file *file, u32 op)
{
	struct inode *inode = file_inode(file);
	struct swvfs_request *r;
	int err;

	if (!(file->f_mode & FMODE_WRITE))
		return 0;
	r = swvfs_req_from_dentry(op, file->f_path.dentry);
	if (IS_ERR(r))
		return PTR_ERR(r);
	r->si = SWVFS_I(inode);
	r->told = true;
	r->req.expected_ino = inode->i_ino;
	err = swvfs_send_save(r);
	swvfs_free_req(r);
	return err;
}

static int seaweedvfs_flush(struct file *file, fl_owner_t id)
{
	/* A copy, so that an error is told at every close of this file, but not
	 * to who opens the inode later. */
	errseq_t since = READ_ONCE(file->f_wb_err);
	int err, lost;

	if (!(file->f_mode & FMODE_WRITE))
		return 0;
	err = swvfs_buffer_op(file, SWVFS_OP_FLUSH);
	lost = errseq_check_and_advance(&file->f_mapping->wb_err, &since);
	return err ? err : lost;
}

static int seaweedvfs_fsync(struct file *file, loff_t start, loff_t end,
			    int datasync)
{
	int err = swvfs_buffer_op(file, SWVFS_OP_FLUSH);

	return err ? err : file_check_and_advance_wb_err(file);
}

static int seaweedvfs_open_file(struct inode *inode, struct file *file)
{
	struct swvfs_inode *si = SWVFS_I(inode), *other;
	struct swvfs_write_order *order;

	if (!(file->f_mode & FMODE_WRITE))
		return 0;
	order = kzalloc(sizeof(*order), GFP_KERNEL);
	if (!order)
		return -ENOMEM;
	mutex_init(&order->lock);
	mutex_lock(&swvfs_lock);
	if (!si->writers++) {
		si->order = order;
		/* It may have been written through another mount. */
		hash_for_each_possible(swvfs_writers, other, writers_node,
				       (u64)inode->i_ino) {
			if (other->vfs_inode.i_ino != inode->i_ino)
				continue;
			si->order = other->order;
			if (other->save_count > si->save_count) {
				si->save_count = other->save_count;
				si->unsaved = other->unsaved;
			}
		}
		hash_add(swvfs_writers, &si->writers_node, (u64)inode->i_ino);
		si->order->users++;
	}
	mutex_unlock(&swvfs_lock);
	if (!order->users)
		kfree(order);
	return 0;
}

static int seaweedvfs_release_file(struct inode *inode, struct file *file)
{
	struct swvfs_inode *si = SWVFS_I(inode);
	int err;

	if (!(file->f_mode & FMODE_WRITE))
		return 0;
	mutex_lock(&swvfs_lock);
	si->closing++;
	mutex_unlock(&swvfs_lock);
	/* close() ignores the error */
	err = swvfs_buffer_op(file, SWVFS_OP_RELEASE);
	mutex_lock(&swvfs_lock);
	si->closing--;
	if (err == -ETIMEDOUT) /* no reply, which would have done this */
		swvfs_note_lost(inode->i_ino, si);
	if (!--si->writers) {
		/* Kept for the other writers, which can be those of a copied
		 * bucket's file: it may go without another word to this inode. */
		if (err && si->unsaved && !si->told)
			mapping_set_error(inode->i_mapping, -EIO);
		hash_del(&si->writers_node);
		if (!--si->order->users)
			kfree(si->order);
		si->order = NULL;
		si->unsaved = false;
		si->told = false;
		si->save_count = 0;
	}
	mutex_unlock(&swvfs_lock);
	return 0;
}

/* A distributed lock is a coherence point, not just mutual exclusion:
 * lock-mediated applications expect acquire -> read to see everything the
 * previous holder wrote before its unlock. WRITE upcalls are write-through to
 * the daemon, but the daemon publishes staged data to the filer only on FLUSH —
 * so flush before releasing, making our writes visible to the next holder. Not
 * gated on this file's FMODE_WRITE (unlike close's flush): the lock fd is often
 * read-only — flock(1) opens O_RDONLY while the writes went through another fd —
 * and the daemon's buffer is per-path, so flush is a no-op when nothing is
 * staged. A failed flush still releases (a held-forever lock is worse;
 * durability remains fsync's contract). */
static void swvfs_flush_before_unlock(struct file *file)
{
	struct swvfs_request *r =
		swvfs_req_from_dentry(SWVFS_OP_FLUSH, file->f_path.dentry);
	int err;

	if (IS_ERR(r)) {
		err = PTR_ERR(r);
	} else {
		r->si = SWVFS_I(file_inode(file));
		r->req.expected_ino = file_inode(file)->i_ino;
		err = swvfs_send_save(r);
		swvfs_free_req(r);
	}
	if (err)
		pr_warn_ratelimited("seaweedvfs: pre-unlock flush failed: %d\n",
				    err);
}

static void swvfs_give_up_flock(struct file *file, struct file_lock *fl,
				bool granted);

/* Distributed advisory locks (flock + fcntl POSIX byte-range): route the lock
 * through the daemon to the filer's lock service so it is honoured across
 * mounts, then mirror it into the VFS's local lock state so the kernel releases
 * it on close (which re-enters with F_UNLCK -> a distributed unlock). Blocking
 * acquires poll, since the distributed service has no server-side wait queue.
 * F_GETLK fills `fl` with a conflicting lock (or F_UNLCK if none). Only used
 * when distributed_locks=1. */
static int swvfs_dist_lock(struct file *file, struct file_lock *fl,
			   bool is_flock, bool getlk, bool blocking)
{
	bool unlock = SWVFS_FL_IS_UNLOCK(fl);
	u32 type = unlock ? 3 : (SWVFS_FL_IS_READ(fl) ? 1 : 2);

	for (;;) {
		struct swvfs_request *r;
		char *buf, *path;
		int err;

		buf = kmalloc(SWVFS_PATH_MAX, GFP_KERNEL);
		if (!buf)
			return -ENOMEM;
		path = dentry_path_raw(file->f_path.dentry, buf, SWVFS_PATH_MAX);
		if (IS_ERR(path)) {
			kfree(buf);
			return PTR_ERR(path);
		}
		r = swvfs_make_req(SWVFS_OP_LOCK, path, strlen(path), NULL, 0, NULL, 0);
		kfree(buf);
		if (!r)
			return -ENOMEM;
		r->req.mode = getlk ? SWVFS_LOCK_GETLK :
			      unlock ? SWVFS_LOCK_UNLOCK : SWVFS_LOCK_TRY;
		r->req.uid = type;
		r->req.gid = SWVFS_FL_PID(fl);
		r->req.offset = fl->fl_start;
		r->req.size = fl->fl_end;
		r->req.mtime_sec = (s64)(unsigned long)SWVFS_FL_OWNER(fl);
		r->req.valid = is_flock ? SWVFS_LOCK_FLOCK : 0;
		err = swvfs_send(r);

		if (getlk) {
			if (err == 0 && r->reply.nentries) {
				/* Map the wire type (1 rd / 2 wr / 3 unlock) back to
				 * the kernel's F_RDLCK / F_WRLCK / F_UNLCK. */
				SWVFS_FL_TYPE(fl) = r->reply.attr.mode == 1 ? F_RDLCK :
						    r->reply.attr.mode == 2 ? F_WRLCK :
									      F_UNLCK;
				fl->fl_start = r->reply.attr.size;
				fl->fl_end = r->reply.attr.mtime_sec;
				SWVFS_FL_PID(fl) = r->reply.attr.uid;
			} else if (err == 0) {
				SWVFS_FL_TYPE(fl) = F_UNLCK;
			}
			swvfs_free_req(r);
			return err;
		}
		swvfs_free_req(r);

		if (unlock) {
			/* Mirror the release locally regardless of the RPC result,
			 * which only swvfs_give_up_flock (FL_EXISTS) is told. */
			locks_lock_file_wait(file, fl);
			return SWVFS_FL_FLAGS(fl) & FL_EXISTS ? err : 0;
		}
		if (err == 0) {
			/* The other half of the coherence point: the previous
			 * holder's writes may predate our cached pages/attrs,
			 * and its invalidation push may still be in flight.
			 * Drop this inode's cache so reads under the lock
			 * re-fetch (same actions as a pushed invalidation). */
			swvfs_drop_cached(file_inode(file));
			err = locks_lock_file_wait(file, fl); /* record locally */
			if (err && is_flock)
				swvfs_give_up_flock(file, fl, true);
			return err;
		}
		if (err == -EAGAIN && blocking) {
			if (msleep_interruptible(50))
				return -EINTR;
			continue;
		}
		return err; /* -EAGAIN (non-blocking) or a channel/RPC error */
	}
}

/* A refused flock gives up the one it was to convert, as flock(2) does before it
 * waits or fails. Two holders of a shared lock that both want it exclusive would
 * otherwise keep each other from it for ever. One that the filer has granted, and
 * only this mount refuses, goes as well: no close would release it. */
static void swvfs_give_up_flock(struct file *file, struct file_lock *fl,
				bool granted)
{
	struct file_lock held;

	locks_init_lock(&held);
	locks_copy_lock(&held, fl);
	SWVFS_FL_TYPE(&held) = F_UNLCK;
	SWVFS_FL_FLAGS(&held) |= FL_EXISTS;
	if (locks_lock_file_wait(file, &held) == -ENOENT && !granted)
		return;
	swvfs_flush_before_unlock(file);
	if (!swvfs_dist_lock(file, &held, true, false, false))
		return;
	/* The filer may still have it. Keep it here as well, so that the next try
	 * or the close gives it up. */
	SWVFS_FL_TYPE(&held) = F_RDLCK;
	SWVFS_FL_FLAGS(&held) &= ~FL_EXISTS;
	locks_lock_file_wait(file, &held);
}

static int seaweedvfs_flock(struct file *file, int cmd, struct file_lock *fl)
{
	struct mutex *lock = &SWVFS_I(file_inode(file))->flock_lock;
	bool blocking = SWVFS_FL_FLAGS(fl) & FL_SLEEP;
	bool unlock = SWVFS_FL_IS_UNLOCK(fl);
	int err;

	if (unlock)
		swvfs_flush_before_unlock(file); /* can be slow */
	/* Threads and children that share the file are one owner: a late unlock of
	 * one would release what another has got since. So the filer and the
	 * kernel's list change together, and nothing sleeps for a lock meanwhile. */
	SWVFS_FL_FLAGS(fl) &= ~FL_SLEEP;
	for (;;) {
		if (unlock)
			mutex_lock(lock); /* also when killed: close has no other try */
		else if (mutex_lock_killable(lock))
			return -EINTR;
		err = swvfs_dist_lock(file, fl, true, false, false);
		if (err == -EAGAIN)
			swvfs_give_up_flock(file, fl, false);
		mutex_unlock(lock);
		if (err != -EAGAIN || !blocking)
			return err;
		if (msleep_interruptible(50))
			return -EINTR;
	}
}

static int seaweedvfs_lock(struct file *file, int cmd, struct file_lock *fl)
{
	if (cmd != F_GETLK && SWVFS_FL_IS_UNLOCK(fl))
		swvfs_flush_before_unlock(file);
	return swvfs_dist_lock(file, fl, false, cmd == F_GETLK, cmd == F_SETLKW);
}

static int seaweedvfs_xattr_get(const struct xattr_handler *handler,
				struct dentry *dentry, struct inode *inode,
				const char *name, void *value, size_t size)
{
	struct swvfs_request *r;
	char *buf, *path;
	int err;
	u32 n;

	buf = kmalloc(SWVFS_PATH_MAX, GFP_KERNEL);
	if (!buf)
		return -ENOMEM;
	path = dentry_path_raw(dentry, buf, SWVFS_PATH_MAX);
	if (IS_ERR(path)) {
		kfree(buf);
		return PTR_ERR(path);
	}
	r = swvfs_make_req(SWVFS_OP_GETXATTR, path, strlen(path), name,
			   strlen(name), NULL, 0);
	kfree(buf);
	if (!r)
		return -ENOMEM;
	r->data = kmalloc(XATTR_SIZE_MAX, GFP_KERNEL);
	if (!r->data) {
		swvfs_free_req(r);
		return -ENOMEM;
	}
	r->max_data = XATTR_SIZE_MAX;

	/* Read the xattr of the object this handle names, not whatever now sits at
	 * the path: a stale handle must not disclose a recreated object's xattrs
	 * (incl. security.*). Files by inode, directories by generation (flagged by
	 * EXPECT_DIR, as for setxattr). The daemon returns -ESTALE on a mismatch. */
	if (S_ISDIR(inode->i_mode)) {
		r->req.valid |= SWVFS_EXPECT_DIR;
		r->req.expected_ino = inode->i_generation;
	} else {
		r->req.expected_ino = inode->i_ino;
	}

	err = swvfs_send(r);
	if (err) {
		swvfs_free_req(r);
		return err;
	}
	n = r->reply.datalen;
	if (size == 0) {
		swvfs_free_req(r);
		return n;
	}
	if (n > size) {
		swvfs_free_req(r);
		return -ERANGE;
	}
	memcpy(value, r->data, n);
	swvfs_free_req(r);
	return n;
}

static int seaweedvfs_xattr_set(const struct xattr_handler *handler,
				SWVFS_IDMAP idmap, struct dentry *dentry,
				struct inode *inode, const char *name,
				const void *value, size_t size, int flags)
{
	struct swvfs_request *r;
	char *buf, *path;
	bool remove = (value == NULL);
	int err;

	buf = kmalloc(SWVFS_PATH_MAX, GFP_KERNEL);
	if (!buf)
		return -ENOMEM;
	path = dentry_path_raw(dentry, buf, SWVFS_PATH_MAX);
	if (IS_ERR(path)) {
		kfree(buf);
		return PTR_ERR(path);
	}
	r = swvfs_make_req(SWVFS_OP_SETXATTR, path, strlen(path), name,
			   strlen(name), remove ? NULL : value,
			   remove ? 0 : size);
	kfree(buf);
	if (!r)
		return -ENOMEM;
	r->req.mode = flags;
	r->req.valid = remove ? SWVFS_XATTR_REMOVE : 0;
	/* The object this xattr targets: a file by inode, or a directory by its
	 * GENERATION (its path-hash inode moves on rename). req.mode is taken by
	 * the xattr flags, so the SWVFS_EXPECT_DIR valid bit tells the daemon which
	 * expected_ino carries. The daemon refuses (-ESTALE) if the path meanwhile
	 * names a different object, so a stale handle can't set an xattr on a
	 * recreated file OR directory. */
	if (S_ISDIR(inode->i_mode)) {
		r->req.valid |= SWVFS_EXPECT_DIR;
		r->req.expected_ino = inode->i_generation;
	} else {
		r->req.expected_ino = inode->i_ino;
	}
	err = swvfs_send(r);
	swvfs_free_req(r);
	if (err == 0)
		swvfs_tell_other_mounts(inode);
	return err;
}

static ssize_t seaweedvfs_listxattr(struct dentry *dentry, char *buffer,
				    size_t size)
{
	struct swvfs_request *r;
	int err;
	u32 n;

	r = swvfs_req_from_dentry(SWVFS_OP_LISTXATTR, dentry);
	if (IS_ERR(r))
		return PTR_ERR(r);
	r->data = kmalloc(XATTR_LIST_MAX, GFP_KERNEL);
	if (!r->data) {
		swvfs_free_req(r);
		return -ENOMEM;
	}
	r->max_data = XATTR_LIST_MAX;

	/* List the xattrs of the object this handle names (see xattr_get): a stale
	 * handle must not disclose a recreated object's xattr keys. */
	if (S_ISDIR(d_inode(dentry)->i_mode)) {
		r->req.valid |= SWVFS_EXPECT_DIR;
		r->req.expected_ino = d_inode(dentry)->i_generation;
	} else {
		r->req.expected_ino = d_inode(dentry)->i_ino;
	}

	err = swvfs_send(r);
	if (err) {
		swvfs_free_req(r);
		return err;
	}
	n = r->reply.datalen;
	if (size == 0) {
		swvfs_free_req(r);
		return n;
	}
	if (n > size) {
		swvfs_free_req(r);
		return -ERANGE;
	}
	memcpy(buffer, r->data, n);
	swvfs_free_req(r);
	return n;
}

static const struct xattr_handler seaweedvfs_xattr_handler = {
	.prefix = "", /* match every namespace; VFS enforces namespace policy */
	.get = seaweedvfs_xattr_get,
	.set = seaweedvfs_xattr_set,
};

static const struct xattr_handler *const seaweedvfs_xattr_handlers[] = {
	&seaweedvfs_xattr_handler,
	NULL,
};

static const struct inode_operations seaweedvfs_dir_inode_ops = {
	.lookup = seaweedvfs_lookup,
	.getattr = seaweedvfs_getattr,
	.listxattr = seaweedvfs_listxattr,
	.create = seaweedvfs_create,
	.atomic_open = seaweedvfs_atomic_open,
	.mkdir = seaweedvfs_mkdir,
	.mknod = seaweedvfs_mknod,
	.unlink = seaweedvfs_unlink,
	.rmdir = seaweedvfs_rmdir,
	.rename = seaweedvfs_rename,
	.symlink = seaweedvfs_symlink,
	.link = seaweedvfs_link,
	.setattr = seaweedvfs_setattr,
};

static const struct inode_operations seaweedvfs_symlink_inode_ops = {
	.get_link = seaweedvfs_get_link,
	.getattr = seaweedvfs_getattr,
	.listxattr = seaweedvfs_listxattr,
	.setattr = seaweedvfs_setattr,
};

static const struct file_operations seaweedvfs_dir_ops = {
	.read = generic_read_dir,
	.iterate_shared = seaweedvfs_readdir,
	.llseek = generic_file_llseek,
	/* The filer has each change of a name before the call that made it returns.
	 * Whether it is on disk there is up to the filer's store. */
	.fsync = noop_fsync,
};

static const struct inode_operations seaweedvfs_file_inode_ops = {
	.getattr = seaweedvfs_getattr,
	.listxattr = seaweedvfs_listxattr,
	.setattr = seaweedvfs_setattr,
};

static const struct file_operations seaweedvfs_file_ops = {
	.read_iter = seaweedvfs_read_iter,
	.write_iter = seaweedvfs_write_iter,
	.llseek = seaweedvfs_llseek,
	.mmap = generic_file_readonly_mmap,
	.open = seaweedvfs_open_file,
	.flush = seaweedvfs_flush,
	.fsync = seaweedvfs_fsync,
	.fallocate = seaweedvfs_fallocate,
	.release = seaweedvfs_release_file,
};

/* Same as seaweedvfs_file_ops but with distributed flock; selected per-inode
 * when the module is loaded with distributed_locks=1. */
static const struct file_operations seaweedvfs_file_ops_dlm = {
	.read_iter = seaweedvfs_read_iter,
	.write_iter = seaweedvfs_write_iter,
	.llseek = seaweedvfs_llseek,
	.mmap = generic_file_readonly_mmap,
	.open = seaweedvfs_open_file,
	.flush = seaweedvfs_flush,
	.fsync = seaweedvfs_fsync,
	.fallocate = seaweedvfs_fallocate,
	.release = seaweedvfs_release_file,
	.flock = seaweedvfs_flock,
	.lock = seaweedvfs_lock,
};

static const struct address_space_operations seaweedvfs_aops = {
	.read_folio = seaweedvfs_read_folio,
	.readahead = seaweedvfs_readahead,
};

/* Fetch filesystem-wide stats from the daemon (filer Statistics RPC). */
static int swvfs_statfs_fetch(struct swvfs_statfs *st)
{
	struct swvfs_request *r;
	int err;

	r = swvfs_make_req(SWVFS_OP_STATFS, "/", 1, NULL, 0, NULL, 0);
	if (!r)
		return -ENOMEM;
	r->data = kmalloc(sizeof(struct swvfs_statfs), GFP_KERNEL);
	if (!r->data) {
		swvfs_free_req(r);
		return -ENOMEM;
	}
	r->max_data = sizeof(struct swvfs_statfs);

	err = swvfs_send(r);
	if (err) {
		swvfs_free_req(r);
		return err;
	}
	if (r->reply.datalen < sizeof(struct swvfs_statfs)) {
		swvfs_free_req(r);
		return -EIO;
	}
	memcpy(st, r->data, sizeof(*st));
	swvfs_free_req(r);
	return 0;
}

/* statfs answers change slowly, but df-polling monitoring agents call it every
 * few seconds and each call was a full upcall round trip. Serve a short-TTL
 * cache instead; global like the upcall itself (one daemon per host, and the
 * request is always for "/"). The mutex also dedupes a concurrent df storm
 * into one upcall. */
#define SWVFS_STATFS_TTL_MS 2000
static struct swvfs_statfs swvfs_statfs_cache;
static unsigned long swvfs_statfs_stamp; /* jiffies|1 of the last fetch; 0 = never */
static DEFINE_MUTEX(swvfs_statfs_lock);

static int swvfs_statfs_cached(struct swvfs_statfs *st)
{
	int err = 0;

	mutex_lock(&swvfs_statfs_lock);
	if (swvfs_statfs_stamp &&
	    time_before(jiffies, swvfs_statfs_stamp +
				 msecs_to_jiffies(SWVFS_STATFS_TTL_MS))) {
		*st = swvfs_statfs_cache;
	} else {
		err = swvfs_statfs_fetch(st);
		if (!err) {
			swvfs_statfs_cache = *st;
			swvfs_statfs_stamp = jiffies | 1UL;
		}
	}
	mutex_unlock(&swvfs_statfs_lock);
	return err;
}

static int seaweedvfs_statfs(struct dentry *dentry, struct kstatfs *buf)
{
	struct swvfs_statfs st;
	int err = swvfs_statfs_cached(&st);

	if (err)
		return err;

	buf->f_type = SEAWEEDVFS_MAGIC;
	buf->f_bsize = st.bsize;
	buf->f_blocks = st.blocks;
	buf->f_bfree = st.bfree;
	buf->f_bavail = st.bavail;
	buf->f_files = st.files;
	buf->f_ffree = st.ffree;
	buf->f_namelen = st.namelen;
	return 0;
}

/* Always evict on last unref (no on-disk inode cache); same as the
 * generic_delete_inode helper, which 7.0 removed. */
static int seaweedvfs_drop_inode(struct inode *inode)
{
	return 1;
}

static struct inode *swvfs_alloc_inode(struct super_block *sb)
{
	struct swvfs_inode *si =
		alloc_inode_sb(sb, swvfs_inode_cachep, GFP_KERNEL);

	if (!si)
		return NULL;
	atomic_set(&si->cache_gen, 0);
	si->owner_outdated = false;
	si->ident = 0;
	si->stored = false;
	si->link_id = 0;
	si->indexed = 0;
	si->writers = 0;
	si->closing = 0;
	si->unsaved = false;
	si->told = false;
	si->save_count = 0;
	si->fetched = false;
	return &si->vfs_inode;
}

/* RCU-deferred by the VFS; just return the object to its slab. */
static void swvfs_free_inode(struct inode *inode)
{
	kmem_cache_free(swvfs_inode_cachep, SWVFS_I(inode));
}

/* Slab constructor: init only the embedded VFS inode and the mutex (runs once per
 * object, and must survive reuse); cache_gen is (re)set per allocation in swvfs_alloc_inode. */
static void swvfs_inode_init_once(void *p)
{
	struct swvfs_inode *si = p;

	inode_init_once(&si->vfs_inode);
	mutex_init(&si->flock_lock);
}

static const struct super_operations seaweedvfs_super_ops = {
	.alloc_inode = swvfs_alloc_inode,
	.free_inode = swvfs_free_inode,
	.statfs = seaweedvfs_statfs,
	.drop_inode = seaweedvfs_drop_inode,
};

static struct inode *swvfs_make_root(struct super_block *sb)
{
	struct inode *inode = new_inode(sb);

	if (!inode)
		return NULL;
	inode->i_ino = SEAWEEDVFS_ROOT_INO;
	inode->i_mode = S_IFDIR | 0755;
	inode->i_uid = current_fsuid();
	inode->i_gid = current_fsgid();
	SWVFS_INODE_INIT_TS(inode);
	inode->i_op = &seaweedvfs_dir_inode_ops;
	inode->i_fop = &seaweedvfs_dir_ops;
	set_nlink(inode, 2);
	/* Hash the root like every other inode so a daemon-pushed invalidation for a
	 * root-level namespace change (ino == SEAWEEDVFS_ROOT_INO) can ilookup it;
	 * new_inode() alone leaves it unhashed, so ilookup would miss it and a remote
	 * create/delete/rename directly under "/" would never reach the cache. */
	insert_inode_hash(inode);
	return inode;
}

/*
 * NFS export (docs/nfs-stale-inode.md). The filesystem is path-addressed, so a
 * handle can't be a bare inode number — it carries the inode *and* the path:
 * [u64 inode][NUL-terminated path], with the file/dir kind in the fid_type. The
 * kernel side stays thin: walk the encoded path and check the inode; when that
 * fails (the object was renamed), ask the daemon for the verified current path
 * (SWVFS_OP_RESOLVE, served from the filer's index of the inode numbers that were
 * given out, or from its forwarding index) and walk that instead.
 * Both the daemon (verify-before-answer) and the kernel (re-check after the
 * walk) gate on the stored inode, so a reused path can never resolve to the
 * wrong object — every edge degrades to ESTALE.
 *
 * A directory that is shown with a path hash has its generation in the handle.
 */
#define SWVFS_FILEID_PATH 0xF1	   /* file handle: inode (u64) + NUL-term path */
#define SWVFS_FILEID_PATH_DIR 0xF2 /* legacy dir handle: path-hash in the slot */
/* Directory handle with the GENERATION in the u64 slot (the path hash that
 * 0xF2 stored there is redundant — recomputable from the encoded path). Legacy
 * 0xF2 handles issued before the upgrade keep resolving with their original
 * accept-any-directory semantics (gen 0 = don't check). */
#define SWVFS_FILEID_PATH_DIR_GEN 0xF3
#define SWVFS_FILEID_PATH_DIR_INO 0xF4 /* dir handle: stored inode (u64) + path */

/* Tell each daemon, once per cached inode, that its number goes out in a handle. */
static void swvfs_index_inode(struct inode *inode, const char *path)
{
	s64 connection = atomic64_read(&swvfs_stat_connects);
	struct swvfs_request *r;
	int err;

	if (SWVFS_I(inode)->indexed == connection ||
	    inode->i_ino == SEAWEEDVFS_ROOT_INO)
		return;
	r = swvfs_make_req(SWVFS_OP_INDEX, path, strlen(path), NULL, 0, NULL, 0);
	if (!r)
		return;
	r->req.offset = inode->i_ino;
	err = swvfs_send(r);
	swvfs_free_req(r);
	if (!err || err == -ENOSYS)
		SWVFS_I(inode)->indexed = connection;
}

static int seaweedvfs_encode_fh(struct inode *inode, __u32 *fh, int *max_len,
				struct inode *parent)
{
	u64 ino = inode->i_ino;
	struct dentry *dentry;
	char *buf, *path;
	int plen, words, type, ret = FILEID_INVALID;

	/* Need a *connected* alias so the path is rooted at the mount and will
	 * round-trip through fh_to_dentry; any such alias resolves to this inode
	 * (hard links share it). d_find_alias skips disconnected/unhashed aliases;
	 * none => nothing encodable, which is the honest answer. */
	dentry = d_find_alias(inode);
	if (!dentry)
		return FILEID_INVALID;

	buf = kmalloc(SWVFS_PATH_MAX, GFP_KERNEL);
	if (!buf) {
		dput(dentry);
		return FILEID_INVALID;
	}
	path = dentry_path_raw(dentry, buf, SWVFS_PATH_MAX);
	if (IS_ERR(path))
		goto out;

	/* Handle layout: one u64 (the inode number; for a directory shown with a
	 * path hash, which moves with renames and is recomputable from the path
	 * anyway, its generation), then the NUL-terminated path. */
	if (!S_ISDIR(inode->i_mode)) {
		type = SWVFS_FILEID_PATH;
	} else if (SWVFS_I(inode)->stored) {
		type = SWVFS_FILEID_PATH_DIR_INO;
	} else {
		type = SWVFS_FILEID_PATH_DIR_GEN;
		ino = inode->i_generation;
	}
	plen = strlen(path) + 1;	/* keep the NUL so decode stays bounded */
	words = DIV_ROUND_UP(sizeof(ino) + plen, sizeof(__u32));
	if (words > *max_len) {
		*max_len = words;	/* report the space we need; stay INVALID */
		goto out;
	}
	fh[words - 1] = 0;		/* zero the trailing pad deterministically */
	memcpy(fh, &ino, sizeof(ino));
	memcpy((char *)fh + sizeof(ino), path, plen);
	*max_len = words;
	ret = type;
	if (type != SWVFS_FILEID_PATH_DIR_GEN)
		swvfs_index_inode(inode, path);
out:
	kfree(buf);
	dput(dentry);
	return ret;
}

/* Walk an FS-relative path from the mount root to a connected dentry, driving
 * the normal per-component ->lookup (one daemon upcall each when uncached). The
 * buffer is consumed in place by strsep(). Returns a ref'd dentry, or
 * ERR_PTR(-ESTALE) when a component is missing or a non-directory appears
 * mid-path. "/" (or "") resolves to the mount root. */
static struct dentry *swvfs_path_to_dentry(struct super_block *sb, char *path)
{
	struct dentry *parent = dget(sb->s_root);
	char *p = path, *name;

	while ((name = strsep(&p, "/")) != NULL) {
		struct dentry *child;

		if (!*name)
			continue;	/* skip empties from leading/dup/trailing '/' */
		if (!d_can_lookup(parent)) {
			dput(parent);
			return ERR_PTR(-ESTALE);
		}
		child = SWVFS_LOOKUP_COMPONENT(name, parent);
		dput(parent);
		if (IS_ERR(child))
			return child;
		if (d_is_negative(child)) {
			dput(child);
			return ERR_PTR(-ESTALE);
		}
		parent = child;
	}
	return parent;
}

/* Decode the (client-controlled) handle into *ino, *kind (SWVFS_RESOLVE_*), and a
 * NUL-terminated, bounded path buffer (kmalloc'd). The length checks matter:
 * fh_len comes off the wire, and struct fid lives in a knfsd_fh capped at
 * MAX_HANDLE_SZ — an unchecked read past it is an out-of-bounds access. NULL on
 * a handle we don't recognise (-> ESTALE), ERR_PTR on OOM. */
static char *swvfs_fh_decode(struct fid *fid, int fh_len, int fh_type, u64 *ino,
			     u32 *kind)
{
	size_t nbytes, plen;
	char *path;

	switch (fh_type) {
	case SWVFS_FILEID_PATH:
		*kind = SWVFS_RESOLVE_FILE;
		break;
	case SWVFS_FILEID_PATH_DIR:
	case SWVFS_FILEID_PATH_DIR_GEN:
		*kind = SWVFS_RESOLVE_DIR_GEN;
		break;
	case SWVFS_FILEID_PATH_DIR_INO:
		*kind = SWVFS_RESOLVE_DIR;
		break;
	default:
		return NULL;
	}
	if (fh_len <= 0 || fh_len > MAX_HANDLE_SZ / (int)sizeof(__u32))
		return NULL;
	nbytes = (size_t)fh_len * sizeof(__u32);
	if (nbytes <= sizeof(*ino))
		return NULL;	/* need the u64 plus at least one path byte */
	memcpy(ino, fid->raw, sizeof(*ino));
	/* A legacy dir handle's slot holds the (redundant) path hash, not a
	 * generation: zero it so every check downgrades to accept-any-dir. */
	if (fh_type == SWVFS_FILEID_PATH_DIR)
		*ino = 0;
	plen = nbytes - sizeof(*ino);
	path = kmalloc(plen + 1, GFP_KERNEL);
	if (!path)
		return ERR_PTR(-ENOMEM);
	memcpy(path, (char *)fid->raw + sizeof(*ino), plen);
	path[plen] = '\0';	/* force-terminate: the bytes are untrusted */
	return path;
}

/* Walk `path` and accept the dentry it lands on. A file handle must match its
 * inode exactly, so a directory (or a recreated file) squatting the old path
 * can't satisfy it — it falls through to the daemon resolve instead. The same
 * holds for a directory handle with a stored inode. For one with a generation
 * `ino` carries that (0 = legacy handle: accept any
 * directory, the semantics it was issued under); a recreated directory has a
 * fresh generation and falls through to the daemon resolve, which then also
 * fails it — never the wrong directory. `path` is consumed in place. Returns a
 * ref'd dentry or ERR_PTR(-ESTALE). */
static struct dentry *swvfs_walk_verify(struct super_block *sb, char *path,
					u64 ino, u32 kind)
{
	struct dentry *d = swvfs_path_to_dentry(sb, path);
	bool ok;

	if (IS_ERR(d))
		return d;
	if (kind == SWVFS_RESOLVE_DIR_GEN)
		ok = d_is_dir(d) &&
		     (ino == 0 || d_inode(d)->i_generation == (u32)ino);
	else
		ok = d_is_dir(d) == (kind == SWVFS_RESOLVE_DIR) &&
		     d_inode(d)->i_ino == ino;
	if (ok)
		return d;
	dput(d);
	return ERR_PTR(-ESTALE);
}

/* Ask the daemon for the verified current path of a renamed handle (it expands
 * its forwarding index / directory-move redirects and verifies against the
 * filer before answering). Returns a kmalloc'd NUL-terminated path, or NULL if
 * the daemon can't resolve it. */
static char *swvfs_resolve_upcall(u64 ino, u32 kind, const char *encoded)
{
	struct swvfs_request *r = swvfs_make_req(SWVFS_OP_RESOLVE, encoded,
						 strlen(encoded), NULL, 0,
						 NULL, 0);
	char *path = NULL;

	if (!r)
		return NULL;
	r->req.offset = ino;
	r->req.mode = kind;
	r->data = kmalloc(SWVFS_PATH_MAX, GFP_KERNEL);
	if (!r->data) {
		swvfs_free_req(r);
		return NULL;
	}
	r->max_data = SWVFS_PATH_MAX;
	if (swvfs_send(r) == 0 && r->reply.datalen > 0 &&
	    r->reply.datalen < SWVFS_PATH_MAX) {
		path = kmalloc(r->reply.datalen + 1, GFP_KERNEL);
		if (path) {
			memcpy(path, r->data, r->reply.datalen);
			path[r->reply.datalen] = '\0';
		}
	}
	swvfs_free_req(r);
	return path;
}

static struct dentry *seaweedvfs_fh_to_dentry(struct super_block *sb,
					      struct fid *fid, int fh_len,
					      int fh_type)
{
	u64 ino;
	u32 kind;
	char *path = swvfs_fh_decode(fid, fh_len, fh_type, &ino, &kind);
	struct dentry *res;
	char *cur;

	if (IS_ERR_OR_NULL(path))
		return ERR_CAST(path);	/* NULL -> knfsd reports ESTALE */
	res = swvfs_walk_verify(sb, path, ino, kind); /* consumes path's bytes */
	if (IS_ERR(res)) {
		/* Renamed? The daemon resolves the handle's ORIGINAL path (the
		 * walk above strsep-mutated our copy, so re-derive it from the
		 * wire bytes) through its forwarding index. */
		kfree(path);
		path = swvfs_fh_decode(fid, fh_len, fh_type, &ino, &kind);
		if (IS_ERR_OR_NULL(path))
			return ERR_CAST(path);
		cur = swvfs_resolve_upcall(ino, kind, path);
		if (cur) {
			res = swvfs_walk_verify(sb, cur, ino, kind);
			kfree(cur);
		}
	}
	kfree(path);
	return IS_ERR(res) ? ERR_PTR(-ESTALE) : res;
}

static struct dentry *seaweedvfs_fh_to_parent(struct super_block *sb,
					      struct fid *fid, int fh_len,
					      int fh_type)
{
	/* Resolve the (possibly renamed) child, then take its parent from the
	 * dcache — the walk connected every component, so d_parent is the real
	 * current parent, not a guess derived from the stale encoded path. */
	struct dentry *child = seaweedvfs_fh_to_dentry(sb, fid, fh_len, fh_type);
	struct dentry *parent;

	if (IS_ERR_OR_NULL(child))
		return child;
	parent = dget_parent(child);
	dput(child);
	return parent;
}

static const struct export_operations seaweedvfs_export_ops = {
	.encode_fh = seaweedvfs_encode_fh,
	.fh_to_dentry = seaweedvfs_fh_to_dentry,
	.fh_to_parent = seaweedvfs_fh_to_parent,
	/* A remote, daemon-backed fs: attrs aren't atomic with ops and can change
	 * on the filer behind our back, so weak cache consistency is meaningless.
	 * The EXPORT_OP_* constants are #defines, so the #ifdef guards keep this
	 * building on kernels that predate the newer flags. */
	.flags = EXPORT_OP_NOWCC
#ifdef EXPORT_OP_NOATOMIC_ATTR
		| EXPORT_OP_NOATOMIC_ATTR
#endif
#ifdef EXPORT_OP_REMOTE_FS
		| EXPORT_OP_REMOTE_FS
#endif
		,
};

static int seaweedvfs_fill_super(struct super_block *sb, struct fs_context *fc)
{
	struct swvfs_mount *m;
	struct swvfs_statfs st;
	struct inode *root;
	bool connected;
	int err;

	/* Fail the mount when it cannot work, instead of succeeding and
	 * returning ENOTCONN from every operation: require a connected daemon,
	 * then probe through it to the filer with a live statfs (a daemon that
	 * cannot reach its filer is equally dead). BeeGFS-style mount sanity
	 * check; bounded by the 30s upcall timeout and killable. */
	mutex_lock(&swvfs_lock);
	connected = swvfs_connected;
	mutex_unlock(&swvfs_lock);
	if (!connected) {
		pr_warn("seaweedvfs: mount refused: no daemon connected on /dev/seaweedvfs\n");
		return -ENOTCONN;
	}
	err = swvfs_statfs_fetch(&st);
	if (err) {
		pr_warn("seaweedvfs: mount refused: daemon/filer probe failed: %d\n",
			err);
		return err;
	}

	sb->s_magic = SEAWEEDVFS_MAGIC;
	sb->s_op = &seaweedvfs_super_ops;
	SWVFS_SET_DEFAULT_D_OP(sb, &seaweedvfs_dentry_ops); /* keys on parent gen */
	sb->s_export_op = &seaweedvfs_export_ops; /* NFS export (experimental) */
	/* s_xattr lost an inner const across versions; cast to its actual type. */
	sb->s_xattr = (typeof(sb->s_xattr))seaweedvfs_xattr_handlers;
	sb->s_blocksize = PAGE_SIZE;
	sb->s_blocksize_bits = PAGE_SHIFT;
	sb->s_maxbytes = MAX_LFS_FILESIZE;
	sb->s_time_gran = 1;
	sb->s_flags |= SB_NOSEC; /* allow S_NOSEC caching (see swvfs_apply_attr) */

	/* get_tree_nodev leaves s_bdi as the noop bdi (ra_pages = 0), which disables
	 * read-ahead entirely — cold reads would then fault one folio at a time,
	 * one daemon upcall + one tiny range read per 4 KiB. Set up a real bdi so
	 * the page cache batches reads into our SWVFS_READAHEAD_MAX upcalls. */
	err = super_setup_bdi(sb);
	if (err)
		return err;
	sb->s_bdi->ra_pages = SWVFS_RA_PAGES;
	sb->s_bdi->io_pages = SWVFS_RA_PAGES;

	root = swvfs_make_root(sb);
	if (!root)
		return -ENOMEM;
	sb->s_root = d_make_root(root);
	if (!sb->s_root)
		return -ENOMEM;

	m = kzalloc(sizeof(*m), GFP_KERNEL);
	if (!m)
		return -ENOMEM;
	m->sb = sb;
	sb->s_fs_info = m;
	down_write(&swvfs_sb_sem);
	list_add(&m->node, &swvfs_mounts);
	up_write(&swvfs_sb_sem);
	pr_info("seaweedvfs: mounted\n");
	return 0;
}

/* fs_context mount path (the legacy ->mount/mount_nodev hook was removed in
 * 7.0). We parse no options, so the context just wires get_tree_nodev. */
static int seaweedvfs_get_tree(struct fs_context *fc)
{
	return get_tree_nodev(fc, seaweedvfs_fill_super);
}

static const struct fs_context_operations seaweedvfs_context_ops = {
	.get_tree = seaweedvfs_get_tree,
};

static int seaweedvfs_init_fs_context(struct fs_context *fc)
{
	fc->ops = &seaweedvfs_context_ops;
	return 0;
}

static void seaweedvfs_kill_sb(struct super_block *sb)
{
	struct swvfs_mount *m = sb->s_fs_info;

	/* Unlink under the write lock: it blocks until in-flight invalidations
	 * (sem readers) finish, so none still references this sb when
	 * kill_anon_super frees it below. */
	down_write(&swvfs_sb_sem);
	if (m)
		list_del(&m->node);
	up_write(&swvfs_sb_sem);
	kfree(m);
	sb->s_fs_info = NULL;
	pr_info("seaweedvfs: unmounted\n");
	kill_anon_super(sb);
}

static struct file_system_type seaweedvfs_fs_type = {
	.owner = THIS_MODULE,
	.name = "seaweedvfs",
	.init_fs_context = seaweedvfs_init_fs_context,
	.kill_sb = seaweedvfs_kill_sb,
	.fs_flags = 0,
};

static int __init seaweedvfs_init(void)
{
	int i, err;

	for (i = 0; i < ARRAY_SIZE(swvfs_names_locks); i++)
		mutex_init(&swvfs_names_locks[i]);
	swvfs_inode_cachep = kmem_cache_create(
		"seaweedvfs_inode", sizeof(struct swvfs_inode), 0,
		SLAB_RECLAIM_ACCOUNT | SLAB_ACCOUNT, swvfs_inode_init_once);
	if (!swvfs_inode_cachep) {
		pr_err("seaweedvfs: inode cache create failed\n");
		return -ENOMEM;
	}

	/* Unbound so read-ahead fetches run concurrently (matching the daemon). */
	swvfs_ra_wq = alloc_workqueue("swvfs_ra", WQ_UNBOUND, 0);
	if (!swvfs_ra_wq) {
		pr_err("seaweedvfs: alloc_workqueue failed\n");
		kmem_cache_destroy(swvfs_inode_cachep);
		return -ENOMEM;
	}
	err = misc_register(&swvfs_miscdev);
	if (err) {
		pr_err("seaweedvfs: misc_register failed: %d\n", err);
		destroy_workqueue(swvfs_ra_wq);
		kmem_cache_destroy(swvfs_inode_cachep);
		return err;
	}
	/* Introspection; the module works without it, so failure is not fatal. */
	swvfs_proc_dir = proc_mkdir("fs/seaweedvfs", NULL);
	if (swvfs_proc_dir)
		proc_create_single("status", 0444, swvfs_proc_dir,
				   swvfs_status_show);
	err = register_filesystem(&seaweedvfs_fs_type);
	if (err) {
		pr_err("seaweedvfs: register_filesystem failed: %d\n", err);
		if (swvfs_proc_dir)
			remove_proc_subtree("fs/seaweedvfs", NULL);
		misc_deregister(&swvfs_miscdev);
		destroy_workqueue(swvfs_ra_wq);
		kmem_cache_destroy(swvfs_inode_cachep);
		return err;
	}
	pr_info("seaweedvfs: loaded (v%s); /dev/seaweedvfs ready\n",
		SEAWEEDVFS_VERSION);
	return 0;
}

static void __exit seaweedvfs_exit(void)
{
	unregister_filesystem(&seaweedvfs_fs_type);
	if (swvfs_proc_dir)
		remove_proc_subtree("fs/seaweedvfs", NULL);
	misc_deregister(&swvfs_miscdev);
	destroy_workqueue(swvfs_ra_wq); /* drains any in-flight read-ahead */
	/* free_inode returns inodes to the slab via RCU; wait for those callbacks
	 * before destroying the cache they free into. */
	rcu_barrier();
	kmem_cache_destroy(swvfs_inode_cachep);
	pr_info("seaweedvfs: unloaded\n");
}

module_init(seaweedvfs_init);
module_exit(seaweedvfs_exit);

MODULE_LICENSE("GPL");
MODULE_AUTHOR("SeaweedFS");
MODULE_DESCRIPTION("SeaweedFS kernel VFS client");
MODULE_VERSION(SEAWEEDVFS_VERSION);
