# seaweed-vfs distributed file locking (DLM) — design

**Status:** implemented, **opt-in, off by default** (`sw-fuse --dlm-writes`).
With it on, a writable file holds the filer's distributed lock for its path, so
only one mount writes a given file at a time. Mirrors
`weed/cluster/lock_client.go` (the Go `weed mount`'s `LiveLock`),
which is likewise off unless asked for (`-dlm`).

It defaults off because the cost is paid on every create whether or not anything
contends. Each acquire opens a fresh `LockConn` — a new gRPC connection — then
makes a `DistributedLock` round-trip and spawns a renewal task, ~3.5 ms per
file. Measured over five alternating 2000-create runs: median 125 creates/sec
without, 87 with. And the contended path is worse than slow, for the reason in
[The single-threaded constraint](#the-single-threaded-constraint-vs-the-go-mount)
below — one of those five runs fell to 4/sec on 45 lock timeouts, each of which
stalls the entire mount, not just the file being created.

## Two halves, three clients

"Distributed locking" spans two independent concerns whose costs are nothing
alike. Advisory locks are free until an application takes one; write
coordination taxes every create. They are worth keeping separately
controllable rather than collapsing into a single switch.

| | write coordination<br>(one mount writes a file at a time) | advisory routing<br>(`flock`/`fcntl` across mounts) |
|---|---|---|
| Go `weed mount` | `-dlm` (off) | `-dlm.locks` (off), or `-dlm` |
| `sw-kd` | not implemented | `--distributed-locks`, alias `--dlm-locks` (off), + module `distributed_locks=1`; also the cache-coherence contract |
| `sw-fuse` | `--dlm-writes` (off) | not implemented (see Out of scope) |

The `--dlm-locks` alias exists so the halves are named consistently across
clients; `--distributed-locks` keeps working, so deployed configs and the module
parameter are unaffected.

In the Go client neither half goes with writeback cache, noted here because it is
easy to trip over: `-dlm -writebackCache` and `-dlm.locks -writebackCache` keep
`flock` to the mount, and the mount only logs it at start. "Writeback implies
single-writer" justifies dropping write coordination. Advisory locks would need
more than their routing there: what was written under a lock has to be stored
before the next mount gets it.

## What it is

The filer is the authority for a cluster-wide advisory lock keyed by a name (the
file path). `sw-fuse` takes that lock when a file is opened for writing or
created, renews it in the background, and releases it on close. A second mount
opening the same file for writing blocks until the first releases — cross-mount
write coordination, the same guarantee the Go mount provides.

## Protocol (`sw-client::lock`)

`DistributedLock(LockRequest{name, seconds_to_lock, renew_token, owner})` →
`LockResponse{renew_token, lock_host_moved_to, error, ...}`:

- **Acquire:** empty `renew_token`; the filer grants a token, or returns
  `error = "lock already owned by <owner>"` if held (by *any* owner — the filer
  rejects a second fresh acquire regardless of who holds it).
- **Renew:** pass the previous token; the filer rotates it and extends the TTL.
  A background task renews at `TTL/2` (TTL = 7s, matching the filer).
- **Release:** `DistributedUnlock(name, renew_token)`.
- **Routing:** the filer lock ring shards a key to an owning filer. We start at
  the seed filer and follow the `lock_host_moved_to` redirect, so the
  client-side hash ring is not needed; on repeated transport failure we fall
  back to the seed.

## Wiring (`sw-fuse`)

- **Per inode, refcounted.** The filer rejects a second acquire of a held lock —
  even from the same owner — so opening one file twice for write on one mount
  would self-deadlock if locked per handle. The lock is therefore keyed by
  inode and refcounted by the number of writable handles; the first writer
  acquires, the last to close releases.
- **rename** migrates the inode's lock to the new path (acquire new, release
  old); **unlink** / **rename-over-target** drop the lock so a file recreated at
  the same path is not blocked by a defunct one.

## The single-threaded constraint (vs. the Go mount)

The Go mount blocks **indefinitely** to acquire (go-fuse dispatches each upcall
on its own goroutine, so one blocked `open` doesn't stall the mount). `sw-fuse`
is built on `fuser`, whose `Filesystem` methods take `&mut self` — upcalls are
**serialized**, so a blocked `open` stalls the *whole* mount, and a killed
client would wedge it permanently.

So `sw-fuse` acquires with a **bounded** wait (`TTL + 1s`): instant when
uncontended; under contention it waits out the deadline and then proceeds
*without* the lock (logged), rather than wedging. The deadline outlasts the TTL,
so a crashed holder's lock — which the filer expires at the TTL — is still
acquired. This trades the Go mount's strict blocking for liveness, which the
single-threaded front-end requires.

A consequence: cross-mount **handoff latency** is bounded below by when the
kernel delivers the FUSE `RELEASE` upcall after `close()` (often a couple of
seconds), since the lock is released in `release()`.

## Verified

End-to-end against a live filer (two `sw-fuse` mounts): a writer on mount A
blocks a writer on mount B for the same file; B acquires and completes the write
the moment A closes. Single-mount operation (create/write/rename/link/unlink) is
unaffected.

## Out of scope

- The pre-rename dual-path locking the Go mount does (locking both old and new
  paths to fence other mounts during a rename) — here rename only migrates the
  file's own lock.
- POSIX advisory locks (`fcntl`/`flock`): the `posix_lock` RPC is plumbed in
  `sw-client` but not wired to FUSE `getlk`/`setlk`. This DLM is the mount's
  internal write coordination, a separate concern.
