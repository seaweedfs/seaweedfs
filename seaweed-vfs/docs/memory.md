# sw-kd daemon — resident memory

**Scope:** the `sw-kd` kernel-module userspace daemon. Covers what holds memory, why RSS can
creep on a busy mount, and the knobs to bound it. See also
[`inode-map-memory.md`](inode-map-memory.md) (that map is `sw-fuse`-only; `sw-kd`
is stateless on paths and keeps no such table).

## What holds memory

`sw-kd` keeps **no per-file namespace state** — no inode/attr/dentry table that
grows with the filer's file count. State clones per request share these, all
bounded:

| structure | bound |
|---|---|
| whole-chunk read cache (`sw-client` `VolumeReader.chunks`) | LRU cap, `--chunk-cache-mb` (default 256 MiB) |
| sequential-detection map (`streams`) | `STREAM_TRACK_CAP` (4096 files); clears on overflow |
| volume-location cache (`cache`) | number of volumes |
| single-flight gates (`inflight`) | in-flight whole-needle fetches; dropped on every exit path |
| write buffers (`bufs`) | files open for write, one for all names of a file; removed on `RELEASE`/unlink; staged bytes bounded per file |
| `readdir_cache` / `read_entry` | one entry each |
| io_uring slot buffers (`--io-uring` only) | `RING_QD` × `RING_BUF` ≈ 256 × ~1 MiB ≈ 260 MiB, fixed at startup |

So the **live working set** has a fixed ceiling regardless of how many files the
mount touches. The read cache is the biggest single piece and is legitimate
resident memory, not a leak.

## Why RSS still creeps

The daemon allocates many short-lived, mixed-size buffers under sustained reads
(whole needles up to a few MiB, request copies, protobuf/HTTP-2 buffers) across a
multi-threaded tokio runtime. The default glibc `malloc` opens per-thread arenas
and returns freed memory to the OS only reluctantly, so **RSS ratchets toward the
allocation high-water mark and rarely falls** — it looks like a leak but the live
heap is stable. It correlates with the number of files accessed because that is
allocation churn, not retained per-file state.

**Fix:** the daemon uses **jemalloc** (`tikv-jemallocator`, Linux) with a purge
thread and short decay (`background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:1000`,
see `main.rs`). jemalloc defragments and hands freed pages back, keeping RSS near
the live working set. Override at runtime with `_RJEM_MALLOC_CONF`.

## Tunables

- `--chunk-cache-mb N` — whole-chunk read cache cap. Lower it (e.g. `64`) on a
  memory-constrained or browse/metadata-heavy mount; `0` disables the cache.
  Streaming throughput benefits from a larger cache (prefetch-ahead headroom).
- `_RJEM_MALLOC_CONF=...` — jemalloc runtime config (decay, arenas, profiling).
- glibc builds only (no jemalloc): `MALLOC_ARENA_MAX=2` and
  `MALLOC_TRIM_THRESHOLD_=131072` blunt arena fragmentation — a quick confirmation
  that the creep is allocator retention rather than a real leak.

## Profiling

- Watch RSS: `while :; do grep VmRSS /proc/$(pgrep -x sw-kd)/status; sleep 60; done`
- Heap profile (jemalloc): run with
  `_RJEM_MALLOC_CONF=prof:true,prof_active:true,lg_prof_sample:19` and dump with
  the `prof.dump` mallctl (or `MALLOC_CONF=...,prof_prefix:/tmp/jeprof`), then
  `jeprof --show_bytes <bin> <heap>`.
- Or, in a repro on a test box: `heaptrack sw-kd --filer ...`.
