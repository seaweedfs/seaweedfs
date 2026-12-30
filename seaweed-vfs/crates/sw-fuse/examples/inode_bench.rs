//! Memory benchmark for the inode map: a never-forgetting map grows with every
//! inode ever touched; the current map releases entries on `forget`, so it
//! plateaus at the kernel working set. A counting global allocator measures
//! live heap precisely.
//!
//! Run: `cargo run -p sw-fuse --release --example inode_bench [N]` (default 1M).

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use sw_fuse::inode::{ino_for, InodeMap};

static LIVE: AtomicUsize = AtomicUsize::new(0);

/// Wraps the system allocator to track net live bytes. `realloc` is left to the
/// trait default (alloc + copy + dealloc), so it accounts through these two.
struct Counting;
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let p = System.alloc(l);
        if !p.is_null() {
            LIVE.fetch_add(l.size(), Ordering::Relaxed);
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        System.dealloc(p, l);
        LIVE.fetch_sub(l.size(), Ordering::Relaxed);
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

fn live() -> usize {
    LIVE.load(Ordering::Relaxed)
}

/// The pre-change map: a bidirectional index with a monotonic counter and no
/// `forget`, kept here only as a benchmark baseline.
struct OldInodeMap {
    fwd: HashMap<u64, String>,
    rev: HashMap<String, u64>,
    next: u64,
}
impl OldInodeMap {
    fn new() -> Self {
        let mut m = Self {
            fwd: HashMap::new(),
            rev: HashMap::new(),
            next: 2,
        };
        m.fwd.insert(1, "/".to_string());
        m.rev.insert("/".to_string(), 1);
        m
    }
    fn get_or_alloc(&mut self, path: &str) -> u64 {
        if let Some(&ino) = self.rev.get(path) {
            return ino;
        }
        let ino = self.next;
        self.next += 1;
        self.fwd.insert(ino, path.to_string());
        self.rev.insert(path.to_string(), ino);
        ino
    }
}

fn mib(bytes: usize) -> f64 {
    bytes as f64 / (1024.0 * 1024.0)
}

fn main() {
    let n: usize = std::env::args()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(1_000_000);

    // Source paths (a moderately deep tree); allocated before any measurement
    // so they are excluded from the per-map deltas below.
    let paths: Vec<String> = (0..n).map(|i| format!("/d{}/f{}", i % 1024, i)).collect();
    let avg_len: f64 = paths.iter().map(|p| p.len()).sum::<usize>() as f64 / n as f64;

    println!("inode map memory benchmark: {n} entries, avg path {avg_len:.1} bytes\n");

    // Scenario 1 — all N inodes resident at once (e.g. N open files). Shows the
    // footprint of the working set (a comparable no-forget map vs the current
    // map, both bidirectional).
    let base = live();
    let mut old = OldInodeMap::new();
    for p in &paths {
        old.get_or_alloc(p);
    }
    let old_resident = live() - base;
    drop(old);

    let base = live();
    let t = Instant::now();
    let mut map = InodeMap::new();
    for p in &paths {
        map.reference(ino_for(p), p, ino_for(p));
    }
    let insert_ns = t.elapsed().as_nanos() as f64 / n as f64;
    let new_resident = live() - base;
    drop(map);

    println!("=== {n} inodes held resident ===");
    println!("{:<24}{:>14}{:>20}", "", "no forget", "current");
    println!(
        "{:<24}{:>14.1}{:>20.1}",
        "heap (MiB)",
        mib(old_resident),
        mib(new_resident)
    );
    println!(
        "{:<24}{:>14}{:>20}",
        "bytes / entry",
        old_resident / n,
        new_resident / n
    );

    // Churn: touch all N inodes but release each immediately, so at most one is
    // referenced at a time (e.g. `find` over a large tree). Without forget the
    // map grows to all N; the current map plateaus at the working set because
    // forget frees the entry and reuses the slot.
    let base = live();
    let mut old = OldInodeMap::new();
    for p in &paths {
        old.get_or_alloc(p); // no forget exists
    }
    let old_churn = live() - base;
    drop(old);

    let base = live();
    let t = Instant::now();
    let mut map = InodeMap::new();
    for p in &paths {
        let ino = ino_for(p);
        map.reference(ino, p, ino);
        map.forget(ino, 1);
    }
    let churn_ns = t.elapsed().as_nanos() as f64 / n as f64;
    let new_churn = live() - base;
    drop(map);

    println!("\n=== touch {n} inodes, releasing each immediately ===");
    println!("{:<24}{:>14}{:>20}", "", "no forget", "current");
    println!(
        "{:<24}{:>14.1}{:>20.3}",
        "heap retained (MiB)",
        mib(old_churn),
        mib(new_churn)
    );

    println!("\ncurrent map: {insert_ns:.0} ns/insert, {churn_ns:.0} ns/(insert+forget)");
}
