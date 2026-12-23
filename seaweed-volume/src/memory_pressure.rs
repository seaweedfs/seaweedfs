//! Refuse new data-carrying requests while the container this server runs in
//! is close to its memory limit, instead of being OOM-killed by the kernel.
//!
//! The request budgets (-concurrentUploadLimitMB and friends) count request
//! bodies. They do not see what else a busy server holds: buffers per
//! request, task and thread stacks, socket buffers, and file pages written
//! but not yet on disk. On a slow disk that last part alone can fill a
//! container. The kernel accounts all of it to the cgroup, so this module
//! samples the cgroup and turns "nearly full" into answers a client can retry.
//!
//! It is off unless [`start`] is called with a percentage, and it stays off
//! where there is no cgroup v2 memory limit to measure against.
//!
//! Mirrors Go's `weed/util/mempressure`.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::Duration;

use crate::metrics;

/// What a refused client is told to wait, in seconds. Memory held by pages
/// waiting for a disk drains over seconds, not milliseconds.
pub const RETRY_AFTER_SECONDS: &str = "2";

/// How far below the refuse mark usage must fall before requests are admitted
/// again, so a server at the mark does not alternate between admitting and
/// refusing on every sample.
const HYSTERESIS_PERCENT: i32 = 10;

/// The kinds of refused work, as counted in
/// `SeaweedFS_memory_pressure_refused_total`.
pub const KIND_READ: &str = "read";
pub const KIND_WRITE: &str = "write";
pub const KIND_COMPACT: &str = "compact";

/// How often [`start`]'s sampler reads the cgroup.
pub const SAMPLE_INTERVAL: Duration = Duration::from_millis(100);

/// Spaces the heap trims: at most one per this many samples (2 s) while usage
/// is at the refuse mark or refusals are on.
const RECLAIM_EVERY_SAMPLES: u32 = 20;

/// When refusals end, everything that waited or was told to retry comes back
/// at once, and a busy server takes in more than the hysteresis leaves before
/// the next reading. So requests are let in gradually: RAMP_FIRST of them until
/// the next sample, then twice as many at each sample, and all of them once
/// that passes RAMP_LAST (about a second). Reaching the mark again ends the
/// ramp.
const RAMP_FIRST: i64 = 4;
const RAMP_LAST: i64 = 1024;

/// The cgroup v2 hierarchy, as mounted in a container.
const CGROUP_ROOT: &str = "/sys/fs/cgroup";

/// Why the cgroup could not be read.
#[derive(Debug)]
pub enum CgroupError {
    /// Nothing to measure against: no cgroup v2, or a cgroup without a memory
    /// limit (`memory.max` is absent or the literal `max`).
    NoLimit,
    /// A file of a limited cgroup could not be read or parsed.
    Read(PathBuf, String),
}

impl std::fmt::Display for CgroupError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CgroupError::NoLimit => write!(f, "no cgroup v2 memory limit"),
            CgroupError::Read(path, e) => write!(f, "read {}: {}", path.display(), e),
        }
    }
}

impl std::error::Error for CgroupError {}

/// One reading of the container's memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Usage {
    /// What the kernel cannot give back at once: everything charged to the
    /// cgroup except clean file cache, which reclaim drops without I/O. That
    /// covers the active list as well as the inactive one: a server whose
    /// files are being read keeps them in active cache up to its limit, and
    /// counting that would refuse requests on a healthy server for as long as
    /// it is read. File pages that are dirty or under writeback are counted:
    /// they stay until the disk has taken them.
    pub used: u64,
    pub limit: u64,
}

/// Checks a `-memoryRefusePercent` value: 0 (off), or a mark the monitor can
/// honour.
pub fn validate_refuse_percent(refuse_percent: i32) -> Result<(), String> {
    if refuse_percent == 0 {
        return Ok(());
    }
    check_mark(refuse_percent)
}

/// A mark must leave room for the hysteresis below it and be at most 100.
fn check_mark(refuse_percent: i32) -> Result<(), String> {
    if refuse_percent > HYSTERESIS_PERCENT && refuse_percent <= 100 {
        return Ok(());
    }
    Err(format!(
        "memory refuse percent {}: must be between {} and 100",
        refuse_percent,
        HYSTERESIS_PERCENT + 1
    ))
}

/// Whether new data-carrying requests are refused, shared by the sampler and
/// the request paths. The default never refuses: nothing samples it.
#[derive(Debug, Default)]
pub struct MemoryPressure {
    refusing: AtomicBool,
    /// Set once a monitor publishes to it: from then on refusals can start
    /// at any moment.
    monitored: AtomicBool,
    /// Set from the end of a refusal until every request is admitted again;
    /// meanwhile `ramp_left` is how many more are until the next sample.
    ramping: AtomicBool,
    ramp_left: AtomicI64,
    /// Woken when more requests are admitted: refusals end, or the ramp after
    /// them moves on.
    lifted: tokio::sync::Notify,
}

impl MemoryPressure {
    /// Whether the container is near its memory limit. Requests ask
    /// [`MemoryPressure::admit`] instead.
    pub fn refusing(&self) -> bool {
        self.refusing.load(Ordering::Acquire)
    }

    /// Whether to let a new data-carrying request in. Counts it against the
    /// ramp that follows a refusal.
    pub fn admit(&self) -> bool {
        if self.refusing() {
            return false;
        }
        !self.ramping.load(Ordering::Acquire) || self.ramp_left.fetch_sub(1, Ordering::AcqRel) > 0
    }

    /// Whether a monitor publishes to this state, so that refusals can start
    /// at any moment. Go's mempressure.Enabled.
    pub fn monitored(&self) -> bool {
        self.monitored.load(Ordering::Acquire)
    }

    /// Waits up to `wait` for the request to be admitted and reports whether it
    /// was.
    pub async fn wait_until_admitting(&self, wait: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            // Created before the check, so a lift in between still wakes it.
            let lifted = self.lifted.notified();
            if self.admit() {
                return true;
            }
            if tokio::time::timeout_at(deadline, lifted).await.is_err() {
                return self.admit();
            }
        }
    }

    /// Counts a request refused for memory pressure, by kind ("read",
    /// "write", "compact").
    pub fn refused(kind: &str) {
        metrics::MEMORY_PRESSURE_REFUSED_COUNTER
            .with_label_values(&["volumeServer", kind])
            .inc();
    }
}

type ReadUsage = Box<dyn FnMut() -> Result<Usage, CgroupError> + Send>;

/// Decides from periodic readings whether to refuse.
pub struct MemoryMonitor {
    refuse_at: u64,
    admit_at: u64,
    read: ReadUsage,
    pressure: Arc<MemoryPressure>,
    /// Returns memory the process no longer needs to the kernel. glibc keeps
    /// freed chunks in its arenas (see `malloc_tuning`), and the cgroup counts
    /// them as anonymous memory: a reading at the mark may be partly freed
    /// heap, and a server that has just shed its load allocates and frees too
    /// little for glibc to give that heap back on its own.
    reclaim: Option<Box<dyn FnMut() + Send>>,
    samples_since_reclaim: u32,
    ramp_size: i64,
}

impl MemoryMonitor {
    /// Refuses at `refuse_percent` of the limit and admits again below
    /// `refuse_percent - 10`, a few requests at first (see RAMP_FIRST),
    /// publishing the decision to `pressure`. `read` supplies the readings.
    pub fn new(
        refuse_percent: i32,
        pressure: Arc<MemoryPressure>,
        read: impl FnMut() -> Result<Usage, CgroupError> + Send + 'static,
    ) -> Result<Self, String> {
        check_mark(refuse_percent)?;
        pressure.monitored.store(true, Ordering::Release);
        Ok(Self {
            refuse_at: refuse_percent as u64,
            admit_at: (refuse_percent - HYSTERESIS_PERCENT) as u64,
            read: Box::new(read),
            pressure,
            reclaim: None,
            // The first reading at the mark is reclaimed before it is judged.
            samples_since_reclaim: RECLAIM_EVERY_SAMPLES,
            ramp_size: 0,
        })
    }

    /// Sets what [`MemoryMonitor::sample`] calls to return freed memory.
    pub fn with_reclaim(mut self, reclaim: impl FnMut() + Send + 'static) -> Self {
        self.reclaim = Some(Box::new(reclaim));
        self
    }

    fn at_or_above(usage: Usage, percent: u64) -> bool {
        u128::from(usage.used) * 100 >= u128::from(usage.limit) * u128::from(percent)
    }

    /// Comes before `refusing` is cleared, so no request slips in between.
    fn start_ramp(&mut self) {
        self.ramp_size = RAMP_FIRST;
        self.pressure
            .ramp_left
            .store(self.ramp_size, Ordering::Release);
        self.pressure.ramping.store(true, Ordering::Release);
    }

    /// Called at every sample below the mark: one at the mark must not let more
    /// in just before it refuses.
    fn advance_ramp(&mut self) {
        if !self.pressure.ramping.load(Ordering::Acquire) {
            return;
        }
        self.ramp_size *= 2;
        if self.ramp_size > RAMP_LAST {
            self.pressure.ramping.store(false, Ordering::Release);
        } else {
            self.pressure
                .ramp_left
                .store(self.ramp_size, Ordering::Release);
        }
        self.pressure.lifted.notify_waiters();
    }

    /// Takes one reading and updates the decision. A reading that fails leaves
    /// the decision as it was, and a ramp under way goes on. A reading that
    /// finds no limit any more ends the refusals: there is nothing left to
    /// protect the server from, and a failed reading would not lift them.
    /// Mirrors Go's Monitor.Sample.
    pub fn sample(&mut self) {
        let mut usage = match (self.read)() {
            Ok(usage) if usage.limit != 0 => usage,
            Err(CgroupError::NoLimit) => {
                let ramping = self.pressure.ramping.swap(false, Ordering::AcqRel);
                let refusing = self.pressure.refusing.swap(false, Ordering::AcqRel);
                if ramping || refusing {
                    self.pressure.lifted.notify_waiters();
                }
                if refusing {
                    metrics::MEMORY_PRESSURE_REFUSING.set(0);
                    tracing::info!(
                        "memory pressure: the container memory limit was removed; admitting data requests again"
                    );
                }
                return;
            }
            _ => {
                // The ramp goes on: readings that keep failing must not hold
                // requests to its last step for good.
                if !self.pressure.refusing() {
                    self.advance_ramp();
                }
                return;
            }
        };
        self.samples_since_reclaim = self.samples_since_reclaim.saturating_add(1);
        if let Some(reclaim) = self.reclaim.as_mut()
            && self.samples_since_reclaim >= RECLAIM_EVERY_SAMPLES
            && (self.pressure.refusing() || Self::at_or_above(usage, self.refuse_at))
        {
            self.samples_since_reclaim = 0;
            reclaim();
            if let Ok(again) = (self.read)()
                && again.limit != 0
            {
                usage = again;
            }
        }
        metrics::MEMORY_PRESSURE_USED_BYTES.set(i64::try_from(usage.used).unwrap_or(i64::MAX));
        metrics::MEMORY_PRESSURE_LIMIT_BYTES.set(i64::try_from(usage.limit).unwrap_or(i64::MAX));
        if Self::at_or_above(usage, self.refuse_at) {
            if !self.pressure.refusing.swap(true, Ordering::AcqRel) {
                metrics::MEMORY_PRESSURE_REFUSING.set(1);
                tracing::warn!(
                    "memory pressure: {} of {} MiB in use (>= {}%); refusing new data requests",
                    usage.used >> 20,
                    usage.limit >> 20,
                    self.refuse_at
                );
            }
        } else if !self.pressure.refusing() {
            self.advance_ramp();
        } else if !Self::at_or_above(usage, self.admit_at) {
            self.start_ramp();
            self.pressure.refusing.store(false, Ordering::Release);
            metrics::MEMORY_PRESSURE_REFUSING.set(0);
            self.pressure.lifted.notify_waiters();
            tracing::info!(
                "memory pressure: {} of {} MiB in use (< {}%); admitting data requests again",
                usage.used >> 20,
                usage.limit >> 20,
                self.admit_at
            );
        }
    }
}

/// Begins sampling this process's cgroup on a thread of its own and makes
/// `pressure` follow it, reporting whether it did. `refuse_percent` 0 leaves
/// it off. Without a cgroup v2 memory limit on the process's own cgroup it
/// returns an error and stays off: a limit set only on a parent cgroup is not
/// followed.
pub fn start(refuse_percent: i32, pressure: Arc<MemoryPressure>) -> Result<bool, String> {
    if refuse_percent == 0 {
        return Ok(false);
    }
    let dir = std::fs::read_to_string("/proc/self/cgroup")
        .ok()
        .and_then(|proc_self_cgroup| cgroup_dir(&proc_self_cgroup, Path::new(CGROUP_ROOT)))
        .ok_or_else(|| CgroupError::NoLimit.to_string())?;
    read_cgroup(&dir).map_err(|e| match e {
        CgroupError::NoLimit => no_limit_on(&dir),
        e => e.to_string(),
    })?;
    let mut monitor = MemoryMonitor::new(refuse_percent, pressure, move || read_cgroup(&dir))?
        .with_reclaim(|| {
            crate::malloc_tuning::trim_heap();
        });
    std::thread::Builder::new()
        .name("memory-pressure".to_string())
        .spawn(move || {
            loop {
                monitor.sample();
                std::thread::sleep(SAMPLE_INTERVAL);
            }
        })
        .map_err(|e| format!("start the sampler: {e}"))?;
    Ok(true)
}

/// This process's cgroup v2 directory under `root`, from the contents of
/// `/proc/self/cgroup`. Inside a container the cgroup namespace makes that the
/// mount root itself.
fn cgroup_dir(proc_self_cgroup: &str, root: &Path) -> Option<PathBuf> {
    // cgroup v2 has the single entry "0::<path>".
    proc_self_cgroup
        .lines()
        .find_map(|line| line.strip_prefix("0::"))
        .map(|rest| root.join(rest.trim_start_matches('/')))
}

/// Explains [`CgroupError::NoLimit`] for the cgroup `dir`: only the process's
/// own cgroup is read, so a limit set on a parent cgroup alone is not seen.
/// Go's noLimitOn.
fn no_limit_on(dir: &Path) -> String {
    format!(
        "{} on this process's cgroup {} (a limit set only on a parent cgroup is not followed)",
        CgroupError::NoLimit,
        dir.display()
    )
}

/// Reads a cgroup v2 directory's memory.max, memory.current and memory.stat.
/// It returns [`CgroupError::NoLimit`] only when memory.max is absent or the
/// literal `max`; a memory.max that cannot be read is an error like any other,
/// so a passing read failure is not taken for a removed limit.
pub fn read_cgroup(dir: &Path) -> Result<Usage, CgroupError> {
    let limit = read_limit(&dir.join("memory.max"))?;
    let current = read_u64(&dir.join("memory.current"))?;
    let stat_path = dir.join("memory.stat");
    let stat = std::fs::read_to_string(&stat_path)
        .map_err(|e| CgroupError::Read(stat_path, e.to_string()))?;
    let (mut file_cache, mut dirty, mut writeback) = (0u64, 0u64, 0u64);
    for line in stat.lines() {
        let Some((name, value)) = line.split_once(' ') else {
            continue;
        };
        let value = value.parse::<u64>().unwrap_or(0);
        match name {
            // Not "file": that includes tmpfs, which stays.
            "inactive_file" | "active_file" => file_cache = file_cache.saturating_add(value),
            "file_dirty" => dirty = value,
            "file_writeback" => writeback = value,
            _ => {}
        }
    }
    // Clean file cache is the part reclaim frees at once.
    let reclaimable = file_cache.saturating_sub(dirty.saturating_add(writeback));
    Ok(Usage {
        used: current.saturating_sub(reclaimable),
        limit,
    })
}

fn read_limit(path: &Path) -> Result<u64, CgroupError> {
    let data = match std::fs::read_to_string(path) {
        Ok(data) => data,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Err(CgroupError::NoLimit),
        Err(e) => return Err(CgroupError::Read(path.to_path_buf(), e.to_string())),
    };
    match data.trim() {
        "max" => Err(CgroupError::NoLimit),
        value => value
            .parse::<u64>()
            .map_err(|e| CgroupError::Read(path.to_path_buf(), e.to_string())),
    }
}

fn read_u64(path: &Path) -> Result<u64, CgroupError> {
    std::fs::read_to_string(path)
        .map_err(|e| e.to_string())
        .and_then(|data| data.trim().parse::<u64>().map_err(|e| e.to_string()))
        .map_err(|e| CgroupError::Read(path.to_path_buf(), e))
}

/// Makes `pressure` refuse the way a reading of 95 of 100 against a mark of
/// 80 does, and returns what lifts the refusal: a reading of 10. For the tests
/// of the request paths that consult it.
#[cfg(test)]
pub(crate) fn under_memory_pressure(
    pressure: &Arc<MemoryPressure>,
) -> impl FnOnce() + Send + use<> {
    let used = Arc::new(std::sync::atomic::AtomicU64::new(95));
    let reading = used.clone();
    let mut monitor = MemoryMonitor::new(80, pressure.clone(), move || {
        Ok(Usage {
            used: reading.load(Ordering::SeqCst),
            limit: 100,
        })
    })
    .unwrap();
    monitor.sample();
    assert!(pressure.refusing());
    move || {
        used.store(10, Ordering::SeqCst);
        monitor.sample();
        assert!(!monitor.pressure.refusing());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    const GIB: u64 = 1 << 30;

    fn write_cgroup(max: &str, current: &str, stat: &str) -> tempfile::TempDir {
        let dir = tempfile::TempDir::new().unwrap();
        for (name, content) in [
            ("memory.max", max),
            ("memory.current", current),
            ("memory.stat", stat),
        ] {
            if !content.is_empty() {
                std::fs::write(dir.path().join(name), content).unwrap();
            }
        }
        dir
    }

    #[test]
    fn read_cgroup_counts_what_reclaim_cannot_drop() {
        let cases: [(&str, &str, &str, &str, u64); 5] = [
            (
                // A healthy volume server after a large read: the limit is
                // full of clean cache, and almost nothing is really in use.
                "clean inactive cache is not in use",
                "4294967296\n",
                "4290000000\n",
                "anon 226492416\nfile 4000000000\ninactive_file 3900000000\nactive_file 100000000\nfile_dirty 0\nfile_writeback 0\n",
                4290000000 - 4000000000,
            ),
            (
                // Files read again and again: the kernel moved the cache to
                // the active list, and it is as droppable there.
                "clean active cache is not in use",
                "4294967296\n",
                "4290000000\n",
                "anon 250000000\nfile 3940000000\ninactive_file 5000000\nactive_file 3935000000\nfile_dirty 0\nfile_writeback 0\n",
                4290000000 - 3940000000,
            ),
            (
                // tmpfs pages are in "file" but on neither file list: they stay.
                "tmpfs is in use",
                "4294967296\n",
                "3000000000\n",
                "anon 500000000\nfile 2400000000\nshmem 400000000\ninactive_file 1500000000\nactive_file 500000000\nfile_dirty 0\nfile_writeback 0\n",
                3000000000 - 2000000000,
            ),
            (
                // Pages waiting for a slow disk sit on the inactive list too,
                // but cannot be dropped: they count.
                "dirty and writeback pages are in use",
                "4294967296\n",
                "4000000000\n",
                "anon 1000000000\nfile 3000000000\ninactive_file 2500000000\nfile_dirty 900000000\nfile_writeback 400000000\n",
                4000000000 - (2500000000 - 1300000000),
            ),
            (
                "more dirty than cache subtracts nothing",
                "4294967296\n",
                "2000000000\n",
                "inactive_file 100\nfile_dirty 500\nfile_writeback 0\n",
                2000000000,
            ),
        ];
        for (name, max, current, stat, want_used) in cases {
            let dir = write_cgroup(max, current, stat);
            let usage = read_cgroup(dir.path()).unwrap_or_else(|e| panic!("{name}: {e}"));
            assert_eq!(
                usage,
                Usage {
                    used: want_used,
                    limit: 4 * GIB
                },
                "{name}"
            );
        }
    }

    #[test]
    fn read_cgroup_without_a_limit_is_no_limit() {
        for (name, dir) in [
            (
                "no limit",
                write_cgroup("max\n", "1\n", "inactive_file 0\n"),
            ),
            ("no cgroup files", write_cgroup("", "", "")),
        ] {
            assert!(
                matches!(read_cgroup(dir.path()), Err(CgroupError::NoLimit)),
                "{name}"
            );
        }
        // A limited cgroup whose usage cannot be read is an error, not "off".
        let dir = write_cgroup("4294967296\n", "", "inactive_file 0\n");
        assert!(matches!(
            read_cgroup(dir.path()),
            Err(CgroupError::Read(..))
        ));
        // So is a memory.max that cannot be read: a sampler that took a failed
        // read for a removed limit would end the refusals.
        let garbled = write_cgroup("4294967296 junk\n", "1\n", "inactive_file 0\n");
        let unreadable = write_cgroup("", "1\n", "inactive_file 0\n");
        std::fs::create_dir(unreadable.path().join("memory.max")).unwrap();
        for (name, dir) in [("garbled", garbled), ("unreadable", unreadable)] {
            assert!(
                matches!(read_cgroup(dir.path()), Err(CgroupError::Read(..))),
                "{name} memory.max"
            );
        }
    }

    #[test]
    fn no_limit_on_names_the_cgroup_and_the_parent_case() {
        let message = no_limit_on(Path::new("/sys/fs/cgroup/system.slice/weed.service"));
        assert_eq!(
            message,
            "no cgroup v2 memory limit on this process's cgroup /sys/fs/cgroup/system.slice/weed.service (a limit set only on a parent cgroup is not followed)"
        );
    }

    #[test]
    fn cgroup_dir_is_the_v2_entry_under_the_root() {
        let root = Path::new("/sys/fs/cgroup");
        // In a container the namespace root is the cgroup itself.
        assert_eq!(cgroup_dir("0::/\n", root), Some(root.to_path_buf()));
        assert_eq!(
            cgroup_dir("0::/system.slice/weed.service\n", root),
            Some(root.join("system.slice/weed.service"))
        );
        // cgroup v1 only: no v2 entry.
        assert_eq!(
            cgroup_dir("12:memory:/docker/abc\n1:name=systemd:/docker/abc\n", root),
            None
        );
    }

    /// What a test monitor reads: `used` out of a limit of 1000, a failed
    /// read, or no limit.
    #[derive(Debug, Clone, Copy)]
    enum Reading {
        Used(u64),
        Failed,
        NoLimit,
    }

    /// A monitor whose readings come from `reading`.
    fn monitor_reading(
        refuse_percent: i32,
        reading: &Arc<Mutex<Reading>>,
    ) -> (MemoryMonitor, Arc<MemoryPressure>) {
        let pressure = Arc::new(MemoryPressure::default());
        let reading = reading.clone();
        let monitor = MemoryMonitor::new(refuse_percent, pressure.clone(), move || {
            let step = *reading.lock().unwrap();
            match step {
                Reading::Used(used) => Ok(Usage { used, limit: 1000 }),
                Reading::Failed => Err(CgroupError::Read(
                    PathBuf::from("memory.current"),
                    "gone".to_string(),
                )),
                Reading::NoLimit => Err(CgroupError::NoLimit),
            }
        })
        .unwrap();
        (monitor, pressure)
    }

    #[test]
    fn monitor_refuses_at_the_mark_and_admits_ten_points_lower() {
        use Reading::*;
        let reading = Arc::new(Mutex::new(Used(0)));
        let (mut monitor, pressure) = monitor_reading(80, &reading);
        let steps: [(Reading, bool); 11] = [
            (Used(799), false), // just under the mark
            (Used(800), true),  // at the mark
            (Used(750), true),  // between the marks: still refusing
            (Used(700), true),  // at the lower mark: still refusing
            (Used(699), false), // under it
            (Used(750), false), // between the marks on the way up: still admitting
            (Used(900), true),
            (Failed, true),   // a failed reading changes nothing
            (NoLimit, false), // the limit was removed: nothing to protect
            (NoLimit, false),
            (Used(900), true), // a limit set again is followed again
        ];
        for (i, (step, want)) in steps.into_iter().enumerate() {
            *reading.lock().unwrap() = step;
            monitor.sample();
            assert_eq!(pressure.refusing(), want, "step {i} ({step:?})");
        }
    }

    /// A reading at the mark is reclaimed before it is judged, and a refusing
    /// server is reclaimed again every RECLAIM_EVERY_SAMPLES samples: heap the
    /// allocator has not returned yet must neither start a refusal nor keep one.
    #[test]
    fn monitor_reclaims_before_and_while_refusing() {
        use std::sync::atomic::{AtomicU32, AtomicU64};
        let used = Arc::new(AtomicU64::new(0));
        let freed = Arc::new(AtomicU64::new(0));
        let reclaims = Arc::new(AtomicU32::new(0));
        let pressure = Arc::new(MemoryPressure::default());
        let mut monitor = {
            let (used, freed_unreturned) = (used.clone(), freed.clone());
            let (freed, reclaims) = (freed.clone(), reclaims.clone());
            MemoryMonitor::new(80, pressure.clone(), move || {
                Ok(Usage {
                    used: used.load(Ordering::SeqCst) + freed_unreturned.load(Ordering::SeqCst),
                    limit: 1000,
                })
            })
            .unwrap()
            .with_reclaim(move || {
                reclaims.fetch_add(1, Ordering::SeqCst);
                freed.store(0, Ordering::SeqCst);
            })
        };
        let set = |in_use: u64, freed_unreturned: u64| {
            used.store(in_use, Ordering::SeqCst);
            freed.store(freed_unreturned, Ordering::SeqCst);
        };
        let reclaim_count = || reclaims.load(Ordering::SeqCst);

        set(300, 600); // at the mark, mostly freed heap
        monitor.sample();
        assert!(!pressure.refusing(), "freed heap alone started a refusal");
        assert_eq!(reclaim_count(), 1);

        set(850, 0); // really in use; the last reclaim was one sample ago
        monitor.sample();
        assert!(pressure.refusing());
        assert_eq!(reclaim_count(), 1);

        set(300, 600); // the load is gone, what it left is freed heap
        for _ in 0..RECLAIM_EVERY_SAMPLES - 2 {
            monitor.sample();
        }
        assert!(
            pressure.refusing(),
            "lifted before the next reclaim was due"
        );
        assert_eq!(reclaim_count(), 1);
        monitor.sample();
        assert!(!pressure.refusing(), "freed heap kept the refusal");
        assert_eq!(reclaim_count(), 2);

        set(300, 0); // healthy: never reclaimed
        for _ in 0..3 * RECLAIM_EVERY_SAMPLES {
            monitor.sample();
        }
        assert_eq!(reclaim_count(), 2, "a healthy server was reclaimed");
    }

    /// After a refusal requests come in a few at a time, twice as many at each
    /// sample, until all are admitted; reaching the mark again closes the door.
    #[test]
    fn monitor_admits_gradually_after_a_refusal() {
        const ALL: i64 = 2 * RAMP_LAST;
        let reading = Arc::new(Mutex::new(Reading::Used(0)));
        let (mut monitor, pressure) = monitor_reading(80, &reading);
        let mut sample = |used: u64| {
            *reading.lock().unwrap() = Reading::Used(used);
            monitor.sample();
            (0..ALL).take_while(|_| pressure.admit()).count() as i64
        };

        assert_eq!(sample(500), ALL, "a server that never refused");
        for round in 0..2 {
            assert_eq!(sample(850), 0, "round {round}: at the mark");
            assert_eq!(sample(750), 0, "round {round}: between the marks, refusing");
            assert_eq!(sample(690), RAMP_FIRST, "round {round}: first");
            assert!(!pressure.refusing(), "the ramp counts as refusing");
            // Between the marks on the way up.
            assert_eq!(sample(750), 2 * RAMP_FIRST, "round {round}: next");
        }
        let mut want = 4 * RAMP_FIRST;
        while want <= RAMP_LAST {
            assert_eq!(sample(500), want);
            want *= 2;
        }
        assert_eq!(sample(500), ALL, "after the ramp");
    }

    /// Readings that fail once refusals have ended must not leave requests held
    /// to the ramp's last step: the ramp goes on. While refusing they change
    /// nothing.
    #[test]
    fn monitor_ramp_goes_on_when_readings_fail() {
        let reading = Arc::new(Mutex::new(Reading::Used(850)));
        let (mut monitor, pressure) = monitor_reading(80, &reading);
        monitor.sample();
        *reading.lock().unwrap() = Reading::Failed;
        monitor.sample();
        assert!(
            pressure.refusing() && !pressure.admit(),
            "the refusal ended"
        );
        *reading.lock().unwrap() = Reading::Used(690);
        monitor.sample();
        *reading.lock().unwrap() = Reading::Failed;
        let mut admitted = || {
            monitor.sample();
            (0..2 * RAMP_LAST).take_while(|_| pressure.admit()).count() as i64
        };
        let mut want = 2 * RAMP_FIRST;
        while want <= RAMP_LAST {
            assert_eq!(admitted(), want);
            want *= 2;
        }
        assert_eq!(admitted(), 2 * RAMP_LAST, "after the ramp");
    }

    /// The sample that starts a refusal must not let more in first, least of
    /// all everything at the last step.
    #[test]
    fn monitor_does_not_advance_the_ramp_at_the_mark() {
        let reading = Arc::new(Mutex::new(Reading::Used(850)));
        let (mut monitor, pressure) = monitor_reading(80, &reading);
        monitor.sample();
        *reading.lock().unwrap() = Reading::Used(690);
        monitor.sample();
        while monitor.ramp_size < RAMP_LAST {
            monitor.sample();
        }
        pressure.ramp_left.store(0, Ordering::Release);
        *reading.lock().unwrap() = Reading::Used(850);
        monitor.sample();
        assert!(pressure.ramping.load(Ordering::Acquire), "the ramp ended");
        assert_eq!(pressure.ramp_left.load(Ordering::Acquire), 0);
    }

    /// More requests wait than the first step lets in: the rest follow at the
    /// next samples, without a new refusal ending.
    #[tokio::test(start_paused = true)]
    async fn waiting_requests_are_admitted_as_the_ramp_moves_on() {
        let reading = Arc::new(Mutex::new(Reading::Used(950)));
        let (mut monitor, pressure) = monitor_reading(80, &reading);
        monitor.sample();
        let waiting: Vec<_> = (0..3 * RAMP_FIRST)
            .map(|_| {
                let pressure = pressure.clone();
                tokio::spawn(
                    async move { pressure.wait_until_admitting(Duration::from_secs(5)).await },
                )
            })
            .collect();
        tokio::time::sleep(SAMPLE_INTERVAL).await;
        *reading.lock().unwrap() = Reading::Used(100);
        monitor.sample();
        tokio::time::sleep(SAMPLE_INTERVAL).await;
        let admitted = waiting.iter().filter(|w| w.is_finished()).count() as i64;
        assert_eq!(admitted, RAMP_FIRST);
        monitor.sample();
        for w in waiting {
            assert!(w.await.unwrap());
        }
    }

    /// A limit removed during the ramp wakes the requests that still wait.
    #[tokio::test(start_paused = true)]
    async fn a_limit_removed_during_the_ramp_admits_waiting_requests() {
        let reading = Arc::new(Mutex::new(Reading::Used(950)));
        let (mut monitor, pressure) = monitor_reading(80, &reading);
        monitor.sample();
        *reading.lock().unwrap() = Reading::Used(100);
        monitor.sample();
        while pressure.admit() {}
        let waiting = {
            let pressure = pressure.clone();
            tokio::spawn(async move { pressure.wait_until_admitting(Duration::from_secs(5)).await })
        };
        tokio::time::sleep(SAMPLE_INTERVAL).await;
        let start = tokio::time::Instant::now();
        *reading.lock().unwrap() = Reading::NoLimit;
        monitor.sample();
        assert!(waiting.await.unwrap());
        assert_eq!(start.elapsed(), Duration::ZERO);
    }

    #[test]
    fn monitor_rejects_marks_it_cannot_honour() {
        for percent in [-1, 0, 5, 10, 101] {
            assert!(
                MemoryMonitor::new(percent, Arc::default(), || Err(CgroupError::NoLimit)).is_err(),
                "{percent} accepted"
            );
        }
        for percent in [-1, 5, 10, 101] {
            assert!(validate_refuse_percent(percent).is_err(), "{percent}");
        }
        for percent in [0, 11, 80, 100] {
            assert!(validate_refuse_percent(percent).is_ok(), "{percent}");
        }
    }

    #[test]
    fn default_pressure_and_percent_zero_never_refuse() {
        let pressure = Arc::new(MemoryPressure::default());
        assert!(!pressure.refusing());
        assert!(!start(0, pressure.clone()).unwrap());
        assert!(!pressure.refusing());
        assert!(!pressure.monitored());
        let (_monitor, pressure) = monitor_reading(80, &Arc::new(Mutex::new(Reading::Used(0))));
        assert!(pressure.monitored());
        assert!(!pressure.refusing());
    }

    #[tokio::test(start_paused = true)]
    async fn wait_until_admitting_wakes_when_refusals_end() {
        // Usage falling under the lower mark ends the refusals, and so does a
        // limit that is removed.
        for lifted in [Reading::Used(100), Reading::NoLimit] {
            let reading = Arc::new(Mutex::new(Reading::Used(950)));
            let (mut monitor, pressure) = monitor_reading(80, &reading);
            monitor.sample();
            assert!(pressure.refusing());

            // Refusals that outlast the wait.
            let start = tokio::time::Instant::now();
            assert!(!pressure.wait_until_admitting(Duration::from_secs(5)).await);
            assert_eq!(start.elapsed(), Duration::from_secs(5));

            // Refusals that end within it.
            let lifter = tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(150)).await;
                *reading.lock().unwrap() = lifted;
                monitor.sample();
            });
            let start = tokio::time::Instant::now();
            assert!(
                pressure.wait_until_admitting(Duration::from_secs(30)).await,
                "{lifted:?}"
            );
            assert_eq!(start.elapsed(), Duration::from_millis(150), "{lifted:?}");
            lifter.await.unwrap();
        }
    }
}
