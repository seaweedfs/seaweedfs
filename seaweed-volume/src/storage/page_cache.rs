//! Keeps background passes over volume and shard files (copy, vacuum, EC
//! encode/rebuild, scrub) out of the page cache, matching Go's
//! `backend.ReadCacheDropper` / `backend.WriteCacheDropper`.
//!
//! Each dropper holds its own descriptor, so it may outlive the file it was
//! made from. A write dropper's is a new open file description, since waiting
//! on writeback consumes the error the caller's fsync must still report.

use std::fs::File;

use prometheus::IntCounter;

pub const OP_COPY: &str = "copy";
pub const OP_VACUUM: &str = "vacuum";
pub const OP_EC_ENCODE: &str = "ec_encode";
pub const OP_EC_REBUILD: &str = "ec_rebuild";
pub const OP_SCRUB: &str = "scrub";
pub const OP_EC_SCRUB: &str = "ec_scrub";

const DROP_WINDOW: u64 = 32 << 20;

#[cfg(target_os = "linux")]
struct Fd(std::os::fd::OwnedFd);
#[cfg(target_os = "linux")]
impl Fd {
    fn raw(&self) -> i32 {
        use std::os::fd::AsRawFd;
        self.0.as_raw_fd()
    }
}
#[cfg(target_os = "linux")]
fn fd_of(f: &File) -> Option<Fd> {
    use std::os::fd::AsFd;
    f.as_fd().try_clone_to_owned().ok().map(Fd)
}

#[cfg(target_os = "linux")]
fn private_fd_of(f: &File) -> Option<Fd> {
    use std::os::fd::AsRawFd;
    File::open(format!("/proc/self/fd/{}", f.as_raw_fd()))
        .ok()
        .map(|f| Fd(f.into()))
}

#[cfg(not(target_os = "linux"))]
struct Fd;
#[cfg(not(target_os = "linux"))]
impl Fd {
    fn raw(&self) {}
}
#[cfg(not(target_os = "linux"))]
fn fd_of(_f: &File) -> Option<Fd> {
    None
}
#[cfg(not(target_os = "linux"))]
fn private_fd_of(_f: &File) -> Option<Fd> {
    None
}

#[cfg(target_os = "linux")]
mod sys {
    use std::io;

    fn check(ret: libc::c_int) -> io::Result<()> {
        if ret == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    pub fn advise_sequential(fd: i32) -> io::Result<()> {
        // posix_fadvise returns the error number instead of setting errno.
        match unsafe { libc::posix_fadvise(fd, 0, 0, libc::POSIX_FADV_SEQUENTIAL) } {
            0 => Ok(()),
            e => Err(io::Error::from_raw_os_error(e)),
        }
    }

    /// Starts to read the range into the page cache and does not wait. A call with
    /// FADV_WILLNEED reads no more than the device takes at a time or its readahead,
    /// which is 128 KB by default, whichever is more.
    pub fn read_ahead(fd: i32, mut off: u64, mut n: u64) -> io::Result<()> {
        while n > 0 {
            let step = n.min(128 << 10);
            match unsafe {
                libc::posix_fadvise(
                    fd,
                    off as libc::off_t,
                    step as libc::off_t,
                    libc::POSIX_FADV_WILLNEED,
                )
            } {
                0 => (off, n) = (off + step, n - step),
                e => return Err(io::Error::from_raw_os_error(e)),
            }
        }
        Ok(())
    }

    // FADV_DONTNEED skips dirty pages, so it never loses data.
    pub fn drop_pages(fd: i32, off: u64, n: u64) -> io::Result<()> {
        if n == 0 {
            return Ok(());
        }
        match unsafe {
            libc::posix_fadvise(
                fd,
                off as libc::off_t,
                n as libc::off_t,
                libc::POSIX_FADV_DONTNEED,
            )
        } {
            0 => Ok(()),
            e => Err(io::Error::from_raw_os_error(e)),
        }
    }

    pub fn start_writeback(fd: i32, off: u64, n: u64) -> io::Result<()> {
        if n == 0 {
            return Ok(());
        }
        check(unsafe {
            libc::sync_file_range(
                fd,
                off as libc::off64_t,
                n as libc::off64_t,
                libc::SYNC_FILE_RANGE_WRITE,
            )
        })
    }

    pub fn wait_writeback(fd: i32, off: u64, n: u64) -> io::Result<()> {
        if n == 0 {
            return Ok(());
        }
        check(unsafe {
            libc::sync_file_range(
                fd,
                off as libc::off64_t,
                n as libc::off64_t,
                libc::SYNC_FILE_RANGE_WAIT_BEFORE
                    | libc::SYNC_FILE_RANGE_WRITE
                    | libc::SYNC_FILE_RANGE_WAIT_AFTER,
            )
        })
    }
}

#[cfg(not(target_os = "linux"))]
mod sys {
    use std::io;
    pub fn advise_sequential(_fd: ()) -> io::Result<()> {
        Ok(())
    }
    pub fn read_ahead(_fd: (), _off: u64, _n: u64) -> io::Result<()> {
        Ok(())
    }
    pub fn drop_pages(_fd: (), _off: u64, _n: u64) -> io::Result<()> {
        Ok(())
    }
    pub fn start_writeback(_fd: (), _off: u64, _n: u64) -> io::Result<()> {
        Ok(())
    }
    pub fn wait_writeback(_fd: (), _off: u64, _n: u64) -> io::Result<()> {
        Ok(())
    }
}

fn page_size() -> u64 {
    #[cfg(target_os = "linux")]
    {
        static PAGE: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
        *PAGE.get_or_init(|| match unsafe { libc::sysconf(libc::_SC_PAGESIZE) } {
            n if n > 0 => n as u64,
            _ => 4096,
        })
    }
    #[cfg(not(target_os = "linux"))]
    {
        4096
    }
}

fn page_aligned_range(start: u64, end: u64) -> (u64, u64) {
    let page = page_size();
    let start = start - start % page;
    let end = end.div_ceil(page) * page;
    (start, end.saturating_sub(start))
}

fn dropped_counter(op: &str) -> IntCounter {
    crate::metrics::BACKGROUND_CACHE_DROPPED_BYTES
        .with_label_values(&[op])
        .clone()
}

/// Drops the page cache behind a background read pass. Reads that move
/// forward are coalesced and dropped every window.
pub struct ReadCacheDropper {
    fd: Option<Fd>,
    op: &'static str,
    read_bytes: IntCounter,
    dropped: IntCounter,
    span_start: u64,
    span_end: u64,
    lo: Option<u64>,
    hi: u64,
    /// What lies between two reads may be wanted later.
    reads_ahead: bool,
}

impl ReadCacheDropper {
    /// `sequential` sets FADV_SEQUENTIAL; pass false for a descriptor that
    /// also serves reads, since readahead state is per open file.
    pub fn new(f: Option<&File>, op: &'static str, sequential: bool) -> Self {
        let mut d = Self {
            fd: f.and_then(fd_of),
            op,
            read_bytes: crate::metrics::BACKGROUND_READ_BYTES
                .with_label_values(&[op])
                .clone(),
            dropped: dropped_counter(op),
            span_start: 0,
            span_end: 0,
            lo: None,
            hi: 0,
            reads_ahead: false,
        };
        if sequential
            && let Some(fd) = &d.fd
            && let Err(e) = sys::advise_sequential(fd.raw())
        {
            d.disable(e);
        }
        d
    }

    /// Starts to read `[off, off + n)` into the page cache. The kernel does so by itself
    /// for one stream of reads, but not for several that take turns in the same file.
    pub fn read_ahead(&mut self, off: u64, n: u64) {
        self.reads_ahead = true;
        if let Some(fd) = &self.fd
            && let Err(e) = sys::read_ahead(fd.raw(), off, n)
        {
            tracing::debug!(op = self.op, error = %e, "read ahead");
        }
    }

    /// Records that `[off, off + n)` has been read and processed.
    pub fn done(&mut self, off: u64, n: u64) {
        if n == 0 {
            return;
        }
        self.read_bytes.inc_by(n);
        if self.fd.is_none() {
            return;
        }
        self.lo = Some(self.lo.map_or(off, |lo| lo.min(off)));
        self.hi = self.hi.max(off + n);
        let gap = if self.reads_ahead { 0 } else { DROP_WINDOW };
        if self.span_end > self.span_start
            && (off < self.span_start || off > self.span_end + gap)
        {
            self.flush();
        }
        if self.span_end == self.span_start {
            self.span_start = off;
            self.span_end = off;
        }
        self.span_end = self.span_end.max(off + n);
        if self.span_end - self.span_start >= DROP_WINDOW {
            self.flush();
        }
    }

    fn flush(&mut self) {
        if self.span_end > self.span_start
            && let Some(fd) = &self.fd
        {
            let (off, n) = page_aligned_range(self.span_start, self.span_end);
            match sys::drop_pages(fd.raw(), off, n) {
                Ok(()) => self.dropped.inc_by(self.span_end - self.span_start),
                Err(e) => self.disable(e),
            }
        }
        self.span_start = self.span_end;
    }

    fn disable(&mut self, e: std::io::Error) {
        tracing::debug!(op = self.op, error = %e, "page cache drop disabled");
        self.fd = None;
    }
}

impl Drop for ReadCacheDropper {
    /// Drops what is left, then the whole range read, which also covers the
    /// pages straddling window edges.
    fn drop(&mut self) {
        if self.fd.is_none() {
            return;
        }
        self.flush();
        if let (Some(fd), Some(lo)) = (&self.fd, self.lo)
            && self.hi > lo
        {
            let (off, n) = page_aligned_range(lo, self.hi);
            let _ = sys::drop_pages(fd.raw(), off, n);
        }
    }
}

/// Keeps a background sequential write out of the page cache: each window
/// starts writeback when it fills, and the window before it is waited on and
/// dropped. It never fsyncs; durability stays with the caller.
pub struct WriteCacheDropper {
    fd: Option<Fd>,
    op: &'static str,
    dropped: IntCounter,
    err: Option<std::io::Error>,
    base: u64,
    prev: u64,
    start: u64,
    pos: u64,
}

impl WriteCacheDropper {
    /// Tracks writes that begin at offset `base`.
    pub fn new(f: Option<&File>, op: &'static str, base: u64) -> Self {
        Self {
            fd: f.and_then(private_fd_of),
            op,
            dropped: dropped_counter(op),
            err: None,
            base,
            prev: base,
            start: base,
            pos: base,
        }
    }

    /// Records that the next `n` bytes have been written.
    pub fn wrote(&mut self, n: u64) {
        let Some(fd) = self.fd.as_ref().map(Fd::raw) else {
            return;
        };
        self.pos += n;
        if self.pos - self.start < DROP_WINDOW {
            return;
        }
        if let Err(e) = sys::start_writeback(fd, self.start, self.pos - self.start) {
            return self.fail(e);
        }
        if self.start > self.prev {
            if let Err(e) = sys::wait_writeback(fd, self.prev, self.start - self.prev) {
                return self.fail(e);
            }
            let (off, n) = page_aligned_range(self.prev, self.start);
            if let Err(e) = sys::drop_pages(fd, off, n) {
                return self.disable(e);
            }
            self.dropped.inc_by(self.start - self.prev);
        }
        self.prev = self.start;
        self.start = self.pos;
    }

    fn disable(&mut self, e: std::io::Error) {
        tracing::debug!(op = self.op, error = %e, "page cache drop disabled");
        self.fd = None;
    }

    /// Keeps a writeback error for `finish`. Once the wait has reported it, a
    /// descriptor opened later no longer sees it, so a caller that never
    /// fsyncs must fail on it.
    fn fail(&mut self, e: std::io::Error) {
        if self.err.is_none() {
            self.err = Some(std::io::Error::new(
                e.kind(),
                format!("{} writeback: {}", self.op, e),
            ));
        }
        self.disable(e);
    }

    /// Waits for the trailing windows and drops the whole range written.
    /// Returns any writeback error seen since the dropper was made.
    pub fn finish(&mut self) -> std::io::Result<()> {
        if let Some(fd) = self.fd.as_ref().map(Fd::raw)
            && self.pos > self.prev
        {
            match sys::wait_writeback(fd, self.prev, self.pos - self.prev) {
                Ok(()) => self.dropped.inc_by(self.pos - self.prev),
                Err(e) => self.fail(e),
            }
        }
        if let Some(own) = self.fd.take() {
            let (off, n) = page_aligned_range(self.base, self.pos);
            let _ = sys::drop_pages(own.raw(), off, n);
        }
        self.err.take().map_or(Ok(()), Err)
    }
}

impl Drop for WriteCacheDropper {
    fn drop(&mut self) {
        let _ = self.finish();
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use std::io::Write;
    use std::os::fd::AsRawFd;

    const FILE_SIZE: u64 = 3 * DROP_WINDOW + 12345;
    // Tests run in parallel and the counters are process-wide.
    const TEST_WRITE_OP: &str = "test_write_dropper";

    fn resident_fraction(f: &File, from: u64, to: u64) -> f64 {
        let page = page_size();
        unsafe {
            let m = libc::mmap(
                std::ptr::null_mut(),
                to as usize,
                libc::PROT_READ,
                libc::MAP_SHARED,
                f.as_raw_fd(),
                0,
            );
            assert_ne!(m, libc::MAP_FAILED);
            let mut vec = vec![0u8; to.div_ceil(page) as usize];
            assert_eq!(libc::mincore(m, to as usize, vec.as_mut_ptr()), 0);
            libc::munmap(m, to as usize);
            let vec = &vec[(from / page) as usize..];
            vec.iter().filter(|v| *v & 1 != 0).count() as f64 / vec.len() as f64
        }
    }

    /// tmpfs pages cannot be dropped, and sync_file_range does not reach an
    /// overlayfs upper file.
    fn droppable(dir: &std::path::Path) -> bool {
        let c = std::ffi::CString::new(dir.to_str().unwrap()).unwrap();
        let mut st: libc::statfs = unsafe { std::mem::zeroed() };
        assert_eq!(unsafe { libc::statfs(c.as_ptr(), &mut st) }, 0);
        const RAMFS_MAGIC: libc::c_long = 0x858458f6;
        !matches!(
            st.f_type,
            libc::TMPFS_MAGIC | RAMFS_MAGIC | libc::OVERLAYFS_SUPER_MAGIC
        )
    }

    fn write_test_file(path: &std::path::Path) -> File {
        let data: Vec<u8> = (0..FILE_SIZE).map(|i| i as u8).collect();
        std::fs::write(path, data).unwrap();
        let f = File::open(path).unwrap();
        f.sync_all().unwrap();
        f
    }

    #[test]
    fn read_dropper_drops_what_it_read() {
        let dir = tempfile::tempdir().unwrap();
        if !droppable(dir.path()) {
            return;
        }
        let f = write_test_file(&dir.path().join("1.dat"));
        let before = crate::metrics::BACKGROUND_READ_BYTES
            .with_label_values(&[OP_COPY])
            .get();
        let mut d = ReadCacheDropper::new(Some(&f), OP_COPY, true);
        let mut buf = vec![0u8; 1 << 20];
        let mut off = 0u64;
        loop {
            let n = crate::storage::io::read_full_at(&f, &mut buf, off).unwrap();
            if n == 0 {
                break;
            }
            d.done(off, n as u64);
            off += n as u64;
            if off == 2 * DROP_WINDOW {
                assert!(resident_fraction(&f, 0, off) < 0.05);
            }
        }
        drop(d);
        assert_eq!(off, FILE_SIZE);
        assert!(resident_fraction(&f, 0, FILE_SIZE) < 0.01);
        let after = crate::metrics::BACKGROUND_READ_BYTES
            .with_label_values(&[OP_COPY])
            .get();
        assert_eq!(after - before, FILE_SIZE);
    }

    /// Each of several streams in one file gets what it asked for before it reads there.
    #[test]
    fn read_dropper_reads_ahead() {
        let dir = tempfile::tempdir().unwrap();
        if !droppable(dir.path()) {
            return;
        }
        let f = write_test_file(&dir.path().join("1.dat"));
        sys::drop_pages(fd_of(&f).unwrap().raw(), 0, FILE_SIZE).unwrap();
        const N: u64 = 4 << 20;
        let mut d = ReadCacheDropper::new(Some(&f), OP_EC_ENCODE, false);
        for off in [0, DROP_WINDOW] {
            d.read_ahead(off, N);
        }
        for off in [0, DROP_WINDOW] {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            loop {
                let got = resident_fraction(&f, off, off + N);
                if got == 1.0 {
                    break;
                }
                if std::time::Instant::now() > deadline {
                    // some file systems do not read ahead into the page cache
                    assert_eq!(got, 0.0, "at {off}");
                    return;
                }
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            assert_eq!(resident_fraction(&f, off + N, off + 2 * N), 0.0);
        }
        // Only what has been read is dropped, not what lies between two of the streams.
        for off in [0, DROP_WINDOW, N / 4, DROP_WINDOW + N / 4] {
            d.done(off, N / 4);
        }
        assert_eq!(resident_fraction(&f, 0, N / 4), 0.0);
        for off in [0, DROP_WINDOW] {
            assert_eq!(resident_fraction(&f, off + N / 2, off + N), 1.0, "at {off}");
        }
        d.read_ahead(FILE_SIZE - 1, N); // the end of the file is within the range
    }

    #[test]
    fn read_dropper_keeps_pages_it_did_not_reach() {
        let dir = tempfile::tempdir().unwrap();
        if !droppable(dir.path()) {
            return;
        }
        let path = dir.path().join("1.dat");
        let f = write_test_file(&path);
        std::fs::read(&path).unwrap();
        let mut d = ReadCacheDropper::new(Some(&f), OP_VACUUM, false);
        let piece = 1u64 << 20;
        let mut buf = vec![0u8; piece as usize];
        for i in (0..DROP_WINDOW / piece).rev() {
            let n = crate::storage::io::read_full_at(&f, &mut buf, i * piece).unwrap();
            d.done(i * piece, n as u64);
        }
        drop(d);
        assert!(resident_fraction(&f, 0, DROP_WINDOW) < 0.01);
        assert!(resident_fraction(&f, 2 * DROP_WINDOW, FILE_SIZE) > 0.9);
    }

    #[test]
    fn write_dropper_drops_what_it_wrote() {
        let dir = tempfile::tempdir().unwrap();
        if !droppable(dir.path()) {
            return;
        }
        let path = dir.path().join("1.cpd");
        let mut f = File::create(&path).unwrap();
        let before = crate::metrics::BACKGROUND_CACHE_DROPPED_BYTES
            .with_label_values(&[TEST_WRITE_OP])
            .get();
        let mut d = WriteCacheDropper::new(Some(&f), TEST_WRITE_OP, 0);
        let buf = vec![7u8; 1 << 20];
        let mut written = 0u64;
        while written < FILE_SIZE {
            let n = (FILE_SIZE - written).min(buf.len() as u64) as usize;
            f.write_all(&buf[..n]).unwrap();
            d.wrote(n as u64);
            written += n as u64;
        }
        drop(d);
        let r = File::open(&path).unwrap();
        assert!(resident_fraction(&r, 0, FILE_SIZE) < 0.01);
        let after = crate::metrics::BACKGROUND_CACHE_DROPPED_BYTES
            .with_label_values(&[TEST_WRITE_OP])
            .get();
        assert_eq!(after - before, FILE_SIZE);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), FILE_SIZE);
    }

    /// sync_file_range fails on a pipe, standing in for a failed writeback.
    #[test]
    fn write_dropper_returns_writeback_error() {
        use std::os::fd::FromRawFd;
        for n in [100, DROP_WINDOW + 100] {
            let mut fds = [0; 2];
            assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);
            let (r, w) = unsafe { (File::from_raw_fd(fds[0]), File::from_raw_fd(fds[1])) };
            let mut d = WriteCacheDropper::new(Some(&w), OP_COPY, 0);
            d.wrote(n);
            assert!(
                d.finish().is_err(),
                "wrote {}: finish returned Ok after a failed writeback",
                n
            );
            drop((r, w));
        }
    }
}
