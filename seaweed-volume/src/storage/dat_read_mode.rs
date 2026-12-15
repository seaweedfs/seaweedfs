//! `-dat.readMode`: how a volume's `.dat` is read, like Go's `backend.DiskFile`.

use std::alloc::{self, Layout};
use std::cell::RefCell;
use std::fs::File;
use std::io;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Instant;

use crate::metrics;
use crate::storage::io::read_full_at;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum DatReadMode {
    Buffered = 0,
    Random = 1,
    DontCache = 2,
    Direct = 3,
}

const MODES: [DatReadMode; 4] = [
    DatReadMode::Buffered,
    DatReadMode::Random,
    DatReadMode::DontCache,
    DatReadMode::Direct,
];

impl DatReadMode {
    pub fn as_str(self) -> &'static str {
        match self {
            DatReadMode::Buffered => "buffered",
            DatReadMode::Random => "random",
            DatReadMode::DontCache => "dontcache",
            DatReadMode::Direct => "direct",
        }
    }

    pub fn parse(s: &str) -> Result<Self, String> {
        MODES.into_iter().find(|m| m.as_str() == s).ok_or_else(|| {
            format!("unknown dat read mode {s:?}, want one of buffered|random|dontcache|direct")
        })
    }

    fn from_u8(v: u8) -> Self {
        MODES
            .get(v as usize)
            .copied()
            .unwrap_or(DatReadMode::Buffered)
    }
}

static DAT_READ_MODE: AtomicU8 = AtomicU8::new(DatReadMode::Buffered as u8);

/// Sets the mode volumes opened from now on read their `.dat` with.
pub fn set_dat_read_mode(mut mode: DatReadMode) {
    if mode != DatReadMode::Buffered && !cfg!(target_os = "linux") {
        tracing::warn!(
            "-dat.readMode={} is Linux-only; reading buffered",
            mode.as_str()
        );
        mode = DatReadMode::Buffered;
    }
    DAT_READ_MODE.store(mode as u8, Ordering::Relaxed);
    for m in MODES {
        metrics::DAT_READ_MODE
            .with_label_values(&[m.as_str()])
            .set(i64::from(m == mode));
    }
}

pub fn dat_read_mode() -> DatReadMode {
    DatReadMode::from_u8(DAT_READ_MODE.load(Ordering::Relaxed))
}

const DIRECT_ALIGN: u64 = 4096;
const DIRECT_MAX_CHUNK: usize = 8 * 1024 * 1024;
const KEEP_BUFFER_MAX: usize = 1024 * 1024;

/// A volume's `.dat` read state: the effective mode and, for direct, the
/// O_DIRECT descriptor opened beside the buffered one.
pub(crate) struct DatReader {
    mode: AtomicU8,
    direct: Option<File>,
    path: String,
}

static FALLBACK_WARNED: Mutex<Vec<(DatReadMode, &'static str)>> = Mutex::new(Vec::new());

impl DatReader {
    pub(crate) fn open(file: &File, path: &str, mode: DatReadMode) -> DatReader {
        let mut r = DatReader {
            mode: AtomicU8::new(mode as u8),
            direct: None,
            path: path.to_string(),
        };
        match mode {
            DatReadMode::Random => {
                if let Err(e) = sys::advise_random(file) {
                    r.fallback(mode, "advise", &e);
                }
            }
            DatReadMode::Direct => match sys::open_direct(path) {
                Ok(f) => r.direct = Some(f),
                Err(e) => r.fallback(mode, "open", &e),
            },
            _ => {}
        }
        r
    }

    /// Readies another descriptor on the same `.dat`, such as a stream's own open.
    pub(crate) fn prepare(&self, file: &File) {
        if self.mode.load(Ordering::Relaxed) == DatReadMode::Random as u8 {
            let _ = sys::advise_random(file);
        }
    }

    #[cfg(all(test, target_os = "linux"))]
    pub(crate) fn mode(&self) -> DatReadMode {
        DatReadMode::from_u8(self.mode.load(Ordering::Relaxed))
    }

    fn fallback(&self, mode: DatReadMode, reason: &'static str, err: &io::Error) {
        if self
            .mode
            .compare_exchange(
                mode as u8,
                DatReadMode::Buffered as u8,
                Ordering::Relaxed,
                Ordering::Relaxed,
            )
            .is_err()
        {
            return;
        }
        metrics::DAT_READ_FALLBACK
            .with_label_values(&[mode.as_str(), reason])
            .inc();
        let first = {
            let mut warned = FALLBACK_WARNED.lock().unwrap();
            let key = (mode, reason);
            let first = !warned.contains(&key);
            if first {
                warned.push(key);
            }
            first
        };
        if first {
            tracing::warn!(
                "dat read mode {} unavailable ({}) for {}: {}; reading buffered",
                mode.as_str(),
                reason,
                self.path,
                err
            );
        } else {
            tracing::debug!(
                "dat read mode {} unavailable ({}) for {}: {}; reading buffered",
                mode.as_str(),
                reason,
                self.path,
                err
            );
        }
    }

    /// Reads exactly `buf.len()` bytes of `file` at `offset` in the volume's mode.
    pub(crate) fn read_exact_at(
        &self,
        file: &File,
        buf: &mut [u8],
        offset: u64,
        read_only: bool,
    ) -> io::Result<()> {
        // A bad offset must fail as a read error, not disable the mode.
        if offset
            .checked_add(buf.len() as u64)
            .is_none_or(|end| end > i64::MAX as u64 - DIRECT_ALIGN)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("dat read at {offset}+{} is out of range", buf.len()),
            ));
        }
        let start = Instant::now();
        let mut mode = DatReadMode::from_u8(self.mode.load(Ordering::Relaxed));
        let mut got = match mode {
            DatReadMode::DontCache => sys::read_dontcache(file, buf, offset),
            DatReadMode::Direct => match self.direct.as_ref() {
                Some(direct) => read_aligned(|b, at| sys::pread(direct, b, at), buf, offset),
                None => read_full_at(file, buf, offset),
            },
            _ => read_full_at(file, buf, offset),
        };
        if matches!(mode, DatReadMode::DontCache | DatReadMode::Direct)
            && let Err(e) = &got
            && sys::unsupported(e)
        {
            self.fallback(mode, "unsupported", e);
            mode = DatReadMode::Buffered;
            got = read_full_at(file, buf, offset);
        }
        let state = if read_only { "readonly" } else { "writable" };
        metrics::DAT_READ_BYTES
            .with_label_values(&[mode.as_str()])
            .inc_by(*got.as_ref().unwrap_or(&0) as u64);
        metrics::DAT_READ_SECONDS
            .with_label_values(&[mode.as_str(), state])
            .observe(start.elapsed().as_secs_f64());
        if got? < buf.len() {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "failed to fill whole buffer",
            ));
        }
        Ok(())
    }
}

/// Maps `[off, off+n)` onto the `DIRECT_ALIGN`-aligned range covering it.
pub(crate) fn direct_span(off: u64, n: usize) -> (u64, usize) {
    let aligned_off = off & !(DIRECT_ALIGN - 1);
    let end = (off + n as u64 + DIRECT_ALIGN - 1) & !(DIRECT_ALIGN - 1);
    (aligned_off, (end - aligned_off) as usize)
}

struct AlignedBuf {
    ptr: *mut u8,
    len: usize,
}

impl AlignedBuf {
    fn new(len: usize) -> AlignedBuf {
        let layout = Layout::from_size_align(len, DIRECT_ALIGN as usize).expect("aligned layout");
        // Zeroed so the slice handed out is always initialized.
        // SAFETY: the layout has a non-zero size; null is handled below.
        let ptr = unsafe { alloc::alloc_zeroed(layout) };
        if ptr.is_null() {
            alloc::handle_alloc_error(layout);
        }
        AlignedBuf { ptr, len }
    }

    fn as_mut_slice(&mut self, len: usize) -> &mut [u8] {
        assert!(len <= self.len);
        // SAFETY: `ptr` owns `self.len >= len` bytes, borrowed mutably through `self`.
        unsafe { std::slice::from_raw_parts_mut(self.ptr, len) }
    }
}

impl Drop for AlignedBuf {
    fn drop(&mut self) {
        let layout = Layout::from_size_align(self.len, DIRECT_ALIGN as usize).unwrap();
        // SAFETY: `ptr` came from `alloc_zeroed` with this same layout.
        unsafe { alloc::dealloc(self.ptr, layout) };
    }
}

thread_local! {
    static SPARE: RefCell<Option<AlignedBuf>> = const { RefCell::new(None) };
}

fn with_aligned<R>(len: usize, f: impl FnOnce(&mut [u8]) -> R) -> R {
    let mut buf = SPARE
        .with(|s| s.borrow_mut().take())
        .filter(|b| b.len >= len)
        .unwrap_or_else(|| AlignedBuf::new(len));
    let r = f(buf.as_mut_slice(len));
    if buf.len <= KEEP_BUFFER_MAX {
        SPARE.with(|s| *s.borrow_mut() = Some(buf));
    }
    r
}

/// Fills `buf` from `[offset, offset+buf.len())` through `read`, which is only
/// handed aligned offsets, lengths and buffers. Returns the bytes filled; fewer
/// than `buf.len()` means end of file.
pub(crate) fn read_aligned(
    mut read: impl FnMut(&mut [u8], u64) -> io::Result<usize>,
    buf: &mut [u8],
    offset: u64,
) -> io::Result<usize> {
    let mut n = 0;
    while n < buf.len() {
        let pos = offset + n as u64;
        let want = (buf.len() - n).min(DIRECT_MAX_CHUNK);
        let (aligned_off, aligned_len) = direct_span(pos, want);
        let skip = (pos - aligned_off) as usize;
        let (got, copied) = with_aligned(aligned_len, |b| -> io::Result<(usize, usize)> {
            let got = read(b, aligned_off)?;
            let copied = if got > skip {
                let end = got.min(skip + want);
                buf[n..n + end - skip].copy_from_slice(&b[skip..end]);
                end - skip
            } else {
                0
            };
            Ok((got, copied))
        })?;
        n += copied;
        if got < skip + want {
            break;
        }
    }
    Ok(n)
}

#[cfg(target_os = "linux")]
mod sys {
    use std::fs::{File, OpenOptions};
    use std::io;
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::OpenOptionsExt;

    pub(super) fn advise_random(file: &File) -> io::Result<()> {
        // SAFETY: a plain syscall on a descriptor `file` keeps open.
        match unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_RANDOM) } {
            0 => Ok(()),
            errno => Err(io::Error::from_raw_os_error(errno)),
        }
    }

    pub(super) fn open_direct(path: &str) -> io::Result<File> {
        let open = |flags| OpenOptions::new().read(true).custom_flags(flags).open(path);
        match open(libc::O_DIRECT | libc::O_NOATIME) {
            Err(e) if e.raw_os_error() == Some(libc::EPERM) => open(libc::O_DIRECT),
            result => result,
        }
    }

    pub(super) fn unsupported(err: &io::Error) -> bool {
        matches!(
            err.raw_os_error(),
            Some(libc::EOPNOTSUPP) | Some(libc::EINVAL) | Some(libc::ENOSYS)
        )
    }

    pub(super) fn pread(file: &File, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        loop {
            // SAFETY: `buf` is valid for writes of `buf.len()` bytes.
            let r = unsafe {
                libc::pread(
                    file.as_raw_fd(),
                    buf.as_mut_ptr().cast(),
                    buf.len(),
                    offset as libc::off_t,
                )
            };
            if r >= 0 {
                return Ok(r as usize);
            }
            let err = io::Error::last_os_error();
            if err.kind() != io::ErrorKind::Interrupted {
                return Err(err);
            }
        }
    }

    pub(super) fn read_dontcache(file: &File, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        let mut n = 0;
        while n < buf.len() {
            let iov = libc::iovec {
                iov_base: buf[n..].as_mut_ptr().cast(),
                iov_len: buf.len() - n,
            };
            // The raw syscall, since musl before 1.2.5 has no preadv2 symbol.
            // The kernel takes the offset as two longs, low then high.
            let pos = offset + n as u64;
            let half = libc::c_ulong::BITS / 2;
            // SAFETY: `iov` points into `buf`, valid for writes of `iov_len` bytes.
            let r = unsafe {
                libc::syscall(
                    libc::SYS_preadv2,
                    file.as_raw_fd(),
                    &iov,
                    1,
                    pos as libc::c_ulong,
                    (pos >> half >> half) as libc::c_ulong,
                    libc::RWF_DONTCACHE,
                )
            };
            if r < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(err);
            }
            if r == 0 {
                break;
            }
            n += r as usize;
        }
        Ok(n)
    }
}

#[cfg(not(target_os = "linux"))]
mod sys {
    use std::fs::File;
    use std::io;

    fn linux_only() -> io::Error {
        io::Error::new(io::ErrorKind::Unsupported, "dat read mode is Linux-only")
    }

    pub(super) fn advise_random(_: &File) -> io::Result<()> {
        Err(linux_only())
    }

    pub(super) fn open_direct(_: &str) -> io::Result<File> {
        Err(linux_only())
    }

    pub(super) fn unsupported(err: &io::Error) -> bool {
        err.kind() == io::ErrorKind::Unsupported
    }

    pub(super) fn pread(_: &File, _: &mut [u8], _: u64) -> io::Result<usize> {
        Err(linux_only())
    }

    pub(super) fn read_dontcache(_: &File, _: &mut [u8], _: u64) -> io::Result<usize> {
        Err(linux_only())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_round_trips() {
        for m in MODES {
            assert_eq!(DatReadMode::parse(m.as_str()), Ok(m));
        }
        assert!(DatReadMode::parse("mmap").is_err());
    }

    #[test]
    fn direct_span_covers_the_range() {
        for (off, n, want) in [
            (0, 1, (0, 4096)),
            (0, 4096, (0, 4096)),
            (1, 4096, (0, 8192)),
            (4095, 2, (0, 8192)),
            (4096, 4096, (4096, 4096)),
            (8191, 1, (4096, 4096)),
        ] {
            assert_eq!(direct_span(off, n), want, "off={off} n={n}");
        }
    }

    fn lcg(seed: &mut u64) -> u64 {
        *seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        *seed >> 33
    }

    #[test]
    fn read_aligned_matches_data() {
        let mut seed = 1u64;
        let data: Vec<u8> = (0..3 * DIRECT_MAX_CHUNK / 2 + 12345)
            .map(|_| lcg(&mut seed) as u8)
            .collect();
        let size = data.len() as u64;
        let read = |b: &mut [u8], at: u64| -> io::Result<usize> {
            assert_eq!(at % DIRECT_ALIGN, 0);
            assert_eq!(b.len() as u64 % DIRECT_ALIGN, 0);
            assert_eq!(b.as_ptr() as u64 % DIRECT_ALIGN, 0);
            if at >= size {
                return Ok(0);
            }
            let n = b.len().min((size - at) as usize);
            b[..n].copy_from_slice(&data[at as usize..at as usize + n]);
            Ok(n)
        };
        let mut spans = vec![
            (0, size),
            (size - 1, 1),
            (size - 100, 100),
            (size - 100, 4096),
            (size, 10),
            (DIRECT_MAX_CHUNK as u64 - 3, 10),
            (
                size - DIRECT_MAX_CHUNK as u64 - 10,
                DIRECT_MAX_CHUNK as u64 + 10,
            ),
            (
                size - DIRECT_MAX_CHUNK as u64 - 10,
                DIRECT_MAX_CHUNK as u64 + 100,
            ),
        ];
        for _ in 0..200 {
            spans.push((lcg(&mut seed) % size, lcg(&mut seed) % (2 << 20)));
        }
        for (off, len) in spans {
            let mut p = vec![0u8; len as usize];
            let n = read_aligned(read, &mut p, off).unwrap();
            let want = len.min(size.saturating_sub(off)) as usize;
            assert_eq!(n, want, "off={off} len={len}");
            assert_eq!(
                &p[..n],
                &data[off as usize..off as usize + n],
                "off={off} len={len}"
            );
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn dat_read_modes_read_the_same_bytes() {
        use std::io::Write;
        let mut seed = 3u64;
        let data: Vec<u8> = (0..(3 << 20) + 12345)
            .map(|_| lcg(&mut seed) as u8)
            .collect();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("1.dat");
        std::fs::File::create(&path)
            .unwrap()
            .write_all(&data)
            .unwrap();
        let path = path.to_str().unwrap().to_string();
        let size = data.len() as u64;

        // The process-wide mode stays buffered: volumes other tests open in
        // parallel take it.
        set_dat_read_mode(DatReadMode::Buffered);
        for m in MODES {
            let want = i64::from(m == DatReadMode::Buffered);
            assert_eq!(
                metrics::DAT_READ_MODE
                    .with_label_values(&[m.as_str()])
                    .get(),
                want
            );
        }
        for mode in MODES {
            let file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .unwrap();
            let fallbacks = || -> u64 {
                ["advise", "open", "unsupported"]
                    .iter()
                    .map(|r| {
                        metrics::DAT_READ_FALLBACK
                            .with_label_values(&[mode.as_str(), r])
                            .get()
                    })
                    .sum()
            };
            let before = fallbacks();
            let reader = DatReader::open(&file, &path, mode);

            let mut spans = vec![(0, size), (size - 1, 1), (size - 100, 100), (4095, 2)];
            for _ in 0..300 {
                spans.push((lcg(&mut seed) % size, lcg(&mut seed) % (1 << 20)));
            }
            for (off, len) in spans {
                let mut p = vec![0u8; len as usize];
                let r = reader.read_exact_at(&file, &mut p, off, false);
                if off + len <= size {
                    r.unwrap_or_else(|e| panic!("{} off={off} len={len}: {e}", mode.as_str()));
                    assert_eq!(&p[..], &data[off as usize..(off + len) as usize]);
                } else {
                    assert_eq!(r.unwrap_err().kind(), io::ErrorKind::UnexpectedEof);
                }
            }
            let mut tail = vec![0u8; 4096];
            assert_eq!(
                reader
                    .read_exact_at(&file, &mut tail, size - 100, false)
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::UnexpectedEof
            );

            // An offset that cannot be aligned fails without disabling the mode.
            let (mode_before, fallbacks_before) = (reader.mode(), fallbacks());
            let mut one = [0u8; 1];
            for off in [u64::MAX, i64::MAX as u64 - 100] {
                assert_eq!(
                    reader
                        .read_exact_at(&file, &mut one, off, false)
                        .unwrap_err()
                        .kind(),
                    io::ErrorKind::InvalidInput,
                    "off={off}"
                );
            }
            assert_eq!(reader.mode(), mode_before);
            assert_eq!(fallbacks(), fallbacks_before);

            // A needle appended and read back before writeback.
            let fresh: Vec<u8> = (0..10000).map(|_| lcg(&mut seed) as u8).collect();
            std::os::unix::fs::FileExt::write_all_at(&file, &fresh, size).unwrap();
            let mut p = vec![0u8; fresh.len()];
            reader.read_exact_at(&file, &mut p, size, false).unwrap();
            assert_eq!(p, fresh);
            file.set_len(size).unwrap();

            let effective = reader.mode();
            if effective != mode {
                assert_eq!(effective, DatReadMode::Buffered);
                assert_eq!(fallbacks(), before + 1, "{}", mode.as_str());
                eprintln!("{} unavailable here, fell back to buffered", mode.as_str());
            } else {
                assert_eq!(fallbacks(), before, "{}", mode.as_str());
            }
            assert!(
                metrics::DAT_READ_BYTES
                    .with_label_values(&[effective.as_str()])
                    .get()
                    > 0
            );
        }
    }
}
