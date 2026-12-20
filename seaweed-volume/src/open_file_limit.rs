//! The process's open-file limit.
//!
//! Every client connection, replica forward and open volume file holds a file
//! descriptor, and a volume server under read load holds thousands at once.
//! The Go volume server runs with its soft `RLIMIT_NOFILE` raised to the hard
//! limit, because the Go runtime raises it when a program starts (Go 1.19 and
//! later). A Rust process keeps the soft limit it inherits, which in a
//! container is commonly 1024 under a hard limit of 524288: with a few hundred
//! readers the server then answers reads with `EMFILE` ("Too many open files")
//! that the Go server does not reach. [`raise_to_hard_limit`] does what the Go
//! runtime does.

/// A value of the open-file limit, in the platform's own type.
#[cfg(unix)]
pub type Limit = libc::rlim_t;
/// A value of the open-file limit.
#[cfg(not(unix))]
pub type Limit = u64;

/// What [`raise_to_hard_limit`] did.
#[derive(Debug, PartialEq, Eq)]
pub enum OpenFileLimit {
    /// The soft limit was raised from the first value to the second: the hard
    /// limit, or on macOS the per-process maximum when that is lower.
    Raised(Limit, Limit),
    /// The soft limit already was as high as it can be raised.
    AlreadyAtHardLimit(Limit),
    /// The limit could not be read or set; the message says which call failed.
    Failed(String),
    /// Not a Unix system.
    NotApplicable,
}

/// Raises the soft open-file limit to the hard limit, as the Go runtime does
/// at the start of every Go program. Call it once, early in `main`.
pub fn raise_to_hard_limit() -> OpenFileLimit {
    raise_to_hard_limit_inner()
}

/// macOS refuses a soft limit above `kern.maxfilesperproc`, and its hard limit
/// is often unlimited, so the Go runtime caps the value there too.
#[cfg(target_os = "macos")]
fn highest_soft_limit(hard: Limit) -> Limit {
    let mut per_process: libc::c_int = 0;
    let mut size = std::mem::size_of_val(&per_process);
    // SAFETY: the name is NUL-terminated, and `sysctlbyname` writes at most
    // `size` bytes into `per_process`.
    let rc = unsafe {
        libc::sysctlbyname(
            c"kern.maxfilesperproc".as_ptr(),
            (&raw mut per_process).cast(),
            &mut size,
            std::ptr::null_mut(),
            0,
        )
    };
    if rc == 0 && per_process > 0 {
        hard.min(per_process as Limit)
    } else {
        hard
    }
}

#[cfg(all(unix, not(target_os = "macos")))]
fn highest_soft_limit(hard: Limit) -> Limit {
    hard
}

#[cfg(unix)]
fn raise_to_hard_limit_inner() -> OpenFileLimit {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `getrlimit` writes the limit into the struct it is given, which
    // lives on this stack frame for the whole call.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
        return OpenFileLimit::Failed(format!(
            "getrlimit(RLIMIT_NOFILE): {}",
            std::io::Error::last_os_error()
        ));
    }
    let soft = limit.rlim_cur;
    let highest = highest_soft_limit(limit.rlim_max);
    if soft >= highest {
        return OpenFileLimit::AlreadyAtHardLimit(soft);
    }
    limit.rlim_cur = highest;
    // SAFETY: `setrlimit` only reads the struct it is given.
    if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) } != 0 {
        return OpenFileLimit::Failed(format!(
            "setrlimit(RLIMIT_NOFILE, {}): {}",
            highest,
            std::io::Error::last_os_error()
        ));
    }
    OpenFileLimit::Raised(soft, highest)
}

#[cfg(not(unix))]
fn raise_to_hard_limit_inner() -> OpenFileLimit {
    OpenFileLimit::NotApplicable
}
