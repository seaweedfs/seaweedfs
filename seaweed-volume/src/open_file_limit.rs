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
    /// The soft limit was raised from the first value to the second, the hard
    /// limit.
    Raised(Limit, Limit),
    /// The soft limit already was the hard limit.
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
    let hard = limit.rlim_max;
    if soft >= hard {
        return OpenFileLimit::AlreadyAtHardLimit(soft);
    }
    limit.rlim_cur = hard;
    // SAFETY: `setrlimit` only reads the struct it is given; a soft limit equal
    // to the hard limit is always allowed for an unprivileged process.
    if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) } != 0 {
        return OpenFileLimit::Failed(format!(
            "setrlimit(RLIMIT_NOFILE, {}): {}",
            hard,
            std::io::Error::last_os_error()
        ));
    }
    OpenFileLimit::Raised(soft, hard)
}

#[cfg(not(unix))]
fn raise_to_hard_limit_inner() -> OpenFileLimit {
    OpenFileLimit::NotApplicable
}
