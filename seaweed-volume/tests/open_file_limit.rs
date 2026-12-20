//! The open-file limit is raised the way the Go runtime raises it. Its own test
//! binary, because it changes a limit of the whole process.

#![cfg(unix)]

use seaweed_volume::open_file_limit::{Limit, OpenFileLimit, raise_to_hard_limit};

fn current() -> (Limit, Limit) {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: getrlimit writes into the struct on this stack frame.
    let rc = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) };
    assert_eq!(rc, 0, "getrlimit: {}", std::io::Error::last_os_error());
    (limit.rlim_cur, limit.rlim_max)
}

fn set_soft(soft: Limit) {
    let (_, hard) = current();
    let limit = libc::rlimit {
        rlim_cur: soft,
        rlim_max: hard,
    };
    // SAFETY: setrlimit reads the struct on this stack frame; lowering the soft
    // limit is always allowed.
    let rc = unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) };
    assert_eq!(rc, 0, "setrlimit: {}", std::io::Error::last_os_error());
}

#[test]
fn soft_limit_is_raised_to_the_hard_limit_and_more_files_open() {
    let (_, hard) = current();
    if hard <= 64 {
        // Nothing to raise to: an environment this tight is not one to test in.
        return;
    }

    // The soft limit a container commonly starts with, scaled down so the test
    // can fill it.
    let low: Limit = 32;
    set_soft(low);
    let mut files = Vec::new();
    let refused = loop {
        match std::fs::File::open("/dev/null") {
            Ok(file) => files.push(file),
            Err(e) => break e,
        }
        assert!(
            files.len() <= low as usize,
            "opened past the soft limit {low}"
        );
    };
    assert_eq!(refused.raw_os_error(), Some(libc::EMFILE), "{refused}");

    let raised = raise_to_hard_limit();
    if cfg!(target_os = "macos") && hard == libc::RLIM_INFINITY {
        // macOS refuses an unlimited soft limit: the call reports the failure
        // and leaves the limit as it was.
        assert!(matches!(raised, OpenFileLimit::Failed(_)), "{raised:?}");
        assert_eq!(current(), (low, hard));
        return;
    }
    assert_eq!(raised, OpenFileLimit::Raised(low, hard));
    assert_eq!(current(), (hard, hard));
    std::fs::File::open("/dev/null").expect("a file opens once the limit is raised");

    // A second call finds nothing to do.
    assert_eq!(
        raise_to_hard_limit(),
        OpenFileLimit::AlreadyAtHardLimit(hard)
    );
}
