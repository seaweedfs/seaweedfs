//! Disk I/O of requests. The async runtime has one thread per CPU, which every
//! other request needs as well, so they must not all wait for a disk.

use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};

use tokio::runtime::Handle;

/// Runs `io` on the blocking pool.
pub(crate) async fn run<T: Send + 'static>(
    io: impl FnOnce() -> T + Send + 'static,
) -> io::Result<T> {
    tokio::task::spawn_blocking(io)
        .await
        .map_err(io::Error::other)
}

/// Runs `append`, which writes to the page cache. That is over sooner than a change
/// of thread, so it runs on this one. A disk that is slow or hangs can still hold it
/// up: when half of the threads of the runtime run one, the next goes to the
/// blocking pool.
pub(crate) async fn append<T: Send + 'static>(
    append: impl FnOnce() -> T + Send + 'static,
) -> io::Result<T> {
    if let Some(_running) = InlineAppend::begin(Handle::current().metrics().num_workers() / 2) {
        return Ok(append());
    }
    run(append).await
}

static INLINE_APPENDS: AtomicUsize = AtomicUsize::new(0);

struct InlineAppend;

impl InlineAppend {
    fn begin(limit: usize) -> Option<InlineAppend> {
        let running = InlineAppend;
        (INLINE_APPENDS.fetch_add(1, Ordering::Relaxed) < limit).then_some(running)
    }
}

impl Drop for InlineAppend {
    fn drop(&mut self) {
        INLINE_APPENDS.fetch_sub(1, Ordering::Relaxed);
    }
}
