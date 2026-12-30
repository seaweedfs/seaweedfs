//! Disk I/O of requests. The async runtime has one thread per CPU, which every
//! other request needs as well, so they must not all wait for a disk.

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use tokio::runtime::Handle;

use crate::storage::disk_queue::DiskQueue;

/// Runs `io`, which uses `disks`, on the blocking pool. It waits for its turn
/// before it takes a thread, and is refused (`disk_queue::is_refused`) without
/// having run when one of the disks hangs. Once it runs, it keeps its places
/// until it is over, also when the caller is dropped.
pub(crate) async fn run<T: Send + 'static>(
    disks: impl IntoIterator<Item = Arc<DiskQueue>>,
    io: impl FnOnce() -> T + Send + 'static,
) -> io::Result<T> {
    let mut disks: Vec<_> = disks.into_iter().collect();
    disks.sort_by(|a, b| a.dir().cmp(b.dir()));
    disks.dedup_by(|a, b| Arc::ptr_eq(a, b));
    let mut places = Vec::with_capacity(disks.len());
    for disk in disks.iter().cycle() {
        if places.len() == disks.len() {
            break;
        }
        let place = match disk.try_enter() {
            Some(place) => place,
            None => {
                places.clear(); // the requests of the other disks need them meanwhile
                disk.enter().await?
            }
        };
        places.push(place);
    }
    tokio::task::spawn_blocking(move || {
        let _places = places;
        io()
    })
    .await
    .map_err(io::Error::other)
}

/// Runs `append`, which writes to the page cache. That is over sooner than a change
/// of thread, so it runs on this one. A disk that is slow or hangs can still hold it
/// up: when half of the threads of the runtime run one, the next goes to the
/// blocking pool.
pub(crate) async fn append<T: Send + 'static>(
    disk: Option<Arc<DiskQueue>>,
    append: impl FnOnce() -> T + Send + 'static,
) -> io::Result<T> {
    if let Some(_running) = InlineAppend::begin(Handle::current().metrics().num_workers() / 2) {
        return Ok(append());
    }
    run(disk, append).await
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::disk_queue::{MAX_DISK_REQUESTS, is_refused};

    #[tokio::test(start_paused = true)]
    async fn a_request_that_waits_for_one_disk_leaves_the_other_free() {
        let [good, hangs] = ["/two/good", "/two/hangs"].map(DiskQueue::of);
        let places = hangs.hang_for_test();
        let waiting: Vec<_> = (0..2 * MAX_DISK_REQUESTS)
            .map(|_| tokio::spawn(run([good.clone(), hangs.clone()], || ())))
            .collect();
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        let start = tokio::time::Instant::now();
        run([good.clone()], || ()).await.unwrap();
        assert!(start.elapsed() < std::time::Duration::from_secs(1));
        for waiting in waiting {
            assert!(is_refused(&waiting.await.unwrap().unwrap_err()));
        }
        drop(places);
        run([good, hangs], || ()).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_leaves_its_disk_when_the_next_one_fills_up_meanwhile() {
        let settle = || tokio::time::sleep(std::time::Duration::from_millis(1));
        let [first, second] = ["/fills/1", "/fills/2"].map(DiskQueue::of);
        let of_second = second.hang_for_test();
        let request = tokio::spawn(run([first.clone(), second.clone()], || ()));
        settle().await;
        let of_first = first.hang_for_test();
        drop(of_second);
        settle().await;
        let of_second = second.hang_for_test();
        drop(of_first);
        settle().await;
        assert!(!request.is_finished());
        assert_eq!(first.hang_for_test().len(), MAX_DISK_REQUESTS);
        drop(of_second);
        request.await.unwrap().unwrap();
    }
}
