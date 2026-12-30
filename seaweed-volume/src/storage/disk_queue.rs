//! Limits the requests that one disk has on the blocking pool. A disk that hangs
//! keeps a thread for each of them, also after the client has given up, and the
//! requests for the other disks need the same pool. Go's `DiskReads`.

use std::collections::HashMap;
use std::io;
use std::path::{Component, Path, PathBuf};
use std::pin::pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, OnceLock, RwLock};
use std::time::Duration;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;

/// How many requests one disk may have at a time, which is more than a disk works
/// on at once.
pub const MAX_DISK_REQUESTS: usize = 512;

/// How long a disk may take to finish any of them before others are refused.
const DISK_HANG_TIME: Duration = Duration::from_secs(10);

/// Refuses a request, so that the client asks another replica, or the server other
/// EC shards, at once. The filer repeats a delete that is told to try again.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct DiskHangs(String);

/// Go's `ErrDiskHangs`, which its volume servers answer as well.
const DISK_HANGS: &str = "the disk does not answer, try again later";

pub(crate) fn is_refused(e: &io::Error) -> bool {
    e.get_ref().is_some_and(|e| e.is::<DiskHangs>())
}

/// Keeps the error of several attempts: a refusal, if there is one, as the others do
/// not tell what the disk that hangs has.
pub(crate) fn keep_refusal(kept: &mut Option<io::Error>, e: io::Error) {
    if !kept.as_ref().is_some_and(is_refused) {
        *kept = Some(e);
    }
}

/// The error of a request to another server, refused when a disk there hangs.
pub(crate) fn peer_error(message: String) -> io::Error {
    if message.contains(DISK_HANGS) {
        return io::Error::new(io::ErrorKind::TimedOut, DiskHangs(message));
    }
    io::Error::other(message)
}

/// How many threads the blocking pool needs so that this many full queues leave
/// some to everything else.
pub fn blocking_threads(queues: usize) -> usize {
    MAX_DISK_REQUESTS * (queues + 1)
}

#[derive(Debug)]
pub struct DiskQueue {
    dir: PathBuf,
    places: Arc<Semaphore>,
    created: Instant,
    /// When a request found all places taken, in milliseconds since DISK_HANG_TIME
    /// before `created`, and 0 once one of them is free.
    full_since: AtomicU64,
    warned: AtomicU64, // the full_since that the log has
    of_locked_reads: OnceLock<Arc<DiskQueue>>,
}

/// The place of one request, for as long as it uses the disk.
pub(crate) struct Place {
    queue: Arc<DiskQueue>,
    _permit: OwnedSemaphorePermit,
}

impl Drop for Place {
    fn drop(&mut self) {
        if self.queue.full_since.load(Ordering::Relaxed) != 0 {
            self.queue.full_since.store(0, Ordering::Relaxed);
        }
    }
}

static QUEUES: LazyLock<RwLock<HashMap<String, Arc<DiskQueue>>>> = LazyLock::new(Default::default);

impl DiskQueue {
    /// The queue for the files in `dir`: a volume server has one directory on
    /// each disk.
    pub fn of(dir: &str) -> Arc<DiskQueue> {
        if let Some(queue) = QUEUES.read().unwrap().get(dir) {
            return queue.clone();
        }
        // "/data/" is "/data"
        let clean: PathBuf = Path::new(dir)
            .components()
            .filter(|c| *c != Component::CurDir)
            .collect();
        let mut queues = QUEUES.write().unwrap();
        let known = queues.values().find(|q| q.dir == clean).cloned();
        let queue = known.unwrap_or_else(|| Arc::new(DiskQueue::new(clean)));
        queues.entry(dir.to_string()).or_insert(queue).clone()
    }

    fn new(dir: PathBuf) -> DiskQueue {
        DiskQueue {
            dir,
            places: Arc::new(Semaphore::new(MAX_DISK_REQUESTS)),
            created: Instant::now(),
            full_since: AtomicU64::new(0),
            warned: AtomicU64::new(0),
            of_locked_reads: OnceLock::new(),
        }
    }

    /// The queue for reads by a stream that has the volume locked (-hasSlowRead=false).
    /// The requests that wait for that lock can have all places of the other one.
    pub(crate) fn of_locked_reads(&self) -> Arc<DiskQueue> {
        let queue = || Arc::new(DiskQueue::new(self.dir.clone()));
        self.of_locked_reads.get_or_init(queue).clone()
    }

    fn place(self: &Arc<Self>, permit: OwnedSemaphorePermit) -> Place {
        Place {
            queue: self.clone(),
            _permit: permit,
        }
    }

    /// Waits for a place, for as long as others get free.
    pub(crate) async fn enter(self: &Arc<Self>) -> io::Result<Place> {
        if let Ok(permit) = self.places.clone().try_acquire_owned() {
            return Ok(self.place(permit));
        }
        let mut permit = pin!(self.places.clone().acquire_owned());
        loop {
            let now = (DISK_HANG_TIME + self.created.elapsed()).as_millis() as u64;
            let since =
                match self
                    .full_since
                    .compare_exchange(0, now, Ordering::Relaxed, Ordering::Relaxed)
                {
                    Ok(_) => now,
                    Err(since) => since,
                };
            let left = (Duration::from_millis(since) + DISK_HANG_TIME)
                .saturating_sub(Duration::from_millis(now));
            if left.is_zero() {
                if self.warned.swap(since, Ordering::Relaxed) != since {
                    tracing::warn!(
                        "disk {}: none of {} requests has ended for {:?}, refusing others until one does",
                        self.dir.display(),
                        MAX_DISK_REQUESTS,
                        DISK_HANG_TIME
                    );
                }
                return Err(peer_error(DISK_HANGS.to_string()));
            }
            if let Ok(permit) = tokio::time::timeout(left, permit.as_mut()).await {
                return permit
                    .map(|permit| self.place(permit))
                    .map_err(io::Error::other);
            }
        }
    }

    /// Takes all places, as requests that do not end do.
    #[cfg(test)]
    pub(crate) fn hang_for_test(self: &Arc<Self>) -> Vec<Place> {
        std::iter::from_fn(|| self.places.clone().try_acquire_owned().ok())
            .map(|permit| self.place(permit))
            .collect()
    }

    /// Like `hang_for_test`, for long enough to refuse the next request.
    #[cfg(test)]
    pub(crate) fn refuse_for_test(self: &Arc<Self>) -> Vec<Place> {
        let places = self.hang_for_test();
        self.full_since.store(1, Ordering::Relaxed);
        places
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_disk_that_hangs_refuses_requests_after_a_while() {
        let (hanging, other) = (DiskQueue::of("/hangs/1"), DiskQueue::of("/hangs/2"));
        let mut places = hanging.hang_for_test();
        assert_eq!(places.len(), MAX_DISK_REQUESTS);
        let start = Instant::now();
        assert!(is_refused(&hanging.enter().await.err().unwrap()));
        assert!(start.elapsed() >= Duration::from_secs(9));
        let start = Instant::now();
        assert!(is_refused(&hanging.enter().await.err().unwrap()));
        assert_eq!(start.elapsed(), Duration::ZERO, "the next one at once");
        other.enter().await.unwrap();

        places.pop();
        hanging.enter().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn requests_of_a_busy_disk_wait() {
        let queue = DiskQueue::of("/busy");
        let mut places = queue.hang_for_test();
        let waiting: Vec<_> = (0..10)
            .map(|_| {
                let queue = queue.clone();
                tokio::spawn(async move { queue.enter().await.map(std::mem::forget) })
            })
            .collect();
        for waiting in waiting {
            tokio::time::sleep(Duration::from_secs(8)).await;
            places.pop();
            waiting.await.unwrap().unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_whose_client_left_gives_its_place_in_the_queue_back() {
        let queue = DiskQueue::of("/left");
        let mut places = queue.hang_for_test();
        let left = tokio::time::timeout(Duration::from_secs(1), queue.enter());
        assert!(left.await.is_err());
        places.pop();
        queue.enter().await.unwrap();
        assert_eq!(queue.places.available_permits(), 1);
    }

    #[test]
    fn one_queue_for_all_names_of_a_directory() {
        let queue = DiskQueue::of("/same/dir");
        assert!(Arc::ptr_eq(&queue, &DiskQueue::of("/same/dir/")));
        assert!(Arc::ptr_eq(&queue, &DiskQueue::of("/same/./dir")));
        assert!(!Arc::ptr_eq(&queue, &DiskQueue::of("/same")));
    }
}
