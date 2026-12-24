//! Per-volume upload intake gate, Go's volume_server_upload_intake.go.
//!
//! An upload that sent `Expect: 100-continue` keeps its body on the client
//! until the handler reads it (hyper answers 100 Continue on the first poll of
//! the body). The gate reads a volume's bodies only as fast as its writes take
//! them, so a body that would sit in memory waiting for the volume's append
//! lock waits on the client instead.
//!
//! The window is how many bodies of a volume may be read or written at once.
//! It shrinks when a body waited more than twice as long for its write as it
//! took to arrive, as over loopback, where reading it later would have cost
//! nothing. It grows when a write finishes with nothing left to write while
//! uploads wait, as on a link slower than the disk. Uploads are let in in
//! arrival order, and none waits longer than `UPLOAD_INTAKE_MAX_WAIT`.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use tokio::sync::oneshot;

use crate::storage::types::VolumeId;

pub const UPLOAD_INTAKE_MAX_WAIT: Duration = Duration::from_secs(1);
pub(crate) const UPLOAD_INTAKE_MIN_WINDOW: usize = 2;
const UPLOAD_INTAKE_MAX_WINDOW: usize = 64;

#[derive(Default)]
pub struct UploadIntakes {
    volumes: Mutex<HashMap<VolumeId, Arc<UploadIntake>>>,
}

impl UploadIntakes {
    /// `held` tells the volumes this server still holds: as a volume gets its
    /// first gated upload, the idle intakes of the others are dropped, so the
    /// intakes stay as many as the volumes held. `held` is asked without the
    /// lock, as a volume being closed or deleted holds the store.
    pub async fn enter(
        &self,
        vid: VolumeId,
        held: impl Fn(VolumeId) -> bool,
    ) -> UploadIntakeTicket {
        let (intake, others) = {
            let mut volumes = self.volumes.lock().unwrap();
            let others: Vec<VolumeId> = if volumes.contains_key(&vid) {
                Vec::new()
            } else {
                volumes.keys().copied().collect()
            };
            let intake = volumes
                .entry(vid)
                .or_insert_with(|| Arc::new(UploadIntake::new()))
                .clone();
            (intake, others)
        };
        let gone: Vec<VolumeId> = others.into_iter().filter(|v| !held(*v)).collect();
        if !gone.is_empty() {
            self.volumes
                .lock()
                .unwrap()
                .retain(|v, intake| !gone.contains(v) || Arc::strong_count(intake) > 1);
        }
        intake.enter(UPLOAD_INTAKE_MAX_WAIT).await
    }

    #[cfg(test)]
    pub(crate) fn waiters(&self, vid: VolumeId) -> usize {
        self.volumes
            .lock()
            .unwrap()
            .get(&vid)
            .map_or(0, |intake| intake.state.lock().unwrap().waiters.len())
    }

    #[cfg(test)]
    pub(crate) fn admitted(&self, vid: VolumeId) -> usize {
        self.volumes
            .lock()
            .unwrap()
            .get(&vid)
            .map_or(0, |intake| intake.state.lock().unwrap().admitted)
    }
}

struct IntakeState {
    window: usize,
    admitted: usize,
    writing: usize,
    waiters: VecDeque<(u64, oneshot::Sender<()>)>,
    next_waiter: u64,
}

impl IntakeState {
    fn admit_waiters(&mut self) {
        while self.admitted < self.window {
            let Some((_, admit)) = self.waiters.pop_front() else {
                break;
            };
            self.admitted += 1;
            let _ = admit.send(());
        }
    }

    fn remove_waiter(&mut self, id: u64) -> bool {
        match self.waiters.iter().position(|(w, _)| *w == id) {
            Some(i) => {
                self.waiters.remove(i);
                true
            }
            None => false,
        }
    }
}

pub struct UploadIntake {
    state: Mutex<IntakeState>,
}

/// Undoes a wait the caller dropped: a queued waiter leaves the queue, and
/// one that was let in already gives its place to the next.
struct Waiting<'a> {
    intake: &'a UploadIntake,
    id: u64,
    done: bool,
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        let mut s = self.intake.state.lock().unwrap();
        if !s.remove_waiter(self.id) {
            s.admitted -= 1;
            s.admit_waiters();
        }
    }
}

impl UploadIntake {
    fn new() -> Self {
        UploadIntake {
            state: Mutex::new(IntakeState {
                window: UPLOAD_INTAKE_MIN_WINDOW,
                admitted: 0,
                writing: 0,
                waiters: VecDeque::new(),
                next_waiter: 0,
            }),
        }
    }

    async fn enter(self: Arc<Self>, max_wait: Duration) -> UploadIntakeTicket {
        let (id, admit) = {
            let mut s = self.state.lock().unwrap();
            if s.admitted < s.window && s.waiters.is_empty() {
                s.admitted += 1;
                drop(s);
                return UploadIntakeTicket::new(self);
            }
            let (tx, rx) = oneshot::channel();
            let id = s.next_waiter;
            s.next_waiter += 1;
            s.waiters.push_back((id, tx));
            (id, rx)
        };
        let mut waiting = Waiting {
            intake: &self,
            id,
            done: false,
        };
        if tokio::time::timeout(max_wait, admit).await.is_err() {
            let mut s = self.state.lock().unwrap();
            if s.remove_waiter(id) {
                s.admitted += 1;
            }
        }
        waiting.done = true;
        drop(waiting);
        UploadIntakeTicket::new(self)
    }
}

pub struct UploadIntakeTicket {
    intake: Arc<UploadIntake>,
    admitted_at: Instant,
    read_at: OnceLock<Instant>,
}

impl UploadIntakeTicket {
    fn new(intake: Arc<UploadIntake>) -> Self {
        UploadIntakeTicket {
            intake,
            admitted_at: Instant::now(),
            read_at: OnceLock::new(),
        }
    }

    /// Marks the body read and the write starting.
    pub fn body_read(&self) {
        let mut s = self.intake.state.lock().unwrap();
        if self.read_at.set(Instant::now()).is_ok() {
            s.writing += 1;
        }
    }
}

impl Drop for UploadIntakeTicket {
    fn drop(&mut self) {
        let mut s = self.intake.state.lock().unwrap();
        if let Some(&read_at) = self.read_at.get() {
            s.writing -= 1;
            if read_at.elapsed() > 2 * read_at.duration_since(self.admitted_at) {
                if s.window > UPLOAD_INTAKE_MIN_WINDOW {
                    s.window -= 1;
                }
            } else if s.writing == 0 && !s.waiters.is_empty() && s.window < UPLOAD_INTAKE_MAX_WINDOW
            {
                s.window += 1;
            }
        }
        s.admitted -= 1;
        s.admit_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snapshot(intake: &UploadIntake) -> (usize, usize, usize, usize) {
        let s = intake.state.lock().unwrap();
        (s.window, s.admitted, s.writing, s.waiters.len())
    }

    async fn wait_for_waiters(intake: &UploadIntake, n: usize) {
        for _ in 0..5000 {
            if snapshot(intake).3 == n {
                return;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        panic!("waiters = {}, want {}", snapshot(intake).3, n);
    }

    async fn full_intake() -> (Arc<UploadIntake>, Vec<UploadIntakeTicket>) {
        let intake = Arc::new(UploadIntake::new());
        let mut tickets = Vec::new();
        for _ in 0..UPLOAD_INTAKE_MIN_WINDOW {
            tickets.push(intake.clone().enter(UPLOAD_INTAKE_MAX_WAIT).await);
        }
        (intake, tickets)
    }

    #[tokio::test]
    async fn lets_uploads_in_in_order() {
        let (intake, mut tickets) = full_intake().await;
        let first = tokio::spawn(intake.clone().enter(Duration::from_secs(30)));
        wait_for_waiters(&intake, 1).await;
        let second = tokio::spawn(intake.clone().enter(Duration::from_secs(30)));
        wait_for_waiters(&intake, 2).await;
        assert!(!first.is_finished(), "an upload past the window was let in");
        drop(tickets.remove(0));
        let a = first.await.unwrap();
        tokio::task::yield_now().await;
        assert!(!second.is_finished(), "the later upload was let in first");
        drop(tickets.remove(0));
        let b = second.await.unwrap();
        drop((a, b));
        assert_eq!(snapshot(&intake), (UPLOAD_INTAKE_MIN_WINDOW, 0, 0, 0));
    }

    #[tokio::test]
    async fn grows_when_writes_run_dry() {
        let (intake, mut tickets) = full_intake().await;
        let waiter = tokio::spawn(intake.clone().enter(Duration::from_secs(30)));
        wait_for_waiters(&intake, 1).await;
        // The body took longer to arrive than its write, and the write left
        // nothing to write while an upload waits: the link is slower than the disk.
        let mut slow = tickets.remove(0);
        slow.admitted_at = Instant::now() - Duration::from_secs(1);
        slow.body_read();
        drop(slow);
        assert_eq!(snapshot(&intake).0, UPLOAD_INTAKE_MIN_WINDOW + 1);
        drop(waiter.await.unwrap());
    }

    #[tokio::test]
    async fn shrinks_when_bodies_wait_to_be_written() {
        let intake = Arc::new(UploadIntake::new());
        intake.state.lock().unwrap().window = 4;
        let mut ticket = intake.clone().enter(UPLOAD_INTAKE_MAX_WAIT).await;
        ticket.body_read();
        let long_ago = Instant::now() - Duration::from_secs(1);
        ticket.read_at = OnceLock::from(long_ago);
        ticket.admitted_at = long_ago;
        drop(ticket);
        assert_eq!(snapshot(&intake).0, 3);
    }

    #[tokio::test]
    async fn lets_an_upload_in_after_the_wait() {
        let (intake, _tickets) = full_intake().await;
        let _late = intake.clone().enter(Duration::from_millis(20)).await;
        assert_eq!(
            snapshot(&intake),
            (UPLOAD_INTAKE_MIN_WINDOW, UPLOAD_INTAKE_MIN_WINDOW + 1, 0, 0)
        );
    }

    #[tokio::test]
    async fn a_dropped_waiter_gives_up_its_place() {
        let (intake, mut tickets) = full_intake().await;
        let dropped = tokio::spawn(intake.clone().enter(Duration::from_secs(30)));
        wait_for_waiters(&intake, 1).await;
        dropped.abort();
        let _ = dropped.await;
        assert_eq!(
            snapshot(&intake),
            (UPLOAD_INTAKE_MIN_WINDOW, UPLOAD_INTAKE_MIN_WINDOW, 0, 0)
        );
        drop(tickets.remove(0));
        assert_eq!(snapshot(&intake).1, UPLOAD_INTAKE_MIN_WINDOW - 1);
    }

    #[tokio::test]
    async fn drops_the_intakes_of_volumes_gone() {
        let intakes = UploadIntakes::default();
        drop(intakes.enter(VolumeId(1), |_| true).await);
        let busy = intakes.enter(VolumeId(2), |_| true).await;
        drop(intakes.enter(VolumeId(4), |_| true).await);
        let entering = intakes.volumes.lock().unwrap()[&VolumeId(4)].clone();
        drop(intakes.enter(VolumeId(3), |v| v == VolumeId(3)).await);
        let mut held: Vec<u32> = intakes
            .volumes
            .lock()
            .unwrap()
            .keys()
            .map(|v| v.0)
            .collect();
        held.sort();
        assert_eq!(held, vec![2, 3, 4]);
        drop((busy, entering));
    }

    /// A volume check that waits, as on a store whose volume is being closed,
    /// holds up only the upload that asked it, not the intakes of other volumes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn looks_up_an_intake_while_another_volume_check_waits() {
        let intakes = Arc::new(UploadIntakes::default());
        drop(intakes.enter(VolumeId(1), |_| true).await);
        let (checking, checked) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let pruning = tokio::spawn({
            let intakes = intakes.clone();
            async move {
                let held = move |_| {
                    checking.send(()).unwrap();
                    released.recv().unwrap();
                    false
                };
                drop(intakes.enter(VolumeId(2), held).await);
            }
        });
        tokio::task::spawn_blocking(move || checked.recv().unwrap())
            .await
            .unwrap();

        let (looked, looked_up) = std::sync::mpsc::channel();
        std::thread::spawn({
            let intakes = intakes.clone();
            move || {
                let ticket = futures::executor::block_on(intakes.enter(VolumeId(1), |_| true));
                let _ = looked.send(ticket);
            }
        });
        let ticket = looked_up
            .recv_timeout(Duration::from_secs(5))
            .expect("looking up a volume's intake waited for another volume's check");
        drop(ticket);
        release.send(()).unwrap();
        pruning.await.unwrap();

        let held: Vec<u32> = intakes
            .volumes
            .lock()
            .unwrap()
            .keys()
            .map(|v| v.0)
            .collect();
        assert_eq!(held, vec![2]);
    }
}
