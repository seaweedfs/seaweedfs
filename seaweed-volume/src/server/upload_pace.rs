//! -uploadQueueTime: admit a client upload only while what the server holds
//! finishes in time, and remember which replicas reported being behind.
//!
//! Mirrors Go's `weed/server/volume_server_upload_pace.go`,
//! `weed/topology/replica_queue.go` and `weed/util/http/upload_queue.go`.

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

/// How long a volume server watches finished uploads before it takes one
/// sample of its write rate. Go's uploadPaceWindow.
const UPLOAD_PACE_WINDOW: Duration = Duration::from_secs(2);

/// How much one busy window moves the rate: a quarter, so a few windows
/// follow a disk that slowed down and one odd window does not.
const UPLOAD_PACE_WEIGHT: f64 = 0.25;

/// Caps the Retry-After a time refusal suggests. Go's uploadRetryAfterMax.
const UPLOAD_RETRY_AFTER_MAX: Duration = Duration::from_secs(30);

/// Set by a volume server on its answer to a primary's replica forward to say
/// what state it is in, as a state name with parameters after semicolons. The
/// one state so far is `behind;wait=2.350`: the uploads the server holds as it
/// answers take longer than its -uploadQueueTime, by that many seconds. The
/// primary refuses client writes for volumes replicated to that server until
/// the wait has passed since the answer came, instead of forwarding more than
/// the replica finishes in time. States and parameters a server does not know
/// are ignored, so later versions can add some. Go's ReplicaStateHeader.
pub const REPLICA_STATE_HEADER: &str = "x-seaweed-replica-state";

const REPLICA_STATE_BEHIND: &str = "behind";

/// Bounds how long one answer stops a primary's writes: after it, the next
/// forward measures the replica again. Go's replicaBehindMax.
const REPLICA_BEHIND_MAX: Duration = Duration::from_secs(120);

/// Measures how fast a volume server finishes the uploads it holds and, from
/// that, how long the uploads it holds now will take (-uploadQueueTime).
///
/// The rate is sampled in windows where the server had a backlog all along: it
/// never ran out of uploads, and still held at least as much as the window
/// finished (`backlog_needed`). Such a window finished uploads as fast as the
/// server can, not as fast as clients happened to send. A window without a backlog proves only
/// that the server is at least that fast, so it counts when it raises the
/// rate: after a stall, admission keeps too little held for a backlog, and
/// without those windows the low rate would go on refusing uploads. Charges are
/// the unit on both sides (what is held and what was finished), so an upload of
/// unknown length counts the same in both.
///
/// The time the held uploads take is held / rate (Little's law). A server that
/// has not had a backlog yet has no rate and is not limited by time.
#[derive(Debug, Default)]
pub struct UploadPace {
    /// -uploadQueueTime; zero disables the time limit.
    target: Duration,
    window: Mutex<PaceWindow>,
}

#[derive(Debug, Default)]
struct PaceWindow {
    start: Option<Instant>,
    bytes: i64,
    /// The server held no upload at some point in the window.
    idle: bool,
    /// Bytes per second finished with a backlog; 0 until measured.
    rate: f64,
}

impl UploadPace {
    pub fn new(target: Duration) -> Self {
        Self {
            target,
            window: Mutex::default(),
        }
    }

    /// A pace that has already measured `rate` bytes per second.
    #[cfg(test)]
    pub(crate) fn measured(target: Duration, rate: f64) -> Self {
        let pace = Self::new(target);
        pace.window.lock().unwrap().rate = rate;
        pace
    }

    pub fn enabled(&self) -> bool {
        !self.target.is_zero()
    }

    pub fn target(&self) -> Duration {
        self.target
    }

    /// Records that an upload charged `charged` bytes ended, leaving
    /// `in_flight` bytes held.
    pub fn finished(&self, now: Instant, charged: i64, in_flight: i64) {
        if !self.enabled() {
            return;
        }
        let mut w = self.window.lock().unwrap();
        let start = *w.start.get_or_insert(now);
        w.bytes = w.bytes.saturating_add(charged);
        if in_flight <= 0 {
            w.idle = true;
        }
        let elapsed = now.saturating_duration_since(start);
        if elapsed < UPLOAD_PACE_WINDOW {
            return;
        }
        let sample = w.bytes as f64 / elapsed.as_secs_f64();
        let backlog = !w.idle && in_flight >= self.backlog_needed(w.bytes, elapsed);
        if backlog || (w.rate > 0.0 && sample > w.rate) {
            if w.rate == 0.0 {
                w.rate = sample;
            } else {
                w.rate += UPLOAD_PACE_WEIGHT * (sample - w.rate);
            }
            crate::metrics::UPLOAD_RATE_BYTES.set(w.rate);
        }
        w.start = Some(now);
        w.bytes = 0;
        w.idle = in_flight <= 0;
    }

    /// What the server must still hold at the end of a window of `elapsed`
    /// that finished `bytes` for the window to count as a backlog: `bytes`,
    /// or with a target shorter than the window what it finished in the
    /// target's time. Admission keeps about a target's worth held, so a
    /// target shorter than the window could never hold a whole window's
    /// worth, and a disk that slowed down would never be measured again.
    /// Go's uploadPace.backlogNeeded.
    fn backlog_needed(&self, bytes: i64, elapsed: Duration) -> i64 {
        if self.target >= elapsed {
            return bytes;
        }
        (bytes as f64 * self.target.as_secs_f64() / elapsed.as_secs_f64()) as i64
    }

    /// How long the server takes to finish `held` bytes at its measured rate,
    /// zero while it has no rate.
    pub fn queue_time(&self, held: i64) -> Duration {
        if !self.enabled() || held <= 0 {
            return Duration::ZERO;
        }
        let rate = self.window.lock().unwrap().rate;
        if rate <= 0.0 {
            return Duration::ZERO;
        }
        // Nanoseconds as Go's time.Duration(seconds * 1e9) has them; the cast
        // saturates where Go caps at its largest duration.
        Duration::from_nanos((held as f64 / rate * 1e9) as u64)
    }

    /// Whether a client upload of `charged` bytes, joining `in_flight` held
    /// bytes, finishes within the target. An idle server admits anything, as
    /// the byte limit does.
    pub fn admits(&self, in_flight: i64, charged: i64) -> bool {
        if !self.enabled() || in_flight <= 0 {
            return true;
        }
        self.queue_time(in_flight.saturating_add(charged)) <= self.target
    }

    /// How far beyond the target `held` bytes take, zero within it.
    pub fn excess(&self, held: i64) -> Duration {
        if !self.enabled() {
            return Duration::ZERO;
        }
        self.queue_time(held).saturating_sub(self.target)
    }

    /// Sets the queue-time gauge for `held` bytes; nothing when disabled.
    pub fn record_queue(&self, held: i64) {
        if self.enabled() {
            crate::metrics::UPLOAD_QUEUE_SECONDS.set(self.queue_time(held).as_secs_f64());
        }
    }
}

/// The Retry-After for a wait: whole seconds rounded up, at least 1 and at
/// most UPLOAD_RETRY_AFTER_MAX. Go's retryAfterSeconds.
pub fn retry_after_seconds(wait: Duration) -> u64 {
    let wait = wait.clamp(Duration::from_secs(1), UPLOAD_RETRY_AFTER_MAX);
    wait.as_secs_f64().ceil() as u64
}

/// The header value of a replica that is behind by `wait`, written as seconds
/// with millisecond precision. Go's FormatReplicaBehind.
pub fn format_replica_behind(wait: Duration) -> String {
    format!("{};wait={:.3}", REPLICA_STATE_BEHIND, wait.as_secs_f64())
}

/// How long the replica that sent this header value is behind. A missing
/// value, another state, and a missing, malformed or non-positive wait are
/// none, and a wait above REPLICA_BEHIND_MAX counts as that much. Go's
/// ParseReplicaBehind.
pub fn parse_replica_behind(value: &str) -> Duration {
    let mut parts = value.split(';').map(str::trim);
    if parts.next() != Some(REPLICA_STATE_BEHIND) {
        return Duration::ZERO;
    }
    let seconds = match parts
        .find_map(|param| param.strip_prefix("wait="))
        .map(str::parse::<f64>)
    {
        Some(Ok(seconds)) if seconds > 0.0 => seconds,
        _ => return Duration::ZERO,
    };
    if seconds >= REPLICA_BEHIND_MAX.as_secs_f64() {
        return REPLICA_BEHIND_MAX;
    }
    // Nanoseconds rounded the way Go's time.Duration(seconds * 1e9) does.
    Duration::from_nanos((seconds * 1e9) as u64)
}

/// Per replica server (its location URL), until when that server is behind on
/// writes: it reported holding more uploads than it finishes within its
/// -uploadQueueTime, or it let a forward time out. A primary forwards every
/// write it accepted, and a replica refuses a forward only once it is over its
/// byte limit, so without this a replica on a slower disk than its primaries is
/// sent more than it can write and every write through it ends at the forward's
/// deadline. With it, the primary refuses new client writes for that replica's
/// volumes, before appending anything, until the replica has caught up.
/// Process-wide like Go's replicaQueues.
static REPLICA_QUEUES: LazyLock<Mutex<HashMap<String, ReplicaMark>>> =
    LazyLock::new(Default::default);

#[derive(Clone, Copy, Debug)]
struct ReplicaMark {
    until: Instant,
    /// A forward to the replica timed out. It counts as fully behind until it
    /// answers one. As nothing would be sent to it while its writes are
    /// refused, one write goes through as a probe at `until`.
    silent: bool,
}

/// How long writes to a silent replica are refused before one goes through as
/// a probe. Go's replicaProbeInterval.
pub const REPLICA_PROBE_INTERVAL: Duration = Duration::from_secs(30);

/// Records that the replica at `url`, in an answer received at `received`,
/// reported being `excess` beyond its target: it is behind until received +
/// excess. The replica measures when it answers, so the time the forward spent
/// on the way and in the replica's queue does not count against the report. An
/// earlier, later-reaching report does not shorten a later one.
pub fn note_replica_queue(url: &str, received: Instant, excess: Duration) {
    if excess.is_zero() {
        return;
    }
    let mark = ReplicaMark {
        until: received + excess,
        silent: false,
    };
    let mut queues = REPLICA_QUEUES.lock().unwrap();
    let known = queues.entry(url.to_string()).or_insert(mark);
    if mark.until > known.until {
        *known = mark;
    }
}

/// Records that a forward to the replica at `url` timed out.
pub fn note_replica_silent(url: &str, now: Instant) {
    let mark = ReplicaMark {
        until: now + REPLICA_PROBE_INTERVAL,
        silent: true,
    };
    REPLICA_QUEUES.lock().unwrap().insert(url.to_string(), mark);
}

/// Records that the replica at `url` answered a forward, with success or not:
/// it is no longer silent.
pub fn note_replica_answer(url: &str) {
    let mut queues = REPLICA_QUEUES.lock().unwrap();
    if queues.get(url).is_some_and(|mark| mark.silent) {
        queues.remove(url);
    }
}

/// How much longer the replica at `url` is behind, zero when it is not, or
/// when a silent one is due a probe. An ended report is forgotten.
pub fn replica_queue_wait(url: &str, now: Instant) -> Duration {
    let mut queues = REPLICA_QUEUES.lock().unwrap();
    let Some(mark) = queues.get(url).copied() else {
        return Duration::ZERO;
    };
    let wait = mark.until.saturating_duration_since(now);
    if wait.is_zero() && !mark.silent {
        queues.remove(url);
    }
    wait
}

/// Called for a write about to be forwarded to the replica at `url`. When that
/// replica is silent and due a probe, the first caller gets zero and is the
/// probe, and the others get the wait until the next one.
pub fn claim_replica_probe(url: &str, now: Instant) -> Duration {
    let mut queues = REPLICA_QUEUES.lock().unwrap();
    let Some(mark) = queues.get_mut(url).filter(|mark| mark.silent) else {
        return Duration::ZERO;
    };
    let wait = mark.until.saturating_duration_since(now);
    if wait.is_zero() {
        mark.until = now + REPLICA_PROBE_INTERVAL;
    }
    wait
}

/// Whether any replica is behind now, or silent. Ended reports are forgotten.
pub fn replicas_behind(now: Instant) -> bool {
    let mut queues = REPLICA_QUEUES.lock().unwrap();
    queues.retain(|_, mark| mark.silent || mark.until > now);
    !queues.is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A window yields a rate only when the server had a backlog all along: it
    /// never ran empty and still held at least what the window finished.
    #[test]
    fn upload_pace_measures_only_windows_with_a_backlog() {
        let t0 = Instant::now();
        let s = Duration::from_secs;
        for (name, finishes, want_rate) in [
            (
                "backlog all along",
                vec![(s(0), 100, 900), (s(1), 100, 800), (s(2), 200, 700)],
                // 400 bytes over 2 s.
                200.0,
            ),
            (
                "ran empty once",
                vec![(s(0), 100, 900), (s(1), 100, 0), (s(2), 200, 700)],
                0.0,
            ),
            (
                "held less than the window finished",
                vec![(s(0), 100, 50), (s(1), 100, 50), (s(2), 200, 50)],
                0.0,
            ),
            (
                "window not over yet",
                vec![(s(0), 100, 900), (s(1), 100, 800)],
                0.0,
            ),
        ] {
            let pace = UploadPace::new(s(10));
            for (at, charged, in_flight) in finishes {
                pace.finished(t0 + at, charged, in_flight);
            }
            let rate = pace.window.lock().unwrap().rate;
            assert!((rate - want_rate).abs() < 0.001, "{name}: rate {rate}");
        }
    }

    /// After a stall the low rate keeps too little held for a backlog. Windows
    /// that finish more than the rate says still raise it, and slower ones
    /// without a backlog do not lower it.
    #[test]
    fn upload_pace_recovers_after_a_stall_without_a_backlog() {
        let t0 = Instant::now();
        let s = Duration::from_secs;
        let pace = UploadPace::new(s(10));
        let rate = |pace: &UploadPace| pace.window.lock().unwrap().rate;
        pace.finished(t0, 0, 1000);
        pace.finished(t0 + s(2), 20, 1000); // 10 B/s
        assert!((rate(&pace) - 10.0).abs() < 0.001, "{}", rate(&pace));
        assert!(!pace.admits(50, 100));
        for i in 2..12 {
            pace.finished(t0 + s(2 * i), 400, 0); // 200 B/s, ran empty
        }
        let recovered = rate(&pace);
        assert!((recovered - 200.0).abs() < 15.0, "{recovered}");
        assert!(pace.admits(50, 100));
        pace.finished(t0 + s(24), 20, 0);
        assert_eq!(rate(&pace), recovered);
    }

    /// With a target shorter than the window, admission keeps less held than
    /// a window finishes. A window still counts when the server held at least
    /// what it finished in the target's time, so a disk that slowed down is
    /// followed.
    #[test]
    fn upload_pace_follows_a_slower_disk_with_a_short_target() {
        let t0 = Instant::now();
        let s = Duration::from_secs;
        // 16 bytes in 2 s is 8 B/s; the window must end holding 8, what it
        // finished in the 1 s target. The 10 held is what admission keeps at
        // the 10 B/s measured before.
        for (name, held, want_rate) in [
            ("held a target's worth", 10, 9.5),
            ("held less than a target's worth", 7, 10.0),
        ] {
            let pace = UploadPace::measured(s(1), 10.0);
            pace.finished(t0, 0, held);
            pace.finished(t0 + s(1), 8, held);
            pace.finished(t0 + s(2), 8, held);
            let rate = pace.window.lock().unwrap().rate;
            assert!((rate - want_rate).abs() < 0.001, "{name}: rate {rate}");
        }
    }

    /// Later windows move the rate a quarter of the way to what they
    /// measured, so a disk that slowed down is followed within a few windows.
    #[test]
    fn upload_pace_follows_a_slower_disk() {
        let t0 = Instant::now();
        let pace = UploadPace::new(Duration::from_secs(10));
        let rate = |pace: &UploadPace| pace.window.lock().unwrap().rate;
        pace.finished(t0, 0, 1000);
        pace.finished(t0 + Duration::from_secs(2), 400, 1000); // 200 B/s
        assert!((rate(&pace) - 200.0).abs() < 0.001, "{}", rate(&pace));
        pace.finished(t0 + Duration::from_secs(4), 200, 1000); // 100 B/s
        assert!((rate(&pace) - 175.0).abs() < 0.001, "{}", rate(&pace));
        for i in 3..20 {
            pace.finished(t0 + Duration::from_secs(2 * i), 200, 1000);
        }
        assert!((rate(&pace) - 100.0).abs() < 1.0, "{}", rate(&pace));
    }

    fn paced(rate: f64) -> UploadPace {
        UploadPace::measured(Duration::from_secs(10), rate)
    }

    #[test]
    fn upload_pace_times() {
        let pace = paced(100.0);
        assert_eq!(pace.queue_time(600), Duration::from_secs(6));
        assert!(pace.admits(500, 500), "10 s is within the target");
        assert!(!pace.admits(500, 501));
        assert!(pace.admits(0, 1 << 40), "an idle server admits anything");
        assert_eq!(pace.excess(1000), Duration::ZERO);
        assert_eq!(pace.excess(1250), Duration::from_millis(2500));
        assert_eq!(retry_after_seconds(pace.excess(1200 + 50)), 3);
        assert_eq!(
            paced(1e-300).queue_time(i64::MAX),
            Duration::from_nanos(u64::MAX)
        );

        let unmeasured = UploadPace::new(Duration::from_secs(10));
        assert!(
            unmeasured.admits(1 << 40, 1 << 40),
            "no rate yet: no time limit"
        );
        assert_eq!(unmeasured.excess(1 << 40), Duration::ZERO);

        let off = UploadPace::default();
        assert!(!off.enabled());
        assert!(off.admits(1 << 40, 1 << 40));
        off.finished(Instant::now(), 1, 1);
        assert!(off.window.lock().unwrap().start.is_none());
    }

    #[test]
    fn retry_after_seconds_is_whole_and_bounded() {
        for (wait, want) in [
            (Duration::ZERO, 1),
            (Duration::from_millis(300), 1),
            (Duration::from_millis(1200), 2),
            (Duration::from_secs(7), 7),
            (Duration::from_secs(600), 30),
        ] {
            assert_eq!(retry_after_seconds(wait), want, "wait {wait:?}");
        }
    }

    #[test]
    fn parse_replica_behind_matches_go() {
        for (value, want) in [
            ("", Duration::ZERO),
            ("behind", Duration::ZERO),
            ("behind;wait", Duration::ZERO),
            ("behind;wait=", Duration::ZERO),
            ("behind;wait=soon", Duration::ZERO),
            ("behind;wait=-1", Duration::ZERO),
            ("behind;wait=0", Duration::ZERO),
            ("behind;wait=NaN", Duration::ZERO),
            ("1.500", Duration::ZERO),
            ("failed", Duration::ZERO),
            ("failed;wait=3", Duration::ZERO),
            ("behindhand;wait=3", Duration::ZERO),
            ("behind;await=3", Duration::ZERO),
            ("behind;wait=1.500", Duration::from_millis(1500)),
            ("behind; wait=1.500", Duration::from_millis(1500)),
            ("behind;disk=/data1;wait=2.350", Duration::from_millis(2350)),
            (
                "behind;wait=2.350;later;other=xx",
                Duration::from_millis(2350),
            ),
            ("behind;wait=119.999", Duration::from_millis(119_999)),
            ("behind;wait=1e9", REPLICA_BEHIND_MAX),
            ("behind;wait=+Inf", REPLICA_BEHIND_MAX),
        ] {
            assert_eq!(parse_replica_behind(value), want, "{value:?}");
        }
    }

    #[test]
    fn replica_behind_round_trip() {
        for d in [
            Duration::from_millis(1),
            Duration::from_millis(2500),
            Duration::from_secs(90),
        ] {
            assert_eq!(parse_replica_behind(&format_replica_behind(d)), d);
        }
        assert_eq!(
            format_replica_behind(Duration::from_millis(2350)),
            "behind;wait=2.350"
        );
    }

    #[test]
    fn note_replica_queue_keeps_the_later_report() {
        let url = "replica-queue-test:8080";
        let now = Instant::now();

        note_replica_queue(url, now, Duration::from_secs(10));
        note_replica_queue(url, now, Duration::from_secs(1));
        assert_eq!(
            replica_queue_wait(url, now),
            Duration::from_secs(10),
            "the longer report is kept"
        );
        note_replica_queue(url, now, Duration::from_secs(20));
        assert_eq!(replica_queue_wait(url, now), Duration::from_secs(20));
        note_replica_queue("replica-queue-other:8080", now, Duration::ZERO);
        assert_eq!(
            replica_queue_wait("replica-queue-other:8080", now),
            Duration::ZERO,
            "a report within the target is not recorded"
        );
        assert_eq!(
            replica_queue_wait(url, now + Duration::from_secs(21)),
            Duration::ZERO
        );
        assert!(
            !REPLICA_QUEUES.lock().unwrap().contains_key(url),
            "an ended report is forgotten"
        );
    }

    /// A silent replica is refused for the interval, then one write is let
    /// through as a probe, until the replica answers.
    #[test]
    fn claim_replica_probe_lets_one_write_through() {
        let url = "replica-probe-test:8080";
        let now = Instant::now();
        assert_eq!(claim_replica_probe(url, now), Duration::ZERO, "unmarked");

        note_replica_silent(url, now);
        assert_eq!(replica_queue_wait(url, now), REPLICA_PROBE_INTERVAL);
        let due = now + REPLICA_PROBE_INTERVAL;
        assert_eq!(replica_queue_wait(url, due), Duration::ZERO);
        assert!(replicas_behind(due), "a silent replica stays marked");
        assert_eq!(claim_replica_probe(url, due), Duration::ZERO, "the probe");
        assert_eq!(claim_replica_probe(url, due), REPLICA_PROBE_INTERVAL);

        note_replica_answer(url);
        assert_eq!(replica_queue_wait(url, due), Duration::ZERO);
        assert_eq!(claim_replica_probe(url, due), Duration::ZERO);

        note_replica_queue(url, now, Duration::from_secs(10));
        note_replica_answer(url);
        assert_eq!(
            replica_queue_wait(url, now),
            Duration::from_secs(10),
            "an answer does not end a report"
        );
        REPLICA_QUEUES.lock().unwrap().remove(url);
    }
}
