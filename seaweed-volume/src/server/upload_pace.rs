//! -uploadQueueTime: admit a client upload only while what the server holds
//! finishes in time, and remember which replicas reported being behind.
//!
//! Mirrors Go's `weed/server/volume_server_upload_pace.go`,
//! `weed/topology/replica_queue.go` and `weed/util/http/replica_state.go`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

/// How long a volume server watches finished uploads before it takes one
/// sample of its write rate. Go's uploadPaceWindow.
const UPLOAD_PACE_WINDOW: Duration = Duration::from_secs(2);

/// How much one busy window moves the rate: a quarter, so a few windows
/// follow a disk that slowed down and one odd window does not.
const UPLOAD_PACE_WEIGHT: f64 = 0.25;

/// Bound the Retry-After a time refusal suggests. A refusal on bytes always
/// suggests the minimum. Go's uploadRetryAfterMin and uploadRetryAfterMax.
pub const UPLOAD_RETRY_AFTER_MIN: Duration = Duration::from_secs(1);
const UPLOAD_RETRY_AFTER_MAX: Duration = Duration::from_secs(30);

/// Set by a volume server on its answer to a primary's replica forward to say
/// what state it is in: a list of states, each a name with parameters after
/// semicolons, as in RFC 8941. The one state so far is `behind;wait=2.350`: the
/// server is behind on writes for that many more seconds, because the uploads
/// it holds as it answers take longer than its -uploadQueueTime, or because it
/// refused the forward as they are over its -concurrentUploadLimitMB. The
/// primary refuses client writes for volumes replicated to that server until
/// the wait has passed since the answer came, instead of forwarding more than
/// the replica finishes in time. States and parameters a server does not know
/// are ignored, so later versions can add some, also with quoted values. Go's
/// ReplicaStateHeader.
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
    let wait = wait.clamp(UPLOAD_RETRY_AFTER_MIN, UPLOAD_RETRY_AFTER_MAX);
    wait.as_secs_f64().ceil() as u64
}

/// The header value of a replica that is behind by `wait`, written as seconds
/// with millisecond precision. Go's FormatReplicaBehind.
pub fn format_replica_behind(wait: Duration) -> String {
    format!("{};wait={:.3}", REPLICA_STATE_BEHIND, wait.as_secs_f64())
}

/// How long the replica that sent this header value is behind. A missing
/// value, other states, and a missing, malformed or zero wait are none, and a
/// wait above REPLICA_BEHIND_MAX counts as that much. Go's ParseReplicaBehind.
pub fn parse_replica_behind(value: &str) -> Duration {
    let mut behind = Duration::ZERO;
    for item in split_unquoted(value, b',') {
        let mut parts = split_unquoted(item, b';').into_iter().map(str::trim);
        if parts.next() != Some(REPLICA_STATE_BEHIND) {
            continue;
        }
        for wait in parts.filter_map(|param| param.strip_prefix("wait=")) {
            behind = behind.max(parse_replica_wait(wait));
        }
    }
    behind
}

/// Reads a wait in decimal seconds, zero when it is not one.
fn parse_replica_wait(value: &str) -> Duration {
    if !value.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
        return Duration::ZERO;
    }
    let Ok(seconds) = value.parse::<f64>() else {
        return Duration::ZERO;
    };
    if seconds >= REPLICA_BEHIND_MAX.as_secs_f64() {
        return REPLICA_BEHIND_MAX;
    }
    // Nanoseconds rounded the way Go's time.Duration(seconds * 1e9) does.
    Duration::from_nanos((seconds * 1e9) as u64)
}

/// Splits `value` at each `sep` outside a quoted string, in which a backslash
/// takes the next character as it is.
fn split_unquoted(value: &str, sep: u8) -> Vec<&str> {
    let mut parts = Vec::new();
    let (mut start, mut quoted, mut escaped) = (0, false, false);
    for (i, b) in value.bytes().enumerate() {
        match b {
            _ if escaped => escaped = false,
            b'"' => quoted = !quoted,
            b'\\' if quoted => escaped = true,
            _ if b == sep && !quoted => {
                parts.push(&value[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    parts.push(&value[start..]);
    parts
}

/// Per replica server (its location URL), until when that server is behind on
/// writes: it reported that it is (REPLICA_STATE_HEADER), or it let a forward
/// time out. A primary forwards every write it accepted, and a replica refuses
/// a forward only once it is over its byte limit, so without this a replica on
/// a slower disk than its primaries is sent more than it can write and every
/// write through it ends at the forward's deadline. With it, the primary
/// refuses new client writes for that replica's volumes, before appending
/// anything, until the replica has caught up. Process-wide like Go's
/// replicaQueues.
static REPLICA_QUEUES: LazyLock<Mutex<HashMap<String, ReplicaMark>>> =
    LazyLock::new(Default::default);

#[derive(Clone, Copy, Debug, PartialEq)]
struct ReplicaMark {
    until: Instant,
    /// A forward to the replica timed out. It counts as fully behind until it
    /// answers one. As nothing would be sent to it while its writes are
    /// refused, one write goes through as a probe at `until`.
    silent: bool,
    /// The id of the probe out to a silent replica. The other writes are
    /// refused until it ends, however long that takes.
    probe: Option<u64>,
}

impl ReplicaMark {
    fn silent(until: Instant, probe: Option<u64>) -> Self {
        Self {
            until,
            silent: true,
            probe,
        }
    }

    /// How much longer writes are refused. A probe can be out for longer than
    /// REPLICA_PROBE_INTERVAL, as a large write gets a longer bound.
    fn wait(&self, now: Instant) -> Duration {
        let wait = self.until.saturating_duration_since(now);
        match self.probe {
            Some(_) => wait.max(Duration::from_secs(1)),
            None => wait,
        }
    }
}

/// The one write let through to a silent replica. Dropped when the write is
/// over: if that ended without an answer or a timeout, as when the connection
/// failed, the replica is due another probe. Go's replicaProbe.
#[derive(Debug)]
pub struct ReplicaProbe {
    url: String,
    id: u64,
}

impl ReplicaProbe {
    pub fn url(&self) -> &str {
        &self.url
    }
}

impl Drop for ReplicaProbe {
    fn drop(&mut self) {
        let mut queues = REPLICA_QUEUES.lock().unwrap();
        if let Some(mark) = queues.get_mut(&self.url)
            && mark.probe == Some(self.id)
        {
            *mark = ReplicaMark::silent(Instant::now(), None);
        }
    }
}

/// How long writes to a silent replica are refused before one goes through as
/// a probe. Go's replicaProbeInterval.
pub const REPLICA_PROBE_INTERVAL: Duration = Duration::from_secs(30);

/// Records that the replica at `url` answered a forward at `received`, with
/// success or not, and reported being behind by `wait`, zero when it did not.
/// Any answer ends a silence. The replica measures when it answers, so the time
/// the forward spent on the way and in the replica's queue does not count
/// against the report. An earlier report that reaches further stays.
pub fn note_replica_answer(url: &str, received: Instant, wait: Duration) {
    let mut queues = REPLICA_QUEUES.lock().unwrap();
    if queues.get(url).is_some_and(|mark| mark.silent) {
        queues.remove(url);
    }
    if wait.is_zero() {
        return;
    }
    let mark = ReplicaMark {
        until: received + wait,
        silent: false,
        probe: None,
    };
    let known = queues.entry(url.to_string()).or_insert(mark);
    if mark.until > known.until {
        *known = mark;
    }
}

/// Records that a forward to the replica at `url` timed out. `probe` is set
/// when that forward was the probe; another one, sent before the replica was
/// marked, does not end a probe that is still out.
pub fn note_replica_silent(url: &str, now: Instant, probe: Option<&ReplicaProbe>) {
    let mut queues = REPLICA_QUEUES.lock().unwrap();
    let out = queues.get(url).and_then(|mark| mark.probe);
    if out.is_some() && out != probe.map(|p| p.id) {
        return;
    }
    let mark = ReplicaMark::silent(now + REPLICA_PROBE_INTERVAL, None);
    queues.insert(url.to_string(), mark);
}

/// Refuses a client write whose volume has a replica that is behind, with that
/// replica and how much longer it is. A write it admits is the probe of each of
/// those replicas that is silent and due one. Go's admitToReplicas.
pub fn admit_to_replicas<'a>(
    urls: impl Iterator<Item = &'a str> + Clone,
    now: Instant,
) -> Result<Vec<ReplicaProbe>, (&'a str, Duration)> {
    static NEXT_PROBE: AtomicU64 = AtomicU64::new(0);

    let mut queues = REPLICA_QUEUES.lock().unwrap();
    // All are checked before any probe is claimed, so that a write refused for
    // one replica does not use up another's.
    for url in urls.clone() {
        let Some(mark) = queues.get(url) else {
            continue;
        };
        let wait = mark.wait(now);
        if !wait.is_zero() {
            return Err((url, wait));
        }
        if !mark.silent {
            queues.remove(url);
        }
    }
    let mut probes = Vec::new();
    for url in urls {
        if let Some(mark) = queues.get_mut(url) {
            let id = NEXT_PROBE.fetch_add(1, Ordering::Relaxed);
            *mark = ReplicaMark::silent(now + REPLICA_PROBE_INTERVAL, Some(id));
            probes.push(ReplicaProbe {
                url: url.to_string(),
                id,
            });
        }
    }
    Ok(probes)
}

/// How long a write to a volume replicated to `url` is refused, zero when it is
/// admitted. It gives back the probe it was.
#[cfg(test)]
pub fn replica_wait(url: &str, now: Instant) -> Duration {
    let admitted = admit_to_replicas(std::iter::once(url), now);
    admitted.map_or_else(|(_, wait)| wait, |_| Duration::ZERO)
}

/// Forgets what is known about the replica at `url`.
#[cfg(test)]
pub fn forget_replica(url: &str) {
    REPLICA_QUEUES.lock().unwrap().remove(url);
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
            ("behind;wait=1000000000", REPLICA_BEHIND_MAX),
            ("behind;wait=1e9", Duration::ZERO),
            ("behind;wait=+Inf", Duration::ZERO),
            ("behind;wait=0x10", Duration::ZERO),
            (r#"failed;node="10.0.0.1:8080""#, Duration::ZERO),
            (
                r#"failed;node="10.0.0.1:8080", behind;wait=2.350"#,
                Duration::from_millis(2350),
            ),
            (
                r#"behind;wait=2.350,failed;node="10.0.0.1:8080""#,
                Duration::from_millis(2350),
            ),
            (r#"failed;node="a,behind;wait=9""#, Duration::ZERO),
            (r#"failed;node="a\",behind;wait=9""#, Duration::ZERO),
            (r#"behind;why="a;wait=9";wait=3"#, Duration::from_secs(3)),
            (
                r#"failed;node="unterminated, behind;wait=9"#,
                Duration::ZERO,
            ),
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
    fn note_replica_answer_keeps_the_later_report() {
        let url = "replica-queue-test:8080";
        let now = Instant::now();
        let s = Duration::from_secs;

        note_replica_answer(url, now, s(10));
        note_replica_answer(url, now, s(1));
        note_replica_answer(url, now, Duration::ZERO);
        assert_eq!(replica_wait(url, now), s(10), "the longer report is kept");
        note_replica_answer(url, now, s(20));
        assert_eq!(replica_wait(url, now), s(20));
        assert_eq!(replica_wait(url, now + s(21)), Duration::ZERO);
        let known = |url: &str| REPLICA_QUEUES.lock().unwrap().contains_key(url);
        assert!(!known(url), "an ended report is forgotten");
        note_replica_answer(url, now, Duration::ZERO);
        assert!(!known(url), "an answer that does not say behind");
    }

    /// Any answer ends a silence, a refusal too, unless it says the replica is
    /// behind: then it is behind for as long as it said.
    #[test]
    fn note_replica_answer_ends_a_silence() {
        let url = "replica-answer-test:8080";
        let now = Instant::now();
        note_replica_silent(url, now, None);
        note_replica_answer(url, now, Duration::from_secs(1));
        assert_eq!(replica_wait(url, now), Duration::from_secs(1));
        note_replica_silent(url, now, None);
        note_replica_answer(url, now, Duration::ZERO);
        assert!(!REPLICA_QUEUES.lock().unwrap().contains_key(url));
    }

    /// A silent replica is refused for the interval, then one write at a time
    /// is let through as a probe, until the replica answers.
    #[test]
    fn admit_to_replicas_lets_one_probe_through() {
        let url = "replica-probe-test:8080";
        let now = Instant::now();
        let admit = |at| admit_to_replicas(std::iter::once(url), at);
        assert!(admit(now).unwrap().is_empty(), "unmarked");

        note_replica_silent(url, now, None);
        assert_eq!(replica_wait(url, now), REPLICA_PROBE_INTERVAL);
        let due = now + REPLICA_PROBE_INTERVAL;
        assert!(replicas_behind(due), "a silent replica stays marked");
        let probe = admit(due).unwrap().pop().expect("the probe");
        assert_eq!(replica_wait(url, due), REPLICA_PROBE_INTERVAL);

        // A large write can be out for longer than the interval: still no other.
        let late = due + 2 * REPLICA_PROBE_INTERVAL;
        assert_eq!(replica_wait(url, late), Duration::from_secs(1));
        // Nor when a forward sent before the replica was marked times out.
        note_replica_silent(url, late, None);
        assert_eq!(replica_wait(url, late), Duration::from_secs(1));

        // The probe's own timeout starts the interval again.
        note_replica_silent(url, late, Some(&probe));
        drop(probe);
        assert_eq!(replica_wait(url, late), REPLICA_PROBE_INTERVAL);

        // One that ends without an answer or a timeout is due again.
        let late = late + REPLICA_PROBE_INTERVAL;
        drop(admit(late).unwrap());
        assert_eq!(admit(late).unwrap().len(), 1);

        note_replica_answer(url, late, Duration::ZERO);
        assert!(admit(late).unwrap().is_empty());
    }

    /// A write refused for one replica does not use up another's probe.
    #[test]
    fn admit_to_replicas_claims_no_probe_for_a_refused_write() {
        let (silent, behind) = ("replica-silent-test:8080", "replica-behind-test:8080");
        let now = Instant::now();
        let due = now + REPLICA_PROBE_INTERVAL;
        note_replica_silent(silent, now, None);
        note_replica_answer(behind, due, Duration::from_secs(1));
        let urls = [silent, behind];
        let admit = |at| admit_to_replicas(urls.into_iter(), at);

        assert_eq!(admit(due).unwrap_err(), (behind, Duration::from_secs(1)));
        assert_eq!(REPLICA_QUEUES.lock().unwrap()[silent].probe, None);
        let probes = admit(due + Duration::from_secs(1)).unwrap();
        assert_eq!(probes.len(), 1);
        assert_eq!(probes[0].url(), silent);
        drop(probes);
        forget_replica(silent);
    }
}
