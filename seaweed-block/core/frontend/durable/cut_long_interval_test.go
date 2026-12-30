package durable

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/hostlimit"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// Loss windows of an hour and a day (T = --chunk-capture-interval): a long T
// is kept over starts and failures. All on simulated time.

const day = 24 * time.Hour

// windowLayer is a volume with unsaved writes. Each attempt calls result, which
// says what it sent and how it ended; a success moves CutSeq.
type windowLayer struct {
	storage.ChunkLayer
	result       func(n int) (sent uint64, err error)
	commandAfter time.Duration

	mu    sync.Mutex
	stats storage.ChunkLayerStats
	times []time.Time
}

func (l *windowLayer) Fenced() bool { return false }
func (l *windowLayer) Stats() storage.ChunkLayerStats {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.stats
}
func (l *windowLayer) Cut(context.Context) (storage.ChunkCutResult, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.times = append(l.times, time.Now())
	sent, err := l.result(len(l.times))
	l.stats.PutsIssued += sent
	if err == nil {
		l.stats.CutSeq++
	}
	return storage.ChunkCutResult{}, err
}

// command is a checkpoint that the operator asked for.
func (l *windowLayer) command() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.stats.CutSeq++
}

// waits are the times between the attempts, to the second.
func (l *windowLayer) waits() []time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	var w []time.Duration
	for i := 1; i < len(l.times); i++ {
		w = append(w, l.times[i].Sub(l.times[i-1]).Round(time.Second))
	}
	return w
}

func (l *windowLayer) attempts() []time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]time.Time(nil), l.times...)
}

func succeeds(int) (uint64, error) { return 1, nil }

func windowPolicy(T time.Duration) cutPolicy {
	return cutPolicy{interval: T, minSpacing: chunkCutMinSpacing, backoffMin: chunkCutBackoffMin, backoffMax: chunkCutBackoffMax}
}

// runCutLoop runs a volume's cut loop for d, as one process would, and returns
// when it has ended. attempted may be nil.
func runCutLoop(t *testing.T, volume string, T time.Duration, l *windowLayer, d time.Duration, attempted func(*DurableProvider)) *DurableProvider {
	t.Helper()
	p := &DurableProvider{cfg: ProviderConfig{ChunkCaptureInterval: T, ChunkStagger: true}}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go p.chunkLoop(ctx, volume, l, done, nil, func(storage.ChunkLayerStats, storage.ChunkLayerStats, error) {
		if attempted != nil {
			attempted(p)
		}
	})
	defer func() { cancel(); <-done }()
	bubbleTimePasses(t, "the cut loop's run", d)
	synctest.Wait()
	return p
}

// replayDue is when s is due next: the first second at which pol says so, or
// zero if there is none until the end.
func replayDue(pol cutPolicy, s cutSchedule, from, end time.Time, level bool) time.Time {
	for now := from; !now.After(end); now = now.Add(time.Second) {
		if _, ok := pol.due(s, now, false, level); ok {
			return now
		}
	}
	return time.Time{}
}

// T = 0 has no timer, and with a distance a failure after sending waits 5
// minutes each time.
func TestCutWindowNoTimer(t *testing.T) {
	for _, stagger := range []bool{false, true} {
		pol := windowPolicy(0)
		s := initialCutSchedule("v1", 0, t0, stagger, 0)
		if due := replayDue(pol, s, t0, at(2*day), false); !due.IsZero() {
			t.Fatalf("T = 0 and no distance: an automatic checkpoint is due at %s", due.Sub(t0))
		}
		pol.distance = 1
		now := replayDue(pol, s, t0, at(day), true)
		if !now.Equal(t0) {
			t.Fatalf("T = 0 with a distance reached: due at %s; want at once", now.Sub(t0))
		}
		for i := 0; i < 8; i++ {
			s = pol.afterStaging(s, now, now, storage.ErrCutUpload, 0, 1)
			next := replayDue(pol, s, now, now.Add(day), true)
			if next.Sub(now) != 5*time.Minute {
				t.Fatalf("T = 0, failure %d after sending: next due after %s; want 5m", i+1, next.Sub(now))
			}
			now = next
		}
	}
}

// The first checkpoint after a start is due within 5 minutes, however long T:
// a start does not know how old the last checkpoint is.
func TestCutWindowAStartIsDueWithinMinutes(t *testing.T) {
	for i := 0; i < 300; i++ {
		volume := fmt.Sprintf("volume-%d", i)
		s := initialCutSchedule(volume, day, t0, true, 0)
		if due := replayDue(windowPolicy(day), s, t0, at(2*day), false); due.Sub(t0) > 5*time.Minute {
			t.Fatalf("%s, T = 24 h: the first checkpoint is due %s after the start; want within 5m", volume, due.Sub(t0))
		}
	}
	synctest.Test(t, func(t *testing.T) {
		l := &windowLayer{result: succeeds}
		runCutLoop(t, "volume-0", day, l, 5*time.Minute+10*time.Second, nil)
		if len(l.attempts()) != 1 {
			t.Fatalf("T = 24 h: %d checkpoints within 5 min 10 s of the start of the loop; want 1", len(l.attempts()))
		}
	})
}

func TestCutWindowAStartWithoutStagger(t *testing.T) {
	for _, c := range []struct{ T, want time.Duration }{
		{time.Minute, time.Minute}, {5 * time.Minute, 5 * time.Minute}, {time.Hour, 5 * time.Minute}, {day, 5 * time.Minute},
	} {
		s := initialCutSchedule("v1", c.T, t0, false, 0)
		if due := replayDue(windowPolicy(c.T), s, t0, at(2*day), false); due.Sub(t0) != c.want {
			t.Fatalf("T = %s without stagger: the first checkpoint is due %s after the start; want %s", c.T, due.Sub(t0), c.want)
		}
	}
}

// Restarts more often than T do not leave a volume without a checkpoint.
func TestCutWindowEveryRunBetweenRestartsIsDue(t *testing.T) {
	for i := 0; i < 300; i++ {
		volume := fmt.Sprintf("volume-%d", i)
		for run := 0; run < 10; run++ {
			start := at(time.Duration(run) * 30 * time.Minute)
			s := initialCutSchedule(volume, time.Hour, start, true, 0)
			if replayDue(windowPolicy(time.Hour), s, start, start.Add(30*time.Minute), false).IsZero() {
				t.Fatalf("%s, T = 1 h, a restart every 30 min: nothing is due in run %d", volume, run+1)
			}
		}
	}
}

var growingWaits = []time.Duration{10 * time.Minute, 20 * time.Minute, 40 * time.Minute, time.Hour, time.Hour}

// failedWaits requires that the failed attempts of the volume come 10, 20, 40,
// 60 and 60 minutes after the one before, in the policy and in the loop, and that the hold which
// the other loop reads is set only if objects were sent.
func failedWaits(t *testing.T, sent uint64, cause error) {
	t.Helper()
	pol, now := windowPolicy(day), at(time.Second)
	s := cutSchedule{lastSuccess: t0.Add(-day)}
	for i := range growingWaits {
		s = pol.afterStaging(s, now, now, cause, 0, sent)
		next := replayDue(pol, s, now, now.Add(2*day), false)
		if want := growingWaits[i]; next.Sub(now) != want {
			t.Fatalf("T = 24 h, attempt %d ended with %q, %d sent: next due after %s; want %s", i+1, cause, sent, next.Sub(now), want)
		}
		now = next
	}
	synctest.Test(t, func(t *testing.T) {
		l := &windowLayer{result: func(int) (uint64, error) { return sent, cause }}
		p := runCutLoop(t, "v1", day, l, 3*time.Hour+30*time.Minute, nil)
		if w := l.waits(); fmt.Sprint(w) != fmt.Sprint(growingWaits) {
			t.Fatalf("T = 24 h, the loop's attempts end with %q, %d sent: they are %v apart; want %v", cause, sent, w, growingWaits)
		}
		held, last := p.sendsHeldUntil("v1"), l.attempts()[len(growingWaits)]
		if sent > 0 && !held.Equal(last.Add(time.Hour)) || sent == 0 && !held.IsZero() {
			t.Fatalf("%q, %d sent: the volume's sends are held until %v, the last attempt was at %v; want an hour after it, or no hold when nothing was sent", cause, sent, held, last)
		}
		if len(p.sendHold) > 1 {
			t.Fatalf("%d holds for one volume", len(p.sendHold))
		}
	})
}

// A failed save keeps nothing of what it sent, so the waits grow: 10, 20, 40,
// 60 and 60 minutes, and after a success the first one is 10 again.
func TestCutWindowTheWaitsAfterFailedSendsGrow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := &windowLayer{result: func(n int) (uint64, error) {
			if n == 7 {
				return 1, nil
			}
			return 1, storage.ErrCutUpload
		}}
		runCutLoop(t, "v1", day, l, 30*time.Hour, nil)
		w := l.waits()
		if want := "[10m0s 20m0s 40m0s 1h0m0s 1h0m0s 1h0m0s 24h0m0s 10m0s"; len(w) < 8 || fmt.Sprint(w[:8]) != want+"]" {
			t.Fatalf("T = 24 h, attempt 7 succeeds: the attempts are %v apart; want %s]", w, want)
		}
	})
}

// A wait is never longer than T.
func TestCutWindowTheWaitsAreNoLongerThanT(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := &windowLayer{result: func(int) (uint64, error) { return 1, storage.ErrCutUpload }}
		runCutLoop(t, "v1", 15*time.Minute, l, 80*time.Minute, nil)
		if w := l.waits(); len(w) < 4 || fmt.Sprint(w[:4]) != "[10m0s 15m0s 15m0s 15m0s]" {
			t.Fatalf("T = 15 min: the attempts are %v apart; want 10m, then 15m each", w)
		}
	})
}

// The timer and the scheduled snapshots of one volume are both due and the
// store refuses: no more tries than of one of them alone, one count for both,
// and a success of either ends it.
func TestCutWindowBothLoopsShareTheWaits(t *testing.T) {
	for _, c := range []struct {
		name    string
		success int // this try succeeds (0: none)
		least   []time.Duration
	}{
		{"3 hours", 0, []time.Duration{10 * time.Minute, 20 * time.Minute, 40 * time.Minute, time.Hour}},
		{"the fourth succeeds", 4, []time.Duration{10 * time.Minute, 20 * time.Minute, 40 * time.Minute, 0, 10 * time.Minute, 20 * time.Minute, 40 * time.Minute}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				l := &windowLayer{result: func(n int) (uint64, error) {
					if n == c.success {
						return 1, nil
					}
					return 1, storage.ErrCutUpload
				}}
				p := &DurableProvider{cfg: ProviderConfig{ChunkCaptureInterval: day}}
				bySnapshot := 0
				p.cfg.ChunkScheduledSnapshot = func(ctx context.Context, _ string, _ time.Time, _ func(context.Context) (storage.ChunkHead, error)) error {
					bySnapshot++
					_, err := l.Cut(ctx)
					return err
				}
				ctx, cancel := context.WithCancel(context.Background())
				cutDone, snapDone := make(chan struct{}), make(chan struct{})
				slot := &snapshotSlot{s: newSnapshotSchedule("v1", time.Minute, time.Now())}
				slot.s.next = time.Now()
				go p.chunkLoop(ctx, "v1", l, cutDone, nil, nil)
				go func() {
					defer close(snapDone)
					p.chunkSnapshotLoop(ctx, "v1", l, func() bool { return true }, slot, nil)
				}()
				bubbleTimePasses(t, "the two loops", 3*time.Hour+5*time.Minute)
				cancel()
				<-cutDone
				<-snapDone
				w := l.waits()
				ok := len(w) >= len(c.least) && (c.success != 0 || len(w) == len(c.least))
				for i, least := range c.least {
					ok = ok && w[i] >= least && w[i] < least+2*time.Minute
				}
				if !ok || bySnapshot == 0 {
					t.Fatalf("the tries of the two loops (%d by the snapshots) are %v apart; want %v and less than 2 min more", bySnapshot, w, c.least)
				}
			})
		})
	}
}

func TestCutWindowAFailureAfterSending(t *testing.T) {
	failedWaits(t, 512, errors.Join(storage.ErrCutUpload, storage.ErrChunkRemoteUnavailable))
}

func TestCutWindowNoLocalRoom(t *testing.T) { failedWaits(t, 0, localRoomErr()) }

func TestCutWindowNoLocalRoomAfterSending(t *testing.T) { failedWaits(t, 512, localRoomErr()) }

func TestCutWindowAYieldAfterSending(t *testing.T) { failedWaits(t, 512, storage.ErrCutYielded) }

// The scheduled snapshot fails after sending: the volume tries again an hour
// later, and neither loop sends in between.
func TestCutWindowASnapshotFailureHoldsBothLoops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := &windowLayer{result: func(int) (uint64, error) { return 1, storage.ErrCutUpload }}
		p := &DurableProvider{cfg: ProviderConfig{ChunkCaptureInterval: day, ChunkStagger: true}}
		snapshots := 0
		p.cfg.ChunkScheduledSnapshot = func(ctx context.Context, _ string, _ time.Time, _ func(context.Context) (storage.ChunkHead, error)) error {
			snapshots++
			_, err := l.Cut(ctx)
			return err
		}
		ctx, cancel := context.WithCancel(context.Background())
		cutDone, snapDone := make(chan struct{}), make(chan struct{})
		slot := &snapshotSlot{s: newSnapshotSchedule("v1", day, time.Now())}
		slot.s.next = time.Now()
		go func() {
			defer close(snapDone)
			p.chunkSnapshotLoop(ctx, "v1", l, func() bool { return true }, slot, nil)
		}()
		synctest.Wait() // the snapshot is the first attempt
		go p.chunkLoop(ctx, "v1", l, cutDone, nil, nil)
		bubbleTimePasses(t, "the two loops' run", 3*time.Hour+30*time.Minute)
		synctest.Wait()
		cancel()
		<-cutDone
		<-snapDone
		if w := l.waits(); snapshots == 0 || fmt.Sprint(w) != fmt.Sprint(growingWaits) {
			t.Fatalf("T = 24 h, both loops fail after sending (%d by the snapshot): the volume's attempts are %v apart; want %v", snapshots, w, growingWaits)
		}
	})
}

// A checkpoint by command commits before, during or after the report of an
// automatic attempt that failed or gave its slot away: the next one is due T
// after the command, and the hold on sends stays as it was.
func TestCutWindowACommandRestartsTheTimerAndKeepsTheHold(t *testing.T) {
	for _, cause := range []error{storage.ErrCutUpload, storage.ErrCutYielded} {
		for _, when := range []string{"before the report", "during the report", "5 minutes after"} {
			t.Run(fmt.Sprintf("%v, %s", cause, when), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					var failed, commit time.Time
					l := &windowLayer{}
					l.result = func(n int) (uint64, error) {
						if n > 1 {
							return 1, nil
						}
						failed = time.Now()
						if when == "before the report" {
							commit = time.Now()
							l.stats.CutSeq++
						}
						return 1, cause
					}
					if when == "5 minutes after" {
						l.commandAfter = 5 * time.Minute
					}
					// Until the first attempt, then T and the command's delay.
					first := time.Until(initialCutSchedule("v1", day, time.Now(), true, 0).firstDue)
					p := runCutLoop(t, "v1", day, l, first+day+20*time.Minute, func(*DurableProvider) {
						switch {
						case len(l.attempts()) > 1:
						case when == "during the report":
							commit = time.Now()
							l.command()
						case when == "5 minutes after":
							commit = time.Now().Add(l.commandAfter)
							time.AfterFunc(l.commandAfter, l.command)
						}
					})
					a := l.attempts()
					if len(a) != 2 || a[1].Sub(commit).Round(time.Second) != day {
						t.Fatalf("attempts at %v, the command committed at %v; want the second attempt T after it", a, commit)
					}
					if held := p.sendsHeldUntil("v1"); held.Before(failed.Add(firstFailedSendWait)) || held.After(failed.Add(day)) {
						t.Fatalf("the sends are held until %v; the attempt failed at %v", held, failed)
					}
				})
			})
		}
	}
}

// 300 daily volumes start together and share 4 slots, 10 minutes for each
// checkpoint: each is admitted in the order of its due time, and none twice
// before all others had their turn. The queue is replayed as the host's
// tickets order it (the earliest due first).
func TestCutWindowACommonStartIsServedInDueOrder(t *testing.T) {
	const volumes, slots, rounds = 300, 4, 2
	pol := windowPolicy(day)
	type volume struct {
		s      cutSchedule
		start  time.Time // of the running checkpoint
		rounds int
	}
	dueAt := func(v *volume) time.Time {
		if !v.s.firstDue.IsZero() {
			return v.s.firstDue
		}
		return v.s.lastSuccess.Add(pol.interval)
	}
	vs, seq := make([]*volume, volumes), uint64(0)
	for i := range vs {
		vs[i] = &volume{s: initialCutSchedule(fmt.Sprintf("volume-%d", i), day, t0, true, 0)}
	}
	var worst [rounds]time.Duration
	var last [rounds]time.Time
	running, left := 0, volumes*rounds
	for now := t0; left > 0; now = now.Add(time.Second) {
		if now.After(at(4 * day)) {
			t.Fatalf("%d checkpoints are missing after 4 days", left)
		}
		for _, v := range vs {
			if !v.start.IsZero() && !now.Before(v.start.Add(10*time.Minute)) {
				seq++
				v.s = pol.after(v.s, v.start, now, nil, seq)
				v.start, v.rounds = time.Time{}, v.rounds+1
				running, left = running-1, left-1
			}
		}
		for running < slots {
			var head *volume
			for _, v := range vs {
				if _, ok := pol.due(v.s, now, false, false); ok && v.start.IsZero() && v.rounds < rounds && (head == nil || dueAt(v).Before(dueAt(head))) {
					head = v
				}
			}
			if head == nil {
				break
			}
			due, round := dueAt(head), head.rounds
			if due.Before(last[round]) {
				t.Fatalf("round %d: admitted a checkpoint due at %s after one due at %s", round+1, due.Sub(t0), last[round].Sub(t0))
			}
			for _, v := range vs {
				if v.rounds < round && v.start.IsZero() {
					t.Fatalf("a volume got its checkpoint %d while another waits for its first", round+1)
				}
			}
			last[round], worst[round] = due, max(worst[round], now.Sub(due))
			head.start = now
			running++
		}
	}
	t.Logf("300 volumes, 4 slots, 10 min each: longest wait %s in the first round, %s in the second", worst[0], worst[1])
}

// oldRule is the rule before the long windows, kept here as it was: the default
// T = 5 min must go on exactly like it.
type oldRule struct{ pol cutPolicy }

func (o oldRule) initial(volume string, now time.Time, stagger bool, seq uint64) cutSchedule {
	s := cutSchedule{lastSuccess: now, seenSeq: seq}
	if stagger && o.pol.interval > 0 {
		phase := hostlimit.Phase(volume, o.pol.interval)
		startup := hostlimit.Phase(volume+":startup", min(o.pol.interval, 10*time.Second))
		s.firstDue = now.Add(max(phase, startup))
	}
	return s
}

func (o oldRule) after(s cutSchedule, start, end time.Time, err error, seq, sent uint64) cutSchedule {
	wait := o.pol.interval
	if wait <= 0 {
		wait = chunkLocalRoomRetry
	}
	if errors.Is(err, storage.ErrCutLocalRoom) {
		s.lastAuto = start
		s.backoff, s.failedAt, s.retryAt, s.failedSeenSeq = wait, end, end.Add(wait), seq
	} else {
		// Everything else in after is not touched by the new rule.
		s = o.pol.after(s, start, end, err, seq)
	}
	if err != nil && sent > 0 {
		if t := end.Add(wait); t.After(s.retryAt) {
			s.retryAt = t
		}
	}
	return s
}

// With the default T nothing changes: the old and the new rule side by side
// over random starts, failures, yields, slot waits and commands.
func TestCutWindowTheDefaultIsUnchanged(t *testing.T) {
	causes := []error{nil, storage.ErrCutUpload, storage.ErrCutYielded, localRoomErr(), hostlimit.ErrSlotsHeld,
		errors.Join(storage.ErrCutCOWAborted, storage.ErrCutSaverCapacity)}
	for _, T := range []time.Duration{NamedCutTimerDefault, time.Minute, 0} {
		attempts := 0
		for seed := int64(0); seed < 60; seed++ {
			r := rand.New(rand.NewSource(seed))
			pol := cutPolicy{interval: T, minSpacing: chunkCutMinSpacing, backoffMin: chunkCutBackoffMin, backoffMax: chunkCutBackoffMax}
			if T == 0 {
				pol.distance = 1 // the level alone makes automatic cuts
			}
			old := oldRule{pol}
			volume, stagger, seq := fmt.Sprintf("volume-%d", seed), seed%3 != 0, uint64(0)
			was, is := old.initial(volume, t0, stagger, seq), initialCutSchedule(volume, T, t0, stagger, seq)
			for now := t0; now.Before(at(6 * time.Hour)); now = now.Add(chunkSchedulePoll) {
				switch r.Intn(40000) {
				case 0: // a restart
					was, is = old.initial(volume, now, stagger, seq), initialCutSchedule(volume, T, now, stagger, seq)
				case 1: // a checkpoint by command
					seq++
				}
				was, is = was.observe(seq, now), is.observe(seq, now)
				wasReason, wasDue := pol.due(was, now, false, pol.distance > 0)
				isReason, isDue := pol.due(is, now, false, pol.distance > 0)
				if wasDue != isDue || wasReason != isReason {
					t.Fatalf("T = %s, seed %d, %s after the start: the old rule says due %t (%s), the new one %t (%s)", T, seed, now.Sub(t0), wasDue, wasReason, isDue, isReason)
				}
				if !isDue {
					continue
				}
				attempts++
				err, sent, end := causes[r.Intn(len(causes))], uint64(r.Intn(2)*512), now.Add(time.Duration(r.Intn(90))*time.Second)
				if err == nil {
					seq++
				} else if errors.Is(err, hostlimit.ErrSlotsHeld) {
					sent = 0
				}
				was, is = old.after(was, now, end, err, seq, sent), pol.afterStaging(is, now, end, err, seq, sent)
				if !was.retryAt.Equal(is.retryAt) || !was.lastSuccess.Equal(is.lastSuccess) || !was.firstDue.Equal(is.firstDue) {
					t.Fatalf("T = %s, seed %d: after %q (%d sent) the old rule has %+v, the new one %+v", T, seed, fmt.Sprint(err), sent, was, is)
				}
				now = end
			}
		}
		t.Logf("T = %s: %d attempts, the same", T, attempts)
	}
}
