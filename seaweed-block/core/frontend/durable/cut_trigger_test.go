package durable

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/hostlimit"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// until polls probe under a 10 s deadline (fake time inside a bubble).
func until(t *testing.T, what string, probe func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second) // fake time in a bubble
	defer cancel()
	if err := waits.Poll(ctx, what, 10*time.Millisecond, func(context.Context) (bool, error) { return probe(), nil }); err != nil {
		t.Fatal(err)
	}
}

// never checks probe stays false for window (at most waits.MaxAbsent).
func never(t *testing.T, what string, window time.Duration, probe func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := waits.Absent(ctx, what, window, probe); err != nil {
		t.Fatal(err)
	}
}

// levelLayer is a layer with a log: head (H) and remote (P) positions, a
// cut that by default completes (P = the H it started at), and writes that
// may land while a cut runs.
type levelLayer struct {
	storage.ChunkLayer // unused methods panic
	mu                 sync.Mutex
	head, remote, seq  uint64
	staged             uint64
	running            bool
	cuts               int
	duringCut          uint64                               // blocks written while each cut runs
	fail               func(n int) (staged bool, err error) // nil: every cut completes
	budget             storage.Budget
}

func (l *levelLayer) Fenced() bool   { return false }
func (l *levelLayer) BlockSize() int { return 4096 }
func (l *levelLayer) HeadLSN() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.head
}
func (l *levelLayer) RemoteLSN() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.remote
}
func (l *levelLayer) CutRunning() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.running
}
func (l *levelLayer) Stats() storage.ChunkLayerStats {
	l.mu.Lock()
	defer l.mu.Unlock()
	return storage.ChunkLayerStats{CutSeq: l.seq, StagedChunks: l.staged}
}
func (l *levelLayer) write(blocks uint64) {
	l.mu.Lock()
	l.head += blocks
	l.mu.Unlock()
}
func (l *levelLayer) cutCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.cuts
}
func (l *levelLayer) Cut(ctx context.Context) (storage.ChunkCutResult, error) {
	l.mu.Lock()
	l.cuts++
	n, h := l.cuts, l.head
	l.running = true
	l.mu.Unlock()
	if l.budget != nil {
		id, err := l.budget.Admit(ctx, 1, nil)
		if err != nil {
			l.mu.Lock()
			l.running = false
			l.mu.Unlock()
			return storage.ChunkCutResult{}, err
		}
		defer l.budget.Release(id)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.head += l.duringCut
	l.running = false
	if l.fail != nil {
		if staged, err := l.fail(n); err != nil {
			if staged {
				l.staged++
			}
			return storage.ChunkCutResult{}, err
		}
	}
	l.remote, l.seq = h, l.seq+1
	return storage.ChunkCutResult{H: h}, nil
}

func runLevelLoop(t *testing.T, p *DurableProvider, layer storage.ChunkLayer) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go p.chunkLoop(ctx, "v1", layer, done, &cutWaitSlot{}, nil)
	return func() { cancel(); <-done }
}

func levelCfg(distanceBlocks int64) ProviderConfig {
	return ProviderConfig{ChunkCutDistanceBytes: distanceBlocks * 4096}
}

// Test 2b (the guard): H < P (a fresh copy before its seed) is never a
// level, whatever the unsigned difference would read.
func TestCutLevel_NoLevelBelowTheRemotePosition(t *testing.T) {
	pol := cutPolicy{distance: 4}
	l := &levelLayer{head: 0, remote: 1000}
	if pol.levelReached(l) {
		t.Fatal("level on H < P")
	}
	l.head = 1003
	if pol.levelReached(l) {
		t.Fatal("level at distance 3 < 4")
	}
	l.head = 1004
	if !pol.levelReached(l) {
		t.Fatal("no level at distance 4")
	}
	l.running = true
	if pol.levelReached(l) {
		t.Fatal("level while a cut runs")
	}
}

// The threshold: 1 + (x - 1) / block bytes blocks; x = 0 is off.
func TestCutLevel_DistanceInBlocks(t *testing.T) {
	for _, c := range []struct {
		x    int64
		want uint64
	}{{0, 0}, {1, 1}, {4096, 1}, {4097, 2}, {64 << 10, 16}, {-1, 0}} {
		if got := cutDistanceBlocks(c.x, 4096); got != c.want {
			t.Fatalf("cutDistanceBlocks(%d) = %d; want %d", c.x, got, c.want)
		}
	}
}

// Test 3: a writer that stops DURING a cut gets the next cut at its end
// when the residual distance after that cut is still >= x; below x (T off)
// no further cut: x - 1 blocks may stay unprotected, stated.
func TestCutLevel_AWriterThatStopsDuringACut(t *testing.T) {
	for _, tc := range []struct {
		during uint64
		cuts   int
	}{{8, 2}, {7, 1}} {
		t.Run(fmt.Sprintf("residual-%d", tc.during), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				l := &levelLayer{duringCut: tc.during}
				pol := cutPolicy{distance: 8}
				stop := runLevelLoop(t, &DurableProvider{cfg: levelCfg(8)}, l)
				defer stop()
				l.write(8) // the writer writes x, then writes `during` more inside the first cut and stops
				until(t, "the first cut", func() bool { return l.cutCount() >= 1 })
				l.mu.Lock()
				l.duringCut = 0
				l.mu.Unlock()
				if tc.cuts == 2 {
					until(t, "the next cut at the first one's end", func() bool { return l.cutCount() == 2 && l.RemoteLSN() == 16 })
					return
				}
				// Residual 7 < 8 with T off: the level stays false, so no
				// cut comes (nothing else starts one); stated, not a defect.
				if pol.levelReached(l) || l.HeadLSN()-l.RemoteLSN() != 7 {
					t.Fatalf("after the cut: H %d P %d, level %t; want residual 7, no level", l.HeadLSN(), l.RemoteLSN(), pol.levelReached(l))
				}
				never(t, "a cut below the level", time.Second, func() bool { return l.cutCount() > 1 })
			})
		})
	}
}

// Test 3b: an aborted cut leaves P where it was, and the level is true
// again after the backoff: the next attempt comes, with no new write.
func TestCutLevel_AnAbortedCutLeavesTheDistance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := &levelLayer{fail: func(n int) (bool, error) {
			if n == 1 {
				return false, errors.Join(storage.ErrCutCOWAborted, storage.ErrCutCOWCapacity)
			}
			return false, nil
		}}
		stop := runLevelLoop(t, &DurableProvider{cfg: levelCfg(4)}, l)
		defer stop()
		l.write(4)
		until(t, "the first (aborted) cut", func() bool { return l.cutCount() == 1 })
		if p := l.RemoteLSN(); p != 0 {
			t.Fatalf("an aborted cut moved P to %d", p)
		}
		never(t, "a retry inside the backoff", 500*time.Millisecond, func() bool { return l.cutCount() > 1 })
		until(t, "the retry after the backoff, completing at 4", func() bool { return l.cutCount() == 2 && l.RemoteLSN() == 4 })
	})
}

// Test 4 (restart): a loop that starts with distance >= x already (a
// restart over unprotected writes) cuts on its first poll.
func TestCutLevel_ARestartWithTheDistanceCutsAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := &levelLayer{head: 120, remote: 100}
		stop := runLevelLoop(t, &DurableProvider{cfg: levelCfg(16)}, l)
		defer stop()
		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()
		if err := waits.Poll(ctx, "a cut at the first poll", 10*time.Millisecond, func(context.Context) (bool, error) { return l.cutCount() == 1, nil }); err != nil {
			t.Fatalf("restart at distance 20 >= 16: %v", err)
		}
	})
}

// Test 4 (the start): the loop runs on the level alone (T = 0) through the
// one decision every site reads.
func TestCutLevel_TheLoopStartsOnTheLevelAlone(t *testing.T) {
	if (&DurableProvider{cfg: levelCfg(1)}).automaticCuts(0) != true {
		t.Fatal("x > 0, T = 0: no automatic cuts")
	}
	if (&DurableProvider{}).automaticCuts(time.Minute) != true {
		t.Fatal("T > 0: no automatic cuts")
	}
	if (&DurableProvider{}).automaticCuts(0) {
		t.Fatal("x = 0, T = 0: automatic cuts")
	}
	synctest.Test(t, func(t *testing.T) {
		l := &levelLayer{head: 4}
		p := &DurableProvider{cfg: levelCfg(4)}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go p.chunkBackground(ctx, cancel, "v1", l, done, func() bool { return true }, nil, &cutWaitSlot{}, nil, false, time.Time{})
		until(t, "a level cut with T = 0", func() bool { return l.cutCount() >= 1 })
		cancel()
		<-done
		if n := l.cutCount(); n != 1 {
			t.Fatalf("chunkBackground with T = 0, x > 0: %d cuts; want 1", n)
		}
	})
}

// Test 4 (the ticket): the first level cut refused because every host slot
// is held keeps its ticket; when a slot frees, the same ticket is admitted
// (one ticket taken for the whole wait).
func TestCutLevel_HeldSlotsKeepTheSameTicket(t *testing.T) {
	b := newRecordingBudget(t)
	hold, err := b.Limiter.Admit(context.Background(), 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	others := []uint64{hold}
	for {
		id, err := b.Limiter.Admit(context.Background(), 1, nil)
		if err != nil {
			break
		}
		others = append(others, id)
	}
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() {
			for _, id := range others {
				b.Limiter.Release(id)
			}
		})
	}
	t.Cleanup(release) // on every path, before the limiter closes
	l := &levelLayer{head: 4, budget: b}
	p := &DurableProvider{cfg: ProviderConfig{ChunkCutDistanceBytes: 4 * 4096, ChunkBudget: b}}
	stop := runLevelLoop(t, p, l)
	defer stop()
	until(t, "the first refused attempt's ticket", func() bool { return len(b.taken()) == 1 && l.cutCount() >= 1 })
	never(t, "a second ticket while every slot is held", 400*time.Millisecond, func() bool { return len(b.taken()) != 1 })
	release()
	until(t, "the level cut after the slots freed", func() bool { return l.RemoteLSN() == 4 })
	if n := len(b.taken()); n != 1 {
		t.Fatalf("%d tickets in all; want the same ticket admitted", n)
	}
}

// Test 5: a pause's (or any explicit) cut is never gated by the automatic
// backoff: its success is taken in and clears the backoff.
func TestCutLevel_AnExplicitCutClearsTheBackoff(t *testing.T) {
	pol := testPolicy()
	s := cutSchedule{lastSuccess: t0, seenSeq: 1}
	s = pol.afterStaging(s, at(time.Second), at(2*time.Second), errors.Join(storage.ErrCutCOWAborted, storage.ErrCutSaverCapacity), 1, 5)
	if s.retryAt.IsZero() {
		t.Fatal("a save-cause abort with staging cleared the backoff")
	}
	s = s.observe(2, at(3*time.Second)) // the pause's cut completed meanwhile
	if !s.retryAt.IsZero() || s.backoff != 0 {
		t.Fatalf("after an explicit cut: retry %v backoff %s; want cleared", s.retryAt, s.backoff)
	}
}

// Tests 7, 7b, 8: the wait by what the attempt sent, whatever its cause. A
// failed attempt that sent objects (512 staged) waits the timer T (30 s
// here); one that sent nothing waits the 1 s back-off. No cause retries at
// the next poll: nothing a failed attempt sent is reused.
func TestCutLevel_BackoffByCause(t *testing.T) {
	pol := testPolicy()
	for _, c := range []struct {
		name string
		err  error
	}{
		{"cow_capacity", errors.Join(storage.ErrCutCOWAborted, storage.ErrCutCOWCapacity)},
		{"saver_capacity", errors.Join(storage.ErrCutCOWAborted, storage.ErrCutSaverCapacity)},
		{"budget_revoked+upload cancel", errors.Join(storage.ErrCutCOWAborted, fmt.Errorf("%w: %w", storage.ErrCutUpload, context.Canceled), storage.ErrCutBudgetRevoked)},
		{"upload only", errors.Join(storage.ErrCutCOWAborted, storage.ErrCutUpload)},
		{"deadline", context.DeadlineExceeded},
	} {
		for _, k := range []struct {
			staged uint64
			want   time.Duration
		}{{512, pol.interval}, {0, pol.backoffMin}} {
			s := pol.afterStaging(cutSchedule{lastSuccess: t0}, at(time.Second), at(2*time.Second), c.err, 0, k.staged)
			if got := s.retryAt.Sub(at(2 * time.Second)); got != k.want {
				t.Fatalf("%s with %d staged: retry after %s; want %s", c.name, k.staged, got, k.want)
			}
		}
	}
}

// Test 7 over time: the loop's decisions replayed at its 100 ms polls for
// 10 s (T = 0, a level). Every attempt aborting on budget_revoked having
// sent NOTHING: bounded by the doubling backoff (at 0, 1, 3, 7 s). Every
// attempt failing after sending, budget_revoked or upload alike: one, the
// next only after chunkLocalRoomRetry.
func TestCutLevel_SaveCauseAbortsAreBoundedByTheBackoff(t *testing.T) {
	pol := cutPolicy{minSpacing: time.Second, backoffMin: time.Second, backoffMax: 30 * time.Second, distance: 1}
	s := cutSchedule{lastSuccess: t0}
	attempts := 0
	for now := t0; now.Before(at(10 * time.Second)); now = now.Add(chunkSchedulePoll) {
		if _, ok := pol.due(s, now, false, true); !ok {
			continue
		}
		attempts++
		s = pol.afterStaging(s, now, now, errors.Join(storage.ErrCutCOWAborted, storage.ErrCutBudgetRevoked), 0, 0)
	}
	if attempts != 4 {
		t.Fatalf("%d automatic cuts in 10 s under budget_revoked aborts that sent nothing; want 4 (the backoff)", attempts)
	}
	for _, err := range []error{errors.Join(storage.ErrCutCOWAborted, storage.ErrCutBudgetRevoked), errors.Join(storage.ErrCutCOWAborted, storage.ErrCutUpload)} {
		s = cutSchedule{lastSuccess: t0}
		attempts = 0
		for now := t0; now.Before(at(10 * time.Second)); now = now.Add(chunkSchedulePoll) {
			if _, ok := pol.due(s, now, false, true); ok {
				attempts++
				s = pol.afterStaging(s, now, now, err, 0, 512)
			}
		}
		if attempts != 1 {
			t.Fatalf("%d cuts in 10 s under %v with staging; want 1 (the next waits %s)", attempts, err, chunkLocalRoomRetry)
		}
	}
}

// Test 10 (T > 0, x = 0): the timer is as at the base: periodic at the
// interval, never a level.
func TestCutLevel_TheTimerAloneIsUnchanged(t *testing.T) {
	pol := testPolicy()
	s := cutSchedule{lastSuccess: t0}
	if r, ok := pol.due(s, at(29*time.Second), false, false); ok {
		t.Fatalf("due (%s) before the interval", r)
	}
	if r, ok := pol.due(s, at(30*time.Second), false, false); !ok || r != storage.CutReasonPeriodic {
		t.Fatalf("at the interval: %q %v", r, ok)
	}
	if r, ok := pol.due(s, at(time.Second), false, true); !ok || r != storage.CutReasonLevel {
		t.Fatalf("level before the interval: %q %v; want level", r, ok)
	}
	s.retryAt = at(5 * time.Second)
	if _, ok := pol.due(s, at(2*time.Second), false, true); ok {
		t.Fatal("a level inside the backoff")
	}
}

var _ = hostlimit.ErrSlotsHeld
var _ sync.Mutex
