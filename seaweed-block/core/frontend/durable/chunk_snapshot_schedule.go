package durable

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/hostlimit"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// capturePendingNote names a capture refused because an earlier HEAD commit's
// outcome is unresolved (Stats.PendingUnresolved): until it settles every
// cut, snapshot and detach of the volume is refused, so the logs say so, with
// the cause and the cure, once per attempt (never per write).
func capturePendingNote(err error) (string, bool) {
	if !errors.Is(err, storage.ErrChunkCASOutcomeUnknown) {
		return "", false
	}
	return fmt.Sprintf("PendingUnresolved: an earlier HEAD commit's outcome is unresolved, so every cut, snapshot and detach of this volume is refused until it settles; cause: %v; it is retried at every capture; cure: restart the blockvolume process (acknowledged writes are kept locally; detach is refused in this state): a restart cures a store fault that has ended; if this line returns after a restart, the change set is too large for one commit: see the volume size limit", err), true
}

const (
	// snapshotRetryMin and snapshotRetryMax bound the backoff after a
	// failed scheduled snapshot: it doubles from the minimum up to the cap.
	snapshotRetryMin = time.Minute
	snapshotRetryMax = time.Hour
)

// SnapshotSkipRestoring is the skip reason of a volume still fetching the
// chunks its HEAD names (a restore's hydration).
const SnapshotSkipRestoring = "restoring"

// SnapshotSkip is returned by a scheduled snapshot that was not attempted
// (for example, the volume is restoring). It is counted by Reason and not
// treated as a failure.
type SnapshotSkip struct{ Reason string }

func (s *SnapshotSkip) Error() string { return "durable: scheduled snapshot skipped: " + s.Reason }

// SnapshotFailure is a failed scheduled snapshot with its typed code.
type SnapshotFailure struct {
	Code string
	Err  error
}

func (f *SnapshotFailure) Error() string {
	if f.Err != nil {
		return "durable: scheduled snapshot failed: " + f.Code + ": " + f.Err.Error()
	}
	return "durable: scheduled snapshot failed: " + f.Code
}

func (f *SnapshotFailure) Unwrap() error { return f.Err }

// ScheduledSnapshotFailure is the last failed attempt.
type ScheduledSnapshotFailure struct {
	// Code is the failure's code, as the control endpoint reports it.
	Code string `json:"code"`
	// AtNs is when the attempt failed.
	AtNs int64 `json:"atNs"`
}

// ScheduledSnapshotStatus is one volume's scheduled-snapshot state.
type ScheduledSnapshotStatus struct {
	// PeriodNs is the schedule period; zero means off.
	PeriodNs int64 `json:"periodNs"`
	// LastOkNs is when the last scheduled snapshot succeeded; zero: none
	// in HEAD or since the schedule started.
	LastOkNs int64 `json:"lastOkNs"`
	// NextDueNs is when the next attempt is due.
	NextDueNs int64 `json:"nextDueNs"`
	// LastFailure is the last failed attempt since the last success.
	LastFailure *ScheduledSnapshotFailure `json:"lastFailure,omitempty"`
	// Attempts counts the failed attempts since the last success.
	Attempts int `json:"attempts"`
	// Skipped counts attempts not made, by reason.
	Skipped map[string]int64 `json:"skipped,omitempty"`
	// Overdue reports that no scheduled snapshot succeeded within one
	// period plus the retry cap, counted from the last success or, before
	// any, from the start of the schedule.
	Overdue bool `json:"snapshot_overdue"`
}

// snapshotSchedule decides when one volume's scheduled snapshot is due and
// records the outcome of each attempt on this process's monotonic time.
// Attach seeds it once from HEAD; later wall-clock steps move no slot.
// Slots use a stable per-volume grid; the last success chooses the next one.
// It is not safe for concurrent use.
type snapshotSchedule struct {
	period   time.Duration
	origin   time.Time // slot grid, seeded from HEAD for an attached volume
	started  time.Time
	lastOK   time.Time
	next     time.Time
	failure  *ScheduledSnapshotFailure
	attempts int
	stalled  int // consecutive failed attempts without new staging
	skipped  map[string]int64
}

// newSnapshotSchedule starts vol's schedule at now, a time.Now() reading.
func newSnapshotSchedule(vol string, period time.Duration, now time.Time) *snapshotSchedule {
	s := &snapshotSchedule{period: period, origin: now.Add(hostlimit.Phase(vol+":snapshot", period)), started: now, skipped: map[string]int64{}}
	s.next = s.origin
	return s
}

// snapshotScheduleFromHead uses the scheduled snapshot's durable creation time
// once, converting its age to this process's monotonic clock. An overdue slot
// remains due, rather than being advanced past the missed attempt. With no
// scheduled history the first attempt is due now: repeated restarts must not
// postpone the first snapshot forever either.
func snapshotScheduleFromHead(vol string, period time.Duration, now time.Time, head layout.Head) *snapshotSchedule {
	// A fixed epoch plus the volume's phase defines the same grid on every
	// boot. The wall grid is converted once to this process's monotonic time.
	grid := time.Unix(0, int64(hostlimit.Phase(vol+":snapshot", period)))
	s := &snapshotSchedule{period: period, origin: now.Add(grid.Sub(now)), started: now, next: now, skipped: map[string]int64{}}
	var newest int64
	for _, snapshot := range head.Snapshots {
		if snapshot.Meta.Class == layout.ClassScheduled && snapshot.Meta.CreatedNs > newest {
			newest = snapshot.Meta.CreatedNs
		}
	}
	if newest > 0 {
		// A prior host's clock may be ahead. It cannot postpone this
		// host's next attempt by more than one period.
		newest = min(newest, now.UnixNano())
		s.lastOK = now.Add(time.Unix(0, newest).Sub(now))
		s.next = s.slotAfter(s.lastOK)
	}
	return s
}

// slotAfter returns the first slot strictly after t: the origin plus a
// whole number of periods.
func (s *snapshotSchedule) slotAfter(t time.Time) time.Time {
	if t.Before(s.origin) {
		return s.origin
	}
	return s.origin.Add((t.Sub(s.origin)/s.period + 1) * s.period)
}

// due returns when the next attempt is due.
func (s *snapshotSchedule) due() time.Time { return s.next }

// record records the outcome of an attempt made at now: nil is a
// success (the next attempt is the next slot); a *SnapshotSkip is counted
// by reason and retried after the backoff cap; any other error is a
// failure, recorded with its code, and retried with a doubling backoff.
func (s *snapshotSchedule) record(now time.Time, err error) {
	var skip *SnapshotSkip
	switch {
	case err == nil:
		s.lastOK, s.failure, s.attempts, s.stalled = now, nil, 0, 0
		s.next = s.slotAfter(now)
	case errors.As(err, &skip):
		s.skipped[skip.Reason]++
		s.next = earlier(now.Add(snapshotRetryMax), s.slotAfter(now))
	default:
		s.attempts++
		s.stalled++
		s.failure = &ScheduledSnapshotFailure{Code: snapshotFailureCode(err), AtNs: now.UnixNano()}
		backoff := snapshotRetryMin << min(s.stalled-1, 30)
		if backoff > snapshotRetryMax || backoff <= 0 {
			backoff = snapshotRetryMax
		}
		s.next = now.Add(backoff)
	}
}

// status returns the schedule's state at now.
func (s *snapshotSchedule) status(now time.Time) ScheduledSnapshotStatus {
	from := s.started
	if !s.lastOK.IsZero() {
		from = s.lastOK
	}
	st := ScheduledSnapshotStatus{PeriodNs: int64(s.period), NextDueNs: s.next.UnixNano(), Attempts: s.attempts,
		Overdue: now.Sub(from) > s.period+snapshotRetryMax}
	if !s.lastOK.IsZero() {
		st.LastOkNs = s.lastOK.UnixNano()
	}
	if s.failure != nil {
		f := *s.failure
		st.LastFailure = &f
	}
	if len(s.skipped) > 0 {
		st.Skipped = make(map[string]int64, len(s.skipped))
		for k, v := range s.skipped {
			st.Skipped[k] = v
		}
	}
	return st
}

// snapshotFailureCode is a failure's typed code: a SnapshotFailure's own
// code, else "unknown".
func snapshotFailureCode(err error) string {
	var f *SnapshotFailure
	if errors.As(err, &f) && f.Code != "" {
		return f.Code
	}
	return "unknown"
}

func earlier(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

// snapshotSlot guards one running loop's schedule: the loop records
// outcomes, status readers read it.
type snapshotSlot struct {
	mu         sync.Mutex
	s          *snapshotSchedule
	dueNow     chan struct{} // coalesced explicit trigger; set before the loop starts
	workerDone chan struct{} // the snapshot worker, not the aggregate background group
	workerCtx  context.Context
}

// ScheduleSnapshotNow asks the existing daily/weekly loop for an attempt now.
// It neither creates a second snapshot writer nor changes the configured slots.
func (p *DurableProvider) ScheduleSnapshotNow(volumeID string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	h := p.volumes[volumeID]
	if h == nil || h.snapshots == nil || h.snapshots.dueNow == nil || h.chunkStop == nil || h.chunkDone == nil {
		return false
	}
	select {
	case <-h.chunkDone:
		return false
	default:
	}
	h.snapshots.mu.Lock()
	defer h.snapshots.mu.Unlock()
	if h.snapshots.workerDone == nil || h.snapshots.workerCtx.Err() != nil {
		return false
	}
	select {
	case <-h.snapshots.workerDone:
		return false
	default:
	}
	select {
	case h.snapshots.dueNow <- struct{}{}:
	default:
	}
	return true
}

func (sl *snapshotSlot) status(now time.Time) ScheduledSnapshotStatus {
	sl.mu.Lock()
	defer sl.mu.Unlock()
	return sl.s.status(now)
}

func (sl *snapshotSlot) due() time.Time {
	sl.mu.Lock()
	defer sl.mu.Unlock()
	return sl.s.due()
}

func (sl *snapshotSlot) record(now time.Time, err error) {
	sl.mu.Lock()
	defer sl.mu.Unlock()
	sl.s.record(now, err)
}

// chunkSnapshotLoop takes volumeID's scheduled snapshots while the
// attachment is current, on this process's monotonic time. A restoring
// volume is skipped. Each attempt is one bounded pass: one urgent cut and
// the snapshot record. An attempt cut short by the loop's own end is not
// recorded. chunkBackground joins it with its other workers
// (INV-MAINT-JOIN).
func (p *DurableProvider) chunkSnapshotLoop(ctx context.Context, volumeID string, layer storage.ChunkLayer, current func() bool, slot *snapshotSlot, attempted func(storage.ChunkLayerStats, storage.ChunkLayerStats, error)) {
	slot.mu.Lock()
	workerDone := make(chan struct{})
	slot.workerDone, slot.workerCtx = workerDone, ctx
	slot.mu.Unlock()
	defer close(workerDone)
	timer := time.NewTimer(time.Until(slot.due()))
	defer timer.Stop()
	cut := func(ctx context.Context) (storage.ChunkHead, error) {
		r, err := p.CutVolume(hostlimit.WithClass(ctx, hostlimit.Urgent), volumeID, 0)
		return r.Head, err
	}
	// commanded: an explicit request is queued and not yet attempted. It
	// is kept through a send hold (the timer is then re-armed for the
	// hold's end) and ends at the attempt it starts, never earlier.
	commanded := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		case <-slot.dueNow:
			commanded = true
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}
		if ctx.Err() != nil || layer.Fenced() || !current() {
			return
		}
		if !commanded && p.quietVolume(volumeID, layer) {
			// A quiet opening admits no scheduled take: the due slot is
			// neither taken nor consumed; poll until the first write. An
			// explicit request runs as today.
			timer.Reset(chunkSchedulePoll)
			continue
		}
		lock := p.autoSendLock(volumeID)
		lock.Lock()
		if held := p.sendsHeldUntil(volumeID); time.Now().Before(held) {
			// A failed attempt of this volume sent objects lately.
			lock.Unlock()
			timer.Reset(time.Until(held))
			continue
		}
		commanded = false // this attempt is the request's
		at := time.Now()
		before := layer.Stats()
		var err error
		if layer.Stats().AbsentChunks > 0 {
			// Restoring: HEAD names chunks this volume has not fetched yet.
			err = &SnapshotSkip{Reason: SnapshotSkipRestoring}
		} else {
			passCtx, end := p.chunkCutContext(ctx)
			// A scheduled snapshot: a plain detach may preempt it (CutTime r7).
			passCtx = storage.WithScheduledCut(passCtx)
			err = boundedPass(passCtx, layer, current, 0, func(passCtx context.Context) error {
				return p.cfg.ChunkScheduledSnapshot(passCtx, volumeID, at, cut)
			})
			end()
		}
		if ctx.Err() != nil {
			lock.Unlock()
			return
		}
		after := layer.Stats()
		if attempted != nil {
			attempted(before, after, err)
		}
		now := time.Now()
		slot.record(now, err)
		if failedSend(err, after.PutsIssued-before.PutsIssued) {
			// It sent objects, none reused by the next attempt: this
			// volume's automatic cuts wait (failedSendWait).
			failed := p.failedSends(volumeID, after.CutSeq) + 1
			t := now.Add(failedSendWait(p.cutTimer(volumeID), failed))
			p.holdSends(volumeID, t, failed, after.CutSeq)
			slot.mu.Lock()
			if t.After(slot.s.next) {
				slot.s.next = t
			}
			slot.mu.Unlock()
		}
		lock.Unlock()
		if err != nil {
			next := time.Until(slot.due()).Round(time.Second)
			if note, stuck := capturePendingNote(err); stuck {
				log.Printf("durable: scheduled snapshot volume=%s REFUSED: %s (next attempt in %s)", volumeID, note, next)
			} else {
				log.Printf("durable: scheduled snapshot volume=%s: %v (next attempt in %s)", volumeID, err, next)
			}
		}
		timer.Reset(time.Until(slot.due()))
	}
}
