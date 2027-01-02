package volume

import (
	"errors"
	"io"
	"io/fs"
	"sync"
	"syscall"
	"time"

	"github.com/seaweedfs/seaweed-block/core/engine"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// Recovery watchdog (#128 rule 6).
//
// A replica that holds the PRIMARY assignment but whose local recovery
// has completed no new work within the recover inactivity window, before
// it produced the engine's promotion-ready fact, reports an explicit
// unhealthy fact (Eligible=false plus a typed reason) instead of staying
// silently not-ready, so the master fails over
// at once to a peer that passes the promotion evidence gate, or, with no
// qualifying peer, promotes nobody and surfaces the reason.
//
//   - Scope: only a primary-assigned replica is flagged. A supporting
//     replica in a long catch-up is not; its catch-up state (elapsed,
//     lag) is visible in /status instead.
//   - The window starts at the primary assignment in this incarnation and
//     advances only on a new (phase, cumulative completed work) high-water mark.
//     A new primary epoch restarts the window, not the process's work frontier.
//     Sized steps (create, fence) report each synced slice, so their cost on
//     a slow disk is progress, not silence.
//   - The window pauses while the recovered volume awaits master authority
//     (awaiting_authority): that wait is bounded by the master, which sees
//     the volume, not by local progress. It restarts when the wait ends.
//   - recovery_stalled latches until a fresh promotion-ready fact clears
//     it (Eligible=true, reason empty). An epoch that already moved
//     stays moved: the master decides that, not the volume.
//   - It watches recovery after a primary assignment only: once the
//     replica has been promotion-ready in that assignment, the watchdog
//     is disarmed until the next primary epoch or a new process
//     incarnation (its state is per process). A running primary that
//     later degrades is not a boot-recovery stall: it goes through the
//     normal controller/gate failover.
//   - role_admission_failed reports the G1 role-admission latch of a
//     primary-assigned replica, for as long as the latch holds, whatever
//     an older engine-ready fact says.
//   - Only a ready fact for the watched primary epoch clears or disarms:
//     an engine still ready at an older epoch (its new assignment not
//     admitted) does not.
//
//   - wal_corrupt / io_error (#133): when local durable recovery failed
//     with a classifiable error (LocalRecoveryHealthReason), a
//     primary-assigned replica reports that typed reason at once instead
//     of waiting out the timeout. An unclassified failure reports nothing
//     early; recovery_stalled still covers it.
//   - io_error too when the local store of a replicated volume stops later,
//     after a failed write or sync (StoreStopped), in either role.

const (
	// UnhealthyRecoveryStalled: no completed recovery, fence, create or
	// attach work for the window.
	UnhealthyRecoveryStalled = "recovery_stalled"
	// RecoveryAwaitingAuthority: the recovered volume waits for master
	// authority; the recovery_stalled window is paused (status RecoveryWait).
	RecoveryAwaitingAuthority = "awaiting_authority"
	UnhealthyRoleAdmission    = "role_admission_failed"
	UnhealthyWALCorrupt       = "wal_corrupt"
	UnhealthyIOError          = "io_error"
	// UnhealthyRebuildRetainedBase: this replica's rebuild is refused
	// because its store still holds an installed BASE (removed and added
	// back with its older store: a v1 limit). Wipe the replica's data
	// directory and re-add it.
	UnhealthyRebuildRetainedBase = "rebuild_retained_base"

	// DefaultRecoverTimeout is the shared recovery/attach inactivity window.
	DefaultRecoverTimeout = 30 * time.Second
)

// A nil *recoveryWatchdog (a Host built without New, as some tests do)
// is inert: no reason is ever reported.
type recoveryWatchdog struct {
	mu      sync.Mutex
	timeout time.Duration
	now     func() time.Time

	primarySince       time.Time // zero unless this replica holds the primary assignment
	primaryEpoch       uint64
	supportingSince    time.Time // zero unless admitted as a supporting replica
	supportingEpoch    uint64
	timedOut           bool // recovery_stalled latched until a ready fact
	awaiting           int  // authority waits in progress: the window is paused while > 0
	authorityWaitSince time.Time
	readySeen          bool // promotion-ready once in this primary assignment: disarmed
	progressPhase      storage.RecoveryPhase
	progressDone       uint64
	fenceBytes         uint64
	replayRecords      uint64
	counterProgressAt  time.Time
	lastProgress       time.Time
}

func newRecoveryWatchdog(timeout time.Duration) *recoveryWatchdog {
	if timeout <= 0 {
		timeout = DefaultRecoverTimeout
	}
	return &recoveryWatchdog{timeout: timeout, now: time.Now}
}

// ReportRecoveryProgress observes completed startup work; it grants no readiness.
func (h *Host) ReportRecoveryProgress(phase storage.RecoveryPhase, done uint64) {
	if h == nil || h.wd == nil || phase < storage.RecoveryCreate || phase > storage.RecoveryAttach || done == 0 {
		return
	}
	w := h.wd
	// Lock order: storage barriers -> watchdog.mu. Nothing under this lock
	// calls storage or waits for storage; the callback only records a frontier.
	w.mu.Lock()
	defer w.mu.Unlock()
	if phase < w.progressPhase || (phase == w.progressPhase && done <= w.progressDone) {
		return
	}
	now := w.now()
	since := w.primarySince
	if w.lastProgress.After(since) {
		since = w.lastProgress
	}
	if !w.primarySince.IsZero() && !w.readySeen && w.awaiting == 0 && now.Sub(since) >= w.timeout {
		w.timedOut = true
	}
	w.progressPhase, w.progressDone, w.lastProgress = phase, done, now
	switch phase {
	case storage.RecoveryFence:
		w.fenceBytes = done
		w.counterProgressAt = now
	case storage.RecoveryReplay:
		w.replayRecords = done
		w.counterProgressAt = now
	}
}

// RecoveryProgressStatus is an observation of completed startup work in one
// process incarnation. Reading it does not renew the window or grant readiness.
type RecoveryProgressStatus struct {
	ProcessID          string                // holder process incarnation; counters must not cross it
	VolumeID           string                // served volume
	Phase              storage.RecoveryPhase // highest completed phase in fixed recovery order
	Completed          uint64                // cumulative completed work in Phase
	FenceBytes         uint64                // bytes whose fence sync completed
	ReplayRecords      uint64                // WAL records replayed, not bytes
	CounterProgressAt  time.Time             // last completed replay record or synced fence slice; phase-only reports do not change it
	LastProgress       time.Time             // last new completed frontier or authority-wait end
	AuthorityWaitSince time.Time             // start of the current master-owned pause
	AwaitingAuthority  bool                  // the master-owned authority wait pauses the window
	Stalled            bool                  // recovery_stalled latch; late work cannot clear it
}

func (h *Host) recoveryProgressStatus() RecoveryProgressStatus {
	w := h.wd
	w.mu.Lock()
	defer w.mu.Unlock()
	return RecoveryProgressStatus{ProcessID: h.incarnation, VolumeID: h.cfg.VolumeID,
		Phase: w.progressPhase, Completed: w.progressDone, FenceBytes: w.fenceBytes,
		ReplayRecords: w.replayRecords, CounterProgressAt: w.counterProgressAt, LastProgress: w.lastProgress,
		AwaitingAuthority: w.awaiting > 0, AuthorityWaitSince: w.authorityWaitSince, Stalled: w.timedOut}
}

// ReportAuthorityWait observes the chunk layer's wait for master
// authority: true when a wait starts, false when it ends (at the grant,
// before local attach work). Waits are counted, so a superseded recovery's
// wait ending late cannot resume the window while a newer wait still runs.
// While any wait lasts the stall window is paused; when the last one ends
// the window restarts. Silence that already filled the window when the
// first wait starts is latched as a stall first, and a latched stall stays.
func (h *Host) ReportAuthorityWait(waiting bool) {
	if h == nil || h.wd == nil {
		return
	}
	if !waiting {
		h.wd.authorityWaitEnds()
		return
	}
	// The log line is written after the watchdog lock is released.
	if h.wd.authorityWaitStarts() {
		h.log.Printf("blockvolume: volume %s primary assignment epoch=%d completed no recovery work for %s before its authority wait: reporting unhealthy (%s)",
			h.cfg.VolumeID, h.wd.epoch(), h.wd.timeout, UnhealthyRecoveryStalled)
	}
}

// authorityWaitEnds counts an ending authority wait; when the last one
// ends the window restarts. An end without its start is ignored.
func (w *recoveryWatchdog) authorityWaitEnds() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.awaiting == 0 {
		return
	}
	w.awaiting--
	if w.awaiting == 0 {
		w.lastProgress = w.now()
		w.authorityWaitSince = time.Time{}
	}
}

// authorityWaitStarts counts a starting authority wait. When it is the
// first, silence that already filled the window is latched as a stall
// before the pause hides it; fired reports that latch.
func (w *recoveryWatchdog) authorityWaitStarts() (fired bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.awaiting == 0 && !w.primarySince.IsZero() && !w.readySeen && !w.timedOut {
		since := w.primarySince
		if w.lastProgress.After(since) {
			since = w.lastProgress
		}
		if w.now().Sub(since) >= w.timeout {
			w.timedOut, fired = true, true
		}
	}
	if w.awaiting == 0 {
		w.authorityWaitSince = w.now()
	}
	w.awaiting++
	return fired
}

// AwaitingAuthority reports whether the stall window is paused for the
// chunk layer's wait for master authority.
func (h *Host) AwaitingAuthority() bool {
	if h == nil || h.wd == nil {
		return false
	}
	w := h.wd
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.awaiting > 0
}

// primaryAssigned records a primary assignment for this replica. A new
// epoch restarts the timeout.
func (w *recoveryWatchdog) primaryAssigned(epoch uint64) {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.primarySince.IsZero() || epoch != w.primaryEpoch {
		w.primarySince, w.primaryEpoch, w.timedOut, w.readySeen = w.now(), epoch, false, false
	}
	w.supportingSince, w.supportingEpoch = time.Time{}, 0
}

// notPrimary records that another replica holds the primary assignment.
func (w *recoveryWatchdog) notPrimary() {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.primarySince, w.primaryEpoch, w.timedOut, w.readySeen = time.Time{}, 0, false, false
}

// supportingAdmitted records this replica's admission as a supporting
// replica at epoch; a new epoch restarts its catch-up clock.
func (w *recoveryWatchdog) supportingAdmitted(epoch uint64) {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.primarySince, w.primaryEpoch, w.timedOut, w.readySeen = time.Time{}, 0, false, false
	if w.supportingSince.IsZero() || epoch != w.supportingEpoch {
		w.supportingSince, w.supportingEpoch = w.now(), epoch
	}
}

// reason returns the slot's explicit unhealthy reason given whether it
// is promotion-ready now, at which epoch that readiness is, and whether
// the G1 latch holds. Readiness counts only for the watched primary
// epoch, compared under the lock, so an assignment that advanced while
// the fact was read is not cleared by it. fired is true on the call that
// latched recovery_stalled.
func (w *recoveryWatchdog) reason(ready bool, readyEpoch uint64, roleAdmissionFailed bool, localFailure string) (reason string, fired bool) {
	if w == nil {
		return "", false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.primarySince.IsZero() {
		return "", false
	}
	if roleAdmissionFailed {
		return UnhealthyRoleAdmission, false
	}
	if localFailure != "" {
		return localFailure, false
	}
	if ready && readyEpoch == w.primaryEpoch {
		w.timedOut, w.readySeen = false, true
		return "", false
	}
	if w.readySeen {
		return "", false
	}
	since := w.primarySince
	if w.lastProgress.After(since) {
		since = w.lastProgress
	}
	if !w.timedOut && w.awaiting == 0 && w.now().Sub(since) >= w.timeout {
		w.timedOut, fired = true, true
	}
	if w.timedOut {
		return UnhealthyRecoveryStalled, fired
	}
	return "", false
}

// catchUpSince is when this replica was admitted as a supporting replica
// at its current epoch; zero when it is not supporting.
func (w *recoveryWatchdog) catchUpSince() time.Time {
	if w == nil {
		return time.Time{}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.supportingSince
}

// UnhealthyReason is the slot's explicit unhealthy reason now (#128
// rule 6), the same value its heartbeat reports; empty when healthy.
func (h *Host) UnhealthyReason() string {
	fact, ready := h.promotionReady()
	return h.unhealthyReason(fact, ready)
}

// unhealthyReason evaluates the watchdog with the promotion fact (its
// epoch binds readiness to the watched assignment) and the G1 latch.
func (h *Host) unhealthyReason(fact engine.PromotionReadyFact, ready bool) string {
	if h == nil {
		return ""
	}
	if h.rebuildRetainedBase() {
		return UnhealthyRebuildRetainedBase
	}
	if why := h.StoreStopped(); why != "" {
		return UnhealthyIOError
	}
	if h.wd == nil {
		return ""
	}
	failed, _ := h.RoleAdmissionFailure()
	local, _ := h.localRecoveryReason.Load().(string)
	reason, fired := h.wd.reason(ready, fact.Epoch, failed, local)
	if fired {
		h.log.Printf("blockvolume: volume %s primary assignment epoch=%d completed no recovery work for %s: reporting unhealthy (%s)",
			h.cfg.VolumeID, h.wd.epoch(), h.wd.timeout, UnhealthyRecoveryStalled)
	}
	return reason
}

func (w *recoveryWatchdog) epoch() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.primaryEpoch
}

// CatchUpSince is when this replica was admitted as a supporting replica
// at its current epoch; zero when it is not supporting.
func (h *Host) CatchUpSince() time.Time {
	if h == nil || h.wd == nil {
		return time.Time{}
	}
	return h.wd.catchUpSince()
}

// LocalRecoveryHealthReason classifies a local durable open or replay
// failure into a typed unhealthy reason (#133). It returns "" for an
// error it cannot classify (recovery_stalled still covers that).
//
//   - wal_corrupt: the substrate found a WAL/extent integrity fault
//     (storage.RecoveryFailure kind WALIntegrity, or ErrWALIntegrityFault).
//   - io_error: the local storage could not be opened or read at startup:
//     kind SubstrateIO, any fs.PathError, io.ErrUnexpectedEOF or EIO. This
//     is deliberately broad. A path error such as ENOENT, EACCES or EISDIR
//     is io_error too: it says the volume's local storage is unusable, NOT
//     that the physical disk is damaged. The underlying error is kept in
//     the readiness evidence and the log line, for diagnosis.
func LocalRecoveryHealthReason(err error) string {
	if err == nil {
		return ""
	}
	var rf *storage.RecoveryFailure
	if errors.As(err, &rf) {
		switch rf.Kind {
		case storage.StorageRecoveryFailureWALIntegrity:
			return UnhealthyWALCorrupt
		case storage.StorageRecoveryFailureSubstrateIO:
			return UnhealthyIOError
		}
	}
	if errors.Is(err, storage.ErrWALIntegrityFault) {
		return UnhealthyWALCorrupt
	}
	var pathErr *fs.PathError
	if errors.As(err, &pathErr) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, syscall.EIO) {
		return UnhealthyIOError
	}
	return ""
}

// ReportLocalRecoveryFailure records why local durable recovery failed,
// classified by LocalRecoveryHealthReason, and returns the reason. A
// primary-assigned replica then reports it at once (#133). It holds until
// ClearLocalReadinessBlock (a later clean recovery).
func (h *Host) ReportLocalRecoveryFailure(err error) string {
	reason := LocalRecoveryHealthReason(err)
	h.localRecoveryReason.Store(reason)
	if reason != "" {
		h.log.Printf("blockvolume: volume %s local durable open/recovery failed (%s): %v; a primary assignment reports it as unhealthy", h.cfg.VolumeID, reason, err)
	}
	return reason
}

// rebuildRetainedBase: this host's replica listener refused its last
// rebuild for a retained BASE (it reports it until a rebuild completes).
func (h *Host) rebuildRetainedBase() bool {
	h.selfFenceMu.Lock()
	f := h.selfFence
	h.selfFenceMu.Unlock()
	// The self-fence object is this host's replica listener
	// (*transport.ReplicaListener, installed by SetSelfFence), which latches
	// the refusal.
	r, ok := f.(interface{ RebuildRetainedBase() string })
	return ok && r.RebuildRetainedBase() != ""
}

// StoreStopped says why this replica of a replicated volume serves nothing and
// cannot be made the primary: a write or a sync of its local store failed, and
// the store takes nothing more in this process. It is "" while the store goes on,
// and on a primary that no other replica can replace now: the guest gets the
// error, and its reads go on. Once it names an error it does so for good: the
// others may be fenced against this primary by then.
func (h *Host) StoreStopped() string {
	s, ok := h.getReplication().(interface {
		LocalStoreStopped() error
		AnotherCanTakeOver(replicas int) bool
	})
	if !ok {
		return ""
	}
	err := s.LocalStoreStopped()
	if err == nil {
		return ""
	}
	if !h.steppedDown.Load() {
		if !h.supporting.Load() && !s.AnotherCanTakeOver(int(h.replicaCount.Load())) {
			return ""
		}
		if h.steppedDown.CompareAndSwap(false, true) {
			h.log.Printf("blockvolume: volume %s: the local store stopped after a disk error: %v; this replica serves nothing and cannot become the primary until the process starts again", h.cfg.VolumeID, err)
		}
	}
	return "the local store stopped after a disk error: " + err.Error()
}
