package storage

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// errVolumeClosed is returned by walAdmission.Acquire if the store
// closes while the caller is waiting.
// ErrWALPressureTimeout is retryable local admission pressure, not a substrate
// fault. Unwrap preserves existing WAL-full classification for callers.
var ErrWALPressureTimeout = fmt.Errorf("storage: admission wait timed out: %w", errWALFull)

var errVolumeClosed = errors.New("storage: volume closed during admission wait")

// walAdmission controls write admission based on WAL pressure
// watermarks. Limits concurrent writers via a counting semaphore
// and gates new admission when WAL usage exceeds configurable
// thresholds.
//
// Watermark behavior (faithful to V2 weed/storage/blockvol/wal_admission.go):
//
//   - below soft watermark: writes pass through immediately
//   - between soft and hard: writes admitted with a small delay
//     scaled by where in the soft band the pressure sits — gives
//     the flusher headroom and desynchronizes concurrent writers
//   - above hard watermark: new writes block until pressure drops
//     OR the deadline expires (errWALFull)
//
// One deadline governs the whole Acquire call. Time spent waiting
// for the hard watermark to clear reduces the budget available
// for semaphore acquisition.
type walAdmission struct {
	hardBlocked atomic.Bool // last head pressure sample; retained until a head observes capacity
	queueMu     sync.Mutex
	first, last *walAdmissionTicket
	active      *walAdmissionTicket // an admitted append cannot be preempted
	nextOrder   atomic.Uint64
	headVersion uint64
	sem         chan struct{} // counting semaphore for concurrent appenders
	walUsed     func() float64
	notifyFn    func() // wakes flusher
	softMark    float64
	hardMark    float64
	closedFn    func() bool
	faultFn     func() error // lock-free terminal fault lookup; nil for controllers without a store

	sleepFn func(time.Duration) // replaceable for tests
	// beforeFIFOBoundarySampleForTest, when set (tests only, before any
	// writer starts), runs in waitForTicket when its hold takes the fresh
	// sample at the stall boundary, before that sample takes the store lock.
	beforeFIFOBoundarySampleForTest func()

	softPressureWaitNs atomic.Int64
	hardPressureWaitNs atomic.Int64
}

type walAdmissionConfig struct {
	MaxConcurrent int
	SoftWatermark float64
	HardWatermark float64
	WALUsedFn     func() float64
	NotifyFn      func()
	ClosedFn      func() bool
	FaultFn       func() error
}

// newWALAdmission constructs an admission controller. Caller must
// set every capacity/lifetime field of cfg; FaultFn is optional. Behavior mirrors
// V2's weed/storage/blockvol/wal_admission.go NewWALAdmission:
// passing a zero watermark or nil NotifyFn/ClosedFn is a bug, not
// a shortcut.
func newWALAdmission(cfg walAdmissionConfig) *walAdmission {
	return &walAdmission{
		sem:      make(chan struct{}, cfg.MaxConcurrent),
		walUsed:  cfg.WALUsedFn,
		notifyFn: cfg.NotifyFn,
		softMark: cfg.SoftWatermark,
		hardMark: cfg.HardWatermark,
		closedFn: cfg.ClosedFn,
		faultFn:  cfg.FaultFn,
		sleepFn:  time.Sleep,
	}
}

// PressureState returns "hard", "soft", or "normal" based on current WAL usage.
func (a *walAdmission) PressureState() string {
	used := a.walUsed()
	if used >= a.hardMark {
		return "hard"
	}
	if used >= a.softMark {
		return "soft"
	}
	return "normal"
}

func (a *walAdmission) SoftPressureWaitNs() int64 { return a.softPressureWaitNs.Load() }
func (a *walAdmission) HardPressureWaitNs() int64 { return a.hardPressureWaitNs.Load() }
func (a *walAdmission) SoftMark() float64         { return a.softMark }
func (a *walAdmission) HardMark() float64         { return a.hardMark }

// Acquire blocks until a write slot is available or the deadline
// expires. Returns errWALFull on timeout, errVolumeClosed if the
// store closes during the wait.
func (a *walAdmission) Acquire(timeout time.Duration) error {
	return a.acquireContext(context.Background(), timeout, nil)
}

func (a *walAdmission) acquireContext(ctx context.Context, timeout time.Duration, sample func() (float64, error)) error {
	contextual := sample != nil
	if sample == nil {
		sample = func() (float64, error) { return a.walUsed(), nil }
	}
	if err := ctx.Err(); err != nil {
		if fault := a.terminalFault(); fault != nil {
			return fault
		}
		return a.commandWaitError(ctx, admissionContextError(err))
	}
	hold := admissionHold(ctx, a)
	if hold != nil {
		started := time.Now()
		defer func() { hold.waitNanos += time.Since(started).Nanoseconds(); hold.endWait() }()
	}
	deadline := &time.Timer{}
	if timeout > 0 || hold == nil {
		deadline = time.NewTimer(timeout)
		defer deadline.Stop()
	}
	ticket := a.enqueueTicket(admissionArrival(ctx, a))
	granted := false
	defer func() {
		if !granted {
			a.removeTicket(ticket)
		}
	}()

retry:
	for {
		if err := a.waitForTicket(ctx, deadline, ticket, contextual); err != nil {
			return err
		}

		first, _, version := a.headState(ticket)
		if !first {
			continue
		}
		pressure, err := sample()
		if err != nil {
			return err
		}

		a.hardBlocked.Store(pressure >= a.hardMark)
		// Hard watermark: wait for flusher to drain before competing
		// for the semaphore.
		if pressure >= a.hardMark {
			if hold != nil {
				hold.start()
			}
			a.notifyFn()
			hardStart := time.Now()
			for {
				if first, _, current := a.headState(ticket); !first || current != version {
					a.hardPressureWaitNs.Add(time.Since(hardStart).Nanoseconds())
					continue retry
				}
				if hold != nil {
					if err := hold.check(a.belowHard(sample)); err != nil {
						return err
					}
				}
				pressure, err = sample()
				if err != nil {
					return err
				}
				a.hardBlocked.Store(pressure >= a.hardMark)
				if pressure < a.hardMark {
					break
				}
				if err := a.terminalFault(); err != nil {
					a.hardPressureWaitNs.Add(time.Since(hardStart).Nanoseconds())
					return err
				}
				if !contextual && a.closedFn() {
					a.hardPressureWaitNs.Add(time.Since(hardStart).Nanoseconds())
					return errVolumeClosed
				}
				a.notifyFn()
				select {
				case <-ctx.Done():
					a.hardPressureWaitNs.Add(time.Since(hardStart).Nanoseconds())
					if err := a.terminalFault(); err != nil {
						return err
					}
					return a.commandWaitError(ctx, admissionContextError(ctx.Err()))
				case <-deadline.C:
					a.hardPressureWaitNs.Add(time.Since(hardStart).Nanoseconds())
					if err := a.terminalFault(); err != nil {
						return err
					}
					return a.commandWaitError(ctx, ErrWALPressureTimeout)
				default:
				}
				a.sleepFn(2 * time.Millisecond)
			}
			a.hardPressureWaitNs.Add(time.Since(hardStart).Nanoseconds())
			// Pressure dropped — fall through to semaphore acquisition.
		} else if pressure >= a.softMark {
			// Soft watermark: small delay to desynchronize writer herd.
			a.notifyFn()
			scale := (pressure - a.softMark) / (a.hardMark - a.softMark)
			if scale > 1 {
				scale = 1
			}
			// Scale: softMark→0ms, hardMark→5ms.
			delay := time.Duration(scale * 5 * float64(time.Millisecond))
			if delay > 0 {
				softStart := time.Now()
				a.sleepFn(delay)
				a.softPressureWaitNs.Add(time.Since(softStart).Nanoseconds())
			}
		}

		// Revalidate queue authority at the capacity grant: an older command's
		// next batch may have entered while this invocation sampled or slept.
		if a.tryGrantTicket(ticket, version) {
			granted = true
			return nil
		}
		if first, _, current := a.headState(ticket); first && current == version {
			// A semaphore-only waiter still yields to cancellation, Close and
			// terminal-fault sampling; it must not busy-spin on a full token set.
			select {
			case <-ctx.Done():
				return a.commandWaitError(ctx, admissionContextError(ctx.Err()))
			case <-deadline.C:
				return a.commandWaitError(ctx, ErrWALPressureTimeout)
			case <-time.After(5 * time.Millisecond):
			}
			if err := a.terminalFault(); err != nil {
				return err
			}
			if !contextual && a.closedFn() {
				return errVolumeClosed
			}
		}
	}
}

// belowHard reports, from a fresh sample, whether the WAL is below the hard
// mark: the space a held command waits for is free even while the flush cycle
// that freed it has not yet recorded its reclaim. A sample that fails (a fault
// or the command cap it met) returns its error, for the hold to answer.
func (a *walAdmission) belowHard(sample func() (float64, error)) func() (bool, error) {
	return func() (bool, error) {
		pressure, err := sample()
		if err != nil {
			return false, err
		}
		return pressure < a.hardMark, nil
	}
}

// Release returns a write slot to the semaphore.
func (a *walAdmission) Release() {
	<-a.sem
	a.queueMu.Lock()
	a.active = nil
	a.unlinkTicketLocked(a.first)
	a.queueMu.Unlock()
}

// terminalFault is sampled only on waiting paths. The store supplies its atomic
// latch lookup; this does not acquire a store lock or perform persistence I/O.
func (a *walAdmission) terminalFault() error {
	if a.faultFn != nil {
		return a.faultFn()
	}
	return nil
}

func admissionContextError(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return ErrWALPressureTimeout
	}
	return err
}
