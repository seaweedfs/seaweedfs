package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/host/volume"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// THE WAY OUT AFTER A DISK FAULT. The supervisor ends the process and waits for
// nobody: the owner of the volume hangs in every row, in the call that met the
// fault, and never returns. The clock is the test's.
func TestADiskFaultEndsTheProcessAlone(t *testing.T) {
	failed := errors.New("the hold's disk is full")
	const never = time.Duration(-1)
	for _, c := range []struct {
		name  string
		takes time.Duration // of the writing of the hold
		err   error
		stop  time.Duration // a stop from outside, after the fault; 0: none
		code  int
		after time.Duration // the process is gone at the latest
	}{
		{"written at once", 0, nil, 0, 74, 2 * time.Second},
		{"written after 9 s", 9 * time.Second, nil, 0, 74, 11 * time.Second},
		{"written after 9 s, with a stop from outside", 9 * time.Second, nil, time.Second, 74, 11 * time.Second},
		{"written after 11 s", 11 * time.Second, nil, 0, 75, 11 * time.Second},
		{"cannot be written", 0, failed, 0, 75, 2 * time.Second},
		{"never ends", never, nil, 0, 75, 11 * time.Second},
		{"never ends, with a stop from outside", never, nil, time.Second, 75, 11 * time.Second},
	} {
		t.Run(c.name, func(t *testing.T) {
			root, journal := t.TempDir(), stderrFile(t)
			synctest.Test(t, func(t *testing.T) {
				f := flags{namedVolume: "n", volumeID: "n", durableRoot: root, wishFile: "w"}
				ctx, stop := context.WithCancel(context.Background())
				hang := make(chan struct{})
				defer func() { stop(); close(hang); pass(t, time.Minute) }()
				var held, unknown, cut, back atomic.Int64
				var told atomic.Pointer[time.Time]
				start := time.Now()
				ended := make(chan int, 1)
				go func() {
					ended <- superviseProcessFor(ctx, f, func(e *processExit) int {
						ok := e.diskFault(faultEnd{
							write: func() error {
								if c.takes == never {
									<-hang
								}
								pass(t, c.takes)
								return c.err
							},
							told: func(ok bool) {
								at := time.Now()
								told.Store(&at)
								if ok {
									held.Add(1)
								} else {
									unknown.Add(1)
								}
							},
							cut: func() {
								cut.Add(1)
								if since := time.Since(*told.Load()); held.Load() == 1 && since != faultAnswerTime {
									t.Errorf("the connections are cut %s after the news; want %s, for the answers", since, faultAnswerTime)
								}
							},
						})
						if ok {
							back.Add(1)
						} else if cut.Load() == 0 {
							t.Error("the call is back before the connections are cut")
						}
						<-hang // the owner never comes to its close
						return 0
					})
				}()
				if c.stop != 0 {
					time.AfterFunc(c.stop, stop)
				}
				var code int
				select {
				case code = <-ended:
				case <-time.After(time.Minute):
					t.Fatal("the process does not end by itself")
				}
				if took := time.Since(start); code != c.code || took > c.after {
					t.Errorf("exit %d after %s; want %d after at most %s", code, took, c.code, c.after)
				}
				// The exit is chosen, and the process may still be there: one that
				// hangs in a disk call is. What comes now changes nothing.
				pass(t, 20*time.Second)
				want := [4]int64{1, 0, 1, 1} // held: told so, the call that met the fault goes on to its error, and then no guest waits here
				if c.code == 75 {
					want = [4]int64{0, 1, 1, 0} // its error would name the fault
				}
				if got := [4]int64{held.Load(), unknown.Load(), cut.Load(), back.Load()}; got != want {
					t.Errorf("told held, told not known, connections cut, the call may go on: %v; want %v", got, want)
				}
				wantExit(t, f, journal, c.code)
			})
		})
	}
}

// The end after a disk fault starts no ordinary shutdown: that one closes the target
// and the store, and its last cut may write the record. What starts it is the end of
// the volume's context. Every other end does end it. The clock is a real one here.
func TestTheEndAfterADiskFaultStartsNoShutdown(t *testing.T) {
	stderrFile(t)
	t.Cleanup(func() { signal.Reset(syscall.SIGINT, syscall.SIGTERM) })
	hang := make(chan struct{})
	t.Cleanup(func() { close(hang) })
	fault := func(write func() error) func(*processExit) {
		return func(e *processExit) { e.diskFault(faultEnd{write: write, told: func(bool) {}, cut: func() {}}) }
	}
	type anEnd struct {
		name     string
		ends     func(*processExit)
		code     int
		shutdown bool
	}
	ends := []anEnd{
		{"the hold is written", fault(func() error { return nil }), 74, false},
		{"the hold hangs", fault(func() error { <-hang; return nil }), 75, false},
		{"another end", func(e *processExit) { e.choose(workspaceExit{code: 75, reason: "binding_lost"}) }, 75, true},
	}
	codes, began := make([]chan int, len(ends)), make([]chan struct{}, len(ends))
	for i, c := range ends { // side by side: the second takes the whole time of a hold
		codes[i], began[i] = make(chan int, 1), make(chan struct{})
		f := flags{namedVolume: "n", volumeID: "n", durableRoot: t.TempDir(), wishFile: "w"}
		go func() {
			codes[i] <- runWork(f, func(e *processExit) int {
				go c.ends(e) // as a call of the store does
				<-e.parent.Done()
				close(began[i])
				<-hang
				return 0
			})
		}()
	}
	ctx, cancel := waits.Deadline(t, t.Context(), time.Minute)
	defer cancel()
	for i, c := range ends {
		code, err := waits.Recv(ctx, "the process's end: "+c.name, codes[i])
		if err != nil {
			t.Fatal(err)
		}
		if code != c.code {
			t.Errorf("%s: exit %d; want %d", c.name, code, c.code)
		}
		if c.shutdown {
			if err := waits.Closed(ctx, "the shutdown after "+c.name, began[i]); err != nil {
				t.Error(err)
			}
			continue
		}
		if err := waits.Absent(ctx, "a shutdown", 300*time.Millisecond, func() bool {
			select {
			case <-began[i]:
				return true
			default:
				return false
			}
		}); err != nil {
			t.Errorf("%s: the ordinary shutdown has begun at the end after a disk fault: %v", c.name, err)
		}
	}
}

// The first outcome of a process stands, but not over a disk fault: a stop that
// has chosen 0, its last cut is confirmed, does not end with 0 when the disk
// fails in its close. Nor does one that has chosen anything else. And nobody was
// told of the 0: what is in the journal cannot be taken back.
func TestADiskFaultInTheCloseIsTheExit(t *testing.T) {
	for _, chosen := range []workspaceExit{{reason: "stop_covered"}, {code: 75, reason: "binding_lost"}, {reason: "named_detached"}} {
		t.Run(chosen.reason, func(t *testing.T) {
			root, journal := t.TempDir(), stderrFile(t)
			synctest.Test(t, func(t *testing.T) {
				f := flags{namedVolume: "n", volumeID: "n", durableRoot: root, wishFile: "w"}
				hang := make(chan struct{})
				defer func() { close(hang); pass(t, time.Minute) }()
				code := superviseProcessFor(context.Background(), f, func(e *processExit) int {
					e.choose(chosen)
					pass(t, time.Second)
					e.diskFault(faultEnd{write: func() error { return nil }, told: func(bool) {}, cut: func() {}})
					<-hang
					return 0
				})
				if code != 74 {
					t.Errorf("exit %d; want 74", code)
				}
				wantExit(t, f, journal, 74)
			})
		})
	}
}

// The boundary between "in time" and "late", also for a supervisor that looks
// long after both have happened.
func TestTheHoldIsInTimeOrItIsNot(t *testing.T) {
	failed := errors.New("the hold's disk is full")
	closed := time.Now()
	for _, c := range []struct {
		name string
		took time.Duration
		err  error
		held bool
	}{
		{"before the end of the time", faultHoldLimit - 1, nil, true},
		{"at its end", faultHoldLimit, nil, false}, // in time is before it, whoever comes first
		{"after it", faultHoldLimit + 1, nil, false},
		{"in time, with an error", 0, failed, false},
	} {
		at := closed.Add(c.took)
		late := holdOutcome{by: closed.Add(faultHoldLimit)} // timer and supervisor look after the write
		late.written(at, c.err)
		if held := late.timeUp(); held != c.held {
			t.Errorf("written %s, the supervisor late: held %t; want %t", c.name, held, c.held)
		}
		first := holdOutcome{by: closed.Add(faultHoldLimit)} // it has decided; what comes then changes nothing
		if first.timeUp() {
			t.Errorf("written %s: held before it was written", c.name)
		}
		first.written(at, c.err)
		if first.timeUp() {
			t.Errorf("written %s, after the supervisor had decided: held; want not", c.name)
		}
	}
}

// Under the manager an end is told once, when all is over: 0 only if the volume
// was closed. A close that does not come back can still meet a fault, and leaves
// the guard. Without the manager all is as before: the chosen 0 stands.
func TestAManagedStopIsCleanOnlyWhenItIsOver(t *testing.T) {
	for _, c := range []struct {
		name, wish string
		hangs      bool
		code       int
		reason     string
	}{
		{"closed", "w", false, 0, "stop_covered"},
		{"the close hangs", "w", true, 75, "not_clean"},
		{"the close hangs, no manager", "", true, 0, "stop_covered"},
	} {
		t.Run(c.name, func(t *testing.T) {
			root, journal := t.TempDir(), stderrFile(t)
			synctest.Test(t, func(t *testing.T) {
				f := flags{namedVolume: "n", volumeID: "n", durableRoot: root, wishFile: c.wish}
				hang := make(chan struct{})
				defer func() { close(hang); pass(t, time.Minute) }()
				code := superviseProcessFor(context.Background(), f, func(e *processExit) int {
					e.choose(workspaceExit{reason: "stop_covered"})
					if c.hangs {
						<-hang
					}
					return 0
				})
				if code != c.code {
					t.Errorf("exit %d; want %d", code, c.code)
				}
				r := wantEnd(t, f, journal, c.code, c.reason)
				if c.code == 75 && !strings.Contains(r.Detail, "stop_covered") {
					t.Errorf("the record of the end does not say what the stop had proved: %q", r.Detail)
				}
			})
		})
	}
}

// pass lets d go by on the clock of the synctest bubble. Nobody waits for real.
func pass(t *testing.T, d time.Duration) {
	select {
	case <-time.After(d):
	case <-t.Context().Done():
	}
}

// stderrFile is what the process says from here on.
func stderrFile(t *testing.T) string {
	t.Helper()
	f, err := os.Create(filepath.Join(t.TempDir(), "journal"))
	if err != nil {
		t.Fatal(err)
	}
	real := os.Stderr
	os.Stderr = f
	t.Cleanup(func() { os.Stderr = real; _ = f.Close() })
	return f.Name()
}

// wantExit: only a hold that is written down may be named.
func wantExit(t *testing.T, f flags, journal string, code int) {
	t.Helper()
	reason := "disk_fault_held"
	if code == 75 {
		reason = "not_clean"
	}
	wantEnd(t, f, journal, code, reason)
}

// The close has one time, set when the end is chosen, and the close itself looks at
// it. A supervisor that runs only 5 s later changes nothing: a close that ended at
// that time or after it is late, and guard and lock stay.
func TestTheCloseKeepsItsTimeWhoeverRunsLate(t *testing.T) {
	const late = 5 * time.Second
	for _, c := range []struct {
		name   string
		chosen workspaceExit
		takes  time.Duration
		code   int
		reason string
	}{
		{"a detach, right before", workspaceExit{reason: "named_detached"}, namedDetachedCloseBound - 1, 0, "named_detached"},
		{"a detach, right at it", workspaceExit{reason: "named_detached"}, namedDetachedCloseBound, 75, "not_clean"},
		{"a stop, right before", workspaceExit{reason: "stop_covered"}, volume.WorkspaceDrainTimeout - 1, 0, "stop_covered"},
		{"a stop, right after", workspaceExit{reason: "stop_covered"}, volume.WorkspaceDrainTimeout + 1, 75, "not_clean"},
	} {
		t.Run(c.name, func(t *testing.T) {
			if runtime.GOOS == "windows" && c.code != 0 {
				t.Skip("the lock stays, and an open file cannot be removed there")
			}
			root, locks, journal := t.TempDir(), t.TempDir(), stderrFile(t)
			guard := filepath.Join(t.TempDir(), "guard")
			hold := new(durable.HostHold)
			if err := errors.Join(hold.Take(locks, "n"), hold.Guard(guard, true)); err != nil {
				t.Fatal(err)
			}
			synctest.Test(t, func(t *testing.T) {
				f := flags{namedVolume: "n", volumeID: "n", durableRoot: root, wishFile: "w"}
				e := newProcessExit(context.Background())
				e.named, e.managed = true, true
				e.hold.Store(hold)
				code := e.supervise(f, func() int { // the supervisor is not run before the close is long over
					e.choose(c.chosen)
					pass(t, c.takes)
					hold.End()
					pass(t, late)
					return e.chosen.code
				})
				if code != c.code {
					t.Errorf("exit %d; want %d", code, c.code)
				}
				wantEnd(t, f, journal, c.code, c.reason)
			})
			defer runtime.KeepAlive(hold)
			_, err := os.Lstat(guard)
			next := new(durable.HostHold)
			second := next.Take(locks, "n") // a start beside this process, which is still there
			next.End()
			if clean := c.code == 0; clean != errors.Is(err, os.ErrNotExist) || clean != (second == nil) {
				t.Errorf("the guard: %v; a second start: %v; want both let go: %t", err, second, clean)
			}
			if second != nil && !errors.Is(second, storage.ErrWALStoreLocked) {
				t.Errorf("a second start: %v; want %v", second, storage.ErrWALStoreLocked)
			}
		})
	}
}

// wantEnd reads the record of the last end and the journal, which has one line of
// an end and no other.
func wantEnd(t *testing.T, f flags, journal string, code int, reason string) (r holderExitRecord) {
	t.Helper()
	b, err := os.ReadFile(lastExitPath(f))
	if err == nil {
		err = json.Unmarshal(b, &r)
	}
	if err != nil || r.Code != code || r.Reason != reason {
		t.Errorf("the record of the end: %d %s, %v; want %d %s", r.Code, r.Reason, err, code, reason)
	}
	said, err := os.ReadFile(journal)
	if want := fmt.Sprintf("exiting status=%d reason=%s ", code, reason); err != nil || strings.Count(string(said), "exiting status=") != 1 || !strings.Contains(string(said), want) {
		t.Errorf("the journal: %v, %q; want one end, %q", err, said, want)
	}
	return r
}

// The close hangs, and the supervisor hears of the choice only when half of the
// close's time, or more than all of it, is over. The process ends at that time
// and not a whole limit later.
func TestALateSupervisorWaitsNoLongerForTheClose(t *testing.T) {
	for _, chosen := range []workspaceExit{{reason: "named_detached"}, {reason: "stop_covered"}} {
		limit := closeLimit(chosen)
		for _, late := range []time.Duration{0, limit / 2, limit + time.Second} {
			t.Run(fmt.Sprintf("%s, %s late", chosen.reason, late), func(t *testing.T) {
				root, journal := t.TempDir(), stderrFile(t)
				synctest.Test(t, func(t *testing.T) {
					f := flags{namedVolume: "n", volumeID: "n", durableRoot: root, wishFile: "w"}
					e := newProcessExit(context.Background())
					e.named, e.managed = true, true
					e.hold.Store(new(durable.HostHold))
					began := time.Now()
					code := e.supervise(f, func() int {
						e.choose(chosen)
						pass(t, late)
						return e.ordinary(context.Background(), f, func(*processExit) int { <-t.Context().Done(); return 0 })
					})
					if took := time.Since(began); took != max(limit, late) {
						t.Errorf("it ended %s after the choice; want %s", took, max(limit, late))
					}
					if code != 75 {
						t.Errorf("exit %d; want 75", code)
					}
					wantEnd(t, f, journal, 75, "not_clean")
				})
			})
		}
	}
}
