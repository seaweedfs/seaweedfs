package volume

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// detachHandleProvider is a provider whose manual cuts and plain detach run
// until released. Its plain detach first waits for gate (the capture lock a
// running manual cut holds), then reports each value on step as one of its
// own final cut's steps, and ends on release. It counts preemptions.
type detachHandleProvider struct {
	handleCutProvider
	gate      chan struct{}
	step      chan struct{}
	release   chan struct{}
	preempted atomic.Int32
}

func (p *detachHandleProvider) DetachVolumePlain(ctx context.Context, volumeID string) (storage.ChunkCutResult, uint64, error) {
	select {
	case <-p.gate:
	case <-ctx.Done():
		return storage.ChunkCutResult{}, 0, ctx.Err()
	}
	storage.CutCaptureAdmitted(ctx) // the capture lock is this detach's
	for {
		select {
		case <-p.step:
			storage.ReportCutObjectVerified(ctx)
		case <-p.release:
			return storage.ChunkCutResult{H: 21}, 21, nil
		case <-ctx.Done():
			return storage.ChunkCutResult{}, 0, ctx.Err()
		}
	}
}

func (p *detachHandleProvider) PreemptScheduledCapture(string) bool {
	p.preempted.Add(1)
	return true
}

func newDetachHandleProvider() *detachHandleProvider {
	return &detachHandleProvider{gate: make(chan struct{}), step: make(chan struct{}), release: make(chan struct{})}
}

func detachControl(p *detachHandleProvider) *chunkControl {
	return NewChunkControl(p, nil, chunkstore.VolumeRef{}).(*chunkControl)
}

func handleSequence(c *chunkControl, h *manualCutHandle) uint64 {
	c.opMu.Lock()
	ctx := h.ctx
	c.opMu.Unlock()
	return storage.CutProgressSequence(ctx)
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal(what)
		}
	}
}

// The detach slot is reserved outside the manual cut handles: with all four
// manual cut handles live, a stop (an observed plain detach) is still
// admitted and completes.
func TestAStopWithFourLiveManualCutHandlesSucceeds(t *testing.T) {
	p := newDetachHandleProvider()
	p.work = func(context.Context) (storage.ChunkCutResult, error) { return storage.ChunkCutResult{H: 7}, nil }
	c := detachControl(p)
	defer c.closeSnapshotOperations(context.Background())
	for i := 0; i < manualCutHandleLimit; i++ {
		h, err := c.startManualCut(context.Background(), "v1", 0, time.Minute, time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		<-h.done
	}
	if _, err := c.startManualCut(context.Background(), "v1", 0, time.Minute, time.Time{}); err == nil {
		t.Fatal("setup: a fifth manual cut was admitted")
	}
	close(p.gate)
	h, err := c.startPlainDetach("v1", time.Minute, time.Time{})
	if err != nil {
		t.Fatalf("a stop with four live manual cut handles: %v, want admitted (the reserved detach slot)", err)
	}
	close(p.release)
	<-h.done
	if h.err != nil || h.detach.CutLSN != 21 {
		t.Fatalf("the stop: %+v %v, want completed", h.detach, h.err)
	}
}

// A stop during a running manual cut never preempts it: it waits behind it,
// and its sequence rises with each of that cut's completed steps and once at
// that cut's end, then with its own final cut's steps; it completes after.
func TestAStopDuringARunningManualCutWaitsAndKeepsRising(t *testing.T) {
	p := newDetachHandleProvider()
	manualStep, manualRelease := make(chan struct{}), make(chan struct{})
	p.work = func(ctx context.Context) (storage.ChunkCutResult, error) {
		for {
			select {
			case <-manualStep:
				storage.ReportCutObjectVerified(ctx)
			case <-manualRelease:
				return storage.ChunkCutResult{H: 9}, nil
			case <-ctx.Done():
				return storage.ChunkCutResult{}, ctx.Err()
			}
		}
	}
	c := detachControl(p)
	defer c.closeSnapshotOperations(context.Background())
	manual, err := c.startManualCut(context.Background(), "v1", 0, time.Minute, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	stop, err := c.startPlainDetach("v1", time.Minute, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	for want := uint64(1); want <= 2; want++ {
		manualStep <- struct{}{}
		waitUntil(t, "the waiting stop's sequence follows the manual cut's steps", func() bool { return handleSequence(c, stop) == want })
	}
	close(manualRelease)
	<-manual.done
	waitUntil(t, "the waiting stop's sequence rises at the manual cut's end", func() bool { return handleSequence(c, stop) == 3 })
	close(p.gate) // the manual cut released the capture lock
	p.step <- struct{}{}
	waitUntil(t, "the stop's own final cut raises its sequence", func() bool { return handleSequence(c, stop) == 4 })
	close(p.release)
	<-stop.done
	if stop.err != nil {
		t.Fatalf("the stop after the manual cut: %v", stop.err)
	}
	if n := p.preempted.Load(); n != 0 {
		t.Fatalf("the stop preempted %d time(s) while a manual cut ran, want never", n)
	}
}

// With no manual cut running, a stop preempts the running scheduled cut (the
// provider cancels it; its staged uploads are reused by the stop's final cut).
func TestAStopPreemptsARunningScheduledCut(t *testing.T) {
	p := newDetachHandleProvider()
	c := detachControl(p)
	defer c.closeSnapshotOperations(context.Background())
	close(p.gate)
	stop, err := c.startPlainDetach("v1", time.Minute, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	if n := p.preempted.Load(); n != 1 {
		t.Fatalf("preemptions at the stop's admission: %d, want 1", n)
	}
	close(p.release)
	<-stop.done
}

// Over HTTP a progressing observed plain detach answers in_progress with its
// id once its window passes without an answer, and the shared status route answers the detach's terminal body
// with that id. A second concurrent stop is refused retryably.
func TestAnObservedPlainDetachIsPolledOnTheCutStatusRoute(t *testing.T) {
	p := newDetachHandleProvider()
	c := detachControl(p)
	defer c.closeSnapshotOperations(context.Background())
	s := chunkServer(t, c, true)
	close(p.gate)
	feeding := make(chan struct{})
	go func() {
		for {
			select {
			case p.step <- struct{}{}:
				time.Sleep(50 * time.Millisecond)
			case <-feeding:
				return
			}
		}
	}()
	w := serve(t, s, http.MethodPost, "/chunk/detach", `{"volumeID":"v1","plain":true,"timeoutMs":1000}`, "")
	var a struct {
		Code   string `json:"code"`
		CutID  string `json:"cutID"`
		CutLSN uint64 `json:"cutLSN"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &a); err != nil || w.Code != http.StatusAccepted || a.Code != "in_progress" || a.CutID == "" {
		t.Fatalf("an observed plain detach: %d %s, want 202 in_progress with an id", w.Code, w.Body)
	}
	if w2 := serve(t, s, http.MethodPost, "/chunk/detach", `{"volumeID":"v1","plain":true,"timeoutMs":1000}`, ""); w2.Code == http.StatusOK || w2.Code == http.StatusAccepted {
		t.Fatalf("a second concurrent stop: %d %s, want refused", w2.Code, w2.Body)
	}
	close(feeding)
	close(p.release)
	var mu sync.Mutex
	waitUntil(t, "the detach's terminal answer", func() bool {
		mu.Lock()
		defer mu.Unlock()
		w := serve(t, s, http.MethodGet, "/chunk/cut?volumeID=v1&cutID="+a.CutID, "", "")
		return w.Code == http.StatusOK && json.Unmarshal(w.Body.Bytes(), &a) == nil && a.CutLSN == 21
	})
}

// scriptedDetachProvider answers each plain detach from its script, in order,
// repeating the last answer.
type scriptedDetachProvider struct {
	handleCutProvider
	mu        sync.Mutex
	script    []error
	calls     int
	readBacks bool // each unknown answer follows a completed read-back
}

func (p *scriptedDetachProvider) DetachReadBacks(string) uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.readBacks {
		return 0
	}
	return uint64(p.calls)
}

func (p *scriptedDetachProvider) DetachVolumePlain(ctx context.Context, volumeID string) (storage.ChunkCutResult, uint64, error) {
	p.mu.Lock()
	i := min(p.calls, len(p.script)-1)
	p.calls++
	err := p.script[i]
	p.mu.Unlock()
	if err != nil {
		return storage.ChunkCutResult{}, 0, err
	}
	return storage.ChunkCutResult{H: 33}, 33, nil
}

// A stop whose publish answer was lost (outcome unknown) is settled by the
// holder on the same handle: the detach runs again (its seal replay) and the
// handle ends with that definite outcome; no second handle.
func TestAStopWithALostPublishAnswerSettlesOnTheSameHandle(t *testing.T) {
	p := &scriptedDetachProvider{script: []error{durable.ErrDetachOutcomeUnknown, nil}}
	c := NewChunkControl(p, nil, chunkstore.VolumeRef{}).(*chunkControl)
	defer c.closeSnapshotOperations(context.Background())
	h, err := c.startPlainDetach("v1", time.Minute, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	<-h.done
	p.mu.Lock()
	calls := p.calls
	p.mu.Unlock()
	if h.err != nil || h.detach.CutLSN != 33 || calls != 2 {
		t.Fatalf("a stop with a lost publish answer: %+v %v after %d run(s), want settled to its outcome on the second", h.detach, h.err, calls)
	}
	c.opMu.Lock()
	n := c.handlesOfKindLocked(handleKindDetach)
	c.opMu.Unlock()
	if n != 1 {
		t.Fatalf("detach handles: %d, want the one handle", n)
	}
}

// A settlement that makes no progress for the window ends the handle with
// outcome_unknown, typed (not cut_stalled).
func TestAStopWhoseSettlementMakesNoProgressEndsTypedUnknown(t *testing.T) {
	p := &scriptedDetachProvider{script: []error{durable.ErrDetachOutcomeUnknown}}
	c := NewChunkControl(p, nil, chunkstore.VolumeRef{}).(*chunkControl)
	defer c.closeSnapshotOperations(context.Background())
	h, err := c.startPlainDetach("v1", 80*time.Millisecond, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-h.done:
	case <-time.After(5 * time.Second):
		t.Fatal("the unsettled stop never ended")
	}
	if _, code, _ := chunkErrorCode(h.err); code != chunkstore.CodeOutcomeUnknown {
		t.Fatalf("an unsettled stop: %v (code %q), want %s", h.err, code, chunkstore.CodeOutcomeUnknown)
	}
}

// A settlement whose read-backs complete (each finds the stop not published,
// and the retried publish's answer is lost again) outlives the window: each
// completed read-back is one step, renewing the window and raising the
// handle's sequence, until the outcome is decided (CutTime r8b Settle).
func TestAStopWhoseSettlementReadBacksCompleteOutlivesItsWindow(t *testing.T) {
	unknown := durable.ErrDetachOutcomeUnknown
	p := &scriptedDetachProvider{script: []error{unknown, unknown, unknown, unknown, unknown, unknown, unknown, unknown, nil}, readBacks: true}
	c := NewChunkControl(p, nil, chunkstore.VolumeRef{}).(*chunkControl)
	defer c.closeSnapshotOperations(context.Background())
	const window = 80 * time.Millisecond
	start := time.Now()
	h, err := c.startPlainDetach("v1", window, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-h.done:
	case <-time.After(5 * time.Second):
		t.Fatal("the settling stop never ended")
	}
	elapsed := time.Since(start)
	if h.err != nil || h.detach.CutLSN != 33 || elapsed <= window {
		t.Fatalf("a settlement with completed read-backs: %+v %v after %s, want decided past the %s window", h.detach, h.err, elapsed, window)
	}
	if seq := storage.CutProgressSequence(h.ctx); seq < 8 {
		t.Fatalf("handle sequence %d after 8 completed read-backs, want each to raise it", seq)
	}
}

// A stop queued behind a manual cut does not stall on its own window while it
// waits (CutTime DetachQ, NoQueuedStall): behind a manual cut whose legal
// silence outlasts the stop's window, the stop is admitted at that cut's end
// and completes.
func TestAStopQueuedBehindASilentManualCutDoesNotStall(t *testing.T) {
	p := newDetachHandleProvider()
	manualRelease := make(chan struct{})
	p.work = func(ctx context.Context) (storage.ChunkCutResult, error) {
		select {
		case <-manualRelease:
			return storage.ChunkCutResult{H: 9}, nil
		case <-ctx.Done():
			return storage.ChunkCutResult{}, ctx.Err()
		}
	}
	c := detachControl(p)
	defer c.closeSnapshotOperations(context.Background())
	manual, err := c.startManualCut(context.Background(), "v1", 0, 10*time.Second, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	const stopWindow = 80 * time.Millisecond
	stop, err := c.startPlainDetach("v1", stopWindow, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(4 * stopWindow) // the manual cut is silent, within its own window
	select {
	case <-stop.done:
		t.Fatalf("the queued stop ended while the manual cut was still valid: %v", stop.err)
	default:
	}
	close(manualRelease)
	<-manual.done
	close(p.gate)
	close(p.release)
	<-stop.done
	if stop.err != nil || stop.detach.CutLSN != 21 {
		t.Fatalf("the stop admitted after the manual cut: %+v %v, want completed", stop.detach, stop.err)
	}
}

// Detach priority (CutTime r8d): while a stop's handle is live, a manual
// cut is refused cut_busy naming the stop, both behind a running manual cut
// (at that cut's end, before the stop takes the lock) and with no blocker
// (between the handle's creation and its capture admission); the stop then
// completes.
func TestAManualCutIsRefusedWhileAStopIsLive(t *testing.T) {
	for _, queued := range []bool{true, false} {
		name := map[bool]string{true: "behind a manual cut", false: "no blocker"}[queued]
		t.Run(name, func(t *testing.T) {
			p := newDetachHandleProvider()
			release := make(chan struct{})
			p.work = func(ctx context.Context) (storage.ChunkCutResult, error) {
				select {
				case <-release:
					return storage.ChunkCutResult{H: 9}, nil
				case <-ctx.Done():
					return storage.ChunkCutResult{}, ctx.Err()
				}
			}
			c := detachControl(p)
			defer c.closeSnapshotOperations(context.Background())
			var m1 *manualCutHandle
			if queued {
				var err error
				if m1, err = c.startManualCut(context.Background(), "v1", 0, 10*time.Second, time.Time{}); err != nil {
					t.Fatal(err)
				}
			}
			stop, err := c.startPlainDetach("v1", 80*time.Millisecond, time.Time{})
			if err != nil {
				t.Fatal(err)
			}
			if queued {
				close(release)
				<-m1.done
			}
			_, err = c.startManualCut(context.Background(), "v1", 0, 10*time.Second, time.Time{})
			var busy *storage.CutBusyError
			if !errors.As(err, &busy) || busy.Reason != "detach_in_progress" || busy.CutID != stop.id {
				t.Fatalf("a manual cut while the stop is live: %v, want cut_busy detach_in_progress naming %s", err, stop.id)
			}
			close(p.gate)
			close(p.release)
			<-stop.done
			if stop.err != nil || stop.detach.CutLSN != 21 {
				t.Fatalf("the stop: %+v %v, want completed", stop.detach, stop.err)
			}
		})
	}
}

// Through the real provider: a stop queued behind a manual cut, whose own
// final cut then gets no store answers, ends cut_stalled within its window
// plus slack. Its hold ends at its capture admission inside the detach
// (NoSilentStall), not never.
func TestAStopQueuedBehindAManualCutStallsOnASilentFinalCut(t *testing.T) {
	ctx := context.Background()
	dp, fixture, st, _ := limitVolume(t)
	var silent atomic.Bool
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	fixture.Blobs.PutHook = func(ctx context.Context) error {
		if !silent.Load() {
			once.Do(func() { close(entered) })
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		<-ctx.Done() // the store does not answer the stop's final cut
		return ctx.Err()
	}
	if _, err := st.Write(0, make([]byte, 4096)); err != nil {
		t.Fatal(err)
	}
	c := NewChunkControl(dp, fixture.Catalog, fixture.Ref).(*chunkControl)
	defer c.closeSnapshotOperations(ctx)
	m1, err := c.startManualCut(ctx, "v1", 0, 10*time.Second, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	if err := awaitUploadOrEnd(entered, m1, 10*time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Write(32, bytes.Repeat([]byte{9}, 4096)); err != nil {
		t.Fatal(err)
	}
	const stopWindow = 300 * time.Millisecond
	stop, err := c.startPlainDetach("v1", stopWindow, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	silent.Store(true)
	close(release)
	select {
	case <-m1.done:
	case <-time.After(10 * time.Second):
		t.Fatal("the manual cut never ended after its uploads were answered")
	}
	select {
	case <-stop.done:
	case <-time.After(10 * time.Second):
		t.Fatal("the stop never ended over a silent final cut: its window stayed held")
	}
	if _, code, _ := chunkErrorCode(stop.err); code != "cut_stalled" {
		t.Fatalf("the stop over a silent final cut: %v (code %q), want cut_stalled", stop.err, code)
	}
}

// awaitUploadOrEnd waits until the manual cut h reaches its upload (entered)
// and reports an error, never a hang, when h ends first or limit passes.
func awaitUploadOrEnd(entered <-chan struct{}, h *manualCutHandle, limit time.Duration) error {
	select {
	case <-entered:
		return nil
	case <-h.done:
		return fmt.Errorf("the manual cut ended before its upload: %+v %v", h.result, h.err)
	case <-time.After(limit):
		return fmt.Errorf("the manual cut did not reach its upload within %s", limit)
	}
}

// The real-provider witness's setup wait ends with a report, not a hang,
// when the manual cut ends before its upload or never reaches it.
func TestAwaitUploadOrEndReportsAnEarlyEnd(t *testing.T) {
	ended := &manualCutHandle{done: make(chan struct{}), err: errors.New("expired before upload")}
	close(ended.done)
	if err := awaitUploadOrEnd(make(chan struct{}), ended, 5*time.Second); err == nil || !strings.Contains(err.Error(), "ended before its upload") {
		t.Fatalf("a manual cut that ended first: %v, want an early-end report", err)
	}
	running := &manualCutHandle{done: make(chan struct{})}
	if err := awaitUploadOrEnd(make(chan struct{}), running, 20*time.Millisecond); err == nil || !strings.Contains(err.Error(), "did not reach") {
		t.Fatalf("a manual cut that never uploads: %v, want a bounded report", err)
	}
	entered := make(chan struct{})
	close(entered)
	if err := awaitUploadOrEnd(entered, running, time.Second); err != nil {
		t.Fatalf("a manual cut that reached its upload: %v", err)
	}
}
