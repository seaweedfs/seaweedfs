package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

// runVerifyBounded runs verify and fails the test if it has not returned
// within bound: a held path is ended by the test itself, not only measured
// after it returned.
func runVerifyBounded(t *testing.T, bound time.Duration, args ...string) (int, string, string) {
	t.Helper()
	type result struct {
		code      int
		out, errs string
	}
	done := make(chan result, 1)
	joined := make(chan struct{})
	release := make(chan struct{})
	heldRelease = release // read by the held store calls of this run
	go func() {
		defer close(joined)
		code, out, errs := runChunk(append([]string{"verify"}, args...)...)
		done <- result{code, out, errs}
	}()
	// Registered after the fixture's cleanups, so it runs before them: every
	// held store call is released, then the command is joined before the
	// globals it reads are restored. A worker that survives its release stops
	// the test binary, so no later test runs beside it.
	t.Cleanup(func() {
		close(release)
		select {
		case <-joined:
			heldRelease = make(chan struct{}) // the next run starts unreleased
		case <-time.After(10 * time.Second):
			panic("a verify command survived the release of its held calls; stopping so no later test runs under restored globals")
		}
	})
	select {
	case r := <-done:
		return r.code, r.out, r.errs
	case <-time.After(bound):
		t.Fatalf("verify %v did not return within %s", args, bound)
		return 0, "", ""
	}
}

// heldRelease is closed by runVerifyBounded's cleanup: every held store call
// (and a stubbed start check) also returns on it, so the command can always
// be joined. It is never closed outside a bounded run.
var heldRelease = make(chan struct{})

// errHeldReleased is what a held call returns when the test releases it.
var errHeldReleased = errors.New("held call released by the test")

// verifyAnswer is verify's incomplete answer: the error body and the partial
// result.
type verifyAnswer struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
	Verify    struct {
		Complete   bool
		Incomplete string
	} `json:"verify"`
}

func decodeVerifyAnswer(t *testing.T, out string) verifyAnswer {
	t.Helper()
	var a verifyAnswer
	if err := json.Unmarshal([]byte(out), &a); err != nil {
		t.Fatalf("stdout is not a verify answer: %q (%v)", out, err)
	}
	return a
}

// slowStore answers every lookup after delay (a filer slower than the pass
// is long, never silent), and holds a lookup of stall until its context
// ends (a silent filer).
type slowStore struct {
	*manifestFixtureFiler
	delay time.Duration
	stall string
}

func (s slowStore) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	if s.stall != "" && path.Join(dir, name) == s.stall {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-heldRelease:
			return nil, errHeldReleased
		}
	}
	select {
	case <-time.After(s.delay):
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-heldRelease:
		return nil, errHeldReleased
	}
	return s.manifestFixtureFiler.LookupEntry(ctx, dir, name)
}

// --timeout is a no-progress window, not a bound on the pass: on a filer
// that answers each read within the window, a pass several windows long
// completes clean, at the names depth and at the data depth. (At the 1 TiB
// cap with 10 snapshots a default pass outlasts a fixed 600 s bound.)
func TestOpsChunk_VerifyTimeoutIsANoProgressWindow(t *testing.T) {
	for _, depth := range []string{"bindings", "data"} {
		t.Run(depth, func(t *testing.T) {
			mem, _ := verifyCLIFixture(t)
			store := slowStore{manifestFixtureFiler: mem, delay: 60 * time.Millisecond}
			dialChunkFiler = func(string, link.TLSFiles) (chunkstore.Filer, func() error, error) {
				return store, func() error { return nil }, nil
			}
			const window = 150 * time.Millisecond
			start := time.Now()
			code, out, errs := runChunk("verify", "--volume", "v1", "--master", "m:1", "--chunk-filer", "filer:18888", "--depth", depth, "--timeout", window.String())
			took := time.Since(start)
			if code != 0 || !decodeVerify(t, out).Complete {
				t.Fatalf("a %s pass of %s with each read inside the %s window: exit %d, out %q, err %q; want clean", depth, took, window, code, out, errs)
			}
			if took < 2*window {
				t.Fatalf("fixture: the pass took %s, not several windows of %s; the test proves nothing", took, window)
			}
		})
	}
}

// The window still ends a silent pass: a read that never answers fails the
// pass within about one window, as incomplete, naming the no-progress cause.
func TestOpsChunk_VerifyStopsAfterAWindowWithoutProgress(t *testing.T) {
	mem, chunk1 := verifyCLIFixture(t)
	store := slowStore{manifestFixtureFiler: mem, stall: chunk1}
	dialChunkFiler = func(string, link.TLSFiles) (chunkstore.Filer, func() error, error) {
		return store, func() error { return nil }, nil
	}
	code, out, errs := runVerifyBounded(t, 5*time.Second, "--volume", "v1", "--master", "m:1", "--chunk-filer", "filer:18888", "--depth", "data", "--timeout", "200ms")
	a := decodeVerifyAnswer(t, out)
	if code != chunkExitFailed || a.Verify.Complete || a.Code != chunkstore.CodeDeadlineExceeded || !a.Retryable || !strings.Contains(a.Message, "no object read completed") {
		t.Fatalf("a silent pass: exit %d, answer %+v, err %q; want incomplete, retryable deadline_exceeded naming the no-progress cause", code, a, errs)
	}
}

// --deadline bounds the whole pass even while it progresses.
func TestOpsChunk_VerifyDeadlineBoundsAProgressingPass(t *testing.T) {
	mem, _ := verifyCLIFixture(t)
	store := slowStore{manifestFixtureFiler: mem, delay: 60 * time.Millisecond}
	dialChunkFiler = func(string, link.TLSFiles) (chunkstore.Filer, func() error, error) {
		return store, func() error { return nil }, nil
	}
	code, out, errs := runVerifyBounded(t, 5*time.Second, "--volume", "v1", "--master", "m:1", "--chunk-filer", "filer:18888", "--timeout", "10s", "--deadline", "100ms")
	a := decodeVerifyAnswer(t, out)
	if code != chunkExitFailed || a.Verify.Complete || a.Code != chunkstore.CodeDeadlineExceeded || !a.Retryable || !strings.Contains(a.Message, "--deadline 100ms reached") {
		t.Fatalf("a progressing pass past its --deadline: exit %d, answer %+v, err %q; want incomplete, retryable deadline_exceeded naming the deadline", code, a, errs)
	}
	if code, _, _ := runChunk("verify", "--volume", "v1", "--chunk-filer", "filer:18888", "--deadline", "-1s"); code != 2 {
		t.Fatalf("a negative --deadline: exit %d, want usage (2)", code)
	}
}

// listStore delays (or, past stallAfter calls, holds until its context
// ends) every directory page the orphan scan reads, and holds the HEAD
// lookup numbered stallHead (the final confirmation is the last one).
type listStore struct {
	*manifestFixtureFiler
	pageDelay  time.Duration
	stallList  bool
	stallHead  int
	headLookup *int
	mu         *sync.Mutex
}

func (s listStore) ListEntries(ctx context.Context, dir, prefix, startAfter string, limit uint32) ([]*filerpb.Entry, error) {
	if s.stallList {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-heldRelease:
			return nil, errHeldReleased
		}
	}
	select {
	case <-time.After(s.pageDelay):
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-heldRelease:
		return nil, errHeldReleased
	}
	return s.manifestFixtureFiler.ListEntries(ctx, dir, prefix, startAfter, limit)
}

func (s listStore) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	if name == "HEAD" && s.stallHead > 0 {
		s.mu.Lock()
		*s.headLookup++
		n := *s.headLookup
		s.mu.Unlock()
		if n == s.stallHead {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-heldRelease:
				return nil, errHeldReleased
			}
		}
	}
	return s.manifestFixtureFiler.LookupEntry(ctx, dir, name)
}

func withListStore(t *testing.T, s listStore) {
	t.Helper()
	if s.mu == nil {
		s.mu, s.headLookup = &sync.Mutex{}, new(int)
	}
	dialChunkFiler = func(string, link.TLSFiles) (chunkstore.Filer, func() error, error) {
		return s, func() error { return nil }, nil
	}
}

// Each orphan-scan page renews the window: a scan whose pages each answer
// inside it completes, though the scan is longer than the window.
func TestOpsChunk_VerifyOrphanPagesRenewTheWindow(t *testing.T) {
	mem, _ := verifyCLIFixture(t)
	withListStore(t, listStore{manifestFixtureFiler: mem, pageDelay: 80 * time.Millisecond})
	const window = 150 * time.Millisecond
	start := time.Now()
	code, out, errs := runChunk("verify", "--volume", "v1", "--master", "m:1", "--chunk-filer", "filer:18888", "--orphans", "--timeout", window.String())
	took := time.Since(start)
	if code != 0 || !decodeVerify(t, out).Complete {
		t.Fatalf("an orphan scan of %s with each page inside the %s window: exit %d, out %q, err %q; want clean", took, window, code, out, errs)
	}
	// Longer than one window: without a renewal per page the window would
	// expire inside the scan.
	if took <= window+50*time.Millisecond {
		t.Fatalf("fixture: the scan took %s, not longer than the %s window; the test proves nothing", took, window)
	}
}

// A silent orphan scan, and a silent final HEAD confirmation, each end the
// pass within about one window, incomplete, naming the no-progress cause.
func TestOpsChunk_VerifySilentScanOrConfirmationNamesTheCause(t *testing.T) {
	for name, s := range map[string]listStore{
		"orphan scan":        {stallList: true},
		"final confirmation": {stallHead: 2},
	} {
		t.Run(name, func(t *testing.T) {
			mem, _ := verifyCLIFixture(t)
			s.manifestFixtureFiler = mem
			withListStore(t, s)
			code, out, errs := runVerifyBounded(t, 5*time.Second, "--volume", "v1", "--master", "m:1", "--chunk-filer", "filer:18888", "--orphans", "--timeout", "200ms")
			if code != chunkExitFailed {
				t.Fatalf("a silent %s: exit %d, out %q, err %q; want incomplete (1)", name, code, out, errs)
			}
			a := decodeVerifyAnswer(t, out)
			why := a.Message
			if a.Code == "" { // the final confirmation answers its partial result
				res := decodeVerify(t, out)
				if res.Complete {
					t.Fatalf("a silent %s: a complete result %+v", name, res)
				}
				why = res.Incomplete
			} else if a.Verify.Complete || a.Code != chunkstore.CodeDeadlineExceeded || !a.Retryable {
				t.Fatalf("a silent %s: answer %+v; want incomplete, retryable deadline_exceeded", name, a)
			}
			if !strings.Contains(why, "no object read completed") {
				t.Fatalf("a silent %s: incomplete reason %q does not name the no-progress cause", name, why)
			}
		})
	}
}

// --deadline bounds the single-filer start check too: a stalled check ends
// verify at the deadline, though --timeout is far longer, and names it.
func TestOpsChunk_VerifyDeadlineBoundsTheStartCheck(t *testing.T) {
	mem := chunkstore.NewMemFiler()
	prevDial, prevCheck := dialChunkFiler, checkSingleFiler
	t.Cleanup(func() { dialChunkFiler, checkSingleFiler = prevDial, prevCheck })
	dialChunkFiler = func(string, link.TLSFiles) (chunkstore.Filer, func() error, error) {
		return mem, func() error { return nil }, nil
	}
	checkSingleFiler = func(ctx context.Context, _ chunkstore.Filer) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-heldRelease:
			return errHeldReleased
		}
	}
	code, out, errs := runVerifyBounded(t, 5*time.Second, "--volume", "v1", "--chunk-filer", "filer:18888", "--timeout", "1m", "--deadline", "200ms")
	a := decodeVerifyAnswer(t, out)
	if code == 0 || !a.Retryable || !strings.Contains(a.Message, "--deadline 200ms reached") {
		t.Fatalf("a stalled start check past --deadline: exit %d, answer %+v, err %q; want a retryable refusal naming the deadline", code, a, errs)
	}
}

// The window's boundary, on a fake clock: a read just inside the window
// renews it; a read just past it, before any ticker check, expires it
// instead (it is never renewed) and the pass is cancelled with the
// no-progress cause.
func TestVerifyWatchRenewsOnlyInsideTheWindow(t *testing.T) {
	base := time.Now()
	for _, tc := range []struct {
		name    string
		at      time.Duration
		expired bool
	}{{"inside", 99 * time.Millisecond, false}, {"past", 101 * time.Millisecond, true}} {
		t.Run(tc.name, func(t *testing.T) {
			now := base
			var cause error
			w := newVerifyWatch(100*time.Millisecond, func() time.Time { return now }, func(c error) { cause = c })
			now = base.Add(tc.at)
			w.renew()
			if got := cause != nil; got != tc.expired || w.expired != tc.expired {
				t.Fatalf("a read at %s: expired %v, cancelled %v (%v); want %v", tc.at, w.expired, got, cause, tc.expired)
			}
			if tc.expired {
				if !errors.Is(cause, errVerifyStalled) {
					t.Fatalf("cancel cause %v, want errVerifyStalled", cause)
				}
				now = base.Add(tc.at + 10*time.Millisecond)
				w.renew()
				if !w.check() {
					t.Fatal("an expired window was renewed by a later read")
				}
				return
			}
			now = base.Add(tc.at + 99*time.Millisecond) // within the renewed window
			if w.check() {
				t.Fatal("a window renewed inside it expired before its new end")
			}
		})
	}
}

// A pass ended inside its final HEAD confirmations publishes no absence or
// reachability conclusion: with a real orphan planted, the control (no
// stall) reports it, and a stalled confirmation ends incomplete with
// OrphansChecked false and no ORPHAN or MISSING finding, naming the
// no-progress cause.
func TestOpsChunk_VerifyStalledConfirmationSuppressesOrphanConclusions(t *testing.T) {
	for _, stalled := range []bool{false, true} {
		t.Run(map[bool]string{false: "control", true: "stalled confirmation"}[stalled], func(t *testing.T) {
			mem, chunk1 := verifyCLIFixture(t)
			// A segment no reachable root names (the orphan scan covers roots
			// and segments).
			root := strings.TrimSuffix(chunk1, "/"+layout.NameChunk(1, bytes.Repeat([]byte{0x31}, 4096)).Path())
			c := layout.NameChunk(7, bytes.Repeat([]byte{0x77}, 4096))
			ownerID, err := layout.NewVolumeID() // the segment is never followed: any owner id
			if err != nil {
				t.Fatal(err)
			}
			_, segs, err := layout.Build(map[uint64]layout.Ref{7: {Owner: "v1", OwnerID: ownerID, Chunk: c}})
			if err != nil {
				t.Fatal(err)
			}
			for n, b := range segs {
				orphan := path.Join(root, n.Path())
				if err := mem.CreateEntry(context.Background(), path.Dir(orphan), &filerpb.Entry{Name: path.Base(orphan), Content: b}, true); err != nil {
					t.Fatal(err)
				}
			}
			s := listStore{manifestFixtureFiler: mem}
			if stalled {
				s.stallHead = 2
			}
			withListStore(t, s)
			code, out, errs := runVerifyBounded(t, 5*time.Second, "--volume", "v1", "--master", "m:1", "--chunk-filer", "filer:18888", "--orphans", "--timeout", "200ms")
			res := decodeVerify(t, out)
			orphans := 0
			for _, f := range res.Findings {
				if f.Class == layout.FindOrphan || f.Class == layout.FindMissing {
					orphans++
				}
			}
			if !stalled {
				if code != chunkExitFindings || !res.Complete || !res.OrphansChecked || orphans == 0 {
					t.Fatalf("control: exit %d, result %+v, err %q; want the planted orphan reported (exit 3)", code, res, errs)
				}
				return
			}
			if code != chunkExitFailed || res.Complete || res.OrphansChecked || orphans != 0 || !strings.Contains(res.Incomplete, "no object read completed") {
				t.Fatalf("stalled confirmation: exit %d, result %+v, err %q; want incomplete, OrphansChecked false, no ORPHAN/MISSING, the no-progress cause", code, res, errs)
			}
		})
	}
}
