package chunkstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
	"google.golang.org/protobuf/proto"
)

// A PENDING RECORD WRITE IS SETTLED ONLY BY A READ, AND NO DIFFERENT WRITE
// GOES WHILE IT IS PENDING (the bound named store: layout.Binding). These
// traces record, at the store, every record write the holder sends: its
// generation, its body's hash and what it does to the record (begin,
// commit, abort). A commit's write times out (its reply lost after it
// applied, or its first send dropped); a stop, a detach, or another
// writer's advance falls in the window. Every trace checks:
//   - every write sent on the commit's base generation is that commit,
//     byte for byte (only the same write is sent again);
//   - the commit lands exactly once;
//   - NO ABORT of the commit's session is ever sent, at any generation,
//     before or after the commit is settled as landed.

type sentRecordWrite struct {
	gen  uint64 // the generation it writes (its base + 1)
	sum  [32]byte
	kind string // "begin", "commit", "abort", "other"
	sess string // the session it opens, commits or ends
	h    layout.Head
}

// recordWriteLog records every record write sent through ff and can drop or lose
// the first commit's sends.
type recordWriteLog struct {
	t  *testing.T
	ff *fakeFiler
	mu sync.Mutex
	w  []sentRecordWrite
	// drop: the next N commit sends are refused before they apply;
	// lose: the next N commit sends apply and their replies are lost;
	// refuseAll: every record write is refused before it applies, and
	// every record read fails (nothing settles in the window).
	drop, lose int
	refuseAll  bool
	// thenRefuse: once a commit send is dropped or lost, every later record
	// write is refused (the window stays open until the test clears it).
	thenRefuse bool
	// target: the one send (by body) whose reply is lost after it applied
	// (targetLose) or that is refused before it applies.
	target     [32]byte
	targetSet  bool
	targetLose bool
	// readsAnswer: in the window record reads still answer (writes alone
	// are refused), so a reader sees the pending write's session open.
	readsAnswer bool
	loseNow     bool
}

func newRecordWriteLog(t *testing.T, ff *fakeFiler) *recordWriteLog {
	wl := &recordWriteLog{t: t, ff: ff}
	ff.mu.Lock()
	defer ff.mu.Unlock()
	ff.sentUpdate = func(p string, e *filerpb.Entry) error { // under ff.mu
		if !isRecordPath(p) {
			return nil
		}
		next, _, err := decodeNamedHeadEntry(e, nil)
		if err != nil {
			return nil
		}
		var prior layout.Head
		if cur, ok := ff.entries[p]; ok {
			prior, _, _ = decodeNamedHeadEntry(cur, nil)
		}
		sw := sentRecordWrite{gen: next.Gen, sum: sha256.Sum256(e.Content), kind: "other", h: next}
		switch {
		case prior.Activity.Kind != layout.ActSnap && next.Activity.Kind == layout.ActSnap:
			sw.kind, sw.sess = "begin", next.Activity.Session
		case prior.Activity.Kind == layout.ActSnap && next.Activity.Kind != layout.ActSnap && !sameCurrent(prior, next):
			sw.kind, sw.sess = "commit", prior.Activity.Session
		case prior.Activity.Kind == layout.ActSnap && next.Activity.Kind != layout.ActSnap:
			sw.kind, sw.sess = "abort", prior.Activity.Session
		}
		wl.mu.Lock()
		defer wl.mu.Unlock()
		if sw.kind == "other" && next.Activity.Kind != layout.ActSnap && next.Gen > prior.Gen+1 {
			// A resend found the record moved: classify against what it was
			// decided on, the same body as an earlier send.
			for _, o := range wl.w {
				if o.sum == sw.sum {
					sw.kind, sw.sess = o.kind, o.sess
				}
			}
		}
		if sw.kind == "other" {
			for _, o := range wl.w { // a resend at an unchanged base: same body
				if o.sum == sw.sum && o.gen == sw.gen {
					sw.kind, sw.sess = o.kind, o.sess
				}
			}
		}
		wl.w = append(wl.w, sw)
		if wl.refuseAll {
			return errors.New("connection reset by peer")
		}
		if wl.targetSet && sw.sum == wl.target {
			wl.targetSet = false
			if !wl.targetLose {
				return errors.New("connection reset by peer")
			}
			wl.loseNow = true
			return nil
		}
		if sw.kind == "commit" && wl.drop > 0 {
			wl.drop--
			wl.refuseAll = wl.thenRefuse
			return errors.New("connection reset by peer")
		}
		if sw.kind == "commit" && wl.lose > 0 {
			wl.lose--
			wl.loseNow = true
			wl.refuseAll = wl.thenRefuse
		}
		return nil
	}
	ff.failLookup = func(p string) error { // the window: no read settles either
		wl.mu.Lock()
		defer wl.mu.Unlock()
		if wl.refuseAll && !wl.readsAnswer && isRecordPath(p) {
			return errors.New("connection reset by peer")
		}
		return nil
	}
	ff.failUpdateAfterApply = func(p string) error {
		wl.mu.Lock()
		defer wl.mu.Unlock()
		if wl.loseNow {
			wl.loseNow = false
			return errors.New("connection reset by peer")
		}
		return nil
	}
	return wl
}

func sameCurrent(a, b layout.Head) bool {
	if (a.Current == nil) != (b.Current == nil) {
		return false
	}
	return a.Current == nil || *a.Current == *b.Current
}

func (wl *recordWriteLog) set(f func(wl *recordWriteLog)) {
	wl.ff.mu.Lock() // the store's settler sends under ff.mu too
	wl.mu.Lock()
	f(wl)
	wl.mu.Unlock()
	wl.ff.mu.Unlock()
}

func (wl *recordWriteLog) snapshot() []sentRecordWrite {
	wl.ff.mu.Lock()
	defer wl.ff.mu.Unlock()
	wl.mu.Lock()
	defer wl.mu.Unlock()
	return append([]sentRecordWrite(nil), wl.w...)
}

func (wl *recordWriteLog) dump(w []sentRecordWrite) string {
	var b bytes.Buffer
	for i, s := range w {
		fmt.Fprintf(&b, "\n  %d: gen %d %s %s body %x", i, s.gen, s.kind, s.sess, s.sum[:4])
	}
	return b.String()
}

// checkCommit: the first commit sent from index from is commitOf's; every
// write sent on its generation is it byte for byte; it applied exactly
// once (HEAD history: the record at its generation is it); no abort of its
// session is sent at all, from the start of the log.
func (wl *recordWriteLog) checkCommit(lh *layoutHost, from int) sentRecordWrite {
	t := wl.t
	t.Helper()
	w := wl.snapshot()
	var c *sentRecordWrite
	for i := from; i < len(w); i++ {
		if w[i].kind == "commit" {
			c = &w[i]
			break
		}
	}
	if c == nil {
		t.Fatalf("no commit was sent:%s", wl.dump(w))
	}
	sends := 0
	for _, s := range w {
		if s.gen == c.gen {
			if s.sum != c.sum {
				t.Fatalf("a DIFFERENT write went on the pending commit's generation %d:%s", c.gen, wl.dump(w))
			}
			sends++
		}
		if s.kind == "abort" && s.sess == c.sess {
			t.Fatalf("an ABORT of session %s was sent (its commit pending or landed):%s", c.sess, wl.dump(w))
		}
	}
	landed := 0
	var hist bytes.Buffer
	wl.ff.mu.Lock()
	for _, e := range wl.ff.written {
		if string(e.Extended[layoutKind]) != "head" {
			continue
		}
		g, _ := headEntryGen(e)
		sum := sha256.Sum256(e.Content)
		fmt.Fprintf(&hist, "\n  applied gen %d body %x", g, sum[:4])
		if sum == c.sum && g == c.gen {
			landed++
		}
	}
	wl.ff.mu.Unlock()
	if landed != 1 {
		t.Fatalf("the commit (gen %d, sent %d times) applied %d times; want exactly once:%s%s", c.gen, sends, landed, wl.dump(w), hist.String())
	}
	return *c
}

// pendingCommitHost: a named, bound layer whose first cut committed; one
// chunk is then written, so the next cut begins and commits.
func pendingCommitHost(t *testing.T) (*layoutHost, *storage.WALStore, storage.ChunkLayer, *LayoutRemote, *recordWriteLog, func()) {
	t.Helper()
	lh, s, l, r := namedLayerHost(t)
	unbind := r.BindHead(lh.head())
	cutUntilDone(t, l)
	writeSync(t, s, map[uint32][]byte{lrChunkBlocks + 2: block(0x42)})
	wl := newRecordWriteLog(t, lh.ff)
	return lh, s, l, r, wl, func() { unbind(); _ = l.Close(); _ = s.Close() }
}

// cutAfterRecovery runs cuts until one completes (the settlement may take
// the first).
func cutAfterRecovery(t *testing.T, l storage.ChunkLayer) {
	t.Helper()
	var err error
	for i := 0; i < 5; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, err = l.Cut(ctx)
		cancel()
		if err == nil {
			return
		}
	}
	t.Fatalf("no cut completed after the store recovered: %v", err)
}

// (ii) THE COMMIT TIMES OUT AND LANDS: its reply lost after it applied, or
// its first send dropped and the resend lands. Exactly one commit write
// lands, no abort is ever sent, the holder adopts its own commit (P is the
// record's), a cleaning after it removes nothing the landed root names, a
// cold read of the published image is the local content at that barrier,
// and the next begin is built on the re-read generation.
func TestBlock12PendingCommitTimesOutAndLands(t *testing.T) {
	for _, how := range []string{"reply lost", "first send dropped"} {
		t.Run(how, func(t *testing.T) {
			ctx := context.Background()
			lh, s, l, _, wl, done := pendingCommitHost(t)
			defer done()
			// The attempt ends with its commit unresolved: after the commit's
			// send, record writes and reads fail until the store recovers.
			wl.set(func(wl *recordWriteLog) {
				wl.thenRefuse = true
				if how == "reply lost" {
					wl.lose = 1
				} else {
					wl.drop = 1
				}
			})
			cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
			_, err := l.Cut(cctx)
			cancel()
			if err == nil {
				t.Fatal("the cut succeeded with its commit unresolved and the store unreachable")
			}
			wl.set(func(wl *recordWriteLog) { wl.refuseAll = false })
			cutAfterRecovery(t, l)
			c := wl.checkCommit(lh, 0)
			h := lh.head()
			if h.Gen < c.gen || h.Activity.Kind != layout.ActIdle || !sameCurrent(h, c.h) {
				t.Fatalf("HEAD after settling %+v; want the commit (gen %d) adopted", h, c.gen)
			}
			if got := l.RemoteLSN(); got != h.Position {
				t.Fatalf("P = %d after settling; want the record's %d", got, h.Position)
			}
			poolDirs(t, lh.ff, lh.v)
			if _, err := lh.cat.CleanNamed(ctx, lh.v); err != nil {
				t.Fatal(err)
			}
			readBackHead(t, lh.cat, lh.v)
			wholeColdRead(t, lh, s) // every block of the adopted image = the local copy at its barrier
			// The next begin is built on the re-read generation.
			n := len(wl.snapshot())
			writeSync(t, s, map[uint32][]byte{lrChunkBlocks + 3: block(0x43)})
			cutAfterRecovery(t, l)
			w := wl.snapshot()
			seen := false
			for _, sw := range w[n:] {
				if sw.kind == "begin" {
					if sw.gen != h.Gen+1 {
						t.Fatalf("the next begin wrote gen %d; want %d (on the re-read generation %d):%s", sw.gen, h.Gen+1, h.Gen, wl.dump(w))
					}
					seen = true
					break
				}
			}
			if !seen {
				t.Fatalf("no begin was sent by the next cut; want one on the re-read generation %d:%s", h.Gen, wl.dump(w))
			}
			wl.checkCommit(lh, 0) // still no abort of the settled session
		})
	}
}

// A STOP IN THE WINDOW (C1 above all): the commit is
// pending (reply lost, or dropped) and every record write is refused; the
// stop's settlement sends no write but that commit, and fails. With reads
// answering, the stop reads its own session still open (the dropped commit
// not landed) and would abort it: the binding refuses that different write
// before it is sent (the pin: Binding.Before). The store
// recovers: the next settlement adopts the commit (or resends it and it
// lands) and reports idle; no abort of the session is sent at any
// generation, before or after it is settled as landed.
func TestBlock12StopInAPendingCommitsWindowWritesNoAbort(t *testing.T) {
	for _, how := range []string{"reply lost", "first send dropped", "first send dropped, reads answer"} {
		t.Run(how, func(t *testing.T) {
			ctx := context.Background()
			lh, s, l, r, wl, done := pendingCommitHost(t)
			defer done()
			wl.set(func(wl *recordWriteLog) {
				wl.thenRefuse = true
				wl.readsAnswer = how == "first send dropped, reads answer"
				if how == "reply lost" {
					wl.lose = 1
				} else {
					wl.drop = 1
				}
			})
			cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
			if _, err := l.Cut(cctx); err == nil {
				cancel()
				t.Fatal("the cut succeeded with its commit's reply lost and every later write refused")
			}
			cancel()
			sctx, scancel := context.WithTimeout(ctx, 3*time.Second)
			got, err := r.AbortOpenSession(sctx)
			scancel()
			if err == nil {
				t.Fatalf("the stop settled (%q) with the commit pending and every write refused", got)
			}
			if w := wl.snapshot(); len(w) > 0 {
				var c sentRecordWrite // the pending commit: the first sent
				for _, sw := range w {
					if sw.kind == "commit" {
						c = sw
						break
					}
				}
				for _, sw := range w {
					if sw.kind == "abort" || (sw.kind == "commit" && sw.sum != c.sum) {
						t.Fatalf("in the stop's window a %s write was sent:%s", sw.kind, wl.dump(w))
					}
				}
			}
			wl.set(func(wl *recordWriteLog) { wl.refuseAll = false })
			var out string
			for i := 0; i < 5; i++ {
				sctx, scancel := context.WithTimeout(ctx, 10*time.Second)
				out, err = r.AbortOpenSession(sctx)
				scancel()
				if err == nil {
					break
				}
			}
			if err != nil || out != SessionIdle {
				t.Fatalf("the stop after recovery: %q %v; want idle (the commit adopted)", out, err)
			}
			c := wl.checkCommit(lh, 0)
			h := lh.head()
			if !sameCurrent(h, c.h) || h.Activity.Kind != layout.ActIdle {
				t.Fatalf("HEAD after the stop %+v; want the landed commit", h)
			}
			// Serving resumes on the settled record: the next cut completes,
			// P is the record's, and still no abort of the session is sent.
			writeSync(t, s, map[uint32][]byte{lrChunkBlocks + 3: block(0x43)})
			cutAfterRecovery(t, l)
			if got, h := l.RemoteLSN(), lh.head(); got != h.Position {
				t.Fatalf("P = %d after the next cut; want the record's %d", got, h.Position)
			}
			wl.checkCommit(lh, 0)
		})
	}
}

// A DETACH IN THE WINDOW: while the commit is pending (dropped) and every
// record write is refused, a detach sends no write but that commit. After
// recovery the detach settles the commit first, then detaches on its
// generation; no abort is sent.
func TestBlock12DetachInAPendingCommitsWindowSendsOnlyThatCommit(t *testing.T) {
	ctx := context.Background()
	lh, _, l, _, wl, done := pendingCommitHost(t)
	defer done()
	wl.set(func(wl *recordWriteLog) { wl.drop, wl.thenRefuse = 1, true })
	cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	if _, err := l.Cut(cctx); err == nil {
		cancel()
		t.Fatal("the cut succeeded with its commit dropped and every later write refused")
	}
	cancel()
	dctx, dcancel := context.WithTimeout(ctx, 3*time.Second)
	_, err := l.Detach(dctx)
	dcancel()
	if err == nil {
		t.Fatal("the detach completed with the commit pending and every write refused")
	}
	w := wl.snapshot()
	for _, sw := range w {
		if sw.kind != "commit" && sw.kind != "begin" {
			t.Fatalf("in the window a %s write was sent:%s", sw.kind, wl.dump(w))
		}
	}
	wl.set(func(wl *recordWriteLog) { wl.refuseAll = false })
	for i := 0; i < 5; i++ {
		dctx, dcancel := context.WithTimeout(ctx, 10*time.Second)
		_, err = l.Detach(dctx)
		dcancel()
		if err == nil {
			break
		}
	}
	if err != nil {
		t.Fatalf("the detach after recovery: %v", err)
	}
	c := wl.checkCommit(lh, 0)
	if h := lh.head(); h.State != layout.StateDetached || h.Gen <= c.gen {
		t.Fatalf("HEAD after the detach %+v; want Detached after the commit's gen %d", h, c.gen)
	}
}

// (iii) ANOTHER WRITER MOVES THE RECORD while the commit is pending (its
// send dropped, so it never lands): the next read loses the binding, the
// layer sends nothing after the advance (no begin, no abort, no resend) and
// no cut completes. The process side of a lost binding (guest admission
// closed, the run-time fence latched, the exit) is
// TestBlock12SettlerLossEndsTheProcess (core/frontend/durable).
func TestBlock12ForeignAdvanceWhileACommitIsPendingLosesTheBinding(t *testing.T) {
	ctx := context.Background()
	lh, s, l, r := namedLayerHost(t)
	release, lost := r.BindHeadLost(lh.head())
	defer func() { <-release(); _ = l.Close(); _ = s.Close() }()
	cutUntilDone(t, l)
	writeSync(t, s, map[uint32][]byte{lrChunkBlocks + 2: block(0x42)})
	wl := newRecordWriteLog(t, lh.ff)
	wl.set(func(wl *recordWriteLog) { wl.drop, wl.thenRefuse = 1, true })
	cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	if _, err := l.Cut(cctx); err == nil {
		cancel()
		t.Fatal("the cut committed with every record write refused")
	}
	cancel()
	// Another writer, while the commit is pending and nothing settles: a
	// newer claim of the volume.
	advanceRecordAsAnotherWriter(t, lh)
	n := len(wl.snapshot())
	wl.set(func(wl *recordWriteLog) { wl.refuseAll = false })
	writeSync(t, s, map[uint32][]byte{lrChunkBlocks + 4: block(0x44)})
	for i := 0; i < 3; i++ {
		cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		_, err := l.Cut(cctx)
		cancel()
		if err == nil {
			t.Fatal("a cut completed after another writer moved the record over a pending commit")
		}
	}
	if err := lost(); !errors.Is(err, layout.ErrNotHolder) {
		t.Fatalf("after another writer moved the record the binding reports %v; want it lost (ErrNotHolder)", err)
	}
	if w := wl.snapshot(); len(w) != n {
		t.Fatalf("after another writer moved the record the holder sent %d writes; want none:%s", len(w)-n, wl.dump(w[n:]))
	}
	w := wl.snapshot()
	for _, sw := range w {
		if sw.kind == "abort" {
			t.Fatalf("an abort was sent:%s", wl.dump(w))
		}
	}
}

// advanceRecordAsAnotherWriter moves the record one generation on as a
// different host's claim would (holder and claim id changed), straight at
// the store.
func advanceRecordAsAnotherWriter(t *testing.T, lh *layoutHost) {
	t.Helper()
	p := recordDirOf(lh.v) + "/" + recordNameOf(lh.v)
	lh.ff.mu.Lock()
	defer lh.ff.mu.Unlock()
	cur, ok := lh.ff.entries[p]
	if !ok {
		t.Fatalf("no record at %s", p)
	}
	h, _, err := decodeNamedHeadEntry(cur, nil)
	if err != nil {
		t.Fatal(err)
	}
	h.Holder, h.ClaimID, h.Activity = "b", "k-b", layout.Activity{Kind: layout.ActIdle}
	raw, err := h.Encode()
	if err != nil {
		t.Fatal(err)
	}
	e := proto.Clone(cur).(*filerpb.Entry)
	e.Content = raw
	e.Extended[layoutGen] = []byte(strconv.FormatUint(h.Gen+1, 10))
	lh.ff.entries[p] = e
	lh.ff.written = append(lh.ff.written, proto.Clone(e).(*filerpb.Entry))
}

// THE HELD-SEND RACE: the commit's first send is
// held in flight inside the store's sending (before the filer applies it;
// the binding's pending is not yet set), and a concurrent stop reaches its
// open-session decision there (it reads its own session open and goes to
// write the abort: it is seen blocked on the binding's settle lock in the
// store's sending). Only then is the held send released into 'unknown'
// (its reply lost after it applied, or dropped). No different write is
// sent until settlement; then the commit lands exactly once (or, dropped,
// it is resent and lands), and the stop ends without an abort of the
// session at any generation.
func TestBlock12StopRacingAHeldCommitSendWritesNoAbort(t *testing.T) {
	for _, how := range []string{"reply lost", "dropped"} {
		t.Run(how, func(t *testing.T) {
			ctx, cancel := waits.Deadline(t, context.Background(), 60*time.Second)
			defer cancel()
			lh, _, l, r, wl, done := pendingCommitHost(t)
			defer done()
			entered := make(chan struct{})
			release := make(chan struct{})
			var once, releaseOnce sync.Once
			rel := func() { releaseOnce.Do(func() { close(release) }) }
			t.Cleanup(rel) // a failed wait never leaves the send held
			lh.ff.holdMu.Lock()
			lh.ff.holdUpdate = func(p string, e *filerpb.Entry) {
				if !isRecordPath(p) {
					return
				}
				next, _, err := decodeNamedHeadEntry(e, nil)
				if err != nil || next.Activity.Kind == layout.ActSnap || next.Current == nil {
					return
				}
				held := false
				once.Do(func() { held = true })
				if held { // the first commit send: held in flight
					close(entered)
					<-release
				}
			}
			lh.ff.holdMu.Unlock()
			wl.set(func(wl *recordWriteLog) {
				if how == "reply lost" {
					wl.lose = 1
				} else {
					wl.drop = 1
				}
			})
			cutDone := make(chan error, 1)
			go func() {
				cctx, ccancel := context.WithTimeout(ctx, 20*time.Second)
				defer ccancel()
				_, err := l.Cut(cctx)
				cutDone <- err
			}()
			if err := waits.Closed(ctx, "the commit's first send held", entered); err != nil {
				t.Fatal(err)
			}
			held := len(wl.snapshot()) // the held send is not recorded until it reaches the filer
			stopDone := make(chan error, 1)
			go func() {
				sctx, scancel := context.WithTimeout(ctx, 20*time.Second)
				defer scancel()
				_, err := r.AbortOpenSession(sctx)
				stopDone <- err
			}()
			var second []sentRecordWrite
			if err := waits.Poll(ctx, "the stop blocked at its abort's send behind the held commit", 5*time.Millisecond, func(context.Context) (bool, error) {
				if w := wl.snapshot(); len(w) > held {
					second = w[held:]
					return true, nil
				}
				return stopBlockedAtTheBindingsSend(), nil
			}); err != nil {
				t.Fatal(err)
			}
			if second != nil {
				rel()
				t.Fatalf("a second record write was sent while the commit's first send is in flight:%s", wl.dump(second))
			}
			rel() // into 'unknown'
			cutErr, err := waits.Recv(ctx, "the cut", cutDone)
			if err != nil {
				t.Fatal(err)
			}
			stopErr, err := waits.Recv(ctx, "the stop", stopDone)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("%s: cut %v; stop %v", how, cutErr, stopErr)
			// Settlement: the stop again, then serving on.
			var out string
			for i := 0; i < 5; i++ {
				sctx, scancel := context.WithTimeout(ctx, 10*time.Second)
				out, err = r.AbortOpenSession(sctx)
				scancel()
				if err == nil {
					break
				}
			}
			if err != nil || out != SessionIdle {
				t.Fatalf("the stop after settlement: %q %v; want idle (the commit adopted)", out, err)
			}
			c := wl.checkCommit(lh, 0)
			if h := lh.head(); !sameCurrent(h, c.h) || h.Activity.Kind != layout.ActIdle {
				t.Fatalf("HEAD after settlement %+v; want the landed commit", h)
			}
		})
	}
}

// stopBlockedAtTheBindingsSend: a goroutine running AbortOpenSession waits
// on the binding's settle lock inside the store's sending (updateBound):
// it has read its session open and decided to write the abort.
func stopBlockedAtTheBindingsSend() bool {
	buf := make([]byte, 1<<20)
	buf = buf[:runtime.Stack(buf, true)]
	for _, g := range strings.Split(string(buf), "\n\n") {
		if strings.Contains(g, "AbortOpenSession") && strings.Contains(g, "updateBound") && strings.Contains(g, "LockSettle") {
			return true
		}
	}
	return false
}

// heldSend holds the first record send that hold picks (before the filer
// applies it, outside its lock), runs first (the caller whose send it is)
// and then the others concurrently, waits until the stop among them is
// seen at its write's send behind the held one (or fails if any second
// record write is sent while the first is held), and only then releases
// the held send into 'unknown' (lose: applied, reply lost; else dropped).
// It returns the held write (as it was recorded at the filer) and every
// caller's error.
func heldSend(t *testing.T, ctx context.Context, lh *layoutHost, wl *recordWriteLog, lose bool, hold func(prior, next layout.Head) bool, first func(context.Context) error, others ...func(context.Context) error) (sentRecordWrite, []error) {
	t.Helper()
	entered, release := make(chan struct{}), make(chan struct{})
	var once, releaseOnce sync.Once
	rel := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(rel)
	var heldSum [32]byte
	lh.ff.holdMu.Lock()
	lh.ff.holdUpdate = func(p string, e *filerpb.Entry) {
		if !isRecordPath(p) {
			return
		}
		next, _, err := decodeNamedHeadEntry(e, nil)
		if err != nil {
			return
		}
		lh.ff.mu.Lock()
		var prior layout.Head
		if cur, ok := lh.ff.entries[p]; ok {
			prior, _, _ = decodeNamedHeadEntry(cur, nil)
		}
		lh.ff.mu.Unlock()
		if !hold(prior, next) {
			return
		}
		mine := false
		once.Do(func() { mine = true; heldSum = sha256.Sum256(e.Content) })
		if mine {
			wl.set(func(wl *recordWriteLog) { wl.target, wl.targetSet, wl.targetLose = heldSum, true, lose })
			close(entered)
			<-release
		}
	}
	lh.ff.holdMu.Unlock()
	errs := make([]error, 1+len(others))
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		c, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		errs[0] = first(c)
	}()
	if err := waits.Closed(ctx, "the first send held", entered); err != nil {
		rel()
		t.Fatal(err)
	}
	held := len(wl.snapshot())
	stopDone := make(chan struct{}) // others[0] is the stop
	for i, o := range others {
		wg.Add(1)
		go func(i int, o func(context.Context) error) {
			defer wg.Done()
			c, cancel := context.WithTimeout(ctx, 20*time.Second)
			defer cancel()
			errs[1+i] = o(c)
			if i == 0 {
				close(stopDone)
			}
		}(i, o)
	}
	var second []sentRecordWrite
	stopReturned := false
	if err := waits.Poll(ctx, "the stop at its write's send behind the held one, or returned", 5*time.Millisecond, func(context.Context) (bool, error) {
		if w := wl.snapshot(); len(w) > held {
			second = w[held:]
			return true, nil
		}
		select {
		case <-stopDone:
			stopReturned = true
			return true, nil
		default:
		}
		return stopBlockedAtTheBindingsSend(), nil
	}); err != nil {
		rel()
		t.Fatal(err)
	}
	if stopReturned {
		t.Logf("the stop returned while the send was held (%v), having sent nothing", errs[1])
	}
	if second != nil {
		rel()
		t.Fatalf("a second record write was sent while the first is in flight:%s", wl.dump(second))
	}
	if w := wl.snapshot(); len(w) > held { // one more look, after the stop's end
		rel()
		t.Fatalf("a second record write was sent while the first is in flight:%s", wl.dump(w[held:]))
	}
	rel()
	joined := make(chan struct{})
	go func() { wg.Wait(); close(joined) }()
	if err := waits.Closed(ctx, "every caller", joined); err != nil {
		t.Fatal(err)
	}
	lh.ff.holdMu.Lock()
	lh.ff.holdUpdate = nil
	lh.ff.holdMu.Unlock()
	for _, sw := range wl.snapshot() {
		if sw.sum == heldSum {
			return sw, errs
		}
	}
	t.Fatalf("the held write was never recorded")
	return sentRecordWrite{}, nil
}

// onlyItOnItsGeneration: every write sent on w's generation is w, byte for
// byte (nothing else was decided while it was unsettled).
func onlyItOnItsGeneration(t *testing.T, wl *recordWriteLog, w sentRecordWrite) {
	t.Helper()
	all := wl.snapshot()
	for _, s := range all {
		if s.gen == w.gen && s.sum != w.sum {
			t.Fatalf("a DIFFERENT write went on the held %s's generation %d:%s", w.kind, w.gen, wl.dump(all))
		}
	}
}

// (2a) A BEGIN IN FLIGHT: a cut's begin is held; a concurrent stop and the
// cut timer's next cut send nothing until it settles; nothing but the begin
// goes on its generation (no abort of a session whose begin may have
// landed before that begin is settled); afterwards the stop ends idle and
// a later cut completes.
// (2b) A DETACH'S FINAL COMMIT IN FLIGHT: the detach's Detached commit is
// held; a concurrent stop and a cut send nothing until it settles, no
// begin goes on its generation, and the volume ends Detached at that
// generation (the stop reports it detached).
func TestBlock12WritesInFlightAdmitNothingBeside(t *testing.T) {
	for _, lose := range []bool{true, false} {
		how := map[bool]string{true: "reply lost", false: "dropped"}[lose]
		t.Run("begin/"+how, func(t *testing.T) {
			ctx, cancel := waits.Deadline(t, context.Background(), 90*time.Second)
			defer cancel()
			lh, s, l, r, wl, done := pendingCommitHost(t)
			defer done()
			w, errs := heldSend(t, ctx, lh, wl, lose,
				func(prior, next layout.Head) bool {
					return prior.Activity.Kind != layout.ActSnap && next.Activity.Kind == layout.ActSnap
				},
				func(c context.Context) error { _, err := l.Cut(c); return err },
				func(c context.Context) error { _, err := r.AbortOpenSession(c); return err },
				func(c context.Context) error { _, err := l.Cut(c); return err }, // the cut timer's next
			)
			t.Logf("held %s gen %d; cut %v; stop %v; next cut %v", w.kind, w.gen, errs[0], errs[1], errs[2])
			onlyItOnItsGeneration(t, wl, w)
			out, err := settleStop(ctx, r)
			if err != nil || (out != SessionIdle && out != SessionAborted) {
				t.Fatalf("the stop after settlement: %q %v", out, err)
			}
			writeSync(t, s, map[uint32][]byte{lrChunkBlocks + 5: block(0x55)})
			cutAfterRecovery(t, l)
			onlyItOnItsGeneration(t, wl, w)
		})
		t.Run("detach/"+how, func(t *testing.T) {
			ctx, cancel := waits.Deadline(t, context.Background(), 90*time.Second)
			defer cancel()
			lh, _, l, r, wl, done := pendingCommitHost(t)
			defer done()
			cutAfterRecovery(t, l) // the written chunk committed: the detach's own commit is the final one
			w, errs := heldSend(t, ctx, lh, wl, lose,
				func(prior, next layout.Head) bool { return next.State == layout.StateDetached },
				func(c context.Context) error { _, err := l.Detach(c); return err },
				func(c context.Context) error { _, err := r.AbortOpenSession(c); return err },
				func(c context.Context) error { _, err := l.Cut(c); return err },
			)
			t.Logf("held %s gen %d; detach %v; stop %v; cut %v", w.kind, w.gen, errs[0], errs[1], errs[2])
			onlyItOnItsGeneration(t, wl, w)
			for _, sw := range wl.snapshot() {
				if sw.kind == "begin" && sw.gen >= w.gen {
					t.Fatalf("a begin was sent at gen %d, at or after the held detach's %d", sw.gen, w.gen)
				}
			}
			var err error
			for i := 0; i < 5; i++ {
				dctx, dcancel := context.WithTimeout(ctx, 10*time.Second)
				_, err = l.Detach(dctx)
				dcancel()
				if err == nil {
					break
				}
			}
			if err != nil {
				t.Fatalf("the detach after settlement: %v", err)
			}
			if h := lh.head(); h.State != layout.StateDetached || h.Gen != w.gen {
				t.Fatalf("HEAD after settlement %+v; want Detached at the held write's generation %d", h, w.gen)
			}
		})
	}
}

func settleStop(ctx context.Context, r *LayoutRemote) (string, error) {
	var out string
	var err error
	for i := 0; i < 5; i++ {
		sctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		out, err = r.AbortOpenSession(sctx)
		cancel()
		if err == nil {
			return out, nil
		}
	}
	return out, err
}

// wholeColdRead reads the published image through a cold remote, chunk by
// chunk over the whole volume, and compares every block with the local
// copy: a chunk HEAD names reads as the local chunk; one it does not name
// is all zeros locally.
func wholeColdRead(t *testing.T, lh *layoutHost, s *storage.WALStore) {
	t.Helper()
	ctx := context.Background()
	cold, err := NewLayoutRemote(lh.cat, lh.v, namedHolder)
	if err != nil {
		t.Fatal(err)
	}
	h, err := cold.GetHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	zero := make([]byte, lrChunkBlocks*4096)
	compared := 0
	for idx := uint64(0); idx < lrBlocks/lrChunkBlocks; idx++ {
		local := make([]byte, 0, lrChunkBlocks*4096)
		for b := uint32(0); b < lrChunkBlocks; b++ {
			blk, err := s.Read(uint32(idx)*lrChunkBlocks + b)
			if err != nil {
				t.Fatal(err)
			}
			local = append(local, blk...)
		}
		ref, named := h.Chunks[idx]
		if !named {
			if !bytes.Equal(local, zero) {
				t.Fatalf("chunk %d: the published image names none, the local copy is not zero", idx)
			}
			continue
		}
		got, err := cold.Get(ctx, ref.Key)
		if err != nil || !bytes.Equal(got, local) {
			t.Fatalf("chunk %d: the cold read (%d bytes, %v) differs from the local copy at the barrier", idx, len(got), err)
		}
		compared++
	}
	if compared == 0 {
		t.Fatal("the published image names no chunk: nothing was compared")
	}
}
