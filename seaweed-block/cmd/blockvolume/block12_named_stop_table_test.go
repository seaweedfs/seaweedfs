package main

import (
	"bytes"
	"context"
	"errors"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// THE STOP's TABLE. For a
// named volume EXIT 0 IS A CLAIM: every acknowledged write is covered by the
// record. It is made only after the stop's final cut is confirmed (or a
// detach's seal). The table crosses WHERE THE STOP IS with WHETHER THIS
// HOLDER STILL HOLDS THE RECORD, on a real provider over an in-memory store
// whose uploads and record writes can be held:
//
//	A  nothing in flight, the watcher has decided nothing
//	B  the watcher has already decided (it saw the binding lost)
//	C  the final cut is uploading its chunk
//	D  the final commit is sent; its confirmation then arrives
//	D' the final commit is sent and LANDS; its confirmation is never seen
//	E  the confirmation was seen; the process has not yet gone
//	F  another cut holds the upload and never ends: the stop's limit
//	G  the final cut's session BEGIN LANDS, then its UPLOAD FAILS: no final
//	   commit, exit 75 not committed, and THE RECORD's GENERATION MOVED (the
//	   session opened): the exit's text does not say the record is as it was
//	H  A STOP WHILE A BEGIN OF THIS HOST IS IN FLIGHT (cell
//	   15): another cut's session begin is at the store, its answer not yet
//	   seen, when the stop signal arrives. If the begin settles, that cut
//	   and then the stop's own final cut are confirmed: exit 0, covered, no
//	   session open in the record. If it does not settle by the stop's
//	   limit: exit nonzero, and the record shows the session open. NEVER 0
//	   WITH A SESSION OPEN IN THE RECORD: every exit 0 of this table is
//	   checked for an idle record.
//	O  THE ORIGINAL TRACE (kept as a named cell
//	   so it cannot drop out): the binding is lost FIRST, the acknowledged
//	   block is beyond the record, and THE STOP SIGNAL ARRIVES BEFORE THE
//	   WATCHER's 75 IS CHOSEN (the choice is made after the signal, before
//	   the stop's final cut decides anything). Exit nonzero, never 0. The
//	   old code rewrote that 75 to "signal", 0 and skipped the final cut.
//
// EXIT 0 ONLY WHERE THE CONFIRMATION WAS SEEN, and there a cold read of the
// record's current image holds the acknowledged block. B with the binding
// held is A (the watcher has nothing to decide); F with the binding lost is
// the same limit. The work function is the run function's stop sequence:
// the fence watcher, the stop's final cut, the provider's close.
func TestBlock12NamedStopTable(t *testing.T) {
	type cell struct {
		row     string
		lost    bool
		limit   time.Duration
		prepare func(t *testing.T, tb *stopTable, e *processExit) // before the stop signal
		during  func(t *testing.T, tb *stopTable)                 // after it, while the stop runs
		before  func(t *testing.T, tb *stopTable, e *processExit) // in the process, after the signal, before the final cut
		after   func(t *testing.T, tb *stopTable)                 // after the final cut returned, before the close
		zero    bool
		reason  string // of a nonzero exit, when one reason is certain
		moved   bool   // the record's generation moved although nothing was committed
		open    bool   // the record shows a session open after the nonzero exit
		other   string // the OTHER cut of this host (cell H): "confirmed", or "pending" when the exit is decided
	}
	take := func(t *testing.T, tb *stopTable) { tb.take(t) }
	uploading := func(lost bool) func(*testing.T, *stopTable) {
		return func(t *testing.T, tb *stopTable) {
			tb.await(t, tb.blobs.reached, "the final cut's upload")
			if lost {
				tb.take(t)
			}
			tb.blobs.open()
		}
	}
	sent := func(lost bool) func(*testing.T, *stopTable) {
		return func(t *testing.T, tb *stopTable) {
			tb.await(t, tb.store.applied, "the final commit at the store")
			if lost {
				tb.take(t)
			}
			tb.store.open()
		}
	}
	lostWriteRefused := func(t *testing.T, tb *stopTable, e *processExit) {
		if _, err := tb.p.CutVolume(context.Background(), "n1", 0); err == nil { // this holder's own write is refused
			t.Error("a cut on a record another holder took was accepted")
		}
		tb.await(t, e.done, "the watcher's decision")
	}
	cells := []cell{
		{row: "A nothing in flight", zero: true},
		{row: "A nothing in flight", lost: true, prepare: func(t *testing.T, tb *stopTable, _ *processExit) { tb.take(t) }},
		{row: "B the watcher has decided", lost: true, reason: "binding_lost", prepare: func(t *testing.T, tb *stopTable, e *processExit) {
			tb.take(t)
			lostWriteRefused(t, tb, e)
		}},
		{row: "C the final cut is uploading", zero: true, prepare: func(_ *testing.T, tb *stopTable, _ *processExit) { tb.blobs.arm() }, during: uploading(false)},
		{row: "C the final cut is uploading", lost: true, prepare: func(_ *testing.T, tb *stopTable, _ *processExit) { tb.blobs.arm() }, during: uploading(true)},
		{row: "D the commit is sent, then confirmed", zero: true, prepare: func(_ *testing.T, tb *stopTable, _ *processExit) { tb.store.arm(false) }, during: sent(false)},
		{row: "D the commit is sent, then confirmed", lost: true, zero: true, prepare: func(_ *testing.T, tb *stopTable, _ *processExit) { tb.store.arm(false) }, during: sent(true)},
		{row: "D' the commit lands, never confirmed", reason: "stop_outcome_unknown", prepare: func(_ *testing.T, tb *stopTable, _ *processExit) { tb.store.arm(true) }},
		{row: "D' the commit lands, never confirmed", lost: true, prepare: func(_ *testing.T, tb *stopTable, _ *processExit) { tb.store.arm(true) },
			during: func(t *testing.T, tb *stopTable) {
				tb.await(t, tb.store.applied, "the final commit at the store")
				tb.take(t)
			}},
		{row: "E the confirmation was seen", zero: true},
		{row: "E the confirmation was seen", lost: true, zero: true, after: take},
		{row: "F another cut never ends: the limit", limit: 300 * time.Millisecond, prepare: func(t *testing.T, tb *stopTable, _ *processExit) {
			tb.blobs.arm()
			go func() { _, _ = tb.p.CutVolume(context.Background(), "n1", 0) }()
			tb.await(t, tb.blobs.reached, "the other cut's upload")
		}},
	}
	cells = append(cells, cell{row: "O THE ORIGINAL TRACE: lost first, the signal before the watcher's choice", lost: true, reason: "binding_lost",
		prepare: func(t *testing.T, tb *stopTable, _ *processExit) { tb.take(t) }, before: lostWriteRefused})
	beginInFlight := func(t *testing.T, tb *stopTable, _ *processExit) {
		tb.store.armAt(1, false) // the next record write: a cut's session begin; applied, its answer held
		go func() {
			_, err := tb.p.CutVolume(context.Background(), "n1", 0)
			tb.other <- err
		}()
		tb.await(t, tb.store.applied, "the other cut's begin at the store")
	}
	// The stop's final cut is ENTERED and DOES NOT RETURN while the begin is
	// unanswered: the wait is shown before the answer is let go.
	stopWaits := func(t *testing.T, tb *stopTable) {
		tb.await(t, tb.stopEntered, "the stop's final cut to be entered")
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := waits.Absent(ctx, "the stop's final cut returned while the other cut's begin was unanswered", 300*time.Millisecond, func() bool {
			select {
			case <-tb.stopReturned:
				return true
			default:
				return false
			}
		}); err != nil {
			t.Error(err)
		}
	}
	cells = append(cells,
		cell{row: "H a begin of this host is in flight; it settles", zero: true, reason: "stop_covered", other: "confirmed", prepare: beginInFlight,
			during: func(t *testing.T, tb *stopTable) {
				stopWaits(t, tb)
				tb.store.open()
			}},
		cell{row: "H a begin of this host is in flight; it never settles", limit: 300 * time.Millisecond, open: true, other: "pending", prepare: beginInFlight})
	cells = append(cells, cell{row: "G the begin lands, then the upload fails", reason: "stop_not_committed", moved: true, limit: 2 * time.Second,
		prepare: func(_ *testing.T, tb *stopTable, _ *processExit) { tb.blobs.failing(true) }})
	for _, c := range cells {
		name := c.row + map[bool]string{false: " / binding held", true: " / binding lost"}[c.lost]
		t.Run(name, func(t *testing.T) {
			prev := namedStopLimit
			namedStopLimit = 5 * time.Second
			if c.limit > 0 {
				namedStopLimit = c.limit
			}
			t.Cleanup(func() { namedStopLimit = prev })
			tb := newStopTable(t)
			f := flags{namedVolume: "n1", volumeID: "n1", durableImpl: "walstore-chunk"}
			ctx, sigterm := context.WithCancel(context.Background())
			defer sigterm()
			started := make(chan *processExit, 1)
			exit := make(chan int, 1)
			var reason, detail, otherAtExit string
			var otherErr error
			go func() {
				exit <- superviseProcessFor(ctx, f, func(e *processExit) int {
					decide := e.observe // the one decision point's report: this test reads the reason there
					e.observe = func(out workspaceExit) <-chan struct{} { reason, detail = out.reason, out.detail; return decide(out) }
					watchCtx, stopWatch := context.WithCancel(context.Background())
					defer stopWatch()
					go watchChunkRuntimeFence(watchCtx, e, f, tb.p)
					started <- e
					select {
					case <-e.parent.Done():
					case <-e.done:
					}
					if c.before != nil {
						c.before(t, tb, e)
					}
					namedStopCut(e, tb, f, time.Now().Add(namedStopLimit))
					if c.after != nil {
						c.after(t, tb)
					}
					<-e.done
					select { // the other cut, at the moment the exit is decided (the close below cancels it)
					case err := <-tb.other:
						otherAtExit, otherErr = "returned", err
						tb.other <- err
					default:
						otherAtExit = "pending"
					}
					tb.unblock()
					_ = tb.p.Close()
					return 0
				})
			}()
			e := <-started
			if c.prepare != nil {
				c.prepare(t, tb, e)
			}
			sigterm()
			if c.during != nil {
				c.during(t, tb)
			}
			var code int
			select {
			case code = <-exit:
			case <-time.After(60 * time.Second):
				t.Fatal("the stopped process is still running after 60 s")
			}
			switch c.other {
			case "confirmed": // BOTH results: the other cut's, and (below) the stop's own covered verdict
				select {
				case err := <-tb.other:
					if err != nil {
						t.Fatalf("the other cut, whose begin settled, ended with %v; want it confirmed", err)
					}
				case <-time.After(30 * time.Second):
					t.Fatal("the other cut, whose begin settled, has not returned 30 s after the exit")
				}
				if reason != c.reason {
					t.Fatalf("exit %d by %q; want %q: the stop's OWN final cut confirmed", code, reason, c.reason)
				}
			case "pending":
				if otherAtExit != "pending" {
					t.Fatalf("when the exit was decided the other cut had returned (%v) although its begin was never answered: the cell's case is gone", otherErr)
				}
			}
			if c.zero {
				if code != 0 {
					t.Fatalf("exit %d (%s); want 0: the final cut's confirmation was seen", code, reason)
				}
				if !tb.covered(t) {
					t.Fatal("exit 0, and a cold read of the record's current image does NOT hold the acknowledged block")
				}
				if _, h, err := tb.raw.OpenNamed(context.Background(), "n1"); err != nil || h.Activity.Kind != layout.ActIdle {
					t.Fatalf("exit 0 with the record's activity %s(%s) (%v); want idle: never 0 with a session open in the record", h.Activity.Kind, h.Activity.Session, err)
				}
				return
			}
			if code != exitWorkspaceRetry && code != exitWorkspaceSuperseded {
				t.Fatalf("exit %d (%s); want 75 or 78: no confirmation of the final cut was seen", code, reason)
			}
			if c.reason != "" && reason != c.reason {
				t.Fatalf("exit %d by %q; want %q", code, reason, c.reason)
			}
			if c.open {
				if _, h, err := tb.raw.OpenNamed(context.Background(), "n1"); err != nil || h.Activity.Kind != layout.ActSnap || tb.covered(t) {
					t.Fatalf("the record after the nonzero exit: activity %s (%v), covered %t; want the begin's session OPEN and no coverage (the cell's case is gone otherwise)", h.Activity.Kind, err, tb.covered(t))
				}
			}
			if c.moved {
				tb.blobs.failing(false)
				_, after, err := tb.raw.OpenNamed(context.Background(), "n1")
				if err != nil {
					t.Fatal(err)
				}
				if after.Gen <= tb.gen || tb.covered(t) {
					t.Fatalf("the record after the stop: generation %d (was %d), covered %t; want the generation MOVED by the session's begin and NO coverage", after.Gen, tb.gen, tb.covered(t))
				}
				if strings.Contains(detail, "as it was") {
					t.Fatalf("the exit says the record is as it was, and its generation moved %d to %d: %q", tb.gen, after.Gen, detail)
				}
			}
		})
	}
}

// stopTable is one named holder over an in-memory store, with one
// acknowledged block that no committed image holds yet.
type stopTable struct {
	p     *durable.DurableProvider
	store *stopTableStore
	blobs *stopTableBlobs
	raw   *chunkstore.BCatalog // another process's view of the same store: no gate, no binding
	data  []byte
	gen   uint64 // the record's generation once the block is acknowledged
	once  sync.Once
	// other: the result of another cut of this host (cell H).
	// stopEntered, stopReturned: the stop's final cut was entered, and returned.
	other                     chan error
	stopEntered, stopReturned chan struct{}
}

// StopCutVolume is the provider's, with its entry and its return marked.
func (tb *stopTable) StopCutVolume(ctx context.Context, volumeID string) (durable.StopCutVerdict, storage.ChunkCutResult, error) {
	close(tb.stopEntered)
	defer close(tb.stopReturned)
	return tb.p.StopCutVolume(ctx, volumeID)
}

type stopTableView struct{}

func (stopTableView) Projection() frontend.Projection {
	return frontend.Projection{VolumeID: "n1", ReplicaID: "r1"}
}

func newStopTable(t *testing.T) *stopTable {
	t.Helper()
	return newStopTableWith(t, nil)
}

// newStopTableWith is newStopTable with the provider's configuration changed
// by tune before it is built.
func newStopTableWith(t *testing.T, tune func(*durable.ProviderConfig)) *stopTable {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	tb := &stopTable{
		store: &stopTableStore{MemFiler: chunkstore.NewMemFiler(), applied: make(chan struct{}), release: make(chan struct{})},
		blobs: &stopTableBlobs{maintenanceBlobs: &maintenanceBlobs{d: map[string][]byte{}}, reached: make(chan struct{}), release: make(chan struct{})},
		data:  bytes.Repeat([]byte{0x5a}, 4096),
		other: make(chan error, 1), stopEntered: make(chan struct{}), stopReturned: make(chan struct{}),
	}
	cat, err := chunkstore.NewBCatalog(tb.store, tb.blobs, "/stop-table")
	if err != nil {
		t.Fatal(err)
	}
	if tb.raw, err = chunkstore.NewBCatalog(tb.store.MemFiler, tb.blobs.maintenanceBlobs, "/stop-table"); err != nil {
		t.Fatal(err)
	}
	res, err := cat.CreateNamed(ctx, "n1", layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096})
	if err != nil {
		t.Fatal(err)
	}
	cfg := durable.ProviderConfig{
		Impl: durable.ImplWALStoreChunk, StorageRoot: t.TempDir(), NumBlocks: 64, BlockSize: 4096, ChunkBlocks: 4, ChunkHolder: "s1/r1",
		ChunkEndpoint:      layout.Endpoint{Data: "127.0.0.1:3260", Control: "127.0.0.1:3261"},
		ChunkLayoutHeadFor: func(string) (layout.StartStore, error) { return cat.Store(res.Ref) },
		ChunkLayoutRemoteFor: func(_ string, me layout.HolderID) (storage.ChunkRemote, error) {
			return chunkstore.NewLayoutRemote(cat, res.Ref, me)
		},
	}
	if tune != nil {
		tune(&cfg)
	}
	tb.p, err = durable.NewDurableProvider(cfg, stopTableView{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tb.unblock(); _ = tb.p.Close() })
	if _, err := tb.p.EnsureStorage("n1"); err != nil {
		t.Fatal(err)
	}
	if err := tb.p.OpenAt(ctx, "n1", layout.At{VolumeID: res.Ref.ID, Gen: res.Gen}); err != nil {
		t.Fatalf("the claim: %v", err)
	}
	if _, err := tb.p.Backend("n1").Write(ctx, 0, tb.data); err != nil {
		t.Fatal(err)
	}
	if err := tb.p.Backend("n1").Sync(ctx); err != nil { // the acknowledgement
		t.Fatal(err)
	}
	if tb.covered(t) {
		t.Fatal("the acknowledged block is already in a committed image before the stop: the table would show nothing")
	}
	_, acked, err := tb.raw.OpenNamed(ctx, "n1")
	if err != nil {
		t.Fatal(err)
	}
	tb.gen = acked.Gen
	return tb
}

func (tb *stopTable) await(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(30 * time.Second):
		t.Fatalf("%s was not reached in 30 s", what)
	}
}

// unblock lets every held upload and record answer go, once.
func (tb *stopTable) unblock() {
	tb.once.Do(func() {
		tb.store.mu.Lock()
		tb.store.readsFail = false
		tb.store.mu.Unlock()
		tb.blobs.open()
		tb.store.open()
	})
}

// take: another holder takes the record, as its own claim would write it.
func (tb *stopTable) take(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ref, h, err := tb.raw.OpenNamed(ctx, "n1")
	if err != nil {
		t.Fatal(err)
	}
	st, err := tb.raw.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	h.Holder, h.ClaimID, h.Epoch = "other/r1", "ffffffffffffffffffffffffffffffff", h.Epoch+1
	if err := st.UpdateHead(ctx, h.Gen, h, layout.CauseClaim); err != nil {
		t.Fatalf("the other holder's write of the record: %v", err)
	}
}

// covered: a cold read of the record's current image, from the store alone,
// holds the acknowledged block.
func (tb *stopTable) covered(t *testing.T) bool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ref, h, err := tb.raw.OpenNamed(ctx, "n1")
	if err != nil {
		t.Fatal(err)
	}
	if h.Current == nil || *h.Current == layout.EmptyRoot {
		return false
	}
	st, err := tb.raw.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := layout.NewNamedReader("/stop-table/"+layout.NamedObjectsDir, ref.ID, st.Fetch)
	if err != nil {
		t.Fatal(err)
	}
	img, err := reader.Open(ctx, *h.Current)
	if err != nil {
		t.Fatalf("a cold open of the record's current image: %v", err)
	}
	chunkRef, zero, err := img.Resolve(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	if zero {
		return false
	}
	chunk, err := reader.ReadRef(ctx, chunkRef)
	if err != nil {
		t.Fatal(err)
	}
	return len(chunk) >= len(tb.data) && bytes.Equal(chunk[:len(tb.data)], tb.data)
}

// stopTableStore is the in-memory filer that can gate ONE write of the
// named record: the second one after arming, which is a cut's commit (the
// first is its session's begin). The gated write is APPLIED; then its
// answer waits for release, or (lose) is an error and the record's reads
// fail from then on.
type stopTableStore struct {
	*chunkstore.MemFiler
	mu        sync.Mutex
	left      int // record writes until the gated one; 0: not armed
	lose      bool
	readsFail bool
	applied   chan struct{}
	release   chan struct{}
	opened    bool
}

func (s *stopTableStore) arm(lose bool) { s.armAt(2, lose) }

// armAt gates the n-th record write from now (1: a cut's session begin; 2:
// its commit).
func (s *stopTableStore) armAt(n int, lose bool) {
	s.mu.Lock()
	s.left, s.lose = n, lose
	s.mu.Unlock()
}

func (s *stopTableStore) open() {
	s.mu.Lock()
	if !s.opened {
		s.opened = true
		close(s.release)
	}
	s.mu.Unlock()
}

func (s *stopTableStore) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	s.mu.Lock()
	fail := s.readsFail && path.Base(dir) == layout.NamedRecordDir
	s.mu.Unlock()
	if fail {
		return nil, errors.New("connection reset: the store does not answer the read")
	}
	return s.MemFiler.LookupEntry(ctx, dir, name)
}

func (s *stopTableStore) gate(ctx context.Context, dir string, write func() error) error {
	if path.Base(dir) != layout.NamedRecordDir {
		return write()
	}
	s.mu.Lock()
	gated := false
	if s.left > 0 {
		s.left--
		gated = s.left == 0
	}
	lose := s.lose
	s.mu.Unlock()
	err := write()
	if !gated || err != nil {
		return err
	}
	close(s.applied)
	if lose {
		s.mu.Lock()
		s.readsFail = true
		s.mu.Unlock()
		return errors.New("connection reset: the write landed, its answer is lost")
	}
	select {
	case <-s.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *stopTableStore) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	return s.gate(ctx, dir, func() error { return s.MemFiler.UpdateEntry(ctx, dir, e, expected) })
}

func (s *stopTableStore) UpdateEntryIfChunks(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte, fids []string) error {
	return s.gate(ctx, dir, func() error { return s.MemFiler.UpdateEntryIfChunks(ctx, dir, e, expected, fids) })
}

// stopTableBlobs holds the next upload after arm until release.
type stopTableBlobs struct {
	*maintenanceBlobs
	mu      sync.Mutex
	armed   bool
	opened  bool
	fail    bool // every upload fails
	reached chan struct{}
	release chan struct{}
}

func (b *stopTableBlobs) failing(on bool) {
	b.mu.Lock()
	b.fail = on
	b.mu.Unlock()
}

func (b *stopTableBlobs) arm() {
	b.mu.Lock()
	b.armed = true
	b.mu.Unlock()
}

func (b *stopTableBlobs) open() {
	b.mu.Lock()
	if !b.opened {
		b.opened = true
		close(b.release)
	}
	b.mu.Unlock()
}

func (b *stopTableBlobs) Put(ctx context.Context, data []byte) (string, error) {
	b.mu.Lock()
	held, fail := b.armed, b.fail
	b.armed = false
	b.mu.Unlock()
	if fail {
		return "", errors.New("connection reset: the upload fails")
	}
	if held {
		close(b.reached)
		select {
		case <-b.release:
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	return b.maintenanceBlobs.Put(ctx, data)
}
