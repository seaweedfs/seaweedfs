package volume

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/hostlimit"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// syncStore has the capture lock of a volume, and saves what is written at the
// moment at which a save begins.
type syncStore struct {
	epochHolder
	mu      sync.Mutex
	held    bool
	written uint64
	saves   int
	running int
	takes   time.Duration
	fail    error
	noSlot  int   // so many saves find every slot of the server taken
	tries   int   // saves that asked for a slot
	wait    error // what they hear; every slot is held
	limit   *hostlimit.Limiter
	hangs   chan struct{} // while it is open no ticket can be made
	tickets int           // that were asked for
}

func (p *syncStore) write() uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.written++
	return p.written
}

func (p *syncStore) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.saves
}

// DetachVolumePlain is a stop whose last save has not ended yet.
func (p *syncStore) DetachVolumePlain(ctx context.Context, _ string) (storage.ChunkCutResult, uint64, error) {
	<-ctx.Done()
	return storage.ChunkCutResult{}, 0, ctx.Err()
}

func beginStop(t *testing.T, c *chunkControl) {
	t.Helper()
	if _, err := c.startPlainDetach("v1", time.Hour, time.Time{}); err != nil {
		t.Fatal(err)
	}
}

func (p *syncStore) CutTicket(due int64) (*hostlimit.Ticket, error) {
	p.mu.Lock()
	p.tickets++
	p.mu.Unlock()
	if p.hangs != nil {
		<-p.hangs
	}
	if p.limit == nil {
		return nil, nil
	}
	return p.limit.TakeTicket(due)
}

func (p *syncStore) AdmitManualCut(ctx context.Context, _ string, _ uint64, _ string) (func(context.Context) (storage.ChunkCutResult, error), error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.held {
		return nil, &storage.CutBusyError{CutID: "another", Reason: "capture_held"}
	}
	p.held = true
	return func(ctx context.Context) (storage.ChunkCutResult, error) {
		defer func() { p.mu.Lock(); p.held = false; p.mu.Unlock() }()
		if err := ctx.Err(); err != nil {
			return storage.ChunkCutResult{}, err
		}
		if p.limit != nil {
			slot, err := p.limit.Admit(ctx, 0, func(error) {})
			if err != nil {
				return storage.ChunkCutResult{}, err
			}
			defer p.limit.Release(slot)
		}
		p.mu.Lock()
		p.tries++
		if p.noSlot > 0 {
			p.noSlot--
			wait := p.wait
			p.mu.Unlock()
			if wait == nil {
				wait = hostlimit.ErrSlotsHeld
			}
			return storage.ChunkCutResult{}, fmt.Errorf("save: %w", wait)
		}
		h, takes, fail := p.written, p.takes, p.fail
		p.saves++
		p.mu.Unlock()
		select {
		case <-time.After(takes):
		case <-ctx.Done():
			return storage.ChunkCutResult{}, ctx.Err()
		}
		r := storage.ChunkCutResult{H: h}
		r.Head.Gen = 5
		return r, fail
	}, nil
}

func syncTest(t *testing.T, takes time.Duration, f func(t *testing.T, p *syncStore, c *chunkControl)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		p := &syncStore{epochHolder: epochHolder{fakeChunkProvider: &fakeChunkProvider{}}, takes: takes}
		c := NewChunkControl(p, nil, chunkstore.VolumeRef{}).(*chunkControl)
		defer func() { _ = c.closeSnapshotOperations(context.Background()) }()
		f(t, p, c)
	})
}

type synced struct {
	r   ChunkCutResponse
	err error
}

// until polls in the time of the test's bubble.
func until(t *testing.T, what string, is func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := waits.Poll(ctx, what, time.Millisecond, func(context.Context) (bool, error) { return is(), nil }); err != nil {
		t.Fatal(err)
	}
}

func (p *syncStore) tried() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.tries
}

func syncLater(c *chunkControl, ctx context.Context) chan synced {
	ch := make(chan synced, 1)
	go func() { r, err := c.syncToStore(ctx, "v1"); ch <- synced{r, err} }()
	synctest.Wait()
	return ch
}

// soon is the answer of a call that a stop ends, within a second.
func soon(t *testing.T, what string, ch chan synced) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	a, err := waits.Recv(ctx, what, ch)
	if err != nil {
		t.Fatal(err)
	}
	return a.err
}

// The content of the save that runs was fixed before the call.
func TestChunkSyncDoesNotTakeTheSaveThatRuns(t *testing.T) {
	syncTest(t, time.Minute, func(t *testing.T, p *syncStore, c *chunkControl) {
		timer, err := p.AdmitManualCut(context.Background(), "", 0, "")
		if err != nil {
			t.Fatal(err)
		}
		go timer(context.Background())
		synctest.Wait()
		want := p.write()
		a := <-syncLater(c, context.Background())
		if a.err != nil || a.r.CutLSN < want {
			t.Fatalf("saved up to %d, %v; want at least %d", a.r.CutLSN, a.err, want)
		}
	})
}

func TestChunkSyncManyCallsShareASave(t *testing.T) {
	syncTest(t, time.Minute, func(t *testing.T, p *syncStore, c *chunkControl) {
		first := p.write()
		one := syncLater(c, context.Background())
		second := p.write()
		var rest []chan synced
		for range 19 {
			rest = append(rest, syncLater(c, context.Background()))
		}
		if a := <-one; a.err != nil || a.r.CutLSN != first {
			t.Errorf("the first call: up to %d, %v; want %d", a.r.CutLSN, a.err, first)
		}
		for i, ch := range rest {
			if a := <-ch; a.err != nil || a.r.CutLSN < second {
				t.Fatalf("call %d beside it: up to %d, %v; want at least %d", i, a.r.CutLSN, a.err, second)
			}
		}
		if n := p.count(); n != 2 {
			t.Errorf("%d saves for 20 calls; want 2", n)
		}
	})
}

// Other volumes have every slot of the server: that is a wait, and no failure. A
// stop does not wait with it.
func TestChunkSyncWaitsForASlot(t *testing.T) {
	syncTest(t, time.Minute, func(t *testing.T, p *syncStore, c *chunkControl) {
		p.noSlot = 40
		first := p.write()
		one := syncLater(c, context.Background())
		want := p.write()
		two := syncLater(c, context.Background())
		if a := <-one; a.err != nil || a.r.CutLSN < first {
			t.Errorf("the first call: up to %d, %v; want at least %d", a.r.CutLSN, a.err, first)
		}
		if a := <-two; a.err != nil || a.r.CutLSN < want {
			t.Errorf("the call beside it: up to %d, %v; want at least %d", a.r.CutLSN, a.err, want)
		}
		if n := p.count(); n > 2 {
			t.Errorf("%d saves for two calls", n)
		}
		p.mu.Lock()
		p.noSlot = 1 << 30
		p.mu.Unlock()
		three := syncLater(c, context.Background())
		beginStop(t, c)
		if soon(t, "a call that waits for a slot beside a stop", three) == nil {
			t.Error("saved without a slot")
		}
	})
}

// However many calls come and leave while the server has no slot, one save asks for
// it, and the first one that gets it answers all who are still there.
func TestChunkSyncOneSaveWaitsForTheSlot(t *testing.T) {
	for _, wait := range []error{hostlimit.ErrSlotsHeld, storage.ErrCutYielded} {
		syncTest(t, time.Minute, func(t *testing.T, p *syncStore, c *chunkControl) {
			p.noSlot, p.wait = 1<<30, wait
			ctx, leave := context.WithCancel(context.Background())
			var stay []chan synced
			for range 20 {
				p.write()
				stay = append(stay, syncLater(c, context.Background()))
				syncLater(c, ctx)
				n := p.tried()
				until(t, "the next try for a slot", func() bool { return p.tried() > n })
			}
			want := p.write()
			stay = append(stay, syncLater(c, context.Background()))
			leave()
			synctest.Wait()
			c.opMu.Lock()
			if n := len(c.syncNext) + len(c.syncNow); n != len(stay) {
				t.Errorf("%d calls are kept; %d wait", n, len(stay))
			}
			c.opMu.Unlock()
			n, from := p.tried(), time.Now()
			until(t, "10 more tries for a slot", func() bool { return p.tried() >= n+10 })
			if d := time.Since(from); d < 9*syncSlotPoll {
				t.Errorf("10 tries for a slot in %v; one save makes them in %v", d, 10*syncSlotPoll)
			}
			p.mu.Lock()
			p.noSlot = 0
			p.mu.Unlock()
			for i, ch := range stay {
				if a := <-ch; a.err != nil || a.r.CutLSN != want {
					t.Fatalf("call %d after the slot was free: up to %d, %v; want %d", i, a.r.CutLSN, a.err, want)
				}
			}
			if n := p.count(); n != 1 {
				t.Errorf("%d saves; want 1", n)
			}
		})
	}
}

// When every caller has left, nothing goes on asking for a slot.
func TestChunkSyncNobodyWaitsForTheSlot(t *testing.T) {
	syncTest(t, time.Minute, func(t *testing.T, p *syncStore, c *chunkControl) {
		p.noSlot = 1 << 30
		ctx, leave := context.WithCancel(context.Background())
		for range 5 {
			syncLater(c, ctx)
		}
		leave()
		until(t, "the end of a save that nobody waits for", func() bool {
			c.opMu.Lock()
			defer c.opMu.Unlock()
			return !c.syncRuns && c.opAdmissions == 0
		})
		p.mu.Lock()
		p.noSlot = 0
		p.mu.Unlock()
		if _, err := c.syncToStore(context.Background(), "v1"); err != nil {
			t.Errorf("the next call: %v", err)
		}
	})
}

// The same while another save has the volume's capture: nothing goes on looking for it.
func TestChunkSyncNobodyWaitsForTheCapture(t *testing.T) {
	syncTest(t, time.Minute, func(t *testing.T, p *syncStore, c *chunkControl) {
		other, err := p.AdmitManualCut(context.Background(), "", 0, "")
		if err != nil {
			t.Fatal(err)
		}
		ctx, leave := context.WithCancel(context.Background())
		for range 5 {
			syncLater(c, ctx)
		}
		leave()
		until(t, "the end of a save that nobody waits for", func() bool {
			c.opMu.Lock()
			defer c.opMu.Unlock()
			return !c.syncRuns && c.opAdmissions == 0
		})
		next := syncLater(c, context.Background())
		if _, err := other(context.Background()); err != nil {
			t.Fatal(err)
		}
		if a := <-next; a.err != nil {
			t.Errorf("the next call: %v", a.err)
		}
		if n := p.count(); n != 2 {
			t.Errorf("%d saves; want the other one and one more", n)
		}
	})
}

// The disk hangs while the ticket is given back: a stop goes on, the calls hear it,
// and no second goroutine comes.
func TestChunkSyncAHangingTicketHoldsNoStop(t *testing.T) {
	dir := t.TempDir()
	syncTest(t, time.Minute, func(t *testing.T, p *syncStore, c *chunkControl) {
		limit, err := hostlimit.New(hostlimit.DefaultConfig(dir))
		if err != nil {
			t.Fatal(err)
		}
		defer limit.Close()
		p.limit = limit
		hangs, leaves := make(chan struct{}), 0
		c.testLeaveQueue = func() {
			leaves++
			if !c.opMu.TryLock() {
				t.Error("the ticket is given back under the lock that a stop needs")
				return
			}
			c.opMu.Unlock()
			<-hangs
		}
		if _, err := c.syncToStore(context.Background(), "v1"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		waiting := []chan synced{syncLater(c, context.Background()), syncLater(c, context.Background())}
		stopped := make(chan synced, 1)
		go func() {
			_, err := c.startPlainDetach("v1", time.Hour, time.Time{})
			stopped <- synced{err: err}
		}()
		if err := soon(t, "a stop beside a ticket that hangs", stopped); err != nil {
			t.Fatal(err)
		}
		for _, ch := range waiting {
			var busy *storage.CutBusyError
			if err := soon(t, "a call beside that stop", ch); !errors.As(err, &busy) {
				t.Errorf("a call beside that stop: %v", err)
			}
		}
		close(hangs)
		synctest.Wait()
		c.opMu.Lock()
		defer c.opMu.Unlock()
		if c.syncRuns || leaves != 1 || p.count() != 1 {
			t.Errorf("runs %v, %d goroutines gave a ticket back, %d saves; want an end, 1 and 1", c.syncRuns, leaves, p.count())
		}
	})
}

// The disk hangs while a ticket is made: the volume's capture is free for a stop,
// which goes on, and the call hears it.
func TestChunkSyncAHangingNewTicketHoldsNoStop(t *testing.T) {
	syncTest(t, time.Minute, func(t *testing.T, p *syncStore, c *chunkControl) {
		p.hangs = make(chan struct{})
		one := syncLater(c, context.Background())
		stop, err := p.AdmitManualCut(context.Background(), "", 0, "")
		if err != nil {
			t.Fatalf("the capture, which a stop needs: %v", err)
		}
		beginStop(t, c)
		var busy *storage.CutBusyError
		if err := soon(t, "a call beside that stop", one); !errors.As(err, &busy) {
			t.Errorf("a call beside that stop: %v", err)
		}
		close(p.hangs)
		until(t, "the end of the save that made the ticket", func() bool {
			c.opMu.Lock()
			defer c.opMu.Unlock()
			return !c.syncRuns
		})
		if n := p.count(); n != 0 {
			t.Errorf("%d saves of the call; want none", n)
		}
		if _, err := stop(context.Background()); err != nil {
			t.Error(err)
		}
	})
}

// A save that gave its slot away has used its ticket up. When the last caller leaves
// before the next turn, or a stop comes, no other ticket is made.
func TestChunkSyncNoTicketForNobody(t *testing.T) {
	for _, stops := range []bool{false, true} {
		syncTest(t, time.Minute, func(t *testing.T, p *syncStore, c *chunkControl) {
			p.noSlot, p.wait = 1<<30, storage.ErrCutYielded
			ctx, leave := context.WithCancel(context.Background())
			defer leave()
			syncLater(c, ctx)
			c.opMu.Lock()
			if len(c.syncNext) != 1 || p.tried() != 1 {
				t.Errorf("%d calls wait after %d tries; want 1 after 1", len(c.syncNext), p.tried())
			}
			c.opMu.Unlock()
			if stops {
				beginStop(t, c)
			} else {
				leave()
			}
			until(t, "the end of a save that nobody waits for", func() bool {
				c.opMu.Lock()
				defer c.opMu.Unlock()
				return !c.syncRuns
			})
			p.mu.Lock()
			defer p.mu.Unlock()
			if p.tickets != 1 {
				t.Errorf("a stop: %t: %d tickets were made; want 1", stops, p.tickets)
			}
		})
	}
}

// Agents that call without a pause, on more volumes than the server has slots: the
// save of a timer that comes due gets its turn, and so do the agents after it.
func TestChunkSyncLeavesATurnToTheTimers(t *testing.T) {
	cfg := hostlimit.DefaultConfig(t.TempDir())
	cfg.NormalSlots = 1
	limiter := func() *hostlimit.Limiter { // each volume has a process of its own
		l, err := hostlimit.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(l.Close)
		return l
	}
	ctx, end := context.WithTimeout(context.Background(), time.Minute)
	var agents sync.WaitGroup
	defer agents.Wait()
	defer end()
	var stores []*syncStore
	for range 3 {
		p := &syncStore{epochHolder: epochHolder{fakeChunkProvider: &fakeChunkProvider{}}, takes: 20 * time.Millisecond, limit: limiter()}
		c := NewChunkControl(p, nil, chunkstore.VolumeRef{}).(*chunkControl)
		stores = append(stores, p)
		agents.Go(func() {
			for ctx.Err() == nil {
				if _, err := c.syncToStore(ctx, "v1"); err != nil && ctx.Err() == nil {
					t.Errorf("agentsync: %v", err)
					return
				}
			}
			_ = c.closeSnapshotOperations(context.Background())
		})
	}
	saves := func() (n int) {
		for _, p := range stores {
			n += p.count()
		}
		return n
	}
	each := func() error { // every agent has another save
		var was []int
		for _, p := range stores {
			was = append(was, p.count())
		}
		return waits.Poll(ctx, "a save of every agent", 10*time.Millisecond, func(context.Context) (bool, error) {
			for i, p := range stores {
				if p.count() == was[i] {
					return false, fmt.Errorf("agent %d has none", i)
				}
			}
			return true, nil
		})
	}
	if err := each(); err != nil {
		t.Fatal(err)
	}
	timer := limiter()
	for turn := range 5 {
		place, err := timer.TakeTicket(hostlimit.HostNow())
		if err != nil {
			t.Fatal(err)
		}
		before := saves()
		err = waits.Poll(ctx, "a slot for the save of a timer", 100*time.Millisecond, func(context.Context) (bool, error) {
			slot, err := timer.Admit(hostlimit.WithTicket(ctx, place), 0, func(error) {})
			if err != nil {
				return false, err
			}
			timer.Release(slot)
			return true, nil
		})
		place.Close()
		if n := saves() - before; err != nil || n > len(stores) {
			t.Fatalf("turn %d: %d saves of agents went before the timer's: %v; want at most one each", turn, n, err)
		}
	}
	if err := each(); err != nil {
		t.Error(err)
	}
}

// No answer is kept, so no number of calls fills anything up.
func TestChunkSyncOneCallAfterTheOther(t *testing.T) {
	syncTest(t, time.Millisecond, func(t *testing.T, p *syncStore, c *chunkControl) {
		for i := range 20 {
			want := p.write()
			if r, err := c.syncToStore(context.Background(), "v1"); err != nil || r.CutLSN != want {
				t.Fatalf("call %d: up to %d, %v; want %d", i, r.CutLSN, err, want)
			}
		}
		if n := len(c.cuts); n != 0 {
			t.Errorf("%d saves are kept after their answers", n)
		}
		if _, err := c.startManualCut(context.Background(), "v1", 0, time.Second, time.Time{}); err != nil {
			t.Errorf("a save by command after them: %v", err)
		}
	})
}

func TestChunkSyncAFailedSaveIsNobodysYes(t *testing.T) {
	syncTest(t, time.Minute, func(t *testing.T, p *syncStore, c *chunkControl) {
		p.write()
		one := syncLater(c, context.Background())
		p.mu.Lock()
		p.fail = storage.ErrChunkRemoteFull
		p.mu.Unlock()
		two, three := syncLater(c, context.Background()), syncLater(c, context.Background())
		if a := <-one; a.err != nil {
			t.Errorf("the save before: %v", a.err)
		}
		for _, ch := range []chan synced{two, three} {
			if a := <-ch; !errors.Is(a.err, storage.ErrChunkRemoteFull) {
				t.Errorf("a call of the failed save: %+v, %v", a.r, a.err)
			}
		}
		p.mu.Lock()
		p.fail = nil
		p.mu.Unlock()
		if _, err := c.syncToStore(context.Background(), "v1"); err != nil {
			t.Errorf("the next call: %v", err)
		}
	})
}

// A caller who leaves takes nothing from those who share its save.
func TestChunkSyncACallerLeaves(t *testing.T) {
	syncTest(t, time.Minute, func(t *testing.T, p *syncStore, c *chunkControl) {
		p.write()
		one := syncLater(c, context.Background())
		want := p.write()
		ctx, leave := context.WithCancel(context.Background())
		two, three := syncLater(c, ctx), syncLater(c, context.Background())
		leave()
		synctest.Wait()
		select {
		case a := <-two:
			if a.err == nil {
				t.Error("the caller who left was told that it is saved")
			}
		default:
			t.Error("the caller who left still waits")
		}
		<-one
		if a := <-three; a.err != nil || a.r.CutLSN < want {
			t.Errorf("the one who stayed: up to %d, %v; want %d", a.r.CutLSN, a.err, want)
		}
	})
}

// A stop makes its own last save, and no call may put it off.
func TestChunkSyncBesideAStop(t *testing.T) {
	syncTest(t, time.Minute, func(t *testing.T, p *syncStore, c *chunkControl) {
		p.write()
		one := syncLater(c, context.Background())
		two := syncLater(c, context.Background())
		beginStop(t, c)
		var busy *storage.CutBusyError
		if err := soon(t, "a call that waits for its save beside a stop", two); !errors.As(err, &busy) || busy.Reason != "detach_in_progress" {
			t.Errorf("the call that waited: %v", err)
		}
		if a := <-one; a.err != nil {
			t.Errorf("the save that ran when the stop came: %v", a.err)
		}
		if _, err := c.syncToStore(context.Background(), "v1"); err == nil {
			t.Error("a call beside a stop was told that it is saved")
		}
		if n := p.count(); n != 1 {
			t.Errorf("%d saves; want 1", n)
		}
	})
}

func TestChunkSyncTheProcessCloses(t *testing.T) {
	syncTest(t, time.Hour, func(t *testing.T, p *syncStore, c *chunkControl) {
		p.write()
		one, two := syncLater(c, context.Background()), syncLater(c, context.Background())
		if err := c.closeSnapshotOperations(context.Background()); err != nil {
			t.Fatal(err)
		}
		for _, ch := range []chan synced{one, two} {
			if a := <-ch; a.err == nil {
				t.Error("a call was told that it is saved")
			}
		}
		if _, err := c.syncToStore(context.Background(), "v1"); !errors.Is(err, storage.ErrChunkLayerClosed) {
			t.Errorf("a call after it: %v", err)
		}
	})
}

// POST /chunk/sync: a yes names the saved state; everything else is no, or not known.
func TestChunkSyncAnswers(t *testing.T) {
	p := &syncStore{epochHolder: epochHolder{fakeChunkProvider: &fakeChunkProvider{}, epoch: 3}}
	s, c, id := attachServer(t, p)
	at := `,"at":"` + id + `,3"`
	post := func(fields string) (int, map[string]any) {
		w := serve(t, s, http.MethodPost, "/chunk/sync", `{"volumeID":"v1"`+fields+`}`, "")
		var body map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		return w.Code, body
	}
	if status, body := post(at + `,"right":"c.7"`); status != http.StatusNotFound || body["code"] != "not_found" {
		t.Errorf("without rights: %d %v; want the answer of an unknown route", status, body)
	}
	s.SetVolumeRights(&fakeRights{}) // its right is c.7
	p.write()
	if status, body := post(at + `,"right":"c.7","timeoutMs":1000`); status != http.StatusOK || body["volumeID"] != "v1" || body["right"] != "c.7" || body["cutLSN"] != 1.0 || body["headGen"] != 5.0 {
		t.Errorf("a sync: %d %v; want 200, the right, position 1 and record 5", status, body)
	}
	saves := p.count()
	for what, c := range map[string]struct {
		fields string
		status int
		code   string
	}{
		"no incarnation": {`,"right":"c.7"`, http.StatusConflict, "named_request_unchecked"},
		"no right":       {at, http.StatusBadRequest, "bad_request"},
		"another right":  {at + `,"right":"c.6"`, http.StatusConflict, "right_mismatch"},
	} {
		if status, body := post(c.fields); status != c.status || body["code"] != c.code {
			t.Errorf("%s: %d %v; want %d %s", what, status, body, c.status, c.code)
		}
	}
	if n := p.count(); n != saves {
		t.Errorf("%d saves by calls that were refused", n-saves)
	}
	for _, f := range []struct {
		fail   error
		status int
		code   string
		cause  any
	}{
		{storage.ErrChunkRemoteFull, http.StatusConflict, "not_in_store", "remote_full"},
		{errors.New("anything"), http.StatusConflict, "not_in_store", "internal"},
		{storage.ErrChunkCASOutcomeUnknown, http.StatusServiceUnavailable, "outcome_unknown", nil},
	} {
		p.fail = f.fail
		if status, body := post(at + `,"right":"c.7"`); status != f.status || body["code"] != f.code || body["cause"] != f.cause || body["retryable"] != true {
			t.Errorf("a save that failed with %v: %d %v; want %d %s, cause %v, retryable", f.fail, status, body, f.status, f.code, f.cause)
		}
	}
	p.fail = nil
	beginStop(t, c)
	if status, body := post(at + `,"right":"c.7"`); status != http.StatusConflict || body["code"] != "stopping" || body["retryable"] != true {
		t.Errorf("beside a stop: %d %v; want 409 stopping", status, body)
	}
	if w := serve(t, s, http.MethodGet, "/chunk/sync?volume=v1", "", ""); w.Code != http.StatusMethodNotAllowed {
		t.Errorf("GET /chunk/sync: %d; want 405", w.Code)
	}
}
