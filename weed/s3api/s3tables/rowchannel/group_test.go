package rowchannel

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// queued is how many mutations of the table wait at its gate.
func (h *harness) queued() int {
	h.in.mu.Lock()
	g := h.in.gates[h.table.LockName()]
	h.in.mu.Unlock()
	if g == nil {
		return 0
	}
	g.queueMu.Lock()
	defer g.queueMu.Unlock()
	return len(g.queue)
}

// holdFirst holds the first channel write until n mutations queue behind
// it and held, when set, has run, so they go in the next write together,
// which grouped answers when it is set.
func (h *harness) holdFirst(t *testing.T, n int, held func(), grouped func(*filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error)) {
	t.Helper()
	var writes atomic.Int32
	h.fs.OnCreate(func(req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		h.creates.record(req)
		if req.Directory != h.table.Root() || req.Entry.GetName() != channelName {
			return nil, nil
		}
		switch writes.Add(1) {
		case 1:
			deadline := time.Now().Add(10 * time.Second)
			for h.queued() < n && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if held != nil {
				held()
			}
		case 2:
			if grouped != nil {
				return grouped(req)
			}
		}
		return nil, nil
	})
}

// group runs n calls of fn at once behind a held reservation and returns
// their errors in call order.
func (h *harness) group(t *testing.T, n int, grouped func(*filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error), fn func(i int) error) []error {
	return h.groupHeld(t, n, nil, grouped, fn)
}

// groupHeld is group running held while the queue waits.
func (h *harness) groupHeld(t *testing.T, n int, held func(), grouped func(*filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error), fn func(i int) error) []error {
	t.Helper()
	ctx := context.Background()
	generation := h.state(t).Generation
	h.holdFirst(t, n, held, grouped)
	defer h.fs.OnCreate(func(req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		h.creates.record(req)
		return nil, nil
	})
	blocker := make(chan error, 1)
	writes := len(h.channelWrites())
	go func() {
		_, _, err := h.in.reserve(ctx, h.table, generation, "blocker", 1)
		blocker <- err
	}()
	for len(h.channelWrites()) == writes {
		time.Sleep(time.Millisecond)
	}
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = fn(i)
		}(i)
	}
	wg.Wait()
	if err := <-blocker; err != nil {
		t.Fatalf("blocking reservation: %v", err)
	}
	return errs
}

// Admissions waiting at the gate share channel writes, and still publish
// each batch once at distinct consecutive sequences.
func TestGroupedAdmissions(t *testing.T) {
	h := newHarness(t, Limits{})
	const n = 16
	before := len(h.channelWrites())
	refs := make([]BatchRef, n)
	errs := h.group(t, n, nil, func(i int) error {
		var err error
		refs[i], err = h.in.Admit(context.Background(), h.table, h.state(t).Generation, h.batch(t, i))
		return err
	})
	for i, err := range errs {
		if err != nil {
			t.Fatalf("admit %d: %v", i, err)
		}
	}
	s := h.state(t)
	if s.Head.Sequence != n || s.Head.Rows != n || len(s.Ring) != n || len(s.Reservations) != 1 {
		t.Fatalf("head %+v ring %d reservations %d", s.Head, len(s.Ring), len(s.Reservations))
	}
	seen := map[uint64]bool{}
	for i, ref := range refs {
		if seen[ref.Sequence] || s.Ring[ref.Sequence-1] != ref {
			t.Fatalf("ref %d %+v, ring %+v", i, ref, s.Ring[ref.Sequence-1])
		}
		seen[ref.Sequence] = true
		if got := h.ids(t, ref); len(got) != 1 || got[0] != int64(i) {
			t.Fatalf("batch of admit %d holds %v", i, got)
		}
	}
	// the blocker, one write for every reservation, and the publications
	if writes := len(h.channelWrites()) - before; writes > n+2 {
		t.Fatalf("%d channel writes for %d puts", writes, n)
	}
	for _, req := range h.channelWrites() {
		if req.LockToken == "" || !req.Fsync || !req.RequireNoTtl {
			t.Fatalf("channel write token %q fsync %v require_no_ttl %v", req.LockToken, req.Fsync, req.RequireNoTtl)
		}
	}
}

// A member refused on its own leaves the others of its write untouched.
func TestGroupMemberRefused(t *testing.T) {
	h := newHarness(t, Limits{})
	generation := h.state(t).Generation
	before := len(h.channelWrites())
	errs := h.group(t, 5, nil, func(i int) error {
		g := generation
		if i == 2 {
			g = generation + 1
		}
		_, _, err := h.in.reserve(context.Background(), h.table, g, fmt.Sprintf("b%d", i), 1)
		return err
	})
	for i, err := range errs {
		if i == 2 && !errors.Is(err, ErrClosed) || i != 2 && err != nil {
			t.Fatalf("reserve %d: %v", i, err)
		}
	}
	s := h.state(t)
	if len(s.Reservations) != 5 || s.reservation("b2") >= 0 {
		t.Fatalf("reservations %+v", s.Reservations)
	}
	if writes := len(h.channelWrites()) - before; writes != 2 {
		t.Fatalf("%d channel writes, want the blocker's and one for the group", writes)
	}
}

// A ring that fills within a write turns away the members past its
// capacity.
func TestGroupFillsTheRing(t *testing.T) {
	h := newHarness(t, Limits{RingCapacity: 4})
	generation := h.state(t).Generation
	before := len(h.channelWrites())
	errs := h.group(t, 6, nil, func(i int) error {
		_, _, err := h.in.reserve(context.Background(), h.table, generation, fmt.Sprintf("b%d", i), 1)
		return err
	})
	var throttled int
	for i, err := range errs {
		switch {
		case errors.Is(err, ErrThrottled):
			throttled++
		case err != nil:
			t.Fatalf("reserve %d: %v", i, err)
		}
	}
	if s := h.state(t); throttled != 3 || len(s.Reservations) != 4 {
		t.Fatalf("%d throttled, reservations %+v", throttled, s.Reservations)
	}
	if writes := len(h.channelWrites()) - before; writes != 2 {
		t.Fatalf("%d channel writes, want the blocker's and one for the group", writes)
	}
}

// closeUnder closes the channel at the next epoch, in a new generation, by
// a write under the lock token of req.
func (h *harness) closeUnder(t *testing.T, req *filer_pb.CreateEntryRequest) {
	t.Helper()
	h.writeUnder(t, req, func(s *State) {
		s.State, s.Epoch, s.Generation = StateClosed, s.Epoch+1, s.Generation+1
	})
}

// writeUnder stores the channel as change leaves it, by a write under the
// lock token of req.
func (h *harness) writeUnder(t *testing.T, req *filer_pb.CreateEntryRequest, change func(s *State)) {
	t.Helper()
	stored := h.fs.Get(h.table.Root(), channelName)
	s, err := decodeState(h.table, stored.Content)
	if err != nil {
		t.Fatal(err)
	}
	change(s)
	content, err := s.encode()
	if err != nil {
		t.Fatal(err)
	}
	resp, err := h.fs.Client.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{
		Directory: h.table.Root(),
		Entry:     channelEntry(stored, h.table, content),
		LockName:  req.LockName,
		LockToken: req.LockToken,
	})
	if err != nil || resp.ErrorCode != filer_pb.FilerError_OK {
		t.Fatalf("close: %v %v", resp, err)
	}
}

// A close that lands between a group's read and its write fails the
// compare; read again, every member finds the channel closed.
func TestFenceClosesMidGroup(t *testing.T) {
	ctx := context.Background()
	for _, what := range []string{"reservations", "publications"} {
		t.Run(what, func(t *testing.T) {
			h := newHarness(t, Limits{})
			generation := h.state(t).Generation
			const n = 4
			res := make([]Reservation, n)
			if what == "publications" {
				for i := range res {
					var err error
					if res[i], _, err = h.in.reserve(ctx, h.table, generation, fmt.Sprintf("b%d", i), 1); err != nil {
						t.Fatal(err)
					}
				}
			}
			before := len(h.channelWrites())
			errs := h.group(t, n, func(req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
				h.closeUnder(t, req)
				return nil, nil
			}, func(i int) error {
				var err error
				if what == "publications" {
					_, _, err = h.in.publish(ctx, h.table, res[i], BatchRef{BatchID: res[i].BatchID, Rows: 1, Bytes: 1})
				} else {
					_, _, err = h.in.reserve(ctx, h.table, generation, fmt.Sprintf("b%d", i), 1)
				}
				return err
			})
			for i, err := range errs {
				if !errors.Is(err, ErrClosed) {
					t.Fatalf("%s %d: %v", what, i, err)
				}
			}
			s := h.state(t)
			if s.State != StateClosed || s.Admitted() || len(s.Reservations) != 1 || s.Reservations[0].BatchID != "blocker" {
				t.Fatalf("state %+v", s)
			}
			// the blocker's, the group's that lost to the close, the close,
			// and for publications one dropping their reservations
			want := 3
			if what == "publications" {
				want = 4
			}
			if writes := len(h.channelWrites()) - before; writes != want {
				t.Fatalf("%d channel writes, want %d", writes, want)
			}
		})
	}
}

// A group whose write fails applies each member alone, so each gets the
// outcome it would have had by itself.
func TestFailedGroupWriteAppliesEachAlone(t *testing.T) {
	h := newHarness(t, Limits{})
	generation := h.state(t).Generation
	before := len(h.channelWrites())
	errs := h.group(t, 4, func(*filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		return &filer_pb.CreateEntryResponse{Error: "over quota", ErrorCode: filer_pb.FilerError_READ_ONLY}, nil
	}, func(i int) error {
		g := generation
		if i == 1 {
			g++
		}
		_, _, err := h.in.reserve(context.Background(), h.table, g, fmt.Sprintf("b%d", i), 1)
		return err
	})
	for i, err := range errs {
		if i == 1 && !errors.Is(err, ErrClosed) || i != 1 && err != nil {
			t.Fatalf("reserve %d: %v", i, err)
		}
	}
	if s := h.state(t); len(s.Reservations) != 4 || s.reservation("b1") >= 0 {
		t.Fatalf("reservations %+v", s.Reservations)
	}
	// the blocker's, the failed group's, then three alone
	if writes := len(h.channelWrites()) - before; writes != 5 {
		t.Fatalf("%d channel writes", writes)
	}
}

// A member whose request ended while it waited is not applied.
func TestGroupSkipsAnEndedMember(t *testing.T) {
	h := newHarness(t, Limits{})
	generation := h.state(t).Generation
	ended, cancel := context.WithCancel(context.Background())
	errs := h.groupHeld(t, 3, cancel, nil, func(i int) error {
		ctx := context.Background()
		if i == 0 {
			ctx = ended
		}
		_, _, err := h.in.reserve(ctx, h.table, generation, fmt.Sprintf("b%d", i), 1)
		return err
	})
	for i, err := range errs {
		if i == 0 && !errors.Is(err, context.Canceled) || i != 0 && err != nil {
			t.Fatalf("reserve %d: %v", i, err)
		}
	}
	if s := h.state(t); len(s.Reservations) != 3 || s.reservation("b0") >= 0 {
		t.Fatalf("reservations %+v", s.Reservations)
	}
}

// A member whose request ends while its group waits to write, here behind
// another write to the channel, is left out when the group reads again.
func TestGroupDropsAMemberEndedBeforeARetry(t *testing.T) {
	h := newHarness(t, Limits{})
	generation := h.state(t).Generation
	ended, cancel := context.WithCancel(context.Background())
	errs := h.group(t, 3, func(req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		cancel()
		h.writeUnder(t, req, func(s *State) {
			s.Reservations = append(s.Reservations, Reservation{BatchID: "other", Token: "other", Generation: s.Generation, DeadlineNs: h.now().Add(time.Hour).UnixNano(), Bytes: 1, After: s.Head.Sequence})
		})
		return nil, nil
	}, func(i int) error {
		ctx := context.Background()
		if i == 0 {
			ctx = ended
		}
		_, _, err := h.in.reserve(ctx, h.table, generation, fmt.Sprintf("b%d", i), 1)
		return err
	})
	for i, err := range errs {
		if i == 0 && !errors.Is(err, context.Canceled) || i != 0 && err != nil {
			t.Fatalf("reserve %d: %v", i, err)
		}
	}
	if s := h.state(t); len(s.Reservations) != 4 || s.reservation("b0") >= 0 || s.reservation("other") < 0 {
		t.Fatalf("reservations %+v", s.Reservations)
	}
}

// A member the group leaves out returns without waiting for the write
// that carries the others.
func TestGroupLetsALeftOutMemberGo(t *testing.T) {
	h := newHarness(t, Limits{})
	ctx := context.Background()
	generation := h.state(t).Generation
	ended, cancel := context.WithCancel(ctx)
	returned := make(chan error, 1)
	var writes atomic.Int32
	var waitedOut atomic.Bool
	h.fs.OnCreate(func(req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		h.creates.record(req)
		if req.Directory != h.table.Root() || req.Entry.GetName() != channelName {
			return nil, nil
		}
		switch writes.Add(1) {
		case 1:
			for h.queued() < 3 || selecting() < 3 {
				time.Sleep(time.Millisecond)
			}
		case 2:
			// the group's first write: end b0 and fail the compare
			cancel()
			h.writeUnder(t, req, func(s *State) {
				s.Reservations = append(s.Reservations, Reservation{BatchID: "other", Token: "other", Generation: s.Generation, DeadlineNs: h.now().Add(time.Hour).UnixNano(), Bytes: 1, After: s.Head.Sequence})
			})
		case 4:
			// the retry, without b0: b0 must not wait for it
			select {
			case err := <-returned:
				returned <- err
			case <-time.After(5 * time.Second):
				waitedOut.Store(true)
			}
		}
		return nil, nil
	})
	defer h.fs.OnCreate(func(req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		h.creates.record(req)
		return nil, nil
	})
	blocker := make(chan error, 1)
	go func() {
		_, _, err := h.in.reserve(ctx, h.table, generation, "blocker", 1)
		blocker <- err
	}()
	for writes.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	others := make(chan error, 2)
	for i := 1; i <= 2; i++ {
		go func(i int) {
			_, _, err := h.in.reserve(ctx, h.table, generation, fmt.Sprintf("b%d", i), 1)
			others <- err
		}(i)
	}
	// b0 queues last, so one of the others runs the group
	for selecting() < 2 {
		time.Sleep(time.Millisecond)
	}
	go func() {
		_, _, err := h.in.reserve(ended, h.table, generation, "b0", 1)
		returned <- err
	}()
	if err := <-blocker; err != nil {
		t.Fatalf("blocking reservation: %v", err)
	}
	for i := 0; i < 2; i++ {
		if err := <-others; err != nil {
			t.Fatal(err)
		}
	}
	if err := <-returned; !errors.Is(err, context.Canceled) {
		t.Fatalf("b0: %v", err)
	}
	if waitedOut.Load() {
		t.Fatal("b0 waited for a write that left it out")
	}
	if s := h.state(t); s.reservation("b0") >= 0 || s.reservation("b1") < 0 || s.reservation("b2") < 0 || s.reservation("other") < 0 {
		t.Fatalf("reservations %+v", s.Reservations)
	}
}

// selecting is how many goroutines wait in mutate's select at a gate.
func selecting() int {
	buf := make([]byte, 1<<20)
	buf = buf[:runtime.Stack(buf, true)]
	n := 0
	for _, g := range strings.Split(string(buf), "\n\n") {
		if strings.Contains(g, "[select") && strings.Contains(g, "rowchannel.(*Ingester).mutate(") {
			n++
		}
	}
	return n
}

// A request that ends while it waits at the gate leaves the queue, so the
// next write does not carry it.
func TestGateWaitLeavesTheQueue(t *testing.T) {
	h := newHarness(t, Limits{})
	generation := h.state(t).Generation
	held, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	h.fs.OnCreate(func(req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		h.creates.record(req)
		if req.Entry.GetName() == channelName {
			once.Do(func() {
				close(held)
				<-release
			})
		}
		return nil, nil
	})
	first := make(chan error, 1)
	go func() {
		_, _, err := h.in.reserve(context.Background(), h.table, generation, "holder", 1)
		first <- err
	}()
	<-held
	ctx, cancel := context.WithCancel(context.Background())
	waited := make(chan error, 1)
	go func() {
		_, _, err := h.in.reserve(ctx, h.table, generation, "waiter", 1)
		waited <- err
	}()
	for h.queued() == 0 {
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case err := <-waited:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("waiter: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Error("waiter still blocked at the gate after its request ended")
	}
	if n := h.queued(); n != 0 {
		t.Errorf("%d mutations still queued", n)
	}
	close(release)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.in.reserve(context.Background(), h.table, generation, "after", 1); err != nil {
		t.Fatal(err)
	}
	if s := h.state(t); s.reservation("waiter") >= 0 || s.reservation("holder") < 0 || s.reservation("after") < 0 {
		t.Fatalf("reservations %+v", s.Reservations)
	}
}

// A grouped write that revokes an expired reservation records the revoked
// batch ID in the state every member gets back.
func TestGroupRecordsARevocation(t *testing.T) {
	h := newHarness(t, Limits{ReservationTimeout: 10})
	ctx := context.Background()
	generation := h.state(t).Generation
	if _, _, err := h.in.reserve(ctx, h.table, generation, "old", 1); err != nil {
		t.Fatal(err)
	}
	states := make([]*State, 3)
	errs := h.groupHeld(t, 3, func() { h.advance(time.Minute) }, nil, func(i int) error {
		var err error
		_, states[i], err = h.in.reserve(ctx, h.table, generation, fmt.Sprintf("b%d", i), 1)
		return err
	})
	for i, err := range errs {
		if err != nil {
			t.Fatalf("reserve %d: %v", i, err)
		}
		if !states[i].revoked("old") {
			t.Fatalf("reserve %d got revoked %v", i, states[i].Revoked)
		}
	}
	s := h.state(t)
	if !s.revoked("old") || s.reservation("old") >= 0 {
		t.Fatalf("revoked %v reservations %+v", s.Revoked, s.Reservations)
	}
	for i := range 3 {
		if s.reservation(fmt.Sprintf("b%d", i)) < 0 {
			t.Fatalf("b%d not reserved: %+v", i, s.Reservations)
		}
	}
}

// A grouped restage drops the revocation record of the batch it replaces in
// the write that reserves it.
func TestGroupedRestageDropsTheReplacedRevocation(t *testing.T) {
	h := newHarness(t, Limits{ReservationTimeout: 10})
	ctx := context.Background()
	generation := h.state(t).Generation
	if _, _, err := h.in.reserve(ctx, h.table, generation, "gone", 1); err != nil {
		t.Fatal(err)
	}
	h.advance(time.Minute)
	if n, err := h.in.RevokeExpired(ctx, h.table); err != nil || n != 1 {
		t.Fatalf("revoke: %d %v", n, err)
	}
	if !h.state(t).revoked("gone") {
		t.Fatal("no revocation record")
	}
	errs := h.group(t, 3, nil, func(i int) error {
		replaces := ""
		if i == 1 {
			replaces = "gone"
		}
		_, _, err := h.in.reserveReplacing(ctx, h.table, generation, fmt.Sprintf("b%d", i), 1, replaces)
		return err
	})
	for i, err := range errs {
		if err != nil {
			t.Fatalf("reserve %d: %v", i, err)
		}
	}
	s := h.state(t)
	if s.revoked("gone") {
		t.Fatalf("revocation of the replaced batch kept: %+v", s.Revoked)
	}
	for i := range 3 {
		if s.reservation(fmt.Sprintf("b%d", i)) < 0 {
			t.Fatalf("b%d not reserved: %+v", i, s.Reservations)
		}
	}
}
