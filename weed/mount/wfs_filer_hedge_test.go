package mount

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

// readFiler answers lookups and listings after delay: a filer that is slow but
// answers, or a fast one.
type readFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	delay     time.Duration
	size      uint64   // the size a lookup reports
	entries   []string // the names a listing sends
	snapshot  int64    // the listing's snapshot; sent in the trailer when empty
	notFound  bool     // lookups answer that nothing is there
	store     int32    // the signature kept in the filer's store
	lookups   atomic.Int32
	listings  atomic.Int32
	abandoned chan struct{} // gets a value when a call is cancelled before it answered
}

func newReadFiler(delay time.Duration) *readFiler {
	return &readFiler{delay: delay, store: 1, abandoned: make(chan struct{}, 16)}
}

func (f *readFiler) wait(ctx context.Context) error {
	select {
	case <-time.After(f.delay):
		return nil
	case <-ctx.Done():
		f.abandoned <- struct{}{}
		return ctx.Err()
	}
}

func (f *readFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	f.lookups.Add(1)
	if err := f.wait(ctx); err != nil {
		return nil, err
	}
	if f.notFound {
		return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: req.Name, Attributes: &filer_pb.FuseAttributes{FileSize: f.size}}}, nil
}

func (f *readFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	f.listings.Add(1)
	if err := f.wait(stream.Context()); err != nil {
		return err
	}
	if len(f.entries) == 0 {
		stream.SetTrailer(metadata.Pairs(filer_pb.ListSnapshotTsNsTrailerKey, strconv.FormatInt(f.snapshot, 10)))
		return nil
	}
	for _, name := range f.entries {
		if name <= req.StartFromFileName {
			continue
		}
		if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: &filer_pb.Entry{Name: name}, SnapshotTsNs: f.snapshot}); err != nil {
			return err
		}
	}
	return nil
}

func (f *readFiler) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{Signature: atomic.LoadInt32(&f.store)}, nil
}

func shortFilerReadDelay(t *testing.T, d time.Duration) {
	t.Helper()
	savedDelay, savedHedges := filerReadAnswerDelay, filerReadHedges
	filerReadAnswerDelay, filerReadHedges = d, util_http.NewHedgeBudget()
	t.Cleanup(func() { filerReadAnswerDelay, filerReadHedges = savedDelay, savedHedges })
}

func hedgeTestWFS(t *testing.T, filers ...*readFiler) *WFS {
	t.Helper()
	wfs := newInvalidateTestWFS(t)
	wfs.option.FilerAddresses = nil
	for _, f := range filers {
		wfs.option.FilerAddresses = append(wfs.option.FilerAddresses, listenFiler(t, f))
	}
	atomic.StoreInt32(&wfs.option.filerIndex, 0)
	return wfs
}

func lookupThroughWalk(wfs *WFS) (*filer_pb.Entry, error) {
	var entry *filer_pb.Entry
	err := wfs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		resp, err := filer_pb.LookupEntry(context.Background(), client, &filer_pb.LookupDirectoryEntryRequest{Directory: "/dir", Name: "file"})
		if err != nil {
			return err
		}
		entry = resp.Entry
		return nil
	})
	return entry, err
}

func expectAbandoned(t *testing.T, f *readFiler, what string) {
	t.Helper()
	select {
	case <-f.abandoned:
	case <-time.After(5 * time.Second):
		t.Fatalf("%s: the slow filer's call was not cancelled once another filer answered", what)
	}
}

// A lookup the walk's filer is slow to answer is answered by the next filer,
// the slow call is cancelled, and the next lookups go to the filer that
// answered.
func TestFilerLookupHedgesPastASlowFiler(t *testing.T) {
	shortFilerReadDelay(t, 50*time.Millisecond)
	slow, fast := newReadFiler(10*time.Second), newReadFiler(0)
	slow.size, fast.size = 1, 2
	wfs := hedgeTestWFS(t, slow, fast)

	started := time.Now()
	entry, err := lookupThroughWalk(wfs)
	if err != nil || entry.GetAttributes().GetFileSize() != 2 {
		t.Fatalf("lookup got %v, %v; want the fast filer's entry", entry, err)
	}
	if took := time.Since(started); took > 2*time.Second {
		t.Fatalf("lookup took %v; the slow filer was waited for", took)
	}
	expectAbandoned(t, slow, "lookup")
	if got := atomic.LoadInt32(&wfs.option.filerIndex); got != 1 {
		t.Fatalf("filer index %d after the hedge, want 1: the filer that answered", got)
	}

	if _, err := lookupThroughWalk(wfs); err != nil {
		t.Fatalf("second lookup: %v", err)
	}
	if n := slow.lookups.Load(); n != 1 {
		t.Fatalf("slow filer asked %d times, want once: the next lookup goes to the filer that answered", n)
	}
}

// A listing the walk's filer is slow to start comes from the next filer, each
// entry once, with that filer's snapshot.
func TestFilerListingHedgesPastASlowFiler(t *testing.T) {
	shortFilerReadDelay(t, 50*time.Millisecond)
	slow, fast := newReadFiler(10*time.Second), newReadFiler(0)
	slow.entries, slow.snapshot = []string{"x"}, 1
	fast.entries, fast.snapshot = []string{"a", "b", "c"}, 2
	wfs := hedgeTestWFS(t, slow, fast)

	var names []string
	started := time.Now()
	snapshot, err := filer_pb.ReadDirAllEntriesWithSnapshot(context.Background(), wfs, util.FullPath("/dir"), "", func(entry *filer_pb.Entry, isLast bool) error {
		names = append(names, entry.Name)
		return nil
	})
	if err != nil {
		t.Fatalf("listing: %v", err)
	}
	if took := time.Since(started); took > 2*time.Second {
		t.Fatalf("listing took %v; the slow filer was waited for", took)
	}
	if len(names) != 3 || names[0] != "a" || names[1] != "b" || names[2] != "c" || snapshot != 2 {
		t.Fatalf("listed %v at snapshot %d, want [a b c] at 2 from the fast filer", names, snapshot)
	}
	expectAbandoned(t, slow, "listing")
}

// An empty listing that wins the race still carries its snapshot, which the
// filer sends in the trailer.
func TestFilerListingHedgeKeepsTheTrailerSnapshot(t *testing.T) {
	shortFilerReadDelay(t, 50*time.Millisecond)
	slow, fast := newReadFiler(10*time.Second), newReadFiler(0)
	fast.snapshot = 7
	wfs := hedgeTestWFS(t, slow, fast)

	snapshot, err := filer_pb.ReadDirAllEntriesWithSnapshot(context.Background(), wfs, util.FullPath("/dir"), "", func(entry *filer_pb.Entry, isLast bool) error {
		t.Fatalf("an empty listing sent %q", entry.Name)
		return nil
	})
	if err != nil || snapshot != 7 {
		t.Fatalf("empty listing: snapshot %d, %v; want 7 from the trailer", snapshot, err)
	}
}

// A filer that answers in time is the only one asked.
func TestFilerReadDoesNotHedgeAFilerThatAnswers(t *testing.T) {
	shortFilerReadDelay(t, 500*time.Millisecond)
	first, second := newReadFiler(0), newReadFiler(0)
	first.entries = []string{"a"}
	wfs := hedgeTestWFS(t, first, second)

	if _, err := lookupThroughWalk(wfs); err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if err := filer_pb.ReadDirAllEntries(context.Background(), wfs, util.FullPath("/dir"), "", func(*filer_pb.Entry, bool) error { return nil }); err != nil {
		t.Fatalf("listing: %v", err)
	}
	if l, s := second.lookups.Load(), second.listings.Load(); l != 0 || s != 0 {
		t.Fatalf("second filer asked %d lookups and %d listings, want none", l, s)
	}
}

// A missing entry is the filer's answer: taken as it is, nobody else asked.
func TestFilerReadTakesAnAnswerThatNothingIsThere(t *testing.T) {
	shortFilerReadDelay(t, 500*time.Millisecond)
	first, second := newReadFiler(0), newReadFiler(0)
	first.notFound = true
	wfs := hedgeTestWFS(t, first, second)

	if _, err := lookupThroughWalk(wfs); !errors.Is(err, filer_pb.ErrNotFound) {
		t.Fatalf("lookup got %v, want ErrNotFound", err)
	}
	if n := second.lookups.Load(); n != 0 {
		t.Fatalf("second filer asked %d times, want never", n)
	}
	if got := atomic.LoadInt32(&wfs.option.filerIndex); got != 0 {
		t.Fatalf("filer index %d, want 0", got)
	}
}

// With the budget spent, a slow filer is waited out as before.
func TestFilerReadHedgesOnlyWithinBudget(t *testing.T) {
	shortFilerReadDelay(t, 20*time.Millisecond)
	for filerReadHedges.Spend() {
	}
	slow, fast := newReadFiler(300*time.Millisecond), newReadFiler(0)
	slow.size = 1
	wfs := hedgeTestWFS(t, slow, fast)

	started := time.Now()
	entry, err := lookupThroughWalk(wfs)
	if err != nil || entry.GetAttributes().GetFileSize() != 1 {
		t.Fatalf("lookup got %v, %v; want the slow filer's entry", entry, err)
	}
	if took := time.Since(started); took < 300*time.Millisecond {
		t.Fatalf("lookup took %v; without budget it should have waited for the slow filer", took)
	}
	if n := fast.lookups.Load(); n != 0 {
		t.Fatalf("other filer asked %d times without budget, want never", n)
	}
}

// One read asks at most maxFilerReadHedges more filers, one per delay.
func TestFilerReadAsksAtMostTwoMoreFilers(t *testing.T) {
	shortFilerReadDelay(t, 30*time.Millisecond)
	filers := []*readFiler{newReadFiler(400 * time.Millisecond), newReadFiler(400 * time.Millisecond), newReadFiler(400 * time.Millisecond), newReadFiler(0)}
	filers[0].size = 1
	wfs := hedgeTestWFS(t, filers...)

	entry, err := lookupThroughWalk(wfs)
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if n := filers[3].lookups.Load(); n != 0 {
		t.Fatalf("fourth filer asked %d times, want never: two hedges at most", n)
	}
	if filers[1].lookups.Load() != 1 || filers[2].lookups.Load() != 1 {
		t.Fatalf("hedges reached filers 2 and 3 %d and %d times, want once each", filers[1].lookups.Load(), filers[2].lookups.Load())
	}
	if entry == nil {
		t.Fatal("no entry")
	}
}

// A filer that is down fails fast and the walk moves on as it did: no budget is
// spent on it.
func TestFilerReadFailureStillGoesToTheWalk(t *testing.T) {
	shortFilerReadDelay(t, time.Second)
	live := newReadFiler(0)
	live.size = 5
	wfs := newInvalidateTestWFS(t)
	wfs.option.FilerAddresses = []pb.ServerAddress{pb.NewServerAddressWithGrpcPort("127.0.0.1:1", 1), listenFiler(t, live)}
	atomic.StoreInt32(&wfs.option.filerIndex, 0)

	started := time.Now()
	entry, err := lookupThroughWalk(wfs)
	if err != nil || entry.GetAttributes().GetFileSize() != 5 {
		t.Fatalf("lookup got %v, %v; want the live filer's entry", entry, err)
	}
	if took := time.Since(started); took >= time.Second {
		t.Fatalf("lookup took %v; a refused connection should move on at once", took)
	}
	if got := atomic.LoadInt32(&wfs.option.filerIndex); got != 1 {
		t.Fatalf("filer index %d, want 1", got)
	}
}

// failingFiler fails every read with err, a listing after the entries in
// partial.
type failingFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	err     error
	partial []string
}

func (f *failingFiler) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{Signature: 1}, nil
}

func (f *failingFiler) LookupDirectoryEntry(context.Context, *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	return nil, f.err
}

func (f *failingFiler) ListEntries(_ *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	for _, name := range f.partial {
		if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: &filer_pb.Entry{Name: name, WormEnforcedAtTsNs: 1}, SnapshotTsNs: 1}); err != nil {
			return err
		}
	}
	return f.err
}

// A filer that fails the read it was asked as a hedge does not end it: the slow
// filer's answer is still waited for.
func TestFilerReadHedgeFailureLeavesTheReadToTheSlowFiler(t *testing.T) {
	for name, failure := range map[string]error{
		"stream reset": status.Error(codes.Internal, "stream terminated by RST_STREAM with code 2"),
		"store down":   status.Error(codes.Unknown, "find entry: database is down"),
	} {
		t.Run(name, func(t *testing.T) {
			shortFilerReadDelay(t, 50*time.Millisecond)
			slow := newReadFiler(300 * time.Millisecond)
			slow.size, slow.entries = 1, []string{"a"}
			wfs := hedgeTestWFS(t, slow)
			wfs.option.FilerAddresses = append(wfs.option.FilerAddresses, listenFiler(t, &failingFiler{err: failure}))

			if entry, err := lookupThroughWalk(wfs); err != nil || entry.GetAttributes().GetFileSize() != 1 {
				t.Errorf("lookup got %v, %v; want the slow filer's entry", entry, err)
			}
			var names []string
			err := filer_pb.ReadDirAllEntries(context.Background(), wfs, util.FullPath("/dir"), "", func(entry *filer_pb.Entry, _ bool) error {
				names = append(names, entry.Name)
				return nil
			})
			if err != nil || len(names) != 1 || names[0] != "a" {
				t.Errorf("listed %v, %v; want [a] from the slow filer", names, err)
			}
		})
	}
}

// A filer that wins a listing and then fails it leaves the slow filer's
// connection, and the calls in flight on it, alone; the slow filer then lists
// the rest, and no entry is seen twice.
func TestFilerListingHedgeFailureKeepsTheSlowFilersConnection(t *testing.T) {
	shortFilerReadDelay(t, 50*time.Millisecond)
	slow := newReadFiler(500 * time.Millisecond)
	slow.entries = []string{"a", "b", "c"}
	wfs := hedgeTestWFS(t, slow)
	failing := &failingFiler{err: status.Error(codes.Internal, "boom"), partial: []string{"a", "b"}}
	wfs.option.FilerAddresses = append(wfs.option.FilerAddresses, listenFiler(t, failing))

	bystander := make(chan error, 1)
	go func() {
		bystander <- wfs.callFiler(context.Background(), false, 10*time.Second, wfs.option.FilerAddresses[0].ToGrpcAddress(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
			_, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: "/", Name: "x"})
			return err
		})
	}()
	for slow.lookups.Load() == 0 {
		time.Sleep(time.Millisecond)
	}

	var names []string
	var fromFailing int
	err := filer_pb.ReadDirAllEntries(context.Background(), wfs, util.FullPath("/dir"), "", func(entry *filer_pb.Entry, _ bool) error {
		names = append(names, entry.Name)
		if entry.WormEnforcedAtTsNs != 0 {
			fromFailing++
		}
		return nil
	})
	if err != nil || !slices.Equal(names, []string{"a", "b", "c"}) {
		t.Errorf("listed %v, %v; want [a b c]", names, err)
	}
	if fromFailing == 0 {
		t.Error("the failing filer did not win the listing")
	}
	if err := <-bystander; err != nil {
		t.Errorf("a call in flight on the slow filer failed: %v", err)
	}
}

// A filer with a store of its own may not have this mount's last writes yet, so
// it is not asked, while one further on that shares the slow filer's store is.
func TestFilerReadHedgesOnlyToFilersOnTheSameStore(t *testing.T) {
	shortFilerReadDelay(t, 50*time.Millisecond)
	slow, lagging := newReadFiler(400*time.Millisecond), newReadFiler(0)
	slow.size = 1
	lagging.store, lagging.notFound = 2, true

	if entry, err := lookupThroughWalk(hedgeTestWFS(t, slow, lagging)); err != nil || entry.GetAttributes().GetFileSize() != 1 {
		t.Fatalf("lookup got %v, %v; want the slow filer's entry", entry, err)
	}

	sharing := newReadFiler(0)
	sharing.size = 3
	slow.delay = 10 * time.Second
	if entry, err := lookupThroughWalk(hedgeTestWFS(t, slow, lagging, sharing)); err != nil || entry.GetAttributes().GetFileSize() != 3 {
		t.Fatalf("lookup got %v, %v; want the entry of the filer on the same store", entry, err)
	}
	if n := lagging.lookups.Load(); n != 0 {
		t.Fatalf("the filer with its own store was asked %d times, want never", n)
	}
}

// A filer can come back at its address with another store: an old signature is
// not relied on while the filer is asked again.
func TestFilerStoreIsAskedAgain(t *testing.T) {
	filer := newReadFiler(0)
	wfs := hedgeTestWFS(t, filer)
	address := wfs.option.FilerAddresses[0]
	waitForStore := func(want int32) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); wfs.filerStore(address) != want; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("store %d, want %d", wfs.filerStore(address), want)
			}
		}
	}
	waitForStore(1)
	atomic.StoreInt32(&filer.store, 2)
	if got := wfs.filerStore(address); got != 1 {
		t.Fatalf("store %d while the answer is fresh, want 1", got)
	}
	wfs.filerStores.Store(address, &knownFilerStore{signature: 1, asked: time.Now().Add(-filerStoreKnownFor)})
	if got := wfs.filerStore(address); got != 0 {
		t.Fatalf("an old answer was relied on: store %d", got)
	}
	waitForStore(2)
}
