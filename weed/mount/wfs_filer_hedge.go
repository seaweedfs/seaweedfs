package mount

import (
	"context"
	"io"
	"slices"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

// A mount asks one filer until a call to it fails, and a filer that is slow
// but answers, its store or its host's network overloaded, fails no call: the
// mount waits on it while the other filers answer in milliseconds. A mount
// with a cold cache that lists hundreds of directories, as importing a Python
// package from it does, waits hundreds of times over. So a lookup or a listing
// that the filer has not answered within filerReadAnswerDelay is asked of the
// next filer address as well, and the first answer is taken; the filer that
// gave it is asked first from then on. Both calls only read, and a listing
// reaches its caller only once a filer has sent its first response, so asking
// twice changes nothing and no entry is seen twice. Only a filer on the same
// store is asked: one with a store of its own learns of changes from the other
// filers' logs, and can miss what this mount just wrote. Tests shorten the
// delay.
var filerReadAnswerDelay = 200 * time.Millisecond

// maxFilerReadHedges caps the extra filers one read is asked of.
const maxFilerReadHedges = 2

// filerReadHedges keeps hedged reads below a tenth of the filer reads.
var filerReadHedges = util_http.NewHedgeBudget()

// hedgedReads is the client the walk hands its callback when the mount has
// more than one filer address: a lookup or a listing may be asked of the next
// filers as well, every other call goes to the walk's filer alone.
type hedgedReads struct {
	filer_pb.SeaweedFilerClient
	wfs        *WFS
	filer      int32        // the walk's filer, an index into FilerAddresses
	answeredBy atomic.Int32 // the filer that answered the last read
}

// hedgeFilerError carries the failure of a filer other than the walk's out of
// the walk filer's call. It does not unwrap, so that the cached connection to
// the walk's filer is not closed over it.
type hedgeFilerError struct{ err error }

func (e *hedgeFilerError) Error() string { return "a read asked of another filer failed" }

func (wfs *WFS) hedgeReads(filer int32, client filer_pb.SeaweedFilerClient) *hedgedReads {
	h := &hedgedReads{SeaweedFilerClient: client, wfs: wfs, filer: filer}
	h.answeredBy.Store(filer)
	return h
}

func (h *hedgedReads) LookupDirectoryEntry(ctx context.Context, in *filer_pb.LookupDirectoryEntryRequest, opts ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	resp, cancel, err := hedgeRead(ctx, h, func(ctx context.Context, client filer_pb.SeaweedFilerClient) (*filer_pb.LookupDirectoryEntryResponse, error) {
		return client.LookupDirectoryEntry(ctx, in, opts...)
	})
	cancel()
	return resp, err
}

// listingStart is a listing up to its first response, or to its failure.
type listingStart struct {
	stream grpc.ServerStreamingClient[filer_pb.ListEntriesResponse]
	first  *filer_pb.ListEntriesResponse
	err    error // the first Recv's error: io.EOF for an empty listing
}

func (h *hedgedReads) ListEntries(ctx context.Context, in *filer_pb.ListEntriesRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[filer_pb.ListEntriesResponse], error) {
	start, cancel, err := hedgeRead(ctx, h, func(ctx context.Context, client filer_pb.SeaweedFilerClient) (listingStart, error) {
		stream, err := client.ListEntries(ctx, in, opts...)
		if err != nil {
			return listingStart{}, err
		}
		first, err := stream.Recv()
		if err == io.EOF {
			return listingStart{stream: stream, err: io.EOF}, nil // an empty listing is an answer
		}
		return listingStart{stream: stream, first: first, err: err}, err
	})
	if start.stream == nil {
		cancel()
		return nil, err
	}
	return &startedListing{ServerStreamingClient: start.stream, start: start, cancel: cancel}, nil
}

// startedListing hands out the response that settled which filer lists, then
// reads on from that filer.
type startedListing struct {
	grpc.ServerStreamingClient[filer_pb.ListEntriesResponse]
	start  listingStart
	handed bool
	cancel context.CancelFunc
}

func (s *startedListing) Recv() (*filer_pb.ListEntriesResponse, error) {
	if !s.handed {
		s.handed = true
		if s.start.err == nil {
			return s.start.first, nil
		}
		if s.start.err != io.EOF {
			s.cancel()
		}
		return nil, s.start.err
	}
	resp, err := s.ServerStreamingClient.Recv()
	// The trailer of a finished listing is still read after io.EOF; the
	// caller's own context ends the call then.
	if err != nil && err != io.EOF {
		s.cancel()
	}
	return resp, err
}

// readAttempt is what one filer came back with.
type readAttempt[T any] struct {
	index    int // the order it was asked in
	filer    int32
	value    T
	err      error
	answered bool // the filer has the answer: a value, or that nothing is there
	cancel   context.CancelFunc
}

// filerStoreKnownFor is how long a filer's store signature is relied on: a
// filer can come back at its address with another store. Tests shorten it.
var filerStoreKnownFor = time.Minute

type knownFilerStore struct {
	signature int32 // 0 while the filer is asked
	asked     time.Time
}

// filerStore returns the signature a filer keeps in its store, which the
// filers sharing the store have in common, or 0 while it is not known. The
// first call, and one that finds the answer too old, asks in the background.
func (wfs *WFS) filerStore(address pb.ServerAddress) int32 {
	asking := &knownFilerStore{asked: time.Now()}
	if found, loaded := wfs.filerStores.LoadOrStore(address, asking); loaded {
		known := found.(*knownFilerStore)
		if time.Since(known.asked) < filerStoreKnownFor {
			return known.signature
		}
		if !wfs.filerStores.CompareAndSwap(address, known, asking) {
			return 0
		}
	}
	go func() {
		var signature int32
		err := wfs.callFiler(context.Background(), false, wfs.filerRPCWait(), address.ToGrpcAddress(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
			resp, err := client.GetFilerConfiguration(ctx, &filer_pb.GetFilerConfigurationRequest{})
			signature = resp.GetSignature()
			return err
		})
		if err != nil || signature == 0 {
			wfs.filerStores.CompareAndDelete(address, asking) // asked again by the next slow read
			return
		}
		wfs.filerStores.CompareAndSwap(address, asking, &knownFilerStore{signature: signature, asked: asking.asked})
	}()
	return 0
}

// nextHedge picks the filer to ask next: the first one after the walk's filer
// that shares its store and was not asked yet.
func (h *hedgedReads) nextHedge(asked []int32) (filer int32, found bool) {
	addresses := h.wfs.option.FilerAddresses
	store := h.wfs.filerStore(addresses[h.filer])
	for step := 1; step < len(addresses); step++ {
		filer = (h.filer + int32(step)) % int32(len(addresses))
		if slices.Contains(asked, filer) {
			continue
		}
		if other := h.wfs.filerStore(addresses[filer]); other != 0 && other == store {
			return filer, true
		}
	}
	return 0, false
}

// hedgeRead asks the walk's filer, and the next filers too, one more each time
// filerReadAnswerDelay passes without an answer, while the budget allows. It
// returns the first answer with the cancel of the context its call runs
// under, which stays live for a listing to read on; the other calls are
// cancelled. A filer that fails the read, its store down for one, leaves it to
// the others asked. When no filer answered, it returns the walk filer's
// failure, so that the walk decides what comes next as it did before.
func hedgeRead[T any](ctx context.Context, h *hedgedReads, read func(ctx context.Context, client filer_pb.SeaweedFilerClient) (T, error)) (T, context.CancelFunc, error) {
	filerReadHedges.Earn()
	addresses := h.wfs.option.FilerAddresses
	attempts := make(chan readAttempt[T], 1+maxFilerReadHedges)
	var cancels []context.CancelFunc
	cancelAll := func() {
		for _, cancel := range cancels {
			cancel()
		}
	}

	ask := func(filer int32) {
		var attemptCtx context.Context
		var cancel context.CancelFunc
		if filer == h.filer {
			// The walk bounds its own filer's call.
			attemptCtx, cancel = context.WithCancel(ctx)
		} else {
			// A hedge is bounded like a walk attempt, so that a filer that does
			// not answer either cannot hold the read once the walk's filer failed.
			attemptCtx, cancel = context.WithTimeout(ctx, h.wfs.filerRPCWait())
		}
		index := len(cancels)
		cancels = append(cancels, cancel)
		go func() {
			var value T
			var err error
			if filer == h.filer {
				value, err = read(attemptCtx, h.SeaweedFilerClient)
			} else {
				err = pb.WithGrpcClient(attemptCtx, false, h.wfs.signature, func(conn *grpc.ClientConn) error {
					var readErr error
					value, readErr = read(attemptCtx, h.wfs.newFilerClient(conn))
					return readErr
				}, addresses[filer].ToGrpcAddress(), false, h.wfs.option.GrpcDialOption)
			}
			answered := err == nil || filer_pb.IsLookupMiss(err)
			attempts <- readAttempt[T]{index: index, filer: filer, value: value, err: err, answered: answered, cancel: cancel}
		}()
	}

	ask(h.filer)
	pending, asked := 1, []int32{h.filer}
	timer := time.NewTimer(filerReadAnswerDelay)
	defer timer.Stop()
	var failure *readAttempt[T]
	for {
		select {
		case a := <-attempts:
			pending--
			if a.answered {
				for i, cancel := range cancels {
					if i != a.index {
						cancel()
					}
				}
				if a.filer != h.filer {
					glog.V(1).Infof("filer %s answered a read before %s", addresses[a.filer], addresses[h.filer])
				}
				h.answeredBy.Store(a.filer)
				return a.value, a.cancel, a.err
			}
			if failure == nil || a.filer == h.filer {
				failure = &a
			}
			if pending == 0 {
				cancelAll()
				h.answeredBy.Store(h.filer)
				return failure.value, func() {}, failure.err
			}
		case <-timer.C:
			if len(asked) > maxFilerReadHedges {
				continue
			}
			if next, found := h.nextHedge(asked); found && filerReadHedges.Spend() {
				glog.V(1).Infof("filer %s is slow to answer a read, asking %s as well", addresses[h.filer], addresses[next])
				asked = append(asked, next)
				ask(next)
				pending++
			}
			timer.Reset(filerReadAnswerDelay)
		}
	}
}
