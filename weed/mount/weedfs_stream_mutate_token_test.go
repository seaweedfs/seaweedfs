package mount

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/metadata"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
)

type mutateRecord struct {
	stream int // 1-based stream number, 0 for a unary CreateEntry
	token  string
	name   string
}

// tokenMutateFiler answers creates on StreamMutateEntry and CreateEntry,
// recording which stream and token carried each one. A create for a name in
// held is answered only once that name is released.
type tokenMutateFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer

	mu       sync.Mutex
	records  []mutateRecord
	held     map[string]chan struct{}
	arrived  chan string
	streams  int
	finished []int // streams the client half-closed cleanly
}

func newTokenMutateFiler() *tokenMutateFiler {
	return &tokenMutateFiler{held: map[string]chan struct{}{}, arrived: make(chan string, 16)}
}

func (f *tokenMutateFiler) hold(name string) {
	f.mu.Lock()
	f.held[name] = make(chan struct{})
	f.mu.Unlock()
}

func (f *tokenMutateFiler) release(name string) {
	f.mu.Lock()
	close(f.held[name])
	f.mu.Unlock()
}

func (f *tokenMutateFiler) record(r mutateRecord) chan struct{} {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.records = append(f.records, r)
	return f.held[r.name]
}

func (f *tokenMutateFiler) snapshot() (records []mutateRecord, streams int, finished []int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]mutateRecord(nil), f.records...), f.streams, append([]int(nil), f.finished...)
}

func (f *tokenMutateFiler) StreamMutateEntry(stream filer_pb.SeaweedFiler_StreamMutateEntryServer) error {
	md, _ := metadata.FromIncomingContext(stream.Context())
	f.mu.Lock()
	f.streams++
	n := f.streams
	f.mu.Unlock()
	for {
		req, err := stream.Recv()
		if err == io.EOF {
			f.mu.Lock()
			f.finished = append(f.finished, n)
			f.mu.Unlock()
			return nil
		}
		if err != nil {
			return err
		}
		create := req.GetCreateRequest()
		gate := f.record(mutateRecord{stream: n, token: joinAuthorization(md), name: create.GetEntry().GetName()})
		f.arrived <- create.GetEntry().GetName()
		if gate != nil {
			select {
			case <-gate:
			case <-stream.Context().Done():
				return stream.Context().Err()
			}
		}
		if err := stream.Send(&filer_pb.StreamMutateEntryResponse{
			RequestId: req.RequestId,
			IsLast:    true,
			Response:  &filer_pb.StreamMutateEntryResponse_CreateResponse{CreateResponse: &filer_pb.CreateEntryResponse{}},
		}); err != nil {
			return err
		}
	}
}

func (f *tokenMutateFiler) CreateEntry(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	f.record(mutateRecord{token: joinAuthorization(md), name: req.GetEntry().GetName()})
	f.arrived <- req.GetEntry().GetName()
	return &filer_pb.CreateEntryResponse{}, nil
}

func newTokenMutateMount(t *testing.T, source security.FilerTokenSource) (*WFS, *tokenMutateFiler) {
	t.Helper()
	fake := newTokenMutateFiler()
	wfs := newInvalidateTestWFS(t)
	wfs.filerCallTimeout = 5 * time.Second
	wfs.option.FilerAddresses = []pb.ServerAddress{listenFiler(t, fake)}
	atomic.StoreInt32(&wfs.option.filerIndex, 0)
	wfs.option.FilerTokenSource = source
	wfs.streamMutate = newStreamMutateMux(wfs)
	t.Cleanup(wfs.streamMutate.Close)
	return wfs, fake
}

func createThroughMount(wfs *WFS, name string) error {
	_, err := wfs.streamCreateEntry(context.Background(), &filer_pb.CreateEntryRequest{
		Directory: "/dir",
		Entry:     &filer_pb.Entry{Name: name},
	})
	return err
}

func awaitArrival(t *testing.T, fake *tokenMutateFiler, want string) {
	t.Helper()
	select {
	case got := <-fake.arrived:
		if got != want {
			t.Fatalf("filer received %q, want %q", got, want)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("filer never received %q", want)
	}
}

func wantRecords(t *testing.T, got []mutateRecord, want ...mutateRecord) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("filer received %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("filer received %+v, want %+v", got, want)
		}
	}
}

// Without a token source the mux runs one stream with no bearer, as before.
func TestStreamMutateWithoutTokenSourceKeepsOneStream(t *testing.T) {
	wfs, fake := newTokenMutateMount(t, nil)
	for _, name := range []string{"a", "b"} {
		if err := createThroughMount(wfs, name); err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		awaitArrival(t, fake, name)
	}
	records, streams, _ := fake.snapshot()
	wantRecords(t, records, mutateRecord{stream: 1, name: "a"}, mutateRecord{stream: 1, name: "b"})
	if streams != 1 {
		t.Fatalf("streams = %d, want 1", streams)
	}
}

// A replaced token retires the stream only after its admitted request is
// answered: the next request waits, then goes out once, on a new stream that
// carries the new token. Nothing falls back to unary, so nothing is replayed.
func TestStreamMutateDrainsBeforeReopeningWithReplacedToken(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	writeMountTokenFile(t, path, "token-a")
	wfs, fake := newTokenMutateMount(t, security.FilerTokenFile(path))

	fake.hold("first")
	first := make(chan error, 1)
	go func() { first <- createThroughMount(wfs, "first") }()
	awaitArrival(t, fake, "first")

	writeMountTokenFile(t, path, "token-b")
	second := make(chan error, 1)
	go func() { second <- createThroughMount(wfs, "second") }()

	select {
	case name := <-fake.arrived:
		t.Fatalf("filer received %q while the old stream still had a request unanswered", name)
	case <-time.After(200 * time.Millisecond):
	}

	fake.release("first")
	if err := <-first; err != nil {
		t.Fatalf("first create: %v", err)
	}
	awaitArrival(t, fake, "second")
	if err := <-second; err != nil {
		t.Fatalf("second create: %v", err)
	}

	records, streams, finished := fake.snapshot()
	wantRecords(t, records,
		mutateRecord{stream: 1, token: "Bearer token-a", name: "first"},
		mutateRecord{stream: 2, token: "Bearer token-b", name: "second"})
	if streams != 2 || len(finished) != 1 || finished[0] != 1 {
		t.Fatalf("streams = %d, cleanly finished %v; want the first half-closed before the second", streams, finished)
	}
}

// A request cancelled while the retiring stream drains returns at once and is
// never sent; the retirement and the next stream carry on.
func TestStreamMutateCancelledWhileDrainingIsNotSent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	writeMountTokenFile(t, path, "token-a")
	wfs, fake := newTokenMutateMount(t, security.FilerTokenFile(path))

	fake.hold("first")
	first := make(chan error, 1)
	go func() { first <- createThroughMount(wfs, "first") }()
	awaitArrival(t, fake, "first")

	writeMountTokenFile(t, path, "token-b")
	ctx, cancel := context.WithCancel(context.Background())
	cancelled := make(chan error, 1)
	go func() {
		_, err := wfs.streamMutate.CreateEntry(ctx, &filer_pb.CreateEntryRequest{
			Directory: "/dir", Entry: &filer_pb.Entry{Name: "cancelled"},
		})
		cancelled <- err
	}()
	select {
	case err := <-cancelled:
		t.Fatalf("request returned %v before the old stream drained", err)
	case <-time.After(200 * time.Millisecond):
	}
	cancel()
	select {
	case err := <-cancelled:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled request returned %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a cancelled request kept waiting for the old stream to drain")
	}

	fake.release("first")
	if err := <-first; err != nil {
		t.Fatalf("first create: %v", err)
	}
	if err := createThroughMount(wfs, "after"); err != nil {
		t.Fatalf("create after: %v", err)
	}
	awaitArrival(t, fake, "after")
	records, _, _ := fake.snapshot()
	wantRecords(t, records,
		mutateRecord{stream: 1, token: "Bearer token-a", name: "first"},
		mutateRecord{stream: 2, token: "Bearer token-b", name: "after"})
}

// Each replacement retires the stream in turn; requests in between share it.
func TestStreamMutateConsecutiveTokenReplacements(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	writeMountTokenFile(t, path, "token-1")
	wfs, fake := newTokenMutateMount(t, security.FilerTokenFile(path))

	steps := []struct{ token, name string }{
		{"token-1", "a"}, {"token-1", "b"}, {"token-2", "c"}, {"token-3", "d"}, {"token-3", "e"},
	}
	for _, step := range steps {
		writeMountTokenFile(t, path, step.token)
		if err := createThroughMount(wfs, step.name); err != nil {
			t.Fatalf("create %s: %v", step.name, err)
		}
		awaitArrival(t, fake, step.name)
	}

	records, streams, finished := fake.snapshot()
	wantRecords(t, records,
		mutateRecord{stream: 1, token: "Bearer token-1", name: "a"},
		mutateRecord{stream: 1, token: "Bearer token-1", name: "b"},
		mutateRecord{stream: 2, token: "Bearer token-2", name: "c"},
		mutateRecord{stream: 3, token: "Bearer token-3", name: "d"},
		mutateRecord{stream: 3, token: "Bearer token-3", name: "e"})
	if streams != 3 || len(finished) != 2 {
		t.Fatalf("streams = %d, cleanly finished %v; want 3 streams, the first two half-closed", streams, finished)
	}
}

// A stream stops admitting requests once its token would expire before a
// reply could come back. With no replacement in the file, the request is not
// sent on any stream and goes out once as a unary call, which the filer
// checks when it starts.
func TestStreamMutateRetiresStreamBeforeTokenExpiry(t *testing.T) {
	key := randomFilerKey(t)
	token := security.GenJwtForFilerScope(key, 2*time.Second, "short", []string{"/dir"}, nil)
	path := filepath.Join(t.TempDir(), "token")
	writeMountTokenFile(t, path, string(token))
	wfs, fake := newTokenMutateMount(t, security.FilerTokenFile(path))
	wfs.filerCallTimeout = 500 * time.Millisecond
	expiresAt := filerTokenExpiry(token)
	if time.Until(expiresAt) <= wfs.filerCallTimeout {
		t.Skip("token already too close to expiry to open a stream")
	}

	if err := createThroughMount(wfs, "early"); err != nil {
		t.Fatalf("early create: %v", err)
	}
	awaitArrival(t, fake, "early")

	time.Sleep(time.Until(expiresAt.Add(-wfs.filerCallTimeout)) + 50*time.Millisecond)
	_, err := wfs.streamMutate.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{
		Directory: "/dir", Entry: &filer_pb.Entry{Name: "refused"},
	})
	if !errors.Is(err, ErrStreamTransport) {
		t.Fatalf("stream create near expiry = %v, want a transport error before sending", err)
	}
	if err := createThroughMount(wfs, "late"); err != nil {
		t.Fatalf("late create: %v", err)
	}
	awaitArrival(t, fake, "late")

	records, streams, finished := fake.snapshot()
	wantRecords(t, records,
		mutateRecord{stream: 1, token: "Bearer " + string(token), name: "early"},
		mutateRecord{stream: 0, token: "Bearer " + string(token), name: "late"})
	if streams != 1 || len(finished) != 1 {
		t.Fatalf("streams = %d, cleanly finished %v; want the expiring stream half-closed and none reopened", streams, finished)
	}
}

// A token file that cannot be read fails the mutation on both paths without
// reaching the filer.
func TestStreamMutateFailsClosedWithoutTokenFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	writeMountTokenFile(t, path, "token-a")
	wfs, fake := newTokenMutateMount(t, security.FilerTokenFile(path))
	if err := createThroughMount(wfs, "before"); err != nil {
		t.Fatalf("create: %v", err)
	}
	awaitArrival(t, fake, "before")

	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := createThroughMount(wfs, "after"); err == nil {
		t.Fatal("create succeeded without a readable token file")
	}
	records, _, _ := fake.snapshot()
	wantRecords(t, records, mutateRecord{stream: 1, token: "Bearer token-a", name: "before"})
}
