package mount

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// A request admitted to a stream can find it ended when it comes to be sent.
// No send loop is there to take it any more: it fails at once, as one that no
// filer has seen, and does not wait for a reply until its time is up.
func TestStreamMutateRequestQueuedAfterTheStreamEndedFailsAtOnce(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.filerCallTimeout = 5 * time.Second
	m := newStreamMutateMux(wfs)
	t.Cleanup(m.Close)
	stream := newFakeMutateClientStream("")
	m.mu.Lock()
	m.startLocked(stream, "", time.Time{})
	m.cancel = stream.cancel
	sendDone := m.sendDone
	m.mu.Unlock()
	stream.cancel()
	<-sendDone

	start := time.Now()
	err := m.send(context.Background(), &streamMutateReq{req: &filer_pb.StreamMutateEntryRequest{}, errCh: make(chan error, 1), gen: 1})
	if !errors.Is(err, errStreamNotSent) {
		t.Fatalf("send on an ended stream = %v, want one that was not sent", err)
	}
	if took := time.Since(start); took > wfs.filerCallTimeout/2 {
		t.Fatalf("send on an ended stream failed after %v", took)
	}
}

// endingStreamFiler ends every mutation stream it is asked for, as a filer that
// shuts down does, and stores what comes over unary calls.
type endingStreamFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	code    codes.Code
	streams atomic.Int32
}

func (f *endingStreamFiler) StreamMutateEntry(filer_pb.SeaweedFiler_StreamMutateEntryServer) error {
	f.streams.Add(1)
	return status.Error(f.code, "no stream here")
}

func (*endingStreamFiler) CreateEntry(context.Context, *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	return &filer_pb.CreateEntryResponse{}, nil
}

// While streams end as they open, creates go over unary calls instead. None of
// them waits out the time a filer has to answer.
func TestCreatesWhileStreamsEndDoNotWaitForThem(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.filerCallTimeout = 2 * time.Second
	wfs.option.FilerAddresses = []pb.ServerAddress{listenFiler(t, &endingStreamFiler{code: codes.Unavailable})}
	wfs.streamMutate = newStreamMutateMux(wfs)
	t.Cleanup(wfs.streamMutate.Close)

	const clients, each = 8, 60
	var mu sync.Mutex
	var slow int
	var longest time.Duration
	var wg sync.WaitGroup
	for c := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range each {
				start := time.Now()
				_, err := wfs.streamCreateEntry(context.Background(), &filer_pb.CreateEntryRequest{
					Directory: "/dir", Entry: &filer_pb.Entry{Name: fmt.Sprintf("f-%d-%d", c, i)},
				}, nil)
				took := time.Since(start)
				if err != nil {
					t.Errorf("create: %v", err)
				}
				mu.Lock()
				if took > longest {
					longest = took
				}
				if took >= wfs.filerCallTimeout {
					slow++
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if slow > 0 {
		t.Errorf("%d of %d creates waited %v or longer, the longest %v", slow, clients*each, wfs.filerCallTimeout, longest)
	}
}

// A filer from before the stream existed says so on the first receive. The
// mount does not ask it again with every create.
func TestAFilerWithoutTheStreamIsAskedOnce(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	fake := &endingStreamFiler{code: codes.Unimplemented}
	wfs.option.FilerAddresses = []pb.ServerAddress{listenFiler(t, fake)}
	wfs.streamMutate = newStreamMutateMux(wfs)
	t.Cleanup(wfs.streamMutate.Close)
	for i := range 5 {
		if _, err := wfs.streamCreateEntry(context.Background(), &filer_pb.CreateEntryRequest{
			Directory: "/dir", Entry: &filer_pb.Entry{Name: fmt.Sprintf("f-%d", i)},
		}, nil); err != nil {
			t.Fatalf("create %d: %v", i, err)
		}
	}
	if n := fake.streams.Load(); n != 1 {
		t.Fatalf("5 creates opened %d streams, want 1", n)
	}
}
