package filer

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
)

// resumingPeer is a filer with a store of its own. It streams its responses
// from wherever it is asked to, then sends idle heartbeats until hold closes,
// or nothing when it is silent.
type resumingPeer struct {
	filer_pb.UnimplementedSeaweedFilerServer
	responses []*filer_pb.SubscribeMetadataResponse
	hold      chan struct{}
	silent    bool
}

func (p *resumingPeer) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{Signature: 7}, nil
}

func (p *resumingPeer) SubscribeLocalMetadata(_ *filer_pb.SubscribeMetadataRequest, stream filer_pb.SeaweedFiler_SubscribeLocalMetadataServer) error {
	for _, resp := range p.responses {
		if err := stream.Send(resp); err != nil {
			return err
		}
	}
	for p.hold != nil {
		select {
		case <-p.hold:
			return status.Error(codes.Unavailable, "the test peer stops here")
		case <-stream.Context().Done():
			return stream.Context().Err()
		case <-time.After(50 * time.Millisecond):
		}
		if p.silent {
			continue
		}
		if err := stream.Send(&filer_pb.SubscribeMetadataResponse{TsNs: time.Now().UnixNano()}); err != nil {
			return err
		}
	}
	return status.Error(codes.Unavailable, "the test peer stops here")
}

// follow returns a filer on store that last saved savedTsNs as its position
// in p's log, and its subscription to p.
func (p *resumingPeer) follow(t *testing.T, store *stubFilerStore, savedTsNs int64) (f *Filer, savedOffset func() int64, subscribe func(stop chan struct{}) error) {
	address := serveTestPeer(t, p)
	f = newReplayTestFiler(store)
	ma := newTestAggregator()
	ma.filer = f
	f.MetaAggregator = ma
	ma.initPeerWatermark(address)
	ma.grpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
	ma.MetaLogBuffer = log_buffer.NewLogBuffer("aggregated", time.Minute, nil, nil, nil)
	t.Cleanup(ma.MetaLogBuffer.ShutdownLogBuffer)
	if err := ma.updateOffset(f, address, 7, savedTsNs); err != nil {
		t.Fatalf("save offset: %v", err)
	}
	savedOffset = func() int64 {
		tsNs, err := ma.readOffset(f, address, 7)
		if err != nil {
			t.Fatalf("read offset: %v", err)
		}
		return tsNs
	}
	return f, savedOffset, func(stop chan struct{}) error {
		ma.peerChansLock.Lock()
		ma.peerChans[address] = stop
		ma.peerChansLock.Unlock()
		_, err := ma.doSubscribeToOneFiler(f, "self:8888", address, 0, stop)
		return err
	}
}

func createEvent(dir, name string, tsNs int64) *filer_pb.SubscribeMetadataResponse {
	return &filer_pb.SubscribeMetadataResponse{
		Directory:         dir,
		EventNotification: &filer_pb.EventNotification{NewEntry: &filer_pb.Entry{Name: name}},
		TsNs:              tsNs,
	}
}

// The peer's log read from memory starts with the event at the saved offset.
// It was applied before the offset was saved, and the entry it created may
// have been deleted through another filer since.
func TestPeerResumeSkipsTheEventAtTheSavedOffset(t *testing.T) {
	savedTsNs := time.Now().Add(-time.Minute).UnixNano()
	f, _, subscribe := (&resumingPeer{responses: []*filer_pb.SubscribeMetadataResponse{
		createEvent("/dir", "deleted", savedTsNs),
		createEvent("/dir", "created", savedTsNs+1),
	}}).follow(t, newStubFilerStore(), savedTsNs)
	if err := subscribe(make(chan struct{})); err == nil {
		t.Fatal("the subscription did not end")
	}
	if _, err := f.Store.FindEntry(context.Background(), "/dir/deleted"); !errors.Is(err, filer_pb.ErrNotFound) {
		t.Fatalf("the event at the saved offset was applied again: %v", err)
	}
	if _, err := f.Store.FindEntry(context.Background(), "/dir/created"); err != nil {
		t.Fatalf("the event after the saved offset was not applied: %v", err)
	}
}

// A peer that goes quiet after a change has its position saved then, not when
// its next change comes, so a crash in between does not apply it again.
func TestQuietPeerOffsetSavedOnceIdle(t *testing.T) {
	savedTsNs := time.Now().Add(-time.Minute).UnixNano()
	appliedTsNs := savedTsNs + 1
	hold := make(chan struct{})
	_, savedOffset, subscribe := (&resumingPeer{responses: []*filer_pb.SubscribeMetadataResponse{
		createEvent("/dir", "file", appliedTsNs),
		{TsNs: time.Now().UnixNano()},
	}, hold: hold}).follow(t, newStubFilerStore(), savedTsNs)
	stop, ended := make(chan struct{}), make(chan error, 1)
	go func() { ended <- subscribe(stop) }()
	defer func() {
		close(hold)
		<-ended
	}()

	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		got := savedOffset()
		if got == appliedTsNs {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the offset is still %d while the peer is idle, want %d", got, appliedTsNs)
		}
	}
}

// A busy peer sends no idle heartbeat. Its position is saved after each
// message all the same, so a crash does not apply the changes again.
func TestBusyPeerOffsetSavedAfterEachMessage(t *testing.T) {
	savedTsNs := time.Now().Add(-time.Minute).UnixNano()
	for _, tt := range []struct {
		name      string
		responses []*filer_pb.SubscribeMetadataResponse
	}{
		{"single events", []*filer_pb.SubscribeMetadataResponse{
			createEvent("/dir", "a", savedTsNs+1),
			createEvent("/dir", "b", savedTsNs+2),
		}},
		{"a batch", []*filer_pb.SubscribeMetadataResponse{{
			Directory:         "/dir",
			EventNotification: createEvent("/dir", "a", 0).EventNotification,
			TsNs:              savedTsNs + 1,
			Events:            []*filer_pb.SubscribeMetadataResponse{createEvent("/dir", "b", savedTsNs+2)},
		}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			hold := make(chan struct{})
			_, savedOffset, subscribe := (&resumingPeer{responses: tt.responses, hold: hold, silent: true}).follow(t, newStubFilerStore(), savedTsNs)
			ended := make(chan error, 1)
			go func() { ended <- subscribe(make(chan struct{})) }()
			defer func() {
				close(hold)
				<-ended
			}()

			for deadline := time.Now().Add(5 * time.Second); savedOffset() != savedTsNs+2; time.Sleep(10 * time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatalf("the offset is %d while the peer is busy, want %d", savedOffset(), savedTsNs+2)
				}
			}
		})
	}
}

// A save that failed while the peer is idle is tried again.
func TestQuietPeerOffsetSaveRetriedAfterAFailure(t *testing.T) {
	savedTsNs := time.Now().Add(-time.Minute).UnixNano()
	appliedTsNs := savedTsNs + 1
	store := newStubFilerStore()
	hold := make(chan struct{})
	_, savedOffset, subscribe := (&resumingPeer{responses: []*filer_pb.SubscribeMetadataResponse{
		createEvent("/dir", "file", appliedTsNs),
	}, hold: hold}).follow(t, store, savedTsNs)
	store.setKvPutErr(errors.New("the store is down"))
	stop, ended := make(chan struct{}), make(chan error, 1)
	go func() { ended <- subscribe(stop) }()
	defer func() {
		close(hold)
		<-ended
	}()

	for deadline := time.Now().Add(5 * time.Second); store.kvPutFailCount() == 0; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("no offset save was tried while the store was down")
		}
	}
	store.setKvPutErr(nil)
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if len(ended) > 0 {
			t.Fatal("the subscription ended before the offset was saved")
		}
		got := savedOffset()
		if got == appliedTsNs {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the offset is still %d after the store came back, want %d", got, appliedTsNs)
		}
	}
}
