package filer

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestAnsweredBy(t *testing.T) {
	NoteAnsweredBy(context.Background(), true) // nobody asked
	for _, c := range []struct {
		replica []bool
		want    bool
	}{{nil, false}, {[]bool{false}, true}, {[]bool{true}, false}, {[]bool{true, false}, false}, {[]bool{false, true}, false}} {
		ctx, by := WithAnsweredBy(context.Background())
		for _, replica := range c.replica {
			NoteAnsweredBy(ctx, replica)
		}
		if got := by.OnlyPrimary(); got != c.want {
			t.Errorf("read on replica %v: only on the primary %v", c.replica, got)
		}
	}
}

// notedStore records the peers' writes it is told of.
type notedStore struct {
	*stubFilerStore
	mu       sync.Mutex
	noted    map[util.FullPath]bool
	passedOn func() bool
	late     bool
}

func (s *notedStore) NotePeerWrite(path util.FullPath) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.noted[path] = true
	s.late = s.late || s.passedOn()
}

func (s *notedStore) knows(path util.FullPath) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.noted[path]
}

// oneEventPeer is a filer on the same store that has logged one rename.
type oneEventPeer struct {
	filer_pb.UnimplementedSeaweedFilerServer
	signature int32
}

func (p *oneEventPeer) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{Signature: p.signature, Digest: util.Digest()}, nil
}

func (p *oneEventPeer) SubscribeLocalMetadata(_ *filer_pb.SubscribeMetadataRequest, stream filer_pb.SeaweedFiler_SubscribeLocalMetadataServer) error {
	if err := stream.Send(&filer_pb.SubscribeMetadataResponse{Directory: "/from", TsNs: time.Now().UnixNano(), EventNotification: &filer_pb.EventNotification{
		OldEntry: &filer_pb.Entry{Name: "a"}, NewEntry: &filer_pb.Entry{Name: "b"}, NewParentPath: "/to",
	}}); err != nil {
		return err
	}
	<-stream.Context().Done()
	return nil
}

// A store that reads from replicas hears of a peer's write from this filer
// before any subscriber does, who may look the entry up for the event.
func TestPeersEventIsNotedBeforeItIsPassedOn(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	store := &notedStore{stubFilerStore: newStubFilerStore(), noted: map[util.FullPath]bool{}}
	f := newTestFiler(t, store.stubFilerStore, NewFilerRemoteStorage())
	f.Store = NewFilerStoreWrapper(store)
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, &oneEventPeer{signature: f.Signature})
	go server.Serve(ln)
	defer server.Stop()

	peer := pb.NewServerAddressWithGrpcPort(ln.Addr().String(), ln.Addr().(*net.TCPAddr).Port)
	ma := NewMetaAggregator(f, pb.ServerAddress("127.0.0.1:2"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	defer ma.Shutdown()
	store.passedOn = func() bool { return !ma.MetaLogBuffer.GetEarliestTime().IsZero() }
	if store.passedOn() {
		t.Fatal("events before the peer's")
	}
	ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(peer), IsAdd: true}, time.Now().Add(-time.Minute))

	for deadline := time.Now().Add(20 * time.Second); !store.passedOn(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the peer's event did not arrive")
		}
	}
	for _, path := range []util.FullPath{"/from/a", "/to/b"} {
		if !store.knows(path) {
			t.Errorf("the store was not told of %s", path)
		}
	}
	if store.late {
		t.Error("the store was told after the event was passed on")
	}
}

// A store mounted at a path hears of the peer writes under it, under the path
// it gives them, and its replicas decide whether a read there may lag.
func TestPeerWriteIsNotedOnTheStoreOfItsPath(t *testing.T) {
	mapped := &notedStore{stubFilerStore: newStubFilerStore(), noted: map[util.FullPath]bool{}, passedOn: func() bool { return false }}
	fsw := NewFilerStoreWrapper(newStubFilerStore())
	fsw.AddPathSpecificStore("/mapped/", "mapped", mapped)
	f := &Filer{Store: fsw}

	f.notePeerWrite("/mapped/dir/a")
	f.notePeerWrite("/other/b")
	if !mapped.knows("/dir/a") {
		t.Errorf("the mapped store was not told of /dir/a: %v", mapped.noted)
	}
	if mapped.knows("/other/b") || mapped.knows("/b") {
		t.Errorf("the mapped store was told of a path outside it: %v", mapped.noted)
	}
}
