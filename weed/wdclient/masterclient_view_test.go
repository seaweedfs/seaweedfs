package wdclient

import (
	"slices"
	"sort"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

// viewMaster leads: it tells a client that connects about two volume servers,
// one holding a volume and one an ec shard, and pulses once release is closed.
// endAfterPulse then ends the stream, and removeAfterPulse removes the second
// server's ec shard; otherwise it keeps the stream.
type viewMaster struct {
	master_pb.UnimplementedSeaweedServer
	release          chan struct{}
	endAfterPulse    bool
	removeAfterPulse bool
}

func (m *viewMaster) KeepConnected(stream master_pb.Seaweed_KeepConnectedServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	for _, location := range []*master_pb.VolumeLocation{
		{Url: "10.0.0.1:8080", PublicUrl: "10.0.0.1:8080", NewVids: []uint32{1}},
		{Url: "10.0.0.2:8080", PublicUrl: "10.0.0.2:8080", NewEcVids: []uint32{2}},
	} {
		if err := stream.Send(&master_pb.KeepConnectedResponse{VolumeLocation: location}); err != nil {
			return err
		}
	}
	select {
	case <-m.release:
	case <-stream.Context().Done():
		return nil
	}
	if err := stream.Send(&master_pb.KeepConnectedResponse{}); err != nil {
		return err
	}
	if m.endAfterPulse {
		return status.Error(codes.Unavailable, "leader stepped down")
	}
	if m.removeAfterPulse {
		if err := stream.Send(&master_pb.KeepConnectedResponse{VolumeLocation: &master_pb.VolumeLocation{
			Url: "10.0.0.2:8080", PublicUrl: "10.0.0.2:8080", DeletedEcVids: []uint32{2},
		}}); err != nil {
			return err
		}
	}
	<-stream.Context().Done()
	return nil
}

// lateJoinMaster leads: it tells a client that connects about one volume
// server and pulses, and once release is closed tells of a second server
// joining, together with a cluster node update.
type lateJoinMaster struct {
	master_pb.UnimplementedSeaweedServer
	release chan struct{}
}

func (m *lateJoinMaster) KeepConnected(stream master_pb.Seaweed_KeepConnectedServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	for _, resp := range []*master_pb.KeepConnectedResponse{
		{VolumeLocation: &master_pb.VolumeLocation{Url: "10.0.0.1:8080", PublicUrl: "10.0.0.1:8080", NewVids: []uint32{1}}},
		{},
	} {
		if err := stream.Send(resp); err != nil {
			return err
		}
	}
	select {
	case <-m.release:
	case <-stream.Context().Done():
		return nil
	}
	if err := stream.Send(&master_pb.KeepConnectedResponse{
		VolumeLocation:    &master_pb.VolumeLocation{Url: "10.0.0.2:8080", PublicUrl: "10.0.0.2:8080", NewVids: []uint32{2}},
		ClusterNodeUpdate: &master_pb.ClusterNodeUpdate{NodeType: "filer", Address: "10.0.0.9:8888", IsAdd: true},
	}); err != nil {
		return err
	}
	<-stream.Context().Done()
	return nil
}

// droppingMaster leads: it tells a client that connects about one volume
// server and pulses, and once release is closed ends the stream as a master
// does for a client it dropped an update to. It holds later streams silent.
type droppingMaster struct {
	master_pb.UnimplementedSeaweedServer
	release chan struct{}
	streams atomic.Int32
}

func (m *droppingMaster) KeepConnected(stream master_pb.Seaweed_KeepConnectedServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if m.streams.Add(1) > 1 {
		<-stream.Context().Done()
		return nil
	}
	for _, resp := range []*master_pb.KeepConnectedResponse{
		{VolumeLocation: &master_pb.VolumeLocation{Url: "10.0.0.1:8080", PublicUrl: "10.0.0.1:8080", NewVids: []uint32{1}}},
		{},
	} {
		if err := stream.Send(resp); err != nil {
			return err
		}
	}
	select {
	case <-m.release:
	case <-stream.Context().Done():
		return nil
	}
	return status.Error(codes.ResourceExhausted, "missed volume location updates; reconnect for a full snapshot")
}

// steppingDownMaster leads: it tells a client that connects about one volume
// server and pulses, and once release is closed tells the client another
// master leads now, as a master that stopped leading does. It holds later
// streams silent.
type steppingDownMaster struct {
	master_pb.UnimplementedSeaweedServer
	release chan struct{}
	streams atomic.Int32
}

func (m *steppingDownMaster) KeepConnected(stream master_pb.Seaweed_KeepConnectedServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if m.streams.Add(1) > 1 {
		<-stream.Context().Done()
		return nil
	}
	for _, resp := range []*master_pb.KeepConnectedResponse{
		{VolumeLocation: &master_pb.VolumeLocation{Url: "10.0.0.1:8080", PublicUrl: "10.0.0.1:8080", NewVids: []uint32{1}}},
		{},
	} {
		if err := stream.Send(resp); err != nil {
			return err
		}
	}
	select {
	case <-m.release:
	case <-stream.Context().Done():
		return nil
	}
	return stream.Send(&master_pb.KeepConnectedResponse{VolumeLocation: &master_pb.VolumeLocation{Leader: "127.0.0.1:1"}})
}

func waitForView(t *testing.T, mc *MasterClient, within time.Duration) VolumeServerView {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		if view := mc.VolumeServerView(); view.From != "" {
			return view
		}
		if time.Now().After(deadline) {
			t.Fatalf("no whole view of the volume servers after %v", within)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// The view of the volume servers is whole once the leader's first pulse
// follows the volume locations it tells a client that connects, and names the
// servers holding volumes and ec shards alike.
func TestMasterClientVolumeServerViewIsWholeAfterTheFirstPulse(t *testing.T) {
	leader := &viewMaster{release: make(chan struct{})}
	addr := startFakeMasterServer(t, leader)
	mc := newTestMasterClient(addr)
	keepConnected(t, mc)

	waitForMaster(t, mc, addr, 5*time.Second, "the master leads")
	for deadline := time.Now().Add(5 * time.Second); !mc.HasVolumeServer("10.0.0.2:8080"); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("test setup: the volume locations were not learned")
		}
	}
	if view := mc.VolumeServerView(); view.From != "" || view.Servers != nil {
		t.Fatalf("whole view %+v before the leader's first pulse", view)
	}

	close(leader.release)
	view := waitForView(t, mc, 5*time.Second)
	if got := sortedServers(view.Servers); len(got) != 2 || got[0] != "10.0.0.1:8080" || got[1] != "10.0.0.2:8080" {
		t.Fatalf("view names %v, want both volume servers", view.Servers)
	}
	if !view.From.Equals(addr) {
		t.Fatalf("view from %q, want %q", view.From, addr)
	}
	if view.WholeSince.IsZero() || view.HeardAt.Before(view.WholeSince) || time.Since(view.HeardAt) > 5*time.Second {
		t.Fatalf("view whole since %v, last heard %v", view.WholeSince, view.HeardAt)
	}
}

func sortedServers(servers []pb.ServerAddress) []string {
	var got []string
	for _, server := range servers {
		got = append(got, string(server))
	}
	sort.Strings(got)
	return got
}

// A server the leader drops just before the view ends, as one that shuts down
// drops every server while it closes their streams, still counts as in it.
func TestMasterClientVolumeServerViewKeepsAServerJustRemoved(t *testing.T) {
	leader := &viewMaster{release: make(chan struct{}), removeAfterPulse: true}
	close(leader.release)
	mc := newTestMasterClient(startFakeMasterServer(t, leader))
	keepConnected(t, mc)

	waitForView(t, mc, 5*time.Second)
	for deadline := time.Now().Add(5 * time.Second); mc.HasVolumeServer("10.0.0.2:8080"); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("test setup: the second server's ec shard was not removed")
		}
	}
	if got := sortedServers(mc.VolumeServerView().Servers); len(got) != 2 || got[1] != "10.0.0.2:8080" {
		t.Fatalf("view names %v, want the server just removed as well", got)
	}
}

// While a message is being applied, the view does not claim it yet: HeardAt
// moves on only once the message is in the vid map, so a view taken meanwhile
// is not newer than what it holds.
func TestMasterClientVolumeServerViewMovesOnOnlyOnceAMessageIsApplied(t *testing.T) {
	leader := &lateJoinMaster{release: make(chan struct{})}
	mc := newTestMasterClient(startFakeMasterServer(t, leader))
	heard := make(chan time.Time, 1)
	mc.SetOnPeerUpdateFn(func(*master_pb.ClusterNodeUpdate, time.Time) {
		select {
		case heard <- mc.VolumeServerView().HeardAt:
		default:
		}
	})
	keepConnected(t, mc)
	before := waitForView(t, mc, 5*time.Second).HeardAt
	close(leader.release)

	select {
	case during := <-heard:
		if !during.Equal(before) {
			t.Fatalf("while the late message was applied, the view was heard at %v, want %v, as of the message before", during, before)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("test setup: the late message was not applied")
	}
}

// A removal noted while a message is applied counts in the view however long
// applying the message takes: the view is as of when the message arrived.
func TestMasterClientVolumeServerViewKeepsARemovalFromAMessageSlowToApply(t *testing.T) {
	mc := newTestMasterClient("localhost:9333")
	arrived := time.Now().Add(-2 * viewRemovalGrace)
	mc.view = volumeServerView{
		master:     "localhost:9333",
		generation: mc.vidMapClient.currentGeneration(),
		wholeSince: arrived.Add(-time.Second),
		heardAt:    arrived.Add(-time.Second),
		// Noted as the message, which arrived two grace periods ago, began
		// to be applied.
		removedAt: map[string]time.Time{"10.0.0.2:8080": arrived},
	}

	mc.heardWholeView("localhost:9333", arrived, false)
	if got := mc.VolumeServerView().Servers; !slices.ContainsFunc(got, pb.ServerAddress("10.0.0.2:8080").Equals) {
		t.Fatalf("view names %v, want the server whose removal the slow message brought", got)
	}
}

// A master that ends the stream because it dropped an update to the client
// leaves the client's view short of that update: the view stops counting at
// once, before any new stream starts it over.
func TestMasterClientVolumeServerViewIsForgottenWhenTheMasterDroppedAnUpdate(t *testing.T) {
	leader := &droppingMaster{release: make(chan struct{})}
	mc := newTestMasterClient(startFakeMasterServer(t, leader))
	keepConnected(t, mc)
	waitForView(t, mc, 5*time.Second)

	close(leader.release)
	for deadline := time.Now().Add(5 * time.Second); mc.VolumeServerView().From != ""; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the view still counts after the master dropped an update to the client")
		}
	}
}

// A master that tells the client another master leads now may have left an
// update to it undelivered: the view stops counting at once, before any new
// stream starts it over.
func TestMasterClientVolumeServerViewIsForgottenWhenTheMasterStepsDown(t *testing.T) {
	leader := &steppingDownMaster{release: make(chan struct{})}
	mc := newTestMasterClient(startFakeMasterServer(t, leader))
	keepConnected(t, mc)
	waitForView(t, mc, 5*time.Second)

	close(leader.release)
	for deadline := time.Now().Add(5 * time.Second); mc.VolumeServerView().From != ""; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the view still counts after its master said another master leads now")
		}
	}
}

// A removal the view no longer counts is dropped as the next one is noted, so
// a view held for long does not keep every server that ever lost volumes.
func TestMasterClientVolumeServerViewDropsRemovalsItNoLongerCounts(t *testing.T) {
	mc := newTestMasterClient("localhost:9333")
	now := time.Now()
	mc.view = volumeServerView{master: "localhost:9333", wholeSince: now, heardAt: now, removedAt: map[string]time.Time{
		"10.0.0.1:8080": now.Add(-2 * viewRemovalGrace),
		"10.0.0.2:8080": now.Add(-viewRemovalGrace / 2),
	}}

	mc.noteRemoval("10.0.0.3:8080")
	if _, kept := mc.view.removedAt["10.0.0.1:8080"]; kept {
		t.Error("a removal past the grace was kept")
	}
	for _, server := range []string{"10.0.0.2:8080", "10.0.0.3:8080"} {
		if _, kept := mc.view.removedAt[server]; !kept {
			t.Errorf("the removal from %s, within the grace, was dropped", server)
		}
	}
}

// Connecting to another leader starts the view over: until that leader pulses
// the client holds no whole view, though it still answers from the previous
// one.
func TestMasterClientVolumeServerViewStartsOverWithTheNextLeader(t *testing.T) {
	first := &viewMaster{release: make(chan struct{}), endAfterPulse: true}
	close(first.release)
	next := &viewMaster{release: make(chan struct{})}
	firstAddr := withHttpPort(startFakeMasterServer(t, first), 1)
	nextAddr := withHttpPort(startFakeMasterServer(t, next), 2)
	mc := newTestMasterClient(firstAddr, nextAddr)
	keepConnected(t, mc)

	waitForMaster(t, mc, nextAddr, 10*time.Second, "the client did not move on to the next leader")
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if view := mc.VolumeServerView(); view.From != "" {
			t.Fatalf("whole view %+v before the next leader pulsed", view)
		}
	}
	close(next.release)
	if view := waitForView(t, mc, 5*time.Second); !view.From.Equals(nextAddr) {
		t.Fatalf("view from %q, want the next leader %q", view.From, nextAddr)
	}
}
