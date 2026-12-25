package weed_server

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/idx"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

const catchUpTestVid = needle.VolumeId(77)

// catchUpPeer is the volume server with the other replica.
type catchUpPeer struct {
	*VolumeServer
	port             int
	lookups, knownAt atomic.Int32 // the master knows it from that lookup on
	pulls            atomic.Int32
	every            time.Duration                         // that it sends 100 bytes
	pulling          func(ctx context.Context, pull int32) // called at the start of each
	pulled           func(pull int32)                      // called at the end of each
}

type catchUpMaster struct {
	master_pb.UnimplementedSeaweedServer
	peer *catchUpPeer
}

func (p *catchUpPeer) VolumeIncrementalCopy(req *volume_server_pb.VolumeIncrementalCopyRequest, stream volume_server_pb.VolumeServer_VolumeIncrementalCopyServer) error {
	pull := p.pulls.Add(1)
	if p.pulling != nil {
		p.pulling(stream.Context(), pull)
	}
	err := p.VolumeServer.VolumeIncrementalCopy(req, catchUpStream{stream, p.every})
	if p.pulled != nil {
		p.pulled(pull)
	}
	return err
}

type catchUpStream struct {
	volume_server_pb.VolumeServer_VolumeIncrementalCopyServer
	every time.Duration
}

func (s catchUpStream) Send(resp *volume_server_pb.VolumeIncrementalCopyResponse) error {
	for part := range slices.Chunk(resp.FileContent, 100) {
		time.Sleep(s.every)
		if err := s.VolumeServer_VolumeIncrementalCopyServer.Send(&volume_server_pb.VolumeIncrementalCopyResponse{FileContent: part}); err != nil {
			return err
		}
	}
	return nil
}

// catchUpBackend notes how much of the .dat was synced.
type catchUpBackend struct {
	backend.BackendStorageFile
	synced int64
}

func (b *catchUpBackend) Sync() (err error) {
	if err = b.BackendStorageFile.Sync(); err == nil {
		b.synced, _, err = b.GetStat()
	}
	return err
}

func (m *catchUpMaster) LookupVolume(_ context.Context, req *master_pb.LookupVolumeRequest) (*master_pb.LookupVolumeResponse, error) {
	locations := []*master_pb.Location{{Url: "127.0.0.1:0"}} // the server that asks
	if m.peer.lookups.Add(1) >= m.peer.knownAt.Load() {
		locations = append(locations, &master_pb.Location{Url: fmt.Sprintf("127.0.0.1:%d", m.peer.port-10000), GrpcPort: uint32(m.peer.port)})
	}
	resp := &master_pb.LookupVolumeResponse{}
	for _, vid := range req.VolumeOrFileIds {
		resp.VolumeIdLocations = append(resp.VolumeIdLocations, &master_pb.LookupVolumeResponse_VolumeIdLocation{VolumeOrFileId: vid, Locations: locations})
	}
	return resp, nil
}

// newCatchUpServers returns a volume server that has the needles 1 to have, and
// one with the other replica, which has 1 to 20.
func newCatchUpServers(t *testing.T, have uint64) (vs *VolumeServer, peer *catchUpPeer) {
	vs = &VolumeServer{
		store:          newVolumeCopyTestStore(t, t.TempDir()),
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		stopChan:       make(chan bool),
	}
	peer = &catchUpPeer{VolumeServer: &VolumeServer{store: newVolumeCopyTestStore(t, t.TempDir())}}
	for store, needles := range map[*storage.Store]uint64{vs.store: have, peer.store: 20} {
		if err := store.AddVolume(catchUpTestVid, "", storage.NeedleMapInMemory, "001", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
			t.Fatal(err)
		}
		for id := uint64(1); id <= needles; id++ {
			writeTailTestNeedle(t, store, catchUpTestVid, id, 9, fmt.Appendf(nil, "needle %d", id))
		}
	}
	peer.port = serveGrpc(t, func(s *grpc.Server) { volume_server_pb.RegisterVolumeServerServer(s, peer) })
	master := serveGrpc(t, func(s *grpc.Server) { master_pb.RegisterSeaweedServer(s, &catchUpMaster{peer: peer}) })
	vs.setCurrentMaster(pb.ServerAddress(fmt.Sprintf("127.0.0.1:%d.%d", master-10000, master)))
	vs.confirmedLeaderOnce.Store(true)
	return vs, peer
}

func expectCatchUpNeedles(t *testing.T, vs *VolumeServer, want ...uint64) {
	t.Helper()
	var got []uint64
	for id := uint64(1); id <= 30; id++ {
		n := &needle.Needle{Id: types.NeedleId(id), Cookie: 9}
		if _, err := vs.store.ReadVolumeNeedle(catchUpTestVid, n, nil, nil); err == nil && string(n.Data) == fmt.Sprintf("needle %d", id) {
			got = append(got, id)
		}
	}
	if !slices.Equal(got, want) {
		t.Errorf("needles %v, want %v", got, want)
	}
}

func upTo(last uint64, except ...uint64) (ids []uint64) {
	for id := uint64(1); id <= last; id++ {
		if !slices.Contains(except, id) {
			ids = append(ids, id)
		}
	}
	return
}

func TestReplicaCatchUp(t *testing.T) {
	for _, have := range []uint64{0, 12} {
		vs, peer := newCatchUpServers(t, have)
		peer.knownAt.Store(3) // the other server comes back later
		peer.pulled = func(pull int32) {
			if pull == 1 { // a client deletes a needle that is missing here until then
				deleteTailTestNeedle(t, peer.store, catchUpTestVid, 15, 9)
			}
		}
		v := vs.store.GetVolume(catchUpTestVid)
		disk := &catchUpBackend{BackendStorageFile: v.DataBackend}
		v.DataBackend = disk
		c, tasks := newReplicaCatchUp(vs)
		c.retryInterval = 10 * time.Millisecond
		writeTailTestNeedle(t, vs.store, catchUpTestVid, 25, 9, []byte("needle 25")) // does not move where to start from
		c.run(t.Context(), tasks)
		if size, _, _ := v.FileStat(); disk.synced != int64(size) {
			t.Errorf("%d of %d bytes were synced", disk.synced, size)
		}
		expectCatchUpNeedles(t, vs, append(upTo(20, 15), 25)...)
		if peer.lookups.Load() != 3 || peer.pulls.Load() != 3 { // the third one changed nothing
			t.Errorf("%d lookups, %d pulls", peer.lookups.Load(), peer.pulls.Load())
		}
	}
}

func TestReplicaCatchUpSkipsIdleVolumes(t *testing.T) {
	for _, test := range []struct {
		here, there time.Duration // from the last write to when another volume was written to
		pull        bool
	}{{9 * time.Minute, 11 * time.Minute, true}, {11 * time.Minute, 9 * time.Minute, true}, {11 * time.Minute, 11 * time.Minute, false}} {
		vs, peer := newCatchUpServers(t, 12)
		c, tasks := newReplicaCatchUp(vs)
		c.newest += uint64(test.there)
		tasks[0].lastAppend = c.newest - uint64(test.here)
		if left := c.tryAll(t.Context(), tasks); len(left) != 0 || (peer.pulls.Load() > 0) != test.pull {
			t.Errorf("%v: %d pulls, left %v", test, peer.pulls.Load(), left)
		}
	}
}

func TestReplicaCatchUpWaitsUntilWritable(t *testing.T) {
	vs, peer := newCatchUpServers(t, 12)
	c, tasks := newReplicaCatchUp(vs)
	expectNothing := func(why string, pulls int32) {
		t.Helper()
		if tasks = c.tryAll(t.Context(), tasks); len(tasks) != 1 || peer.pulls.Load() != pulls {
			t.Fatalf("%s: %d pulls, left %v", why, peer.pulls.Load(), tasks)
		}
		expectCatchUpNeedles(t, vs, upTo(12)...)
	}
	maintenance := func(on bool) {
		if err := vs.store.State.Update(&volume_server_pb.VolumeServerState{Maintenance: on, Version: vs.store.State.Proto().Version}); err != nil {
			t.Error(err)
		}
	}
	peer.pulling = func(_ context.Context, pull int32) { maintenance(pull == 1) }
	maintenance(true)
	expectNothing("maintenance mode", 0)
	maintenance(false)
	expectNothing("maintenance mode while it reads", 1)
	maintenance(false)
	if err := vs.store.MarkVolumeReadonly(catchUpTestVid, false, false); err != nil {
		t.Fatal(err)
	}
	expectNothing("read only", 1)
	if err := vs.store.MarkVolumeWritable(catchUpTestVid, false); err != nil {
		t.Fatal(err)
	}
	if tasks = c.tryAll(t.Context(), tasks); len(tasks) != 0 {
		t.Errorf("left %v", tasks)
	}
	expectCatchUpNeedles(t, vs, upTo(20)...)
}

// A replica that stops sending or has a damaged .dat has not been compared yet.
func TestReplicaCatchUpTriesAgain(t *testing.T) {
	vs, peer := newCatchUpServers(t, 12)
	c, tasks := newReplicaCatchUp(vs)
	expectUpTo := func(last uint64, why string) {
		t.Helper()
		tasks = c.tryAll(t.Context(), tasks)
		if left := fmt.Sprint(tasks); (left == "[]") != (why == "") || !strings.Contains(left, why) {
			t.Errorf("left %s, want %q", left, why)
		}
		expectCatchUpNeedles(t, vs, upTo(last)...)
	}
	peer.every = 50 * time.Millisecond
	peer.pulling = func(ctx context.Context, pull int32) {
		if pull == 1 {
			<-ctx.Done()
		}
	}
	c.stallTimeout = 20 * time.Millisecond
	expectUpTo(12, "sent nothing for 20ms")
	c.stallTimeout = 400 * time.Millisecond // shorter than a pull takes, but it goes on

	there := peer.store.GetVolume(catchUpTestVid)
	rows, err := os.ReadFile(there.FileName(".idx"))
	if err != nil {
		t.Fatal(err)
	}
	_, offset, _ := idx.IdxFileEntry(rows[15*types.NeedleMapEntrySize:]) // needle 16
	header := make([]byte, types.NeedleHeaderSize)
	if _, err := there.DataBackend.ReadAt(header, offset.ToActualOffset()); err != nil {
		t.Fatal(err)
	}
	writeHeader := func(header []byte) {
		if _, err := there.DataBackend.WriteAt(header, offset.ToActualOffset()); err != nil {
			t.Fatal(err)
		}
	}
	writeHeader(make([]byte, len(header)))
	expectUpTo(15, "damaged .dat")
	writeHeader(header)
	expectUpTo(20, "")
}

func TestReplicaCatchUpStops(t *testing.T) {
	vs, peer := newCatchUpServers(t, 12)
	peer.knownAt.Store(1000)
	c, tasks := newReplicaCatchUp(vs)
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(200*time.Millisecond, cancel)
	start := time.Now()
	c.run(ctx, tasks)
	if waited := time.Since(start); waited > c.retryInterval/2 {
		t.Errorf("stopped after %v", waited)
	}
	expectCatchUpNeedles(t, vs, upTo(12)...)
}
