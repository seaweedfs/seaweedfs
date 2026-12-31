package weed_server

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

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
	lookups, knownAt atomic.Int32 // the master knows it from that lookup on, and answers the one before that
	pulls            atomic.Int32
	since            atomic.Uint64                                               // of the first pull
	pulling          func(ctx context.Context, pull int32) (every time.Duration) // called at the start of each, which sends 100 bytes that often, or all at once
	pulled           func(pull int32) (more []byte)                              // called at the end of each, which sends that, too
	asked            func(needleId uint64) error                                 // called with the answer in hand
	stat             func()                                                      // the same
	age              time.Duration                                               // of its .dat
	collection       string
}

type catchUpMaster struct {
	master_pb.UnimplementedSeaweedServer
	peer *catchUpPeer
}

func (p *catchUpPeer) ReadVolumeFileStatus(ctx context.Context, req *volume_server_pb.ReadVolumeFileStatusRequest) (*volume_server_pb.ReadVolumeFileStatusResponse, error) {
	resp, err := p.VolumeServer.ReadVolumeFileStatus(ctx, req)
	if err == nil {
		resp.DatFileTimestampSeconds -= uint64(p.age / time.Second)
		resp.Collection = p.collection
	}
	if p.stat != nil {
		p.stat()
	}
	return resp, err
}

func (p *catchUpPeer) VolumeNeedleStatus(ctx context.Context, req *volume_server_pb.VolumeNeedleStatusRequest) (*volume_server_pb.VolumeNeedleStatusResponse, error) {
	resp, err := p.VolumeServer.VolumeNeedleStatus(ctx, req)
	if p.asked != nil {
		if err := p.asked(req.NeedleId); err != nil {
			return nil, err
		}
	}
	return resp, err
}

func (p *catchUpPeer) VolumeIncrementalCopy(req *volume_server_pb.VolumeIncrementalCopyRequest, stream volume_server_pb.VolumeServer_VolumeIncrementalCopyServer) error {
	pull, every := p.pulls.Add(1), time.Nanosecond
	if pull == 1 {
		p.since.Store(req.SinceNs)
	}
	if p.pulling != nil {
		every = p.pulling(stream.Context(), pull)
	}
	err := p.VolumeServer.VolumeIncrementalCopy(req, catchUpStream{stream, every})
	if err == nil && p.pulled != nil {
		err = stream.Send(&volume_server_pb.VolumeIncrementalCopyResponse{FileContent: p.pulled(pull)})
	}
	return err
}

type catchUpStream struct {
	volume_server_pb.VolumeServer_VolumeIncrementalCopyServer
	every time.Duration
}

func (s catchUpStream) Send(resp *volume_server_pb.VolumeIncrementalCopyResponse) error {
	size := 100
	if s.every == 0 {
		size = len(resp.FileContent) + 1
	}
	for part := range slices.Chunk(resp.FileContent, size) {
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
	fail   error         // the next Sync, once
	slow   time.Duration // the next WriteAt, once
}

func (b *catchUpBackend) WriteAt(p []byte, off int64) (int, error) {
	time.Sleep(b.slow)
	b.slow = 0
	return b.BackendStorageFile.WriteAt(p, off)
}

func (b *catchUpBackend) Sync() (err error) {
	if err, b.fail = b.fail, nil; err == nil {
		b.synced, _, err = b.GetStat()
	}
	return errors.Join(err, b.BackendStorageFile.Sync())
}

func (m *catchUpMaster) LookupVolume(_ context.Context, req *master_pb.LookupVolumeRequest) (*master_pb.LookupVolumeResponse, error) {
	locations := []*master_pb.Location{{Url: "127.0.0.1:0"}} // the server that asks
	if missing := m.peer.knownAt.Load() - m.peer.lookups.Add(1); missing > 1 {
		return nil, errors.New("no leader")
	} else if missing <= 0 {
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
	addCatchUpVolume(t, vs.store, have)
	addCatchUpVolume(t, peer.store, 20)
	peer.port = serveGrpc(t, func(s *grpc.Server) { volume_server_pb.RegisterVolumeServerServer(s, peer) })
	master := serveGrpc(t, func(s *grpc.Server) { master_pb.RegisterSeaweedServer(s, &catchUpMaster{peer: peer}) })
	vs.setCurrentMaster(pb.ServerAddress(fmt.Sprintf("127.0.0.1:%d.%d", master-10000, master)))
	vs.confirmedLeaderOnce.Store(true)
	return vs, peer
}

func addCatchUpVolume(t *testing.T, store *storage.Store, needles uint64) {
	if err := store.AddVolume(catchUpTestVid, "", storage.NeedleMapInMemory, "001", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
		t.Fatal(err)
	}
	for _, id := range upTo(needles) {
		writeTailTestNeedle(t, store, catchUpTestVid, id, 9, fmt.Appendf(nil, "needle %d", id))
	}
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

func startOf(tasks []*catchUpTask) uint64 { return tasks[0].disk.LastAppends[catchUpTestVid] }

func upTo(last uint64, except ...uint64) (ids []uint64) {
	for id := uint64(1); id <= last; id++ {
		if !slices.Contains(except, id) {
			ids = append(ids, id)
		}
	}
	return
}

func TestReplicaCatchUp(t *testing.T) {
	for _, test := range []struct {
		have          uint64
		knownAt       int32 // when the other server is back
		retryInterval time.Duration
	}{{0, 5, 10 * time.Millisecond}, {12, 2, time.Hour}} { // the first retry comes sooner
		vs, peer := newCatchUpServers(t, test.have)
		_, before := newReplicaCatchUp(vs) // a start that stops before it is done
		peer.knownAt.Store(test.knownAt)
		deleteTailTestNeedle(t, peer.store, catchUpTestVid, 14, 9)
		var asked []uint64
		peer.asked = func(id uint64) error {
			if asked = append(asked, id); id == 15 { // a client deletes it while it is still missing here
				deleteTailTestNeedle(t, peer.store, catchUpTestVid, 15, 9)
			}
			return nil
		}
		v := vs.store.GetVolume(catchUpTestVid)
		disk := &catchUpBackend{BackendStorageFile: v.DataBackend}
		v.DataBackend = disk
		writeTailTestNeedle(t, vs.store, catchUpTestVid, 25, 9, []byte("needle 25"))
		c, tasks := newReplicaCatchUp(vs)
		if since, want := startOf(tasks), startOf(before); since != want {
			t.Errorf("starts from %d, the last start did from %d", since, want)
		}
		c.retryInterval = test.retryInterval
		c.run(t.Context(), tasks)
		if left, _ := filepath.Glob(filepath.Join(vs.store.Locations[0].Directory, "catch_up*")); len(left) != 0 {
			t.Errorf("done, but left %v", left)
		}
		if size, _, _ := v.FileStat(); disk.synced != int64(size) {
			t.Errorf("%d of %d bytes were synced", disk.synced, size)
		}
		expectCatchUpNeedles(t, vs, append(upTo(20, 14, 15), 25)...)
		if _, err := vs.store.ReadVolumeNeedle(catchUpTestVid, &needle.Needle{Id: 14}, nil, nil); err != storage.ErrorNotFound {
			t.Errorf("needle 14 was here for a moment: %v", err)
		}
		if want := append(upTo(20)[test.have:], 15); peer.lookups.Load() != test.knownAt || peer.pulls.Load() != 3 || !slices.Equal(asked, want) {
			t.Errorf("%d lookups, %d pulls, asked for %v, want %v", peer.lookups.Load(), peer.pulls.Load(), asked, want)
		}
	}
}

func TestReplicaCatchUpStartsFrom(t *testing.T) {
	for _, test := range []struct {
		here, there time.Duration // from the last write to when another volume was written to
		from        time.Duration // before the last write here
	}{
		{9 * time.Minute, 11 * time.Minute, storage.CatchUpOverlap},
		{11 * time.Minute, 9 * time.Minute, storage.CatchUpOverlap},
		{11 * time.Minute, 11 * time.Minute, 0}, // idle
		{11 * time.Minute, 22 * time.Minute, 0},
		// The clock of this server is behind, or it was ahead when the last write here was made.
		{-time.Hour, -51 * time.Minute, storage.CatchUpOverlap},
		{-time.Hour, -49 * time.Minute, time.Hour + catchUpRecent + storage.CatchUpOverlap},
	} {
		vs, peer := newCatchUpServers(t, 12)
		c, tasks := newReplicaCatchUp(vs)
		last := startOf(tasks)
		tasks[0].disk.Newest += uint64(test.here)
		peer.age = test.there - test.here
		peer.since.Store(last)
		left := c.tryAll(t.Context(), tasks)
		if from := time.Duration(last - peer.since.Load()); len(left) != 0 || from != test.from {
			t.Errorf("%v: read from %v before the last write, left %v", test, from, left)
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
	peer.pulling = func(_ context.Context, pull int32) time.Duration {
		maintenance(pull == 1)
		if pull == 2 {
			if err := vs.store.MarkVolumeReadonly(catchUpTestVid, false, false); err != nil {
				t.Error(err)
			}
		}
		return 0
	}
	maintenance(true)
	expectNothing("maintenance mode", 0)
	maintenance(false)
	expectNothing("maintenance mode while it reads", 1)
	maintenance(false)
	expectNothing("read only while it reads", 2)
	expectNothing("read only", 2)
	if err := vs.store.MarkVolumeWritable(catchUpTestVid, false); err != nil {
		t.Fatal(err)
	}
	if tasks = c.tryAll(t.Context(), tasks); len(tasks) != 0 {
		t.Errorf("left %v", tasks)
	}
	expectCatchUpNeedles(t, vs, upTo(20)...)
}

// A power loss left the .idx longer than the .dat, so the volume loads read-only.
func TestReplicaCatchUpCutsTheIndex(t *testing.T) {
	for name, ago := range map[string]time.Duration{"just now": 0, "long ago": time.Hour} {
		t.Run(name, func(t *testing.T) { testReplicaCatchUpCutsTheIndex(t, ago, false) })
		t.Run(name+" and started again", func(t *testing.T) { testReplicaCatchUpCutsTheIndex(t, ago, true) })
	}
}

func testReplicaCatchUpCutsTheIndex(t *testing.T, ago time.Duration, again bool) {
	vs, peer := newCatchUpServers(t, 11)
	last := vs.store.GetVolume(catchUpTestVid).LastAppendAtNs()
	writeTailTestNeedle(t, vs.store, catchUpTestVid, 12, 9, []byte("needle 12"))
	dat := vs.store.GetVolume(catchUpTestVid).FileName(".dat")
	stat, err := os.Stat(dat)
	if err = errors.Join(err, vs.store.UnmountVolume(catchUpTestVid)); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(os.Truncate(dat, stat.Size()-8), vs.store.MountVolume(catchUpTestVid, nil)); err != nil {
		t.Fatal(err)
	}
	c, tasks := newReplicaCatchUp(vs)
	if since := startOf(tasks); since != last {
		t.Errorf("starts from %d, want %d", since, last)
	}
	tasks[0].disk.Newest += uint64(ago)
	readOnly := func(want bool) {
		t.Helper()
		if got := vs.store.GetVolume(catchUpTestVid).IsReadOnly(); got != want {
			t.Errorf("read-only: %v, want %v", got, want)
		}
	}
	peer.knownAt.Store(2)
	tasks = tryCatchUp(t, c, tasks, 11, "another replica is not up")
	readOnly(true)
	// The cut is done, but what it took is not back yet.
	peer.pulling = func(ctx context.Context, pull int32) time.Duration {
		if pull == 1 {
			<-ctx.Done()
		}
		return 0
	}
	c.stallTimeout = 20 * time.Millisecond
	tasks = tryCatchUp(t, c, tasks, 11, "sent nothing for 20ms")
	readOnly(false)
	c.stallTimeout = time.Second
	if again { // the volume loads writable then
		c, tasks = newReplicaCatchUp(vs)
		tasks[0].disk.Newest += uint64(ago)
	}
	disk := tasks[0].disk
	tryCatchUp(t, c, tasks, 20, "")
	readOnly(false)
	if len(disk.Torn) != 0 {
		t.Errorf("done, but still torn: %v", disk.Torn)
	}
}

// Two volumes with the same id, in different collections, are not replicas.
func TestReplicaCatchUpOtherCollection(t *testing.T) {
	vs, peer := newCatchUpServers(t, 12)
	peer.collection = "other"
	c, tasks := newReplicaCatchUp(vs)
	tasks = tryCatchUp(t, c, tasks, 12, `of collection "other"`)
	if pulls := peer.pulls.Load(); pulls != 0 {
		t.Errorf("read it %d times", pulls)
	}
	peer.collection = ""
	tryCatchUp(t, c, tasks, 20, "")
}

// tryCatchUp returns the tasks left, which is to be for that reason, and expects
// the needles up to last.
func tryCatchUp(t *testing.T, c *replicaCatchUp, tasks []*catchUpTask, last uint64, why string) []*catchUpTask {
	t.Helper()
	tasks = c.tryAll(t.Context(), tasks)
	if left := fmt.Sprint(tasks); (left == "[]") != (why == "") || !strings.Contains(left, why) {
		t.Fatalf("left %s, want %q", left, why)
	}
	expectCatchUpNeedles(t, c.vs, upTo(last)...)
	return tasks
}

// A replica that stops sending or has a damaged .dat has not been compared yet,
// and one whose data did not get to the disk here is not done.
func TestReplicaCatchUpTriesAgain(t *testing.T) {
	vs, peer := newCatchUpServers(t, 12)
	here := vs.store.GetVolume(catchUpTestVid)
	disk := &catchUpBackend{BackendStorageFile: here.DataBackend, fail: syscall.EIO}
	here.DataBackend = disk
	c, tasks := newReplicaCatchUp(vs)
	peer.pulling = func(ctx context.Context, pull int32) time.Duration {
		switch pull {
		case 1:
			<-ctx.Done()
		case 2:
			return 150 * time.Millisecond
		}
		return 0
	}
	c.stallTimeout = 20 * time.Millisecond
	tasks = tryCatchUp(t, c, tasks, 12, "sent nothing for 20ms")
	c.stallTimeout = time.Second // less than the next pull takes, but that one goes on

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
	tasks = tryCatchUp(t, c, tasks, 15, "no record")
	damaged := slices.Clone(header)
	types.SizeToBytes(damaged[types.CookieSize+types.NeedleIdSize:], 1<<20)
	writeHeader(damaged)
	tasks = tryCatchUp(t, c, tasks, 15, "fail to locate") // the second pass
	writeHeader(header)
	peer.asked = func(uint64) error { time.Sleep(c.stallTimeout / 4); return nil } // for 5 needles
	disk.slow = c.stallTimeout * 5 / 4                                             // that is not the peer's
	tasks = tryCatchUp(t, c, tasks, 20, syscall.EIO.Error())                       // only the first sync failed
	pulls := peer.pulls.Load()
	tasks = tryCatchUp(t, c, tasks, 20, syscall.EIO.Error())
	if peer.pulls.Load() != pulls {
		t.Error("read it again")
	}
	if err := errors.Join(vs.store.UnmountVolume(catchUpTestVid), vs.store.MountVolume(catchUpTestVid, nil)); err != nil {
		t.Fatal(err)
	}
	tryCatchUp(t, c, tasks, 20, "")
}

// A server before 4.52 also sends part of what clients append meanwhile. When the
// next pass gets no more than that part again, the .dat is damaged.
func TestReplicaCatchUpWithinARecord(t *testing.T) {
	for _, have := range []uint64{12, 20} {
		vs, peer := newCatchUpServers(t, have)
		id, part := uint64(20), make([]byte, 20)
		peer.pulled = func(int32) []byte {
			there := peer.store.GetVolume(catchUpTestVid)
			size, _, _ := there.FileStat()
			id++
			for _, store := range []*storage.Store{vs.store, peer.store} {
				writeTailTestNeedle(t, store, catchUpTestVid, id, 9, fmt.Appendf(nil, "needle %d", id))
			}
			if _, err := there.DataBackend.ReadAt(part, int64(size)); err != nil {
				t.Error(err)
			}
			return part
		}
		c, tasks := newReplicaCatchUp(vs)
		tryCatchUp(t, c, tasks, 22, "") // two passes

		peer.pulled = func(int32) []byte { return part }
		c, tasks = newReplicaCatchUp(vs)
		tryCatchUp(t, c, tasks, 22, "ends within a record")
	}
}

// The volume is unmounted or replaced before all is back.
func TestReplicaCatchUpAfterMount(t *testing.T) {
	vs, peer := newCatchUpServers(t, 12)
	c, tasks := newReplicaCatchUp(vs)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	replace := func() {
		must(vs.store.DeleteVolume(catchUpTestVid, false, false, false))
		addCatchUpVolume(t, vs.store, 12)
	}
	must(vs.store.UnmountVolume(catchUpTestVid))
	tasks = tryCatchUp(t, c, tasks, 0, "not mounted")
	must(vs.store.MountVolume(catchUpTestVid, nil))

	disk := tasks[0].disk
	disk.Newest += uint64(time.Hour)
	peer.stat = func() { peer.stat = nil; replace() } // the one that was idle
	tasks = tryCatchUp(t, c, tasks, 12, "unmounted meanwhile")
	disk.Newest -= uint64(time.Hour)

	disk.LastAppends[catchUpTestVid] += uint64(time.Hour) // the one that is replaced has newer records
	c.save()
	replace()
	since := vs.store.GetVolume(catchUpTestVid).LastAppendAtNs()
	inTheWay := filepath.Join(vs.store.Locations[0].Directory, "catch_up.json.tmp")
	must(os.Mkdir(inTheWay, 0755))
	tasks = tryCatchUp(t, c, tasks, 12, "is a directory")
	must(os.Remove(inTheWay))
	var nextStart []*catchUpTask // of a server that stops now
	peer.asked = func(id uint64) error {
		if id <= 15 {
			return nil
		}
		if nextStart == nil {
			_, nextStart = newReplicaCatchUp(vs)
		}
		return errors.New("no answer")
	}
	tasks = tryCatchUp(t, c, tasks, 15, "no answer")
	if got := startOf(nextStart); got != since {
		t.Errorf("the next start goes on from %d, want %d", got, since)
	}
	peer.asked = nil
	tryCatchUp(t, c, tasks, 20, "")

	c, tasks = newReplicaCatchUp(vs)
	must(vs.store.DeleteVolume(catchUpTestVid, false, false, false))
	tryCatchUp(t, c, tasks, 0, "")
}

type needleStatusClient struct {
	volume_server_pb.VolumeServerClient
	err error
}

func (c needleStatusClient) VolumeNeedleStatus(context.Context, *volume_server_pb.VolumeNeedleStatusRequest, ...grpc.CallOption) (*volume_server_pb.VolumeNeedleStatusResponse, error) {
	return &volume_server_pb.VolumeNeedleStatusResponse{Cookie: 9, Size: 6, Crc: needle.NewCRC([]byte("a")).Value()}, c.err
}

func TestReplicaHas(t *testing.T) {
	for _, test := range []struct {
		n       needle.Needle
		err     error
		has, ok bool
	}{
		{needle.Needle{Cookie: 9, Size: 6, Checksum: needle.NewCRC([]byte("a"))}, nil, true, true},
		{needle.Needle{Cookie: 8, Size: 6, Checksum: needle.NewCRC([]byte("a"))}, nil, false, true},
		{needle.Needle{Cookie: 9, Size: 7, Checksum: needle.NewCRC([]byte("a"))}, nil, false, true},
		{needle.Needle{Cookie: 9, Size: 6, Checksum: needle.NewCRC([]byte("b"))}, nil, false, true},
		{needle.Needle{}, nil, true, true},
		{needle.Needle{}, status.Error(codes.NotFound, "needle not found 1"), false, true},
		{needle.Needle{}, errors.New("not found"), false, true},
		{needle.Needle{}, errors.New("already deleted"), false, true},
		{needle.Needle{}, errors.New("volume not found 77"), false, false},
		{needle.Needle{}, status.Error(codes.Unavailable, "closing"), false, false},
	} {
		if has, err := replicaHas(t.Context(), needleStatusClient{err: test.err}, 77, &test.n); has != test.has || (err == nil) != test.ok {
			t.Errorf("%v, %v: %v, %v", test.n, test.err, has, err)
		}
	}
}

func TestReplicaCatchUpStops(t *testing.T) {
	for _, known := range []bool{false, true} {
		vs, peer := newCatchUpServers(t, 12)
		vs.confirmedLeaderOnce.Store(known) // that the master has this server
		peer.knownAt.Store(1000)
		c, tasks := newReplicaCatchUp(vs)
		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(200*time.Millisecond, cancel)
		start := time.Now()
		c.run(ctx, tasks)
		if waited := time.Since(start); waited > c.retryInterval/2 {
			t.Errorf("stopped after %v", waited)
		}
		if !known && peer.lookups.Load() > 0 {
			t.Error("asked the master too early")
		}
		expectCatchUpNeedles(t, vs, upTo(12)...)
	}
}
