package mount

import (
	"bytes"
	"context"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// proxyFilerServer replays the previous minute's metadata as a persisted log
// chunk, the way a filer answers every fresh subscription, and points volume
// lookups at an address nothing listens on: the mount host's view of a volume
// server it is meant to reach only through -volumeServerAccess=filerProxy.
type proxyFilerServer struct {
	filer_pb.UnimplementedSeaweedFilerServer
	chunk          *filer_pb.FileChunk
	event          *filer_pb.SubscribeMetadataResponse
	supportsChunks chan bool
	subscriptions  atomic.Int32
	volumeLookups  atomic.Int32
	stop           chan struct{}
}

func (s *proxyFilerServer) SubscribeMetadata(req *filer_pb.SubscribeMetadataRequest, stream filer_pb.SeaweedFiler_SubscribeMetadataServer) error {
	if s.subscriptions.Add(1) > 1 {
		<-s.stop
		return nil
	}
	s.supportsChunks <- req.ClientSupportsMetadataChunks
	if !req.ClientSupportsMetadataChunks {
		return stream.Send(s.event)
	}
	return stream.Send(&filer_pb.SubscribeMetadataResponse{
		LogFileRefs: []*filer_pb.LogFileChunkRef{{
			FilerId:  "5319c0e8",
			FileTsNs: time.Now().UnixNano(),
			Chunks:   []*filer_pb.FileChunk{s.chunk},
		}},
	})
}

func (s *proxyFilerServer) LookupVolume(ctx context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	s.volumeLookups.Add(1)
	locations := make(map[string]*filer_pb.Locations)
	for _, vid := range req.VolumeIds {
		locations[vid] = &filer_pb.Locations{Locations: []*filer_pb.Location{{Url: "127.0.0.1:1", PublicUrl: "127.0.0.1:1"}}}
	}
	return &filer_pb.LookupVolumeResponse{LocationsMap: locations}, nil
}

// buildLogFileData writes the on-disk log format: [4-byte size | LogEntry].
func buildLogFileData(events ...*filer_pb.SubscribeMetadataResponse) []byte {
	var buf bytes.Buffer
	for _, event := range events {
		eventData, _ := proto.Marshal(event)
		entryData, _ := proto.Marshal(&filer_pb.LogEntry{TsNs: event.TsNs, Data: eventData, Key: []byte(event.Directory)})
		sizeBuf := make([]byte, 4)
		util.Uint32toBytes(sizeBuf, uint32(len(entryData)))
		buf.Write(sizeBuf)
		buf.Write(entryData)
	}
	return buf.Bytes()
}

// TestMountMetadataReplayAuthorization checks the advertised replay capability
// and the resulting cache entry. Ordinary proxy mounts fetch log chunks through
// the filer; keyless mounts receive decoded events without reading log chunks.
func TestMountMetadataReplayAuthorization(t *testing.T) {
	for _, tc := range []struct {
		name, access string
		readAuth     bool
	}{
		{"ordinary filer proxy", "filerProxy", false},
		{"keyless direct", "direct", true},
		{"keyless filer proxy", "filerProxy", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testMountMetadataReplayAuthorization(t, tc.access, tc.readAuth)
		})
	}
}

func testMountMetadataReplayAuthorization(t *testing.T, access string, readAuth bool) {
	t.Helper()
	event := &filer_pb.SubscribeMetadataResponse{
		Directory: "/dir",
		TsNs:      time.Now().UnixNano(),
		EventNotification: &filer_pb.EventNotification{
			NewEntry: &filer_pb.Entry{Name: "file", Attributes: &filer_pb.FuseAttributes{FileSize: 7}},
		},
	}
	logData := buildLogFileData(event)

	var proxiedChunkIds atomic.Value
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fileId := r.URL.Query().Get("proxyChunkId")
		if fileId == "" {
			http.Error(w, "not a filer proxy read", http.StatusBadRequest)
			return
		}
		proxiedChunkIds.Store(fileId)
		w.Write(logData)
	}))
	t.Cleanup(proxy.Close)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })

	testServer := &proxyFilerServer{
		event:          event,
		supportsChunks: make(chan bool, 1),
		chunk:          &filer_pb.FileChunk{FileId: "4471,ce598bfff8416e", Size: uint64(len(logData))},
		stop:           make(chan struct{}),
	}
	server := pb.NewGrpcServer()
	filer_pb.RegisterSeaweedFilerServer(server, testServer)
	go server.Serve(listener)
	t.Cleanup(func() {
		close(testServer.stop)
		server.Stop()
	})

	proxyUrl, err := url.Parse(proxy.URL)
	if err != nil {
		t.Fatalf("parse proxy url: %v", err)
	}

	uidGidMapper, err := meta_cache.NewUidGidMapper("", "")
	if err != nil {
		t.Fatalf("create uid/gid mapper: %v", err)
	}
	root := util.FullPath("/")
	wfs := &WFS{
		signature:         1,
		inodeToPath:       NewInodeToPath(root, 0),
		fhMap:             NewFileHandleToInode(),
		fhLockTable:       util.NewLockTable[FileHandleId](),
		hardLinkLockTable: util.NewLockTable[string](),
		option: &Option{
			ChunkSizeLimit:     1024,
			ConcurrentReaders:  1,
			VolumeServerAccess: access,
			VolumeReadAuth:     readAuth,
			FilerMountRootPath: "/",
			FilerAddresses: []pb.ServerAddress{
				pb.NewServerAddressWithGrpcPort(proxyUrl.Host, listener.Addr().(*net.TCPAddr).Port),
			},
			GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		},
	}
	if readAuth {
		wfs.installReadAuth()
		t.Cleanup(func() { security.SetVolumeReadTokenProvider(nil) })
	}
	wfs.metaCache = meta_cache.NewMetaCache(
		filepath.Join(t.TempDir(), "meta"),
		uidGidMapper,
		root,
		false,
		func(path util.FullPath) { wfs.inodeToPath.MarkChildrenCached(path) },
		func(path util.FullPath) bool { return wfs.inodeToPath.IsChildrenCached(path) },
		func(meta_cache.EntryInvalidation) {},
		nil,
	)
	t.Cleanup(wfs.metaCache.Shutdown)
	wfs.inodeToPath.MarkChildrenCached(root)
	wfs.inodeToPath.Lookup(util.FullPath("/dir"), time.Now().Unix(), true, false, 0, false)
	wfs.inodeToPath.MarkChildrenCached(util.FullPath("/dir"))

	followed := make(chan struct{})
	go func() {
		defer close(followed)
		meta_cache.SubscribeMetaEvents(context.Background(), wfs.metaCache, wfs.signature, wfs, wfs.metadataLogLookupFn(), wfs.option.FilerMountRootPath, 0, false, nil, nil)
	}()

	select {
	case <-followed:
	case <-time.After(20 * time.Second):
		t.Fatal("the log chunk replay never succeeded")
	}

	if got := testServer.volumeLookups.Load(); got != 0 {
		t.Errorf("filerProxy mount resolved %d volume locations, want 0", got)
	}
	if got := <-testServer.supportsChunks; got == readAuth {
		t.Errorf("metadata chunk capability = %v, want %v", got, !readAuth)
	}
	wantChunk := testServer.chunk.FileId
	if readAuth {
		wantChunk = ""
	}
	if got, _ := proxiedChunkIds.Load().(string); got != wantChunk {
		t.Errorf("filer proxy served chunk %q, want %q", got, wantChunk)
	}

	entry, _, err := wfs.metaCache.FindEntry(context.Background(), util.FullPath("/dir/file"))
	if err != nil {
		t.Fatalf("replayed entry: %v", err)
	}
	if entry.Attr.FileSize != 7 {
		t.Errorf("replayed file size %d, want 7", entry.Attr.FileSize)
	}
}

// gapFilerServer breaks the first subscription, losing whatever it would have
// sent, and holds every later one open.
type gapFilerServer struct {
	filer_pb.UnimplementedSeaweedFilerServer
	attempts atomic.Int32
	resumed  chan struct{}
}

func (s *gapFilerServer) SubscribeMetadata(req *filer_pb.SubscribeMetadataRequest, stream filer_pb.SeaweedFiler_SubscribeMetadataServer) error {
	if s.attempts.Add(1) == 1 {
		return status.Error(codes.Internal, "stream broken")
	}
	select {
	case s.resumed <- struct{}{}:
	default:
	}
	<-stream.Context().Done()
	return stream.Context().Err()
}

// After a subscription gap the kernel's cached listings go along with the
// mount's: the events that would have dropped them may be among those missed.
func TestSubscriptionGapDropsKernelListings(t *testing.T) {
	wfs, _ := newMetaSubscriberMount(t)
	notifies := recordKernelNotifies(t)
	wfs.fuseServer = &fuse.Server{}
	fake := &gapFilerServer{resumed: make(chan struct{}, 1)}
	wfs.option.FilerAddresses = []pb.ServerAddress{listenFiler(t, fake)}

	root, dir := util.FullPath("/"), util.FullPath("/dir")
	dirInode := wfs.inodeToPath.Lookup(dir, time.Now().Unix(), true, false, 0, false)
	wfs.inodeToPath.MarkChildrenCached(dir)
	rootInode, _ := wfs.inodeToPath.GetInode(root)

	follower := &meta_cache.MetadataFollower{
		PathPrefixToWatch: "/etc/seaweedfs/",
		ProcessEventFn:    func(*filer_pb.SubscribeMetadataResponse) error { return nil },
	}
	wfs.followMetadataUpdates(time.Unix(0, 1), follower)
	t.Cleanup(func() {
		wfs.stopMetadataFollow()
		wfs.metaCache.Shutdown()
	})

	select {
	case <-fake.resumed:
	case <-time.After(10 * time.Second):
		t.Fatal("the follow never resubscribed after the gap")
	}
	if wfs.inodeToPath.IsChildrenCached(dir) {
		t.Fatal("cached listing survived the gap")
	}
	notified := notifies.since(0)
	if !slices.Contains(notified, rootInode) || !slices.Contains(notified, dirInode) {
		t.Fatalf("kernel listings dropped for inodes %v, want root %d and dir %d", notified, rootInode, dirInode)
	}
}

// markerGapFilerServer serves the first subscription one event of the
// mount's subtree, then a marker for the events outside it, as a busy filer
// does for a quiet volume, and breaks it. Every later subscription reports
// where it resumed from and is held open.
type markerGapFilerServer struct {
	filer_pb.UnimplementedSeaweedFilerServer
	responses []*filer_pb.SubscribeMetadataResponse
	attempts  atomic.Int32
	resumedAt chan int64
}

func (s *markerGapFilerServer) SubscribeMetadata(req *filer_pb.SubscribeMetadataRequest, stream filer_pb.SeaweedFiler_SubscribeMetadataServer) error {
	if s.attempts.Add(1) == 1 {
		for _, resp := range s.responses {
			if err := stream.Send(resp); err != nil {
				return err
			}
		}
		return status.Error(codes.Internal, "stream broken")
	}
	select {
	case s.resumedAt <- req.SinceNs:
	default:
	}
	<-stream.Context().Done()
	return stream.Context().Err()
}

// A handover passes on the position the stream itself resumes from. On a quiet
// volume the filer's markers move it while the volume's last event stays a day
// back, and a successor resuming at that event would replay every log file
// since.
func TestHandoverResumesWhereTheStreamWould(t *testing.T) {
	wfs, _ := newMetaSubscriberMount(t)
	lastEvent := time.Now().Add(-48 * time.Hour).UnixNano()
	marker := lastEvent + int64(24*time.Hour)
	fake := &markerGapFilerServer{
		resumedAt: make(chan int64, 1),
		responses: []*filer_pb.SubscribeMetadataResponse{
			{Directory: "/dir", TsNs: lastEvent, EventNotification: &filer_pb.EventNotification{
				NewEntry: &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{}},
			}},
			{TsNs: marker, EventNotification: &filer_pb.EventNotification{}},
		},
	}
	wfs.option.FilerAddresses = []pb.ServerAddress{listenFiler(t, fake)}
	wfs.followMetadataUpdates(time.Unix(0, lastEvent-1), &meta_cache.MetadataFollower{
		PathPrefixToWatch: "/etc/seaweedfs/",
		ProcessEventFn:    func(*filer_pb.SubscribeMetadataResponse) error { return nil },
	})
	t.Cleanup(func() {
		wfs.stopMetadataFollow()
		wfs.metaCache.Shutdown()
	})

	// The reconnect after the break shows the stream took the marker.
	select {
	case since := <-fake.resumedAt:
		if since != marker {
			t.Fatalf("the stream resumed from %d, want the marker's %d", since, marker)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the follow never resubscribed after the break")
	}

	if err := wfs.PauseMetadataFollow(); err != nil {
		t.Fatalf("pause the follow: %v", err)
	}
	resumeTsNs, blockers := wfs.settleMetadataEvents()
	if err := blockers.err(); err != nil {
		t.Fatalf("settle: %v", err)
	}
	if resumeTsNs != marker {
		t.Fatalf("a successor resumes from %v, want the marker's %v", time.Unix(0, resumeTsNs).UTC(), time.Unix(0, marker).UTC())
	}
}

// positionFiler tells with a lookup how far its reads go.
type positionFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	logTsNs int64
}

func (f *positionFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: req.Name, IsDirectory: true}, LogTsNs: f.logTsNs}, nil
}

// The clock of the mount can be ahead of the filer's, and the filer can be
// behind the other ones. The changes that the first reads do not show yet then
// have an earlier time than it is here, and the mount would never get them.
func TestSubscriptionStartsWhereTheReadsOfTheFilerEnd(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	position := time.Now().Add(-time.Hour).UnixNano()
	startFakeFiler(t, wfs, &positionFiler{logTsNs: position})
	if got, _ := wfs.metadataFollowStart(); got.UnixNano() != position {
		t.Fatalf("the subscription starts at %v, want the position of the filer %v", got, time.Unix(0, position))
	}
	if got := wfs.metaCache.SubscribedTsNs(); got != position {
		t.Fatalf("the position handed over before the first event is %v, want %v", time.Unix(0, got), time.Unix(0, position))
	}
}

// Without a position, of an older filer or one that reads from replicas, the
// time here has to do.
func TestSubscriptionStartsNowWithoutAPosition(t *testing.T) {
	for name, filer := range map[string]filer_pb.SeaweedFilerServer{
		"no position":  &positionFiler{},
		"a failed one": &filer_pb.UnimplementedSeaweedFilerServer{},
	} {
		t.Run(name, func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			startFakeFiler(t, wfs, filer)
			before := time.Now()
			if got, _ := wfs.metadataFollowStart(); got.Before(before) || got.After(time.Now()) {
				t.Fatalf("the subscription starts at %v, want now, %v", got, before)
			}
		})
	}
}
