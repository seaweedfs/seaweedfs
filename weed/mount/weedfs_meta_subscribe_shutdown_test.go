package mount

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// subscriberChildEnv marks the child process that reproduces the mount
// aborting, so the parent can read its exit code.
const subscriberChildEnv = "SEAWEEDFS_MOUNT_SUBSCRIBER_CHILD"

// eventFilerServer serves one metadata subscriber and hands it events when the
// test asks, so an event can be delivered at a chosen moment — after the
// metadata cache closed, which is what unmount does to the subscriber.
type eventFilerServer struct {
	filer_pb.UnimplementedSeaweedFilerServer

	subscribed chan struct{}
	once       sync.Once

	mu     sync.Mutex
	events []*filer_pb.SubscribeMetadataResponse
	wake   chan struct{}
}

func (s *eventFilerServer) SubscribeMetadata(req *filer_pb.SubscribeMetadataRequest, stream filer_pb.SeaweedFiler_SubscribeMetadataServer) error {
	s.once.Do(func() { close(s.subscribed) })
	for {
		s.mu.Lock()
		pending := s.events
		s.events = nil
		s.mu.Unlock()
		for _, event := range pending {
			if err := stream.Send(event); err != nil {
				return err
			}
		}
		select {
		case <-s.wake:
		case <-stream.Context().Done():
			return stream.Context().Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// push queues an event for the subscriber and wakes its send loop.
func (s *eventFilerServer) push(event *filer_pb.SubscribeMetadataResponse) {
	s.mu.Lock()
	s.events = append(s.events, event)
	s.mu.Unlock()
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// newMetaSubscriberMount is the smallest WFS that can follow metadata: a real
// meta cache over a temp dir, and a filer that only answers subscriptions.
func newMetaSubscriberMount(t *testing.T) (*WFS, *eventFilerServer) {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	grpcAddr := listener.Addr().(*net.TCPAddr)
	testServer := &eventFilerServer{
		subscribed: make(chan struct{}),
		wake:       make(chan struct{}, 1),
	}
	server := pb.NewGrpcServer()
	filer_pb.RegisterSeaweedFilerServer(server, testServer)
	go server.Serve(listener)
	t.Cleanup(server.Stop)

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
			ChunkSizeLimit:    1024,
			ConcurrentReaders: 1,
			// filerProxy: LookupFn needs no cached volume client, which this
			// minimal WFS does not have.
			VolumeServerAccess: "filerProxy",
			FilerMountRootPath: "/",
			CacheDirForRead:    filepath.Join(t.TempDir(), "read"),
			CacheDirForWrite:   filepath.Join(t.TempDir(), "write"),
			FilerAddresses: []pb.ServerAddress{
				pb.NewServerAddress("127.0.0.1", grpcAddr.Port, grpcAddr.Port),
			},
			GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		},
	}
	wfs.option.setupUniqueCacheDirectory()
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
	return wfs, testServer
}

func createdEvent(name string) *filer_pb.SubscribeMetadataResponse {
	return &filer_pb.SubscribeMetadataResponse{
		Directory: "/dir",
		TsNs:      time.Now().UnixNano(),
		EventNotification: &filer_pb.EventNotification{
			NewEntry: &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{FileSize: 7}},
		},
	}
}

// TestMountMetaSubscriberEndsWhenMetaCacheCloses: a metadata event that
// arrives after the metadata cache was closed must not reach glog.Fatalf and
// abort the mount with a goroutine dump. glog.Fatalf cannot be intercepted from another package (glog's
// logExitFunc is unexported), so the child runs in its own process and the
// parent reads the exit code: 255 is glog's fatal exit.
func TestMountMetaSubscriberEndsWhenMetaCacheCloses(t *testing.T) {
	if os.Getenv(subscriberChildEnv) == "1" {
		runMetaSubscriberAfterClose(t)
		return
	}

	cmd := exec.Command(os.Args[0],
		"-test.run=TestMountMetaSubscriberEndsWhenMetaCacheCloses$",
		"-test.timeout=120s",
		"-test.v",
	)
	cmd.Env = append(os.Environ(), subscriberChildEnv+"=1")
	out, err := cmd.CombinedOutput()
	if err == nil {
		return
	}
	if ee, ok := err.(*exec.ExitError); ok && ee.ExitCode() == 255 {
		t.Fatalf("the mount aborted instead of stopping: a metadata event after"+
			" metaCache.Shutdown() reached glog.Fatalf (exit 255).\n%s", headLines(string(out), 40))
	}
	t.Fatalf("child test failed: %v\n%s", err, headLines(string(out), 40))
}

func runMetaSubscriberAfterClose(t *testing.T) {
	wfs, filer := newMetaSubscriberMount(t)

	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		// nil lookupFn: the filer streams decoded events, so the apply path is
		// reached without any volume server.
		meta_cache.SubscribeMetaEvents(context.Background(), wfs.metaCache, wfs.signature, wfs, nil, "/", 0, false, nil, nil)
	}()

	select {
	case <-filer.subscribed:
	case <-time.After(15 * time.Second):
		t.Fatal("the mount never subscribed to the filer")
	}

	// What unmount does today: close the cache while the subscriber runs.
	wfs.metaCache.Shutdown()
	filer.push(createdEvent("file"))

	select {
	case <-stopped:
	case <-time.After(20 * time.Second):
		t.Fatal("the metadata subscriber neither stopped nor ended after the cache closed")
	}
}

// TestMountStopsMetadataSubscriberOnUnmount checks the other half of the fix:
// unmount has to end the goroutine that writes into the cache it is about to
// close, instead of only surviving the events that land after it. Runs in a
// child process so a glog.Fatalf in the mount shows up as exit 255.
func TestMountStopsMetadataSubscriberOnUnmount(t *testing.T) {
	if os.Getenv(subscriberChildEnv) == "1" {
		runStopSubscriberOnUnmount(t)
		return
	}

	cmd := exec.Command(os.Args[0],
		"-test.run=TestMountStopsMetadataSubscriberOnUnmount$",
		"-test.timeout=120s",
		"-test.v",
	)
	cmd.Env = append(os.Environ(), subscriberChildEnv+"=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok && ee.ExitCode() == 255 {
			t.Fatalf("the mount aborted during unmount instead of stopping the subscriber (exit 255).\n%s",
				headLines(string(out), 40))
		}
		t.Fatalf("child test failed: %v\n%s", err, headLines(string(out), 40))
	}
}

func runStopSubscriberOnUnmount(t *testing.T) {
	wfs, filer := newMetaSubscriberMount(t)
	// The real mount always hands the follow a filer.conf follower
	// (subscribeFilerConfEvents returns nil only on its error path, which ends
	// StartBackgroundTasks). Watch a path this test never writes to.
	wfs.followMetadataUpdates(time.Now(), &meta_cache.MetadataFollower{
		PathPrefixToWatch: "/etc/seaweedfs/filer.conf",
		ProcessEventFn:    func(*filer_pb.SubscribeMetadataResponse) error { return nil },
	})

	select {
	case <-filer.subscribed:
	case <-time.After(15 * time.Second):
		t.Fatal("the mount never subscribed to the filer")
	}

	wfs.stopMetadataFollow()

	if stack := metadataSubscriberStack(); stack != "" {
		t.Fatalf("the metadata subscriber is still running after stopMetadataFollow:\n%s", headLines(stack, 20))
	}

	// What the unmount does next. With the follow joined there is no reader
	// left, so this event cannot reach the apply path at all.
	wfs.metaCache.Shutdown()
	filer.push(createdEvent("late"))
	time.Sleep(500 * time.Millisecond)
}

// metadataSubscriberStack returns any running goroutine still inside the
// metadata follow, or empty text when there is none.
func metadataSubscriberStack() string {
	buf := make([]byte, 1<<16)
	n := runtime.Stack(buf, true)
	var current []string
	for _, block := range strings.Split(string(buf[:n]), "\n\n") {
		if strings.Contains(block, "meta_cache.SubscribeMetaEvents") {
			current = append(current, block)
		}
	}
	return strings.Join(current, "\n\n")
}

func headLines(s string, n int) string {
	lines := strings.Split(s, "\n")
	if len(lines) <= n {
		return strings.Join(lines, "\n")
	}
	return fmt.Sprintf("%s\n... (%d more lines)", strings.Join(lines[:n], "\n"), len(lines)-n)
}

// TestMountMetaFollowCancelIsAStop not a failure: cancelling the follow context
// must end the subscription without going through the retry path. onRetry wipes
// every cached listing on the assumption that events were missed, so treating a
// deliberate stop as a gap would throw away the whole cache on each unmount.
func TestMountMetaFollowCancelIsAStop(t *testing.T) {
	wfs, filer := newMetaSubscriberMount(t)

	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	joined := make(chan struct{})
	var retries atomic.Int32
	go func() {
		defer close(joined)
		stopped <- meta_cache.SubscribeMetaEvents(ctx, wfs.metaCache, wfs.signature, wfs, nil, "/", 0, false, nil,
			func(int64, error) { retries.Add(1) })
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-joined:
			wfs.metaCache.Shutdown()
		case <-time.After(10 * time.Second):
		}
	})

	select {
	case <-filer.subscribed:
	case <-time.After(15 * time.Second):
		t.Fatal("the mount never subscribed to the filer")
	}

	cancel()

	select {
	case err := <-stopped:
		if err != nil && !errors.Is(err, pb.ErrStopFollowing) && !errors.Is(err, context.Canceled) {
			t.Fatalf("the follow ended with an unexpected error: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("cancelling the follow context did not end the subscription")
	}

	if got := retries.Load(); got != 0 {
		t.Fatalf("a cancelled follow went through the retry path %d times; a cancel is a stop, not a gap", got)
	}
}

// TestMountClearCacheDirStopsTheFollowFirst drives the production unmount entry
// point, so the ordering it guards cannot rot: if stopMetadataFollow is dropped
// from ClearCacheDir, the subscriber is still running when ClearCacheDir
// returns. The late event after that must not abort the mount either.
func TestMountClearCacheDirStopsTheFollowFirst(t *testing.T) {
	if os.Getenv(subscriberChildEnv) == "1" {
		runClearCacheDirOrdering(t)
		return
	}

	cmd := exec.Command(os.Args[0],
		"-test.run=TestMountClearCacheDirStopsTheFollowFirst$",
		"-test.timeout=120s",
		"-test.v",
	)
	cmd.Env = append(os.Environ(), subscriberChildEnv+"=1")
	out, err := cmd.CombinedOutput()
	if err == nil && !strings.Contains(string(out), "--- PASS: TestMountClearCacheDirStopsTheFollowFirst") {
		t.Fatalf("the child ran no test, so its exit code proved nothing:\n%s", headLines(string(out), 30))
	}
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok && ee.ExitCode() == 255 {
			t.Fatalf("the mount aborted during ClearCacheDir instead of stopping the follow first (exit 255).\n%s",
				headLines(string(out), 40))
		}
		t.Fatalf("child test failed: %v\n%s", err, headLines(string(out), 40))
	}
}

func runClearCacheDirOrdering(t *testing.T) {
	wfs, filer := newMetaSubscriberMount(t)
	wfs.followMetadataUpdates(time.Now(), &meta_cache.MetadataFollower{
		PathPrefixToWatch: "/etc/seaweedfs/filer.conf",
		ProcessEventFn:    func(*filer_pb.SubscribeMetadataResponse) error { return nil },
	})

	select {
	case <-filer.subscribed:
	case <-time.After(15 * time.Second):
		t.Fatal("the mount never subscribed to the filer")
	}

	wfs.ClearCacheDir()
	if stack := metadataSubscriberStack(); stack != "" {
		t.Fatalf("ClearCacheDir left the metadata subscriber running against a closed cache:\n%s", headLines(stack, 20))
	}

	filer.push(createdEvent("late"))
	time.Sleep(500 * time.Millisecond)
}
