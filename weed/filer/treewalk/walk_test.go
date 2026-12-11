package treewalk

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer/treewalk/treewalktest"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// recordingVisitor keeps what a walk told it, and walks every subdirectory.
type recordingVisitor struct {
	mu      sync.Mutex
	pages   []string
	started map[util.FullPath]int
	done    map[util.FullPath]int
	failed  map[util.FullPath]error
	// directories a page lists, which must be done before their parent is
	order []util.FullPath
}

func newRecordingVisitor() *recordingVisitor {
	return &recordingVisitor{started: map[util.FullPath]int{}, done: map[util.FullPath]int{}, failed: map[util.FullPath]error{}}
}

func (v *recordingVisitor) Started(dir util.FullPath, depth int) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.started[dir]++
}

func (v *recordingVisitor) Listing(context.Context, util.FullPath) error { return nil }

func (v *recordingVisitor) Listed(page *Page) []string {
	v.mu.Lock()
	defer v.mu.Unlock()
	var names, subDirs []string
	for _, entry := range page.Entries {
		names = append(names, entry.Name)
		if entry.IsDirectory {
			subDirs = append(subDirs, entry.Name)
		}
	}
	if page.Snapshot == 0 || page.End.Before(page.Start) {
		v.failed[page.Dir] = fmt.Errorf("page after %q: snapshot %d, %s to %s", page.After, page.Snapshot, page.Start, page.End)
	}
	v.pages = append(v.pages, fmt.Sprintf("%s@%d after %q: %s last=%v", page.Dir, page.Depth, page.After, strings.Join(names, ","), page.Last))
	return subDirs
}

func (v *recordingVisitor) Done(dir util.FullPath, depth int, err error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.done[dir]++
	v.order = append(v.order, dir)
	if err != nil {
		v.failed[dir] = err
	}
}

func TestWalkerListsEachDirectoryAPageAtATime(t *testing.T) {
	f := treewalktest.NewFiler()
	f.Put("/top/a/x", 1, 1)
	f.Put("/top/a/y", 1, 1)
	f.Put("/top/b/z", 1, 1)
	f.Put("/top/c", 1, 1)
	f.Mkdir("/top/d")
	client := treewalktest.Serve(t, f)

	v := newRecordingVisitor()
	walker := &Walker{Client: client, Concurrency: 1, PageSize: 2}
	if err := walker.Walk(context.Background(), "/top", "", v); err != nil {
		t.Fatalf("walk: %v", err)
	}
	want := []string{
		`/top@0 after "": a,b last=false`,
		`/top/a@1 after "": x,y last=false`,
		`/top/a@1 after "y": ` + ` last=true`,
		`/top/b@1 after "": z last=true`,
		`/top@0 after "b": c,d last=false`,
		`/top/d@1 after "": ` + ` last=true`,
		`/top@0 after "d": ` + ` last=true`,
	}
	if got := strings.Join(v.pages, "\n"); got != strings.Join(want, "\n") {
		t.Errorf("pages:\n%s\nwant\n%s", got, strings.Join(want, "\n"))
	}
	for _, dir := range []util.FullPath{"/top", "/top/a", "/top/b", "/top/d"} {
		if v.started[dir] != 1 || v.done[dir] != 1 {
			t.Errorf("%s started %d times and done %d times", dir, v.started[dir], v.done[dir])
		}
	}
	if v.order[len(v.order)-1] != "/top" {
		t.Errorf("the top is done before what is below it: %v", v.order)
	}
	for dir, err := range v.failed {
		t.Errorf("%s: %v", dir, err)
	}
}

// countingVisitor counts the page requests out at once.
type countingVisitor struct {
	*recordingVisitor
	mu       sync.Mutex
	out      int
	most     int
	requests int
}

func (v *countingVisitor) Listing(context.Context, util.FullPath) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.out++
	v.requests++
	v.most = max(v.most, v.out)
	return nil
}

func (v *countingVisitor) Listed(page *Page) []string {
	v.mu.Lock()
	v.out--
	v.mu.Unlock()
	return v.recordingVisitor.Listed(page)
}

func TestWalkerListsUpToConcurrencyDirectoriesAtOnce(t *testing.T) {
	f := treewalktest.NewFiler()
	for i := 0; i < 20; i++ {
		f.Put(util.FullPath(fmt.Sprintf("/top/d%02d/e/f", i)), 1, 1)
	}
	f.Pause = func() { time.Sleep(time.Millisecond) }
	client := treewalktest.Serve(t, f)
	for _, concurrency := range []int{1, 4} {
		v := &countingVisitor{recordingVisitor: newRecordingVisitor()}
		walker := &Walker{Client: client, Concurrency: concurrency, PageSize: 100}
		if err := walker.Walk(context.Background(), "/top", "", v); err != nil {
			t.Fatalf("walk: %v", err)
		}
		if len(v.done) != 41 {
			t.Errorf("concurrency %d: walked %d directories", concurrency, len(v.done))
		}
		if v.most > concurrency || concurrency > 1 && v.most < 2 {
			t.Errorf("concurrency %d: %d listings out at once", concurrency, v.most)
		}
	}
}

// cancelingVisitor cancels the walk as the last page of its top directory
// is listed.
type cancelingVisitor struct {
	*recordingVisitor
	cancel context.CancelFunc
}

func (v *cancelingVisitor) Listed(page *Page) []string {
	subDirs := v.recordingVisitor.Listed(page)
	if page.Depth == 0 && page.Last {
		v.cancel()
	}
	return subDirs
}

func TestWalkerFailsAWalkStoppedOnTheLastPage(t *testing.T) {
	f := treewalktest.NewFiler()
	f.Put("/top/a/f", 1, 1)
	f.Put("/top/b/f", 1, 1)
	client := treewalktest.Serve(t, f)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	v := &cancelingVisitor{recordingVisitor: newRecordingVisitor(), cancel: cancel}
	walker := &Walker{Client: client, Concurrency: 1, PageSize: 100}
	if err := walker.Walk(ctx, "/top", "", v); err == nil {
		t.Errorf("a walk stopped before its subdirectories succeeded")
	}
}

// flakyClient breaks the first listing of each page it names with the code
// given, once the page handed its first entry on, the way a filer that
// restarts mid-stream does.
type flakyClient struct {
	*treewalktest.Client
	mu      sync.Mutex
	failing map[string]codes.Code
	broke   []string
}

func (c *flakyClient) WithFilerClient(streaming bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return c.Client.WithFilerClient(streaming, func(client filer_pb.SeaweedFilerClient) error {
		return fn(&flakyFilerClient{SeaweedFilerClient: client, c: c})
	})
}

type flakyFilerClient struct {
	filer_pb.SeaweedFilerClient
	c *flakyClient
}

func (f *flakyFilerClient) ListEntries(ctx context.Context, req *filer_pb.ListEntriesRequest, opts ...grpc.CallOption) (filer_pb.SeaweedFiler_ListEntriesClient, error) {
	stream, err := f.SeaweedFilerClient.ListEntries(ctx, req, opts...)
	if err != nil {
		return nil, err
	}
	page := fmt.Sprintf("%s after %q", req.Directory, req.StartFromFileName)
	f.c.mu.Lock()
	defer f.c.mu.Unlock()
	code, failing := f.c.failing[page]
	if !failing {
		return stream, nil
	}
	delete(f.c.failing, page)
	f.c.broke = append(f.c.broke, page)
	return &brokenStream{SeaweedFiler_ListEntriesClient: stream, code: code}, nil
}

// brokenStream fails once two entries are read: the lister hands an entry on
// when the next one arrives.
type brokenStream struct {
	filer_pb.SeaweedFiler_ListEntriesClient
	code     codes.Code
	received int
}

func (s *brokenStream) Recv() (*filer_pb.ListEntriesResponse, error) {
	if s.received == 2 {
		return nil, status.Error(s.code, "listing broken")
	}
	s.received++
	return s.SeaweedFiler_ListEntriesClient.Recv()
}

func TestWalkerListsAPageAgainAfterATransientFailure(t *testing.T) {
	f := treewalktest.NewFiler()
	f.Put("/top/a/x", 1, 1)
	f.Put("/top/a/y", 1, 1)
	f.Put("/top/b/z", 1, 1)
	f.Put("/top/c", 1, 1)
	f.Mkdir("/top/d")
	client := &flakyClient{Client: treewalktest.Serve(t, f), failing: map[string]codes.Code{
		`/top/a after ""`: codes.Unavailable,
		`/top after "b"`:  codes.Unavailable,
	}}

	v := newRecordingVisitor()
	walker := &Walker{Client: client, Concurrency: 1, PageSize: 2}
	if err := walker.Walk(context.Background(), "/top", "", v); err != nil {
		t.Fatalf("walk: %v", err)
	}
	if len(client.broke) != 2 {
		t.Fatalf("broke %v, want both pages broken once", client.broke)
	}
	want := []string{
		`/top@0 after "": a,b last=false`,
		`/top/a@1 after "": x,y last=false`,
		`/top/a@1 after "y": ` + ` last=true`,
		`/top/b@1 after "": z last=true`,
		`/top@0 after "b": c,d last=false`,
		`/top/d@1 after "": ` + ` last=true`,
		`/top@0 after "d": ` + ` last=true`,
	}
	if got := strings.Join(v.pages, "\n"); got != strings.Join(want, "\n") {
		t.Errorf("pages:\n%s\nwant\n%s", got, strings.Join(want, "\n"))
	}
	for dir, err := range v.failed {
		t.Errorf("%s: %v", dir, err)
	}
}

func TestWalkerDoesNotListAgainAfterAPermanentFailure(t *testing.T) {
	f := treewalktest.NewFiler()
	f.Put("/top/a/x", 1, 1)
	f.Put("/top/a/y", 1, 1)
	client := &flakyClient{Client: treewalktest.Serve(t, f), failing: map[string]codes.Code{
		`/top/a after ""`: codes.PermissionDenied,
	}}

	v := newRecordingVisitor()
	walker := &Walker{Client: client, Concurrency: 1, PageSize: 2}
	if err := walker.Walk(context.Background(), "/top", "", v); err != nil {
		t.Fatalf("walk: %v", err)
	}
	if status.Code(v.failed["/top/a"]) != codes.PermissionDenied {
		t.Errorf("/top/a failed with %v, want the permission error", v.failed["/top/a"])
	}
}
