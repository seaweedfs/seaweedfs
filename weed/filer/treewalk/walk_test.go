package treewalk

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer/treewalk/treewalktest"
	"github.com/seaweedfs/seaweedfs/weed/util"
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
