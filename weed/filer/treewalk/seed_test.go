package treewalk

import (
	"context"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer/treewalk/treewalktest"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

type testValue struct {
	size uint64
	dir  bool
}

func testValueOf(entry *filer_pb.Entry) testValue {
	return testValue{size: entry.GetAttributes().GetFileSize(), dir: entry.IsDirectory}
}

func sameValue(a, b *testValue) bool {
	return a == nil && b == nil || a != nil && b != nil && *a == *b
}

// countedTree keeps what Change says of each name, and checks each change
// starts from what it said before.
type countedTree struct {
	t        *testing.T
	entries  map[util.FullPath]*testValue
	mismatch int
}

func newSeedForTest(t *testing.T, client filer_pb.FilerClient, concurrency int, pageSize uint32) (*Seed[testValue], *countedTree) {
	counted := &countedTree{t: t, entries: map[util.FullPath]*testValue{}}
	seed := &Seed[testValue]{
		Client:      client,
		ClientName:  "test",
		Concurrency: concurrency,
		PageSize:    pageSize,
		Value:       testValueOf,
		Change: func(dir util.FullPath, name string, from, to *testValue) {
			path := dir.Child(name)
			if !sameValue(counted.entries[path], from) {
				if counted.mismatch++; counted.mismatch <= 5 {
					t.Errorf("change of %s from %v, but %v was counted", path, from, counted.entries[path])
				}
			}
			if to == nil {
				delete(counted.entries, path)
			} else {
				counted.entries[path] = to
			}
		},
		Margin: 300 * time.Millisecond,
	}
	return seed, counted
}

// compare checks counted holds exactly the entries below root in tree, except
// those below a skipped directory.
func (c *countedTree) compare(tree map[util.FullPath]*filer_pb.Entry, root util.FullPath, skipped util.FullPath) {
	c.t.Helper()
	want := map[util.FullPath]testValue{}
	for path, entry := range tree {
		if !path.IsUnder(root) || root == "/" && path == "/" || skipped != "" && path.IsUnder(skipped) {
			continue
		}
		want[path] = testValueOf(entry)
	}
	errors := 0
	for path, v := range want {
		if got := c.entries[path]; got == nil || *got != v {
			if errors++; errors <= 10 {
				c.t.Errorf("%s: counted %v, the tree has %v", path, got, v)
			}
		}
	}
	for path, got := range c.entries {
		if _, found := want[path]; !found {
			if errors++; errors <= 10 {
				c.t.Errorf("%s: counted %v, not in the tree", path, *got)
			}
		}
	}
	if errors > 10 {
		c.t.Errorf("%d differences in all", errors)
	}
}

// mutate changes the tree at random under /r and /o until stop is closed.
func mutate(f *treewalktest.Filer, rng *rand.Rand, stop <-chan struct{}, done chan<- int) {
	ops := 0
	defer func() { done <- ops }()
	names := []string{"a", "b", "c", "d", "e"}
	for {
		select {
		case <-stop:
			return
		default:
		}
		var dirs, files []util.FullPath
		for path, entry := range f.Entries() {
			if path == "/" {
				continue
			}
			if entry.IsDirectory {
				dirs = append(dirs, path)
			} else {
				files = append(files, path)
			}
		}
		sort.Slice(dirs, func(i, j int) bool { return dirs[i] < dirs[j] })
		sort.Slice(files, func(i, j int) bool { return files[i] < files[j] })
		dir := dirs[rng.Intn(len(dirs))]
		target := dir.Child(names[rng.Intn(len(names))])
		existing := f.Entry(target)
		switch op := rng.Intn(10); {
		case op < 4:
			if existing == nil || !existing.IsDirectory {
				f.Put(target, uint64(rng.Intn(1000)+1), rng.Intn(3))
			}
		case op < 5:
			if len(files) > 0 {
				f.Remove(files[rng.Intn(len(files))])
			}
		case op < 6:
			if existing == nil && len(strings.Split(string(target), "/")) <= 5 {
				f.Mkdir(target)
			}
		case op < 7:
			if victim := dirs[rng.Intn(len(dirs))]; victim != "/r" && victim != "/o" {
				f.Remove(victim)
			}
		default:
			var source util.FullPath
			if rng.Intn(2) == 0 && len(files) > 0 {
				source = files[rng.Intn(len(files))]
			} else {
				source = dirs[rng.Intn(len(dirs))]
			}
			sourceEntry := f.Entry(source)
			if source == "/r" || source == "/o" || target == source || target.IsUnder(source) || sourceEntry == nil {
				continue
			}
			if existing != nil && (existing.IsDirectory || sourceEntry.IsDirectory) {
				continue
			}
			f.Rename(source, target)
		}
		ops++
		time.Sleep(time.Duration(rng.Intn(1500)) * time.Microsecond)
	}
}

func buildTree(f *treewalktest.Filer, rng *rand.Rand) {
	f.Mkdir("/r")
	f.Mkdir("/o")
	stop := make(chan struct{})
	done := make(chan int, 1)
	go mutate(f, rng, stop, done)
	time.Sleep(150 * time.Millisecond)
	close(stop)
	<-done
}

// TestSeedAddsUpToTheTreeAtItsPosition walks trees that change throughout the
// walk, in pages of a few names, with listings that see changes land midway
// and renames that move entries long before they log them, and checks that
// what the seed counts is the tree as of the position it returns, name by
// name.
func TestSeedAddsUpToTheTreeAtItsPosition(t *testing.T) {
	for round := 0; round < 12; round++ {
		t.Run(fmt.Sprintf("round%d", round), func(t *testing.T) {
			rng := rand.New(rand.NewSource(int64(round)))
			f := treewalktest.NewFiler()
			buildTree(f, rng)
			var pauseLock sync.Mutex
			pauseRng := rand.New(rand.NewSource(int64(round) + 100))
			f.Pause = func() {
				pauseLock.Lock()
				d := time.Duration(pauseRng.Intn(1000)) * time.Microsecond
				pauseLock.Unlock()
				time.Sleep(d)
			}
			client := treewalktest.Serve(t, f)

			concurrency := 1 + round%3
			pageSize := uint32(1 + round%4)
			seed, counted := newSeedForTest(t, client, concurrency, pageSize)
			stop := make(chan struct{})
			mutated := make(chan int, 1)
			go mutate(f, rng, stop, mutated)
			atNs, err := seed.Run(context.Background(), "/r")
			close(stop)
			ops := <-mutated
			if err != nil {
				t.Fatalf("seed: %v", err)
			}
			if ops < 20 {
				t.Fatalf("only %d changes during the seed", ops)
			}
			counted.compare(f.At(atNs), "/r", "")
			if counted.mismatch > 0 {
				t.Errorf("%d changes did not start from what was counted", counted.mismatch)
			}
		})
	}
}

func TestSeedOfAQuietTreeCountsTheListing(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	f := treewalktest.NewFiler()
	buildTree(f, rng)
	client := treewalktest.Serve(t, f)
	seed, counted := newSeedForTest(t, client, 2, 2)
	var mu sync.Mutex
	started, done := map[util.FullPath]int{}, map[util.FullPath]int{}
	seed.Started = func(dir util.FullPath, depth int) {
		mu.Lock()
		defer mu.Unlock()
		started[dir]++
	}
	seed.Done = func(dir util.FullPath, depth int) {
		mu.Lock()
		defer mu.Unlock()
		if started[dir] != 1 {
			t.Errorf("%s done before it started", dir)
		}
		done[dir]++
	}
	atNs, err := seed.Run(context.Background(), "/r")
	if err != nil {
		t.Fatalf("seed: %v", err)
	}
	tree := f.At(atNs)
	counted.compare(tree, "/r", "")
	for path, entry := range tree {
		if entry.IsDirectory && (path == "/r" || path.IsUnder("/r")) && (started[path] != 1 || done[path] != 1) {
			t.Errorf("%s: started %d times, done %d times", path, started[path], done[path])
		}
	}
}

func TestSeedLeavesOutASkippedDirectory(t *testing.T) {
	rng := rand.New(rand.NewSource(11))
	f := treewalktest.NewFiler()
	buildTree(f, rng)
	f.Mkdir("/r/skip")
	f.Put("/r/skip/file", 10, 1)
	client := treewalktest.Serve(t, f)
	seed, counted := newSeedForTest(t, client, 2, 2)
	seed.Skip = func(dir util.FullPath) bool { return dir == "/r/skip" || dir.IsUnder("/r/skip") }
	stop := make(chan struct{})
	mutated := make(chan int, 1)
	go func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				mutated <- i
				return
			default:
			}
			f.Put(util.FullPath(fmt.Sprintf("/r/skip/f%d", i%7)), uint64(i), 1)
			time.Sleep(time.Millisecond)
		}
	}()
	atNs, err := seed.Run(context.Background(), "/r")
	close(stop)
	<-mutated
	if err != nil {
		t.Fatalf("seed: %v", err)
	}
	counted.compare(f.At(atNs), "/r", "/r/skip")
	if counted.entries["/r/skip"] == nil {
		t.Errorf("the skipped directory itself is not counted")
	}
}

// TestSeedWaitsForThePageAnEventMayShowIn changes a file a page already
// listed while the page is still being listed, and holds the page until the
// event has had time to arrive. The event must wait for the page, which shows
// the file as it was, and then replace it.
func TestSeedWaitsForThePageAnEventMayShowIn(t *testing.T) {
	f := treewalktest.NewFiler()
	f.Mkdir("/r")
	f.Put("/r/a", 1, 1)
	f.Put("/r/b", 2, 1)
	// the seed lists /r once for its starting snapshot before the walk does
	var listings atomic.Int32
	f.BeforeList = func(dir string) {
		if dir == "/r" {
			listings.Add(1)
		}
	}
	f.Listed = func(dir, name string) {
		if dir == "/r" && name == "a" && listings.Load() == 2 {
			f.Put("/r/a", 100, 1)
			time.Sleep(100 * time.Millisecond)
		}
	}
	client := treewalktest.Serve(t, f)
	seed, counted := newSeedForTest(t, client, 1, 10)
	atNs, err := seed.Run(context.Background(), "/r")
	if err != nil {
		t.Fatalf("seed: %v", err)
	}
	counted.compare(f.At(atNs), "/r", "")
}

// TestSeedLeavesOutADirectoryRenamedAwayBeforeItsParentWasListed moves a
// directory out of the tree after its parent's listing took its snapshot and
// before the listing reads it, and logs the move only afterwards. Nothing of
// the directory was counted, so none of its events may change the count.
func TestSeedLeavesOutADirectoryRenamedAwayBeforeItsParentWasListed(t *testing.T) {
	f := treewalktest.NewFiler()
	f.Mkdir("/r")
	f.Mkdir("/o")
	f.Mkdir("/r/p")
	f.Mkdir("/r/p/x")
	f.Put("/r/p/x/f1", 10, 1)
	f.Put("/r/p/x/f2", 20, 1)
	f.Put("/r/p/keep", 5, 1)
	var logMove func()
	f.BeforeList = func(dir string) {
		if dir == "/r/p" && logMove == nil {
			logMove = f.MoveQuietly("/r/p/x", "/o/x")
		}
	}
	f.Listed = func(dir, name string) {
		if dir == "/r/p" && name == "keep" && logMove != nil {
			logMove()
		}
	}
	client := treewalktest.Serve(t, f)
	seed, counted := newSeedForTest(t, client, 1, 10)
	atNs, err := seed.Run(context.Background(), "/r")
	if err != nil {
		t.Fatalf("seed: %v", err)
	}
	counted.compare(f.At(atNs), "/r", "")
	if counted.mismatch > 0 {
		t.Errorf("%d changes did not start from what was counted", counted.mismatch)
	}
}

// TestSeedRecognizesAMoveListedBeforeItsEvents moves a directory into the tree
// before the walk lists its new parent, and logs the move a while after that
// listing ended. The listing already counted what the events report.
func TestSeedRecognizesAMoveListedBeforeItsEvents(t *testing.T) {
	f := treewalktest.NewFiler()
	f.Mkdir("/r")
	f.Mkdir("/o")
	f.Mkdir("/r/q")
	f.Mkdir("/o/y")
	f.Put("/o/y/f1", 10, 1)
	f.Put("/o/y/f2", 20, 1)
	var logMove func()
	f.BeforeList = func(dir string) {
		if dir == "/r/q" && logMove == nil {
			logMove = f.MoveQuietly("/o/y", "/r/q/y")
		}
	}
	var once sync.Once
	f.Listed = func(dir, name string) {
		if dir == "/r/q/y" && name == "f2" {
			once.Do(func() {
				go func() {
					time.Sleep(100 * time.Millisecond)
					logMove()
				}()
			})
		}
	}
	client := treewalktest.Serve(t, f)
	seed, counted := newSeedForTest(t, client, 1, 10)
	atNs, err := seed.Run(context.Background(), "/r")
	if err != nil {
		t.Fatalf("seed: %v", err)
	}
	counted.compare(f.At(atNs), "/r", "")
	if counted.mismatch > 0 {
		t.Errorf("%d changes did not start from what was counted", counted.mismatch)
	}
}
