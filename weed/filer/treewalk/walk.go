// Package treewalk walks a filer directory tree a page at a time, and adds up
// such a walk with the metadata events that arrive while it runs, so that the
// walk and the events add up to the tree as of one log position.
package treewalk

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// Page is one page of a directory listing.
type Page struct {
	Dir   util.FullPath
	Depth int // levels below the directory the walk started at
	// After is the name the page was listed after, "" for the first page. The
	// page covers the names after it up to its last entry's name, or up to the
	// end of the directory when Last is set.
	After   string
	Entries []*filer_pb.Entry
	Last    bool
	// Snapshot is the log position the filer said the page is complete
	// through: every change logged at or before it shows in the page. It is 0
	// when the filer did not say.
	Snapshot int64
	// Start is when the page was asked for and End when its stream ended, on
	// this process's clock.
	Start, End time.Time
}

// Visitor is told about a walk as it goes. Its methods are called from
// several goroutines at once.
type Visitor interface {
	// Started is called before the first page of dir is listed.
	Started(dir util.FullPath, depth int)
	// Listing is called before each page is asked for. It can hold the walk
	// back by not returning yet, and stop the listing of dir with an error.
	// It returns once ctx ends.
	Listing(ctx context.Context, dir util.FullPath) error
	// Listed is called with each page once its stream is done. It returns the
	// subdirectories among the page's entries to walk.
	Listed(page *Page) (subDirs []string)
	// Done is called once dir, and every directory below it the walk went
	// into, is listed. err is what ended the listing of dir early, if anything.
	Done(dir util.FullPath, depth int, err error)
}

// Walker lists a directory tree depth first, up to Concurrency directories at
// a time. A subdirectory gets a goroutine of its own while the concurrency
// allows one and is walked in place otherwise. Each directory is listed a page
// at a time, and the walks of a page's subdirectories are under way before the
// next page is listed, so memory grows with the depth of the tree and the
// concurrency, not with the number or the width of its directories.
type Walker struct {
	Client      filer_pb.FilerClient
	Concurrency int
	PageSize    uint32
}

type walk struct {
	*Walker
	visitor Visitor
	// one slot per goroutine walking beside the caller's
	slots chan struct{}
}

// Walk walks dir and everything below it, or with a prefix only the entries
// of dir whose names start with it and what is below them. A directory below
// dir that cannot be listed is reported to the visitor's Done and the walk
// goes on. Walk returns what ended the listing of dir itself, after stopping
// the walks under way.
func (w *Walker) Walk(ctx context.Context, dir util.FullPath, prefix string, visitor Visitor) error {
	if w.PageSize == 0 {
		return fmt.Errorf("walk %s: page size 0", dir)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	walking := &walk{Walker: w, visitor: visitor, slots: make(chan struct{}, max(w.Concurrency, 1)-1)}

	visitor.Started(dir, 0)
	var children sync.WaitGroup
	err := walking.list(ctx, dir, 0, prefix, &children)
	if err != nil {
		// nothing below dir is wanted once its own listing failed
		cancel()
	}
	children.Wait()
	visitor.Done(dir, 0, err)
	return err
}

func (w *walk) walkDir(ctx context.Context, dir util.FullPath, depth int) {
	w.visitor.Started(dir, depth)
	var children sync.WaitGroup
	err := w.list(ctx, dir, depth, "", &children)
	children.Wait()
	w.visitor.Done(dir, depth, err)
}

// pageRetryFor is how long a page that fails with a transient error, as when
// the filer restarts, is asked for again before the listing fails.
const pageRetryFor = time.Minute

// list lists dir a page at a time and starts the walks of the subdirectories
// the visitor picks from each page before listing the next. A page that fails
// is dropped and its error returned.
func (w *walk) list(ctx context.Context, dir util.FullPath, depth int, prefix string, children *sync.WaitGroup) error {
	after := ""
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := w.visitor.Listing(ctx, dir); err != nil {
			return err
		}
		page := &Page{Dir: dir, Depth: depth, After: after, Start: time.Now()}
		err := util.RetryWithBackoff(ctx, "list "+string(dir), pageRetryFor, util.IsTransientError, func() error {
			page.Entries = nil
			return w.Client.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
				var err error
				page.Snapshot, err = filer_pb.DoSeaweedListWithSnapshot(ctx, client, dir, prefix, func(entry *filer_pb.Entry, isLast bool) error {
					page.Entries = append(page.Entries, entry)
					return nil
				}, after, false, w.PageSize, 0)
				return err
			})
		})
		page.End = time.Now()
		if err != nil {
			return err
		}
		page.Last = uint32(len(page.Entries)) < w.PageSize
		subDirs := w.visitor.Listed(page)
		w.walkSubDirs(ctx, dir, subDirs, depth+1, children)
		if page.Last {
			// a walk stopped midway may have left out some of the page's
			// subdirectories
			return ctx.Err()
		}
		// a store that does not move past the cursor would page forever
		last := page.Entries[len(page.Entries)-1].Name
		if last == after {
			return fmt.Errorf("list %s: pagination stuck at %q", dir, after)
		}
		after = last
	}
}

// walkSubDirs walks the named subdirectories of parent, which are depth levels
// below the top, each in a goroutine of its own while a slot is free and in
// place otherwise.
func (w *walk) walkSubDirs(ctx context.Context, parent util.FullPath, names []string, depth int, children *sync.WaitGroup) {
	for _, name := range names {
		if ctx.Err() != nil {
			return
		}
		child := parent.Child(name)
		select {
		case w.slots <- struct{}{}:
			children.Add(1)
			go func() {
				defer children.Done()
				w.walkDir(ctx, child, depth)
				<-w.slots
			}()
		default:
			w.walkDir(ctx, child, depth)
		}
	}
}
