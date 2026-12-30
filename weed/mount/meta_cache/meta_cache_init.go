package meta_cache

import (
	"context"
	"errors"
	"fmt"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// DirectoryTooLargeError reports a directory the mount refuses to cache
// locally. Its listings read through to the filer instead.
type DirectoryTooLargeError struct {
	Path util.FullPath
}

func (e *DirectoryTooLargeError) Error() string {
	return fmt.Sprintf("directory %s is too large to cache locally", e.Path)
}

// LocalStoreError reports a directory build the local store refused: a write
// to the cache disk failed, typically because the disk is full. The directory
// reads through to the filer, the way an oversized one does, until the store
// takes writes again.
type LocalStoreError struct {
	Path util.FullPath
	Err  error
}

func (e *LocalStoreError) Error() string {
	return fmt.Sprintf("local store cannot cache directory %s: %v", e.Path, e.Err)
}

func (e *LocalStoreError) Unwrap() error {
	return e.Err
}

// ErrDirectoryLeft ends a listing of a directory that the filer no longer has at
// the path; see SetDirLeftFn.
var ErrDirectoryLeft = errors.New("the directory is not there any more")

// Listed is how many entries the filer sent for a listing, and since when the
// oldest of them has been in the directory.
type Listed struct {
	Count int
	since int64 // unix seconds
}

func (l *Listed) Note(entry *filer_pb.Entry) {
	// a move into the directory leaves the time it was created
	since := max(entry.GetAttributes().GetCrtime(), entry.CommitTsNs/int64(time.Second))
	if l.Count == 0 || since < l.since {
		l.since = since
	}
	l.Count++
}

// renameToldWithin is how long the event of a rename can take to come here.
const renameToldWithin = time.Minute

// MayHaveLeft reports whether another client can have renamed the directory before
// the listing ended, with the event still to come. The filer reads a directory in
// pages, each at one moment: after the rename the next one is empty, or has what is
// in a new directory at the name, all of it younger than the rename.
func (l Listed) MayHaveLeft() bool {
	return l.Count == 0 || l.Count >= filer.PaginationSize || time.Since(time.Unix(l.since, 0)) < renameToldWithin
}

// storeRefusalBackoff is how long directories read through after the store
// refused a build before a build is tried again. A build on a full disk lists
// the directory from the filer only to fail at its first write.
var storeRefusalBackoff = 10 * time.Second

var errStoreRefusing = errors.New("it refused a write moments ago")

// noteStoreRefusal starts the backoff after a build the store refused. It logs
// once per backoff, not once per listing.
func (mc *MetaCache) noteStoreRefusal(path util.FullPath, err error) {
	now := time.Now()
	if previous := mc.storeRefusedUntil.Swap(now.Add(storeRefusalBackoff).UnixNano()); previous <= now.UnixNano() {
		glog.Warningf("local store cannot cache %s, listing directories from the filer for %v: %v", path, storeRefusalBackoff, err)
	}
}

// storeRefusal is errStoreRefusing while the backoff after a refused build
// lasts, nil otherwise.
func (mc *MetaCache) storeRefusal() error {
	if time.Now().UnixNano() < mc.storeRefusedUntil.Load() {
		return errStoreRefusing
	}
	return nil
}

// maxCacheableEntries is the directory size above which a build gives up, or 0
// to cache everything.
func EnsureVisited(ctx context.Context, mc *MetaCache, client filer_pb.FilerClient, dirPath util.FullPath, maxCacheableEntries int) error {
	// Collect all uncached paths from target directory up to root
	var uncachedPaths []util.FullPath
	currentPath := dirPath

	for {
		// If this path is cached, all ancestors are also cached
		if mc.isCachedFn(currentPath) {
			break
		}
		if mc.isOversized(currentPath) {
			// The directory itself reads through; an ancestor is stepped over,
			// or it would wedge every listing beneath it forever.
			if currentPath == dirPath {
				return &DirectoryTooLargeError{Path: currentPath}
			}
		} else {
			uncachedPaths = append(uncachedPaths, currentPath)
		}

		// Continue to parent directory
		if currentPath != mc.root {
			parent, _ := currentPath.DirAndName()
			currentPath = util.FullPath(parent)
		} else {
			break
		}
	}

	if len(uncachedPaths) == 0 {
		return nil
	}

	// A build the store refused moments ago would be refused again.
	if err := mc.storeRefusal(); err != nil {
		return &LocalStoreError{Path: dirPath, Err: err}
	}

	// Fetch all uncached directories in parallel with context for cancellation
	// If one fetch fails, cancel the others to avoid unnecessary work
	g, ctx := errgroup.WithContext(ctx)
	for _, p := range uncachedPaths {
		path := p // capture for closure
		g.Go(func() error {
			err := doEnsureVisited(ctx, mc, client, path, maxCacheableEntries)
			// A build discarded by a distrust lists the directory again.
			for attempt := 1; errors.Is(err, ErrDirectoryBuildDiscarded) && attempt < maxDiscardedBuildRetries; attempt++ {
				err = doEnsureVisited(ctx, mc, client, path, maxCacheableEntries)
			}
			var tooLarge *DirectoryTooLargeError
			if errors.As(err, &tooLarge) && path != dirPath {
				// An ancestor found oversized just reads through; failing the
				// group here would cancel the builds of its cacheable
				// descendants, and the caller would treat the refusal as the
				// listed directory's own.
				return nil
			}
			return err
		})
	}
	return g.Wait()
}

// batchInsertSize is the number of entries to accumulate before flushing to LevelDB.
// 100 provides a balance between memory usage (~100 Entry pointers) and write efficiency
// (fewer disk syncs). Larger values reduce I/O overhead but increase memory and latency.
const batchInsertSize = 100

// maxDiscardedBuildRetries bounds how often one visit lists a directory whose
// build a distrust discarded.
const maxDiscardedBuildRetries = 3

const (
	emptyRebuildConfirmations = 2
	emptyRebuildConfirmDelay  = 50 * time.Millisecond
)

func doEnsureVisited(ctx context.Context, mc *MetaCache, client filer_pb.FilerClient, path util.FullPath, maxCacheableEntries int) error {
	// The shared build must not run on the requester's context. A FUSE request
	// that returns — or that the kernel interrupts — cancels that context, and
	// every other requester waiting on the same build would inherit the
	// cancellation. weed/mount/weedfs_dir_read.go only reports EINTR when the
	// *local* context is done, so such a waiter falls through to fuse.EIO and
	// the kernel hands EIO to readdirent: kubelet's applyFSGroup fails and the
	// volume never mounts.
	//
	// Build on a context that keeps the request's values but not its
	// cancellation. Waiters still abandon on their own context below, so a
	// canceled request stops waiting immediately.
	buildCtx := context.WithoutCancel(ctx)

	// Use singleflight to deduplicate concurrent requests for the same path.
	// DoChan so a canceled request stops waiting even when another request
	// owns the in-flight build.
	resultCh := mc.visitGroup.DoChan(string(path), func() (interface{}, error) {
		// Check for cancellation before starting
		if buildCtx.Err() != nil {
			return nil, buildCtx.Err()
		}

		// Double-check if already cached (another goroutine may have completed)
		if mc.isCachedFn(path) {
			return nil, nil
		}

		glog.V(4).Infof("ReadDirAllEntries %s ...", path)

		// Use context.Background() for build lifecycle calls so that
		// errgroup cancellation of ctx doesn't cause enqueueAndWait to
		// return early, which would trigger cleanupBuild while the
		// operation is still queued.
		if err := mc.BeginDirectoryBuild(context.Background(), path); err != nil {
			return nil, fmt.Errorf("begin build %s: %w", path, err)
		}
		cleanupDone := false
		cleanupBuild := func(reason string) {
			if cleanupDone {
				return
			}
			cleanupDone = true
			if deleteErr := mc.deleteFolderChildrenForRebuild(context.Background(), path); deleteErr != nil {
				glog.V(2).Infof("clear %s build %s: %v", reason, path, deleteErr)
			}
			if abortErr := mc.AbortDirectoryBuild(context.Background(), path); abortErr != nil {
				glog.V(2).Infof("abort %s build %s: %v", reason, path, abortErr)
			}
		}
		defer func() {
			if !cleanupDone && buildCtx.Err() != nil {
				cleanupBuild("canceled")
			}
		}()

		// reloadFromFiler wipes the cached children and reloads them from the filer.
		reloadFromFiler := func() (listed Listed, snapshotTsNs int64, sections sectionBoundsCollector, err error) {
			err = util.Retry("ReadDirAllEntries", func() error {
				listed = Listed{}
				sections = sectionBoundsCollector{}
				var batch []*filer.Entry // reset on retry, allow GC of previous entries
				if err := mc.deleteFolderChildrenForRebuild(buildCtx, path); err != nil {
					return &LocalStoreError{Path: path, Err: fmt.Errorf("clear existing entries: %w", err)}
				}
				var listErr error
				snapshotTsNs, listErr = filer_pb.ReadDirAllEntriesWithSnapshot(buildCtx, client, path, "", func(pbEntry *filer_pb.Entry, isLast bool) error {
					entry := filer.FromPbEntry(string(path), pbEntry)
					if !mc.includeSystemEntries && IsHiddenSystemEntry(string(path), entry.Name()) {
						return nil
					}

					if maxCacheableEntries > 0 && listed.Count >= maxCacheableEntries {
						return &DirectoryTooLargeError{Path: path}
					}
					sections.note(entry.Name())
					batch = append(batch, entry)
					listed.Note(pbEntry)

					// flush by size, not isLast: hidden entries can return early
					if len(batch) >= batchInsertSize {
						if err := mc.doBatchInsertEntries(buildCtx, batch); err != nil {
							return &LocalStoreError{Path: path, Err: fmt.Errorf("batch insert: %w", err)}
						}
						batch = make([]*filer.Entry, 0, batchInsertSize)
					}
					return nil
				})
				if listErr != nil {
					return listErr
				}
				if len(batch) > 0 {
					if err := mc.doBatchInsertEntries(buildCtx, batch); err != nil {
						return &LocalStoreError{Path: path, Err: fmt.Errorf("batch insert remaining: %w", err)}
					}
				}
				return nil
			})
			return listed, snapshotTsNs, sections, err
		}

		// noteIfRefused starts the store backoff when a build failed on the
		// store rather than on the filer.
		noteIfRefused := func(err error) {
			var refused *LocalStoreError
			if errors.As(err, &refused) {
				mc.noteStoreRefusal(path, refused.Err)
			}
		}

		listed, snapshotTsNs, sections, fetchErr := reloadFromFiler()
		if fetchErr != nil {
			noteIfRefused(fetchErr)
			var tooLarge *DirectoryTooLargeError
			if errors.As(fetchErr, &tooLarge) {
				// Remember the refusal so the next visit fails fast instead of
				// streaming up to the limit again to rediscover it.
				mc.markOversized(path)
				glog.V(0).Infof("directory %s exceeds %d entries, reading it through instead of caching", path, maxCacheableEntries)
				cleanupBuild("oversized")
				return nil, fetchErr
			}
			cleanupBuild("failed")
			return nil, fmt.Errorf("list %s: %w", path, fetchErr)
		}

		// A transient empty listing would strand a populated directory cached over
		// an empty store; re-read to confirm before trusting it. First re-read is
		// immediate (a clean-EOF stream glitch clears at once), later ones space out.
		// On cancellation the deferred cleanup aborts the build.
		for attempt := 0; listed.Count == 0 && attempt < emptyRebuildConfirmations; attempt++ {
			if buildCtx.Err() != nil {
				return nil, buildCtx.Err()
			}
			if attempt > 0 {
				select {
				case <-time.After(emptyRebuildConfirmDelay):
				case <-buildCtx.Done():
					return nil, buildCtx.Err()
				}
			}
			if listed, snapshotTsNs, sections, fetchErr = reloadFromFiler(); fetchErr != nil {
				noteIfRefused(fetchErr)
				cleanupBuild("failed")
				return nil, fmt.Errorf("confirm empty list %s: %w", path, fetchErr)
			}
			if listed.Count > 0 {
				glog.Warningf("rebuild of %s saw a transient empty listing, recovered %d entries on confirmation", path, listed.Count)
			}
		}

		if listed.MayHaveLeft() && mc.dirLeftFn != nil && mc.dirLeftFn(buildCtx, path) {
			cleanupBuild("left")
			return nil, fmt.Errorf("list %s: %w", path, ErrDirectoryLeft)
		}

		if err := mc.CompleteDirectoryBuild(context.Background(), path, snapshotTsNs, sections.bounds); err != nil {
			cleanupBuild("unreplayed")
			if !errors.Is(err, ErrClosed) && !errors.Is(err, ErrDirectoryBuildDiscarded) {
				// Otherwise completing fails only on writing to the store the
				// events and the lookup answers that waited for the listing.
				err = &LocalStoreError{Path: path, Err: fmt.Errorf("replay buffered events: %w", err)}
				noteIfRefused(err)
			}
			return nil, fmt.Errorf("complete build for %s: %w", path, err)
		}
		cleanupDone = true // Prevent deferred cleanup after successful publish
		return nil, nil
	})
	select {
	case result := <-resultCh:
		return result.Err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func IsHiddenSystemEntry(dir, name string) bool {
	return dir == "/" && (name == "topics" || name == "etc")
}
