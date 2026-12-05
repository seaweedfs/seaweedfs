package layout

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
)

// Cleaner is one clean(session)'s removal plan. Tags are read before each
// authoritative HEAD view; only immutable reachability is cached between pages.
// It is used serially, and never survives a cleaning session or process restart.
type Cleaner struct {
	// intent is set only by the persisted delete-intent consumer. Ordinary
	// full-sweep cleaners retain their holder + clean-session authority.
	intent      *ListCursor
	page        uint64 // completed/attempted pages in this finite sweep; not request retries
	tagParallel int
	st          HeadStore
	r           *Reader
	os          ObjectStore
	me          HolderID
	session     string
	roots       []RootName
	rootsRead   bool
	metadata    map[string]bool
	shard       uint64
	chunks      map[ChunkName]bool
}

// NewCleaner starts a per-session remover; Page validates HEAD before every write.
func NewCleaner(st HeadStore, r *Reader, os ObjectStore, me HolderID, session string) *Cleaner {
	return &Cleaner{st: st, r: r, os: os, me: me, session: session, tagParallel: 32}
}

// ResetReachability starts a newly entered clean batch. The finite page ordinal
// remains scheduling state; every safety decision is rebuilt from fresh HEAD.
func (c *Cleaner) ResetReachability() {
	c.roots, c.rootsRead, c.metadata, c.chunks = nil, false, nil, nil
}

// RemovalResult advances through names examined (including live objects), not
// merely deleted names. A failed candidate is left for the next pass to retry.
type RemovalResult struct {
	Names []string
	After string
	More  bool // control timer yielded before all supplied candidates were decided
}

// ListRetirementSkipReason reports opaque work that this binary must preserve.
type ListRetirementSkipReason string

const SkipNewerPendingWork ListRetirementSkipReason = "newer_pending_work"

func (h Head) ListRetirementSkipReason() ListRetirementSkipReason {
	if len(h.Lists) != 0 {
		return SkipNewerPendingWork
	}
	return ""
}

// Page removes unreferenced metadata (RootDir or SegDir) or chunks (PoolDir,
// with shard). Every name is validated before any store effect. Metadata pages
// must be visited roots first, then segments, before chunk pages.
func (c *Cleaner) Page(ctx context.Context, kind string, shard uint64, names []string) (RemovalResult, error) {
	rels := make([]string, 0, len(names))
	for _, name := range names {
		var rel string
		switch kind {
		case RootDir:
			n, err := ParseRootName(name)
			if err != nil {
				return RemovalResult{}, err
			}
			rel = n.Path()
		case SegDir:
			n, err := ParseSegName(name)
			if err != nil {
				return RemovalResult{}, err
			}
			rel = n.Path()
		case PoolDir:
			n, err := ParseChunkName(name)
			if err != nil {
				return RemovalResult{}, err
			}
			if Shard(n.Index) != shard {
				return RemovalResult{}, ErrMalformed
			}
			rel = n.Path()
		case ListDir:
			p, err := (ListRef{Hash: name, Pages: 1}).Path()
			if err != nil {
				return RemovalResult{}, err
			}
			rel = p
		default:
			return RemovalResult{}, ErrMalformed
		}
		rels = append(rels, rel)
	}
	c.page++
	return c.removePlanned(maintenancePage(ctx, c.page), rels, kind, shard)
}

// removePlanned is the single mark/delete writer for all content-named objects:
// tags -> HEAD + holder/clean validation -> reachability -> conditional mark ->
// conditional delete. A reuse after planning or marking defeats the late write.
func (c *Cleaner) removePlanned(ctx context.Context, rels []string, kind string, shard uint64) (out RemovalResult, err error) {
	if c.os == nil || kind != ListDir && c.r == nil {
		return out, errors.New("layout: removal needs a reader and an object store")
	}
	type tag struct {
		meta  ObjectMeta
		found bool
		err   error
	}
	tags := make([]tag, len(rels))
	// Bounded parallel tag reads finish before HEAD is read. Their original order
	// determines the first error, independent of completion order.
	var wg sync.WaitGroup
	var completed atomic.Uint64
	trackProgress := HasMaintenanceProgress(ctx)
	jobs := make(chan int)
	for range min(c.tagParallel, len(rels)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				tags[i].meta, tags[i].found, tags[i].err = c.os.Stat(ctx, rels[i])
				// Each finite-list job is dispatched once. Request retries occur
				// inside Stat; only its final successful return advances this
				// phase. A slow earlier job cannot hide later completed work.
				if trackProgress && tags[i].err == nil {
					ReportMaintenanceStep(ctx, 1, completed.Add(1))
				}
			}
		}()
	}
	for i := range rels {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	for _, t := range tags {
		if t.err != nil {
			return out, t.err
		}
	}
	h, found, err := c.st.ReadHead(ctx)
	if err != nil {
		return out, err
	}
	if !found {
		return out, ErrHeadAbsent
	}
	if c.intent != nil {
		if err := pendingDeleteIntent(h, c.intent); err != nil {
			return out, err
		}
	} else {
		if err := h.holderErr(c.me); err != nil {
			return out, err
		}
		if hasCleanerBatch(ctx) {
			batch := ctx.Value(cleanerBatchKey{}).(cleanerBatch)
			if batch.held {
				if h.Activity != (Activity{Kind: ActClean, Session: c.session}) {
					return out, ErrNoSession
				}
				if h.Gen != batch.base.Gen {
					return out, ErrPrecondition
				}
			} else if h.Activity.Kind != ActIdle {
				return out, ErrBusy
			}
			if h.Gen != batch.base.Gen {
				c.ResetReachability()
			}
		} else if h.Activity != (Activity{Kind: ActClean, Session: c.session}) {
			return out, fmt.Errorf("%w: HEAD has %s(%s), not clean(%s)", ErrNoSession, h.Activity.Kind, h.Activity.Session, c.session)
		}
	}
	roots := HeadRoots(h)
	if !c.rootsRead {
		c.roots = roots
		c.rootsRead = true
	} else {
		// Operators may un-name snapshots during a pass. Keep the initial superset
		// until this session ends, so chunks are not deleted beneath a root that the
		// earlier metadata phase retained. A new root requires a fresh pass/view.
		for _, rn := range roots {
			seen := false
			for _, old := range c.roots {
				if rn == old {
					seen = true
					break
				}
			}
			if !seen {
				return out, ErrPrecondition
			}
		}
	}
	ctx = maintenanceReads(ctx, 2)
	live := map[string]bool{}
	if kind == ListDir {
		// Reserved producer chains are opaque to this binary. Do not retire
		// list metadata while any are present: absence from List is not proof
		// of abandonment. Serving and the existing List consumer continue.
		if h.ListRetirementSkipReason() != "" {
			if len(rels) != 0 {
				out.After = rels[len(rels)-1]
			}
			return out, nil
		}
		r, ok := c.os.(ListPageReader)
		if !ok {
			return out, errors.New("layout: list removal needs a bounded page reader")
		}
		if h.List != nil {
			if err := ReadListChain(ctx, r, h.VolumeID, *h.List, func(ref ListRef, _ ListPage) error {
				p, _ := ref.Path()
				live[p] = true
				return nil
			}); err != nil {
				return out, err
			}
		}
	} else if kind == PoolDir {
		if c.chunks == nil || c.shard != shard {
			c.chunks, err = reachable(ctx, c.r, c.roots, shard)
			c.shard = shard
			if err != nil {
				return out, err
			}
		}
		for n := range c.chunks {
			live[n.Path()] = true
		}
	} else {
		if c.metadata == nil {
			c.metadata = map[string]bool{}
			for _, rn := range c.roots {
				img, e := c.r.Open(ctx, rn)
				if e != nil {
					c.metadata = nil
					return out, e
				}
				c.metadata[rn.Path()] = true
				for _, sn := range img.root.Segments {
					c.metadata[sn.Path()] = true
				}
			}
		}
		live = c.metadata
	}
	report := func(index int) { ReportMaintenanceStep(ctx, 3, uint64(index+1)) }
	err = runCleanerBatch(ctx, h, func(ctx context.Context) error {
		for i, rel := range rels {
			if cleanBatchEnded(ctx) {
				out.More = true
				return nil
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			tag := tags[i]
			if !tag.found || live[rel] {
				out.After = rel
				report(i)
				continue
			}
			if err := c.os.Mark(ctx, rel, tag.meta, c.session); err != nil {
				if errors.Is(err, ErrPrecondition) {
					if c.intent != nil {
						return err
					}
					out.After = rel
					report(i)
					continue
				}
				return fmt.Errorf("layout: mark %s: %w", rel, err)
			}
			if err := c.os.DeleteMarked(ctx, rel, c.session); err != nil {
				if errors.Is(err, ErrPrecondition) {
					if c.intent != nil {
						return err
					}
					out.After = rel
					report(i)
					continue
				}
				return fmt.Errorf("layout: delete %s: %w", rel, err)
			}
			out.Names = append(out.Names, rel)
			out.After = rel
			report(i)
		}
		return nil
	})
	return out, err
}

// RemoveUnreachable is the chunk-only compatibility boundary. A full pass uses
// one Cleaner across its pages so each shard's reachable set is resolved once.
func RemoveUnreachable(ctx context.Context, st HeadStore, r *Reader, os ObjectStore, me HolderID, session string, shard uint64, candidates []ChunkName) ([]ChunkName, error) {
	sorted := append([]ChunkName(nil), candidates...)
	sort.Slice(sorted, func(a, b int) bool { return sorted[a].Index < sorted[b].Index })
	var names []string
	for _, n := range sorted {
		if Shard(n.Index) == shard {
			names = append(names, n.String())
		}
	}
	cleaner := NewCleaner(st, r, os, me, session)
	cleaner.tagParallel = 1 // The chunk-only boundary preserves serial planning.
	res, err := cleaner.Page(ctx, PoolDir, shard, names)
	var removed []ChunkName
	for _, rel := range res.Names {
		for _, n := range sorted {
			if n.Path() == rel {
				removed = append(removed, n)
				break
			}
		}
	}
	return removed, err
}

// reachable returns this volume's chunk names in shard that any root in h
// names. A root or segment that cannot be read is an error: nothing is
// removed on a partial view.
func reachable(ctx context.Context, r *Reader, roots []RootName, shard uint64) (map[ChunkName]bool, error) {
	own, err := r.VolumeID(ctx, r.vol)
	if err != nil {
		return nil, err
	}
	live := map[ChunkName]bool{}
	for _, rn := range roots {
		if err := r.EachRef(ctx, rn, shard, func(_ uint64, ref Ref) bool {
			if ref.OwnerID == own {
				live[ref.Chunk] = true
			}
			return true
		}); err != nil {
			return nil, err
		}
	}
	return live, nil
}
