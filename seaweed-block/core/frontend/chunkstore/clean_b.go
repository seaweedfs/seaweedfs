package chunkstore

import (
	"context"
	"errors"
	"path"
	"sort"
	"strconv"
	"sync"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

var cleanPage uint32 = 1000

// CleanResult counts names examined/deleted by this bounded pass, all kinds.
type CleanResult struct {
	Shards          int
	Planned         int
	PlannedChunks   int
	PlannedRoots    int
	PlannedSegments int
	Removed         int
	Roots           int
	Segments        int
}

// The cursor is scheduling only: after a timeout a new session re-plans tags
// and validates HEAD; no cached safety decision survives the pass. Completing
// the last shard wraps to roots so earlier/new names are revisited next time.
type cleanCursor struct {
	mu           sync.Mutex
	phase        int // roots, segments, chunks
	shard        string
	after        string
	segmentAfter string
	poolAfter    string
}

func (c *BCatalog) cleaningCursor(v VolumeRef) *cleanCursor {
	c.cleanMu.Lock()
	defer c.cleanMu.Unlock()
	if c.cursors == nil {
		c.cursors = map[VolumeRef]*cleanCursor{}
	}
	cur := c.cursors[v]
	if cur == nil {
		cur = &cleanCursor{}
		c.cursors[v] = cur
	}
	return cur
}

// RemoveUnreachableAll resumes a bounded cleaning. Roots are removed before
// segments, then chunks; interruptions leave only unnamed content behind.
func (c *BCatalog) RemoveUnreachableAll(ctx context.Context, v VolumeRef, me layout.HolderID, session string) (res CleanResult, err error) {
	cur := c.cleaningCursor(v)
	if !cur.mu.TryLock() {
		return res, layout.ErrBusy
	}
	defer cur.mu.Unlock()
	s, r, err := c.open(v)
	if err != nil {
		return res, err
	}
	cleaner := layout.NewCleaner(s, r, s, me, session)
	// Every new session starts at the first root: between sessions an operator
	// may un-name one whose segments this session would otherwise remove first.
	// Preserve segment/chunk progress, but never carry a root-phase view forward.
	if cur.phase == 1 {
		cur.segmentAfter = cur.after
	}
	cur.phase, cur.after = 0, ""
	for cur.phase < 2 {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		kind := layout.RootDir
		if cur.phase == 1 {
			kind = layout.SegDir
		}
		entries, err := c.f.ListEntries(ctx, path.Join(c.base, v.Dir(), kind), "", cur.after, cleanPage)
		if err != nil {
			return res, err
		}
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			if e == nil || e.IsDirectory || e.Name <= cur.after {
				return res, layout.ErrCorrupt
			}
			names = append(names, e.Name)
		}
		res.Planned += len(names)
		if kind == layout.RootDir {
			res.PlannedRoots += len(names)
		} else {
			res.PlannedSegments += len(names)
		}
		out, err := cleaner.Page(ctx, kind, 0, names)
		res.Removed += len(out.Names)
		if kind == layout.RootDir {
			res.Roots += len(out.Names)
		} else {
			res.Segments += len(out.Names)
		}
		if out.After != "" {
			cur.after = path.Base(out.After)
		}
		if err != nil {
			return res, err
		}
		if uint32(len(names)) < cleanPage {
			cur.phase++
			cur.after = ""
			if cur.phase == 1 {
				cur.after = cur.segmentAfter
			} else {
				cur.segmentAfter = ""
			}
		}
	}
	shards, err := s.List(ctx, path.Join(c.base, v.Dir(), layout.PoolDir))
	if err != nil {
		return res, err
	}
	sort.Strings(shards)
	for _, name := range shards {
		shard, perr := strconv.ParseUint(name, 10, 64)
		if perr != nil || strconv.FormatUint(shard, 10) != name {
			return res, errors.Join(layout.ErrCorrupt, errors.New("chunkstore: pool shard "+strconv.Quote(name)))
		}
		if name < cur.shard {
			continue
		}
		if name != cur.shard {
			cur.shard = name
			cur.poolAfter = ""
		}
		res.Shards++
		for {
			if err := ctx.Err(); err != nil {
				return res, err
			}
			page, err := s.ListChunkCandidates(ctx, shard, cur.poolAfter, cleanPage)
			if err != nil {
				return res, err
			}
			names := make([]string, len(page))
			for i, n := range page {
				names[i] = n.String()
			}
			res.Planned += len(page)
			res.PlannedChunks += len(page)
			out, err := cleaner.Page(ctx, layout.PoolDir, shard, names)
			res.Removed += len(out.Names)
			if out.After != "" {
				cur.poolAfter = path.Base(out.After)
			}
			if err != nil {
				return res, err
			}
			if uint32(len(page)) < cleanPage {
				break
			}
		}
	}
	cur.phase, cur.shard, cur.after, cur.poolAfter = 0, "", "", ""
	return res, nil
}
