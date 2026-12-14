package layout

import (
	"context"
	"errors"
	"fmt"
	"path"
	"sort"
)

// Verify is a read-only check of one volume's store on this layout: HEAD,
// every root HEAD names (the current image and each snapshot), their
// segments and the chunks they name. It never writes or deletes. With
// Orphans it also lists the volume's own pool, seg and root names that no
// reachable root names (removal 7' deletes those inside the lease; Verify
// only reports them). For a deleted volume it also reports leftover lists/
// pages; live or deleting volumes can still have pending list work.

// Verify depths.
const (
	DepthNames = "names" // every named object exists (chunks by name only)
	DepthFull  = "full"  // and every chunk's bytes hash to its name
)

// Finding classes.
const (
	FindMissing   = "MISSING"
	FindCorrupt   = "CORRUPT" // bytes do not hash to the name, or do not decode
	FindMalformed = "MALFORMED"
	FindOrphan    = "ORPHAN"
	FindIdentity  = "IDENTITY" // a chunk reference names an owner id its VOLUME does not hold
)

// List returns the entry names of the directory p. A missing directory is
// (nil, nil).
type List func(ctx context.Context, p string) ([]string, error)

// VerifyOptions configures one pass.
type VerifyOptions struct {
	ExpectedID VolumeID // optional full identity resolved by the master; zero for explicit directory inspection
	Depth      string   // DepthNames (default) or DepthFull
	Orphans    bool     // also report unreachable own names (needs List)
	List       List
	// Stat checks a chunk's presence and size without reading its body.
	// In-memory callers may omit it and supply those bytes through Fetch.
	Stat func(ctx context.Context, p string, expectedSize uint64) (found bool, err error)
	// Progress, when set, is called after every object read (fetch, stat or
	// list) that completed without error: a caller bounds the pass by the
	// time since the last one, not by its total length.
	Progress func()
}

// Finding is one problem found at Path (relative to <base>).
type Finding struct {
	Class, Path, Detail string
}

// VerifyResult is one pass. Complete is false when the pass could not read
// what it needed; Incomplete says why. Findings are sorted by path.
type VerifyResult struct {
	// ConfirmationError retains a failed final mutable HEAD read for output
	// projection. It is diagnostic-only, omitted from JSON, and never changes
	// the pass's completion, findings, or existing returned error.
	ConfirmationError     error `json:"-"`
	Complete              bool
	Incomplete            string
	Roots, Segments       int
	Chunks, ChunksZero    int
	OrphansChecked        bool
	MasterIdentityChecked bool // full VOLUME id matched a master-resolved ExpectedID
	Findings              []Finding
}

type verifier struct {
	base, vol string
	fetch     Fetch
	opts      VerifyOptions
	res       VerifyResult
	ownPool   map[string]bool // reachable own names, by path relative to the volume
	ownMeta   map[string]bool
	owners    map[string]ownerID      // VOLUME id per chunk owner, read once
	checked   map[verifyChunkKey]bool // exact immutable chunk identities across all roots
	geometry  map[string]Geometry
	ownID     VolumeID
}

type ownerID struct {
	id VolumeID
	ok bool
}

type verifyChunkKey struct {
	owner VolumeID
	index uint64
	hash  Hash
}

// Verify checks the canonical store directory vol under base; callers resolve
// logical names through the master before choosing VolumeDir(name, id).
func Verify(ctx context.Context, base, vol string, fetch Fetch, opts VerifyOptions) (VerifyResult, error) {
	if err := checkOwner(vol); err != nil {
		return VerifyResult{}, err
	}
	if fetch == nil {
		return VerifyResult{}, errors.New("layout: verify needs a fetch")
	}
	if opts.Depth == "" {
		opts.Depth = DepthNames
	}
	if opts.Depth != DepthNames && opts.Depth != DepthFull {
		return VerifyResult{}, fmt.Errorf("layout: verify depth %q", opts.Depth)
	}
	if opts.Orphans && opts.List == nil {
		return VerifyResult{}, errors.New("layout: verify orphans needs a list")
	}
	if progress := opts.Progress; progress != nil {
		inner := fetch
		fetch = func(ctx context.Context, p string) ([]byte, bool, error) {
			b, ok, err := inner(ctx, p)
			if err == nil {
				progress()
			}
			return b, ok, err
		}
		if stat := opts.Stat; stat != nil {
			opts.Stat = func(ctx context.Context, p string, expectedSize uint64) (bool, error) {
				ok, err := stat(ctx, p, expectedSize)
				if err == nil {
					progress()
				}
				return ok, err
			}
		}
		if list := opts.List; list != nil {
			opts.List = func(ctx context.Context, p string) ([]string, error) {
				names, err := list(ctx, p)
				if err == nil {
					progress()
				}
				return names, err
			}
		}
	}
	v := &verifier{base: base, vol: vol, fetch: fetch, opts: opts, ownPool: map[string]bool{}, ownMeta: map[string]bool{}, owners: map[string]ownerID{}, checked: map[verifyChunkKey]bool{}, geometry: map[string]Geometry{}}
	v.res.Complete = true
	head, ok, err := v.head(ctx, vol)
	if err != nil {
		return VerifyResult{}, err
	}
	if ok {
		v.ownID = head.VolumeID
		v.res.MasterIdentityChecked = !opts.ExpectedID.IsZero()
		for _, rn := range HeadRoots(head) {
			if err := v.root(ctx, vol, rn, true); err != nil {
				return VerifyResult{}, err
			}
		}
		if opts.Orphans {
			if err := v.orphans(ctx, head); err != nil {
				return VerifyResult{}, err
			}
		}
	}
	sort.Slice(v.res.Findings, func(i, j int) bool {
		a, b := v.res.Findings[i], v.res.Findings[j]
		return a.Path < b.Path || a.Path == b.Path && a.Class < b.Class
	})
	return v.res, nil
}

func (v *verifier) find(class, p, detail string) {
	v.res.Findings = append(v.res.Findings, Finding{Class: class, Path: p, Detail: detail})
}

func (v *verifier) incomplete(why string) {
	if v.res.Complete {
		v.res.Complete, v.res.Incomplete = false, why
	}
}

// head reads vol's VOLUME and then its HEAD, decoded against the VOLUME's
// id (a HEAD of another volume id does not decode). A missing or malformed
// record is a finding and leaves nothing to walk; a read error is returned.
func (v *verifier) head(ctx context.Context, vol string) (Head, bool, error) {
	id, ok, err := v.volumeID(ctx, vol, true)
	if err != nil || !ok {
		return Head{}, false, err
	}
	p := path.Join(vol, HeadName)
	b, ok, err := v.fetch(ctx, path.Join(v.base, p))
	if err != nil {
		return Head{}, false, fmt.Errorf("layout: read %s: %w", p, err)
	}
	if !ok {
		v.find(FindMissing, p, "no HEAD")
		v.incomplete("no HEAD")
		return Head{}, false, nil
	}
	h, err := DecodeHead(b, 0, id)
	if err != nil {
		v.find(FindMalformed, p, err.Error())
		v.incomplete("HEAD does not decode against the VOLUME id")
		return Head{}, false, nil
	}
	return h, true, nil
}

// volumeID reads vol's VOLUME record. report: findings for this volume
// (false for a dependent, where absence only means "no longer a dependent").
func (v *verifier) volumeID(ctx context.Context, vol string, report bool) (VolumeID, bool, error) {
	p := path.Join(vol, VolumeName)
	b, ok, err := v.fetch(ctx, path.Join(v.base, p))
	if err != nil {
		return VolumeID{}, false, fmt.Errorf("layout: read %s: %w", p, err)
	}
	if !ok {
		if report {
			v.find(FindMissing, p, "no VOLUME")
			v.incomplete("no VOLUME")
		}
		return VolumeID{}, false, nil
	}
	rec, err := DecodeVolume(b)
	if err != nil {
		if report {
			v.find(FindMalformed, p, err.Error())
			v.incomplete("VOLUME does not decode")
		} else {
			v.incomplete("dependent VOLUME does not decode: orphans not reported")
		}
		return VolumeID{}, false, nil
	}
	if vol != VolumeDir(rec.Name, rec.ID) {
		if report {
			v.find(FindIdentity, p, "VOLUME name/id do not match its store directory")
			v.incomplete("VOLUME directory identity mismatch")
		} else {
			v.incomplete("dependent VOLUME directory identity mismatch: orphans not reported")
		}
		return VolumeID{}, false, nil
	}
	if report && !v.opts.ExpectedID.IsZero() && rec.ID != v.opts.ExpectedID {
		v.find(FindIdentity, p, "VOLUME id differs from the master's resolved layout id")
		v.incomplete("VOLUME identity mismatch")
		return VolumeID{}, false, nil
	}
	v.geometry[vol] = rec.Geometry
	return rec.ID, true, nil
}

// HeadRoots is every root h names: its current image and each snapshot's
// (in snapshot name order), once each.
func HeadRoots(h Head) []RootName {
	seen := map[RootName]bool{}
	var out []RootName
	add := func(rn RootName) {
		if !seen[rn] {
			seen[rn] = true
			out = append(out, rn)
		}
	}
	if h.Current != nil {
		add(*h.Current)
	}
	names := make([]string, 0, len(h.Snapshots))
	for n := range h.Snapshots {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		add(h.Snapshots[n].Root)
	}
	return out
}

// classify turns a read error into a finding; a plain read failure is
// returned instead (the pass cannot judge what it could not read).
func (v *verifier) classify(p string, err error) error {
	switch {
	case errors.Is(err, ErrMissing):
		v.find(FindMissing, p, err.Error())
	case errors.Is(err, ErrCorrupt):
		v.find(FindCorrupt, p, err.Error())
	default:
		return err
	}
	return nil
}

// root walks one root of owner: its segments and the chunks they name.
// count is false for a dependent's roots (walked only to learn which of
// this volume's names they reach).
func (v *verifier) root(ctx context.Context, owner string, rn RootName, count bool) error {
	r, err := NewReader(v.base, owner, v.fetch)
	if err != nil {
		return err
	}
	if owner == v.vol {
		v.ownMeta[rn.Path()] = true
	}
	img, err := r.Open(ctx, rn)
	if err != nil {
		if !count {
			v.incomplete("a dependent's root " + path.Join(owner, rn.Path()) + " is unreadable")
			return nil
		}
		return v.classify(path.Join(owner, rn.Path()), err)
	}
	if count {
		v.res.Roots++
	}
	shards := make([]uint64, 0, len(img.root.Segments))
	for s := range img.root.Segments {
		shards = append(shards, s)
	}
	sort.Slice(shards, func(i, j int) bool { return shards[i] < shards[j] })
	for _, s := range shards {
		sn := img.root.Segments[s]
		if owner == v.vol {
			v.ownMeta[sn.Path()] = true
		}
		seg, _, err := img.Segment(ctx, s)
		if err != nil {
			if !count {
				v.incomplete("a dependent's segment " + path.Join(owner, sn.Path()) + " is unreadable")
				continue
			}
			if err := v.classify(path.Join(owner, sn.Path()), err); err != nil {
				return err
			}
			continue
		}
		if count {
			v.res.Segments++
		}
		if err := v.chunks(ctx, r, seg, count); err != nil {
			return err
		}
	}
	return nil
}

func (v *verifier) chunks(ctx context.Context, r *Reader, seg Segment, count bool) error {
	idx := make([]uint64, 0, len(seg.Chunks))
	for i := range seg.Chunks {
		idx = append(idx, i)
	}
	sort.Slice(idx, func(i, j int) bool { return idx[i] < idx[j] })
	for _, i := range idx {
		ref := seg.Chunks[i]
		if ref.OwnerID == v.ownID {
			v.ownPool[ref.Chunk.Path()] = true
		}
		if !count {
			continue
		}
		v.res.Chunks++
		dir := VolumeDir(ref.Owner, ref.OwnerID)
		p := path.Join(dir, ref.Chunk.Path())
		o, seen := v.owners[dir]
		if !seen {
			id, ok, err := v.volumeID(ctx, dir, false)
			if err != nil {
				return err
			}
			o = ownerID{id, ok}
			v.owners[dir] = o
		}
		if !o.ok || o.id != ref.OwnerID {
			v.find(FindIdentity, p, fmt.Sprintf("names owner %s id %s; its VOLUME has %s", ref.Owner, ref.OwnerID, map[bool]string{true: o.id.String(), false: "none"}[o.ok]))
			continue
		}
		key := verifyChunkKey{owner: ref.OwnerID, index: ref.Chunk.Index, hash: ref.Chunk.Hash}
		if v.checked[key] {
			continue
		}
		v.checked[key] = true
		if v.opts.Depth == DepthFull {
			if _, err := r.get(ctx, dir, ref.Chunk.Path(), ref.Chunk.Hash); err != nil {
				if err := v.classify(p, err); err != nil {
					return err
				}
			}
			continue
		}
		var expectedSize uint64
		if v.opts.Stat != nil {
			g := v.geometry[dir]
			if ref.Chunk.Index > (g.SizeBytes-1)/g.ChunkBytes {
				v.find(FindCorrupt, p, "chunk index is outside its owner's VOLUME geometry")
				continue
			}
			expectedSize = min(g.ChunkBytes, g.SizeBytes-ref.Chunk.Index*g.ChunkBytes)
		}
		var ok bool
		var err error
		if v.opts.Stat != nil {
			ok, err = v.opts.Stat(ctx, path.Join(v.base, p), expectedSize)
		} else {
			_, ok, err = v.fetch(ctx, path.Join(v.base, p))
		}
		if err != nil {
			if errors.Is(err, ErrCorrupt) {
				v.find(FindCorrupt, p, err.Error())
				continue
			}
			return fmt.Errorf("layout: read %s: %w", p, err)
		}
		if !ok {
			v.find(FindMissing, p, "chunk named by a segment is not in the pool")
		}
	}
	return nil
}

// orphans lists the volume's own pool, seg and root names and reports those
// no reachable root names. A dependent's roots reach this volume's chunks
// too; if any dependent cannot be walked, no orphan is reported (a false
// orphan is worse than none).
func (v *verifier) orphans(ctx context.Context, h Head) error {
	deps := map[string]VolumeID{}
	for _, s := range h.Snapshots {
		for _, d := range s.Dependents {
			deps[d.Target] = d.TargetID
		}
	}
	names := make([]string, 0, len(deps))
	for d := range deps {
		names = append(names, d)
	}
	sort.Strings(names)
	for _, d := range names {
		dh, live, err := v.depHead(ctx, d, deps[d])
		if err != nil {
			return err
		}
		if !live {
			continue
		}
		for _, rn := range HeadRoots(dh) {
			if err := v.root(ctx, VolumeDir(d, deps[d]), rn, false); err != nil {
				return err
			}
		}
	}
	if !v.res.Complete {
		return nil
	}
	var found []Finding
	// A deleted incarnation has no remaining list consumer. Do not infer
	// reachability for list pages of a live/deleting volume: pending work and
	// in-flight staging can legitimately keep them outside a root graph.
	if h.State == StateDeleted {
		names, err := v.opts.List(ctx, path.Join(v.base, v.vol, ListDir))
		if err != nil {
			return fmt.Errorf("layout: list %s: %w", path.Join(v.vol, ListDir), err)
		}
		for _, n := range names {
			rel, err := (ListRef{Hash: n, Pages: 1}).Path()
			if err != nil {
				found = append(found, Finding{FindMalformed, path.Join(v.vol, ListDir, n), err.Error()})
			} else {
				found = append(found, Finding{FindOrphan, path.Join(v.vol, rel), "list page remains in a deleted volume directory; report only"})
			}
		}
	}
	for _, dir := range []string{RootDir, SegDir} {
		names, err := v.opts.List(ctx, path.Join(v.base, v.vol, dir))
		if err != nil {
			return fmt.Errorf("layout: list %s: %w", path.Join(v.vol, dir), err)
		}
		for _, n := range names {
			rel := path.Join(dir, n)
			if bad := parseMeta(dir, n); bad != nil {
				found = append(found, Finding{FindMalformed, path.Join(v.vol, rel), bad.Error()})
			} else if !v.ownMeta[rel] {
				found = append(found, Finding{FindOrphan, path.Join(v.vol, rel), "no reachable root names it"})
			}
		}
	}
	shards, err := v.opts.List(ctx, path.Join(v.base, v.vol, PoolDir))
	if err != nil {
		return fmt.Errorf("layout: list %s: %w", path.Join(v.vol, PoolDir), err)
	}
	for _, sd := range shards {
		names, err := v.opts.List(ctx, path.Join(v.base, v.vol, PoolDir, sd))
		if err != nil {
			return fmt.Errorf("layout: list %s: %w", path.Join(v.vol, PoolDir, sd), err)
		}
		for _, n := range names {
			c, perr := ParseChunkName(n)
			rel := path.Join(PoolDir, sd, n)
			switch {
			case perr != nil:
				found = append(found, Finding{FindMalformed, path.Join(v.vol, rel), perr.Error()})
			case c.Dir() != path.Join(PoolDir, sd):
				found = append(found, Finding{FindMalformed, path.Join(v.vol, rel), "chunk in the wrong pool directory"})
			case !v.ownPool[rel]:
				found = append(found, Finding{FindOrphan, path.Join(v.vol, rel), "no reachable root names it"})
			}
		}
	}
	v.res.OrphansChecked = true
	v.res.Findings = append(v.res.Findings, found...)
	return nil
}

// depHead reads a dependent's HEAD. A target whose VOLUME is gone or has
// another id is no longer a dependent (a volume created again under the
// name matches no dependent): live false, no doubt. A live target whose
// HEAD cannot be read leaves the orphan report undecidable.
func (v *verifier) depHead(ctx context.Context, d string, want VolumeID) (Head, bool, error) {
	if checkOwner(d) != nil {
		return Head{}, false, nil
	}
	dir := VolumeDir(d, want)
	id, ok, err := v.volumeID(ctx, dir, false)
	if err != nil || !ok || id != want {
		return Head{}, false, err
	}
	b, ok, err := v.fetch(ctx, path.Join(v.base, dir, HeadName))
	if err != nil {
		return Head{}, false, fmt.Errorf("layout: read %s: %w", path.Join(dir, HeadName), err)
	}
	h, derr := DecodeHead(b, 0, id)
	if !ok || derr != nil {
		v.incomplete("dependent " + d + " has no readable HEAD: orphans not reported")
		return Head{}, false, nil
	}
	return h, true, nil
}

func parseMeta(dir, n string) error {
	if dir == RootDir {
		_, err := ParseRootName(n)
		return err
	}
	_, err := ParseSegName(n)
	return err
}
