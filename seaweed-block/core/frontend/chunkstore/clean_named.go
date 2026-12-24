package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"path"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// NamedCleanResult is what one cleaning of an object-named volume did.
type NamedCleanResult struct {
	RecordGen    uint64   // the generation of the record the garbage was derived from
	Deleted      []string // object paths deleted (relative to the volume)
	Unclassified []string // names that do not parse in the named form: left alone
}

// Typed refusals of CleanNamed: nothing is deleted.
var (
	ErrCleanNotNamed    = errors.New("chunkstore: CleanNamed cleans object-named volumes only")
	ErrCleanRecordState = errors.New("chunkstore: the record is not Live or Detached: nothing is cleaned")
	// ErrCleanStaleRecord: the holder read a record older than the one it
	// remembers: it stops; as a not-holder answer it
	// fences the layer through the existing fence (layoutRemoteErr).
	ErrCleanStaleRecord     = fmt.Errorf("%w: the record read is older than the holder's own: nothing is cleaned, the holder stops", layout.ErrNotHolder)
	ErrCleanUnreadable      = errors.New("chunkstore: a root or segment of the record cannot be read: nothing is cleaned")
	cleanNamedAfterReadHook func() // tests only: after the read of R, before the listing
)

// CleanNamed cleans an object-named volume as Block 1.2 says. Garbage is
// derived from ONE raw read of the record R (never the bound read, which
// may resend a pending write): a pool, segment or root name in the named
// form that no root of R names (the current root and every snapshot's,
// through every segment) and whose session ended in R (its g is not above
// R's generation and is not R's open session). A name that does not parse
// in the named form is left alone and reported. The whole derivation ends
// before the first delete; a root or segment of R that cannot be read
// deletes nothing. Each delete is unconditional (missing is done) and may
// be late or repeated: a name is written once, by its session, so a name
// that is garbage in R is garbage in every later record. No record write,
// no clean activity, no exclusion: any holder or operations command may
// run it. The directory is the volume id's (ids/<id>/); R's id
// is checked. The holder's binding, sampled before the read, stops it on
// a record older than its own (rule 1); a process with no binding rests on
// the premise that the record does not go back.
func (c *BCatalog) CleanNamed(ctx context.Context, v VolumeRef) (NamedCleanResult, error) {
	if !v.named { // the path is the mark; no VOLUME is read
		return NamedCleanResult{}, ErrCleanNotNamed
	}
	s, err := c.Store(v)
	if err != nil {
		return NamedCleanResult{}, err
	}
	var prior *layout.Head
	if b := s.binding(); b != nil { // sampled BEFORE the read of R
		if h, err := b.Head(); err == nil {
			prior = &h
		}
	}
	r, _, found, err := s.ReadHeadObserved(ctx)
	if err != nil {
		return NamedCleanResult{}, err
	}
	if !found {
		return NamedCleanResult{}, layout.ErrHeadAbsent
	}
	if prior != nil { // the holder's own decision (HeldRecord's): nothing is listed or deleted
		if err := heldBy(*prior, r); err != nil {
			return NamedCleanResult{RecordGen: r.Gen}, err
		}
	}
	return c.CleanNamedOn(ctx, v, r)
}

// CleanNamedOn is CleanNamed on a record ALREADY READ AND DECIDED: the
// holder's maintenance pass reads its record once (HeldRecord) and hands it
// here; nothing reads the record again. Under a maintenance pass it reports
// each completed step of its finite work, in the sweep phase, at strictly
// rising positions: stage 1 each root or segment read, stage 2 each listing
// page, stage 3 each delete done. A request that fails reports nothing.
func (c *BCatalog) CleanNamedOn(ctx context.Context, v VolumeRef, r layout.Head) (NamedCleanResult, error) {
	if !v.named {
		return NamedCleanResult{}, ErrCleanNotNamed
	}
	s, rd, err := c.open(v)
	if err != nil {
		return NamedCleanResult{}, err
	}
	res := NamedCleanResult{RecordGen: r.Gen}
	if r.VolumeID != v.ID {
		return res, layout.ErrIdentity
	}
	if r.State != layout.StateLive && r.State != layout.StateDetached {
		return res, fmt.Errorf("%w: %q", ErrCleanRecordState, r.State)
	}
	var open uint64
	if r.Activity.Kind == layout.ActSnap {
		g, err := sessionGen(r.Activity.Session)
		if err != nil { // its open session's objects could not be told apart
			return res, fmt.Errorf("%w: open session: %w", ErrCleanUnreadable, err)
		}
		open = g
	}
	ctx = layout.WithMaintenancePhase(ctx, layout.MaintenanceSweep)
	var reads, pages uint64
	named := map[string]bool{} // every pool, segment and root name a root of R names
	for _, rn := range layout.HeadRoots(r) {
		named[path.Join(layout.RootDir, rn.String())] = true
		img, err := rd.Open(ctx, rn)
		if err != nil {
			return res, fmt.Errorf("%w: root %s: %w", ErrCleanUnreadable, rn, err)
		}
		reads++
		layout.ReportMaintenanceStep(ctx, 1, reads)
		for sh, sn := range img.Root().Segments {
			named[sn.Path()] = true
			seg, _, err := img.Segment(ctx, sh)
			if err != nil {
				return res, fmt.Errorf("%w: segment %s: %w", ErrCleanUnreadable, sn, err)
			}
			reads++
			layout.ReportMaintenanceStep(ctx, 1, reads)
			for _, ref := range seg.Chunks {
				if ref.OwnerID == v.ID {
					named[ref.Chunk.Path()] = true
				}
			}
		}
	}
	if h := cleanNamedAfterReadHook; h != nil {
		h()
	}
	listed, err := c.listObjectsPaged(ctx, v, func() { pages++; layout.ReportMaintenanceStep(ctx, 2, pages) })
	if err != nil {
		return res, err
	}
	var garbage []string
	for _, rel := range listed {
		gen, ok := namedObjectGen(rel)
		switch {
		case !ok:
			if dir, _ := path.Split(rel); path.Clean(dir) != layout.ListDir {
				res.Unclassified = append(res.Unclassified, rel)
			}
		case !named[rel] && gen <= r.Gen && gen != open:
			garbage = append(garbage, rel)
		}
	}
	base := path.Join(c.base, v.Dir())
	for i, rel := range garbage {
		dir, name := path.Split(rel)
		if err := s.f.DeleteEntry(ctx, path.Join(base, dir), name, nil); err != nil && !errors.Is(err, ErrNotFound) {
			return res, err
		}
		res.Deleted = append(res.Deleted, rel)
		layout.ReportMaintenanceStep(ctx, 3, uint64(i+1))
	}
	return res, nil
}

// namedObjectGen is the session g of a pool, segment or root object named
// in the named form; ok is false for anything else (an old-form name, a
// stray file, a list page).
func namedObjectGen(rel string) (uint64, bool) {
	dir, name := path.Split(rel)
	var gen uint64
	switch top, _, _ := cutFirst(path.Clean(dir)); top {
	case layout.PoolDir:
		n, err := layout.ParseChunkName(name)
		if err != nil {
			return 0, false
		}
		gen = n.SessionGen
	case layout.SegDir:
		n, err := layout.ParseSegName(name)
		if err != nil {
			return 0, false
		}
		gen = n.SessionGen
	case layout.RootDir:
		n, err := layout.ParseRootName(name)
		if err != nil {
			return 0, false
		}
		gen = n.SessionGen
	default:
		return 0, false
	}
	return gen, gen != 0
}

func cutFirst(p string) (string, string, bool) {
	for i := 0; i < len(p); i++ {
		if p[i] == '/' {
			return p[:i], p[i+1:], true
		}
	}
	return p, "", false
}
