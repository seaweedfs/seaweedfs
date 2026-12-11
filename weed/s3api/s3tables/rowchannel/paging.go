package rowchannel

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// maxPagesPerCall bounds the pages one Page call writes.
const maxPagesPerCall = 8

// page is an immutable file holding the references of a sequence range
// moved out of the ring.
type page struct {
	Version     int        `json:"version"`
	TableUUID   string     `json:"tableUuid"`
	Incarnation string     `json:"incarnation"`
	First       uint64     `json:"first"`
	Last        uint64     `json:"last"`
	Refs        []BatchRef `json:"refs"`
	SHA256      string     `json:"sha256"`
}

func refsDigest(refs []BatchRef) string {
	data, _ := json.Marshal(refs)
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func newPage(t Table, refs []BatchRef) *page {
	return &page{
		Version:     stateVersion,
		TableUUID:   t.TableUUID,
		Incarnation: t.Incarnation,
		First:       refs[0].Sequence,
		Last:        refs[len(refs)-1].Sequence,
		Refs:        refs,
		SHA256:      refsDigest(refs),
	}
}

func pageName(first, last uint64) string {
	return fmt.Sprintf("%020d-%020d", first, last)
}

func parsePageName(name string) (first, last uint64, ok bool) {
	if _, err := fmt.Sscanf(name, "%020d-%020d", &first, &last); err != nil || pageName(first, last) != name || first == 0 || last < first {
		return 0, 0, false
	}
	return first, last, true
}

// verify checks a page read back against the table and the range its name
// gives, and that its references are consecutive.
func (p *page) verify(t Table, first, last uint64) error {
	switch {
	case p.Version != stateVersion || p.TableUUID != t.TableUUID || p.Incarnation != t.Incarnation:
		return fmt.Errorf("%w: page %s holds %s.%s", ErrPageMismatch, pageName(first, last), p.TableUUID, p.Incarnation)
	case p.First != first || p.Last != last || uint64(len(p.Refs)) != last-first+1:
		return fmt.Errorf("%w: page %s holds %d-%d", ErrPageMismatch, pageName(first, last), p.First, p.Last)
	case p.SHA256 != refsDigest(p.Refs):
		return fmt.Errorf("%w: page %s fails its digest", ErrPageMismatch, pageName(first, last))
	}
	for i, ref := range p.Refs {
		if ref.Sequence != first+uint64(i) {
			return fmt.Errorf("%w: page %s holds sequence %d at %d", ErrPageMismatch, pageName(first, last), ref.Sequence, i)
		}
	}
	return nil
}

func (in *Ingester) readPage(ctx context.Context, t Table, first, last uint64) (*page, error) {
	return in.readPageIn(ctx, t, t.pagesDir(), first, last)
}

func (in *Ingester) readPageIn(ctx context.Context, t Table, dir string, first, last uint64) (*page, error) {
	_, data, err := in.readFile(ctx, dir, pageName(first, last))
	if err != nil {
		return nil, err
	}
	var p page
	if err := json.Unmarshal(data, &p); err != nil {
		return nil, fmt.Errorf("%w: page %s: %v", ErrPageMismatch, pageName(first, last), err)
	}
	if err := p.verify(t, first, last); err != nil {
		return nil, err
	}
	return &p, nil
}

// Page moves the oldest references of a ring above half its capacity into
// pages, one fixed-size prefix at a time. A crash before a trim leaves the
// ring authoritative; one after it leaves a verified, durable page.
func (in *Ingester) Page(ctx context.Context, t Table) error {
	g, done := in.gate(t)
	defer done()
	if !g.paging.TryLock() {
		// This process is paging the table already.
		return nil
	}
	defer g.paging.Unlock()
	for i := 0; i < maxPagesPerCall; i++ {
		state, _, err := in.Read(ctx, t)
		if err != nil {
			return err
		}
		limits := state.Limits.withDefaults()
		if !limits.abovePagingMark(len(state.Ring)) {
			return nil
		}
		if err := in.pagePrefix(ctx, t, state, min(limits.pageSize(), len(state.Ring))); err != nil {
			return err
		}
	}
	return nil
}

func (in *Ingester) pagePrefix(ctx context.Context, t Table, state *State, n int) error {
	pg := newPage(t, append([]BatchRef(nil), state.Ring[:n]...))
	name := pageName(pg.First, pg.Last)
	stored, err := in.readPage(ctx, t, pg.First, pg.Last)
	switch {
	case err == nil && stored.SHA256 == pg.SHA256:
		// Written by an earlier attempt and verified now.
	case err == nil || errors.Is(err, ErrPageMismatch) || errors.Is(err, filer_pb.ErrNotFound):
		if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
			glog.Warningf("row ingest %s: rewrite page %s: %v", t.Root(), name, err)
		}
		data, err := json.Marshal(pg)
		if err != nil {
			return err
		}
		if err := in.writeFile(ctx, t.pagesDir(), name, state.placement(), data, nil, "application/json"); err != nil {
			return err
		}
		// Only a page read back whole may stand for the ring.
		if stored, err = in.readPage(ctx, t, pg.First, pg.Last); err != nil {
			return err
		}
		if stored.SHA256 != pg.SHA256 {
			return fmt.Errorf("%w: page %s read back differs", ErrPageMismatch, name)
		}
	default:
		return err
	}
	_, err = in.mutate(ctx, t, func(s *State) (bool, error) {
		if s.PagedThrough >= pg.Last {
			return false, nil
		}
		if s.PagedThrough+1 != pg.First || len(s.Ring) < n || refsDigest(s.Ring[:n]) != pg.SHA256 {
			return false, fmt.Errorf("%w: ring no longer starts with page %s", ErrPageMismatch, name)
		}
		s.Ring = append([]BatchRef(nil), s.Ring[n:]...)
		s.PagedThrough = pg.Last
		return true, nil
	})
	if errors.Is(err, ErrNotEnabled) {
		// A discard removed the channel under the write: no state can name the page.
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), lockWait)
		if delErr := in.deleteFile(cleanupCtx, t.pagesDir(), name); delErr != nil {
			glog.Warningf("row ingest %s: delete page %s of a discarded channel: %v", t.Root(), name, delErr)
		}
		cancel()
	}
	return err
}

type pageFile struct {
	first, last uint64
	dir         string
}

func (in *Ingester) listPages(ctx context.Context, t Table) ([]pageFile, error) {
	return in.listPagesIn(ctx, t.pagesDir())
}

// listPagesIn lists the pages of each of dirs, sorted by first sequence.
func (in *Ingester) listPagesIn(ctx context.Context, dirs ...string) ([]pageFile, error) {
	var pages []pageFile
	for _, dir := range dirs {
		entries, err := in.listFiles(ctx, dir)
		if err != nil {
			return nil, err
		}
		for _, e := range entries {
			if first, last, ok := parsePageName(e.Name); ok {
				pages = append(pages, pageFile{first, last, dir})
			}
		}
	}
	sort.Slice(pages, func(i, j int) bool {
		if pages[i].first != pages[j].first {
			return pages[i].first < pages[j].first
		}
		return pages[i].last < pages[j].last
	})
	return pages, nil
}

// readPaged returns the paged references after the sequence after, through
// through.
func (in *Ingester) readPaged(ctx context.Context, t Table, after, through uint64) ([]BatchRef, error) {
	if after >= through {
		return nil, nil
	}
	pages, err := in.listPages(ctx, t)
	if err != nil {
		return nil, err
	}
	return in.readPagedFrom(ctx, t, pages, after, through)
}

// readPagedFrom is readPaged over pages.
func (in *Ingester) readPagedFrom(ctx context.Context, t Table, pages []pageFile, after, through uint64) ([]BatchRef, error) {
	var refs []BatchRef
	next := after + 1
	// pages is sorted by first, and a page passed over for next cannot hold
	// a later next, so the search goes on where the last one stopped.
	i := 0
	for next <= through {
		var found *pageFile
		for ; i < len(pages) && pages[i].first <= next; i++ {
			if p := pages[i]; next <= p.last && p.last <= through {
				found = &pages[i]
				break
			}
		}
		if found == nil {
			return nil, fmt.Errorf("%w: no page holds sequence %d", ErrPageMismatch, next)
		}
		p, err := in.readPageIn(ctx, t, found.dir, found.first, found.last)
		if err != nil {
			return nil, err
		}
		refs = append(refs, p.Refs[next-p.First:]...)
		next = p.Last + 1
	}
	return refs, nil
}

// findPaged searches the pages after the sequence after for batchID, the
// ones a trim kept included. Every sequence through the paged-through one
// must be in a page: one past its retention could have held it.
func (in *Ingester) findPaged(ctx context.Context, t Table, after uint64, batchID string) (BatchRef, bool, error) {
	state, _, err := in.Read(ctx, t)
	if err != nil {
		return BatchRef{}, false, err
	}
	if after >= state.PagedThrough {
		return BatchRef{}, false, nil
	}
	pages, err := in.listPagesIn(ctx, t.pagesDir(), t.trimmedDir())
	if err != nil {
		return BatchRef{}, false, err
	}
	refs, err := in.readPagedFrom(ctx, t, pages, after, state.PagedThrough)
	if err != nil {
		return BatchRef{}, false, err
	}
	for _, ref := range refs {
		if ref.BatchID == batchID {
			return ref, true, nil
		}
	}
	return BatchRef{}, false, nil
}

// Refs returns the published references after the sequence after, in
// sequence order, from the pages and then the ring, with the state they
// were read from.
func (in *Ingester) Refs(ctx context.Context, t Table, after uint64) ([]BatchRef, *State, error) {
	state, _, err := in.Read(ctx, t)
	if err != nil {
		return nil, nil, err
	}
	refs, err := in.readPaged(ctx, t, after, state.PagedThrough)
	if err != nil {
		return nil, nil, err
	}
	for _, ref := range state.Ring {
		if ref.Sequence > after {
			refs = append(refs, ref)
		}
	}
	for i, ref := range refs {
		if ref.Sequence != after+1+uint64(i) {
			return nil, nil, fmt.Errorf("%w: sequence %d where %d belongs", ErrInvalidState, ref.Sequence, after+1+uint64(i))
		}
	}
	return refs, state, nil
}
