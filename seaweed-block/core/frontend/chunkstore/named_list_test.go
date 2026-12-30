package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strings"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// readCounter counts the requests of a listing, and runs between after each page.
type readCounter struct {
	Filer
	pages, lookups int
	between        func(page int)
}

func (r *readCounter) ListEntries(ctx context.Context, dir, prefix, startAfter string, limit uint32) ([]*filerpb.Entry, error) {
	es, err := r.Filer.ListEntries(ctx, dir, prefix, startAfter, limit)
	r.pages++
	if r.between != nil {
		r.between(r.pages)
	}
	return es, err
}

func (r *readCounter) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	r.lookups++
	return r.Filer.LookupEntry(ctx, dir, name)
}

func namedListCatalog(t *testing.T, f Filer) *BCatalog {
	t.Helper()
	cat, err := NewBCatalog(f, newFakeBlobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	return cat
}

func rowText(rows []NamedRow) string {
	var b strings.Builder
	for _, r := range rows {
		fmt.Fprintf(&b, "%s=%q ", r.Name, r.State)
	}
	return b.String()
}

var namedListGeo = layout.Geometry{SizeBytes: 256 << 20, BlockSize: 4096, ChunkBytes: 4 << 20}

// Each volume is listed with its state, id, generation, holder and size, from
// one listing request and no read of a single record; the filter gives
// exactly the asked state. The listing of images takes the same way.
func TestNamedListShowsEachState(t *testing.T) {
	ctx := context.Background()
	lh, det := publishFixture(t)
	if _, err := lh.cat.PublishNamed(ctx, lh.v, layout.At{VolumeID: lh.v.ID, Gen: det.Gen}); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"v": layout.StatePublished, "born": layout.StateDetached, "gone": layout.StateDeleted, "half": layout.StateDeleting, "live": layout.StateLive}
	refs := map[string]VolumeRef{"v": lh.v}
	for n := range want {
		if n == "v" {
			continue
		}
		refs[n] = createNamed(t, ctx, lh.cat, n, namedListGeo)
	}
	at := func(n string) (*LayoutStore, layout.Head) {
		st, err := lh.cat.Store(refs[n])
		if err != nil {
			t.Fatal(err)
		}
		_, h, err := lh.cat.OpenNamed(ctx, n)
		if err != nil {
			t.Fatal(err)
		}
		return st, h
	}
	_, h := at("gone")
	if _, err := lh.cat.DeleteNamedVolume(ctx, refs["gone"], layout.At{VolumeID: refs["gone"].ID, Gen: h.Gen}); err != nil {
		t.Fatal(err)
	}
	st, h := at("half")
	if _, _, err := layout.RunMarkDeletingDetachedAt(ctx, st, layout.At{VolumeID: refs["half"].ID, Gen: h.Gen}); err != nil {
		t.Fatal(err)
	}
	st, h = at("live")
	if _, err := layout.RunClaim(ctx, st, okClaimLease{}, layout.HolderID{Epoch: 1, Holder: "host-a", ClaimID: "k"}); err != nil {
		t.Fatalf("fixture: the claim: %v", err)
	}
	for n, s := range want {
		if _, h := at(n); h.State != s {
			t.Fatalf("fixture: %s is %q; want %q", n, h.State, s)
		}
	}
	rc := &readCounter{Filer: lh.ff}
	cat := namedListCatalog(t, rc)
	rows, next, err := cat.ListNamed(ctx, "", 100, nil)
	if err != nil || next != "" || len(rows) != len(want) {
		t.Fatalf("the list: %s next %q, %v; want %d volumes and no next", rowText(rows), next, err, len(want))
	}
	for i, r := range rows {
		_, h := at(r.Name)
		if r.Err != nil || r.State != want[r.Name] || r.ID != refs[r.Name].ID || r.Gen != h.Gen || r.Holder != h.Holder || r.Geometry.SizeBytes == 0 {
			t.Errorf("row %+v; want state %q, id %s, generation %d, holder %q", r, want[r.Name], refs[r.Name].ID, h.Gen, h.Holder)
		}
		if i > 0 && rows[i-1].Name >= r.Name {
			t.Errorf("%s comes after %s: not in name order", r.Name, rows[i-1].Name)
		}
	}
	if rc.pages != 1 || rc.lookups != 0 {
		t.Errorf("the list took %d listings and %d reads of a record; want 1 and 0", rc.pages, rc.lookups)
	}
	for n, s := range want {
		rows, _, err := cat.ListNamed(ctx, "", 100, func(r NamedRow) bool { return r.State == s })
		if err != nil || len(rows) != 1 || rows[0].Name != n {
			t.Errorf("only %q: %s %v; want exactly %s", s, rowText(rows), err, n)
		}
	}
	rc.pages, rc.lookups = 0, 0
	imgs, err := cat.ListPublishedImages(ctx)
	if err != nil || len(imgs) != 1 || imgs[0].Name != "v" {
		t.Fatalf("the images: %+v %v; want exactly v", imgs, err)
	}
	if rc.pages != 1 || rc.lookups != 0 {
		t.Errorf("the images took %d listings and %d reads of a record; want 1 and 0", rc.pages, rc.lookups)
	}
}

// An entry that is no record is in the list by its name with its error,
// whatever the filter asks; the others are listed beside it.
func TestNamedListNamesWhatItCannotRead(t *testing.T) {
	ctx := context.Background()
	ff := newFakeFiler()
	cat := namedListCatalog(t, ff)
	createNamed(t, ctx, cat, "good", namedListGeo)
	dir := "/blocks/" + layout.NamedRecordDir
	plantBytes(ff, dir+"/broken", []byte("not a record"))
	ff.mu.Lock()
	ff.entries[dir+"/folder"] = &filerpb.Entry{Name: "folder", IsDirectory: true}
	ff.mu.Unlock()
	for _, keep := range []func(NamedRow) bool{nil, func(r NamedRow) bool { return r.State == layout.StateDetached }, func(NamedRow) bool { return false }} {
		rows, next, err := cat.ListNamed(ctx, "", 100, keep)
		if err != nil || next != "" {
			t.Fatalf("the list: next %q, %v", next, err)
		}
		bad := map[string]bool{}
		for _, r := range rows {
			if r.Err != nil {
				bad[r.Name] = true
			}
		}
		if len(bad) != 2 || !bad["broken"] || !bad["folder"] {
			t.Errorf("the list %+v; want broken and folder with their errors", rows)
		}
		if keep == nil && len(rows) != 3 {
			t.Errorf("the list %+v; want the good volume beside them", rows)
		}
	}
}

// 2500 names in pages of 1000. Between two pages one name is made and one is
// deleted from the store; every name that was there all the time is listed
// once. A caller's own pages go on where the last one stopped.
func TestNamedListPagesLoseNothing(t *testing.T) {
	ctx := context.Background()
	for _, limit := range []int{10000, 1000, 700} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			ff := newFakeFiler()
			plain := namedListCatalog(t, ff)
			for i := 0; i < 2500; i++ {
				createNamed(t, ctx, plain, fmt.Sprintf("a%04d", i), namedListGeo)
			}
			dir := "/blocks/" + layout.NamedRecordDir
			rc := &readCounter{Filer: ff}
			rc.between = func(page int) {
				if page != 1 {
					return
				}
				createNamed(t, ctx, plain, "a0000-new", namedListGeo)
				ff.mu.Lock()
				delete(ff.entries, path.Join(dir, "a0001"))
				delete(ff.entries, path.Join(dir, "a2400"))
				ff.mu.Unlock()
			}
			cat := namedListCatalog(t, rc)
			seen := map[string]int{}
			after := ""
			for calls := 0; ; calls++ {
				if calls > 10 {
					t.Fatal("the list does not end")
				}
				rows, next, err := cat.ListNamed(ctx, after, limit, nil)
				if err != nil || len(rows) > limit {
					t.Fatalf("%d rows of at most %d, %v", len(rows), limit, err)
				}
				for _, r := range rows {
					seen[r.Name]++
				}
				if next == "" {
					break
				}
				after = next
			}
			for i := 0; i < 2500; i++ {
				n := fmt.Sprintf("a%04d", i)
				if i != 1 && i != 2400 && seen[n] != 1 {
					t.Fatalf("%s was listed %d times; want once", n, seen[n])
				}
			}
			for n, k := range seen {
				if k != 1 {
					t.Errorf("%s was listed %d times", n, k)
				}
			}
		})
	}
}

// A listing that fails is an error, never a short list.
func TestNamedListFailsWhole(t *testing.T) {
	want := errors.New("the filer is away")
	cat := namedListCatalog(t, failingLister{Filer: newFakeFiler(), err: want})
	if rows, next, err := cat.ListNamed(context.Background(), "", 10, nil); !errors.Is(err, want) {
		t.Fatalf("the list: %d rows, next %q, %v; want the filer's error", len(rows), next, err)
	}
}

type failingLister struct {
	Filer
	err error
}

func (f failingLister) ListEntries(context.Context, string, string, string, uint32) ([]*filerpb.Entry, error) {
	return nil, f.err
}

// The row of a delete that is still at work, taken by two more callers at the
// same moment: one Deleted record, nothing left under the id, and each answer
// is true: a success names that record; a failure says that another call of the
// same delete changed it.
func TestNamedListRowFinishedByTwoWhileTheFirstRuns(t *testing.T) {
	ctx := context.Background()
	for round := 0; round < 50; round++ {
		ff := newFakeFiler()
		plain := namedListCatalog(t, ff)
		ref := createNamed(t, ctx, plain, "v", namedListGeo)
		for i := 0; i < 5; i++ {
			plantBytes(ff, fmt.Sprintf("/blocks/%s/o%d", ref.Dir(), i), []byte("x"))
		}
		hold := &heldSweep{Filer: ff, reached: make(chan struct{}), release: make(chan struct{})}
		type answer struct {
			res NamedDeleteResult
			err error
		}
		answers := make(chan answer, 3)
		go func() {
			res, err := namedListCatalog(t, hold).DeleteNamedVolume(ctx, ref, layout.At{VolumeID: ref.ID, Gen: 1})
			answers <- answer{res, err}
		}()
		<-hold.reached
		rows, _, err := plain.ListNamed(ctx, "", 10, func(r NamedRow) bool { return r.State == layout.StateDeleting })
		if err != nil || len(rows) != 1 {
			t.Fatalf("the list beside the delete: %s %v; want v, deleting", rowText(rows), err)
		}
		start := make(chan struct{})
		for i := 0; i < 2; i++ {
			go func() {
				<-start
				res, err := namedListCatalog(t, ff).DeleteNamedVolume(ctx, ref, layout.At{VolumeID: rows[0].ID, Gen: rows[0].Gen})
				answers <- answer{res, err}
			}()
		}
		close(start)
		close(hold.release)
		wrote := 0
		for i := 0; i < 3; i++ {
			a := <-answers
			switch {
			case a.err == nil && a.res.Record.State == layout.StateDeleted && a.res.Record.Gen == rows[0].Gen+1:
				if a.res.WroteDeleted {
					wrote++
				}
			case errors.Is(a.err, ErrNamedDeleteUnfinished) && errors.Is(a.err, layout.ErrPrecondition):
			default:
				t.Fatalf("round %d: an answer that is not true: %+v %v", round, a.res, a.err)
			}
		}
		_, h, err := plain.OpenNamed(ctx, "v")
		left, lerr := plain.listAll(ctx, "/blocks/"+ref.Dir())
		if err != nil || lerr != nil || h.State != layout.StateDeleted || h.Gen != rows[0].Gen+1 || wrote != 1 || len(left) != 0 {
			t.Fatalf("round %d: state %q generation %d, %d wrote it, left %v (%v %v); want one Deleted record at %d and nothing left", round, h.State, h.Gen, wrote, left, err, lerr, rows[0].Gen+1)
		}
	}
}

// heldSweep stops the first removal of a sweep until release.
type heldSweep struct {
	Filer
	once             sync.Once
	reached, release chan struct{}
}

func (h *heldSweep) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	h.once.Do(func() { close(h.reached); <-h.release })
	return h.Filer.DeleteEntry(ctx, dir, name, expected)
}
