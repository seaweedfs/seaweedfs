package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// THE WRITER CENSUS: every call in product code that can CREATE, UPDATE or
// REMOVE an entry of the store, and every call that reaches the store's
// record writers, by every spelling there is. "Every record write through
// the kernel refuses a published record" is only as wide as "every record
// write goes through the kernel": this is that second sentence, counted. A
// new site, a new spelling in the store's interface, or a call from outside
// the store package fails the test until it is classed here.
//
// ITS LIMIT: it reads this head's source for these spellings. The store's
// interface (Filer, ChunkConditionFiler) is checked to have exactly these
// methods: it has NO rename and NO append, so no entry is renamed or appended.
//
// The grep, for the RESULT: in core/frontend/chunkstore/*.go, layout/*.go
// and retain/*.go (not tests): .CreateEntry( .UpdateEntry( .DeleteEntry(
// UpdateEntryIfChunks( .UpdateHead( .CreateHead( .CreateDeletedHead(
// .createHead( .sendHead( .updateHead( .updateBound( .resendPending( ; and in
// core/ and cmd/ outside the store package the first seven: NONE.
var recordWriterCensus = map[string]struct {
	sites int
	class string
}{
	// THE RECORD'S ONE WRITE and its callers.
	"layout_store.go .CreateEntry(":   {2, "RECORD (sendHead at expected generation 0: an exclusive create, never a replacement) and an OBJECT (exclusive)"},
	"layout_store.go .UpdateEntry(":   {2, "RECORD (sendHead: conditional on generation and volume id) and an OBJECT's metadata"},
	"layout_store.go .sendHead(":      {2, "RECORD: the unbound write (updateHead) and the bound write (updateBound)"},
	"layout_store.go .updateHead(":    {1, "RECORD: the store's UpdateHead method, unbound branch; reached only through UpdateHead"},
	"layout_store.go .updateBound(":   {2, "RECORD: UpdateHead's bound branch, and the settler's resend of a pending write (the bytes the kernel admitted, on that write's generation)"},
	"layout_store.go .resendPending(": {1, "RECORD: the settler's resend, as above"},
	"head.go .UpdateHead(":            {1, "RECORD: runTransition, THE kernel write, the store's UpdateHead's ONE caller for a volume's record: it refuses a record it read Published before the store is called (TestADeletingRecordHasOneSuccessor, layout)"},
	// Creates of a first record: exclusive, and refused on a named store.
	"layout_create.go .CreateEntry(": {2, "an unnamed volume's first record or tombstone, and its VOLUME object: exclusive; a named store refuses both before any send"},
	"layout_create.go .createHead(":  {2, "CreateHead and CreateDeletedHead: a named store refuses (ErrNamedVolume)"},
	"create.go .CreateHead(":         {1, "layout.CreateVolume / CreateTarget: the store's CreateHead, refused on a named store"},
	"delete.go .CreateDeletedHead(":  {1, "the unnamed delete's tombstone for a target: the store's CreateDeletedHead, refused on a named store"},
	"named_create.go .CreateEntry(":  {1, "RECORD: the named create: ONE exclusive create at names/<name>; over an existing record the store refuses it"},
	// The startup probe: its own disposable record, under a fresh id, in its own directory.
	"startup_head_probe.go .UpdateHead(":         {2, "NOT a volume's record: the probe's disposable record (checkConditionalHead)"},
	"startup_head_probe.go .UpdateEntry(":        {1, "the probe's pass-through of that disposable record's update"},
	"startup_head_probe.go UpdateEntryIfChunks(": {1, "the probe's disposable chunk-condition entry"},
	"startup_head_probe.go .DeleteEntry(":        {4, "REMOVES only the probe's disposable record (HEAD under a directory named .startup-head-probe-<id>) and that directory: the name cannot be names or ids"},
	// Removers of objects: none can name names/<name>.
	"delete_named.go .DeleteEntry(":               {1, "REMOVES entries under ids/<id>/ only (the sweep walks that directory; TestANamedDeleteLeavesEveryNeighbourAlone)"},
	"clean_named.go .DeleteEntry(":                {1, "REMOVES garbage objects under ids/<id>/ only (the named cleaner's base is the volume's object directory)"},
	"layout_store.go .DeleteEntry(":               {1, "REMOVES one OBJECT of the volume (pool, seg, root or list name checked by the store's object()); never the record"},
	"snapshot_operation_cleanup.go .DeleteEntry(": {1, "REMOVES the operation index of an unnamed volume"},
	"snapshot_operation_index.go .DeleteEntry(":   {1, "REMOVES an operation receipt"},
	// Not the record.
	"layout_store.go UpdateEntryIfChunks(":      {1, "an OBJECT's metadata under the chunk condition"},
	"retain_b.go .CreateEntry(":                 {1, "the RETENTION entry; refused for a named volume"},
	"retain_b.go .UpdateEntry(":                 {1, "the RETENTION entry"},
	"snapshot_operation.go .CreateEntry(":       {1, "a snapshot operation's entry"},
	"snapshot_operation.go .UpdateEntry(":       {1, "a snapshot operation's entry"},
	"snapshot_operation_guard.go .CreateEntry(": {1, "an operation guard entry"},
	"snapshot_operation_index.go .CreateEntry(": {1, "the operation index"},
	"snapshot_operation_index.go .UpdateEntry(": {1, "the operation index"},
	// The store's interface and its client.
	"remote.go UpdateEntryIfChunks(": {1, "the interface's declaration"},
	"swfs.go .CreateEntry(":          {1, "the filer client's own request"},
	"swfs.go .UpdateEntry(":          {1, "the filer client's own request"},
	"swfs.go .DeleteEntry(":          {1, "the filer client's own request"},
}

func TestRecordWriterCensus(t *testing.T) {
	all := []string{".CreateEntry(", ".UpdateEntry(", ".DeleteEntry(", "UpdateEntryIfChunks(", ".UpdateHead(", ".CreateHead(", ".CreateDeletedHead(", ".createHead(", ".sendHead(", ".updateHead(", ".updateBound(", ".resendPending("}
	got := map[string]int{}
	for _, dir := range []string{".", "layout", "retain"} {
		files, err := filepath.Glob(filepath.Join(dir, "*.go"))
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range files {
			if strings.HasSuffix(f, "_test.go") {
				continue
			}
			b, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			for _, line := range strings.Split(string(b), "\n") {
				code, _, _ := strings.Cut(line, "//")
				if strings.Contains(code, "func ") {
					continue // a declaration, not a call
				}
				for _, n := range all {
					if strings.Contains(code, n) {
						got[filepath.Base(f)+" "+n]++
					}
				}
			}
		}
	}
	var bad []string
	for k, n := range got {
		if w, ok := recordWriterCensus[k]; !ok || w.sites != n {
			bad = append(bad, fmt.Sprintf("found %s x%d; classed x%d", k, n, w.sites))
		}
	}
	for k := range recordWriterCensus {
		if got[k] == 0 {
			bad = append(bad, "classed but gone: "+k)
		}
	}
	sort.Strings(bad)
	if len(bad) != 0 {
		t.Fatalf("writers or removers of the store changed: class each new site (a record writer needs its row on a Published record; a remover must not be able to name names/<name>):\n%s", strings.Join(bad, "\n"))
	}
	// The interface has exactly these methods: no rename, no append.
	methods := func(v any) string {
		ty := reflect.TypeOf(v).Elem()
		var names []string
		for i := 0; i < ty.NumMethod(); i++ {
			names = append(names, ty.Method(i).Name)
		}
		sort.Strings(names)
		return strings.Join(names, " ")
	}
	if got, want := methods((*Filer)(nil)), "CreateEntry DeleteEntry ListEntries LookupEntry UpdateEntry"; got != want {
		t.Errorf("the store's interface has the methods %q; the census knows %q: class the new one (a rename or an append could move or change a record)", got, want)
	}
	if got, want := methods((*ChunkConditionFiler)(nil)), "UpdateEntryIfChunks"; got != want {
		t.Errorf("the chunk-condition interface has the methods %q; the census knows %q", got, want)
	}
	// Outside this package nothing creates, updates or removes an entry of
	// the store, and nothing calls a record writer of the store, but the one
	// forward below, counted by its whole line: the data disk's store asks that
	// the disk is still mounted and sends the holder's own write on, unchanged.
	outside := all[:7]
	const diskForward = "data_disk.go: err := s.LayoutStore.UpdateHead(ctx, expectedGen, next, cause)"
	forwards := 0
	root := filepath.Join("..", "..", "..")
	for _, top := range []string{"core", "cmd"} {
		_ = filepath.Walk(filepath.Join(root, top), func(p string, info os.FileInfo, err error) error {
			if err != nil || info.IsDir() || !strings.HasSuffix(p, ".go") || strings.HasSuffix(p, "_test.go") {
				return nil
			}
			slash := filepath.ToSlash(p)
			if strings.Contains(slash, "core/frontend/chunkstore/") && !strings.Contains(slash, "core/frontend/chunkstore/filerpb/") {
				return nil // counted above (this package, layout, retain)
			}
			if strings.Contains(slash, "core/frontend/chunkstore/filerpb/") {
				return nil // the generated filer protocol: the client's and a server's stubs
			}
			b, rerr := os.ReadFile(p)
			if rerr != nil {
				t.Fatal(rerr)
			}
			for _, line := range strings.Split(string(b), "\n") {
				code, _, _ := strings.Cut(line, "//")
				for _, n := range outside {
					if strings.Contains(code, n) && strings.HasSuffix(slash, "cmd/blockvolume/data_disk.go") && filepath.Base(slash)+": "+strings.TrimSpace(code) == diskForward {
						forwards++
						continue
					}
					if strings.Contains(code, n) {
						t.Errorf("%s reaches a writer of the store outside the store package (%s): %s", slash, n, strings.TrimSpace(code))
					}
				}
			}
			return nil
		})
	}
	if forwards != 1 {
		t.Errorf("the data disk's forward of a record write was found %d times; want 1", forwards)
	}
}

// NO REMOVER CAN NAME A RECORD: removing names/<name> would be a successor
// of every state, Published included. Every product path that removes
// entries is run here on a store whose record directory is watched: the
// named delete to its end and again, the named cleaner, and the startup
// probe with its sweep of old probes. No remove ever names the record
// directory or an entry in it, and both records are still there.
func TestNoRemoverNamesARecord(t *testing.T) {
	ctx := context.Background()
	ff := newFakeFiler()
	watch := &recordRemoveWatch{Filer: ff}
	cat, err := NewBCatalog(watch, newFakeBlobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	a := plantDetachedNamed(t, ctx, ff, cat, "a")
	b := plantDetachedNamed(t, ctx, ff, cat, "b")
	for _, v := range []VolumeRef{a, b} {
		for _, rel := range []string{"pool/0/x", "seg/y", "root/z"} {
			plantFile(ff, "/blocks/ids/"+v.ID.String()+"/"+rel)
		}
	}
	if _, err := cat.DeleteNamedVolume(ctx, a, delAt(t, ctx, cat, a)); err != nil {
		t.Fatalf("the named delete: %v", err)
	}
	plantFile(ff, "/blocks/ids/"+a.ID.String()+"/pool/3/late")
	if _, err := cat.DeleteNamedVolume(ctx, a, layout.At{VolumeID: a.ID, Gen: 1}); err != nil {
		t.Fatalf("the named delete again: %v", err)
	}
	if _, err := cat.CleanNamed(ctx, b); err != nil {
		t.Logf("the named cleaner on a Detached volume answered: %v", err) // it may refuse; it must not remove a record
	}
	if err := cat.checkConditionalHead(ctx); err != nil {
		t.Logf("the startup probe on the fake store answered: %v", err)
	}
	if err := cat.cleanStartupProbes(ctx); err != nil {
		t.Logf("the sweep of old probes answered: %v", err)
	}
	if len(watch.bad) != 0 {
		t.Fatalf("a remove named the record directory: %v", watch.bad)
	}
	if watch.removes == 0 {
		t.Fatal("no remove was sent at all: the test exercised nothing")
	}
	for _, n := range []string{"a", "b"} {
		if recordBytes(ff, n) == nil {
			t.Fatalf("the record of %s is gone", n)
		}
	}
}

// recordRemoveWatch notes every remove that names the record directory.
type recordRemoveWatch struct {
	Filer
	removes int
	bad     []string
}

func (w *recordRemoveWatch) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	w.removes++
	full := path.Join(dir, name)
	if full == "/blocks/names" || strings.HasPrefix(full, "/blocks/names/") {
		w.bad = append(w.bad, full)
	}
	return w.Filer.DeleteEntry(ctx, dir, name, expected)
}

// The census's record writers that do NOT go through the kernel's
// transition, each tried on a PUBLISHED record: refused, the record byte for
// byte as it was. (The kernel's transition itself: every entry of the kernel
// table on a published record, layout's TestADeletingRecordHasOneSuccessor.)
func TestNoWriterOutsideTheKernelChangesAPublishedRecord(t *testing.T) {
	ctx, ff, w, cat := namedCreateFixture(t)
	res, err := cat.CreateNamed(ctx, "n", namedOpenGeo)
	if err != nil {
		t.Fatal(err)
	}
	v := res.Ref
	s, err := cat.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	born, _, err := s.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cut := layout.RootName{Hash: layout.Sum([]byte("cut")), SessionGen: 2}
	born.Current = &cut // a cut ran: a never-cut record is not published
	plantRecordAt(t, ff, "/blocks/names", "n", born, 2)
	pub, err := layout.RunPublish(ctx, s, v.ID, 2)
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	record := recordBytes(ff, "n")
	first := layout.Unclaimed(v.ID, nil)
	rows := map[string]func() error{
		"the store's CreateHead (an unnamed volume's first record)": func() error { return s.CreateHead(ctx, first, layout.CauseCreate) },
		"the store's CreateDeletedHead (an unnamed delete's tombstone)": func() error {
			tomb := first
			tomb.State = layout.StateDeleted
			return s.CreateDeletedHead(ctx, tomb, layout.CauseTombstone)
		},
		"the store's CreateVolumeRecord (a VOLUME object)": func() error {
			return s.CreateVolumeRecord(ctx, layout.Volume{ID: v.ID, Name: "n", Geometry: namedOpenGeo, Format: layout.VolumeFormat})
		},
	}
	for name, run := range rows {
		w.reset()
		if err := run(); !errors.Is(err, ErrNamedVolume) {
			t.Errorf("%s on a named store: %v; want ErrNamedVolume", name, err)
		}
		if got := w.sent(); len(got) != 0 || !bytes.Equal(record, recordBytes(ff, "n")) {
			t.Errorf("%s sent %v or changed the published record", name, got)
		}
	}
	// The named create over the published name: its one exclusive create is
	// refused by the store (the name is taken); it answers by what is there
	// and sends nothing else. THE ANSWER (the one classification of
	// a taken name): REFUSED, the name holds a published image; it was EXISTS
	// while nothing could publish: EXISTS says "your volume is there to
	// attach", which is false of an image.
	w.reset()
	again, err := cat.CreateNamed(ctx, "n", namedOpenGeo)
	if !errors.Is(err, layout.ErrPublished) || again.Outcome != "" || again.State != layout.StatePublished || again.Ref.ID != v.ID {
		t.Fatalf("a create over the published name: %+v %v; want refused: the name holds a published image (the record there shown: the same id, published)", again, err)
	}
	for _, sent := range w.sent() {
		if !strings.HasPrefix(sent, "create ") {
			t.Errorf("a create over the published name sent %q", sent)
		}
	}
	if !bytes.Equal(record, recordBytes(ff, "n")) {
		t.Fatal("a create over the published name changed the record")
	}
	// A write that bypasses the kernel is not possible from product code (the
	// census: the store's UpdateHead has ONE caller, the kernel's transition,
	// besides the startup probe's own disposable record). The kernel's refusal
	// on this very record:
	w.reset()
	if _, err := layout.RunClaim(ctx, s, okClaimLease{}, layout.HolderID{Epoch: 1, Holder: "a", ClaimID: "k"}); err == nil {
		t.Fatal("a claim of a published record landed")
	}
	if got := w.sent(); len(got) != 0 || !bytes.Equal(record, recordBytes(ff, "n")) || pub.State != layout.StatePublished {
		t.Fatalf("a refused claim sent %v", got)
	}
}

// THE RETIRE CENSUS: retention's record write,
// the retire cause, has exactly these writers and these callers. The
// unnamed retire (RetireSnapshotAt) carries no named check of its own: on a
// named record only Retain's named branch keeps it away, so the counts are
// the guard. Retain has TWO product callers (the holder's maintenance pass
// and the CLI's retain, whose ref is resolved at the master and so never a
// 1.2 named record); the retire cause is written by the named function and
// the two unnamed ones, each called from Retain's own branch only.
var retireDeclaration = regexp.MustCompile(`func\s+(\([^)]*\)\s*)?[A-Za-z_][A-Za-z0-9_]*\(`)

func TestRetireCensus(t *testing.T) {
	want := map[string]int{
		"cmd/blockvolume/chunk_maintenance.go .Retain(":                       1,
		"cmd/sw-block/chunk_b.go .Retain(":                                    1,
		"core/frontend/chunkstore/layout/named_delete.go CauseSnapshotRetire": 1,
		"core/frontend/chunkstore/layout/snapshots.go CauseSnapshotRetire":    2,
		"core/frontend/chunkstore/retain_b.go RunRetireNamedSnapshotAt(":      1,
		"core/frontend/chunkstore/retain_b.go RunRetireSnapshotAt(":           1,
		"core/frontend/chunkstore/layout/head_cause.go CauseSnapshotRetire":   2, // its declaration and the cause list
	}
	spellings := []string{".Retain(", "CauseSnapshotRetire", "RunRetireNamedSnapshotAt(", "RunRetireSnapshotAt(", "RunRetireSnapshot("}
	got := map[string]int{}
	root := filepath.Join("..", "..", "..")
	for _, top := range []string{"core", "cmd"} {
		_ = filepath.Walk(filepath.Join(root, top), func(p string, info os.FileInfo, err error) error {
			if err != nil || info.IsDir() || !strings.HasSuffix(p, ".go") || strings.HasSuffix(p, "_test.go") {
				return nil
			}
			b, rerr := os.ReadFile(p)
			if rerr != nil {
				t.Fatal(rerr)
			}
			rel, _ := filepath.Rel(root, p)
			for _, line := range strings.Split(string(b), "\n") {
				code, _, _ := strings.Cut(line, "//")
				// A declaration's own name is not a call; a call on the same
				// line (a one-line function) still counts.
				code = retireDeclaration.ReplaceAllString(code, "func ")
				for _, n := range spellings {
					if c := strings.Count(code, n); c > 0 {
						got[filepath.ToSlash(rel)+" "+n] += c
					}
				}
			}
			return nil
		})
	}
	var bad []string
	for k, n := range got {
		if want[k] != n {
			bad = append(bad, fmt.Sprintf("found %s x%d; pinned x%d", k, n, want[k]))
		}
	}
	for k, n := range want {
		if got[k] == 0 {
			bad = append(bad, fmt.Sprintf("pinned %s x%d; gone", k, n))
		}
	}
	sort.Strings(bad)
	if len(bad) != 0 {
		t.Fatalf("retention's writers or callers changed: a new caller of Retain or a new writer of the retire cause needs its class here (a named record is retired only by RetireNamedSnapshotAt):\n%s", strings.Join(bad, "\n"))
	}
	// THE CLI's REFERENCE KIND: counts alone would not see the CLI's call
	// switched to a named reference. Its retain resolves an UNNAMED reference
	// (by name at the master: vol.ref), its one assignment to ref; the body
	// builds no reference of its own and opens nothing by name, and the file
	// never calls OpenNamed.
	b, err := os.ReadFile(filepath.Join(root, "cmd", "sw-block", "chunk_b.go"))
	if err != nil {
		t.Fatal(err)
	}
	src := string(b)
	if strings.Contains(src, "OpenNamed(") {
		t.Fatal("cmd/sw-block/chunk_b.go calls OpenNamed: the CLI's retain could take the named path")
	}
	start := strings.Index(src, "func chunkRetain(")
	if start < 0 {
		t.Fatal("chunkRetain is gone from cmd/sw-block/chunk_b.go: class its successor here")
	}
	body := src[start:]
	if end := strings.Index(body[1:], "\nfunc "); end >= 0 {
		body = body[:end+1]
	}
	if n := strings.Count(body, "ref, err = "); n != 1 || !strings.Contains(body, `ref, err = vol.ref("volume")`) {
		t.Fatalf("the CLI's retain assigns its reference %d times or not from vol.ref (the master's unnamed resolve)", n)
	}
	for _, named := range []string{"VolumeRef{", "Named", "named"} {
		if strings.Contains(body, named) {
			t.Fatalf("the CLI's retain mentions %q: it must build only the unnamed reference vol.ref resolves", named)
		}
	}
	if !strings.Contains(body, "cat.Retain(ctx, ref, ") {
		t.Fatal("the CLI's retain no longer passes vol.ref's reference to Retain")
	}
}
