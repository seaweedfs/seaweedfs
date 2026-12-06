package chunkstore

// The filer contract suite: one table of cells, each a behaviour of the layer
// below that the block relies on, run on every target that claims to be that
// layer. Target "mem" (MemFiler) runs always; target "weed" (a real filer)
// runs under the chunkstore_integration tag with CHUNKSTORE_WEED set
// (contract_suite_weed_integration_test.go). A divergence between the two is
// a defect of the fake: it is fixed before a test that uses the fake counts
// as evidence for the row.
//
// Each cell names the environment row it covers:
//   - C: the seam's shape (lookup, create, update, list, delete, the
//     missing-entry and absent-key rules), remote.go Filer;
//   - CAS: UpdateEntry/DeleteEntry with expected extended values;
//   - E1: late chunk free; the entry is the only liveness truth;
//   - E2: a mutation applied after its caller's deadline;
//   - E5: a full store answers a typed capacity refusal;
//   - E8: the IF_CHUNKS_EQUAL write condition.
//
// A cell that needs a mode the target lacks fails on a fake (a fake without
// the mode is "fake: immediate" and proves nothing for the row) and skips on
// a real target that cannot provide it yet.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// contractTarget is one implementation of the layer below plus the hooks the
// cells need to drive its timing and capacity.
type contractTarget struct {
	name string
	// fake: an in-repo stand-in. A fake must provide every mode below.
	fake  bool
	filer Filer
	// cond is the IF_CHUNKS_EQUAL side (nil: the target cannot send it).
	cond ChunkConditionFiler
	// blobs stores the chunk payloads the entries reference (nil: none).
	blobs Blobs
	// flushFrees frees every chunk the target has queued for a late free.
	// nil on a real filer: cells poll a bounded time instead.
	flushFrees func()
	// lateFreeHeld: a dropped chunk stays readable until flushFrees, so the
	// late-free window can be shown, not only allowed.
	lateFreeHeld bool
	// applyAfterDeadline arms the next n mutations to be applied while the
	// caller only sees its deadline pass (nil: not available).
	applyAfterDeadline func(n int)
	// capped returns blobs of a separate store with a small capacity, so a
	// few puts fill it (nil: not available).
	capped func(t *testing.T) Blobs
}

type contractCell struct {
	name string
	run  func(t *testing.T, tg contractTarget, dir string)
}

// contractCells is the table. Keep each cell's name prefixed with its row.
var contractCells = []contractCell{
	{"C_LookupCreateList", cellLookupCreateList},
	{"C_UpdateMissing", cellUpdateMissing},
	{"C_DeleteMissing", cellDeleteMissing},
	{"CAS_ExpectedExtended", cellExpectedExtended},
	{"E8_IfChunksEqual", cellIfChunksEqual},
	{"E1_LateFreeAfterDelete", cellLateFreeAfterDelete},
	{"E1_LateFreeAfterDroppingUpdate", cellLateFreeAfterDroppingUpdate},
	{"E5_CapacityRefusal", cellCapacityRefusal},
	{"E2_UpdateAppliedAfterDeadline", cellUpdateAppliedAfterDeadline},
	{"E2_DeleteAppliedAfterDeadline", cellDeleteAppliedAfterDeadline},
}

// runContractSuite runs every cell on targets built by open, one target per
// cell, each cell in its own directory.
func runContractSuite(t *testing.T, open func(t *testing.T) contractTarget) {
	for _, c := range contractCells {
		t.Run(c.name, func(t *testing.T) {
			tg := open(t)
			c.run(t, tg, "/contract/"+tg.name+"/"+c.name)
		})
	}
}

// memContractTarget is MemFiler as a contract target. The modes are found
// by their method sets so the suite reports a missing mode as a cell failure.
func memContractTarget(t *testing.T) contractTarget {
	m := NewMemFiler()
	tg := contractTarget{name: "mem", fake: true, filer: m}
	var x any = m
	if c, ok := x.(ChunkConditionFiler); ok {
		tg.cond = c
	}
	if b, ok := x.(interface{ Blobs() Blobs }); ok {
		tg.blobs = b.Blobs()
	}
	if lf, ok := x.(interface {
		SetFreeDelay(time.Duration)
		FlushFrees()
	}); ok {
		lf.SetFreeDelay(-1) // held until flushed
		tg.flushFrees = lf.FlushFrees
		tg.lateFreeHeld = true
	}
	if a, ok := x.(interface{ ApplyAfterDeadline(n int) }); ok {
		tg.applyAfterDeadline = a.ApplyAfterDeadline
	}
	if _, ok := x.(interface{ SetCap(int64, int) }); ok {
		tg.capped = func(t *testing.T) Blobs {
			c := NewMemFiler()
			var y any = c
			y.(interface{ SetCap(int64, int) }).SetCap(1<<20, 0)
			return y.(interface{ Blobs() Blobs }).Blobs()
		}
	}
	return tg
}

func TestFilerContract_Mem(t *testing.T) {
	runContractSuite(t, memContractTarget)
}

// needMode fails a fake that lacks a mode and skips a real target.
func needMode(t *testing.T, tg contractTarget, mode string) {
	t.Helper()
	if tg.fake {
		t.Fatalf("%s: the fake lacks the %s mode; without it the fake is \"fake: immediate\" and no evidence for this row", tg.name, mode)
	}
	t.Skipf("%s: %s is not available on this target", tg.name, mode)
}

func ctCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// ctEntry is a file entry with extended values and one chunk per fid, laid
// end to end so no chunk covers another.
func ctEntry(name string, ext map[string]string, fids ...string) *filerpb.Entry {
	e := &filerpb.Entry{Name: name, Attributes: &filerpb.FuseAttributes{FileMode: 0o644, Mtime: time.Now().Unix(), Crtime: time.Now().Unix()}}
	if ext != nil {
		e.Extended = map[string][]byte{}
		for k, v := range ext {
			e.Extended[k] = []byte(v)
		}
	}
	var off int64
	for _, f := range fids {
		e.Chunks = append(e.Chunks, &filerpb.FileChunk{FileId: f, Offset: off, Size: 8})
		off += 8
	}
	e.Attributes.FileSize = uint64(off)
	return e
}

func ctExp(kv ...string) map[string][]byte {
	m := map[string][]byte{}
	for i := 0; i+1 < len(kv); i += 2 {
		m[kv[i]] = []byte(kv[i+1])
	}
	return m
}

func ctMustCreate(t *testing.T, tg contractTarget, dir string, e *filerpb.Entry) {
	t.Helper()
	if err := tg.filer.CreateEntry(ctCtx(t), dir, e, true); err != nil {
		t.Fatalf("create %s/%s: %v", dir, e.GetName(), err)
	}
}

func ctLookupExt(t *testing.T, tg contractTarget, dir, name, key string) string {
	t.Helper()
	e, err := tg.filer.LookupEntry(ctCtx(t), dir, name)
	if err != nil {
		t.Fatalf("lookup %s/%s: %v", dir, name, err)
	}
	return string(e.GetExtended()[key])
}

func ctNames(es []*filerpb.Entry) []string {
	out := make([]string, 0, len(es))
	for _, e := range es {
		out = append(out, e.GetName())
	}
	return out
}

// ctPut stores 8 bytes and returns the fid.
func ctPut(t *testing.T, tg contractTarget, tag string) string {
	t.Helper()
	fid, err := tg.blobs.Put(ctCtx(t), []byte(fmt.Sprintf("%-8.8s", tag)))
	if err != nil {
		t.Fatalf("put %s: %v", tag, err)
	}
	return fid
}

// ctFreed waits until a read of fid answers ErrBlobNotFound: on a fake by
// flushing its queue, on a real filer by polling its deletion loop (1123 ms
// a round) for a bounded time.
func ctFreed(t *testing.T, tg contractTarget, fid string) {
	t.Helper()
	if tg.flushFrees != nil {
		tg.flushFrees()
	}
	deadline := time.Now().Add(60 * time.Second)
	for {
		_, err := tg.blobs.Get(ctCtx(t), fid)
		if errors.Is(err, ErrBlobNotFound) {
			return
		}
		if tg.flushFrees != nil || time.Now().After(deadline) {
			t.Fatalf("%s: the dropped chunk %s was never freed: read answered %v", tg.name, fid, err)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// ctLive asserts fid reads back.
func ctLive(t *testing.T, tg contractTarget, fid, why string) {
	t.Helper()
	if _, err := tg.blobs.Get(ctCtx(t), fid); err != nil {
		t.Fatalf("%s: %s: read of %s: %v", tg.name, why, fid, err)
	}
}

// ctIsDeadline is how the product recognises a request that ran out of
// time (maintenance_request.go): the context's error or gRPC's code.
func ctIsDeadline(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded
}

// C: lookup, exclusive and plain create, and name-ordered listing of one
// directory's children (remote.go Filer).
func cellLookupCreateList(t *testing.T, tg contractTarget, dir string) {
	ctx := ctCtx(t)
	f := tg.filer
	if _, err := f.LookupEntry(ctx, dir, "a"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("lookup of a missing entry: %v, want ErrNotFound", err)
	}
	if l, err := f.ListEntries(ctx, dir, "", "", 0); err != nil || len(l) != 0 {
		t.Fatalf("list of a missing directory: %v %v, want empty", ctNames(l), err)
	}
	for _, n := range []string{"b", "a", "c", "xa"} {
		ctMustCreate(t, tg, dir, ctEntry(n, map[string]string{"k": "1"}))
	}
	ctMustCreate(t, tg, dir+"/sub", ctEntry("y", nil))
	if err := f.CreateEntry(ctx, dir, ctEntry("a", map[string]string{"k": "2"}), true); !errors.Is(err, ErrExists) {
		t.Fatalf("exclusive create over an entry: %v, want ErrExists", err)
	}
	if got := ctLookupExt(t, tg, dir, "a", "k"); got != "1" {
		t.Fatalf("a refused exclusive create changed the entry: k=%q", got)
	}
	// A plain create is an upsert on the filer.
	if err := f.CreateEntry(ctx, dir, ctEntry("a", map[string]string{"k": "2"}), false); err != nil {
		t.Fatalf("plain create over an entry: %v", err)
	}
	if got := ctLookupExt(t, tg, dir, "a", "k"); got != "2" {
		t.Fatalf("plain create over an entry: k=%q, want 2", got)
	}
	files := func(es []*filerpb.Entry) []string {
		var out []string
		for _, e := range es {
			if e.GetName() != "sub" { // a real filer lists the made parent too
				out = append(out, e.GetName())
			}
		}
		return out
	}
	l, err := f.ListEntries(ctx, dir, "", "", 0)
	if got := strings.Join(files(l), ","); err != nil || got != "a,b,c,xa" {
		t.Fatalf("list: %q %v, want a,b,c,xa (children only, name order)", got, err)
	}
	l, err = f.ListEntries(ctx, dir, "", "a", 2)
	if got := strings.Join(ctNames(l), ","); err != nil || got != "b,c" {
		t.Fatalf("list after a, limit 2: %q %v, want b,c", got, err)
	}
	l, err = f.ListEntries(ctx, dir, "x", "", 0)
	if got := strings.Join(ctNames(l), ","); err != nil || got != "xa" {
		t.Fatalf("list prefix x: %q %v, want xa", got, err)
	}
	// The filer trims one trailing slash from the listed directory
	// (weed/filer/filer_search.go StreamListDirectoryEntries).
	l, err = f.ListEntries(ctx, dir+"/", "", "", 0)
	if got := strings.Join(files(l), ","); err != nil || got != "a,b,c,xa" {
		t.Fatalf("list %s/: %q %v, want a,b,c,xa", dir, got, err)
	}
}

// C: an update of a missing entry is ErrNotFound, with or without an
// expectation (the filer answers NotFound before it checks expected).
func cellUpdateMissing(t *testing.T, tg contractTarget, dir string) {
	ctx := ctCtx(t)
	if err := tg.filer.UpdateEntry(ctx, dir, ctEntry("m", nil), nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unconditional update of a missing entry: %v, want ErrNotFound", err)
	}
	if err := tg.filer.UpdateEntry(ctx, dir, ctEntry("m", nil), ctExp("k", "1")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("conditional update of a missing entry: %v, want ErrNotFound", err)
	}
	if _, err := tg.filer.LookupEntry(ctx, dir, "m"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a refused update created the entry: %v", err)
	}
}

// C: remote.go DeleteEntry: an unconditional delete of a missing entry
// succeeds; a conditional one (any non-empty expected, even an expected
// empty value) is ErrPrecondition (the filer cannot read the entry it is
// asked to check).
func cellDeleteMissing(t *testing.T, tg contractTarget, dir string) {
	ctx := ctCtx(t)
	if err := tg.filer.DeleteEntry(ctx, dir, "m", nil); err != nil {
		t.Fatalf("unconditional delete of a missing entry: %v, want success", err)
	}
	if err := tg.filer.DeleteEntry(ctx, dir, "m", ctExp("k", "1")); !errors.Is(err, ErrPrecondition) {
		t.Fatalf("conditional delete of a missing entry: %v, want ErrPrecondition", err)
	}
	if err := tg.filer.DeleteEntry(ctx, dir, "m", ctExp("k", "")); !errors.Is(err, ErrPrecondition) {
		t.Fatalf("delete of a missing entry expecting an absent key: %v, want ErrPrecondition", err)
	}
	// Deleting twice: the second, unconditional, still succeeds.
	ctMustCreate(t, tg, dir, ctEntry("d", nil))
	for i := 0; i < 2; i++ {
		if err := tg.filer.DeleteEntry(ctx, dir, "d", nil); err != nil {
			t.Fatalf("unconditional delete #%d: %v", i+1, err)
		}
	}
}

// CAS: UpdateEntry and DeleteEntry apply only when every expected extended
// value holds (layout_store.go writes HEAD this way). The absent-key rule:
// an expected empty value matches an absent key, a non-empty one does not
// (weed/server/filer_grpc_server.go validateUpdateEntryPreconditions).
func cellExpectedExtended(t *testing.T, tg contractTarget, dir string) {
	ctx := ctCtx(t)
	f := tg.filer
	ctMustCreate(t, tg, dir, ctEntry("h", map[string]string{"gen": "1", "mark": ""}))
	next := ctEntry("h", map[string]string{"gen": "2", "mark": ""})
	if err := f.UpdateEntry(ctx, dir, next, ctExp("gen", "9")); !errors.Is(err, ErrPrecondition) {
		t.Fatalf("update expecting a wrong value: %v, want ErrPrecondition", err)
	}
	if got := ctLookupExt(t, tg, dir, "h", "gen"); got != "1" {
		t.Fatalf("a refused update applied: gen=%q", got)
	}
	if err := f.UpdateEntry(ctx, dir, next, ctExp("gen", "1")); err != nil {
		t.Fatalf("update expecting the stored value: %v", err)
	}
	if got := ctLookupExt(t, tg, dir, "h", "gen"); got != "2" {
		t.Fatalf("update expecting the stored value: gen=%q, want 2", got)
	}
	cases := []struct {
		why      string
		expected map[string][]byte
		ok       bool
	}{
		{"an absent key expected empty", ctExp("gen", "2", "absent", ""), true},
		{"an absent key expected non-empty", ctExp("gen", "2", "absent", "x"), false},
		{"a present empty value expected empty", ctExp("gen", "2", "mark", ""), true},
		{"a present non-empty value expected empty", ctExp("gen", ""), false},
	}
	for _, c := range cases {
		err := f.UpdateEntry(ctx, dir, next, c.expected)
		if c.ok && err != nil {
			t.Fatalf("update with %s: %v, want applied", c.why, err)
		}
		if !c.ok && !errors.Is(err, ErrPrecondition) {
			t.Fatalf("update with %s: %v, want ErrPrecondition", c.why, err)
		}
	}
	if err := f.DeleteEntry(ctx, dir, "h", ctExp("gen", "1")); !errors.Is(err, ErrPrecondition) {
		t.Fatalf("delete expecting a wrong value: %v, want ErrPrecondition", err)
	}
	if _, err := f.LookupEntry(ctx, dir, "h"); err != nil {
		t.Fatalf("a refused delete removed the entry: %v", err)
	}
	if err := f.DeleteEntry(ctx, dir, "h", ctExp("gen", "2", "absent", "")); err != nil {
		t.Fatalf("delete expecting the stored values: %v", err)
	}
	if _, err := f.LookupEntry(ctx, dir, "h"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("lookup after delete: %v, want ErrNotFound", err)
	}
}

// E8: UpdateEntryIfChunks applies only when the stored chunk fids equal the
// given ones as a multiset and every expected value holds; the open-time
// probe's deliberately failing write is one of the refused cases.
func cellIfChunksEqual(t *testing.T, tg contractTarget, dir string) {
	if tg.cond == nil {
		needMode(t, tg, "IF_CHUNKS_EQUAL")
	}
	if tg.blobs == nil {
		needMode(t, tg, "blobs")
	}
	ctx := ctCtx(t)
	a, b := ctPut(t, tg, "a"), ctPut(t, tg, "b")
	ctMustCreate(t, tg, dir, ctEntry("h", map[string]string{"gen": "1"}, a))
	next := ctEntry("h", map[string]string{"gen": "2"}, b)
	refused := []struct {
		why      string
		expected map[string][]byte
		fids     []string
	}{
		{"other chunks", ctExp("gen", "1"), []string{b}},
		{"no chunks", ctExp("gen", "1"), nil},
		{"one chunk too many", ctExp("gen", "1"), []string{a, a}},
		{"equal chunks but a wrong expected value", ctExp("gen", "9"), []string{a}},
	}
	for _, c := range refused {
		if err := tg.cond.UpdateEntryIfChunks(ctx, dir, next, c.expected, c.fids); !errors.Is(err, ErrPrecondition) {
			t.Fatalf("IF_CHUNKS_EQUAL with %s: %v, want ErrPrecondition", c.why, err)
		}
		e, err := tg.filer.LookupEntry(ctx, dir, "h")
		if err != nil || string(e.GetExtended()["gen"]) != "1" || !fidsEqual(entryFids(e), []string{a}) {
			t.Fatalf("a refused IF_CHUNKS_EQUAL (%s) changed the entry: %v %v", c.why, e, err)
		}
	}
	if err := tg.cond.UpdateEntryIfChunks(ctx, dir, next, ctExp("gen", "1"), []string{a}); err != nil {
		t.Fatalf("IF_CHUNKS_EQUAL with the stored chunks: %v", err)
	}
	e, err := tg.filer.LookupEntry(ctx, dir, "h")
	if err != nil || string(e.GetExtended()["gen"]) != "2" || !fidsEqual(entryFids(e), []string{b}) {
		t.Fatalf("IF_CHUNKS_EQUAL with the stored chunks did not apply: %v %v", e, err)
	}
	if err := tg.cond.UpdateEntryIfChunks(ctx, dir, ctEntry("missing", nil), nil, nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("IF_CHUNKS_EQUAL on a missing entry: %v, want ErrNotFound", err)
	}
}

// E1: a deleted entry is gone at once, but its chunks are freed later: a
// read by fid may still succeed in between, so it never proves a chunk live.
// The entry is the liveness truth.
func cellLateFreeAfterDelete(t *testing.T, tg contractTarget, dir string) {
	if tg.blobs == nil {
		needMode(t, tg, "blobs")
	}
	if tg.flushFrees == nil && tg.fake {
		needMode(t, tg, "late free")
	}
	ctx := ctCtx(t)
	a := ctPut(t, tg, "a")
	ctMustCreate(t, tg, dir, ctEntry("o", nil, a))
	if err := tg.filer.DeleteEntry(ctx, dir, "o", nil); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, err := tg.filer.LookupEntry(ctx, dir, "o"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("lookup right after delete: %v, want ErrNotFound (the entry goes at once)", err)
	}
	if tg.lateFreeHeld {
		ctLive(t, tg, a, "a deleted entry's chunk before the free queue runs (the late-free window)")
	}
	ctFreed(t, tg, a)
}

// E1: chunks an UpdateEntry (or a plain create over an entry) drops are
// queued and freed later too; the chunks the entry keeps stay live.
func cellLateFreeAfterDroppingUpdate(t *testing.T, tg contractTarget, dir string) {
	if tg.blobs == nil {
		needMode(t, tg, "blobs")
	}
	if tg.flushFrees == nil && tg.fake {
		needMode(t, tg, "late free")
	}
	ctx := ctCtx(t)
	a, b, c := ctPut(t, tg, "a"), ctPut(t, tg, "b"), ctPut(t, tg, "c")
	ctMustCreate(t, tg, dir, ctEntry("o", nil, a, b))
	if err := tg.filer.UpdateEntry(ctx, dir, ctEntry("o", nil, b), nil); err != nil {
		t.Fatalf("update dropping a chunk: %v", err)
	}
	e, err := tg.filer.LookupEntry(ctx, dir, "o")
	if err != nil || !fidsEqual(entryFids(e), []string{b}) {
		t.Fatalf("lookup after the dropping update: %v %v, want chunks [%s]", e, err, b)
	}
	if tg.lateFreeHeld {
		ctLive(t, tg, a, "a dropped chunk before the free queue runs (the late-free window)")
	}
	ctFreed(t, tg, a)
	ctLive(t, tg, b, "a chunk the entry still lists")
	// A plain create over the entry replaces its chunk list the same way.
	if err := tg.filer.CreateEntry(ctx, dir, ctEntry("o", nil, c), false); err != nil {
		t.Fatalf("plain create over the entry: %v", err)
	}
	if tg.lateFreeHeld {
		ctLive(t, tg, b, "a chunk a create replaced, before the free queue runs")
	}
	ctFreed(t, tg, b)
	ctLive(t, tg, c, "a chunk the entry still lists")
}

// E5: a full store refuses a put with storage.ErrChunkRemoteFull, the typed
// capacity answer, carrying the filer's own text, not a timeout.
func cellCapacityRefusal(t *testing.T, tg contractTarget, dir string) {
	if tg.capped == nil {
		needMode(t, tg, "capacity cap")
	}
	b := tg.capped(t)
	obj := make([]byte, 256<<10)
	deadline := time.Now().Add(2 * time.Minute)
	var others []string
	for i := 0; ; i++ {
		if time.Now().After(deadline) || i > 4096 {
			t.Fatalf("%s: the store never answered full after %d objects; other errors: %q", tg.name, i, others)
		}
		obj[0], obj[1] = byte(i), byte(i>>8)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, err := b.Put(ctx, obj)
		cancel()
		if err == nil {
			continue
		}
		if errors.Is(err, storage.ErrChunkRemoteFull) {
			if !strings.Contains(strings.ToLower(err.Error()), seaweedNoFreeVolumes) {
				t.Fatalf("a full store's refusal lacks the filer's text %q: %v", seaweedNoFreeVolumes, err)
			}
			if ctIsDeadline(err) {
				t.Fatalf("a full store's refusal reads as a timeout: %v", err)
			}
			t.Logf("full after %d objects: %v", i, err)
			return
		}
		if len(others) < 8 {
			others = append(others, err.Error())
		}
	}
}

// E2: a mutation whose caller saw its deadline pass may still be applied: a
// timeout is UNKNOWN until a read names its effect, and the same conditional
// write repeated is refused by the effect it already had.
func cellUpdateAppliedAfterDeadline(t *testing.T, tg contractTarget, dir string) {
	if tg.applyAfterDeadline == nil {
		needMode(t, tg, "apply-after-deadline")
	}
	ctMustCreate(t, tg, dir, ctEntry("h", map[string]string{"gen": "1"}))
	tg.applyAfterDeadline(1)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	err := tg.filer.UpdateEntry(ctx, dir, ctEntry("h", map[string]string{"gen": "2"}), ctExp("gen", "1"))
	if !ctIsDeadline(err) {
		t.Fatalf("an update applied after its deadline: the caller saw %v, want DeadlineExceeded", err)
	}
	if errors.Is(err, ErrPrecondition) || errors.Is(err, ErrNotFound) {
		t.Fatalf("a timed-out update reads as a verdict: %v", err)
	}
	if got := ctLookupExt(t, tg, dir, "h", "gen"); got != "2" {
		t.Fatalf("the read after a timed-out update: gen=%q, want 2 (applied)", got)
	}
	if err := tg.filer.UpdateEntry(ctCtx(t), dir, ctEntry("h", map[string]string{"gen": "2"}), ctExp("gen", "1")); !errors.Is(err, ErrPrecondition) {
		t.Fatalf("repeating the timed-out conditional update: %v, want ErrPrecondition", err)
	}
}

// E2: the same for a conditional delete.
func cellDeleteAppliedAfterDeadline(t *testing.T, tg contractTarget, dir string) {
	if tg.applyAfterDeadline == nil {
		needMode(t, tg, "apply-after-deadline")
	}
	ctMustCreate(t, tg, dir, ctEntry("h", map[string]string{"gen": "1"}))
	tg.applyAfterDeadline(1)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	err := tg.filer.DeleteEntry(ctx, dir, "h", ctExp("gen", "1"))
	if !ctIsDeadline(err) {
		t.Fatalf("a delete applied after its deadline: the caller saw %v, want DeadlineExceeded", err)
	}
	if _, err := tg.filer.LookupEntry(ctCtx(t), dir, "h"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("the read after a timed-out delete: %v, want ErrNotFound (applied)", err)
	}
	if err := tg.filer.DeleteEntry(ctCtx(t), dir, "h", ctExp("gen", "1")); !errors.Is(err, ErrPrecondition) {
		t.Fatalf("repeating the timed-out conditional delete: %v, want ErrPrecondition", err)
	}
}
