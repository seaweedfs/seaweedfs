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
//   - E8: the IF_CHUNKS_EQUAL write condition;
//   - E9: an assign whose replica placement the topology cannot hold.
//
// A cell that needs a mode the target lacks fails on a fake (a fake without
// the mode is "fake: immediate" and proves nothing for the row) and skips on
// a real target that cannot provide it yet.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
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
	// appliedAt is when the target finished applying the last armed
	// mutation, as the target saw it (zero: none yet; nil: not available).
	appliedAt func() time.Time
	// capped returns a separate store with a small capacity, so a few puts
	// fill it: its blobs and its own filer (nil: not available).
	capped func(t *testing.T) cappedStore
	// topology returns a separate store on three volume servers, one in each
	// of rackA, rackB and rackC, whose puts ask for placement 020: one copy
	// in each of three racks (nil: not available).
	topology func(t *testing.T, kind topologyKind) contractTopology
}

// cappedStore is a separate small store: the filer of its metadata and the
// blobs that fill its capacity.
type cappedStore struct {
	filer Filer
	blobs Blobs
	// vacuum compacts the store's volumes now, giving back the room of
	// deleted chunks (nil: the target cannot vacuum on demand).
	vacuum func()
}

type topologyKind int

const (
	// topologyRackLoss: free slots on every server; rackC can be stopped.
	topologyRackLoss topologyKind = iota
	// topologySlotFull: the placement fits but few slots: a few puts take
	// every slot.
	topologySlotFull
)

// contractTopology is a store whose puts ask for one copy in each of three
// racks (replication 020).
//
// Three copies, because degraded growth never goes below two copies
// (weed/topology/volume_growth_degraded.go degradedGrowthMinCopies, and
// degradedPlacements tries totals from copies-1 down to that minimum): a
// placement of two copies, such as 010, can never degrade. With rackC
// down, 020 degrades to 010 over rackA and rackB.
type contractTopology struct {
	blobs Blobs
	// assign asks for a volume to write to, with no upload (the filer's
	// AssignVolume, as a put's first step): refused is the store's own
	// answer refusing it (nil: a volume was assigned); err is a call that
	// got no answer, never a refusal (nil hook: not available).
	assign func(t *testing.T) (refused, err error)
	// copyRacks names the rack of each copy of fid's volume, read until it
	// names want copies (a replica registers by heartbeat) or a bound.
	copyRacks func(t *testing.T, fid string, want int) []string
	// stopRackC stops rackC's only volume server.
	stopRackC func(t *testing.T)
	// degradedGrowth: the store grows a volume with fewer copies (at least
	// two) when the topology cannot hold the placement (SeaweedFS #13178,
	// in no release up to 4.56). Decided by the store's ancestry, never by
	// a version string.
	degradedGrowth bool
}

type contractCell struct {
	name string
	run  func(t *testing.T, tg contractTarget, dir string)
}

// contractCells is the table. Keep each cell's name prefixed with its row.
var contractCells = []contractCell{
	{"C_LookupCreateList", cellLookupCreateList},
	{"C_ParentDirectories", cellParentDirectories},
	{"C_CreateKeepsEntryType", cellCreateKeepsEntryType},
	{"C_ChildUnderFilePromotesIt", cellChildUnderFilePromotesIt},
	{"C_UpdateMissing", cellUpdateMissing},
	{"C_DeleteMissing", cellDeleteMissing},
	{"CAS_ExpectedExtended", cellExpectedExtended},
	{"E8_IfChunksEqual", cellIfChunksEqual},
	{"CAS_RepairDeleteIntent", cellRepairDeleteIntent},
	{"E1_LateFreeAfterDelete", cellLateFreeAfterDelete},
	{"E1_LateFreeAfterDroppingUpdate", cellLateFreeAfterDroppingUpdate},
	{"E5_CapacityRefusal", cellCapacityRefusal},
	{"E5_DeleteKeepsStoreFull", cellDeleteKeepsStoreFull},
	{"E5_FullStoreMetadata", cellFullStoreMetadata},
	{"E5_FullStoreProbeUnderAssignLoad", cellFullStoreProbeUnderAssignLoad},
	{"E2_UpdateAppliedAfterDeadline", cellUpdateAppliedAfterDeadline},
	{"E2_DeleteAppliedAfterDeadline", cellDeleteAppliedAfterDeadline},
	{"E9_RackLossAssign", cellRackLossAssign},
	{"E9_SlotCapacityTwin", cellSlotCapacityTwin},
}

// runContractSuite runs every cell on targets built by open, one target per
// cell, each cell in its own directory.
func runContractSuite(t *testing.T, open func(t *testing.T) contractTarget) {
	runContractCells(t, "", open)
}

// runContractCells runs the cells whose name starts with prefix.
func runContractCells(t *testing.T, prefix string, open func(t *testing.T) contractTarget) {
	for _, c := range contractCells {
		if !strings.HasPrefix(c.name, prefix) {
			continue
		}
		t.Run(c.name, func(t *testing.T) {
			tg := open(t)
			c.run(t, tg, "/contract/"+tg.name+"/"+c.name)
		})
	}
}

// memContractTarget is MemFiler as a contract target. The modes are found
// by their method sets so the suite reports a missing mode as a cell failure.
func memContractTarget(t *testing.T) contractTarget {
	return memContractTargetWith(t, false, "")
}

// memTopology is the fake's topology mode, found by its method set.
type memTopology interface {
	SetTopology(racks []string, copies int, degradedGrowth bool)
	CopyRacks(fid string) []string
}

// memContractTargetWith is the mem target; degradedGrowth sets its
// topology mode to grow with fewer racks, as a store with #13178.
// The fake's assign modes for the E9 deadline controls.
const (
	memAssignUnplaceableWaits = "unplaceable-waits" // a released master: an unplaceable assign waits out the deadline
	memAssignHangsAfterStop   = "hangs-after-stop"  // every assign after rackC stops waits out the deadline
)

func memContractTargetWith(t *testing.T, degradedGrowth bool, assignMode string) contractTarget {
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
	if a, ok := x.(interface{ lateAppliedAt() time.Time }); ok {
		tg.appliedAt = a.lateAppliedAt
	}
	if _, ok := x.(interface{ SetCap(int64, int) }); ok {
		tg.capped = func(t *testing.T) cappedStore {
			c := NewMemFiler()
			var y any = c
			y.(interface{ SetCap(int64, int) }).SetCap(1<<20, 0)
			s := cappedStore{filer: c, blobs: y.(interface{ Blobs() Blobs }).Blobs()}
			if v, ok := y.(interface{ Vacuum() }); ok {
				s.vacuum = v.Vacuum
			}
			return s
		}
	}
	if _, ok := x.(memTopology); ok {
		tg.topology = func(t *testing.T, kind topologyKind) contractTopology {
			var y any = NewMemFiler()
			mt := y.(memTopology)
			mt.SetTopology([]string{"rackA", "rackB", "rackC"}, 3, degradedGrowth)
			if assignMode == memAssignUnplaceableWaits {
				y.(interface{ SetUnplaceableWaits(bool) }).SetUnplaceableWaits(true)
			}
			if kind == topologySlotFull {
				y.(interface{ SetCap(int64, int) }).SetCap(1<<20, 0)
			}
			tp := contractTopology{
				blobs:     y.(interface{ Blobs() Blobs }).Blobs(),
				copyRacks: func(_ *testing.T, fid string, _ int) []string { return mt.CopyRacks(fid) },
				stopRackC: func(*testing.T) {
					mt.SetTopology([]string{"rackA", "rackB"}, 3, degradedGrowth)
					if assignMode == memAssignHangsAfterStop {
						y.(interface{ SetAssignHangs(bool) }).SetAssignHangs(true)
					}
				},
				degradedGrowth: degradedGrowth,
			}
			// The fake answers every assign itself: it has no transport to
			// fail, but an assign that waits out the caller's deadline gets
			// no answer, as on the wire.
			if a, ok := y.(interface{ assignOnly(size int) error }); ok {
				tp.assign = func(*testing.T) (error, error) {
					if err := a.assignOnly(8); err != nil && ctIsDeadline(err) {
						return nil, err
					} else {
						return err, nil
					}
				}
			}
			return tp
		}
	}
	return tg
}

func TestFilerContract_Mem(t *testing.T) {
	runContractSuite(t, memContractTarget)
}

// The E9 cells again on a fake that grows with fewer racks, as a store
// built with #13178 does.
func TestFilerContract_MemDegradedGrowth(t *testing.T) {
	runContractCells(t, "E9_", func(t *testing.T) contractTarget {
		tg := memContractTargetWith(t, true, "")
		tg.name = "mem-degraded"
		return tg
	})
}

// A deadline is never an E9 pass: a master retrying an unplaceable assign
// until the caller's deadline (the released 4.52 and 4.56) and a filer that
// stops answering every assign after the rack stops look the same to the
// caller, so neither shows the placement refused. On both the cell must
// end UNKNOWN (skipped, with the deadlines recorded), never PASS.
func TestE9DeadlinesAreNeverAPass(t *testing.T) {
	for _, mode := range []string{memAssignUnplaceableWaits, memAssignHangsAfterStop} {
		skipped := false
		t.Run(mode, func(t *testing.T) {
			defer func() { skipped = t.Skipped() }()
			tg := memContractTargetWith(t, false, mode)
			tg.name = "mem-" + mode
			cellRackLossAssign(t, tg, "/contract/"+tg.name+"/E9_RackLossAssign")
		})
		if !skipped {
			t.Errorf("%s: E9 ended without the UNKNOWN skip: deadlines alone earned the cell", mode)
		}
	}
}

// E9's run of refusals on scripted filer answers (r: the master's refusal,
// f: the filer's own timeout, d: the caller's deadline; the tail repeats
// once the script ends): a filer timeout keeps the run, a caller's deadline
// breaks it, and three no-answers in a row end the cell UNKNOWN.
func TestE9RefusalRunAcrossFilerTimeouts(t *testing.T) {
	answers := map[byte]func() (error, error){
		'r': func() (error, error) {
			return filerAssignAnswer("assign volume: No writable volumes: Only has too few racks for the replica placement")
		},
		'f': func() (error, error) {
			return filerAssignAnswer("assign volume: rpc error: code = DeadlineExceeded desc = context deadline exceeded")
		},
		'd': func() (error, error) { return nil, context.DeadlineExceeded },
	}
	for _, c := range []struct {
		name, script string
		tail         byte
		pass         bool
	}{
		{"refusals around filer timeouts", "rfrfr", 'd', true},
		{"three filer timeouts", "rrfff", 'r', false},
		{"a caller deadline breaks the run", "rrdrr", 'd', false},
	} {
		skipped := false
		ok := t.Run(c.name, func(t *testing.T) {
			defer func() { skipped = t.Skipped() }()
			tg := memContractTargetWith(t, false, "")
			tg.name = "mem-scripted"
			open := tg.topology
			tg.topology = func(t *testing.T, kind topologyKind) contractTopology {
				tp := open(t, kind)
				calls := 0
				tp.assign = func(*testing.T) (error, error) {
					a := c.tail
					if calls < len(c.script) {
						a = c.script[calls]
					}
					calls++
					return answers[a]()
				}
				return tp
			}
			cellRackLossAssign(t, tg, "/contract/"+tg.name+"/E9_RackLossAssign")
		})
		if ok && skipped == c.pass {
			t.Errorf("%s (%s then %c): E9 ended skipped=%v, want PASS=%v", c.name, c.script, c.tail, skipped, c.pass)
		}
	}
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

// ctReadsBack requires that fid was put (non-empty) and reads back as want.
func ctReadsBack(t *testing.T, b Blobs, fid string, want []byte, what string) {
	t.Helper()
	if fid == "" {
		t.Fatalf("%s: none: the store refused before any put succeeded", what)
	}
	got, err := b.Get(ctCtx(t), fid)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("%s %s: read back %d bytes, %v; want the %d bytes put", what, fid, len(got), err, len(want))
	}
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

// errFilerAssignTimedOut marks a filer's own assign budget running out
// while its master retried growth: no answer, so it counts toward UNKNOWN,
// but the master's refusals around it still count.
var errFilerAssignTimedOut = errors.New("the filer's assign budget ran out")

func filerAssignTimedOut(msg string) bool {
	return strings.Contains(msg, "DeadlineExceeded") || strings.Contains(msg, context.DeadlineExceeded.Error())
}

// filerAssignAnswer reads the error a filer answered an assign with: its
// own timeout is no answer, anything else is the master's refusal.
func filerAssignAnswer(e string) (refused, err error) {
	if filerAssignTimedOut(e) {
		return nil, fmt.Errorf("chunkstore: assign: %s: %w: %w", e, errFilerAssignTimedOut, context.DeadlineExceeded)
	}
	return assignErr("chunkstore: assign", errors.New(e)), nil
}

func TestE9FilerTimeoutAnswerIsNoRefusal(t *testing.T) {
	for msg, want := range map[string]bool{
		"assign volume: rpc error: code = DeadlineExceeded desc = context deadline exceeded":                              true,
		"assign volume: context deadline exceeded":                                                                        true,
		`assign volume: rpc error: code = ResourceExhausted desc = no writable volumes for {}, volume growth in progress`: false,
		"assign volume: No writable volumes: Only has too few racks for the replica placement":                            false,
	} {
		if got := filerAssignTimedOut(msg); got != want {
			t.Errorf("filerAssignTimedOut(%q) = %v, want %v", msg, got, want)
		}
	}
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
	// The filer made sub, the parent of y, a directory entry of dir.
	l, err := f.ListEntries(ctx, dir, "", "", 0)
	if got := strings.Join(ctNames(l), ","); err != nil || got != "a,b,c,sub,xa" {
		t.Fatalf("list: %q %v, want a,b,c,sub,xa (children only, name order, the made parent included)", got, err)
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
	if got := strings.Join(ctNames(l), ","); err != nil || got != "a,b,c,sub,xa" {
		t.Fatalf("list %s/: %q %v, want a,b,c,sub,xa", dir, got, err)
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
	// Each case writes a new note: an applied update must show it, a refused
	// one must leave the previous note in place.
	note := ""
	for i, c := range cases {
		want := fmt.Sprintf("case-%d", i)
		err := f.UpdateEntry(ctx, dir, ctEntry("h", map[string]string{"gen": "2", "mark": "", "note": want}), c.expected)
		if c.ok && err != nil {
			t.Fatalf("update with %s: %v, want applied", c.why, err)
		}
		if !c.ok && !errors.Is(err, ErrPrecondition) {
			t.Fatalf("update with %s: %v, want ErrPrecondition", c.why, err)
		}
		if c.ok {
			note = want
		}
		if got := ctLookupExt(t, tg, dir, "h", "note"); got != note {
			t.Fatalf("after the update with %s: note=%q, want %q", c.why, got, note)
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
	// Duplicates count: stored [a,a,b] is not [a,b,b] (same length, same
	// set), and it is [b,a,a] (order carries no meaning). ctEntry lays the
	// chunks end to end, so no chunk covers another.
	ctMustCreate(t, tg, dir, ctEntry("m", map[string]string{"gen": "1"}, a, a, b))
	nextM := ctEntry("m", map[string]string{"gen": "2"}, b)
	if err := tg.cond.UpdateEntryIfChunks(ctx, dir, nextM, ctExp("gen", "1"), []string{a, b, b}); !errors.Is(err, ErrPrecondition) {
		t.Fatalf("IF_CHUNKS_EQUAL [a,b,b] on stored [a,a,b]: %v, want ErrPrecondition", err)
	}
	e, err = tg.filer.LookupEntry(ctx, dir, "m")
	if err != nil || string(e.GetExtended()["gen"]) != "1" || !fidsEqual(entryFids(e), []string{a, a, b}) {
		t.Fatalf("a refused IF_CHUNKS_EQUAL [a,b,b] changed the entry: %v %v", e, err)
	}
	if err := tg.cond.UpdateEntryIfChunks(ctx, dir, nextM, ctExp("gen", "1"), []string{b, a, a}); err != nil {
		t.Fatalf("IF_CHUNKS_EQUAL [b,a,a] on stored [a,a,b]: %v, want applied", err)
	}
	e, err = tg.filer.LookupEntry(ctx, dir, "m")
	if err != nil || string(e.GetExtended()["gen"]) != "2" || !fidsEqual(entryFids(e), []string{b}) {
		t.Fatalf("IF_CHUNKS_EQUAL [b,a,a] on stored [a,a,b] did not apply: %v %v", e, err)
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
	if e, err := tg.filer.LookupEntry(ctx, dir, "o"); err != nil || len(e.GetChunks()) != 1 || e.GetChunks()[0].GetFileId() != c {
		t.Fatalf("lookup after the plain create over the entry: %v %v, want chunks [%s]", e, err, c)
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
	ctFillToFull(t, tg, tg.capped(t).blobs)
}

// E5: a full store stays full after a chunk is deleted. A volume's size does
// not shrink when a needle is deleted, only when the volume is vacuumed
// (compacted), so the next put of the same size is still refused. A target
// that can vacuum on demand shows the room come back after it.
func cellDeleteKeepsStoreFull(t *testing.T, tg contractTarget, dir string) {
	if tg.capped == nil {
		needMode(t, tg, "capacity cap")
	}
	s := tg.capped(t)
	fids := ctFillToFull(t, tg, s.blobs)
	victim := fids[0]
	ctx := ctCtx(t)
	if err := s.filer.CreateEntry(ctx, dir, ctEntry("o", nil, victim), true); err != nil {
		t.Fatalf("create an entry of a stored chunk: %v", err)
	}
	if err := s.filer.DeleteEntry(ctx, dir, "o", nil); err != nil {
		t.Fatalf("delete the entry: %v", err)
	}
	// Wait until the chunk is deleted (the filer's deletion queue).
	deadline := time.Now().Add(60 * time.Second)
	for {
		_, err := s.blobs.Get(ctCtx(t), victim)
		if errors.Is(err, ErrBlobNotFound) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: the deleted entry's chunk %s was never deleted: read answered %v", tg.name, victim, err)
		}
		time.Sleep(500 * time.Millisecond)
	}
	obj := make([]byte, ctFillObject)
	obj[0], obj[1] = 0xff, 0xfe
	putCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	fid, err := s.blobs.Put(putCtx, obj)
	cancel()
	if !errors.Is(err, storage.ErrChunkRemoteFull) {
		t.Fatalf("%s: a full store after one chunk was deleted, a put of the same size: fid %q err %v, want storage.ErrChunkRemoteFull (deleted bytes stay counted until a vacuum)", tg.name, fid, err)
	}
	t.Logf("E5 a full store after a delete still refuses: %q", err.Error())
	if s.vacuum == nil {
		if tg.fake {
			needMode(t, tg, "vacuum")
		}
		t.Logf("%s: no on-demand vacuum; the room coming back after one is not shown", tg.name)
		return
	}
	s.vacuum()
	putCtx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
	fid, err = s.blobs.Put(putCtx, obj)
	cancel()
	if err != nil {
		t.Fatalf("%s: a put after the vacuum gave the deleted chunk's room back: %v", tg.name, err)
	}
	ctReadsBack(t, s.blobs, fid, obj, "the put after the vacuum")
	if len(fids) > 1 {
		kept := make([]byte, ctFillObject)
		kept[0] = 1 // ctFillToFull's second object
		ctReadsBack(t, s.blobs, fids[1], kept, "an object the vacuum kept")
	}
}

// ctFillObject is the size of each object ctFillToFull puts.
const ctFillObject = 256 << 10

// ctFillToFull puts objects until the store refuses one for capacity, and
// checks that refusal is the typed answer with the filer's own text. It
// returns the fids of the objects put, in order.
func ctFillToFull(t *testing.T, tg contractTarget, b Blobs) []string {
	t.Helper()
	obj := make([]byte, ctFillObject)
	var fids []string
	deadline := time.Now().Add(2 * time.Minute)
	var others []string
	var first string
	var firstData []byte
	for i := 0; ; i++ {
		if time.Now().After(deadline) || i > 4096 {
			t.Fatalf("%s: the store never answered full after %d objects; other errors: %q", tg.name, i, others)
		}
		// Marked by its place among the puts that succeeded: a transient
		// failure in between leaves fids[k] marked k.
		obj[0], obj[1] = byte(len(fids)), byte(len(fids)>>8)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		fid, err := b.Put(ctx, obj)
		cancel()
		if err == nil {
			if first == "" {
				first, firstData = fid, append([]byte(nil), obj...)
			}
			fids = append(fids, fid)
			continue
		}
		if errors.Is(err, storage.ErrChunkRemoteFull) {
			// Capacity, not an unusable store: at least one put succeeded
			// before the refusal and still reads back.
			ctReadsBack(t, b, first, firstData, "a full store's first object")
			if !strings.Contains(strings.ToLower(err.Error()), seaweedNoFreeVolumes) {
				t.Fatalf("a full store's refusal lacks the filer's text %q: %v", seaweedNoFreeVolumes, err)
			}
			if ctIsDeadline(err) {
				t.Fatalf("a full store's refusal reads as a timeout: %v", err)
			}
			// The full text, recorded per weed version.
			t.Logf("E5 refusal after %d objects, full text: %q", i, err.Error())
			return fids
		}
		if len(others) < 8 {
			others = append(others, err.Error())
		}
	}
}

// E5 at holder start: on a store already full, the metadata calls a start
// makes before any chunk upload: the startup probe's directory create, an
// exclusive create of a HEAD-sized inline entry (the largest HEAD and a
// typical one), and a conditional update of it. A real filer's outcomes are
// recorded per version, not asserted: they name which start call a full
// store fails, if any. A fake must answer as the real filer was measured to.
func cellFullStoreMetadata(t *testing.T, tg contractTarget, dir string) {
	if tg.capped == nil {
		needMode(t, tg, "capacity cap")
	}
	s := tg.capped(t)
	ctFillToFull(t, tg, s.blobs)
	base := "/swblock/vols/contract-full-meta"
	inline := func(name string, n int, gen string) *filerpb.Entry {
		e := ctEntry(name, map[string]string{"gen": gen})
		e.Content = make([]byte, n)
		e.Attributes.FileSize = uint64(n)
		return e
	}
	type call struct {
		name string
		do   func(ctx context.Context) error
	}
	calls := []call{
		{"probe directory create", func(ctx context.Context) error {
			d := &filerpb.Entry{Name: startupProbePrefix + "e5", IsDirectory: true, Attributes: &filerpb.FuseAttributes{FileMode: uint32(0o755) | 1<<31, Mtime: time.Now().Unix(), Crtime: time.Now().Unix()}}
			return s.filer.CreateEntry(ctx, base, d, true)
		}},
		{"HEAD inline create 4 KiB", func(ctx context.Context) error {
			return s.filer.CreateEntry(ctx, base, inline("head-4k", 4<<10, "1"), true)
		}},
		{"HEAD inline create 64 KiB", func(ctx context.Context) error {
			return s.filer.CreateEntry(ctx, base, inline("head-64k", 64<<10, "1"), true)
		}},
		{"HEAD conditional update", func(ctx context.Context) error {
			return s.filer.UpdateEntry(ctx, base, inline("head-4k", 4<<10, "2"), ctExp("gen", "1"))
		}},
	}
	var bad []string
	for _, c := range calls {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		began := time.Now()
		err := c.do(ctx)
		cancel()
		class := "ok"
		switch {
		case err == nil:
		case errors.Is(err, storage.ErrChunkRemoteFull):
			class = "remote_full"
		case ctIsDeadline(err):
			class = "deadline"
		default:
			class = "error"
		}
		t.Logf("E5 full store, %s: %s after %s: %v", c.name, class, time.Since(began).Round(time.Millisecond), err)
		if tg.fake && class != fullStoreMetadataMeasured {
			bad = append(bad, fmt.Sprintf("%s: %s (%v), the real filer measured %s", c.name, class, err, fullStoreMetadataMeasured))
		}
	}
	if len(bad) > 0 {
		t.Fatalf("the fake on a full store differs from the real filer: %s", strings.Join(bad, "; "))
	}
}

// E5 x E6: on a full store, K writers keep putting (every put is an assign
// the store refuses) while a holder start runs its conditional HEAD probe
// (BCatalog.checkConditionalHead, bounded by startupProbeTimeout). The cell
// records the probe's answer and wait, and the writers' answers. It runs
// the probe only: the holder's exit for a failed probe is not run here.
func cellFullStoreProbeUnderAssignLoad(t *testing.T, tg contractTarget, dir string) {
	if tg.capped == nil {
		needMode(t, tg, "capacity cap")
	}
	s := tg.capped(t)
	ctFillToFull(t, tg, s.blobs)
	cat, err := NewBCatalog(s.filer, s.blobs, "/swblock/vols/contract-full-probe")
	if err != nil {
		t.Fatal(err)
	}
	const k = 16
	stop := make(chan struct{})
	var mu sync.Mutex
	classes := map[string]int{}
	sample := map[string]string{} // the first text of each failing class
	var slowest time.Duration
	var wg sync.WaitGroup
	for w := 0; w < k; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			obj := make([]byte, 64<<10)
			obj[0] = byte(w)
			for {
				select {
				case <-stop:
					return
				default:
				}
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				began := time.Now()
				_, err := s.blobs.Put(ctx, obj)
				took := time.Since(began)
				cancel()
				class := "ok"
				switch {
				case err == nil:
				case errors.Is(err, storage.ErrChunkRemoteFull):
					class = "remote_full"
				case ctIsDeadline(err):
					class = "deadline"
				default:
					class = "error"
				}
				mu.Lock()
				classes[class]++
				if _, seen := sample[class]; !seen && err != nil {
					sample[class] = err.Error()
				}
				if took > slowest {
					slowest = took
				}
				mu.Unlock()
			}
		}(w)
	}
	time.Sleep(time.Second) // the writers' assigns are in flight
	began := time.Now()
	perr := cat.checkConditionalHead(context.Background())
	wait := time.Since(began)
	close(stop)
	wg.Wait()
	class := "ok"
	switch {
	case perr == nil:
	case ctIsDeadline(perr):
		class = "deadline"
	case errors.Is(perr, ErrConditionalHead):
		class = "probe_failed"
	default:
		class = "error"
	}
	t.Logf("E5xE6 probe with %d writers on a full store: %s after %s (ErrConditionalHead=%v): %v", k, class, wait.Round(time.Millisecond), errors.Is(perr, ErrConditionalHead), perr)
	t.Logf("E5xE6 writers' answers: %v; slowest put %s; first text per class: %q", classes, slowest.Round(time.Millisecond), sample)
	if classes["ok"] > 0 {
		t.Fatalf("a full store accepted %d puts under load; the cell needs a store that stays full", classes["ok"])
	}
	if tg.fake && class != fullStoreProbeUnderLoadMeasured {
		t.Fatalf("the fake's probe under assign load: %s (%v), the real filer measured %s", class, perr, fullStoreProbeUnderLoadMeasured)
	}
}

// fullStoreProbeUnderLoadMeasured is what weed's start probe answered in
// cellFullStoreProbeUnderAssignLoad (see the cell's log per version).
const fullStoreProbeUnderLoadMeasured = "ok"

// fullStoreMetadataMeasured is what weed answered every metadata call of
// cellFullStoreMetadata on a full store (see the cell's log per version).
const fullStoreMetadataMeasured = "ok"

// E2: a mutation whose caller saw its deadline pass may still be applied: a
// timeout is UNKNOWN until a read names its effect, and the same conditional
// write repeated is refused by the effect it already had.
//
// Ordering, on both targets: the write is applied BEFORE the caller's
// deadline and only its reply is held past it (MemFiler.ApplyAfterDeadline;
// the weed deadline proxy applies under its own context, then waits for the
// caller's to end). The cell asserts that ordering from the time the target
// saw the apply finish (ctAppliedBeforeDeadline). The cell's first read
// comes after the caller's error, so it shows the effect landed; it does not
// show a write applied after the deadline, which the caller cannot tell
// apart and must read the same way.
func cellUpdateAppliedAfterDeadline(t *testing.T, tg contractTarget, dir string) {
	if tg.applyAfterDeadline == nil {
		needMode(t, tg, "apply-after-deadline")
	}
	if tg.appliedAt == nil {
		needMode(t, tg, "apply time")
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
	ahead := ctAppliedBeforeDeadline(t, tg, ctx, "update")
	t.Logf("E2 update: applied %s before the caller's deadline, reply held past it; caller saw %q; first read after the error: gen=2", ahead, err.Error())
	if err := tg.filer.UpdateEntry(ctCtx(t), dir, ctEntry("h", map[string]string{"gen": "2"}), ctExp("gen", "1")); !errors.Is(err, ErrPrecondition) {
		t.Fatalf("repeating the timed-out conditional update: %v, want ErrPrecondition", err)
	}
}

// ctAppliedBeforeDeadline requires that the target finished applying the
// armed mutation before ctx's deadline and returns by how much.
func ctAppliedBeforeDeadline(t *testing.T, tg contractTarget, ctx context.Context, what string) time.Duration {
	t.Helper()
	dl, ok := ctx.Deadline()
	if !ok {
		t.Fatalf("the %s's context has no deadline", what)
	}
	at := tg.appliedAt()
	if at.IsZero() {
		t.Fatalf("%s: the target recorded no apply of the armed %s", tg.name, what)
	}
	if !at.Before(dl) {
		t.Fatalf("%s: the armed %s finished applying at %s, %s after the caller's deadline; the cell needs it applied before",
			tg.name, what, at.Format(time.RFC3339Nano), at.Sub(dl))
	}
	return dl.Sub(at).Round(time.Microsecond)
}

// E2: the same for a conditional delete.
func cellDeleteAppliedAfterDeadline(t *testing.T, tg contractTarget, dir string) {
	if tg.applyAfterDeadline == nil {
		needMode(t, tg, "apply-after-deadline")
	}
	if tg.appliedAt == nil {
		needMode(t, tg, "apply time")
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
	ahead := ctAppliedBeforeDeadline(t, tg, ctx, "delete")
	t.Logf("E2 delete: applied %s before the caller's deadline, reply held past it; caller saw %q; first read after the error: not found", ahead, err.Error())
	if err := tg.filer.DeleteEntry(ctCtx(t), dir, "h", ctExp("gen", "1")); !errors.Is(err, ErrPrecondition) {
		t.Fatalf("repeating the timed-out conditional delete: %v, want ErrPrecondition", err)
	}
}

// C: creating an entry makes every missing parent directory, as the filer
// does (weed/filer/filer.go ensureParentDirectoryEntry): a directory entry
// with the child's permission bits plus 0111, the child's owner, and its
// own times. A directory with children is not deleted by a non-recursive
// delete; an empty one is, and its parent stays.
func cellParentDirectories(t *testing.T, tg contractTarget, dir string) {
	ctx := ctCtx(t)
	f := tg.filer
	child := ctEntry("f", nil)
	child.Attributes.FileMode = 0o640
	child.Attributes.Uid, child.Attributes.Gid = 1000, 1001
	ctMustCreate(t, tg, dir+"/p/q", child)
	wantMode := uint32(os.ModeDir | 0o751)
	for _, d := range []struct{ dir, name string }{{dir + "/p", "q"}, {dir, "p"}} {
		e, err := f.LookupEntry(ctx, d.dir, d.name)
		if err != nil {
			t.Fatalf("lookup of the made parent %s/%s: %v", d.dir, d.name, err)
		}
		a := e.GetAttributes()
		if !e.GetIsDirectory() || a.GetFileMode() != wantMode || a.GetUid() != 1000 || a.GetGid() != 1001 || a.GetMtime() == 0 || a.GetCrtime() == 0 || len(e.GetChunks()) != 0 {
			t.Fatalf("the made parent %s/%s: dir=%v mode=%o uid=%d gid=%d mtime=%d crtime=%d chunks=%d, want a directory, mode %o, owner 1000:1001, times set, no chunks",
				d.dir, d.name, e.GetIsDirectory(), a.GetFileMode(), a.GetUid(), a.GetGid(), a.GetMtime(), a.GetCrtime(), len(e.GetChunks()), wantMode)
		}
	}
	l, err := f.ListEntries(ctx, dir, "", "", 0)
	if got := strings.Join(ctNames(l), ","); err != nil || got != "p" || !l[0].GetIsDirectory() {
		t.Fatalf("list %s: %q %v, want the directory p", dir, got, err)
	}
	// A second child does not remake its parent.
	other := ctEntry("g", nil)
	other.Attributes.FileMode = 0o600
	ctMustCreate(t, tg, dir+"/p/q", other)
	if e, err := f.LookupEntry(ctx, dir+"/p", "q"); err != nil || e.GetAttributes().GetFileMode() != wantMode {
		t.Fatalf("the parent after a second child: %v %v, want mode %o kept", e, err, wantMode)
	}
	err = f.DeleteEntry(ctx, dir+"/p", "q", nil)
	if err == nil || errors.Is(err, ErrNotFound) || errors.Is(err, ErrPrecondition) {
		t.Fatalf("non-recursive delete of a directory with children: %v, want a refusal", err)
	}
	t.Logf("non-recursive delete of a directory with children, full text: %q", err.Error())
	if _, err := f.LookupEntry(ctx, dir+"/p", "q"); err != nil {
		t.Fatalf("a refused directory delete removed it: %v", err)
	}
	for _, n := range []string{"f", "g"} {
		if _, err := f.LookupEntry(ctx, dir+"/p/q", n); err != nil {
			t.Fatalf("a refused directory delete removed its child %s: %v", n, err)
		}
	}
	for _, n := range []string{"f", "g"} {
		if err := f.DeleteEntry(ctx, dir+"/p/q", n, nil); err != nil {
			t.Fatalf("delete %s: %v", n, err)
		}
	}
	if err := f.DeleteEntry(ctx, dir+"/p", "q", nil); err != nil {
		t.Fatalf("delete of an empty directory: %v", err)
	}
	if _, err := f.LookupEntry(ctx, dir+"/p", "q"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("lookup of a deleted directory: %v, want ErrNotFound", err)
	}
	if e, err := f.LookupEntry(ctx, dir, "p"); err != nil || !e.GetIsDirectory() {
		t.Fatalf("the parent of a deleted directory: %v %v, want it kept", e, err)
	}
}

// C: a plain create (an upsert) never changes an entry's type: a file over a
// directory is refused (EXISTING_IS_DIRECTORY), and so is a directory over a
// file (EXISTING_IS_FILE), each leaving the entry as it was
// (weed/filer/filer.go updateEntry). A file over a file is the upsert
// cellLookupCreateList shows.
func cellCreateKeepsEntryType(t *testing.T, tg contractTarget, dir string) {
	ctx := ctCtx(t)
	f := tg.filer
	// The create of d/child makes the directory d.
	ctMustCreate(t, tg, dir+"/d", ctEntry("child", nil))
	err := f.CreateEntry(ctx, dir, ctEntry("d", map[string]string{"k": "file"}), false)
	if err == nil || errors.Is(err, ErrExists) || errors.Is(err, ErrPrecondition) {
		t.Fatalf("plain create of a file over a directory: %v, want a refusal", err)
	}
	t.Logf("plain create of a file over a directory, full text: %q", err.Error())
	if e, err := f.LookupEntry(ctx, dir, "d"); err != nil || !e.GetIsDirectory() || e.GetExtended()["k"] != nil {
		t.Fatalf("a refused file-over-directory create changed the directory: %v %v", e, err)
	}
	if _, err := f.LookupEntry(ctx, dir+"/d", "child"); err != nil {
		t.Fatalf("a refused file-over-directory create lost the directory's child: %v", err)
	}
	ctMustCreate(t, tg, dir, ctEntry("f", map[string]string{"k": "1"}))
	now := time.Now().Unix()
	d := &filerpb.Entry{Name: "f", IsDirectory: true, Attributes: &filerpb.FuseAttributes{FileMode: uint32(os.ModeDir | 0o755), Mtime: now, Crtime: now}}
	err = f.CreateEntry(ctx, dir, d, false)
	if err == nil || errors.Is(err, ErrExists) || errors.Is(err, ErrPrecondition) {
		t.Fatalf("plain create of a directory over a file: %v, want a refusal", err)
	}
	t.Logf("plain create of a directory over a file, full text: %q", err.Error())
	if e, err := f.LookupEntry(ctx, dir, "f"); err != nil || e.GetIsDirectory() || string(e.GetExtended()["k"]) != "1" {
		t.Fatalf("a refused directory-over-file create changed the file: %v %v", e, err)
	}
}

// C: creating an entry under a path that is a regular file promotes that
// file to a directory, as the filer does (weed/filer/filer.go
// ensureParentDirectoryEntry): it keeps its chunks and extended values and
// takes a directory mode of its own permission bits plus 0111. The marks a
// filer adds to it differ by version and are recorded.
func cellChildUnderFilePromotesIt(t *testing.T, tg contractTarget, dir string) {
	if tg.blobs == nil {
		needMode(t, tg, "blobs")
	}
	ctx := ctCtx(t)
	a := ctPut(t, tg, "a")
	file := ctEntry("f", map[string]string{"k": "1"}, a)
	file.Attributes.FileMode = 0o640
	ctMustCreate(t, tg, dir, file)
	ctMustCreate(t, tg, dir+"/f", ctEntry("c", nil))
	e, err := tg.filer.LookupEntry(ctx, dir, "f")
	if err != nil {
		t.Fatalf("lookup of the file a child was created under: %v", err)
	}
	wantMode := uint32(os.ModeDir | 0o751)
	if !e.GetIsDirectory() || e.GetAttributes().GetFileMode() != wantMode || !fidsEqual(entryFids(e), []string{a}) || string(e.GetExtended()["k"]) != "1" {
		t.Fatalf("the file a child was created under: dir=%v mode=%o chunks=%v k=%q, want a directory, mode %o, its chunk [%s] and k=1 kept",
			e.GetIsDirectory(), e.GetAttributes().GetFileMode(), entryFids(e), e.GetExtended()["k"], wantMode, a)
	}
	t.Logf("the promoted file's extended values: %q", e.GetExtended())
	l, err := tg.filer.ListEntries(ctx, dir+"/f", "", "", 0)
	if got := strings.Join(ctNames(l), ","); err != nil || got != "c" {
		t.Fatalf("list of the promoted file: %q %v, want c", got, err)
	}
	ctLive(t, tg, a, "the promoted file's chunk")
}

// E9: with rackC down, an assign asking for one copy in each of three racks
// cannot be placed. A store without degraded growth (every release up to
// 4.56) refuses it: the cell asserts the refusal and records the typed
// outcome the product gives (remote_full or not), never asserting which.
// The refusal is probed on the assign alone (AssignVolume, no upload): an
// assign can still name a volume grown before the stop while its upload
// fails because a replica is gone, so an upload failure never counts. Only
// an answered refusal shows the placement refused: the cell passes on three
// in a row. A deadline is no answer: the released masters (4.52, 4.56,
// measured) shed the growth they cannot place as retryable, and the filer
// retries it for its 30 s assign budget before relaying the refusal, so a
// probe waits longer than that budget and the window holds three such
// refusals. The filer answers with its own timeout when its last retry is
// still waiting on the master: that answer is no answer, but it does not
// break the run. A filer or master that stopped answering still waits out the
// probe, so three deadlines in a row end the cell UNKNOWN (skipped, the
// counts recorded), never PASS. Any other call with no answer, or a granted assign, breaks
// the run of refusals; a granted assign after the stop is recorded.
// A store with degraded growth (#13178) places it with exactly two copies,
// one in rackA and one in rackB (degradedPlacements tries two copies in two
// racks, 010, first). The expectation flips when a pinned release contains
// #13178.
func cellRackLossAssign(t *testing.T, tg contractTarget, dir string) {
	if tg.topology == nil {
		needMode(t, tg, "topology")
	}
	tp := tg.topology(t, topologyRackLoss)
	put := func(tag string) (string, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		return tp.blobs.Put(ctx, []byte(fmt.Sprintf("%-8.8s", tag)))
	}
	fid, err := put("whole")
	if err != nil {
		t.Fatalf("an assign with every rack up: %v", err)
	}
	racks := tp.copyRacks(t, fid, 3)
	sort.Strings(racks)
	if strings.Join(racks, ",") != "rackA,rackB,rackC" {
		t.Fatalf("an assign with every rack up: copies in racks %v, want one in each of rackA, rackB, rackC", racks)
	}
	tp.stopRackC(t)
	deadline := time.Now().Add(360 * time.Second)
	if !tp.degradedGrowth {
		if tp.assign == nil {
			needMode(t, tg, "assign probe")
		}
		// Volumes grown before the stop leave the writable list once the
		// master drops rackC's server: wait for three answered refusals in a
		// row. The filer's own timeout keeps the run; a caller's deadline
		// and other calls with no answer break it. Deadlines of both kinds
		// are counted, and three in a row end the cell UNKNOWN.
		var last, lastDeadline error
		var unanswered []string
		deadlines, deadlineRun, granted := 0, 0, 0
		for refused := 0; refused < 3; {
			if deadlineRun == 3 {
				t.Skipf("%s: E9 UNKNOWN: three assigns in a row waited out the caller's deadline (%d deadlines, %d granted, other calls with no answer %q; last %q): a released master retrying the placement's growth and a filer that stopped answering look the same, so the placement is not shown refused",
					tg.name, deadlines, granted, unanswered, lastDeadline.Error())
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: an assign whose placement the topology cannot hold was not refused three times in a row (last refusal %v; %d deadlines, %d granted; other calls with no answer %q); a store with degraded growth (#13178) assigns it, so check the binary's ancestry", tg.name, last, deadlines, granted, unanswered)
			}
			r, err := tp.assign(t)
			switch {
			case err != nil && ctIsDeadline(err):
				deadlines++
				deadlineRun++
				lastDeadline = err
				if !errors.Is(err, errFilerAssignTimedOut) {
					refused = 0
				}
			case err != nil:
				if len(unanswered) < 8 {
					unanswered = append(unanswered, err.Error())
				}
				refused, deadlineRun = 0, 0
				time.Sleep(500 * time.Millisecond)
			case r == nil:
				granted++
				refused, deadlineRun = 0, 0
				time.Sleep(500 * time.Millisecond)
			default:
				refused++
				deadlineRun = 0
				last = r
			}
		}
		t.Logf("E9 (no degraded growth): the unplaceable assign is refused (%d deadlines and %d granted before the run of refusals); remote_full=%v full text: %q",
			deadlines, granted, errors.Is(last, storage.ErrChunkRemoteFull), last.Error())
		return
	}
	var last error
	for {
		if time.Now().After(deadline) {
			t.Fatalf("%s: with degraded growth no assign succeeded after rackC stopped: %v", tg.name, last)
		}
		fid, err := put("degraded")
		if err != nil {
			last = err
			time.Sleep(500 * time.Millisecond)
			continue
		}
		racks := tp.copyRacks(t, fid, 2)
		sort.Strings(racks)
		if strings.Join(racks, ",") != "rackA,rackB" {
			t.Fatalf("a degraded assign: copies in racks %v, want exactly two, one in rackA and one in rackB", racks)
		}
		t.Logf("E9 (degraded growth): placed with copies in racks %v after earlier refusal %v", racks, last)
		return
	}
}

// E9/E5: a placement the topology can hold but no slot is free for is a
// full store, storage.ErrChunkRemoteFull, with or without degraded growth.
func cellSlotCapacityTwin(t *testing.T, tg contractTarget, dir string) {
	if tg.topology == nil {
		needMode(t, tg, "topology")
	}
	tp := tg.topology(t, topologySlotFull)
	obj := make([]byte, 256<<10)
	deadline := time.Now().Add(2 * time.Minute)
	var others []string
	var first string
	var firstData []byte
	for i := 0; ; i++ {
		if time.Now().After(deadline) || i > 4096 {
			t.Fatalf("%s: the placed store never answered full after %d objects; other errors: %q", tg.name, i, others)
		}
		obj[0], obj[1] = byte(i), byte(i>>8)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		fid, err := tp.blobs.Put(ctx, obj)
		cancel()
		if err == nil {
			if first == "" {
				first, firstData = fid, append([]byte(nil), obj...)
			}
			continue
		}
		if errors.Is(err, storage.ErrChunkRemoteFull) {
			// The placement fitted before the slots ran out: a put succeeded,
			// reads back, and holds one copy in each of the three racks.
			ctReadsBack(t, tp.blobs, first, firstData, "the placed store's first object")
			racks := append([]string(nil), tp.copyRacks(t, first, 3)...)
			sort.Strings(racks)
			if strings.Join(racks, ",") != "rackA,rackB,rackC" {
				t.Fatalf("the placed store's first object %s has copies in %v, want one in each of rackA, rackB, rackC", first, racks)
			}
			t.Logf("E9 slot-capacity refusal after %d objects, full text: %q", i, err.Error())
			return
		}
		if len(others) < 8 {
			others = append(others, err.Error())
		}
	}
}

func cellRepairDeleteIntent(t *testing.T, tg contractTarget, dir string) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	cat, err := NewBCatalog(tg.filer, tg.blobs, dir)
	if err != nil {
		t.Fatal(err)
	}
	cat.ProbeChunkGuard(ctx)
	if cat.MetadataGuard() != MetadataGuardChunks {
		t.Fatal("repair needs an enforced chunk condition")
	}
	v := newRef(t, "repair")
	if _, err := cat.CreateVolume(ctx, v, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}); err != nil {
		t.Fatal(err)
	}
	commitSnapshot(t, cat, v, make([]byte, 4096), "daily")
	st, err := cat.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	h, found, err := st.ReadHead(ctx)
	if err != nil || !found {
		t.Fatalf("snapshot HEAD: %v %v", found, err)
	}
	stamped, _, err := h.StampSnapshotGenerations()
	if err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateHead(ctx, h.Gen, stamped, layout.CauseSnapshotUnchanged); err != nil {
		t.Fatal(err)
	}
	op, err := st.AdmitSnapshotDeleteOperation(ctx, "repair-contract", "daily", SnapshotDeleteTarget(st, "daily", stamped.Snapshots["daily"].Gen))
	if err != nil {
		t.Fatal(err)
	}
	if done, err := cat.RunSnapshotDeleteOperation(ctx, v, op, nil); err != nil || done.State != "succeeded" {
		t.Fatalf("publish intent: %+v %v", done, err)
	}
	h, found, err = st.ReadHead(ctx)
	if err != nil || !found || h.List == nil {
		t.Fatalf("intent HEAD: %v %v", found, err)
	}
	dir, name := intentPage(t, st, h)
	stale, err := tg.filer.LookupEntry(ctx, dir, name)
	if err != nil || len(stale.GetChunks()) != 1 {
		t.Fatalf("published page must have one needle: %v %v", stale, err)
	}
	oldFID := stale.GetChunks()[0].GetFileId()
	raw, err := tg.blobs.Get(ctx, oldFID)
	if err != nil {
		t.Fatal(err)
	}

	// L2: a stale, legacy metadata writer retained the old whole entry
	// across deletion and recreation. Its tag-only conditional update
	// reinstalls the old FID while the free queue reclaims the old needle.
	if err := tg.filer.DeleteEntry(ctx, dir, name, nil); err != nil {
		t.Fatal(err)
	}
	freshFID, err := tg.blobs.Put(ctx, raw)
	if err != nil || freshFID == oldFID {
		t.Fatalf("recreate with fresh needle: %q %v", freshFID, err)
	}
	fresh := proto.Clone(stale).(*filerpb.Entry)
	fresh.Chunks[0].FileId = freshFID
	if err := tg.filer.CreateEntry(ctx, dir, fresh, true); err != nil {
		t.Fatal(err)
	}
	if err := tg.filer.UpdateEntry(ctx, dir, stale, ctExp(layoutVolume, v.ID.String(), layoutSession, string(stale.Extended[layoutSession]))); err != nil {
		t.Fatalf("legacy stale write: %v", err)
	}
	ctFreed(t, tg, oldFID)
	gotPage, err := tg.filer.LookupEntry(ctx, dir, name)
	if err != nil || !fidsEqual(entryFids(gotPage), []string{oldFID}) {
		t.Fatalf("L2 must retain the entry pointing at the freed needle: %v %v", gotPage, err)
	}
	expect, err := layout.InspectDeleteIntent(ctx, st)
	if err != nil || expect.Gen != h.Gen {
		t.Fatalf("inspect: %+v %v", expect, err)
	}
	// A separate writer publishes after the final read but before the repair
	// CAS reaches the filer. The actual filer must reject that stale CAS.
	raced := &repairContractRace{Filer: st.f, beforeCAS: func() error {
		return st.UpdateHead(ctx, h.Gen, h, layout.CauseSnapshotUnchanged)
	}}
	raceStore := *st
	raceStore.f = raced
	if _, err := layout.RunRepairDeleteIntent(ctx, &raceStore, expect); !errors.Is(err, layout.ErrPrecondition) {
		t.Fatalf("stale CAS: %v", err)
	}
	expect, err = layout.InspectDeleteIntent(ctx, st)
	if err != nil || expect.Gen != h.Gen+1 {
		t.Fatalf("inspect after race: %+v %v", expect, err)
	}
	after, err := layout.RunRepairDeleteIntent(ctx, st, expect)
	if err != nil || after.Gen != expect.Gen+1 || after.List != nil {
		t.Fatalf("repair: %+v %v", after, err)
	}
	if _, err = layout.RunRepairDeleteIntent(ctx, st, expect); !errors.Is(err, layout.ErrPrecondition) {
		t.Fatalf("stale replay: %v", err)
	}
	if got, err := st.ReadSnapshotOperationHandle(ctx, op.ID, op.Verb, op.Instance, op.Sequence); err != nil || got.State != "succeeded" {
		t.Fatalf("delete receipt was changed: %+v %v", got, err)
	}
}

type repairContractRace struct {
	Filer
	beforeCAS func() error
}

func (f *repairContractRace) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if err := f.beforeCAS(); err != nil {
		return fmt.Errorf("competing HEAD publication: %w", err)
	}
	return f.Filer.UpdateEntry(ctx, dir, e, expected)
}
