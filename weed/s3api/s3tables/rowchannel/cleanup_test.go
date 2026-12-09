package rowchannel

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// When paging fails until the ring is full, puts are throttled with
// ErrThrottled. Once paging works again, the reconciliation pass pages the
// ring and admission resumes without a successful put.
func TestFullRingThrottlesUntilPaged(t *testing.T) {
	h := newHarness(t, Limits{RingCapacity: 2})
	h.blobs.setOnPut(func(fullPath string) error {
		if strings.HasPrefix(fullPath, h.table.pagesDir()) {
			return errors.New("pages unavailable")
		}
		return nil
	})
	h.admit(t, 1)
	h.admit(t, 2)
	if _, err := h.in.Admit(context.Background(), h.table, 1, h.batch(t, 3)); !errors.Is(err, ErrThrottled) {
		t.Fatalf("admit into a full ring: %v", err)
	}
	if s := h.state(t); s.Head.Sequence != 2 || len(s.Ring) != 2 || len(s.Reservations) != 0 {
		t.Fatalf("state %+v", s)
	}
	h.blobs.setOnPut(nil)
	if err := h.in.Reconcile(context.Background(), h.table); err != nil {
		t.Fatal(err)
	}
	if s := h.state(t); s.PagedThrough == 0 {
		t.Fatalf("reconcile did not page: %+v", s)
	}
	h.admit(t, 3)
	refs, _, err := h.in.Refs(context.Background(), h.table, 0)
	if err != nil || len(refs) != 3 {
		t.Fatalf("refs %v %v", refIDs(refs), err)
	}
}

// Trim deletes what a committed watermark covers and keeps the rest
// readable; the orphan sweep deletes only batches nothing names.
func TestTrimAndSweep(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, Limits{RingCapacity: 4})
	var published []BatchRef
	for i := 1; i <= 8; i++ {
		published = append(published, h.admit(t, i))
	}
	s := h.state(t)
	if err := h.in.writeFile(ctx, h.table.batchesDir(), "orphan", s.placement(), []byte("x"), nil, batchMime); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.in.reserve(ctx, h.table, 1, "reserved", 1); err != nil {
		t.Fatal(err)
	}
	if err := h.in.writeFile(ctx, h.table.batchesDir(), "reserved", s.placement(), []byte("y"), nil, batchMime); err != nil {
		t.Fatal(err)
	}
	if n, err := h.in.SweepOrphans(ctx, h.table); err != nil || n != 1 {
		t.Fatalf("sweep: %d %v", n, err)
	}
	files := strings.Join(h.files(t, h.table.batchesDir()), ",")
	if strings.Contains(files, "orphan") || !strings.Contains(files, "reserved") {
		t.Fatalf("batches after the sweep: %s", files)
	}
	for _, ref := range published {
		if !strings.Contains(files, ref.BatchID) {
			t.Fatalf("sweep deleted published batch %d", ref.Sequence)
		}
	}

	if err := h.in.Trim(ctx, h.table, 5); err != nil {
		t.Fatal(err)
	}
	for _, ref := range published {
		exists := h.fs.Get(h.table.batchesDir(), ref.BatchID) != nil
		if exists != (ref.Sequence > 5) {
			t.Fatalf("batch %d exists %v after a trim through 5", ref.Sequence, exists)
		}
	}
	for _, name := range h.files(t, h.table.pagesDir()) {
		if _, last, _ := parsePageName(name); last <= 5 {
			t.Fatalf("page %s kept after a trim through 5", name)
		}
	}
	refs, _, err := h.in.Refs(ctx, h.table, 5)
	if err != nil || strings.Join(refIDs(refs), ",") != strings.Join(refIDs(published[5:]), ",") {
		t.Fatalf("refs after the trim: %v %v", refIDs(refs), err)
	}
	if got := h.ids(t, published[7]); got[0] != 8 {
		t.Fatalf("batch 8 ids %v", got)
	}
	if _, err := h.in.SweepOrphans(ctx, h.table); err != nil {
		t.Fatal(err)
	}
	if got := h.fs.Get(h.table.batchesDir(), published[6].BatchID); got == nil {
		t.Fatal("sweep after a trim deleted an uncommitted batch")
	}
}

// Untrimmed tells a Trim that has not finished, whether its last batch is
// paged or in the ring, until a Trim completes.
func TestUntrimmed(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, Limits{RingCapacity: 4})
	for i := 1; i <= 8; i++ {
		h.admit(t, i)
	}
	s := h.state(t)
	if s.PagedThrough < 3 || len(s.Ring) == 0 {
		t.Fatalf("state %+v", s)
	}
	for _, through := range []uint64{1, s.PagedThrough, s.PagedThrough + 1, 8} {
		untrimmed, err := h.in.Untrimmed(ctx, h.table, through)
		if err != nil || !untrimmed {
			t.Fatalf("through %d before a trim: %v %v", through, untrimmed, err)
		}
	}
	// a trim that stops after some deletes is not finished
	deletes := 0
	h.fs.RejectDelete = func(dir, name string) string {
		if deletes++; deletes > 3 {
			return "worker died"
		}
		return ""
	}
	if err := h.in.Trim(ctx, h.table, 8); err == nil {
		t.Fatal("the interrupted trim succeeded")
	}
	if untrimmed, err := h.in.Untrimmed(ctx, h.table, 8); err != nil || !untrimmed {
		t.Fatalf("after an interrupted trim: %v %v", untrimmed, err)
	}
	h.fs.RejectDelete = nil
	if err := h.in.Trim(ctx, h.table, s.PagedThrough+1); err != nil {
		t.Fatal(err)
	}
	if untrimmed, err := h.in.Untrimmed(ctx, h.table, s.PagedThrough+1); err != nil || untrimmed {
		t.Fatalf("after a trim through %d: %v %v", s.PagedThrough+1, untrimmed, err)
	}
	if untrimmed, err := h.in.Untrimmed(ctx, h.table, 8); err != nil || !untrimmed {
		t.Fatalf("through 8 after a trim through %d: %v %v", s.PagedThrough+1, untrimmed, err)
	}
	if err := h.in.Trim(ctx, h.table, 8); err != nil {
		t.Fatal(err)
	}
	for _, through := range []uint64{0, 1, 8} {
		if untrimmed, err := h.in.Untrimmed(ctx, h.table, through); err != nil || untrimmed {
			t.Fatalf("through %d after the trim: %v %v", through, untrimmed, err)
		}
	}
}
