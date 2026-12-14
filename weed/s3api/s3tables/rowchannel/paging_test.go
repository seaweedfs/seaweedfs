package rowchannel

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"strings"
	"testing"
	"time"
)

func refIDs(refs []BatchRef) []string {
	var ids []string
	for _, r := range refs {
		ids = append(ids, r.BatchID)
	}
	return ids
}

// With no worker draining it, a small ring keeps admitting: puts page its
// oldest references, and readers find every sequence once, through the
// pages and then the ring.
func TestPagingKeepsAdmissionOpen(t *testing.T) {
	h := newHarness(t, Limits{RingCapacity: 4})
	var published []BatchRef
	for i := 1; i <= 20; i++ {
		published = append(published, h.admit(t, i))
	}
	s := h.state(t)
	if s.Head.Sequence != 20 || len(s.Ring) > 2 || s.PagedThrough != 20-uint64(len(s.Ring)) {
		t.Fatalf("head %+v paged through %d ring %d", s.Head, s.PagedThrough, len(s.Ring))
	}
	if len(h.files(t, h.table.pagesDir())) != int(s.PagedThrough) {
		t.Fatalf("pages %v", h.files(t, h.table.pagesDir()))
	}
	for _, after := range []uint64{0, 5, 17, 20} {
		refs, _, err := h.in.Refs(context.Background(), h.table, after)
		if err != nil {
			t.Fatalf("refs after %d: %v", after, err)
		}
		if want := refIDs(published[after:]); strings.Join(refIDs(refs), ",") != strings.Join(want, ",") {
			t.Fatalf("refs after %d: %v, want %v", after, refIDs(refs), want)
		}
	}
	if got := h.ids(t, published[0]); len(got) != 1 || got[0] != 1 {
		t.Fatalf("paged batch 1 ids %v", got)
	}
	for _, put := range h.blobs.putPaths() {
		if put.at != (placement{collection: testBucket, replication: "001"}) {
			t.Fatalf("upload of %s placed %+v", put.path, put.at)
		}
	}
	for _, req := range h.creates.all() {
		if req.Directory == h.table.pagesDir() && (!req.Fsync || !req.RequireNoTtl) {
			t.Fatalf("page write fsync %v require_no_ttl %v", req.Fsync, req.RequireNoTtl)
		}
	}
}

// A request turned away by a full ring pages it before it answers, so the
// next request is admitted.
func TestThrottledRequestPages(t *testing.T) {
	h := newHarness(t, Limits{RingCapacity: 2, MaxReservations: 4})
	h.admit(t, 1)
	// Fill the ring past its paging mark without letting the puts page it.
	ctx := context.Background()
	res, _, err := h.in.reserve(ctx, h.table, 1, "b2", 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.in.publish(ctx, h.table, res, BatchRef{BatchID: "b2", Rows: 1, Bytes: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.in.Admit(ctx, h.table, 1, h.batch(t, 3)); !errors.Is(err, ErrThrottled) {
		t.Fatalf("admit into a full ring: %v", err)
	}
	if s := h.state(t); s.PagedThrough == 0 {
		t.Fatalf("the throttled request did not page: %+v", s)
	}
	h.admit(t, 3)
}

// A page left by a crash before its trim is verified and the trim applied;
// a corrupt one is rewritten; one that does not read back whole cannot
// authorize a trim, and the ring stays authoritative.
func TestPageVerification(t *testing.T) {
	ctx := context.Background()
	fill := func(t *testing.T) *harness {
		h := newHarness(t, Limits{RingCapacity: 8})
		for i := 1; i <= 4; i++ {
			h.admit(t, i)
		}
		if s := h.state(t); s.PagedThrough != 0 || len(s.Ring) != 4 {
			t.Fatalf("state %+v", s)
		}
		// Push the ring past its paging mark without paging.
		res, _, err := h.in.reserve(ctx, h.table, 1, "b5", 1)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := h.in.publish(ctx, h.table, res, BatchRef{BatchID: "b5", Rows: 1, Bytes: 1}); err != nil {
			t.Fatal(err)
		}
		return h
	}
	pageOf := func(t *testing.T, h *harness) (string, *page) {
		s := h.state(t)
		pg := newPage(h.table, s.Ring[:s.Limits.pageSize()])
		return pageName(pg.First, pg.Last), pg
	}

	t.Run("crash before trim", func(t *testing.T) {
		h := fill(t)
		name, pg := pageOf(t, h)
		data, _ := json.Marshal(pg)
		if err := h.in.writeFile(ctx, h.table.pagesDir(), name, h.state(t).placement(), data, nil, "application/json"); err != nil {
			t.Fatal(err)
		}
		puts := len(h.blobs.putPaths())
		if err := h.in.Page(ctx, h.table); err != nil {
			t.Fatal(err)
		}
		if s := h.state(t); s.PagedThrough != pg.Last {
			t.Fatalf("paged through %d, want %d", s.PagedThrough, pg.Last)
		}
		if len(h.blobs.putPaths()) != puts {
			t.Fatal("a verified page was written again")
		}
	})

	t.Run("corrupt page", func(t *testing.T) {
		h := fill(t)
		name, pg := pageOf(t, h)
		bad := *pg
		bad.Refs = append([]BatchRef(nil), pg.Refs...)
		bad.Refs[0].Rows++
		data, _ := json.Marshal(&bad)
		if err := h.in.writeFile(ctx, h.table.pagesDir(), name, h.state(t).placement(), data, nil, "application/json"); err != nil {
			t.Fatal(err)
		}
		if err := h.in.Page(ctx, h.table); err != nil {
			t.Fatal(err)
		}
		if s := h.state(t); s.PagedThrough != pg.Last {
			t.Fatalf("paged through %d, want %d", s.PagedThrough, pg.Last)
		}
		stored, err := h.in.readPage(ctx, h.table, pg.First, pg.Last)
		if err != nil || stored.SHA256 != pg.SHA256 {
			t.Fatalf("rewritten page %v %v", stored, err)
		}
	})

	t.Run("page does not read back", func(t *testing.T) {
		h := fill(t)
		before := h.state(t)
		h.blobs.setOnGet(func(_ string, data []byte) []byte {
			if bytes.Contains(data, []byte(`"first"`)) {
				return bytes.Replace(data, []byte(`"rows":1`), []byte(`"rows":9`), 1)
			}
			return data
		})
		if err := h.in.Page(ctx, h.table); !errors.Is(err, ErrPageMismatch) {
			t.Fatalf("page: %v", err)
		}
		if s := h.state(t); s.PagedThrough != 0 || len(s.Ring) != len(before.Ring) {
			t.Fatalf("a mismatched page trimmed the ring: %+v", s)
		}
	})
}

// A reservation revoked during its upload restages although a committed
// page after the head it reserved at was trimmed meanwhile: the channel
// records the revocation. A trimmed page answers for its batches for the
// retention; past it, a batch the channel does not record as revoked is not
// taken as unpublished.
func TestRestageAfterTrim(t *testing.T) {
	ctx := context.Background()
	t.Run("restage", func(t *testing.T) {
		h := newHarness(t, Limits{RingCapacity: 4, ReservationTimeout: 10})
		var started bool
		var revokedPath string
		h.blobs.setOnPut(func(fullPath string) error {
			if started || !strings.HasPrefix(fullPath, h.table.batchesDir()+"/") {
				return nil
			}
			started, revokedPath = true, fullPath
			for i := 2; i <= 4; i++ {
				h.admit(t, i)
			}
			if s := h.state(t); s.PagedThrough != 1 {
				t.Fatalf("paged through %d", s.PagedThrough)
			}
			h.advance(time.Minute)
			if n, err := h.in.RevokeExpired(ctx, h.table); err != nil || n != 1 {
				t.Fatalf("revoke: %d %v", n, err)
			}
			if err := h.in.Trim(ctx, h.table, 1); err != nil {
				t.Fatal(err)
			}
			return nil
		})
		ref, err := h.in.Admit(ctx, h.table, 1, h.batch(t, 1))
		if err != nil {
			t.Fatalf("admit: %v", err)
		}
		if ref.Sequence != 4 || path.Join(h.table.batchesDir(), ref.BatchID) == revokedPath {
			t.Fatalf("published %+v, revoked %s", ref, revokedPath)
		}
		if h.fs.Get(path.Dir(revokedPath), path.Base(revokedPath)) != nil {
			t.Fatalf("revoked batch %s kept", revokedPath)
		}
	})
	t.Run("published and trimmed", func(t *testing.T) {
		h := newHarness(t, Limits{RingCapacity: 4})
		first := h.admit(t, 1)
		h.admit(t, 2)
		h.admit(t, 3)
		if s := h.state(t); s.PagedThrough != 1 {
			t.Fatalf("paged through %d", s.PagedThrough)
		}
		if err := h.in.Trim(ctx, h.table, 1); err != nil {
			t.Fatal(err)
		}
		// within the retention the trimmed page answers for its batches
		if ref, found, err := h.in.findPaged(ctx, h.table, 0, first.BatchID); err != nil || !found || ref != first {
			t.Fatalf("a batch in a trimmed page: %+v %v %v", ref, found, err)
		}
		if _, found, err := h.in.findPaged(ctx, h.table, 0, "unpublished"); err != nil || found {
			t.Fatalf("an unpublished batch: found %v %v", found, err)
		}
		// past it, neither is told, though a batch file is there: a delayed
		// create can restore one
		h.advance(revokedRetention + time.Minute)
		if err := h.in.Trim(ctx, h.table, 1); err != nil {
			t.Fatal(err)
		}
		if err := h.in.writeFile(ctx, h.table.batchesDir(), "unpublished", placement{}, []byte("x"), nil, batchMime); err != nil {
			t.Fatal(err)
		}
		for _, id := range []string{first.BatchID, "unpublished"} {
			if _, found, err := h.in.findPaged(ctx, h.table, 0, id); err == nil {
				t.Fatalf("batch %s reported found %v across a pruned page", id, found)
			}
		}
	})
}

// A published batch paged and trimmed, whose file a delayed create then
// restored, is not taken as unpublished when its publication reruns after a
// lost reply: the rerun answers the reference it published, and the
// restored file is swept as an orphan.
func TestRestoredFileOfTrimmedBatchIsNotRestaged(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, Limits{RingCapacity: 4})
	res, _, err := h.in.reserve(ctx, h.table, 1, "a", 1)
	if err != nil {
		t.Fatal(err)
	}
	restore := func() {
		if err := h.in.writeFile(ctx, h.table.batchesDir(), "a", placement{}, []byte("x"), nil, batchMime); err != nil {
			t.Fatal(err)
		}
	}
	restore()
	if _, _, err := h.in.publish(ctx, h.table, res, BatchRef{BatchID: "a", Rows: 1, Bytes: 1}); err != nil {
		t.Fatal(err)
	}
	h.admit(t, 2)
	h.admit(t, 3)
	if s := h.state(t); s.PagedThrough != 1 {
		t.Fatalf("paged through %d", s.PagedThrough)
	}
	if err := h.in.Trim(ctx, h.table, 1); err != nil {
		t.Fatal(err)
	}
	restore()
	ref, _, err := h.in.publish(ctx, h.table, res, BatchRef{BatchID: "a", Rows: 1, Bytes: 1})
	if err != nil || ref.Sequence != 1 || ref.BatchID != "a" {
		t.Fatalf("publication rerun after its page was trimmed: %+v %v", ref, err)
	}
	if n, err := h.in.SweepOrphans(ctx, h.table); err != nil || n != 1 || h.fs.Get(h.table.batchesDir(), "a") != nil {
		t.Fatalf("sweep of the restored file: %d %v", n, err)
	}
	// past the retention the trimmed page goes, and the rerun fails rather
	// than restage
	h.advance(revokedRetention + time.Minute)
	if err := h.in.Trim(ctx, h.table, 1); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.in.publish(ctx, h.table, res, BatchRef{BatchID: "a", Rows: 1, Bytes: 1}); err == nil || errors.Is(err, ErrRevoked) {
		t.Fatalf("publication rerun past the retention: %v", err)
	}
}

// A slow upload whose revocation is followed by more revocations than the
// record's hard bound would hold, all within the retention, still restages
// past an unrelated trimmed page.
func TestRestageAfterManyRevocations(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, Limits{RingCapacity: 4, ReservationTimeout: 10})
	var started bool
	h.blobs.setOnPut(func(fullPath string) error {
		if started || !strings.HasPrefix(fullPath, h.table.batchesDir()+"/") {
			return nil
		}
		started = true
		for i := 2; i <= 4; i++ {
			h.admit(t, i)
		}
		h.advance(11 * time.Second)
		if n, err := h.in.RevokeExpired(ctx, h.table); err != nil || n != 1 {
			t.Fatalf("revoke the slow upload: %d %v", n, err)
		}
		for i := 0; i < 65; i++ {
			if _, _, err := h.in.reserve(ctx, h.table, 1, fmt.Sprintf("other-%d", i), 1); err != nil {
				t.Fatal(err)
			}
			h.advance(11 * time.Second)
			if n, err := h.in.RevokeExpired(ctx, h.table); err != nil || n != 1 {
				t.Fatalf("revoke %d: %d %v", i, n, err)
			}
		}
		if err := h.in.Trim(ctx, h.table, 1); err != nil {
			t.Fatal(err)
		}
		return nil
	})
	ref, err := h.in.Admit(ctx, h.table, 1, h.batch(t, 1))
	if err != nil {
		t.Fatalf("admit: %v", err)
	}
	if ref.Sequence != 4 {
		t.Fatalf("published %+v", ref)
	}
}

// A slow upload's revocation is not evicted by later ones: reservations
// that would overflow the record are throttled, so the upload restages
// past an unrelated trimmed page.
func TestRevocationRecordFullThrottles(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, Limits{RingCapacity: 4096, MaxReservations: 4096, ReservationTimeout: 10})
	var started bool
	throttled := 0
	h.blobs.setOnPut(func(fullPath string) error {
		if started || !strings.HasPrefix(fullPath, h.table.batchesDir()+"/") {
			return nil
		}
		started = true
		h.admit(t, 2)
		h.admit(t, 3)
		state := h.state(t)
		if err := h.in.pagePrefix(ctx, h.table, state, 1); err != nil {
			t.Fatal(err)
		}
		h.advance(11 * time.Second)
		if n, err := h.in.RevokeExpired(ctx, h.table); err != nil || n != 1 {
			t.Fatalf("revoke the slow upload: %d %v", n, err)
		}
		for i := 0; i < maxRevokedKept+10; i++ {
			_, _, err := h.in.reserve(ctx, h.table, 1, fmt.Sprintf("other-%d", i), 1)
			if errors.Is(err, ErrThrottled) {
				throttled++
			} else if err != nil {
				t.Fatal(err)
			}
		}
		h.advance(11 * time.Second)
		if _, err := h.in.RevokeExpired(ctx, h.table); err != nil {
			t.Fatal(err)
		}
		if err := h.in.Trim(ctx, h.table, 1); err != nil {
			t.Fatal(err)
		}
		return nil
	})
	ref, err := h.in.Admit(ctx, h.table, 1, h.batch(t, 1))
	if err != nil {
		t.Fatalf("admit: %v", err)
	}
	if ref.Sequence != 3 || throttled == 0 {
		t.Fatalf("published %+v, %d reservations throttled", ref, throttled)
	}
}
