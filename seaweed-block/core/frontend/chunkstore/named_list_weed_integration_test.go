//go:build chunkstore_integration

package chunkstore

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// The records come with a real filer's listing, so the list and the listing of
// images take one request for 1000 names and no read of a record, and the
// images of a store with 100,000 deleted names fit the command's 60 s.
// SWBLOCK_NAMED_LIST_MAX bounds the names (default 10000). The deleted names
// are copies of one deleted record: only their number matters here.
func TestIntegration_NamedListAmongDeletedNames(t *testing.T) {
	ctx := context.Background()
	most := 10000
	if s := os.Getenv("SWBLOCK_NAMED_LIST_MAX"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil {
			t.Fatal(err)
		}
		most = n
	}
	c := startWeed(t)
	base := fmt.Sprintf("/swblock/list-%d", time.Now().UnixNano())
	cl := c.client(t, base+"/")
	c.fsConfigure(t, "-locationPrefix="+base+" -fsync=true") // no named volume without it
	ruleAnswers(t, cl, base+"/"+layout.NamedRecordDir+"/gone", "")
	plain, err := NewBCatalog(cl, cl, base)
	if err != nil {
		t.Fatal(err)
	}
	gone, half := createNamed(t, ctx, plain, "gone", namedListGeo), createNamed(t, ctx, plain, "zz-half", namedListGeo)
	if _, err := plain.DeleteNamedVolume(ctx, gone, layout.At{VolumeID: gone.ID, Gen: 1}); err != nil {
		t.Fatal(err)
	}
	st, err := plain.Store(half)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := layout.RunMarkDeletingDetachedAt(ctx, st, layout.At{VolumeID: half.ID, Gen: 1}); err != nil {
		t.Fatal(err)
	}
	dir := base + "/" + layout.NamedRecordDir
	record, err := cl.LookupEntry(ctx, dir, "gone")
	if err != nil {
		t.Fatal(err)
	}
	rc := &readCounter{Filer: cl}
	cat, err := NewBCatalog(rc, cl, base)
	if err != nil {
		t.Fatal(err)
	}
	made := 0
	for _, n := range []int{1000, 10000, 100000} {
		if n > most {
			break
		}
		plantRecords(t, ctx, cl, dir, record, made, n)
		made = n
		pages := (n+2)/namedListPage + 1
		rc.pages, rc.lookups = 0, 0
		start := time.Now()
		rows, next, err := cat.ListNamed(ctx, "", 1000, func(r NamedRow) bool { return r.State == layout.StateDeleting })
		listed := time.Since(start)
		if err != nil || next != "" || len(rows) != 1 || rows[0].Err != nil || rows[0].Name != "zz-half" || rows[0].ID != half.ID || rows[0].Gen != 2 {
			t.Fatalf("%d names, the unfinished delete: %+v next %q %v", n, rows, next, err)
		}
		if rc.pages != pages || rc.lookups != 0 {
			t.Errorf("%d names: the list took %d listings and %d reads of a record; want %d and 0", n, rc.pages, rc.lookups, pages)
		}
		rc.pages, rc.lookups = 0, 0
		start = time.Now()
		imgs, err := cat.ListPublishedImages(ctx)
		images := time.Since(start)
		if err != nil || len(imgs) != 0 {
			t.Fatalf("%d names, the images: %v %v", n, imgs, err)
		}
		if rc.pages != pages || rc.lookups != 0 || images > 60*time.Second {
			t.Errorf("%d names: the images took %s, %d listings and %d reads of a record; want 60 s at most, %d and 0", n, images, rc.pages, rc.lookups, pages)
		}
		// What 1.2 did: each record read by itself.
		start = time.Now()
		for i := 0; i < 1000; i++ {
			if _, _, err := plain.OpenNamed(ctx, fmt.Sprintf("d%06d", i)); err != nil {
				t.Fatal(err)
			}
		}
		t.Logf("names=%d list=%s images=%s requests=%d; 1000 records read one by one=%s", n, listed, images, pages, time.Since(start))
	}
}

func plantRecords(t *testing.T, ctx context.Context, f Filer, dir string, record *filerpb.Entry, from, to int) {
	t.Helper()
	var wg sync.WaitGroup
	const workers = 16
	errs := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := from + w; i < to; i += workers {
				e := proto.Clone(record).(*filerpb.Entry)
				e.Name = fmt.Sprintf("d%06d", i)
				if err := f.CreateEntry(ctx, dir, e, true); err != nil {
					errs <- fmt.Errorf("record %s: %w", e.Name, err)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}
