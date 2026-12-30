package main

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// The server's program reads the record under names/ alone, and changes nothing in the store.
func TestTheHostReadsTheRecordAndWritesNothing(t *testing.T) {
	f := newSweepFixture(t, true)
	named, old := f.sides(t)
	want := namedRecord(t, f.store, "n")
	if h, err := namedRecordOf(context.Background(), "filer:18888", defaultChunkPathCLI, "n"); err != nil || h.VolumeID != f.named.ID || !reflect.DeepEqual(h, want) {
		t.Errorf("the record of n: %+v, %v; want %+v", h, err, want)
	}
	for _, name := range []string{"m", "nobody"} { // m is there as a volume from before 1.2
		if h, err := namedRecordOf(context.Background(), "filer:18888", defaultChunkPathCLI, name); !errors.Is(err, layout.ErrHeadAbsent) || !h.VolumeID.IsZero() {
			t.Errorf("%s has no named record: %+v, %v; want ErrHeadAbsent", name, h, err)
		}
	}
	if n, o := f.sides(t); n != named || o != old {
		t.Error("reading the record changed the store")
	}
	if n := f.masterCalls.Load(); n != 0 {
		t.Errorf("the master was asked %d times", n)
	}
}
