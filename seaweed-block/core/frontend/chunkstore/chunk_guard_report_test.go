package chunkstore

import (
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// ChunkGuard reports what changeMeta sends: a store over a filer that cannot
// carry the chunk condition reports the guard off even when it was set on.
func TestChunkGuardReportsOnlyAConditionTheFilerCanCarry(t *testing.T) {
	id, err := layout.NewVolumeID()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		filer Filer
		want  bool
	}{
		{"a filer that carries it", newFakeFiler(), true},
		{"a client wrapper that cannot send it", hidesChunkCondition{newFakeFiler()}, false},
	} {
		st, err := NewLayoutStore(tc.filer, newFakeBlobs(), "/blocks/v1", id)
		if err != nil {
			t.Fatal(err)
		}
		st.SetChunkGuard(true)
		if got := st.ChunkGuard(); got != tc.want {
			t.Fatalf("%s: ChunkGuard()=%v after SetChunkGuard(true), want %v", tc.name, got, tc.want)
		}
	}
}
