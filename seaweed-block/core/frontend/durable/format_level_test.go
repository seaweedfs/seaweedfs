package durable

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

type recordingFormatter struct {
	storage.ChunkRemote
	set    []bool
	levels []uint8
	v11    bool
}

func (r *recordingFormatter) SetHeadFormat(v11 bool, level uint8) bool {
	r.set, r.levels = append(r.set, v11), append(r.levels, level)
	return true
}
func (r *recordingFormatter) HeadV11() bool { return r.v11 }

// The provider's wrapped remote forwards the layer's HEAD format to the
// remote it wraps and the wrapped remote's HEAD version back, so the
// wrapper never hides the format the attach selected; over a remote that
// cannot take it, the wrapper reports a v1.0 HEAD (the attach then refuses
// a v1.1 store rather than guess).
func TestTheWrappedRemoteForwardsTheHeadFormatBothWays(t *testing.T) {
	inner := &recordingFormatter{}
	wrapped := storage.ChunkRemote(&layoutBoundRemote{closeBoundRemote: &closeBoundRemote{ChunkRemote: inner, done: context.Background()}})
	f, ok := wrapped.(storage.ChunkHeadFormatter)
	if !ok {
		t.Fatal("the wrapped remote is no ChunkHeadFormatter")
	}
	if !f.SetHeadFormat(true, 1) {
		t.Fatal("the wrapper over a capable remote did not accept the HEAD format")
	}
	if len(inner.set) != 1 || !inner.set[0] || inner.levels[0] != 1 {
		t.Fatalf("the selected HEAD format did not reach the wrapped remote: %v at levels %v", inner.set, inner.levels)
	}
	if f.HeadV11() {
		t.Fatal("HeadV11 true before the wrapped remote read a version-1 HEAD")
	}
	inner.v11 = true
	if !f.HeadV11() {
		t.Fatal("the wrapped remote's version-1 HEAD did not come back through the wrapper")
	}
	plain := storage.ChunkRemote(&layoutBoundRemote{closeBoundRemote: &closeBoundRemote{ChunkRemote: struct{ storage.ChunkRemote }{}, done: context.Background()}})
	pf := plain.(storage.ChunkHeadFormatter)
	if pf.SetHeadFormat(true, 1) { // nothing to forward to
		t.Fatal("the wrapper over a remote without the HEAD format accepted it: a v1.1 attach would upgrade behind a v1.0 writer")
	}
	if pf.HeadV11() {
		t.Fatal("a wrapper over a remote without the HEAD format reported a version-1 HEAD")
	}
}

// The attach level comes from the assignment's: absent or 0 keeps v1.0, 1
// may upgrade, and a level above what this binary knows reads as 1.
func TestAttachFormatLevelFromTheAssignment(t *testing.T) {
	for assigned, want := range map[uint32]uint8{0: 0, 1: 1, 2: 1} {
		if got := attachFormatLevel(assigned); got != want {
			t.Fatalf("assigned %d: attach level %d, want %d", assigned, got, want)
		}
	}
}
