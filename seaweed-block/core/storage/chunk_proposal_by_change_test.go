package storage

import (
	"crypto/sha256"
	"fmt"
	"reflect"
	"testing"
)

// sameProposalByChange is landed iff the generation advanced past the base,
// every identity field equals, every changed index names the new reference
// (nothing for a zeroing) and every equal-marked candidate names the base
// reference its mark assumed; unchanged, unmarked indices are not compared.
// Each condition broken alone is not landed; a replay of the identical
// proposal is landed whichever copy won.
func TestSameProposalByChange(t *testing.T) {
	r := func(tag string) chunkRef {
		s := sha256.Sum256([]byte(tag))
		return chunkRef{Key: fmt.Sprintf("k-%s", tag), SHA256: s, Encoding: "full"}
	}
	newRef, base5, other := r("new"), r("base5"), r("other")
	ident := chunkHead{Epoch: 3, Holder: "a", RemoteLSN: 90, ChunkBytes: 4096, ManifestChunkCount: 64, State: chunkHeadActive}
	changes := map[uint64]*chunkRef{2: &newRef, 4: nil} // chunk 2 rewritten, chunk 4 zeroed
	marked := map[uint64]*chunkRef{5: &base5, 6: nil}   // chunk 5 equal to its base ref; chunk 6 a zero chunk equal to an absent base
	landedHead := func() (chunkHead, map[uint64]chunkRef) {
		h := ident
		h.Gen = 8
		return h, map[uint64]chunkRef{2: newRef, 5: base5, 7: other} // 7: neither changed nor marked
	}
	check := func(h chunkHead, m map[uint64]chunkRef) bool {
		return sameProposalByChange(h, ident, 7, func(i uint64) (chunkRef, bool) { r, ok := m[i]; return r, ok }, changes, marked)
	}
	h, m := landedHead()
	if !check(h, m) {
		t.Fatal("the landed proposal is not found landed")
	}
	m[7] = r("elsewhere") // an index the cut neither changed nor marked: not compared
	if !check(h, m) {
		t.Fatal("an unchanged, unmarked index decided the outcome")
	}
	for name, mutate := range map[string]func(h *chunkHead, m map[uint64]chunkRef){
		"generation not past the base": func(h *chunkHead, _ map[uint64]chunkRef) { h.Gen = 7 },
		"another epoch":                func(h *chunkHead, _ map[uint64]chunkRef) { h.Epoch = 4 },
		"another holder":               func(h *chunkHead, _ map[uint64]chunkRef) { h.Holder = "b" },
		"another position":             func(h *chunkHead, _ map[uint64]chunkRef) { h.RemoteLSN = 91 },
		"another chunk size":           func(h *chunkHead, _ map[uint64]chunkRef) { h.ChunkBytes = 8192 },
		"another manifest count":       func(h *chunkHead, _ map[uint64]chunkRef) { h.ManifestChunkCount = 65 },
		"detached": func(h *chunkHead, _ map[uint64]chunkRef) {
			h.State = chunkHeadDetached
			h.DetachedBy = &chunkDetachedBy{Holder: "a", Epoch: 3}
		},
		"a changed index not written":       func(_ *chunkHead, m map[uint64]chunkRef) { m[2] = other },
		"a changed index missing":           func(_ *chunkHead, m map[uint64]chunkRef) { delete(m, 2) },
		"a zeroed index still named":        func(_ *chunkHead, m map[uint64]chunkRef) { m[4] = other },
		"an equal-marked index changed":     func(_ *chunkHead, m map[uint64]chunkRef) { m[5] = other },
		"an equal-marked index now nothing": func(_ *chunkHead, m map[uint64]chunkRef) { delete(m, 5) },
	} {
		h, m := landedHead()
		mutate(&h, m)
		if check(h, m) {
			t.Errorf("%s: found landed", name)
		}
	}
	// A replay of the identical proposal: whichever copy won, cur is the same.
	h1, m1 := landedHead()
	h1.Gen = 9 // the re-proposal landed one generation later
	if !check(h1, m1) {
		t.Fatal("a replay of the identical proposal is not found landed")
	}
	// A zero chunk marked equal to an absent base: cur naming nothing there
	// is landed; cur naming a reference there is not.
	h2, m2 := landedHead()
	if _, named := m2[6]; named || !check(h2, m2) {
		t.Fatal("a zero chunk marked equal to an absent base: cur absent is not found landed")
	}
	m2[6] = other
	if check(h2, m2) {
		t.Fatal("a zero chunk marked equal to an absent base: cur naming a reference is found landed")
	}
}

// On the v1.1 format a commit whose reply was lost settles by change: HEAD
// names the cut's change and its marks, so it landed, although an index the
// cut neither changed nor captured names something else there (that index
// is not part of this proposal). The full comparison would call it a HEAD
// that moved past the commit and refuse the cut.
func TestV11LostCommitReplySettlesByChange(t *testing.T) {
	withV11Format(t)
	s, _ := v11Store(t)
	f := newFakeChunkRemote()
	l := v11Attach(t, s, f)
	w := newWriteLog()
	w.write(t, s, 2*ctChunkBlocks, 0x22)
	w.write(t, s, 9*ctChunkBlocks, 0x99)
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	if !l.commitByChange() {
		t.Fatal("setup: the layer does not commit by change")
	}
	w.write(t, s, 2*ctChunkBlocks, 0x23)
	f.mu.Lock()
	f.casModes = []fakeCASMode{casAppliedLost}
	f.afterCAS = func(f *fakeChunkRemote) { f.head.Chunks[9] = f.head.Chunks[2] }
	f.mu.Unlock()
	res, err := l.Cut(ctTimeout(t))
	if err != nil {
		t.Fatalf("a landed commit by change whose reply was lost: %v", err)
	}
	if res.Head.Chunks[9] != res.Head.Chunks[2] {
		t.Fatal("the settled HEAD is not the one read back")
	}
}

// On the v1.1 format a cut copies HEAD's chunks for its candidates only: its
// base names those (at S and at S/16 chunks alike), and a landed commit
// changes HEAD in place (the same map, the changed chunk replaced), where
// the full form copied every chunk at the barrier, for the proposal and at
// the install.
func TestV11CutCopiesOnlyItsCandidates(t *testing.T) {
	withV11Format(t)
	s, _ := v11Store(t)
	f := newFakeChunkRemote()
	l := v11Attach(t, s, f)
	w := newWriteLog()
	for c := uint32(0); c < 4; c++ {
		w.write(t, s, c*ctChunkBlocks, byte(0x40+c))
	}
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	l.stMu.Lock()
	before := reflect.ValueOf(l.head.Chunks).Pointer()
	l.stMu.Unlock()
	w.write(t, s, 2*ctChunkBlocks, 0x77)
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	l.stMu.Lock()
	after, n, ref2 := reflect.ValueOf(l.head.Chunks).Pointer(), len(l.head.Chunks), l.head.Chunks[2]
	l.stMu.Unlock()
	if after != before {
		t.Fatal("a landed commit by change copied HEAD's chunk map instead of changing it in place")
	}
	remote, err := f.GetHead(ctTimeout(t))
	if err != nil {
		t.Fatal(err)
	}
	if got := remote.Chunks; n != len(got) || ref2 != got[2] {
		t.Fatalf("HEAD changed in place is not the remote's: %d chunks, chunk 2 %+v; remote %d, %+v", n, ref2, len(got), got[2])
	}
	for _, s := range []uint64{16384, 16384 / 16} {
		h := chunkHead{Gen: 5, Epoch: 1, Holder: "h", Chunks: make(map[uint64]chunkRef, s)}
		for i := uint64(0); i < s; i++ {
			h.Chunks[i] = chunkRef{Key: fmt.Sprintf("k%d", i), Encoding: "full"}
		}
		l.stMu.Lock()
		saved := l.head
		l.setHeadLocked(h)
		base := l.cutBaseLocked(map[uint64]bool{3: true, 9: true, s + 1: true}) // s+1: a candidate HEAD names nothing at
		l.setHeadLocked(saved)
		l.stMu.Unlock()
		if len(base.Chunks) != 2 || base.Chunks[3] != h.Chunks[3] || base.Chunks[9] != h.Chunks[9] || base.Gen != 5 || base.Holder != "h" {
			t.Fatalf("S=%d: the cut's base holds %d chunks (want its 2 named candidates) and identity gen %d holder %q", s, len(base.Chunks), base.Gen, base.Holder)
		}
	}
}
