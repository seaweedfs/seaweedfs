package storage

import (
	"context"
	"crypto/sha256"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/chunkkernel"
)

// After an unclean stop there is no clean-stop proof, so the v1.0.x upgrade
// leaves every whole local chunk unknown (U). The attach then runs the
// compare pass, which leaves none unknown: a chunk equal to HEAD becomes
// hash-known and published with HEAD's hash; a chunk that differs from HEAD
// stays a candidate, never with HEAD's hash.
//
// HEAD names chunks 1, 2 and 3; the store holds chunks 1 and 2 as HEAD has
// them and chunk 3 with other bytes; every other chunk is zero on both sides.
//
// The wait below is a bound on a pass over 16 chunks; once the pass reports
// its completion, that signal can replace it.
func TestV11UncleanUpgradeLeavesNoUnknownAfterThePass(t *testing.T) {
	withV11Format(t)
	withoutPassWait(t) // the test watches the pass from the attach on
	s, _ := v11Store(t)
	if err := s.SetLayoutIdentity("claim-a", false); err != nil {
		t.Fatal(err)
	}
	n := int(s.NumBlocks())
	head := make([]byte, n*ctBlockSize)
	for lba := ctChunkBlocks; lba < 4*ctChunkBlocks; lba++ { // chunks 1, 2, 3 in HEAD
		copy(head[lba*ctBlockSize:], makeBlock(ctBlockSize, byte(0x40+lba)))
	}
	for lba := ctChunkBlocks; lba < 4*ctChunkBlocks; lba++ {
		b := head[lba*ctBlockSize : (lba+1)*ctBlockSize]
		if lba >= 3*ctChunkBlocks { // chunk 3 differs locally
			b = makeBlock(ctBlockSize, byte(0x90+lba))
		}
		if _, err := s.Write(uint32(lba), b); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	f := newFakeChunkRemote()
	f.seedHead(t, head, syncedPos(s), 1)
	cfg := ctConfig(2)
	cfg.Bitmap = nil // and no CleanStop: an unclean stop
	// The control samples chunk 1 before the pass compares anything: the
	// pass is held at its first compare (the hook runs before any read or
	// state change, and the pass compares one chunk at a time) until the
	// control has read U. Without the hold, a fast pass legitimately turns
	// chunk 1 from U to HP (it equals HEAD) before the sample.
	release := make(chan struct{})
	var once sync.Once
	open := func() { once.Do(func() { close(release) }) }
	t.Cleanup(open)
	oldHook := upgradeCompareTestHook
	upgradeCompareTestHook = func(ctx context.Context, _ uint64) {
		select {
		case <-release:
		case <-ctx.Done():
		}
	}
	t.Cleanup(func() { upgradeCompareTestHook = oldHook })
	l := mustAttach(t, s, f, cfg).(*chunkLayerImpl)
	// A slow scheduler between the attach and the sample (as on a loaded
	// runner): with the pass held, the sample still sees U.
	time.Sleep(300 * time.Millisecond)

	if k := shadowKind(l, 1); k != chunkkernel.Unknown {
		t.Fatalf("the control needs an upgrade without a seed: chunk 1 opened %s, want U", k)
	}
	open()
	bound := 20 * time.Second
	for deadline := time.Now().Add(bound); ; time.Sleep(50 * time.Millisecond) {
		var unknown []uint64
		for c := uint64(0); c < l.numChunks; c++ {
			if shadowKind(l, c) == chunkkernel.Unknown {
				unknown = append(unknown, c)
			}
		}
		if len(unknown) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("after %s chunks %v are still unknown: no compare pass ran over the upgraded store", bound, unknown)
		}
	}
	hashOf := func(c uint64) [32]byte {
		l.shadow.rec.mu.Lock()
		defer l.shadow.rec.mu.Unlock()
		return l.shadow.rec.hashes[c]
	}
	for _, c := range []uint64{1, 2} {
		first := int(c) * ctChunkBlocks * ctBlockSize
		want := sha256.Sum256(head[first : first+ctChunkBlocks*ctBlockSize])
		if k, h := shadowKind(l, c), hashOf(c); k != chunkkernel.HashPublished || h != want {
			t.Fatalf("chunk %d equal to HEAD ended %s with hash %x, want HP with HEAD's %x", c, k, h[:4], want[:4])
		}
	}
	first := 3 * ctChunkBlocks * ctBlockSize
	headSum := sha256.Sum256(head[first : first+ctChunkBlocks*ctBlockSize])
	if k, h := shadowKind(l, 3), hashOf(3); k == chunkkernel.HashPublished && h == headSum {
		t.Fatal("chunk 3, which differs from HEAD, ended published with HEAD's hash")
	}
}
