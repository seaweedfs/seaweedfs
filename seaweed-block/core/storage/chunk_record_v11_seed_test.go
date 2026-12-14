package storage

import (
	"crypto/sha256"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/chunkkernel"
)

// The attach takes the clean stop from its config: a v1.0.x store holding
// HEAD's image (chunks 1 and 2 written; every other chunk zero, so not named
// in HEAD), synced at HEAD's position, upgrades with every chunk hash-known and published with its
// content's hash; without the proof every chunk is unknown, for the pass.
func TestV11AttachSeedsFromTheCleanStopInItsConfig(t *testing.T) {
	withoutUpgradePass(t) // the upgrade's own state, or a measurement the pass only slows
	for _, tc := range []struct {
		name  string
		proof bool
		want  chunkkernel.Kind
	}{{"with the proof", true, chunkkernel.HashPublished}, {"without", false, chunkkernel.Unknown}} {
		t.Run(tc.name, func(t *testing.T) {
			withV11Format(t)
			s, _ := v11Store(t)
			if err := s.SetLayoutIdentity("claim-a", false); err != nil {
				t.Fatal(err)
			}
			n := int(s.NumBlocks())
			src := make([]byte, n*ctBlockSize)
			written := []int{}
			for lba := ctChunkBlocks; lba < 3*ctChunkBlocks; lba++ { // chunks 1 and 2
				copy(src[lba*ctBlockSize:], makeBlock(ctBlockSize, byte(0x40+lba)))
				written = append(written, lba)
			}
			for _, lba := range written {
				if _, err := s.Write(uint32(lba), src[lba*ctBlockSize:(lba+1)*ctBlockSize]); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := s.Sync(); err != nil {
				t.Fatal(err)
			}
			pos := syncedPos(s)
			f := newFakeChunkRemote()
			f.seedHead(t, src, pos, 1)
			cfg := ctConfig(2)
			cfg.Bitmap = nil
			if tc.proof {
				cfg.CleanStop = &ChunkCleanStop{Position: pos, ClaimID: "claim-a"}
			}
			l := mustAttach(t, s, f, cfg).(*chunkLayerImpl)
			for c := uint64(0); c < l.numChunks; c++ {
				if k := shadowKind(l, c); k != tc.want {
					t.Fatalf("chunk %d opened %s, want %s", c, k, tc.want)
				}
				if !tc.proof {
					continue
				}
				l.shadow.rec.mu.Lock()
				got := l.shadow.rec.hashes[c]
				l.shadow.rec.mu.Unlock()
				first := int(c) * ctChunkBlocks * ctBlockSize
				if want := sha256.Sum256(src[first : first+ctChunkBlocks*ctBlockSize]); got != want {
					t.Fatalf("chunk %d seeded with %x, want its content's %x", c, got[:4], want[:4])
				}
			}
		})
	}
}
