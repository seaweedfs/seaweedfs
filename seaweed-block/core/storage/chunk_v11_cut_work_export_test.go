package storage

import "testing"

// CutWorkForTest exposes a chunk layer on a mapped store of numBlocks
// one-block chunks, attached to remote (the external regression uses
// chunkstore's LayoutRemote), on the v1.1 format when v11 is set: write
// writes one block, cut cuts and reports the cut's manifest reads and writes.
func CutWorkForTest(t *testing.T, remote ChunkRemote, numBlocks uint32, epoch uint64, holder string, v11 bool) (write func(lba uint32, fill byte), cut func() (segReads, segWrites, rootReads int64)) {
	t.Helper()
	if v11 {
		withV11Format(t)
	} else {
		v10Only(t)
	}
	s, err := createMappedWALStoreV3ForTest(t.TempDir()+"/mapped", numBlocks, 4096, v3TestWAL, WModeStrict, 1)
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	t.Cleanup(func() { s.Close() })
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	cfg := ctConfig(epoch)
	cfg.ChunkBlocks, cfg.Holder, cfg.Bitmap = 1, holder, nil
	layer := mustAttach(t, s, remote, cfg)
	write = func(lba uint32, fill byte) {
		t.Helper()
		if _, err := s.Write(lba, blk(fill)); err != nil {
			t.Fatal(err)
		}
	}
	cut = func() (int64, int64, int64) {
		t.Helper()
		res, err := layer.Cut(ctTimeout(t))
		if err != nil {
			t.Fatal(err)
		}
		return res.Stats.ManifestSegmentReads, res.Stats.ManifestSegmentWrites, res.Stats.ManifestRootReads
	}
	return write, cut
}
