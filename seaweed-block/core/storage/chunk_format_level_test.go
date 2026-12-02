package storage

import (
	"errors"
	"testing"
)

func (f *fakeChunkRemote) SetHeadFormatV11(v11 bool) {
	f.mu.Lock()
	f.writeV11 = v11
	f.mu.Unlock()
}

func (f *fakeChunkRemote) HeadV11() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.headV11
}

func levelAttach(t *testing.T, s *WALStore, f *fakeChunkRemote, level uint8) (*chunkLayerImpl, error) {
	t.Helper()
	cfg := ctConfig(2)
	cfg.Bitmap = nil
	cfg.FormatLevel = level
	l, err := attachChunkLayer(s, f, cfg)
	if err != nil {
		return nil, err
	}
	li := l.(*chunkLayerImpl)
	waitReconciledForTest(t, li)
	t.Cleanup(func() { _ = li.Close() })
	return li, nil
}

func storeMarked(t *testing.T, s *WALStore) bool {
	t.Helper()
	m, _ := s.ChunkStateMarker()
	return m
}

// At format level 0 (the assignment's, absent = 0) a v1.0 store stays on the
// v1.0 format across attach, cut and restart: no upgrade (unmarked), the
// layer runs v1.0 and every HEAD it writes is version 0. At level 1 the same
// store upgrades at attach and the cut writes a version-1 HEAD.
func TestAttachFormatFollowsTheAssignedLevel(t *testing.T) {
	v10Only(t) // the attach's own level, never the package's test mode
	withoutUpgradePass(t)
	t.Run("level 0", func(t *testing.T) {
		s, path, f := uncleanUpgradeStore(t)
		l, err := levelAttach(t, s, f, 0)
		if err != nil {
			t.Fatal(err)
		}
		if l.v11 || storeMarked(t, s) {
			t.Fatalf("level 0 attach: v1.1 %v, store marked %v; want the v1.0 format", l.v11, storeMarked(t, s))
		}
		if _, err := s.Write(0, makeBlock(ctBlockSize, 0xA0)); err != nil {
			t.Fatal(err)
		}
		if _, err := l.Cut(ctTimeout(t)); err != nil {
			t.Fatal(err)
		}
		if f.HeadV11() {
			t.Fatal("a level-0 cut wrote a version-1 HEAD")
		}
		crashStore(t, s)
		r := reopenRecovered(t, path)
		r.HoldExtentDrainUntilChunkLayer()
		l2, err := levelAttach(t, r, f, 0)
		if err != nil {
			t.Fatal(err)
		}
		if l2.v11 || storeMarked(t, r) || f.HeadV11() {
			t.Fatalf("after the restart at level 0: v1.1 %v, marked %v, HEAD v1 %v; want v1.0 throughout", l2.v11, storeMarked(t, r), f.HeadV11())
		}
	})
	t.Run("level 1", func(t *testing.T) {
		s, _, f := uncleanUpgradeStore(t)
		l, err := levelAttach(t, s, f, 1)
		if err != nil {
			t.Fatal(err)
		}
		if !l.v11 || !storeMarked(t, s) {
			t.Fatalf("level 1 attach: v1.1 %v, store marked %v; want the store upgraded", l.v11, storeMarked(t, s))
		}
		if _, err := s.Write(0, makeBlock(ctBlockSize, 0xA1)); err != nil {
			t.Fatal(err)
		}
		if _, err := l.Cut(ctTimeout(t)); err != nil {
			t.Fatal(err)
		}
		if !f.HeadV11() {
			t.Fatal("a level-1 cut wrote a version-0 HEAD")
		}
	})
}

// The level only decides whether an attach may raise a volume's format. At
// level 0 a store already on v1.1 is served as v1.1 when its HEAD is version
// 1 too (reported as format_level_behind_volume), and refused typed
// (format_level_behind_store) when HEAD is still version 0, which serving
// would have to raise; a level-1 attach then opens it normally.
func TestAttachAtLevelZeroOfAnUpgradedStore(t *testing.T) {
	v10Only(t)
	withoutUpgradePass(t)
	t.Run("HEAD version 1: served, reported", func(t *testing.T) {
		s, path, f := uncleanUpgradeStore(t)
		l, err := levelAttach(t, s, f, 1)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Write(0, makeBlock(ctBlockSize, 0xB1)); err != nil {
			t.Fatal(err)
		}
		if _, err := l.Cut(ctTimeout(t)); err != nil || !f.HeadV11() {
			t.Fatalf("setup: level-1 cut %v, HEAD v1 %v", err, f.HeadV11())
		}
		crashStore(t, s)
		r := reopenRecovered(t, path)
		r.HoldExtentDrainUntilChunkLayer()
		l2, err := levelAttach(t, r, f, 0)
		if err != nil {
			t.Fatalf("level 0 over a v1.1 store and HEAD: %v, want served", err)
		}
		if !l2.v11 || !l2.Stats().FormatLevelBehindVolume {
			t.Fatalf("level 0 over v1.1: v1.1 %v, behind reported %v; want served as v1.1 and reported", l2.v11, l2.Stats().FormatLevelBehindVolume)
		}
	})
	t.Run("HEAD version 0: refused, then a level-1 attach opens it", func(t *testing.T) {
		s, path, f := uncleanUpgradeStore(t)
		l, err := levelAttach(t, s, f, 1) // upgrades the store, no cut: HEAD stays version 0
		if err != nil {
			t.Fatal(err)
		}
		if !storeMarked(t, s) || f.HeadV11() {
			t.Fatalf("setup: marked %v, HEAD v1 %v; want a marked store under a version-0 HEAD", storeMarked(t, s), f.HeadV11())
		}
		_ = l
		crashStore(t, s)
		r := reopenRecovered(t, path)
		r.HoldExtentDrainUntilChunkLayer()
		if _, err := levelAttach(t, r, f, 0); !errors.Is(err, ErrFormatLevelBehindStore) {
			t.Fatalf("level 0 over a v1.1 store with a version-0 HEAD: %v, want format_level_behind_store", err)
		}
		if f.HeadV11() {
			t.Fatal("the refused attach wrote a version-1 HEAD")
		}
		l3, err := levelAttach(t, r, f, 1)
		if err != nil || !l3.v11 || l3.Stats().FormatLevelBehindVolume {
			t.Fatalf("level 1 after the refusal: %v (v1.1 %v); want opened normally", err, l3 != nil && l3.v11)
		}
	})
}
