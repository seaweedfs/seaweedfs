package storage

import (
	"bytes"
	"context"
	"errors"
	"log"
	"strings"
	"sync/atomic"
	"testing"
)

func (f *fakeChunkRemote) SetHeadFormat(v11 bool, _ uint8) bool {
	f.mu.Lock()
	f.writeV11 = v11
	f.mu.Unlock()
	return true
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
		casBefore := f.stats().cas
		if _, err := r.Write(1, makeBlock(ctBlockSize, 0xA2)); err != nil {
			t.Fatal(err)
		}
		if _, err := l2.Cut(ctTimeout(t)); err != nil {
			t.Fatal(err)
		}
		if f.stats().cas == casBefore || f.HeadV11() || l2.Stats().FormatV11 {
			t.Fatalf("the cut after the restart at level 0: published %v, HEAD v1 %v, stats v1.1 %v; want a version-0 publication", f.stats().cas != casBefore, f.HeadV11(), l2.Stats().FormatV11)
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
		before := f.stats()
		if _, err := levelAttach(t, r, f, 0); !errors.Is(err, ErrFormatLevelBehindStore) {
			t.Fatalf("level 0 over a v1.1 store with a version-0 HEAD: %v, want format_level_behind_store", err)
		}
		if after := f.stats(); f.HeadV11() || after.cas != before.cas || after.puts != before.puts {
			t.Fatalf("the refused attach wrote: HEAD v1 %v, CAS %d->%d, puts %d->%d; want nothing", f.HeadV11(), before.cas, after.cas, before.puts, after.puts)
		}
		l3, err := levelAttach(t, r, f, 1)
		if err != nil || !l3.v11 || l3.Stats().FormatLevelBehindVolume {
			t.Fatalf("level 1 after the refusal: %v (v1.1 %v); want opened normally", err, l3 != nil && l3.v11)
		}
	})
}

// At level 0 an unmarked store under a HEAD already at version 1 (another
// holder upgraded the volume) is served as v1.1: the volume's format is
// already 1, so upgrading the local store raises nothing, and a HEAD never
// goes back to version 0. It is reported as format_level_behind_volume.
func TestAttachAtLevelZeroOfAV11HeadOverAnUnmarkedStore(t *testing.T) {
	v10Only(t)
	withoutUpgradePass(t)
	s, _, f := uncleanUpgradeStore(t)
	f.mu.Lock()
	f.headV11 = true // the volume's HEAD is already version 1
	f.mu.Unlock()
	var out bytes.Buffer
	prior := log.Writer()
	log.SetOutput(&out)
	l, err := levelAttach(t, s, f, 0)
	log.SetOutput(prior)
	if err != nil {
		t.Fatalf("level 0 over a version-1 HEAD: %v, want served", err)
	}
	if n := strings.Count(out.String(), "level=WARN storage: chunk layer attach: format_level_behind_volume"); n != 1 {
		t.Fatalf("a volume with an assigned level 0 over a version-1 HEAD: %d warnings, want 1:\n%s", n, out.String())
	}
	if !l.v11 || !storeMarked(t, s) || !l.Stats().FormatLevelBehindVolume || !l.Stats().FormatV11 {
		t.Fatalf("level 0 over a version-1 HEAD: v1.1 %v, marked %v, behind %v; want served as v1.1, reported", l.v11, storeMarked(t, s), l.Stats().FormatLevelBehindVolume)
	}
	if _, err := s.Write(0, makeBlock(ctBlockSize, 0xC1)); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	wrote := f.writeV11
	f.mu.Unlock()
	if !wrote {
		t.Fatal("the cut over a version-1 HEAD was set to write version 0")
	}
}

// formatlessRemote hides the fake's HEAD-format methods (an interface
// field promotes only chunkRemote's).
type formatlessRemote struct{ chunkRemote }

// A v1.1 attach over a remote that cannot take the HEAD format is refused
// before it writes anything: it would publish v1.0 HEADs over a v1.1 store.
// At level 0 over a v1.0 store such a remote attaches as before.
func TestAV11AttachRefusesARemoteWithoutTheHeadFormat(t *testing.T) {
	v10Only(t)
	withoutUpgradePass(t)
	s, _, f := uncleanUpgradeStore(t)
	cfg := ctConfig(2)
	cfg.Bitmap = nil
	cfg.FormatLevel = 1
	before := f.stats()
	if _, err := attachChunkLayer(s, formatlessRemote{f}, cfg); !errors.Is(err, ErrHeadFormatUnsupported) {
		t.Fatalf("level 1 over a remote without the HEAD format: %v, want head_format_unsupported", err)
	}
	if after := f.stats(); storeMarked(t, s) || after.cas != before.cas || after.puts != before.puts {
		t.Fatalf("the refused attach wrote: marked %v, CAS %d->%d, puts %d->%d", storeMarked(t, s), before.cas, after.cas, before.puts, after.puts)
	}
	cfg.FormatLevel = 0
	l, err := attachChunkLayer(s, formatlessRemote{f}, cfg)
	if err != nil {
		t.Fatalf("level 0 over a v1.0 store and a remote without the HEAD format: %v", err)
	}
	_ = l.Close()
}

// Level 1 marks the store at attach; HEAD becomes version 1 at the first v1.1
// cut. A crash between the two (a marked store under a version-0 HEAD, still
// at level 1) reattaches at level 1 as v1.1, and the next cut writes the
// version-1 HEAD.
func TestALevelOneCrashBeforeTheFirstCutReattachesAsV11(t *testing.T) {
	v10Only(t)
	withoutUpgradePass(t)
	s, path, f := uncleanUpgradeStore(t)
	if _, err := levelAttach(t, s, f, 1); err != nil {
		t.Fatal(err)
	}
	if !storeMarked(t, s) || f.HeadV11() {
		t.Fatalf("setup: marked %v, HEAD v1 %v; want a marked store under a version-0 HEAD", storeMarked(t, s), f.HeadV11())
	}
	crashStore(t, s) // killed between the attach and its first cut
	r := reopenRecovered(t, path)
	r.HoldExtentDrainUntilChunkLayer()
	l, err := levelAttach(t, r, f, 1)
	if err != nil || !l.v11 || l.Stats().FormatLevelBehindVolume {
		t.Fatalf("the reattach at level 1: %v (v1.1 %v); want v1.1, not behind", err, l != nil && l.v11)
	}
	if _, err := r.Write(0, makeBlock(ctBlockSize, 0xD1)); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	if !f.HeadV11() {
		t.Fatal("the first cut after the reattach wrote a version-0 HEAD")
	}
}

// decliningRemote advertises the HEAD format but does not take it (a
// wrapper over a remote without it): SetHeadFormat answers false.
type decliningRemote struct{ *fakeChunkRemote }

func (decliningRemote) SetHeadFormat(bool, uint8) bool { return false }

// A v1.1 attach whose remote advertises the HEAD format but declines it is
// refused before anything local is written: the store stays unmarked, the
// remote sees no write. Its capable twin attaches and upgrades.
func TestAV11AttachRefusesARemoteThatDeclinesTheHeadFormat(t *testing.T) {
	v10Only(t)
	withoutUpgradePass(t)
	s, _, f := uncleanUpgradeStore(t)
	cfg := ctConfig(2)
	cfg.Bitmap = nil
	cfg.FormatLevel = 1
	before := f.stats()
	if _, err := attachChunkLayer(s, decliningRemote{f}, cfg); !errors.Is(err, ErrHeadFormatUnsupported) {
		t.Fatalf("level 1 over a remote that declines the HEAD format: %v, want head_format_unsupported", err)
	}
	if after := f.stats(); storeMarked(t, s) || after.cas != before.cas || after.puts != before.puts {
		t.Fatalf("the refused attach wrote: marked %v, CAS %d->%d, puts %d->%d", storeMarked(t, s), before.cas, after.cas, before.puts, after.puts)
	}
	l, err := levelAttach(t, s, f, 1) // the capable twin
	if err != nil || !l.v11 || !storeMarked(t, s) {
		t.Fatalf("level 1 over a capable remote: %v; want upgraded", err)
	}
}

// A store this start created (a new volume: an empty HEAD, every chunk local
// and zero) upgraded at level 1 with no clean-stop proof runs no compare pass
// and holds no cut, so the first cut (a snapshot right after a new volume
// starts) is not refused in_progress. A fresh-from-HEAD store whose chunks
// are absent runs none either (nothing unknown).
func TestAFreshStoreAtLevelOneRunsNoUpgradePass(t *testing.T) {
	for _, tc := range []string{"created this start, empty HEAD", "fresh from HEAD, chunks absent"} {
		t.Run(tc, func(t *testing.T) {
			withV11Format(t)
			withoutPassWait(t)
			var s *WALStore
			var l *chunkLayerImpl
			if tc == "created this start, empty HEAD" {
				s, _ = newChunkTestStore(t)
				cfg := ctConfig(2)
				cfg.Bitmap = nil
				cfg.FreshFromHead, cfg.CreatedThisStart = true, true
				l = mustAttach(t, s, newFakeChunkRemote(), cfg).(*chunkLayerImpl)
			} else {
				s, l, _ = lazyFreshVolume(t)
			}
			l.stMu.Lock()
			pass := l.pass
			l.stMu.Unlock()
			if pass != nil {
				t.Fatalf("%s: an upgrade pass started (status %+v); want none", tc, l.Stats().UpgradePass)
			}
			if _, err := s.Write(1, makeBlock(ctBlockSize, 0xF1)); err != nil {
				t.Fatal(err)
			}
			var refusal *ErrUpgradePassInProgress
			if _, err := l.Cut(ctTimeout(t)); errors.As(err, &refusal) || err != nil {
				t.Fatalf("%s: the first cut at level 1: %v, want it to run", tc, err)
			}
		})
	}
}

// A store created at level 1 is born v1.1: its compare record is
// written as done, so a restart before its first cut (no longer created
// this start) runs no pass either and its first cut is not held.
func TestAStoreCreatedAtLevelOneNeverRunsTheUpgradePass(t *testing.T) {
	withV11Format(t)
	withoutPassWait(t)
	s, path := newChunkTestStore(t)
	f := newFakeChunkRemote()
	cfg := ctConfig(2)
	cfg.Bitmap = nil
	cfg.FreshFromHead, cfg.CreatedThisStart = true, true
	first := mustAttach(t, s, f, cfg).(*chunkLayerImpl)
	chunks := first.numChunks
	_, epoch := s.ChunkStateMarker()
	// A written block: a local chunk a forbidden pass would compare.
	if _, err := s.Write(0, makeBlock(ctBlockSize, 0xF1)); err != nil {
		t.Fatal(err)
	}
	crashStore(t, s) // killed before its first cut
	// The compare record is durable before the restart: done, nothing compared.
	if c, err := readUpgradePassCursor(chunkRecordDir(path), epoch); err != nil || c.Next != chunks || c.Compared != 0 {
		t.Fatalf("the durable compare record of a store created at level 1: %+v (err %v), want done at %d with nothing compared", c, err, chunks)
	}
	var compares atomic.Int64
	upgradeCompareTestHook = func(context.Context, uint64) { compares.Add(1) }
	t.Cleanup(func() { upgradeCompareTestHook = nil })
	r := reopenRecovered(t, path)
	r.HoldExtentDrainUntilChunkLayer()
	cfg.FreshFromHead, cfg.CreatedThisStart = false, false
	l := mustAttach(t, r, f, cfg).(*chunkLayerImpl)
	if p := l.pass; p != nil {
		if compared, _, done := p.progress(); !done || compared != 0 {
			t.Fatalf("the restart of a store created at level 1: pass %+v, want none or one ended with nothing compared (its compare record is done)", l.Stats().UpgradePass)
		}
	}
	if _, err := r.Write(1, makeBlock(ctBlockSize, 0xF2)); err != nil {
		t.Fatal(err)
	}
	var refusal *ErrUpgradePassInProgress
	if _, err := l.Cut(ctTimeout(t)); errors.As(err, &refusal) || err != nil {
		t.Fatalf("the first cut after the restart: %v, want it to run", err)
	}
	if n := compares.Load(); n != 0 {
		t.Fatalf("the restart of a store created at level 1 made %d upgrade compares, want 0", n)
	}
}
