package storage

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/chunkkernel"
)

// uncleanUpgradeStore is a v1.0 store of 16 chunks written as HEAD has them
// (chunks 1-3 nonzero), and a fake remote holding that HEAD: attached on the
// v1.1 format with no clean-stop proof, every chunk opens unknown.
func uncleanUpgradeStore(t *testing.T) (*WALStore, string, *fakeChunkRemote) {
	t.Helper()
	s, path := v11Store(t)
	if err := s.SetLayoutIdentity("claim-a", false); err != nil {
		t.Fatal(err)
	}
	head := make([]byte, int(s.NumBlocks())*ctBlockSize)
	for lba := ctChunkBlocks; lba < 4*ctChunkBlocks; lba++ {
		copy(head[lba*ctBlockSize:], makeBlock(ctBlockSize, byte(0x40+lba)))
		if _, err := s.Write(uint32(lba), head[lba*ctBlockSize:(lba+1)*ctBlockSize]); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	f := newFakeChunkRemote()
	f.seedHead(t, head, syncedPos(s), 1)
	return s, path, f
}

func uncleanAttach(t *testing.T, s *WALStore, f *fakeChunkRemote) *chunkLayerImpl {
	t.Helper()
	cfg := ctConfig(2)
	cfg.Bitmap = nil
	return mustAttach(t, s, f, cfg).(*chunkLayerImpl)
}

func waitPass(t *testing.T, l *chunkLayerImpl, what string, ok func(UpgradePassStatus) bool) UpgradePassStatus {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		st := l.Stats().UpgradePass
		if ok(st) {
			return st
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: pass status %+v", what, st)
		}
	}
}

// withoutUpgradePass attaches with no compare pass after the upgrade, for a
// test of the upgrade itself (the record state it leaves) or of something
// the pass would only slow down.
func withoutUpgradePass(t *testing.T) {
	t.Helper()
	upgradePassTestDisabled = true
	t.Cleanup(func() { upgradePassTestDisabled = false })
}

// blockPassAt makes the pass stop at chunk at (inside its compare) until the
// returned release is called or the pass is stopped (Close); reached is
// closed when it gets there. The test acts while the pass is held there, with
// no timing, and no cleanup order can join a held pass.
func blockPassAt(t *testing.T, at uint64) (reached <-chan struct{}, release func()) {
	t.Helper()
	withoutPassWait(t)
	r, rel := make(chan struct{}), make(chan struct{})
	var once, relOnce sync.Once
	upgradeCompareTestHook = func(ctx context.Context, idx uint64) {
		if idx == at {
			once.Do(func() { close(r) })
			select {
			case <-rel:
			case <-ctx.Done():
			}
		}
	}
	release = func() { relOnce.Do(func() { close(rel) }) }
	t.Cleanup(func() { release(); upgradeCompareTestHook, upgradePassTestPersistEvery = nil, 0 })
	return r, release
}

func waitReached(t *testing.T, reached <-chan struct{}) {
	t.Helper()
	select {
	case <-reached:
	case <-time.After(20 * time.Second):
		t.Fatal("the pass never reached its barrier")
	}
}

// A stop mid-pass never waits for the pass: Close returns at once, with the
// pages of the chunks compared so far written and the cursor persisted. The
// next attach resumes at that cursor (no chunk below it is compared again),
// the status carries the count across the stop, and the pass ends with no
// chunk unknown.
func TestV11UpgradePassStopResumesAtTheCursor(t *testing.T) {
	withV11Format(t)
	const at = 5
	reached, _ := blockPassAt(t, at)
	upgradePassTestPersistEvery = 2
	s, path, f := uncleanUpgradeStore(t)
	l := uncleanAttach(t, s, f)
	waitReached(t, reached) // chunks 0-4 compared, the pass held inside chunk 5
	if st := l.Stats().UpgradePass; st.State != "running" || st.Total != l.numChunks {
		t.Fatalf("status while held: %+v", st)
	}
	closed := make(chan error, 1)
	go func() { closed <- l.Close() }() // the stop releases the held compare: no release() can win before it
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Close waited for the rest of the pass")
	}
	_, epoch := s.ChunkStateMarker()
	cur, err := readUpgradePassCursor(chunkRecordDir(path), epoch)
	// The stop lands inside chunk at's compare: the cursor is at+1 when that
	// compare completed, at when it was cut short; every chunk below it is
	// compared either way.
	if err != nil || (cur.Next != at && cur.Next != at+1) || cur.Compared != cur.Next {
		t.Fatalf("the cursor at the stop: %+v %v; want next %d or %d with every chunk below it compared", cur, err, at, at+1)
	}
	crashStore(t, s)
	r := reopenRecovered(t, path)
	r.HoldExtentDrainUntilChunkLayer()
	var mu sync.Mutex
	var again []uint64
	upgradeCompareTestHook = func(_ context.Context, idx uint64) {
		mu.Lock()
		again = append(again, idx)
		mu.Unlock()
	}
	l2 := uncleanAttach(t, r, f)
	st := waitPass(t, l2, "the resumed pass never ended", func(st UpgradePassStatus) bool { return st.State == "done" })
	mu.Lock()
	defer mu.Unlock()
	for _, idx := range again {
		if idx < cur.Next {
			t.Fatalf("the resumed pass compared chunk %d again, below its cursor %d", idx, cur.Next)
		}
	}
	if st.Compared != l2.numChunks {
		t.Fatalf("done status %+v; want every one of %d chunks compared across the stop", st, l2.numChunks)
	}
	for c := uint64(0); c < l2.numChunks; c++ {
		if k := shadowKind(l2, c); k == chunkkernel.Unknown {
			t.Fatalf("chunk %d still unknown after the resumed pass", c)
		}
	}
}

// Every request that seals or publishes waits for the pass: while it runs, a
// cut and a sealing detach are refused with ErrUpgradePassInProgress (its
// progress, nothing published, HEAD still active); once it is done the same
// cut and detach succeed. A sealing detach never degrades to an unsealed one.
func TestV11SealingRequestsWaitForTheUpgradePass(t *testing.T) {
	withV11Format(t)
	reached, release := blockPassAt(t, 3)
	s, _, f := uncleanUpgradeStore(t)
	l := uncleanAttach(t, s, f)
	waitReached(t, reached) // the pass is running, held inside chunk 3
	casBefore := f.stats().cas
	for name, op := range map[string]func() error{
		"cut":    func() error { _, err := l.Cut(ctTimeout(t)); return err },
		"detach": func() error { _, err := l.Detach(ctTimeout(t)); return err },
	} {
		var refusal *ErrUpgradePassInProgress
		if err := op(); !errors.As(err, &refusal) || refusal.Total != l.numChunks {
			t.Fatalf("%s during the pass: %v, want ErrUpgradePassInProgress with the progress", name, err)
		}
	}
	if f.stats().cas != casBefore || chunkHeadIsDetached(f.stats().head) {
		t.Fatal("a refused request published or detached HEAD")
	}
	release()
	waitPass(t, l, "the pass never ended", func(st UpgradePassStatus) bool { return st.State == "done" })
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatalf("cut after the pass: %v", err)
	}
	r, err := l.Detach(ctTimeout(t))
	if err != nil || r.Head.State != chunkHeadDetached {
		t.Fatalf("sealing detach after the pass: %+v %v, want a sealed (detached) HEAD", r.Head, err)
	}
}

// A page rebuilt at open (damage) leaves its chunks unknown again behind the
// pass's cursor: the attach rewinds the cursor, durably and before any
// request is admitted, to the first of them and compares them again, so none
// stays unknown. Both a pass that had ended (a completed cursor) and one
// stopped midway (a partial cursor) rewind.
func TestV11UpgradePassRewindsBelowItsCursorAfterARebuiltPage(t *testing.T) {
	for _, partial := range []bool{false, true} {
		t.Run(map[bool]string{false: "completed cursor", true: "partial cursor"}[partial], func(t *testing.T) {
			withV11Format(t)
			s, path, f := uncleanUpgradeStore(t)
			var l *chunkLayerImpl
			if partial {
				reached, _ := blockPassAt(t, 8)
				upgradePassTestPersistEvery = 2
				l = uncleanAttach(t, s, f)
				waitReached(t, reached)
				closed := make(chan error, 1)
				go func() { closed <- l.Close() }() // the stop, not a release, lets the held compare go
				select {
				case err := <-closed:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(10 * time.Second):
					t.Fatal("Close waited for the rest of the pass")
				}
				upgradeCompareTestHook = nil
			} else {
				l = uncleanAttach(t, s, f) // waits for the pass: it ends
				if st := l.Stats().UpgradePass; st.State != "done" {
					t.Fatalf("setup: pass %+v, want done", st)
				}
				if err := l.shadow.rec.Flush(); err != nil {
					t.Fatal(err)
				}
			}
			_, epoch := s.ChunkStateMarker()
			before, err := readUpgradePassCursor(chunkRecordDir(path), epoch)
			if err != nil || before.Next == 0 {
				t.Fatalf("setup: cursor %+v %v", before, err)
			}
			if err := os.WriteFile(filepath.Join(chunkRecordDir(path), chunkRecordPageName(0)), []byte("damaged"), 0o644); err != nil {
				t.Fatal(err)
			}
			crashStore(t, s)
			r := reopenRecovered(t, path)
			r.HoldExtentDrainUntilChunkLayer()
			reached, release := blockPassAt(t, 1)
			l2 := uncleanAttach(t, r, f)
			waitReached(t, reached) // chunk 0 compared, chunk 1 held: nothing persisted by the pass yet
			if cur, err := readUpgradePassCursor(chunkRecordDir(path), epoch); err != nil || cur.Next != 0 {
				t.Fatalf("the cursor on disk while the rewound pass runs: %+v %v; want rewound to chunk 0 before any compare", cur, err)
			}
			release()
			waitPass(t, l2, "the rewound pass never ended", func(st UpgradePassStatus) bool { return st.State == "done" })
			for c := uint64(0); c < l2.numChunks; c++ {
				if k := shadowKind(l2, c); k == chunkkernel.Unknown {
					t.Fatalf("chunk %d stayed unknown after the rebuilt page: the pass did not rewind (cursor was %d)", c, before.Next)
				}
			}
			if st := l2.Stats().UpgradePass; st.State != "done" {
				t.Fatalf("pass after the rewind: %+v", st)
			}
			if _, err := l2.Cut(ctTimeout(t)); err != nil {
				t.Fatalf("cut after the rewound pass: %v", err)
			}
		})
	}
}

// A chunk written between the pass's read and its hash is superseded by the
// write: not hashed (the record refuses the stale version), not counted as
// compared, reported as superseded. It is dirty, so the next cut publishes it
// as any written chunk; after a crash before that cut it is still a
// candidate, and the cut after the restart publishes it.
func TestV11AChunkWrittenDuringItsCompareGoesToTheNextCut(t *testing.T) {
	for _, crash := range []bool{false, true} {
		t.Run(map[bool]string{false: "next cut", true: "crash before the next cut"}[crash], func(t *testing.T) {
			withV11Format(t)
			s, path, f := uncleanUpgradeStore(t)
			const hot = 2
			var once sync.Once
			upgradeAfterReadTestHook = func(idx uint64) {
				if idx == hot {
					once.Do(func() {
						if _, err := s.Write(uint32(hot*ctChunkBlocks), makeBlock(ctBlockSize, 0xEE)); err != nil {
							t.Error(err)
						}
					})
				}
			}
			t.Cleanup(func() { upgradeAfterReadTestHook = nil })
			l := uncleanAttach(t, s, f)
			upgradeAfterReadTestHook = nil
			st := l.Stats().UpgradePass
			if st.State != "done" || st.Compared != l.numChunks-1 || st.Superseded != 1 {
				t.Fatalf("pass %+v; want done, every chunk but the written one compared, one superseded", st)
			}
			if k := shadowKind(l, hot); k != chunkkernel.Unknown {
				t.Fatalf("the chunk written during its compare is %s, want still unknown (not hashed with a stale version)", k)
			}
			if crash {
				if _, err := s.Sync(); err != nil {
					t.Fatal(err)
				}
				crashStore(t, s)
				r := reopenRecovered(t, path)
				r.HoldExtentDrainUntilChunkLayer()
				l = uncleanAttach(t, r, f)
			}
			before := f.stats().cas
			if _, err := l.Cut(ctTimeout(t)); err != nil {
				t.Fatal(err)
			}
			if k := shadowKind(l, hot); k == chunkkernel.Unknown {
				t.Fatal("the next cut left the written chunk unknown")
			}
			if f.stats().cas == before {
				t.Fatal("the next cut published nothing: the written chunk was not a candidate")
			}
			img := f.imageOf(t, f.stats().head)
			if got := img[hot*ctChunkBytes : hot*ctChunkBytes+ctBlockSize]; !bytes.Equal(got, makeBlock(ctBlockSize, 0xEE)) {
				t.Fatalf("the published chunk %d starts %x, want the bytes written during its compare", hot, got[:8])
			}
		})
	}
}

// The pass's cursor file is the storage package's own: no production code
// outside it names the file (status reports the pass; nothing else reads the
// cursor). The control: the scan finds the name in the pass's own file.
func TestUpgradePassCursorIsReadOnlyByStorage(t *testing.T) {
	root := filepath.Join("..", "..")
	var found []string
	ownSeen := false
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if n := d.Name(); n == ".git" || n == "vendor" || n == "testdata" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(p, ".go") || strings.HasSuffix(p, "_test.go") {
			return nil
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		if !strings.Contains(string(b), "pass-cursor") {
			return nil
		}
		if filepath.ToSlash(filepath.Dir(p)) == filepath.ToSlash(filepath.Join(root, "core", "storage")) {
			ownSeen = true
			return nil
		}
		found = append(found, p)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !ownSeen {
		t.Fatal("control: the scan did not find the cursor file's name in the storage package")
	}
	if len(found) > 0 {
		t.Fatalf("production code outside storage names the pass cursor file: %v", found)
	}
}

// An unseeded upgrade writes the pass's first cursor before the store's
// marker: a crash right after the upgrade, before the pass persisted anything
// (here, the first attach ran no pass at all), restarts with that cursor, so
// the pass runs, cuts are refused until it ends, and no chunk stays unknown.
func TestV11ACrashBeforeThePassFirstPersistsStillRunsThePass(t *testing.T) {
	withV11Format(t)
	s, path, f := uncleanUpgradeStore(t)
	upgradePassTestDisabled = true // the attach after the upgrade starts no pass: as if killed at once
	l := uncleanAttach(t, s, f)
	upgradePassTestDisabled = false
	if k := shadowKind(l, 1); k != chunkkernel.Unknown {
		t.Fatalf("setup: chunk 1 after the unseeded upgrade is %s, want U", k)
	}
	crashStore(t, s)
	r := reopenRecovered(t, path)
	r.HoldExtentDrainUntilChunkLayer()
	reached, release := blockPassAt(t, 3)
	l2 := uncleanAttach(t, r, f)
	if st := l2.Stats().UpgradePass; st.State != "running" {
		t.Fatalf("the attach after the restart: pass %+v, want running (the cursor written before the marker)", st)
	}
	waitReached(t, reached)
	var refusal *ErrUpgradePassInProgress
	if _, err := l2.Cut(ctTimeout(t)); !errors.As(err, &refusal) {
		t.Fatalf("a cut after the restart, during the pass: %v, want in_progress", err)
	}
	release()
	waitPass(t, l2, "the pass after the restart never ended", func(st UpgradePassStatus) bool { return st.State == "done" })
	for c := uint64(0); c < l2.numChunks; c++ {
		if k := shadowKind(l2, c); k == chunkkernel.Unknown {
			t.Fatalf("chunk %d still unknown after the restart's pass", c)
		}
	}
}

// A page rebuilt at open is republished (the record's due loop) only after
// the pass's rewind is durable: otherwise a crash between the two leaves the
// page valid on disk under the old cursor, the next open sees no damage, and
// the chunks the page had stay unknown with no pass to compare them.
func TestV11ARebuiltPageIsNotRepublishedBeforeTheRewindIsDurable(t *testing.T) {
	withV11Format(t)
	s, path, f := uncleanUpgradeStore(t)
	l := uncleanAttach(t, s, f) // waits for the pass: it ends
	if err := l.shadow.rec.Flush(); err != nil {
		t.Fatal(err)
	}
	page := filepath.Join(chunkRecordDir(path), chunkRecordPageName(0))
	if err := os.WriteFile(page, []byte("damaged"), 0o644); err != nil {
		t.Fatal(err)
	}
	crashStore(t, s)
	r := reopenRecovered(t, path)
	r.HoldExtentDrainUntilChunkLayer()
	var dueStarted, rewound bool
	dueLoopStartTestHook = func() { dueStarted = true }
	upgradeRewindTestHook = func() {
		rewound = true
		if dueStarted {
			t.Error("the record's due loop started before the rewind was durable")
		}
		if r.chunk.Load() != nil {
			t.Error("the layer's hooks were attached (writes publish pages) before the rewind was durable")
		}
		if b, err := os.ReadFile(page); err != nil || string(b) != "damaged" {
			t.Errorf("the rebuilt page was rewritten before the rewind was durable: %v", err)
		}
	}
	t.Cleanup(func() { dueLoopStartTestHook, upgradeRewindTestHook = nil, nil })
	l2 := uncleanAttach(t, r, f)
	if !rewound || !dueStarted {
		t.Fatalf("setup: rewound %v, due loop started %v; want both", rewound, dueStarted)
	}
	for c := uint64(0); c < l2.numChunks; c++ {
		if k := shadowKind(l2, c); k == chunkkernel.Unknown {
			t.Fatalf("chunk %d stayed unknown after the rebuilt page", c)
		}
	}
}
