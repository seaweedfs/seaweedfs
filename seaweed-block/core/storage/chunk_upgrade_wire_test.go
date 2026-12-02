package storage

import (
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

func slowPass(t *testing.T) {
	t.Helper()
	withoutPassWait(t)
	upgradePassTestInterval, upgradePassTestPersistEvery = 40*time.Millisecond, 2
	t.Cleanup(func() { upgradePassTestInterval, upgradePassTestPersistEvery, upgradeCompareTestHook = 0, 0, nil })
}

// A stop mid-pass never waits for the pass: Close returns at once, with the
// pages of the chunks compared so far written and the cursor persisted. The
// next attach resumes at that cursor (no chunk below it is compared again),
// the status carries the count across the stop, and the pass ends with no
// chunk unknown.
func TestV11UpgradePassStopResumesAtTheCursor(t *testing.T) {
	withV11Format(t)
	slowPass(t)
	s, path, f := uncleanUpgradeStore(t)
	l := uncleanAttach(t, s, f)
	if st := waitPass(t, l, "the pass never ran", func(st UpgradePassStatus) bool { return st.State == "running" && st.Compared >= 4 }); st.Total != l.numChunks {
		t.Fatalf("running status %+v, want total %d", st, l.numChunks)
	}
	start := time.Now()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("Close waited %s for the pass", took)
	}
	_, epoch := s.ChunkStateMarker()
	cur, err := readUpgradePassCursor(chunkRecordDir(path), epoch)
	if err != nil || cur.Next == 0 || cur.Next >= l.numChunks || cur.Compared != cur.Next {
		t.Fatalf("the cursor at the stop: %+v %v; want mid-pass, every chunk below it compared", cur, err)
	}
	crashStore(t, s)
	r := reopenRecovered(t, path)
	r.HoldExtentDrainUntilChunkLayer()
	var mu sync.Mutex
	var again []uint64
	upgradeCompareTestHook = func(idx uint64) {
		mu.Lock()
		again = append(again, idx)
		mu.Unlock()
	}
	upgradePassTestInterval = 0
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
	slowPass(t)
	s, _, f := uncleanUpgradeStore(t)
	l := uncleanAttach(t, s, f)
	waitPass(t, l, "the pass never ran", func(st UpgradePassStatus) bool { return st.State == "running" })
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
	upgradePassTestInterval = 0
	waitPass(t, l, "the pass never ended", func(st UpgradePassStatus) bool { return st.State == "done" })
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatalf("cut after the pass: %v", err)
	}
	r, err := l.Detach(ctTimeout(t))
	if err != nil || r.Head.State != chunkHeadDetached {
		t.Fatalf("sealing detach after the pass: %+v %v, want a sealed (detached) HEAD", r.Head, err)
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
