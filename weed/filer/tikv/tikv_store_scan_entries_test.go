//go:build tikv

package tikv

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/tikv/client-go/v2/oracle"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/store_test"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func insertDirs(t *testing.T, store *TikvStore, paths ...util.FullPath) {
	t.Helper()
	for _, path := range paths {
		if err := store.InsertEntry(context.Background(), &filer.Entry{FullPath: path, Attr: filer.Attr{Mode: os.ModeDir | 0755}}); err != nil {
			t.Fatalf("insert %s: %v", path, err)
		}
	}
}

// scanPaths returns how often a scan below dir hands over each path. each is called with
// every entry, from several goroutines.
func scanPaths(t *testing.T, store *TikvStore, dir util.FullPath, each func(ctx context.Context, entry *filer.Entry)) map[util.FullPath]int {
	t.Helper()
	var mu sync.Mutex
	seen := map[util.FullPath]int{}
	if err := store.ScanEntries(context.Background(), dir, func(ctx context.Context, entry *filer.Entry) error {
		mu.Lock()
		seen[entry.FullPath]++
		mu.Unlock()
		if each != nil {
			each(ctx, entry)
		}
		return nil
	}); err != nil {
		t.Fatalf("scan %s: %v", dir, err)
	}
	return seen
}

// A walk that reads each directory at another time misses a file that is moved from one it
// has not read yet into one that it has, and volume.fsck takes its chunks for orphans.
func TestScanEntriesSeesAFileMovedDuringTheScan(t *testing.T) {
	store, _ := newScanCountingStore(t, "pfx")
	ctx := context.Background()
	insertDirs(t, store, "/b", "/b/early", "/b/z", "/b/z/late", "/bc")
	insertFiles(t, store, "/b/early/a", "/b/z/late/f1", "/b/z/late/f2", "/bc/x")

	moved := make(chan struct{})
	seen := scanPaths(t, store, "/b", func(_ context.Context, entry *filer.Entry) {
		switch entry.FullPath {
		case "/b/early/a": // early was read
			insertFiles(t, store, "/b/early/f1")
			if err := store.DeleteEntry(ctx, "/b/z/late/f1"); err != nil {
				t.Errorf("delete: %v", err)
			}
			close(moved)
		case "/b/z/late": // late is not yet
			<-moved
		}
	})
	want := map[util.FullPath]int{"/b": 1, "/b/early": 1, "/b/early/a": 1, "/b/z": 1, "/b/z/late": 1, "/b/z/late/f1": 1, "/b/z/late/f2": 1}
	if !reflect.DeepEqual(seen, want) {
		t.Errorf("the scan gave %v, want %v", seen, want)
	}
	if _, err := store.FindEntry(ctx, "/b/early/f1"); err != nil {
		t.Errorf("the file was not moved: %v", err)
	}
}

// What is read with the context of a scan, as the record of a hard-linked file, is that of
// its time too.
func TestReadsOfAScanSeeItsTime(t *testing.T) {
	store, _ := newScanCountingStore(t, "")
	ctx := context.Background()
	insertDirs(t, store, "/d")
	insertFiles(t, store, "/d/a")
	key := []byte("a link's record")
	if err := store.KvPut(ctx, key, []byte("old")); err != nil {
		t.Fatal(err)
	}
	scanPaths(t, store, "/d", func(scanCtx context.Context, entry *filer.Entry) {
		if entry.FullPath != "/d/a" {
			return
		}
		if err := store.KvPut(ctx, key, []byte("new")); err != nil {
			t.Error(err)
		}
		if err := store.DeleteEntry(ctx, "/d/a"); err != nil {
			t.Error(err)
		}
		if value, err := store.KvGet(scanCtx, key); err != nil || string(value) != "old" {
			t.Errorf("KvGet in the scan = %q, %v, want the value of its time", value, err)
		}
		if values, err := store.KvBatchGet(scanCtx, [][]byte{key}); err != nil || string(values[string(key)]) != "old" {
			t.Errorf("KvBatchGet in the scan = %q, %v, want the value of its time", values, err)
		}
		if _, err := store.FindEntry(scanCtx, "/d/a"); err != nil {
			t.Errorf("FindEntry in the scan: %v, want the entry of its time", err)
		}
		if value, err := store.KvGet(ctx, key); err != nil || string(value) != "new" {
			t.Errorf("KvGet outside of the scan = %q, %v, want the newest value", value, err)
		}
		txCtx, err := store.BeginTransaction(scanCtx)
		if err != nil {
			t.Error(err)
			return
		}
		defer store.RollbackTransaction(txCtx)
		if err := store.KvPut(txCtx, key, []byte("pending")); err != nil {
			t.Error(err)
		}
		if value, err := store.KvGet(txCtx, key); err != nil || string(value) != "pending" {
			t.Errorf("KvGet in a transaction = %q, %v, want what it has written", value, err)
		}
		if values, err := store.KvBatchGet(txCtx, [][]byte{key}); err != nil || string(values[string(key)]) != "pending" {
			t.Errorf("KvBatchGet in a transaction = %q, %v, want what it has written", values, err)
		}
	})
}

// TiKV drops replaced versions once its garbage collection has passed them. What changed
// since the scan began is missing from it then, and must not be taken for deleted.
func TestScanEntriesFailsWhenItsTimeIsCollected(t *testing.T) {
	store, _ := newScanCountingStore(t, "")
	insertDirs(t, store, "/d")
	insertFiles(t, store, "/d/a")
	err := store.ScanEntries(context.Background(), "/d", func(ctx context.Context, entry *filer.Entry) error {
		now, err := store.client.CurrentTimestamp(oracle.GlobalTxnScope)
		if err != nil {
			return err
		}
		_, err = store.client.GetPDClient().UpdateGCSafePoint(ctx, now)
		return err
	})
	if err == nil || errors.Is(err, filer.ErrUnsupportedEntryScan) {
		t.Fatalf("scan across a garbage collection: %v, want it to fail, and not to be walked instead", err)
	}
	if err := store.ScanEntries(context.Background(), "/d", func(context.Context, *filer.Entry) error { return nil }); err != nil {
		t.Errorf("a scan that begins after it: %v", err)
	}
}

// oldestClaim is the oldest time that somebody has claimed at PD. To take back a claim that
// is not there changes nothing.
func oldestClaim(t *testing.T, store *TikvStore) uint64 {
	t.Helper()
	oldest, err := store.client.GetPDClient().UpdateServiceGCSafePoint(context.Background(), "nobody", 0, 0)
	if err != nil {
		t.Error(err)
	}
	return oldest
}

// The garbage collection of TiDB asks PD which versions somebody still needs.
func TestScanEntriesClaimsItsTimeAtPD(t *testing.T) {
	store, _ := newScanCountingStore(t, "")
	insertDirs(t, store, "/d")
	scanPaths(t, store, "/d", func(ctx context.Context, _ *filer.Entry) {
		if oldest := oldestClaim(t, store); oldest != readTs(ctx) {
			t.Errorf("the oldest claim during the scan is for %d, want %d", oldest, readTs(ctx))
		}
	})
	if oldest := oldestClaim(t, store); oldest != math.MaxUint64 {
		t.Errorf("the claim for %d was not taken back after the scan", oldest)
	}
}

// A claim runs out, so that the scan of a filer that is gone holds nothing back for ever.
func TestScanEntriesRenewsItsClaim(t *testing.T) {
	store, _ := newScanCountingStore(t, "")
	insertDirs(t, store, "/d")
	defer func(renewal time.Duration) { scanClaimRenewal = renewal }(scanClaimRenewal)
	scanClaimRenewal = time.Millisecond
	scanPaths(t, store, "/d", func(ctx context.Context, _ *filer.Entry) {
		// as if it had run out
		if _, err := store.client.GetPDClient().UpdateServiceGCSafePoint(ctx, fmt.Sprintf("seaweedfs-scan-%d", readTs(ctx)), 0, 0); err != nil {
			t.Error(err)
		}
		for deadline := time.Now().Add(10 * time.Second); oldestClaim(t, store) != readTs(ctx); time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Error("the claim was not renewed")
				return
			}
		}
	})
}

// Each directory costs a round trip, so several are read at the same time.
func TestScanEntriesReadsSeveralDirectoriesAtOnce(t *testing.T) {
	store, _ := newScanCountingStore(t, "")
	insertDirs(t, store, "/d")
	for i := range 3 * filer.ScanDirsAtOnce {
		dir := fmt.Sprintf("/d/%02d", i)
		insertDirs(t, store, util.FullPath(dir))
		insertFiles(t, store, dir+"/f")
	}
	var mu sync.Mutex
	running, most := 0, 0
	allRunning := make(chan struct{})
	seen := scanPaths(t, store, "/d", func(_ context.Context, entry *filer.Entry) {
		if entry.IsDirectory() {
			return
		}
		mu.Lock()
		if running++; running > most {
			if most = running; most == filer.ScanDirsAtOnce {
				close(allRunning)
			}
		}
		mu.Unlock()
		select {
		case <-allRunning:
			time.Sleep(10 * time.Millisecond) // for one too many
		case <-time.After(10 * time.Second):
		}
		mu.Lock()
		running--
		mu.Unlock()
	})
	if most != filer.ScanDirsAtOnce {
		t.Errorf("read %d directories at the same time, want %d", most, filer.ScanDirsAtOnce)
	}
	if want := 1 + 2*3*filer.ScanDirsAtOnce; len(seen) != want {
		t.Errorf("the scan gave %d entries, want %d", len(seen), want)
	}
}

func TestStoreConformance(t *testing.T) {
	store, _ := newScanCountingStore(t, "pfx")
	store_test.TestFilerStoreConformance(t, store)
}
