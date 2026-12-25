//go:build tikv

package tikv

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/tikv/client-go/v2/testutils"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/txnkv"
	"github.com/tikv/client-go/v2/txnkv/txnsnapshot"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/store_test"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// scans is what the scan requests of a call asked TiKV for and got back.
type scans struct {
	limits []uint32 // the pairs each request asked for
	pairs  int      // the pairs the requests returned
	bytes  int      // the size of their responses
}

// scanCountingClient records the scan requests the store sends to TiKV.
type scanCountingClient struct {
	tikv.Client
	mu   sync.Mutex
	seen scans
}

func (c *scanCountingClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	resp, err := c.Client.SendRequest(ctx, addr, req, timeout)
	if err == nil && req.Type == tikvrpc.CmdScan {
		if scanned, ok := resp.Resp.(*kvrpcpb.ScanResponse); ok {
			c.mu.Lock()
			c.seen.limits = append(c.seen.limits, req.Scan().GetLimit())
			c.seen.pairs += len(scanned.Pairs)
			c.seen.bytes += scanned.Size()
			c.mu.Unlock()
		}
	}
	return resp, err
}

// during runs f and returns the scans it sent.
func (c *scanCountingClient) during(f func()) scans {
	c.mu.Lock()
	c.seen = scans{}
	c.mu.Unlock()
	f()
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.seen
}

// newScanCountingStore is a store on the client library's in-process TiKV.
func newScanCountingStore(t *testing.T, keyPrefix string) (*TikvStore, *scanCountingClient) {
	t.Helper()
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	if err != nil {
		t.Fatalf("mock tikv: %v", err)
	}
	testutils.BootstrapWithSingleStore(cluster)
	counting := &scanCountingClient{}
	kvStore, err := tikv.NewTestTiKVStore(client, pdClient, func(c tikv.Client) tikv.Client {
		counting.Client = c
		return counting
	}, nil, 0)
	if err != nil {
		t.Fatalf("mock tikv store: %v", err)
	}
	store := &TikvStore{
		client:          &txnkv.Client{KVStore: kvStore},
		batchCommitSize: defaultBatchCommitSize,
		keyPrefix:       []byte(keyPrefix),
	}
	t.Cleanup(store.Shutdown)
	return store, counting
}

// insertFiles stores a file at each path, in one transaction.
func insertFiles(t *testing.T, store *TikvStore, paths ...string) {
	t.Helper()
	txCtx, err := store.BeginTransaction(context.Background())
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	for _, path := range paths {
		if err := store.InsertEntry(txCtx, testFile(path, 1)); err != nil {
			t.Fatalf("insert %s: %v", path, err)
		}
	}
	if err := store.CommitTransaction(txCtx); err != nil {
		t.Fatalf("commit: %v", err)
	}
}

// listNames lists dir and returns the names it was given and the last file name.
func listNames(t *testing.T, store *TikvStore, ctx context.Context, dir, start string, include bool, limit int64, prefix string) (names []string, last string) {
	t.Helper()
	last, err := store.ListDirectoryPrefixedEntries(ctx, util.FullPath(dir), start, include, limit, prefix, func(entry *filer.Entry) (bool, error) {
		if got := string(entry.FullPath); got != dir+"/"+entry.Name() {
			t.Errorf("listing %s gave the entry %q", dir, got)
		}
		names = append(names, entry.Name())
		return true, nil
	})
	if err != nil {
		t.Fatalf("list %s from %q (included %v) limit %d prefix %q: %v", dir, start, include, limit, prefix, err)
	}
	return names, last
}

// wantNames is the listing of a directory that holds the sorted names.
func wantNames(names []string, start string, include bool, limit int64, prefix string) (want []string, last string) {
	for _, name := range names {
		if !strings.HasPrefix(name, prefix) || name < start || name == start && !include {
			continue
		}
		if limit > 0 && int64(len(want)) >= limit {
			break
		}
		want, last = append(want, name), name
	}
	return want, last
}

func TestPrefixEnd(t *testing.T) {
	for _, c := range []struct{ prefix, want []byte }{
		{[]byte("a"), []byte("b")},
		{[]byte("ab"), []byte("ac")},
		{[]byte{0x00}, []byte{0x01}},
		{[]byte{'a', 0x00}, []byte{'a', 0x01}},
		{[]byte{'a', 0xFE}, []byte{'a', 0xFF}},
		{[]byte{'a', 0xFF}, []byte("b")},
		{[]byte{'a', 0xFF, 0xFF}, []byte("b")},
		{[]byte{0xFF, 'a', 0xFF}, []byte{0xFF, 'b'}},
		{[]byte{0xFF}, nil},
		{[]byte{0xFF, 0xFF, 0xFF}, nil},
		{[]byte{}, nil},
		{nil, nil},
	} {
		prefix := append([]byte(nil), c.prefix...)
		got := prefixEnd(prefix)
		if !bytes.Equal(got, c.want) || (got == nil) != (c.want == nil) {
			t.Errorf("prefixEnd(%q) = %q, want %q", c.prefix, got, c.want)
		}
		if !bytes.Equal(prefix, c.prefix) {
			t.Errorf("prefixEnd(%q) changed its argument to %q", c.prefix, prefix)
		}
		if got == nil {
			continue
		}
		// the end is after the largest keys with the prefix, and does not have it
		for _, suffix := range [][]byte{nil, {0x00}, {0xFF}, {0xFF, 0xFF, 0xFF, 0xFF}} {
			if key := append(append([]byte(nil), c.prefix...), suffix...); bytes.Compare(key, got) >= 0 {
				t.Errorf("prefixEnd(%q) = %q is not after %q", c.prefix, got, key)
			}
		}
		if bytes.HasPrefix(got, c.prefix) {
			t.Errorf("prefixEnd(%q) = %q starts with the prefix", c.prefix, got)
		}
	}
}

func TestScanBatchSize(t *testing.T) {
	for _, c := range []struct {
		limit          int64
		skipsStartFile bool
		want           int
	}{
		{0, false, txnsnapshot.DefaultScanBatchSize},
		{-1, true, txnsnapshot.DefaultScanBatchSize},
		{1, false, 2},
		{1, true, 3},
		{100, false, 101},
		{100, true, 102},
		{253, true, 255},
		{254, false, txnsnapshot.DefaultScanBatchSize},
		{1024, true, txnsnapshot.DefaultScanBatchSize},
		{math.MaxInt64, true, txnsnapshot.DefaultScanBatchSize},
	} {
		if got := scanBatchSize(c.limit, c.skipsStartFile); got != c.want {
			t.Errorf("scanBatchSize(%d, %v) = %d, want %d", c.limit, c.skipsStartFile, got, c.want)
		}
	}
}

// The keys after a directory's last entry are those of other directories, in
// the order of the hashes of their paths. A listing read a batch of them.
func TestListingReadsOnlyItsDirectory(t *testing.T) {
	for _, keyPrefix := range []string{"", "p\xff"} {
		t.Run(fmt.Sprintf("keyPrefix=%q", keyPrefix), func(t *testing.T) {
			store, client := newScanCountingStore(t, keyPrefix)
			ctx := context.Background()
			const dirs, files = 40, 3
			var paths []string
			for d := 0; d < dirs; d++ {
				for f := 0; f < files; f++ {
					paths = append(paths, fmt.Sprintf("/data/dir-%02d/file-%d", d, f))
				}
			}
			insertFiles(t, store, paths...)
			// the same paths under another key prefix are not this store's
			insertFiles(t, &TikvStore{client: store.client, keyPrefix: []byte("q")}, paths...)

			total := scans{}
			for d := 0; d < dirs; d++ {
				dir := fmt.Sprintf("/data/dir-%02d", d)
				var names []string
				sent := client.during(func() {
					names, _ = listNames(t, store, ctx, dir, "", false, 1024, "")
				})
				if want := []string{"file-0", "file-1", "file-2"}; !reflect.DeepEqual(names, want) {
					t.Fatalf("%s lists %v, want %v", dir, names, want)
				}
				if len(sent.limits) != 1 || sent.pairs != files {
					t.Errorf("listing %s read %d pairs in %d scans, want its %d in one", dir, sent.pairs, len(sent.limits), files)
				}
				total.limits = append(total.limits, sent.limits...)
				total.pairs += sent.pairs
				total.bytes += sent.bytes
			}
			t.Logf("listing %d directories of %d files read %d pairs, %d bytes, in %d scans", dirs, files, total.pairs, total.bytes, len(total.limits))

			var names []string
			var last string
			sent := client.during(func() {
				names, last = listNames(t, store, ctx, "/data/empty", "", false, 1024, "")
			})
			if len(names) != 0 || last != "" {
				t.Errorf("an empty directory lists %v, last %q", names, last)
			}
			if sent.pairs != 0 {
				t.Errorf("listing an empty directory read %d pairs, want none", sent.pairs)
			}

			// a listing by name prefix reads the names with the prefix
			sent = client.during(func() {
				names, _ = listNames(t, store, ctx, "/data", "", false, 1024, "dir-1")
			})
			if len(names) != 0 || sent.pairs != 0 {
				t.Errorf("listing a prefix no name has gave %v and read %d pairs", names, sent.pairs)
			}
		})
	}
}

// A listing of a few entries read a whole batch of the directory.
func TestSmallLimitListingReadsWhatItLists(t *testing.T) {
	store, client := newScanCountingStore(t, "")
	ctx := context.Background()
	var stored, paths []string
	for f := 0; f < 20; f++ {
		stored = append(stored, fmt.Sprintf("f%02d", f))
		paths = append(paths, "/d/"+stored[f])
	}
	insertFiles(t, store, paths...)

	for _, c := range []struct {
		start     string
		include   bool
		limit     int64
		want      []string
		wantPairs int
	}{
		{"", false, 1, []string{"f00"}, 2},
		{"", true, 1, []string{"f00"}, 2},
		{"f04", true, 1, []string{"f04"}, 2},
		{"f04", false, 1, []string{"f05"}, 3},
		{"f04x", false, 1, []string{"f05"}, 3}, // no such start file to skip
		{"f04", false, 3, []string{"f05", "f06", "f07"}, 5},
		{"f17", false, 2, []string{"f18", "f19"}, 3},
		{"f19", false, 1, nil, 1},
	} {
		var names []string
		var last string
		sent := client.during(func() {
			names, last = listNames(t, store, ctx, "/d", c.start, c.include, c.limit, "")
		})
		wantLast := ""
		if len(c.want) > 0 {
			wantLast = c.want[len(c.want)-1]
		}
		if !reflect.DeepEqual(names, c.want) || last != wantLast {
			t.Errorf("from %q (included %v) limit %d lists %v, last %q, want %v", c.start, c.include, c.limit, names, last, c.want)
		}
		if len(sent.limits) != 1 || sent.pairs > c.wantPairs {
			t.Errorf("from %q (included %v) limit %d read %d pairs in scans of %v, want at most %d in one scan",
				c.start, c.include, c.limit, sent.pairs, sent.limits, c.wantPairs)
		}
		t.Logf("from %q (included %v) limit %d: %d pairs, %d bytes, scans of %v", c.start, c.include, c.limit, sent.pairs, sent.bytes, sent.limits)
	}
}

// listingNames are names that are prefixes of each other, and one that ends
// with the last rune.
var listingNames = []string{"a", "b", "b1", "b2", "b20", "b21", "b3", "b\U0010FFFF", "b\U0010FFFFz", "c", "c0"}

// dirWithKeyEndingIn0xFF is a directory whose keys have 0xFF before the name.
func dirWithKeyEndingIn0xFF(parent string) string {
	for i := 0; ; i++ {
		dir := fmt.Sprintf("%s/e%d", parent, i)
		if hash := hashToBytes(dir); hash[len(hash)-1] == 0xFF {
			return dir
		}
	}
}

// checkListings compares the listings of dir with what its names make them,
// for the starts, limits and prefixes of a listing.
func checkListings(t *testing.T, store *TikvStore, ctx context.Context, dir string, names []string) {
	t.Helper()
	sort.Strings(names)
	for _, prefix := range []string{"", "b", "b2", "b\U0010FFFF", "b\xff", "c", "x"} {
		for _, start := range []string{"", "0", "a", "b", "b1", "b2", "b25", "b\U0010FFFF", "c", "c0", "zz"} {
			for _, include := range []bool{true, false} {
				for _, limit := range []int64{0, 1, 2, 3, 100} {
					got, gotLast := listNames(t, store, ctx, dir, start, include, limit, prefix)
					want, wantLast := wantNames(names, start, include, limit, prefix)
					if !reflect.DeepEqual(got, want) || gotLast != wantLast {
						t.Errorf("%s from %q (included %v) limit %d prefix %q lists %q, last %q, want %q, last %q",
							dir, start, include, limit, prefix, got, gotLast, want, wantLast)
					}
				}
			}
		}
	}
}

// The bounds of the scan leave the listings what they were: pages by start
// file, with it and after it, name prefixes, and limits.
func TestListingsWithinScanBounds(t *testing.T) {
	for _, keyPrefix := range []string{"", "fs1."} {
		t.Run(fmt.Sprintf("keyPrefix=%q", keyPrefix), func(t *testing.T) {
			store, _ := newScanCountingStore(t, keyPrefix)
			ctx := context.Background()
			ffDir := dirWithKeyEndingIn0xFF("/dirs")
			var paths []string
			for d := 0; d < 30; d++ {
				dir := fmt.Sprintf("/dirs/d%02d", d)
				switch d {
				case 0:
					dir = "/dirs/d"
				case 1:
					dir = ffDir
				}
				for _, name := range listingNames {
					paths = append(paths, dir+"/"+name)
				}
			}
			insertFiles(t, store, paths...)
			names := append([]string(nil), listingNames...)
			checkListings(t, store, ctx, "/dirs/d", names)
			checkListings(t, store, ctx, ffDir, names)
			checkListings(t, store, ctx, "/dirs/none", nil)

			// a listing its callback stops lists up to there
			var got []string
			last, err := store.ListDirectoryEntries(ctx, "/dirs/d", "a", false, 5, func(entry *filer.Entry) (bool, error) {
				got = append(got, entry.Name())
				return len(got) < 2, nil
			})
			if want := []string{"b", "b1"}; err != nil || !reflect.DeepEqual(got, want) || last != "b1" {
				t.Errorf("a listing stopped at its second entry lists %q, last %q, %v, want %q", got, last, err, want)
			}

			// a transaction lists its own writes, and not what it deleted
			txCtx, err := store.BeginTransaction(ctx)
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			defer store.RollbackTransaction(txCtx)
			for _, name := range []string{"0", "b15", "b\U0010FFFFa", "d"} {
				if err := store.InsertEntry(txCtx, testFile("/dirs/d/"+name, 1)); err != nil {
					t.Fatalf("insert %q in transaction: %v", name, err)
				}
			}
			for _, name := range []string{"a", "b2", "c0"} {
				if err := store.DeleteEntry(txCtx, util.FullPath("/dirs/d/"+name)); err != nil {
					t.Fatalf("delete %q in transaction: %v", name, err)
				}
			}
			inTransaction := []string{"0", "b", "b1", "b15", "b20", "b21", "b3", "b\U0010FFFF", "b\U0010FFFFa", "b\U0010FFFFz", "c", "d"}
			checkListings(t, store, txCtx, "/dirs/d", inTransaction)
			checkListings(t, store, ctx, "/dirs/d", names)
		})
	}
}

// The scan batch size is the snapshot's, and a caller's transaction has one
// snapshot for all it reads: a listing of a few entries leaves it the default.
func TestSmallLimitListingLeavesTheTransactionItsScanBatchSize(t *testing.T) {
	store, client := newScanCountingStore(t, "")
	ctx := context.Background()
	var stored, paths []string
	for f := 0; f < 20; f++ {
		stored = append(stored, fmt.Sprintf("f%02d", f))
		paths = append(paths, "/d/"+stored[f], "/other/"+stored[f])
	}
	insertFiles(t, store, paths...)

	txCtx, err := store.BeginTransaction(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer store.RollbackTransaction(txCtx)
	if err := store.DeleteEntry(txCtx, "/d/f00"); err != nil {
		t.Fatalf("delete in transaction: %v", err)
	}
	if err := store.InsertEntry(txCtx, testFile("/d/f00a", 1)); err != nil {
		t.Fatalf("insert in transaction: %v", err)
	}
	inTransaction := append([]string{"f00a"}, stored[1:]...)

	var names []string
	sent := client.during(func() {
		names, _ = listNames(t, store, txCtx, "/d", "", false, 1, "")
	})
	if !reflect.DeepEqual(names, []string{"f00a"}) {
		t.Errorf("the transaction's first entry lists as %v, want its own write f00a", names)
	}
	if len(sent.limits) == 0 || sent.limits[0] != 2 {
		t.Errorf("a listing of one entry sent scans of %v pairs, want the first of 2", sent.limits)
	}
	sent = client.during(func() {
		names, _ = listNames(t, store, txCtx, "/d", "f00a", false, 2, "")
	})
	if !reflect.DeepEqual(names, []string{"f01", "f02"}) {
		t.Errorf("the page after the transaction's own write lists %v, want [f01 f02]", names)
	}
	if !reflect.DeepEqual(sent.limits, []uint32{4}) {
		t.Errorf("a listing of two entries after a start file sent scans of %v pairs, want one of 4", sent.limits)
	}

	// The next scan of the transaction is one that does not set a batch size.
	sent = client.during(func() {
		if err := store.DeleteFolderChildren(txCtx, "/other"); err != nil {
			t.Fatalf("delete children in transaction: %v", err)
		}
	})
	if !reflect.DeepEqual(sent.limits, []uint32{txnsnapshot.DefaultScanBatchSize}) || sent.pairs != len(stored) {
		t.Errorf("deleting the children after the small listings read %d pairs in scans of %v, want %d in one of %d",
			sent.pairs, sent.limits, len(stored), txnsnapshot.DefaultScanBatchSize)
	}
	sent = client.during(func() {
		names, _ = listNames(t, store, txCtx, "/d", "", false, 0, "")
	})
	if !reflect.DeepEqual(names, inTransaction) {
		t.Errorf("the transaction lists %v, want %v", names, inTransaction)
	}
	if !reflect.DeepEqual(sent.limits, []uint32{txnsnapshot.DefaultScanBatchSize}) {
		t.Errorf("a whole listing sent scans of %v pairs, want one of %d", sent.limits, txnsnapshot.DefaultScanBatchSize)
	}
	if names, _ = listNames(t, store, txCtx, "/other", "", false, 0, ""); len(names) != 0 {
		t.Errorf("the transaction lists %v after it deleted the children", names)
	}

	// nothing of it is stored until the commit
	for _, dir := range []string{"/d", "/other"} {
		if names, _ = listNames(t, store, ctx, dir, "", false, 0, ""); !reflect.DeepEqual(names, stored) {
			t.Errorf("outside the transaction %s lists %v, want %v", dir, names, stored)
		}
	}
}

// Deleting a directory's children read a batch of the directories after it.
func TestDeleteFolderChildrenReadsOnlyItsDirectory(t *testing.T) {
	for _, keyPrefix := range []string{"", "fs1."} {
		t.Run(fmt.Sprintf("keyPrefix=%q", keyPrefix), func(t *testing.T) {
			store, client := newScanCountingStore(t, keyPrefix)
			store.batchCommitSize = 3 // the children of a directory go in two batches
			ctx := context.Background()
			const dirs = 40
			files := []string{"a", "b", "c", "sub"}
			var paths []string
			dirName := func(d int) string {
				if d == 3 {
					return dirWithKeyEndingIn0xFF("/data")
				}
				return fmt.Sprintf("/data/dir-%02d", d)
			}
			for d := 0; d < dirs; d++ {
				dir := dirName(d)
				for _, name := range files {
					paths = append(paths, dir+"/"+name)
				}
				// the entries below a child are not the directory's children
				paths = append(paths, dir+"/sub/below")
			}
			insertFiles(t, store, paths...)

			deleted := map[int]bool{}
			total := scans{}
			for _, d := range []int{3, 11, 17, 26, 38} {
				deleted[d] = true
				dir := util.FullPath(dirName(d))
				sent := client.during(func() {
					if err := store.DeleteFolderChildren(ctx, dir); err != nil {
						t.Fatalf("delete children of %s: %v", dir, err)
					}
				})
				if len(sent.limits) != 1 || sent.pairs != len(files) {
					t.Errorf("deleting the children of %s read %d pairs in %d scans, want its %d in one", dir, sent.pairs, len(sent.limits), len(files))
				}
				total.limits = append(total.limits, sent.limits...)
				total.pairs += sent.pairs
				total.bytes += sent.bytes
			}
			t.Logf("deleting the children of %d directories of %d read %d pairs, %d bytes, in %d scans", len(deleted), len(files), total.pairs, total.bytes, len(total.limits))

			for d := 0; d < dirs; d++ {
				dir := dirName(d)
				want := files
				if deleted[d] {
					want = nil
				}
				if names, _ := listNames(t, store, ctx, dir, "", false, 0, ""); !reflect.DeepEqual(names, want) {
					t.Errorf("%s lists %v, want %v", dir, names, want)
				}
				for _, name := range files {
					_, err := store.FindEntry(ctx, util.FullPath(dir+"/"+name))
					if deleted[d] && err != filer_pb.ErrNotFound {
						t.Errorf("%s/%s after its directory's children were deleted: %v, want not found", dir, name, err)
					}
					if !deleted[d] && err != nil {
						t.Errorf("%s/%s of a directory that was not touched: %v", dir, name, err)
					}
				}
				if names, _ := listNames(t, store, ctx, dir+"/sub", "", false, 0, ""); !reflect.DeepEqual(names, []string{"below"}) {
					t.Errorf("%s/sub lists %v, want [below]", dir, names)
				}
			}
		})
	}
}

func TestListingLeavesOutChunks(t *testing.T) {
	store, _ := newStoreOnMockTiKV(t)
	store_test.TestListingLeavesOutChunks(t, store, "/chunks")
}

// Expired entries do not count toward the limit: a listing of one entry reads
// on, past the batch it asked for, to the first entry that has not expired.
func TestSmallLimitListingReadsPastExpiredEntries(t *testing.T) {
	store, _ := newScanCountingStore(t, "")
	ctx := context.Background()
	old := time.Now().Add(-2 * time.Hour)
	insertExpired := func() {
		for _, name := range []string{"a0", "a1", "a2", "a3", "a4"} {
			expired := &filer.Entry{FullPath: util.FullPath("/d/" + name), Attr: filer.Attr{Crtime: old, Mtime: old, Mode: 0644, TtlSec: 3600}}
			if err := store.InsertEntry(ctx, expired); err != nil {
				t.Fatalf("insert %s: %v", name, err)
			}
		}
	}
	insertFiles(t, store, "/d/b", "/d/c")

	for _, c := range []struct {
		start   string
		include bool
	}{{"", false}, {"a1", false}, {"a1", true}} {
		insertExpired()
		names, last := listNames(t, store, ctx, "/d", c.start, c.include, 1, "")
		if !reflect.DeepEqual(names, []string{"b"}) || last != "b" {
			t.Errorf("from %q (included %v) limit 1 lists %v, last %q, want [b]", c.start, c.include, names, last)
		}
	}
	if names, _ := listNames(t, store, ctx, "/d", "", false, 0, ""); !reflect.DeepEqual(names, []string{"b", "c"}) {
		t.Errorf("the directory lists %v, want [b c]", names)
	}
	if _, err := store.FindEntry(ctx, "/d/a0"); err != filer_pb.ErrNotFound {
		t.Errorf("an expired entry the listing read: %v, want it removed", err)
	}
}
