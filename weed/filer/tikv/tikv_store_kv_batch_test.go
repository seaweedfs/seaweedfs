//go:build tikv

package tikv

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/tikv/client-go/v2/testutils"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/txnkv"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// kvRequests counts the requests the store sends to TiKV, by kind: all of
// them, or with keyPrefix set, those that read a key with that prefix.
type kvRequests struct {
	tikv.Client
	mu        sync.Mutex
	sent      map[tikvrpc.CmdType]int
	keyPrefix []byte
}

func (r *kvRequests) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	r.mu.Lock()
	if r.reads(req) {
		r.sent[req.Type]++
	}
	r.mu.Unlock()
	return r.Client.SendRequest(ctx, addr, req, timeout)
}

func (r *kvRequests) reads(req *tikvrpc.Request) bool {
	if r.keyPrefix == nil {
		return true
	}
	switch req.Type {
	case tikvrpc.CmdGet:
		return bytes.HasPrefix(req.Get().GetKey(), r.keyPrefix)
	case tikvrpc.CmdBatchGet:
		for _, key := range req.BatchGet().GetKeys() {
			if bytes.HasPrefix(key, r.keyPrefix) {
				return true
			}
		}
	}
	return false
}

// during runs f and returns the gets and batch gets it sent.
func (r *kvRequests) during(f func()) (gets, batchGets int) {
	r.mu.Lock()
	r.sent = map[tikvrpc.CmdType]int{}
	r.mu.Unlock()
	f()
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.sent[tikvrpc.CmdGet], r.sent[tikvrpc.CmdBatchGet]
}

// newStoreOnMockTiKV is a store on the client library's in-process TiKV.
func newStoreOnMockTiKV(t *testing.T) (*TikvStore, *kvRequests) {
	t.Helper()
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	if err != nil {
		t.Fatalf("mock tikv: %v", err)
	}
	testutils.BootstrapWithSingleStore(cluster)
	requests := &kvRequests{sent: map[tikvrpc.CmdType]int{}}
	kvStore, err := tikv.NewTestTiKVStore(client, pdClient, func(c tikv.Client) tikv.Client {
		requests.Client = c
		return requests
	}, nil, 0)
	if err != nil {
		t.Fatalf("mock tikv store: %v", err)
	}
	store := &TikvStore{client: &txnkv.Client{KVStore: kvStore}}
	t.Cleanup(store.Shutdown)
	return store, requests
}

func TestKvBatchGetReadsItsKeysInOneRequest(t *testing.T) {
	store, requests := newStoreOnMockTiKV(t)
	ctx := context.Background()
	for _, key := range []string{"a", "b", "c"} {
		if err := store.KvPut(ctx, []byte(key), []byte("value of "+key)); err != nil {
			t.Fatalf("put %s: %v", key, err)
		}
	}

	var values map[string][]byte
	gets, batchGets := requests.during(func() {
		var err error
		if values, err = store.KvBatchGet(ctx, [][]byte{[]byte("a"), []byte("missing"), []byte("c")}); err != nil {
			t.Fatalf("batch get: %v", err)
		}
	})

	want := map[string][]byte{"a": []byte("value of a"), "c": []byte("value of c")}
	if !reflect.DeepEqual(values, want) {
		t.Errorf("batch get = %q, want %q: the keys held, and no others", values, want)
	}
	if gets != 0 || batchGets != 1 {
		t.Errorf("sent %d gets and %d batch gets, want one batch get", gets, batchGets)
	}

	// inside a transaction it reads what the transaction wrote
	txCtx, err := store.BeginTransaction(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer store.RollbackTransaction(txCtx)
	if err := store.KvPut(txCtx, []byte("d"), []byte("value of d")); err != nil {
		t.Fatalf("put in transaction: %v", err)
	}
	if err := store.KvDelete(txCtx, []byte("a")); err != nil {
		t.Fatalf("delete in transaction: %v", err)
	}
	values, err = store.KvBatchGet(txCtx, [][]byte{[]byte("a"), []byte("c"), []byte("d")})
	if err != nil {
		t.Fatalf("batch get in transaction: %v", err)
	}
	want = map[string][]byte{"c": []byte("value of c"), "d": []byte("value of d")}
	if !reflect.DeepEqual(values, want) {
		t.Errorf("batch get in transaction = %q, want %q", values, want)
	}
}

// oneByOne serves a batch read with a get for each key.
type oneByOne struct{ filer.FilerStore }

func (s oneByOne) KvBatchGet(ctx context.Context, keys [][]byte) (map[string][]byte, error) {
	return filer.KvGetEach(ctx, s.KvGet, keys, 1)
}

// A page of hard-linked names costs one request for their records, where it
// cost one for each name.
func TestListingReadsTheHardLinkRecordsOfAPageInOneRequest(t *testing.T) {
	store, requests := newStoreOnMockTiKV(t)
	ctx := context.Background()
	const names = 200
	writer := filer.NewFilerStoreWrapper(store)
	for i := 0; i < names; i++ {
		entry := &filer.Entry{
			FullPath:        util.FullPath(fmt.Sprintf("/d/n%03d", i)),
			Attr:            filer.Attr{Mode: 0644, Mtime: time.Unix(1700000000, 0), FileSize: uint64(1 + i)},
			HardLinkId:      filer.HardLinkId(fmt.Sprintf("link-%03d-01234567", i)),
			HardLinkCounter: 2,
			Chunks:          []*filer_pb.FileChunk{{FileId: fmt.Sprintf("3,%04x", i), Size: uint64(1 + i)}},
		}
		if err := writer.InsertEntry(ctx, entry); err != nil {
			t.Fatalf("insert %s: %v", entry.FullPath, err)
		}
	}

	requests.keyPrefix = []byte("link-")
	type seen struct {
		name  string
		size  uint64
		links int32
		chunk string
	}
	list := func(listing filer.FilerStore) (entries []seen, gets, batchGets int) {
		gets, batchGets = requests.during(func() {
			_, err := filer.NewFilerStoreWrapper(listing).ListDirectoryEntries(ctx, "/d", "", false, 1024, func(entry *filer.Entry) (bool, error) {
				entries = append(entries, seen{entry.Name(), entry.FileSize, entry.HardLinkCounter, entry.GetChunks()[0].FileId})
				return true, nil
			})
			if err != nil {
				t.Fatalf("list: %v", err)
			}
		})
		return
	}

	want, gets, batchGets := list(oneByOne{store})
	if len(want) != names || want[7] != (seen{"n007", 8, 2, "3,0007"}) {
		t.Fatalf("listed %d entries, the eighth %+v", len(want), want[7])
	}
	if gets != names || batchGets != 0 {
		t.Errorf("read one at a time, the records took %d gets and %d batch gets, want %d gets", gets, batchGets, names)
	}

	got, gets, batchGets := list(store)
	if !reflect.DeepEqual(got, want) {
		t.Errorf("read together, the listing differs from the one read one at a time")
	}
	if gets != 0 || batchGets != 1 {
		t.Errorf("read together, the records took %d gets and %d batch gets, want one batch get", gets, batchGets)
	}
}
