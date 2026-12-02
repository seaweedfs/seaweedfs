//go:build tikv

package tikv

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tikv/client-go/v2/testutils"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/txnkv"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// unreachableReadsClient fails every read of a key while armed, the way a
// TiKV the filer cannot reach does.
type unreachableReadsClient struct {
	tikv.Client
	unreachable atomic.Bool
}

func (c *unreachableReadsClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	if c.unreachable.Load() && (req.Type == tikvrpc.CmdGet || req.Type == tikvrpc.CmdBatchGet) {
		return nil, errors.New("connect: connection refused")
	}
	return c.Client.SendRequest(ctx, addr, req, timeout)
}

func newStoreWithUnreachableReads(t *testing.T) (*TikvStore, *unreachableReadsClient) {
	t.Helper()
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	if err != nil {
		t.Fatalf("mock tikv: %v", err)
	}
	testutils.BootstrapWithSingleStore(cluster)
	reads := &unreachableReadsClient{}
	kvStore, err := tikv.NewTestTiKVStore(client, pdClient, func(c tikv.Client) tikv.Client {
		reads.Client = c
		return reads
	}, nil, 0)
	if err != nil {
		t.Fatalf("mock tikv store: %v", err)
	}
	store := &TikvStore{client: &txnkv.Client{KVStore: kvStore}}
	t.Cleanup(store.Shutdown)
	return store, reads
}

// A lookup that cannot read TiKV must fail, not report the entry missing:
// "not found" while TiKV is unreachable makes the S3 gateway answer 404 and
// mounts answer ENOENT for files that exist.
func TestFindEntryReportsAFailedReadAsAnError(t *testing.T) {
	store, reads := newStoreWithUnreachableReads(t)
	ctx := context.Background()

	entry := testFile("/buckets/b/kept.bin", 4096)
	if err := store.InsertEntry(ctx, entry); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if _, err := store.FindEntry(ctx, entry.FullPath); err != nil {
		t.Fatalf("find while TiKV is reachable: %v", err)
	}
	if _, err := store.FindEntry(ctx, util.FullPath("/buckets/b/never-written")); !errors.Is(err, filer_pb.ErrNotFound) {
		t.Fatalf("missing entry: got %v, want ErrNotFound", err)
	}

	// The client library marks the store unreachable and its health check
	// cannot reach the in-process TiKV, so nothing below expects recovery.
	reads.unreachable.Store(true)

	t.Run("own transaction", func(t *testing.T) {
		readCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		_, err := store.FindEntry(readCtx, entry.FullPath)
		if err == nil {
			t.Fatal("find succeeded although every read fails")
		}
		if errors.Is(err, filer_pb.ErrNotFound) {
			t.Fatalf("a failed read was reported as a missing entry: %v", err)
		}
	})

	t.Run("caller's transaction", func(t *testing.T) {
		readCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		txCtx, err := store.BeginTransaction(readCtx)
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		defer store.RollbackTransaction(txCtx)
		_, err = store.FindEntry(txCtx, entry.FullPath)
		if err == nil {
			t.Fatal("find succeeded although every read fails")
		}
		if errors.Is(err, filer_pb.ErrNotFound) {
			t.Fatalf("a failed read was reported as a missing entry: %v", err)
		}
	})
}
