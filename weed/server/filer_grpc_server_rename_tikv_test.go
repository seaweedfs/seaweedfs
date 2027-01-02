//go:build tikv

package weed_server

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

	"github.com/seaweedfs/seaweedfs/weed/filer"
	filer_tikv "github.com/seaweedfs/seaweedfs/weed/filer/tikv"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// transactionReads counts the reads that transactions send to TiKV.
type transactionReads struct {
	tikv.Client
	sent atomic.Int64
}

func (c *transactionReads) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	if req.Type == tikvrpc.CmdBatchGet {
		c.sent.Add(1)
	}
	return c.Client.SendRequest(ctx, addr, req, timeout)
}

// countedTikvServer is a filer on an in-process TiKV.
func countedTikvServer(t *testing.T) (*FilerServer, filer.FilerStore, *transactionReads) {
	t.Helper()
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	if err != nil {
		t.Fatalf("mock tikv: %v", err)
	}
	testutils.BootstrapWithSingleStore(cluster)
	reads := &transactionReads{}
	kvStore, err := tikv.NewTestTiKVStore(client, pdClient, func(c tikv.Client) tikv.Client {
		reads.Client = c
		return reads
	}, nil, 0)
	if err != nil {
		t.Fatalf("mock tikv store: %v", err)
	}
	store := filer_tikv.NewStoreForTesting(&txnkv.Client{KVStore: kvStore})
	t.Cleanup(store.Shutdown)
	swapNotificationQueue(t, &captureQueue{})
	return &FilerServer{filer: newRenameTestFiler(t, store), option: &FilerOption{}, entryLockTable: util.NewLockTable[util.FullPath]()}, store, reads
}

// The transaction of a rename looks up the file, what is at its new name, and the folder
// there. It reads them with one request.
func TestRenameReadsWhatItNeedsAtOnce(t *testing.T) {
	fs, store, reads := countedTikvServer(t)
	ctx := context.Background()
	for _, entry := range []*filer.Entry{newFileEntry("/a/f", 101), newFileEntry("/b/there", 102), newDirectoryEntry("/a", 103), newDirectoryEntry("/b", 104)} {
		if err := store.InsertEntry(ctx, entry); err != nil {
			t.Fatalf("insert %s: %v", entry.FullPath, err)
		}
	}

	for _, rename := range []*filer_pb.AtomicRenameEntryRequest{
		{OldDirectory: "/a", OldName: "f", NewDirectory: "/a", NewName: "g"},
		{OldDirectory: "/a", OldName: "g", NewDirectory: "/b", NewName: "f"},
		{OldDirectory: "/b", OldName: "f", NewDirectory: "/b", NewName: "there"},
	} {
		before := reads.sent.Load()
		if _, err := fs.AtomicRenameEntry(ctx, rename); err != nil {
			t.Fatalf("%v: %v", rename, err)
		}
		if sent := reads.sent.Load() - before; sent != 1 {
			t.Errorf("%v: the transaction sent %d reads, want 1", rename, sent)
		}
	}
	if entry, err := store.FindEntry(ctx, "/b/there"); err != nil || entry.Inode != 101 {
		t.Errorf("/b/there is %+v, %v, want the renamed file", entry, err)
	}
}

// Three records are kept for a hard-linked file. A transaction that changes one of its
// names reads the name and then these, which are two requests. A link takes three
// transactions, and the first one of a file finds no records twice. A delete takes
// two: the one that looks the name up ends when it finds a link, and the one that deletes
// the name begins once this filer has the lock of the file.
func TestLinkReadsItsRecordsAtOnce(t *testing.T) {
	fs, store, reads := countedTikvServer(t)
	filer.CountLinksForTesting(fs.filer)
	ctx := context.Background()
	for _, entry := range []*filer.Entry{newFileEntry("/a/f", 101), newDirectoryEntry("/a", 103)} {
		if err := store.InsertEntry(ctx, entry); err != nil {
			t.Fatalf("insert %s: %v", entry.FullPath, err)
		}
	}
	link := func(name string) error {
		resp, err := fs.LinkEntry(ctx, &filer_pb.LinkEntryRequest{OldDirectory: "/a", OldName: "f", NewDirectory: "/a", NewName: name})
		if err == nil && resp.GetCreated().GetError() != "" {
			err = errors.New(resp.Created.Error)
		}
		return err
	}
	for _, tc := range []struct {
		name  string
		do    func() error
		reads int64
	}{
		{"the first link", func() error { return link("g") }, 5},
		{"another one", func() error { return link("h") }, 6},
		{"the delete of a name", func() error {
			_, err := fs.DeleteEntry(ctx, &filer_pb.DeleteEntryRequest{Directory: "/a", Name: "g", IsDeleteData: true})
			return err
		}, 4},
	} {
		before := reads.sent.Load()
		if err := tc.do(); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if sent := reads.sent.Load() - before; sent != tc.reads {
			t.Errorf("%s: the transactions sent %d reads, want %d", tc.name, sent, tc.reads)
		}
	}
	if entry, err := fs.filer.FindEntry(ctx, "/a/f"); err != nil || entry.HardLinkCounter != 2 {
		t.Errorf("/a/f is %+v, %v, want 2 names", entry, err)
	}
}
