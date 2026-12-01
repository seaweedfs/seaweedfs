package weed_server

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// One lookup reads an object just before it expires; a second finds it
// expired and deletes it. The first must not return the object under a fence
// above that delete, or a client skips the delete as already reflected.
func TestLookupFenceNotAboveAConcurrentExpiryDelete(t *testing.T) {
	fs, store := newTxnTestServer(t, nil)
	const path = "/buckets/bkt/obj"
	live := newFileEntry(path, 1)
	live.TtlSec = 3600
	live.Mtime = time.Now()
	live.Extended = map[string][]byte{s3_constants.SeaweedFSExpiresS3: []byte("true")}
	store.entries[path] = live

	var first atomic.Bool
	firstRead := make(chan struct{})
	release := make(chan struct{})
	store.afterFind = func(p util.FullPath) {
		if p != path || !first.CompareAndSwap(false, true) {
			return
		}
		// the object expires right after this read
		store.mu.Lock()
		expired := live.ShallowClone()
		expired.Mtime = time.Now().Add(-2 * time.Hour)
		store.entries[path] = expired
		store.mu.Unlock()
		close(firstRead)
		select {
		case <-release:
		case <-time.After(time.Second):
		}
	}

	lookup := func() (*filer_pb.LookupDirectoryEntryResponse, error) {
		return fs.LookupDirectoryEntry(context.Background(), &filer_pb.LookupDirectoryEntryRequest{Directory: "/buckets/bkt", Name: "obj"})
	}
	type result struct {
		resp *filer_pb.LookupDirectoryEntryResponse
		err  error
	}
	firstDone := make(chan result, 1)
	go func() {
		resp, err := lookup()
		firstDone <- result{resp, err}
	}()
	<-firstRead
	secondDone := make(chan result, 1)
	go func() {
		resp, err := lookup()
		close(release)
		secondDone <- result{resp, err}
	}()
	a, b := <-firstDone, <-secondDone

	if !errors.Is(b.err, filer_pb.ErrNotFound) {
		t.Fatalf("second lookup: %v, want the expired object deleted", b.err)
	}
	if _, found := store.entries[path]; found {
		t.Fatal("expired object still stored")
	}
	deletePos := fs.filer.LocalMetaLogBuffer.LastTsNs.Load()
	if a.err == nil && a.resp.Entry != nil && a.resp.LogTsNs >= deletePos {
		t.Fatalf("first lookup returned the object under fence %d, at or above its delete at %d", a.resp.LogTsNs, deletePos)
	}
}
