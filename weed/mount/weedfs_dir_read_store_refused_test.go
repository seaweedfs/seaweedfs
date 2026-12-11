package mount

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// heldListingFilerServer lists names, holding every listing until release is
// closed, and records how many it held at once.
type heldListingFilerServer struct {
	filer_pb.UnimplementedSeaweedFilerServer
	names    []string
	release  chan struct{}
	inFlight atomic.Int32
	peak     atomic.Int32
}

func (s *heldListingFilerServer) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	n := s.inFlight.Add(1)
	defer s.inFlight.Add(-1)
	for {
		peak := s.peak.Load()
		if n <= peak || s.peak.CompareAndSwap(peak, n) {
			break
		}
	}
	select {
	case <-s.release:
	case <-stream.Context().Done():
		return stream.Context().Err()
	}
	for _, name := range s.names {
		if name <= req.StartFromFileName {
			continue
		}
		if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: &filer_pb.Entry{
			Name:       name,
			Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, FileSize: 1},
		}}); err != nil {
			return err
		}
	}
	return nil
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// While the local store refuses writes every listing of the mount reads
// through to the filer. Each still lists the whole directory, but no more than
// storeRefusedListingLimit go to the filer at once; a listing waiting for a
// slot gives up with EINTR when its request is interrupted.
func TestReadDirStoreRefusedListsFromTheFilerAFewAtATime(t *testing.T) {
	dir := util.FullPath("/d")
	names := []string{"a", "b", "c"}
	wfs := newPagingWFS(t, dir, nil, 0)
	server := &heldListingFilerServer{names: names, release: make(chan struct{})}
	startFakeFiler(t, wfs, server)

	const listings = 3 * storeRefusedListingLimit
	results := make([][]string, listings)
	statuses := make([]fuse.Status, listings)
	var wg sync.WaitGroup
	for i := 0; i < listings; i++ {
		dhid, dh := wfs.AcquireDirectoryHandle()
		defer wfs.ReleaseDirectoryHandle(dhid)
		wg.Add(1)
		go func(i int, dh *DirectoryHandle) {
			defer wg.Done()
			statuses[i] = wfs.readDirectoryDirectStoreRefused(context.Background(), &fuse.ReadIn{Offset: directoryStreamBaseOffset}, &pagingSink{limit: 100}, dh, dir, func(entry *filer.Entry, index int64) bool {
				results[i] = append(results[i], entry.Name())
				return true
			})
		}(i, dh)
	}

	waitUntil(t, "the first listings to reach the filer", func() bool { return server.inFlight.Load() == storeRefusedListingLimit })
	time.Sleep(50 * time.Millisecond)
	if n := server.inFlight.Load(); n != storeRefusedListingLimit {
		t.Errorf("%d listings at the filer at once, want %d", n, storeRefusedListingLimit)
	}

	// Every slot is taken: an interrupted request stops waiting.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	dhid, dh := wfs.AcquireDirectoryHandle()
	defer wfs.ReleaseDirectoryHandle(dhid)
	if status := wfs.readDirectoryDirectStoreRefused(ctx, &fuse.ReadIn{Offset: directoryStreamBaseOffset}, &pagingSink{limit: 100}, dh, dir, func(*filer.Entry, int64) bool { return true }); status != fuse.EINTR {
		t.Errorf("an interrupted listing waiting for a slot = %v, want EINTR", status)
	}

	close(server.release)
	wg.Wait()
	if peak := server.peak.Load(); peak > storeRefusedListingLimit {
		t.Errorf("up to %d listings at the filer at once, want at most %d", peak, storeRefusedListingLimit)
	}
	for i := 0; i < listings; i++ {
		if statuses[i] != fuse.OK {
			t.Errorf("listing %d = %v", i, statuses[i])
		}
		if got := fmt.Sprint(results[i]); got != fmt.Sprint(names) {
			t.Errorf("listing %d = %s, want %s", i, got, fmt.Sprint(names))
		}
	}
}
