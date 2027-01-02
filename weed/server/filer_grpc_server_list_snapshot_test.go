package weed_server

import (
	"context"
	"strconv"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

type captureListStream struct {
	grpc.ServerStream
	responses []*filer_pb.ListEntriesResponse
	trailer   metadata.MD
}

func (s *captureListStream) Context() context.Context { return context.Background() }

func (s *captureListStream) Send(resp *filer_pb.ListEntriesResponse) error {
	s.responses = append(s.responses, resp)
	return nil
}

func (s *captureListStream) SetTrailer(md metadata.MD) { s.trailer = md }

func (s *captureListStream) snapshotTsNs(t *testing.T) int64 {
	t.Helper()
	values := s.trailer.Get(filer_pb.ListSnapshotTsNsTrailerKey)
	if len(values) != 1 {
		t.Fatalf("snapshot trailer = %v", values)
	}
	tsNs, err := strconv.ParseInt(values[0], 10, 64)
	if err != nil {
		t.Fatalf("snapshot trailer %q: %v", values[0], err)
	}
	return tsNs
}

// A listing snapshot tells the client every event at or below it is in the
// listing, so the client drops those events. It must stay below a create that
// is stamped but may not be in the store yet, and below every stamp issued
// after it, or a create landing right after the listing never reaches the
// client's cache.
func TestListEntriesSnapshotBelowUnfinishedAndLaterStamps(t *testing.T) {
	store := newRenameTestStore()
	store.entries["/dir"] = newDirectoryEntry("/dir", 100)
	f := newRenameTestFiler(t, store)
	fs := &FilerServer{filer: f, option: &FilerOption{DirListingLimit: 1000}}

	inFlightTsNs := f.StampMetaLogInflightForTest()
	stream := &captureListStream{}
	if err := fs.ListEntries(&filer_pb.ListEntriesRequest{Directory: "/dir"}, stream); err != nil {
		t.Fatalf("ListEntries: %v", err)
	}
	f.DoneMetaLogInflightForTest(inFlightTsNs)
	snapshotTsNs := stream.snapshotTsNs(t)
	if snapshotTsNs >= inFlightTsNs {
		t.Fatalf("snapshot %d covers the unfinished stamp %d", snapshotTsNs, inFlightTsNs)
	}

	stream = &captureListStream{}
	if err := fs.ListEntries(&filer_pb.ListEntriesRequest{Directory: "/dir"}, stream); err != nil {
		t.Fatalf("ListEntries: %v", err)
	}
	snapshotTsNs = stream.snapshotTsNs(t)
	laterTsNs := f.StampMetaLogInflightForTest()
	f.DoneMetaLogInflightForTest(laterTsNs)
	if laterTsNs <= snapshotTsNs {
		t.Fatalf("stamp %d issued after the listing is not above its snapshot %d", laterTsNs, snapshotTsNs)
	}
}

// A listing gives no position when it may read a replica of the store. Ping does.
func TestPingTellsUpToWhereTheLogIsComplete(t *testing.T) {
	f := newRenameTestFiler(t, newRenameTestStore())
	fs := &FilerServer{filer: f, option: &FilerOption{}}
	ping := func() *filer_pb.PingResponse {
		resp, err := fs.Ping(context.Background(), &filer_pb.PingRequest{WithLogTsNs: true})
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	inFlightTsNs := f.StampMetaLogInflightForTest()
	if resp := ping(); resp.LogCompleteTsNs >= inFlightTsNs || resp.LogTsNs < inFlightTsNs {
		t.Errorf("complete up to %d and come to %d with a change under way at %d", resp.LogCompleteTsNs, resp.LogTsNs, inFlightTsNs)
	}
	f.DoneMetaLogInflightForTest(inFlightTsNs)
	if resp := ping(); resp.LogCompleteTsNs < inFlightTsNs {
		t.Errorf("complete up to %d when the change at %d is done", resp.LogCompleteTsNs, inFlightTsNs)
	}

	// A peer that has fallen behind can have changes in the store that it has yet to log. A
	// listing goes on without it after a while, but this does not.
	ma := filer.NewMetaAggregator(f, "self:8888", nil)
	f.MetaAggregator = ma
	t.Cleanup(ma.Shutdown)
	peer := pb.ServerAddress("peer:8888")
	ma.TrackPeerForTesting(peer)
	if resp := ping(); resp.LogCompleteTsNs != 1 {
		t.Errorf("complete up to %d with a peer that has said nothing yet", resp.LogCompleteTsNs)
	}
	peerTsNs := time.Now().Add(-time.Hour).UnixNano()
	ma.ReportPeerWatermarksForTesting(peer, peerTsNs, peerTsNs)
	if resp := ping(); resp.LogCompleteTsNs != peerTsNs {
		t.Errorf("complete up to %d, and the peer has come to %d", resp.LogCompleteTsNs, peerTsNs)
	}

	// Clients may still reach a peer that this filer can not.
	ma.TrackPeerForTesting("self:8888")
	ma.ReportPeerWatermarksForTesting("self:8888", time.Now().UnixNano(), time.Now().UnixNano())
	ma.LosePeerForTesting(peer)
	if resp := ping(); resp.LogCompleteTsNs != 1 {
		t.Errorf("complete up to %d with a peer that can not be reached", resp.LogCompleteTsNs)
	}
}

// A peer on the same store commits writes this filer does not track in
// flight. Until the peer's stream has delivered past a write's stamp, the
// write may be missing from the store, so the snapshot must stay below the
// peers' delivery watermark too, or the client drops the write's event.
func TestListEntriesSnapshotBelowPeerWatermark(t *testing.T) {
	store := newRenameTestStore()
	store.entries["/dir"] = newDirectoryEntry("/dir", 100)
	f := newRenameTestFiler(t, store)
	fs := &FilerServer{filer: f, option: &FilerOption{DirListingLimit: 1000}}
	ma := filer.NewMetaAggregator(f, "self:8888", nil)
	f.MetaAggregator = ma
	t.Cleanup(ma.Shutdown)
	peer := pb.ServerAddress("peer:8888")
	ma.TrackPeerForTesting(peer)
	peerTsNs := time.Now().Add(-time.Second).UnixNano()
	ma.ReportPeerWatermarksForTesting(peer, peerTsNs, peerTsNs)

	stream := &captureListStream{}
	if err := fs.ListEntries(&filer_pb.ListEntriesRequest{Directory: "/dir"}, stream); err != nil {
		t.Fatalf("ListEntries: %v", err)
	}
	if snapshotTsNs := stream.snapshotTsNs(t); snapshotTsNs > peerTsNs {
		t.Fatalf("snapshot %d is past the peer's delivery watermark %d", snapshotTsNs, peerTsNs)
	}
}

// The store of this filer has the changes of a peer with a store of its own as
// far as that peer has brought them, however long ago that was. A read must not
// be said to have the rest, or the client drops it when the peer is back.
func TestReadsAreCompleteAsFarAsACopiedPeerIs(t *testing.T) {
	copiedTsNs := time.Now().Add(-time.Hour).UnixNano()
	for name, sharesStore := range map[string]bool{"a store of its own": false, "the same store": true} {
		t.Run(name, func(t *testing.T) {
			store := newRenameTestStore()
			store.entries["/dir"] = newDirectoryEntry("/dir", 100)
			f := newRenameTestFiler(t, store)
			fs := &FilerServer{filer: f, option: &FilerOption{DirListingLimit: 1000}, entryLockTable: util.NewLockTable[util.FullPath]()}
			ma := filer.NewMetaAggregator(f, "self:8888", nil)
			f.MetaAggregator = ma
			t.Cleanup(ma.Shutdown)
			peer := pb.ServerAddress("peer:8888")
			ma.TrackPeerForTesting(peer)
			ma.NotePeerStoreForTesting(peer, sharesStore)
			ma.ReportPeerWatermarksForTesting(peer, copiedTsNs, copiedTsNs)

			stream := &captureListStream{}
			if err := fs.ListEntries(&filer_pb.ListEntriesRequest{Directory: "/dir"}, stream); err != nil {
				t.Fatalf("ListEntries: %v", err)
			}
			found, err := fs.LookupDirectoryEntry(context.Background(), &filer_pb.LookupDirectoryEntryRequest{Directory: "/", Name: "dir"})
			if err != nil {
				t.Fatalf("LookupDirectoryEntry: %v", err)
			}
			for read, tsNs := range map[string]int64{"listing": stream.snapshotTsNs(t), "lookup": found.LogTsNs} {
				if complete := tsNs > copiedTsNs; complete != sharesStore {
					t.Errorf("a %s claims to be complete through %v, the peer has brought its changes through %v", read, time.Unix(0, tsNs), time.Unix(0, copiedTsNs))
				}
			}
		})
	}
}
