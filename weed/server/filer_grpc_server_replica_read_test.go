package weed_server

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
)

type replicaRenameTestStore struct {
	*renameTestStore
	replicas bool
	// answers, when set, has the store say where it read: on a replica or not.
	answers *bool
	// listedOnReplica is whether the last listing was allowed to read a replica.
	listedOnReplica bool
}

func (s *replicaRenameTestStore) ListDirectoryPrefixedEntries(ctx context.Context, dirPath util.FullPath, startFileName string, includeStartFile bool, limit int64, prefix string, eachEntryFunc filer.ListEachEntryFunc) (string, error) {
	s.listedOnReplica = filer.IsReplicaRead(ctx)
	return s.renameTestStore.ListDirectoryPrefixedEntries(ctx, dirPath, startFileName, includeStartFile, limit, prefix, eachEntryFunc)
}

func (s *replicaRenameTestStore) FindEntry(ctx context.Context, path util.FullPath) (*filer.Entry, error) {
	if s.answers != nil {
		filer.NoteAnsweredBy(ctx, *s.answers)
	}
	return s.renameTestStore.FindEntry(ctx, path)
}

func (s *replicaRenameTestStore) ReadsReplicas() bool { return s.replicas }

type listStream struct {
	grpc.ServerStream
	sent []*filer_pb.ListEntriesResponse
}

func (s *listStream) Context() context.Context { return context.Background() }
func (s *listStream) Send(m *filer_pb.ListEntriesResponse) error {
	s.sent = append(s.sent, m)
	return nil
}
func (s *listStream) SetTrailer(metadata.MD) {}

// A mount drops the events older than a read it cached, going by the position
// the filer says the read is complete through. A replica that lags cannot
// say: a mount told otherwise would drop the event of the write its read missed,
// and show the old file until something else changes it.
func TestReplicaReadsClaimNoLogPosition(t *testing.T) {
	for _, replicas := range []bool{false, true} {
		store := &replicaRenameTestStore{renameTestStore: newRenameTestStore(), replicas: replicas}
		if err := store.InsertEntry(t.Context(), newFileEntry("/dir/f", 1)); err != nil {
			t.Fatal(err)
		}
		f := newRenameTestFiler(t, store)
		f.LocalMetaLogBuffer = log_buffer.NewLogBuffer("local", time.Minute, nil, nil, nil)
		fs := &FilerServer{filer: f, option: &FilerOption{DirListingLimit: 10}, entryLockTable: util.NewLockTable[util.FullPath]()}

		lookup, err := fs.LookupDirectoryEntry(t.Context(), &filer_pb.LookupDirectoryEntryRequest{Directory: "/dir", Name: "f"})
		if err != nil {
			t.Fatal(err)
		}
		if claimed := lookup.LogTsNs != 0; claimed == replicas {
			t.Errorf("replicas=%v: lookup claims position %d", replicas, lookup.LogTsNs)
		}
		stream := &listStream{}
		if err := fs.ListEntries(&filer_pb.ListEntriesRequest{Directory: "/dir"}, stream); err != nil {
			t.Fatal(err)
		}
		if len(stream.sent) == 0 || stream.sent[0].Entry.GetName() != "f" {
			t.Fatalf("listed %v", stream.sent)
		}
		for _, m := range stream.sent {
			if claimed := m.SnapshotTsNs != 0; claimed && replicas {
				t.Errorf("a listing off a replica claims position %d", m.SnapshotTsNs)
			}
		}
		if !replicas && stream.sent[0].SnapshotTsNs == 0 {
			t.Error("a listing off the primary claims no position")
		}
	}
}

// A lookup the store answered from the primary, of an entry written a moment
// ago, does say how new it is.
func TestLookupOnThePrimaryClaimsItsLogPosition(t *testing.T) {
	for _, onReplica := range []bool{false, true} {
		store := &replicaRenameTestStore{renameTestStore: newRenameTestStore(), replicas: true, answers: &onReplica}
		if err := store.InsertEntry(t.Context(), newFileEntry("/dir/f", 1)); err != nil {
			t.Fatal(err)
		}
		f := newRenameTestFiler(t, store)
		f.LocalMetaLogBuffer = log_buffer.NewLogBuffer("local", time.Minute, nil, nil, nil)
		fs := &FilerServer{filer: f, option: &FilerOption{DirListingLimit: 10}, entryLockTable: util.NewLockTable[util.FullPath]()}
		lookup, err := fs.LookupDirectoryEntry(t.Context(), &filer_pb.LookupDirectoryEntryRequest{Directory: "/dir", Name: "f"})
		if err != nil {
			t.Fatal(err)
		}
		if claimed := lookup.LogTsNs != 0; claimed == onReplica {
			t.Errorf("read on a replica %v: the lookup claims position %d", onReplica, lookup.LogTsNs)
		}
	}
}

// A later page of a listing asks for the position a filer gave its first page.
// The page is read from the primary, so that the position holds for it too.
func TestListingPageAtAPositionReadsThePrimary(t *testing.T) {
	store := &replicaRenameTestStore{renameTestStore: newRenameTestStore(), replicas: true}
	if err := store.InsertEntry(t.Context(), newFileEntry("/dir/f", 1)); err != nil {
		t.Fatal(err)
	}
	f := newRenameTestFiler(t, store)
	f.LocalMetaLogBuffer = log_buffer.NewLogBuffer("local", time.Minute, nil, nil, nil)
	fs := &FilerServer{filer: f, option: &FilerOption{DirListingLimit: 10}, entryLockTable: util.NewLockTable[util.FullPath]()}
	for _, position := range []int64{0, 42} {
		stream := &listStream{}
		if err := fs.ListEntries(&filer_pb.ListEntriesRequest{Directory: "/dir", SnapshotTsNs: position}, stream); err != nil {
			t.Fatal(err)
		}
		if len(stream.sent) == 0 {
			t.Fatalf("position %d: listed nothing", position)
		}
		if store.listedOnReplica != (position == 0) {
			t.Errorf("position %d: read a replica %v", position, store.listedOnReplica)
		}
		if got := stream.sent[0].SnapshotTsNs; got != position {
			t.Errorf("position %d: the page claims %d", position, got)
		}
	}
}
