package weed_server

import (
	"context"
	"net"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// The log of newAppendConditionServer has 4 bytes. Those of these tests are records of 10.
const offsetA, offsetB, offsetPeer = "3,01637037d6", "3,02637037d6", "4,01637037d6"

func recordsOf(ids ...string) (chunks []*filer_pb.FileChunk) {
	for i, id := range ids {
		chunks = append(chunks, &filer_pb.FileChunk{FileId: id, Offset: int64(i) * 10, Size: 10})
	}
	return chunks
}

// expected_offset: the append is stored at that offset or, with OutOfRange, not at all.
func TestAppendIsStoredAtTheExpectedOffset(t *testing.T) {
	for _, tt := range []struct {
		name    string
		missing bool   // there is no file
		told    uint64 // its size, if it goes past its chunks
		offset  uint64
		want    codes.Code
		at      int64
	}{
		{name: "the end", offset: 4, want: codes.OK, at: 4},
		{name: "past the end", offset: 5, want: codes.OutOfRange},
		{name: "inside the file", offset: 3, want: codes.OutOfRange},
		{name: "the beginning of the file", offset: 0, want: codes.OutOfRange},
		{name: "the end of the chunks of a longer file", told: 100, offset: 4, want: codes.OutOfRange},
		{name: "the end of a file without a chunk there", told: 100, offset: 100, want: codes.OK, at: 100},
		{name: "a new file", missing: true, offset: 0, want: codes.OK, at: 0},
		{name: "past the end of a new file", missing: true, offset: 1, want: codes.OutOfRange},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fs, store := newAppendConditionServer(t, tt.missing)
			if !tt.missing {
				store.entries[appendLockTestPath].FileSize = tt.told
			}
			before := storedChunks(t, store)
			resp, err := fs.AppendToEntry(context.Background(), &filer_pb.AppendToEntryRequest{Directory: "/data", EntryName: "app.log",
				Chunks: recordsOf(offsetA, offsetB), ExpectedOffset: &tt.offset})
			require.Equal(t, tt.want, status.Code(err), "%v", err)
			if tt.want != codes.OK {
				require.Equal(t, before, storedChunks(t, store))
				return
			}
			require.True(t, resp.GetConditionsChecked())
			require.Equal(t, append(before, offsetA, offsetB), storedChunks(t, store))
			stored := resp.GetEntry().GetChunks()
			require.Equal(t, []int64{tt.at, tt.at + 10}, []int64{stored[len(before)].Offset, stored[len(before)+1].Offset})
			require.Equal(t, uint64(tt.at+20), resp.GetEntry().GetAttributes().GetFileSize())
		})
	}
}

// An append whose answer was lost comes again, as it was or as a resend, and names the offset
// of the first time. What the file has of it stays, the rest goes right behind that.
func TestAppendComesAgainWithTheExpectedOffset(t *testing.T) {
	const base = "2,0b02"
	for _, tt := range []struct {
		name  string
		first []string // stored by the first send
		peer  bool     // another client has appended since
		want  codes.Code
		have  []string
	}{
		{"nothing of it is stored", nil, false, codes.OK, []string{base, offsetA, offsetB}},
		{"nothing of it is stored, and others have appended", nil, true, codes.OutOfRange, []string{base, offsetPeer}},
		{"all of it is stored", []string{offsetA, offsetB}, false, codes.OK, []string{base, offsetA, offsetB}},
		{"all of it is stored, and others have appended", []string{offsetA, offsetB}, true, codes.OK, []string{base, offsetA, offsetB, offsetPeer}},
		{"the first record is stored", []string{offsetA}, false, codes.OK, []string{base, offsetA, offsetB}},
		{"the first record is stored, and others have appended", []string{offsetA}, true, codes.OutOfRange, []string{base, offsetA, offsetPeer}},
	} {
		for _, resend := range []bool{false, true} {
			name := tt.name + ", as it was"
			if resend {
				name = tt.name + ", as a resend"
			}
			t.Run(name, func(t *testing.T) {
				fs, store := newAppendConditionServer(t, false)
				send := func(req *filer_pb.AppendToEntryRequest) error {
					req.Directory, req.EntryName, req.MustExist, req.ExpectedInode = "/data", "app.log", true, 5
					_, err := fs.AppendToEntry(context.Background(), req)
					return err
				}
				offset := uint64(4)
				if len(tt.first) > 0 {
					require.NoError(t, send(&filer_pb.AppendToEntryRequest{Chunks: recordsOf(tt.first...), ExpectedOffset: &offset}))
				}
				if tt.peer {
					require.NoError(t, send(&filer_pb.AppendToEntryRequest{Chunks: recordsOf(offsetPeer)}))
				}
				again := &filer_pb.AppendToEntryRequest{Chunks: recordsOf(offsetA, offsetB), ExpectedOffset: &offset}
				if resend {
					again.Chunks, again.ResendChunks, again.ResendBaseFileIds = nil, again.Chunks, []string{base}
				}
				err := send(again)
				require.Equal(t, tt.want, status.Code(err), "%v", err)
				require.Equal(t, tt.have, storedChunks(t, store))
			})
		}
	}
}

// The first send completed a run of small chunks, which were folded into a manifest. The
// record is found there, and the file ends where the append left it.
func TestAppendComesAgainAfterAFold(t *testing.T) {
	store := newRenameTestStore()
	fs, _ := newReuseManifestServer(t, store)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := pb.NewServerAddressWithGrpcPort(lis.Addr().String(), lis.Addr().(*net.TCPAddr).Port)
	withRing(fs, addr, addr)
	srv := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(srv, fs)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	n := filer.SmallChunkManifestBatch - 1
	entry := newFileEntry(appendLockTestPath, 5)
	entry.Chunks = scopeFoldChunks(n)
	entry.FileSize = uint64(n) * 10
	store.entries[appendLockTestPath] = entry
	offset := entry.FileSize
	record := func(i int) *filer_pb.FileChunk {
		return &filer_pb.FileChunk{FileId: needle.NewFileId(3, uint64(n+i), 0x5eed).String(), Size: 10, ModifiedTsNs: int64(n + i)}
	}
	for _, step := range []struct {
		name   string
		chunks []*filer_pb.FileChunk
		want   int
	}{
		{"the first send", []*filer_pb.FileChunk{record(1)}, n + 1},
		{"the same again", []*filer_pb.FileChunk{record(1)}, n + 1},
		{"again, with a record written since", []*filer_pb.FileChunk{record(1), record(2)}, n + 2},
	} {
		_, err := fs.AppendToEntry(context.Background(), &filer_pb.AppendToEntryRequest{Directory: "/data", EntryName: "app.log",
			Chunks: step.chunks, MustExist: true, ExpectedInode: 5, ExpectedOffset: &offset})
		require.NoError(t, err, step.name)
		stored, err := store.FindEntry(context.Background(), appendLockTestPath)
		require.NoError(t, err)
		require.True(t, slices.ContainsFunc(stored.GetChunks(), (*filer_pb.FileChunk).GetIsChunkManifest), "%s: nothing folded", step.name)
		require.Equal(t, uint64(step.want)*10, stored.Size(), step.name)
	}
}

// OutOfRange means that the file ends elsewhere, and nothing else.
func TestAppendOutOfRangeComesOnlyFromTheOffset(t *testing.T) {
	offset := uint64(4)
	for _, tt := range []struct {
		req *filer_pb.AppendToEntryRequest
		err error
	}{
		{&filer_pb.AppendToEntryRequest{ExpectedOffset: &offset}, status.Error(codes.OutOfRange, "a store says so")},
		{&filer_pb.AppendToEntryRequest{ExpectedOffset: &offset}, status.Error(codes.NotFound, "a store says so")},
	} {
		if err := appendOutcomeUnknown(tt.req, tt.err); status.Code(err) != codes.Aborted {
			t.Errorf("%v is reported as %v", tt.err, err)
		}
	}
	fs, store := newAppendConditionServer(t, false)
	fs.filer.Store = filer.NewFilerStoreWrapper(&findFailStore{store.renameTestStore})
	_, err := fs.AppendToEntry(context.Background(), &filer_pb.AppendToEntryRequest{Directory: "/data", EntryName: "app.log",
		Chunks: recordsOf(offsetA), ExpectedOffset: &offset})
	require.Equal(t, codes.Aborted, status.Code(err), "%v", err)
}

// The write owner decides where the file ends: this filer may not have all of it yet.
func TestAppendToEntryOnNonOwnerExpectsTheOwnersEnd(t *testing.T) {
	owner, other, ownerStore, otherStore := newOwnStoreFilers(t)
	p := util.FullPath(ownerPath(t, owner, other))
	dir, name := p.DirAndName()
	ctx := context.Background()
	attr := filer.Attr{Mode: 0644, Inode: 7}
	require.NoError(t, ownerStore.InsertEntry(ctx, &filer.Entry{FullPath: p, Attr: attr, Chunks: recordsOf(offsetPeer)}))
	require.NoError(t, otherStore.InsertEntry(ctx, &filer.Entry{FullPath: p, Attr: attr}))
	for _, try := range []struct {
		offset uint64
		want   codes.Code
	}{{0, codes.OutOfRange}, {10, codes.OK}} {
		_, err := other.AppendToEntry(ctx, &filer_pb.AppendToEntryRequest{Directory: dir, EntryName: name, Chunks: recordsOf(offsetA),
			MustExist: true, ExpectedInode: 7, ExpectedOffset: &try.offset})
		require.Equal(t, try.want, status.Code(err), "at %d: %v", try.offset, err)
	}
	got, err := ownerStore.FindEntry(ctx, p)
	require.NoError(t, err)
	require.Len(t, got.GetChunks(), 2)
	require.Equal(t, int64(10), got.GetChunks()[1].Offset)
}

// The append runs again as another filer has written the hard-linked file meanwhile. Its first
// record, which the file had before, still counts for where the second one goes.
func TestAppendWithAnOffsetRunsAgainOnAConflictRefusingStore(t *testing.T) {
	r := newLinkingFilers(t, newLevelDB3Store(t)).newRound()
	first, second := raceChunk("4,0100000001"), raceChunk("4,0200000001")
	offset := uint64(4)
	send := func(ctx context.Context, client filer_pb.SeaweedFilerClient, chunks ...*filer_pb.FileChunk) error {
		req := &filer_pb.AppendToEntryRequest{Directory: r.dir, EntryName: "x", ExpectedOffset: &offset}
		for _, c := range chunks {
			req.Chunks = append(req.Chunks, proto.Clone(c).(*filer_pb.FileChunk))
		}
		_, err := client.AppendToEntry(ctx, req)
		return err
	}
	if err := r.call(r.h.addrA, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		return send(ctx, client, first...)
	}); err != nil {
		t.Fatal(err)
	}
	if err := r.updateMeanwhile(func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		return send(ctx, client, first[0], second[0])
	}); err != nil {
		t.Fatal(err)
	}
	r.checkBothWrites(func(entry *filer_pb.Entry) bool {
		return len(entry.Chunks) == 3 && entry.Chunks[2].Offset == 8 && entry.Chunks[2].GetFileIdString() == second[0].GetFileIdString()
	})
}
