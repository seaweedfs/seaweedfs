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
)

// A mount sends an append again when its reply was lost. The filer may have
// stored it: its chunks are not added twice, and those that are new since go
// behind them.
func TestAppendThatIsSentAgainIsStoredOnce(t *testing.T) {
	fs, store := newAppendConditionServer(t, false)
	send := func(ids ...string) *filer_pb.AppendToEntryResponse {
		t.Helper()
		var chunks []*filer_pb.FileChunk
		for i, id := range ids {
			chunks = append(chunks, &filer_pb.FileChunk{FileId: id, Offset: int64(i) * 10, Size: 10})
		}
		resp, err := fs.AppendToEntry(context.Background(), &filer_pb.AppendToEntryRequest{
			Directory: "/data", EntryName: "app.log", Chunks: chunks, MustExist: true, ExpectedInode: 5})
		if err != nil || !resp.GetConditionsChecked() {
			t.Fatalf("append %v: %v, %v", ids, resp, err)
		}
		return resp
	}
	const a, b, c, d = "3,01637037d6", "3,02637037d6", "3,03637037d6", "3,04637037d6"
	for _, step := range []struct {
		name string
		send []string
		want []string
	}{
		{"an append", []string{a, b}, []string{a, b}},
		{"the same again", []string{a, b}, []string{a, b}},
		{"again, with a record written since", []string{a, b, c}, []string{a, b, c}},
		// Taking a chunk out of the middle would move what follows it.
		{"chunks that are there, but not first", []string{d, a}, []string{a, b, c, d, a}},
	} {
		resp := send(step.send...)
		if got := storedChunks(t, store); !slices.Equal(got, append([]string{"2,0b02"}, step.want...)) {
			t.Fatalf("%s: stored %v, want %v after 2,0b02", step.name, got, step.want)
		}
		// A filer that forwarded the append waits for this position.
		if resp.GetLogTsNs() == 0 {
			t.Fatalf("%s: the reply has no log position", step.name)
		}
	}
}

// The first send completed a run of small chunks, which the filer folded into a
// manifest, and its reply was lost: the resend finds its chunk in the manifest.
func TestAppendSentAgainAfterAFoldIsStoredOnce(t *testing.T) {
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
	record := &filer_pb.FileChunk{FileId: needle.NewFileId(3, uint64(n+1), 0x5eed).String(), Size: 10, ModifiedTsNs: int64(n + 1)}
	for _, attempt := range []string{"the first send", "the resend"} {
		_, err := fs.AppendToEntry(context.Background(), &filer_pb.AppendToEntryRequest{Directory: "/data", EntryName: "app.log",
			Chunks: []*filer_pb.FileChunk{proto.Clone(record).(*filer_pb.FileChunk)}, MustExist: true, ExpectedInode: 5})
		require.NoError(t, err, attempt)
		stored, err := store.FindEntry(context.Background(), appendLockTestPath)
		require.NoError(t, err)
		require.True(t, slices.ContainsFunc(stored.GetChunks(), (*filer_pb.FileChunk).GetIsChunkManifest), "%s: nothing folded", attempt)
		data, _, err := filer.ResolveChunkManifest(context.Background(), fs.lookupFileId, stored.GetChunks(), 0, 1<<62, nil, false)
		require.NoError(t, err)
		require.Equal(t, n+1, len(data), attempt)
		require.Equal(t, uint64(n+1)*10, stored.Size(), attempt)
	}
}

// A manifest folded since the append's chunks were written cannot be read:
// nothing is stored, and the error says the append may be sent again.
func TestAppendWhoseManifestCannotBeReadIsTransient(t *testing.T) {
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

	entry := newFileEntry(appendLockTestPath, 5)
	entry.Chunks = []*filer_pb.FileChunk{{FileId: needle.NewFileId(3, 1, 0x5eed).String(), Size: 10, ModifiedTsNs: 9, IsChunkManifest: true}}
	entry.FileSize = 10
	store.entries[appendLockTestPath] = entry
	_, err = fs.AppendToEntry(context.Background(), &filer_pb.AppendToEntryRequest{Directory: "/data", EntryName: "app.log",
		Chunks: []*filer_pb.FileChunk{{FileId: needle.NewFileId(3, 2, 0x5eed).String(), Size: 10, ModifiedTsNs: 5}}, MustExist: true, ExpectedInode: 5})
	require.Equal(t, codes.Unavailable, status.Code(err), "%v", err)
	stored, err := store.FindEntry(context.Background(), appendLockTestPath)
	require.NoError(t, err)
	require.Len(t, stored.GetChunks(), 1)

	// Chunks without a write time are looked for at top level only.
	_, err = fs.AppendToEntry(context.Background(), &filer_pb.AppendToEntryRequest{Directory: "/data", EntryName: "app.log",
		Chunks: []*filer_pb.FileChunk{{FileId: needle.NewFileId(3, 2, 0x5eed).String(), Size: 10}}, MustExist: true, ExpectedInode: 5})
	require.NoError(t, err)
	stored, err = store.FindEntry(context.Background(), appendLockTestPath)
	require.NoError(t, err)
	require.Len(t, stored.GetChunks(), 2)
}

func TestFilerAdvertisesAppendResend(t *testing.T) {
	resp, err := newCheckWithMasterFilerServer().GetFilerConfiguration(context.Background(), &filer_pb.GetFilerConfigurationRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(resp.GetCapabilities(), filer_pb.CapabilityAppendResend) {
		t.Fatalf("capabilities %v lack %q", resp.GetCapabilities(), filer_pb.CapabilityAppendResend)
	}
}

func resendAppend(fs *FilerServer, base []string, ids ...string) (*filer_pb.AppendToEntryResponse, error) {
	var chunks []*filer_pb.FileChunk
	for i, id := range ids {
		chunks = append(chunks, &filer_pb.FileChunk{FileId: id, Offset: int64(i) * 10, Size: 10})
	}
	return fs.AppendToEntry(context.Background(), &filer_pb.AppendToEntryRequest{Directory: "/data", EntryName: "app.log",
		ResendChunks: chunks, ResendBaseFileIds: base, MustExist: true, ExpectedInode: 5})
}

// A resend is checked against the entry under the filer's locks: the record is
// placed once, and not again over an entry that no longer lists its base.
func TestAppendResendIsCheckedAgainstItsBase(t *testing.T) {
	fs, store := newAppendConditionServer(t, false)
	const a, b, c = "3,01637037d6", "3,02637037d6", "3,03637037d6"
	base := []string{"2,0b02"}
	for _, step := range []struct {
		name string
		send []string
		want []string
	}{
		{"a resend whose first send was lost", []string{a}, []string{"2,0b02", a}},
		{"a resend whose first send landed", []string{a}, []string{"2,0b02", a}},
		{"a resend of a record that grew", []string{a, b}, []string{"2,0b02", a, b}},
	} {
		resp, err := resendAppend(fs, base, step.send...)
		require.NoError(t, err, step.name)
		require.True(t, resp.GetResendChecked(), step.name)
		require.True(t, resp.GetConditionsChecked(), step.name)
		require.NotZero(t, resp.GetLogTsNs(), step.name)
		require.Equal(t, step.want, storedChunks(t, store), step.name)
	}

	// A peer rewrote the file under new ids since the base.
	entry, err := store.renameTestStore.FindEntry(context.Background(), appendLockTestPath)
	require.NoError(t, err)
	for i, chunk := range entry.Chunks {
		chunk.FileId, chunk.Fid = needle.NewFileId(7, uint64(i+1), 0x5eed).String(), nil
	}
	require.NoError(t, store.renameTestStore.UpdateEntry(context.Background(), entry))
	rewritten := storedChunks(t, store)
	_, err = resendAppend(fs, base, c)
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
	require.Equal(t, rewritten, storedChunks(t, store))

	// With an empty base, only the record's own chunks may be there.
	_, err = resendAppend(fs, nil, c)
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
	require.Equal(t, rewritten, storedChunks(t, store))

	_, err = fs.AppendToEntry(context.Background(), &filer_pb.AppendToEntryRequest{Directory: "/data", EntryName: "app.log",
		Chunks: []*filer_pb.FileChunk{{FileId: c, Size: 10}}, ResendChunks: []*filer_pb.FileChunk{{FileId: c, Size: 10}}, MustExist: true, ExpectedInode: 5})
	require.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
	require.Equal(t, rewritten, storedChunks(t, store))
}

// A resend finds its record, and its base, in a manifest folded since.
func TestAppendResendLooksIntoManifests(t *testing.T) {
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
	var base []string
	for _, c := range entry.Chunks {
		base = append(base, c.FileId)
	}
	record := &filer_pb.FileChunk{FileId: needle.NewFileId(3, uint64(n+1), 0x5eed).String(), Size: 10, ModifiedTsNs: int64(n + 1)}
	_, err = fs.AppendToEntry(context.Background(), &filer_pb.AppendToEntryRequest{Directory: "/data", EntryName: "app.log",
		Chunks: []*filer_pb.FileChunk{proto.Clone(record).(*filer_pb.FileChunk)}, MustExist: true, ExpectedInode: 5})
	require.NoError(t, err)

	held := func() int {
		stored, err := store.FindEntry(context.Background(), appendLockTestPath)
		require.NoError(t, err)
		require.True(t, slices.ContainsFunc(stored.GetChunks(), (*filer_pb.FileChunk).GetIsChunkManifest), "nothing folded")
		data, _, err := filer.ResolveChunkManifest(context.Background(), fs.lookupFileId, stored.GetChunks(), 0, 1<<62, nil, false)
		require.NoError(t, err)
		return len(data)
	}
	resend := func(c *filer_pb.FileChunk) *filer_pb.AppendToEntryResponse {
		resp, err := fs.AppendToEntry(context.Background(), &filer_pb.AppendToEntryRequest{Directory: "/data", EntryName: "app.log",
			ResendChunks: []*filer_pb.FileChunk{proto.Clone(c).(*filer_pb.FileChunk)}, ResendBaseFileIds: base, MustExist: true, ExpectedInode: 5})
		require.NoError(t, err)
		require.True(t, resp.GetResendChecked())
		return resp
	}
	resend(record)
	require.Equal(t, n+1, held(), "the record was placed again")
	next := &filer_pb.FileChunk{FileId: needle.NewFileId(3, uint64(n+2), 0x5eed).String(), Size: 10, ModifiedTsNs: int64(n + 2)}
	resend(next)
	require.Equal(t, n+2, held(), "a resend over a folded base was refused")
}
