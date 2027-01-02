package shell

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"go.uber.org/atomic"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type fsVerifyTestVolumeServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	missingNeedles map[uint64]bool
}

func (s *fsVerifyTestVolumeServer) VolumeNeedleStatus(_ context.Context, req *volume_server_pb.VolumeNeedleStatusRequest) (*volume_server_pb.VolumeNeedleStatusResponse, error) {
	if s.missingNeedles[req.NeedleId] {
		return nil, fmt.Errorf("needle not found %d", req.NeedleId)
	}
	return &volume_server_pb.VolumeNeedleStatusResponse{NeedleId: req.NeedleId}, nil
}

type fsVerifyTestFilerServer struct {
	filer_pb.UnimplementedSeaweedFilerServer
	entry   *filer_pb.Entry
	deleted []*filer_pb.DeleteEntryRequest
}

func (s *fsVerifyTestFilerServer) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if s.entry == nil {
		return nil, filer_pb.ErrNotFound
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: s.entry}, nil
}

func (s *fsVerifyTestFilerServer) DeleteEntry(_ context.Context, req *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	s.deleted = append(s.deleted, req)
	// mirror the real filer: an entry newer than the cutoff is
	// silently skipped, no error and no Error field
	if s.entry != nil {
		entryNewer := false
		if req.IfNotModifiedAfterNs > 0 {
			entryNewer = s.entry.Attributes.GetMtime()*1e9+int64(s.entry.Attributes.GetMtimeNs()) > req.IfNotModifiedAfterNs
		} else if req.IfNotModifiedAfter > 0 {
			entryNewer = s.entry.Attributes.GetMtime() > req.IfNotModifiedAfter
		}
		if entryNewer {
			return &filer_pb.DeleteEntryResponse{}, nil
		}
	}
	s.entry = nil
	return &filer_pb.DeleteEntryResponse{}, nil
}

var fsVerifyTestPortCounter atomic.Int64

func newFsVerifyTestCommandEnv(t *testing.T, filerServer filer_pb.SeaweedFilerServer, volumeServer volume_server_pb.VolumeServerServer) (*CommandEnv, pb.ServerAddress, func()) {
	t.Helper()

	socketDir, err := os.MkdirTemp("", "swverify-")
	if err != nil {
		t.Fatalf("create socket dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(socketDir) })

	filerListener, err := net.Listen("unix", filepath.Join(socketDir, "filer.sock"))
	if err != nil {
		t.Fatalf("listen filer socket: %v", err)
	}
	filerGrpc := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(filerGrpc, filerServer)
	go func() { _ = filerGrpc.Serve(filerListener) }()

	volumeListener, err := net.Listen("unix", filepath.Join(socketDir, "volume.sock"))
	if err != nil {
		t.Fatalf("listen volume socket: %v", err)
	}
	volumeGrpc := grpc.NewServer()
	volume_server_pb.RegisterVolumeServerServer(volumeGrpc, volumeServer)
	go func() { _ = volumeGrpc.Serve(volumeListener) }()

	// unique ports per env: pb caches gRPC connections by address, so
	// reusing a port across envs would dial a dead cached connection
	filerPort := int(fsVerifyTestPortCounter.Add(1))
	volumePort := int(fsVerifyTestPortCounter.Add(1))
	pb.RegisterLocalGrpcSocket("127.0.0.1", filerPort, filepath.Join(socketDir, "filer.sock"))
	pb.RegisterLocalGrpcSocket("127.0.0.1", volumePort, filepath.Join(socketDir, "volume.sock"))

	cleanup := func() {
		filerGrpc.Stop()
		volumeGrpc.Stop()
		_ = filerListener.Close()
		_ = volumeListener.Close()
	}

	commandEnv := &CommandEnv{
		option: &ShellOptions{
			FilerAddress:   pb.ServerAddress(fmt.Sprintf("127.0.0.1:8888.%d", filerPort)),
			GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
			Directory:      "/",
		},
	}
	volumeLocation := pb.NewServerAddress("127.0.0.1", 19080, volumePort)
	return commandEnv, volumeLocation, cleanup
}

func newFsVerifyTestCommand(t *testing.T, commandEnv *CommandEnv, output *bytes.Buffer, volumeLocations ...pb.ServerAddress) *commandFsVerify {
	t.Helper()
	pruneEntries := false
	rehomeShadowed := false
	metadataFromLog := false
	verbose := false
	concurrency := 0
	c := &commandFsVerify{
		env:             commandEnv,
		writer:          output,
		volumeIds:       make(map[uint32][]pb.ServerAddress),
		verbose:         &verbose,
		metadataFromLog: &metadataFromLog,
		pruneEntries:    &pruneEntries,
		rehomeShadowed:  &rehomeShadowed,
		concurrency:     &concurrency,
		waitChan:        make(map[string]chan struct{}),
	}
	for _, loc := range volumeLocations {
		c.volumeIds[7] = append(c.volumeIds[7], loc)
		c.waitChan[string(loc)] = make(chan struct{}, 4)
	}
	return c
}

func TestFsVerifyIsNeedleMissingError(t *testing.T) {
	if !isNeedleMissingError(fmt.Errorf("needle not found 42")) {
		t.Error("needle not found must classify as missing")
	}
	// truncated volume files surface as EOF wrapped in gRPC code Unknown
	if !isNeedleMissingError(status.Error(codes.Unknown, "EOF")) {
		t.Error("EOF must classify as missing (truncated needle data)")
	}
	// anchored matching: unrelated errors merely containing the substrings
	// must not classify as missing
	if isNeedleMissingError(status.Error(codes.Unknown, "unexpected EOF while reading trailer")) {
		t.Error("unrelated EOF-containing errors must NOT classify as missing")
	}
	if isNeedleMissingError(fmt.Errorf("rpc error: code = Unknown desc = read needle: context deadline exceeded, stream EOF")) {
		t.Error("deadline errors mentioning EOF must NOT classify as missing")
	}
	if isNeedleMissingError(status.Error(codes.NotFound, "needle not foundxyz")) {
		t.Error("malformed needle-not-found prefix must NOT classify as missing")
	}
	// new Go servers and the Rust volume server answer with code NotFound
	if !isNeedleMissingError(status.Error(codes.NotFound, "needle not found 42")) {
		t.Error("NotFound needle-not-found must classify as missing")
	}
	// a NotFound for the volume itself says nothing about the needle
	if isNeedleMissingError(status.Error(codes.NotFound, "volume 7 not found")) {
		t.Error("NotFound volume-not-found must NOT classify as missing")
	}
	if isNeedleMissingError(status.Error(codes.Unavailable, "connection refused")) {
		t.Error("transport errors must NOT classify as missing")
	}
	if isNeedleMissingError(fmt.Errorf("volume not found 7")) {
		t.Error("volume not found must NOT classify as missing (it says nothing about the needle)")
	}
	// older Go servers wrap EC's NotFoundError as code Unknown
	if !isNeedleMissingError(status.Error(codes.Unknown, "locate in local ec volume: FindNeedleFromEcx: needle not found")) {
		t.Error("EC wrapped needle-not-found must classify as missing")
	}
	if isNeedleMissingError(status.Error(codes.Unknown, "locate in local ec volume: ReadEcShardIntervals: shard 3 missing")) {
		t.Error("EC errors that do not end in needle not found must NOT classify as missing")
	}
	if isNeedleMissingError(nil) {
		t.Error("nil error must not classify as missing")
	}
}

// A file can be deleted or rewritten after it was listed, and its needles with
// it. One that still has a deleted needle loses its data with the next vacuum. It
// can be read until then, so the entry is not prunable.
func TestFsVerifyReportsADeletedNeedleThatTheFileHas(t *testing.T) {
	chunk := &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 7, FileKey: 42, Cookie: 1}, Size: 4}
	for _, tc := range []struct {
		name     string
		entry    *filer_pb.Entry
		verified bool
	}{
		{"file as listed", &filer_pb.Entry{Name: "file", Chunks: []*filer_pb.FileChunk{chunk}}, false},
		{"file rewritten", &filer_pb.Entry{Name: "file", Chunks: []*filer_pb.FileChunk{{Fid: &filer_pb.FileId{VolumeId: 7, FileKey: 43, Cookie: 1}, Size: 4}}}, true},
		{"file deleted", nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			commandEnv, loc, cleanup := newFsVerifyTestCommandEnv(t,
				&fsVerifyTestFilerServer{entry: tc.entry},
				&deletedNeedleVolumeServer{deleted: map[uint64]bool{42: true}})
			defer cleanup()
			output, errorCount := &bytes.Buffer{}, atomic.NewUint64(0)
			c := newFsVerifyTestCommand(t, commandEnv, output, loc)

			verified, missing, _ := c.verifyEntry("/buckets/b/file", []*filer_pb.FileChunk{chunk}, errorCount, &sync.WaitGroup{})
			if verified != tc.verified || (errorCount.Load() == 0) != tc.verified || len(missing) != 0 {
				t.Errorf("verified=%v errors=%d missing=%d, want verified=%v and none missing", verified, errorCount.Load(), len(missing), tc.verified)
			}
			if strings.Contains(output.String(), "failed verify fileId "+chunk.GetFileIdString()) == tc.verified {
				t.Errorf("output: %q", output)
			}
		})
	}
}

// A needle gone from every location holding the volume means the data is lost,
// so the entry is prunable. One healthy location keeps it (reads can still
// succeed there).
func TestFsVerifyVerifyEntryPrunability(t *testing.T) {
	deadChunk := &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 7, FileKey: 42}}

	t.Run("missing on all locations", func(t *testing.T) {
		commandEnv, loc, cleanup := newFsVerifyTestCommandEnv(t,
			&fsVerifyTestFilerServer{},
			&fsVerifyTestVolumeServer{missingNeedles: map[uint64]bool{42: true}})
		defer cleanup()
		c := newFsVerifyTestCommand(t, commandEnv, &bytes.Buffer{}, loc)

		verified, missing, _ := c.verifyEntry("/buckets/b/file", []*filer_pb.FileChunk{deadChunk}, atomic.NewUint64(0), &sync.WaitGroup{})
		if verified {
			t.Error("expected verification failure for missing needle")
		}
		if len(missing) != 1 {
			t.Error("needle missing on the only location must be prunable")
		}
	})

	t.Run("healthy on both locations", func(t *testing.T) {
		commandEnv, loc, cleanup := newFsVerifyTestCommandEnv(t,
			&fsVerifyTestFilerServer{},
			&fsVerifyTestVolumeServer{})
		defer cleanup()
		c := newFsVerifyTestCommand(t, commandEnv, &bytes.Buffer{}, loc, loc)

		verified, missing, _ := c.verifyEntry("/buckets/b/file", []*filer_pb.FileChunk{deadChunk}, atomic.NewUint64(0), &sync.WaitGroup{})
		if !verified || len(missing) != 0 {
			t.Errorf("verified=%v missing=%d, want verified and none missing", verified, len(missing))
		}
	})

	t.Run("healthy on one of two locations", func(t *testing.T) {
		commandEnv, healthyLoc, cleanup := newFsVerifyTestCommandEnv(t,
			&fsVerifyTestFilerServer{},
			&fsVerifyTestVolumeServer{})
		defer cleanup()
		_, missingLoc, missingCleanup := newFsVerifyTestCommandEnv(t,
			&fsVerifyTestFilerServer{},
			&fsVerifyTestVolumeServer{missingNeedles: map[uint64]bool{42: true}})
		defer missingCleanup()
		c := newFsVerifyTestCommand(t, commandEnv, &bytes.Buffer{}, missingLoc, healthyLoc)

		verified, missing, _ := c.verifyEntry("/buckets/b/file", []*filer_pb.FileChunk{deadChunk}, atomic.NewUint64(0), &sync.WaitGroup{})
		if verified {
			t.Error("a replica missing the needle must fail verification")
		}
		if len(missing) != 0 {
			t.Error("needle present somewhere must not be prunable")
		}
	})

	t.Run("concurrent path matches sequential", func(t *testing.T) {
		commandEnv, loc, cleanup := newFsVerifyTestCommandEnv(t,
			&fsVerifyTestFilerServer{},
			&fsVerifyTestVolumeServer{missingNeedles: map[uint64]bool{42: true}})
		defer cleanup()
		c := newFsVerifyTestCommand(t, commandEnv, &bytes.Buffer{}, loc)
		concurrency := 2
		c.concurrency = &concurrency

		verified, missing, _ := c.verifyEntry("/buckets/b/file", []*filer_pb.FileChunk{deadChunk}, atomic.NewUint64(0), &sync.WaitGroup{})
		if verified || len(missing) != 1 {
			t.Errorf("concurrent verification = (%v, %d missing), want (false, 1)", verified, len(missing))
		}
	})
}

// With a restore source, a chunk on a volume the cluster does not know is
// missing too, and does not hide a later missing chunk.
func TestFsVerifyRestoreChecksChunksPastAnUnknownVolume(t *testing.T) {
	unknown := &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 99, FileKey: 1}}
	lost := &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 7, FileKey: 42}}
	commandEnv, loc, cleanup := newFsVerifyTestCommandEnv(t,
		&fsVerifyTestFilerServer{},
		&fsVerifyTestVolumeServer{missingNeedles: map[uint64]bool{42: true}})
	defer cleanup()
	c := newFsVerifyTestCommand(t, commandEnv, &bytes.Buffer{}, loc)

	verified, missing, _ := c.verifyEntry("/buckets/b/file", []*filer_pb.FileChunk{unknown, lost}, atomic.NewUint64(0), &sync.WaitGroup{})
	if verified || len(missing) != 0 {
		t.Fatalf("without a restore source: verified=%v missing=%d, want the scan to stop", verified, len(missing))
	}
	c.restore = &restoreSource{}
	verified, missing, unknownVolume := c.verifyEntry("/buckets/b/file", []*filer_pb.FileChunk{unknown, lost}, atomic.NewUint64(0), &sync.WaitGroup{})
	if verified || len(missing) != 2 || missing[0] != unknown || missing[1] != lost || !unknownVolume {
		t.Fatalf("with a restore source: verified=%v missing=%v unknownVolume=%v, want both chunks and the unknown volume reported", verified, missing, unknownVolume)
	}
}

// Pruning must only delete the entry when it did not change since the
// verification pass — a re-upload fixes the file and must survive.
func TestFsVerifyPruneEntryGuards(t *testing.T) {
	mtimeNs := time.Now().Add(-time.Hour).UnixNano()
	attr := &filer_pb.FuseAttributes{
		Mtime:   mtimeNs / 1e9,
		MtimeNs: int32(mtimeNs % 1e9),
		Md5:     []byte("md5"),
	}
	filer := &fsVerifyTestFilerServer{entry: &filer_pb.Entry{
		Name:       "file",
		Attributes: attr,
		Chunks:     []*filer_pb.FileChunk{{Fid: &filer_pb.FileId{VolumeId: 7, FileKey: 42}}},
	}}
	commandEnv, _, cleanup := newFsVerifyTestCommandEnv(t, filer, &fsVerifyTestVolumeServer{})
	defer cleanup()
	c := newFsVerifyTestCommand(t, commandEnv, &bytes.Buffer{})

	chunks := []*filer_pb.FileChunk{{Fid: &filer_pb.FileId{VolumeId: 7, FileKey: 42}}}

	// unchanged entry: deleted; the request carries the cutoff in seconds
	// for older filers and nanoseconds for same-second precision
	pruned, err := c.pruneEntry(util.NewFullPath("/buckets/b", "file"), attr, chunks)
	if err != nil || !pruned {
		t.Fatalf("expected prune of unchanged entry, got pruned=%v err=%v", pruned, err)
	}
	if len(filer.deleted) != 1 || filer.deleted[0].IfNotModifiedAfter != mtimeNs/1e9 || filer.deleted[0].IfNotModifiedAfterNs != mtimeNs {
		t.Fatalf("delete sent wrong cutoffs: %+v", filer.deleted)
	}

	// re-uploaded entry (new mtime/md5): must survive
	filer.entry = &filer_pb.Entry{Name: "file", Attributes: &filer_pb.FuseAttributes{Mtime: mtimeNs/1e9 + 1, Md5: []byte("new")}}
	pruned, err = c.pruneEntry(util.NewFullPath("/buckets/b", "file"), attr, chunks)
	if err != nil || pruned {
		t.Fatalf("changed entry must not be pruned, got pruned=%v err=%v", pruned, err)
	}

	// same-second rewrite that only advanced the nanosecond component:
	// must survive
	filer.entry = &filer_pb.Entry{
		Name:       "file",
		Attributes: &filer_pb.FuseAttributes{Mtime: mtimeNs / 1e9, MtimeNs: int32(mtimeNs%1e9) + 1, Md5: []byte("md5")},
		Chunks:     []*filer_pb.FileChunk{{Fid: &filer_pb.FileId{VolumeId: 7, FileKey: 42}}},
	}
	pruned, err = c.pruneEntry(util.NewFullPath("/buckets/b", "file"), attr, chunks)
	if err != nil || pruned {
		t.Fatalf("sub-second rewrite must not be pruned, got pruned=%v err=%v", pruned, err)
	}

	// same-second rewrite: timestamps identical but the chunk set differs —
	// the new upload must survive
	filer.entry = &filer_pb.Entry{
		Name:       "file",
		Attributes: &filer_pb.FuseAttributes{Mtime: mtimeNs / 1e9, MtimeNs: int32(mtimeNs % 1e9), Md5: []byte("md5")},
		Chunks:     []*filer_pb.FileChunk{{Fid: &filer_pb.FileId{VolumeId: 7, FileKey: 999}}},
	}
	pruned, err = c.pruneEntry(util.NewFullPath("/buckets/b", "file"), attr, chunks)
	if err != nil || pruned {
		t.Fatalf("same-second rewrite must not be pruned, got pruned=%v err=%v", pruned, err)
	}

	// identical chunk set (order-insensitive): prunes
	filer.entry = &filer_pb.Entry{
		Name:       "file",
		Attributes: &filer_pb.FuseAttributes{Mtime: mtimeNs / 1e9, MtimeNs: int32(mtimeNs % 1e9), Md5: []byte("md5")},
		Chunks:     []*filer_pb.FileChunk{{Fid: &filer_pb.FileId{VolumeId: 7, FileKey: 42}}},
	}
	pruned, err = c.pruneEntry(util.NewFullPath("/buckets/b", "file"), attr, chunks)
	if err != nil || !pruned {
		t.Fatalf("expected prune when chunk set matches, got pruned=%v err=%v", pruned, err)
	}

	// entry already gone: no error, no delete
	filer.entry = nil
	pruned, err = c.pruneEntry(util.NewFullPath("/buckets/b", "file"), &filer_pb.FuseAttributes{Mtime: mtimeNs / 1e9, MtimeNs: int32(mtimeNs % 1e9)}, chunks)
	if err != nil || pruned {
		t.Fatalf("missing entry must be a no-op, got pruned=%v err=%v", pruned, err)
	}
}

func TestDeleteEntryCutoff(t *testing.T) {
	// a regular mtime fills both fields
	sec, ns, ok := deleteEntryCutoff(1_761_504_000, 500_000_000)
	if !ok || sec != 1_761_504_000 || ns != 1_761_504_000_500_000_000 {
		t.Fatalf("regular mtime: got %d %d %v", sec, ns, ok)
	}
	// an mtime in the first seconds after the epoch is unambiguous in both
	// fields once units are explicit
	sec, ns, ok = deleteEntryCutoff(100, 0)
	if !ok || sec != 100 || ns != 100_000_000_000 {
		t.Fatalf("epoch mtime: got %d %d %v", sec, ns, ok)
	}
	// a pre-epoch mtime cannot arm either field — the delete must be skipped
	if _, _, ok = deleteEntryCutoff(-100, 0); ok {
		t.Fatal("pre-epoch mtime must report ok=false")
	}
	if _, _, ok = deleteEntryCutoff(0, 0); ok {
		t.Fatal("zero mtime must report ok=false")
	}
	// an mtime past the UnixNano range degrades to the seconds field
	sec, ns, ok = deleteEntryCutoff(math.MaxInt64/1_000_000_000+1, 0)
	if !ok || ns != 0 || sec != math.MaxInt64/1_000_000_000+1 {
		t.Fatalf("overflow mtime: got %d %d %v", sec, ns, ok)
	}
}

// An unresolvable chunk manifest is an entry-level verification failure even
// when the raw manifest needle is healthy; raw chunks are still checked so a
// missing manifest needle can be pruned.
func TestFsVerifyManifestResolutionFailure(t *testing.T) {
	t.Run("healthy raw needle but unresolvable manifest is not verified", func(t *testing.T) {
		// IsChunkManifest forces ResolveChunkManifest to read children via
		// LookupFn; the test filer does not implement LookupVolume, so
		// resolution fails. Needle 100 is present, so verifyEntry alone
		// would report verified=true — the manifest failure must override.
		manifestChunk := &filer_pb.FileChunk{
			Fid:             &filer_pb.FileId{VolumeId: 7, FileKey: 100},
			IsChunkManifest: true,
			Size:            100,
		}
		commandEnv, loc, cleanup := newFsVerifyTestCommandEnv(t,
			&fsVerifyTestFilerServer{},
			&fsVerifyTestVolumeServer{})
		defer cleanup()
		c := newFsVerifyTestCommand(t, commandEnv, &bytes.Buffer{}, loc)

		verified, missing, _ := c.resolveAndVerify("/buckets/b/file",
			[]*filer_pb.FileChunk{manifestChunk}, atomic.NewUint64(0), &sync.WaitGroup{})
		if verified {
			t.Error("entry with an unresolvable manifest must not count as verified")
		}
		if len(missing) != 0 {
			t.Error("healthy raw manifest needle must not be classified as missing")
		}
	})

	t.Run("missing manifest needle is prunable", func(t *testing.T) {
		// The manifest needle itself is gone: resolution fails AND verifyEntry
		// classifies the raw needle as missing, so the entry is prunable.
		manifestChunk := &filer_pb.FileChunk{
			Fid:             &filer_pb.FileId{VolumeId: 7, FileKey: 100},
			IsChunkManifest: true,
			Size:            100,
		}
		commandEnv, loc, cleanup := newFsVerifyTestCommandEnv(t,
			&fsVerifyTestFilerServer{},
			&fsVerifyTestVolumeServer{missingNeedles: map[uint64]bool{100: true}})
		defer cleanup()
		c := newFsVerifyTestCommand(t, commandEnv, &bytes.Buffer{}, loc)

		verified, missing, _ := c.resolveAndVerify("/buckets/b/file",
			[]*filer_pb.FileChunk{manifestChunk}, atomic.NewUint64(0), &sync.WaitGroup{})
		if verified {
			t.Error("entry with a missing manifest needle must not count as verified")
		}
		if len(missing) != 1 {
			t.Error("missing manifest needle must be classified as prunable")
		}
	})
}

// A chunk past a shortened manifest's span is never read, so its missing
// needle neither fails the entry nor makes it prunable.
func TestFsVerifyIgnoresChunksPastAManifestSpan(t *testing.T) {
	chunk := func(key uint64, offset int64) *filer_pb.FileChunk {
		return &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 7, FileKey: key, Cookie: 1}, Offset: offset, Size: 100}
	}
	shortened := &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 7, FileKey: 1, Cookie: 1}, Size: 100, IsChunkManifest: true}
	filerServer := &stubFilerServer{volumeUrls: map[string]string{"7": startStubManifestVolume(t, map[*filer_pb.FileChunk][]*filer_pb.FileChunk{
		shortened: {chunk(2, 0), chunk(3, 100)},
	})}}
	commandEnv, loc, cleanup := newFsVerifyTestCommandEnv(t, filerServer, &fsVerifyTestVolumeServer{missingNeedles: map[uint64]bool{3: true}})
	defer cleanup()
	commandEnv.MasterClient = wdclient.NewMasterClient(grpc.WithTransportCredentials(insecure.NewCredentials()), "", "shell", "", "", "", pb.ServerDiscovery{})
	c := newFsVerifyTestCommand(t, commandEnv, &bytes.Buffer{}, loc)

	verified, missing, _ := c.resolveAndVerify("/buckets/b/file",
		[]*filer_pb.FileChunk{shortened}, atomic.NewUint64(0), &sync.WaitGroup{})
	if !verified || len(missing) != 0 {
		t.Fatalf("verified=%v missing=%d, want the needle past the span ignored", verified, len(missing))
	}
}

// A missing manifest under a readable one fails the whole resolution, so the
// readable levels are walked and the missing manifest is reported like any
// other lost needle; a chunk past the parent's span is still ignored.
func TestFsVerifyFindsMissingNestedManifest(t *testing.T) {
	chunk := func(key uint64, offset int64) *filer_pb.FileChunk {
		return &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 7, FileKey: key, Cookie: 1}, Offset: offset, Size: 100}
	}
	nested := chunk(3, 100)
	nested.IsChunkManifest = true
	parent := &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 7, FileKey: 1, Cookie: 1}, Size: 200, IsChunkManifest: true}
	filerServer := &stubFilerServer{volumeUrls: map[string]string{"7": startStubManifestVolume(t, map[*filer_pb.FileChunk][]*filer_pb.FileChunk{
		parent: {chunk(2, 0), nested, chunk(4, 200)},
	})}}
	commandEnv, loc, cleanup := newFsVerifyTestCommandEnv(t, filerServer, &fsVerifyTestVolumeServer{missingNeedles: map[uint64]bool{3: true, 4: true}})
	defer cleanup()
	commandEnv.MasterClient = wdclient.NewMasterClient(grpc.WithTransportCredentials(insecure.NewCredentials()), "", "shell", "", "", "", pb.ServerDiscovery{})
	c := newFsVerifyTestCommand(t, commandEnv, &bytes.Buffer{}, loc)

	verified, missing, _ := c.resolveAndVerify("/buckets/b/file", []*filer_pb.FileChunk{parent}, atomic.NewUint64(0), &sync.WaitGroup{})
	if verified || len(missing) != 1 || missing[0].GetFileIdString() != nested.GetFileIdString() {
		t.Fatalf("verified=%v missing=%v, want only the nested manifest missing", verified, missing)
	}
}

// A file whose manifest cannot be read is a finding like any other: the files
// after it are still verified, and it can be pruned.
func TestFsVerifyGoesOnPastAnUnreadableManifest(t *testing.T) {
	for _, prune := range []bool{false, true} {
		t.Run(fmt.Sprintf("pruneEntries=%v", prune), func(t *testing.T) {
			file := func(key uint64, isManifest bool) *filer_pb.Entry {
				return &filer_pb.Entry{
					Attributes: &filer_pb.FuseAttributes{Mtime: time.Now().Add(-time.Hour).Unix()},
					Chunks:     []*filer_pb.FileChunk{{Fid: &filer_pb.FileId{VolumeId: 7, FileKey: key, Cookie: 1}, Size: 100, IsChunkManifest: isManifest}},
				}
			}
			filerServer := &stubFilerServer{
				entries: map[string]*filer_pb.Entry{
					"/dir":   {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
					"/dir/a": file(1, true),
					"/dir/b": file(2, false),
					"/dir/c": file(3, false),
				},
				volumeUrls: map[string]string{"7": startStubManifestVolume(t, nil)},
			}
			commandEnv, loc, cleanup := newFsVerifyTestCommandEnv(t, filerServer, &fsVerifyTestVolumeServer{missingNeedles: map[uint64]bool{1: true, 3: true}})
			defer cleanup()
			commandEnv.MasterClient = wdclient.NewMasterClient(grpc.WithTransportCredentials(insecure.NewCredentials()), "", "shell", "", "", "", pb.ServerDiscovery{})
			var output bytes.Buffer
			c := newFsVerifyTestCommand(t, commandEnv, &output, loc)
			c.pruneEntries = &prune

			counts, err := c.verifyTraverseBfs("/dir")
			want := fsVerifyCounts{verified: 1, errors: 2}
			if prune {
				want.pruned = 2
			}
			if err != nil || counts != want {
				t.Fatalf("counts %+v, error %v, want %+v and no error\n%s", counts, err, want, output.String())
			}
			if !bytes.Contains(output.Bytes(), []byte("file: /dir/a failed to resolve chunk manifest")) {
				t.Errorf("the file is not named:\n%s", output.String())
			}
		})
	}
}
