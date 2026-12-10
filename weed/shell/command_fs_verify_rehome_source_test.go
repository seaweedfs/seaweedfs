package shell

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// liveSourceTestVolumeServer serves one regular volume's .idx and needle
// blobs the way a volume server does.
type liveSourceTestVolumeServer struct {
	fsVerifyTestVolumeServer
	vid         uint32
	idx, dat    []byte
	revision    uint32
	unavailable bool
	copyFails   bool
	idxCopies   int
	blobReads   int
}

func newLiveSourceTestVolumeServer(t *testing.T, vid uint32, base string) *liveSourceTestVolumeServer {
	t.Helper()
	idx, err := os.ReadFile(base + ".idx")
	if err != nil {
		t.Fatal(err)
	}
	dat, err := os.ReadFile(base + ".dat")
	if err != nil {
		t.Fatal(err)
	}
	return &liveSourceTestVolumeServer{vid: vid, idx: idx, dat: dat}
}

func (s *liveSourceTestVolumeServer) ReadVolumeFileStatus(_ context.Context, req *volume_server_pb.ReadVolumeFileStatusRequest) (*volume_server_pb.ReadVolumeFileStatusResponse, error) {
	if s.unavailable {
		return nil, status.Error(codes.Unavailable, "connection refused")
	}
	if req.VolumeId != s.vid {
		return nil, fmt.Errorf("not found volume id %d", req.VolumeId)
	}
	return &volume_server_pb.ReadVolumeFileStatusResponse{
		VolumeId:           s.vid,
		IdxFileSize:        uint64(len(s.idx)),
		DatFileSize:        uint64(len(s.dat)),
		CompactionRevision: s.compactionRevision(),
		Collection:         "pics",
		Version:            uint32(needle.GetCurrentVersion()),
	}, nil
}

func (s *liveSourceTestVolumeServer) compactionRevision() uint32 {
	return max(s.revision, 3)
}

func (s *liveSourceTestVolumeServer) CopyFile(req *volume_server_pb.CopyFileRequest, stream volume_server_pb.VolumeServer_CopyFileServer) error {
	if req.VolumeId != s.vid || req.Ext != ".idx" || req.IsEcVolume || req.Collection != "pics" {
		return fmt.Errorf("unexpected copy %+v", req)
	}
	if s.copyFails {
		return status.Error(codes.Unavailable, "connection reset")
	}
	if req.CompactionRevision != s.compactionRevision() {
		return fmt.Errorf("volume %d is compacted", req.VolumeId)
	}
	s.idxCopies++
	content := s.idx[:min(uint64(len(s.idx)), req.StopOffset)]
	for len(content) > 0 {
		part := content[:min(len(content), 40)]
		if err := stream.Send(&volume_server_pb.CopyFileResponse{FileContent: part}); err != nil {
			return err
		}
		content = content[len(part):]
	}
	return nil
}

func (s *liveSourceTestVolumeServer) ReadNeedleBlob(_ context.Context, req *volume_server_pb.ReadNeedleBlobRequest) (*volume_server_pb.ReadNeedleBlobResponse, error) {
	s.blobReads++
	end := req.Offset + needle.GetActualSize(types.Size(req.Size), needle.GetCurrentVersion())
	if req.VolumeId != s.vid || req.Offset < 0 || end > int64(len(s.dat)) {
		return nil, fmt.Errorf("read needle blob offset %d size %d: EOF", req.Offset, req.Size)
	}
	return &volume_server_pb.ReadNeedleBlobResponse{NeedleBlob: s.dat[req.Offset:end]}, nil
}

func startLiveSourceTestServer(t *testing.T, server volume_server_pb.VolumeServerServer) pb.ServerAddress {
	t.Helper()
	_, location, cleanup := newFsVerifyTestCommandEnv(t, &fsVerifyTestFilerServer{}, server)
	t.Cleanup(cleanup)
	return location
}

func TestLiveNeedleSourceReadsRegularCopy(t *testing.T) {
	dir := t.TempDir()
	base := filepath.Join(dir, "pics_7")
	v := newTestRestoreVolume(t, base)
	v.write(1, 0x11, []byte("first"), false)
	v.write(2, 0x22, []byte("overwritten"), false)
	v.write(2, 0x23, []byte("overwrite"), false)
	v.close()

	down := &liveSourceTestVolumeServer{vid: 7, unavailable: true}
	live := newLiveSourceTestVolumeServer(t, 7, base)
	source := newLiveNeedleSource(grpc.WithTransportCredentials(insecure.NewCredentials()), map[uint32]*shadowedVolume{
		7: {collection: "pics", regular: []pb.ServerAddress{startLiveSourceTestServer(t, down), startLiveSourceTestServer(t, live)}},
	})
	if got := source.collection(7); got != "pics" {
		t.Errorf("collection %q, want pics", got)
	}

	for _, c := range []struct {
		key    uint64
		cookie uint32
		want   string
	}{
		{1, 0x11, "first"},
		{2, 0x23, "overwrite"},
	} {
		n, err := source.readNeedle(7, types.NeedleId(c.key), types.Cookie(c.cookie))
		if err != nil {
			t.Errorf("needle %d: %v", c.key, err)
			continue
		}
		if string(n.Data) != c.want {
			t.Errorf("needle %d holds %q, want %q", c.key, n.Data, c.want)
		}
	}
	if live.idxCopies != 1 {
		t.Errorf(".idx copied %d times, want once", live.idxCopies)
	}

	// the earlier record of key 2 carried another cookie
	if _, err := source.readNeedle(7, 2, 0x22); err == nil || !strings.Contains(err.Error(), "cookie") {
		t.Errorf("stale cookie: got %v, want a cookie mismatch", err)
	}
	if _, err := source.readNeedle(7, 9, 0x99); !errors.Is(err, errNotInRestoreSource) {
		t.Errorf("unknown key: got %v, want errNotInRestoreSource", err)
	}
	if _, err := source.readNeedle(8, 1, 0x11); !errors.Is(err, errNotInRestoreSource) {
		t.Errorf("unknown volume: got %v, want errNotInRestoreSource", err)
	}

	// with no reachable copy the needle may still be held
	unreachable := newLiveNeedleSource(grpc.WithTransportCredentials(insecure.NewCredentials()), map[uint32]*shadowedVolume{
		7: {regular: []pb.ServerAddress{startLiveSourceTestServer(t, down)}},
	})
	if _, err := unreachable.readNeedle(7, 1, 0x11); !restoreSourceMayHold(err) {
		t.Errorf("unreachable copy: got %v, want a may-hold error", err)
	}
}

func TestLiveNeedleSourceRejectsCorruptedNeedle(t *testing.T) {
	dir := t.TempDir()
	base := filepath.Join(dir, "7")
	v := newTestRestoreVolume(t, base)
	v.write(1, 0x11, []byte("intact bytes"), false)
	v.close()

	live := newLiveSourceTestVolumeServer(t, 7, base)
	i := bytes.Index(live.dat, []byte("intact"))
	live.dat[i] ^= 0xff
	source := newLiveNeedleSource(grpc.WithTransportCredentials(insecure.NewCredentials()), map[uint32]*shadowedVolume{
		7: {collection: "pics", regular: []pb.ServerAddress{startLiveSourceTestServer(t, live)}},
	})
	if _, err := source.readNeedle(7, 1, 0x11); !errors.Is(err, needle.ErrorCorrupted) {
		t.Fatalf("got %v, want a CRC failure", err)
	}
}

func TestLiveNeedleSourceRereadsChangedIndex(t *testing.T) {
	dir := t.TempDir()
	volumeFiles := func(name string, needles ...uint64) *liveSourceTestVolumeServer {
		base := filepath.Join(dir, name)
		v := newTestRestoreVolume(t, base)
		for _, key := range needles {
			v.write(key, uint32(key)*0x11, []byte(fmt.Sprintf("needle %d", key)), false)
		}
		v.close()
		return newLiveSourceTestVolumeServer(t, 7, base)
	}
	live := volumeFiles("loaded", 1, 2)
	source := newLiveNeedleSource(grpc.WithTransportCredentials(insecure.NewCredentials()), map[uint32]*shadowedVolume{
		7: {collection: "pics", regular: []pb.ServerAddress{startLiveSourceTestServer(t, live)}},
	})
	read := func(key uint64, wantCopies int) {
		t.Helper()
		n, err := source.readNeedle(7, types.NeedleId(key), types.Cookie(uint32(key)*0x11))
		if err != nil {
			t.Fatalf("needle %d: %v", key, err)
		}
		if want := fmt.Sprintf("needle %d", key); string(n.Data) != want {
			t.Errorf("needle %d holds %q, want %q", key, n.Data, want)
		}
		if live.idxCopies != wantCopies {
			t.Errorf("needle %d: .idx copied %d times, want %d", key, live.idxCopies, wantCopies)
		}
	}
	read(1, 1)

	// written after the .idx was read; a failed re-read keeps the cached one
	appended := volumeFiles("appended", 1, 2, 3)
	live.idx, live.dat, live.copyFails = appended.idx, appended.dat, true
	if _, err := source.readNeedle(7, 3, 0x33); !restoreSourceMayHold(err) {
		t.Errorf("needle 3 with the .idx unreadable: got %v, want a may-hold error", err)
	}
	read(2, 1)
	live.copyFails = false
	read(3, 2)

	// compaction dropped needle 1 and moved the others
	compacted := volumeFiles("compacted", 2, 3)
	live.idx, live.dat, live.revision = compacted.idx, compacted.dat, 4
	read(2, 3)

	// an unchanged copy is not copied again for a key it lacks
	if _, err := source.readNeedle(7, 9, 0x99); !errors.Is(err, errNotInRestoreSource) {
		t.Errorf("unknown key: got %v, want errNotInRestoreSource", err)
	}
	if live.idxCopies != 3 {
		t.Errorf(".idx copied %d times, want 3", live.idxCopies)
	}
}
