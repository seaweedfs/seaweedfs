package shell

import (
	"bytes"
	"context"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestFindShadowedVolumes(t *testing.T) {
	node := func(address string, disks ...*master_pb.DiskInfo) *master_pb.DataNodeInfo {
		n := &master_pb.DataNodeInfo{Id: address, Address: address, GrpcPort: 18080, DiskInfos: make(map[string]*master_pb.DiskInfo)}
		for i, disk := range disks {
			n.DiskInfos[string(rune('a'+i))] = disk
		}
		return n
	}
	regular := func(collection string, vids ...uint32) *master_pb.DiskInfo {
		disk := &master_pb.DiskInfo{}
		for _, vid := range vids {
			disk.VolumeInfos = append(disk.VolumeInfos, &master_pb.VolumeInformationMessage{Id: vid, Collection: collection})
		}
		return disk
	}
	ec := func(vids ...uint32) *master_pb.DiskInfo {
		disk := &master_pb.DiskInfo{}
		for _, vid := range vids {
			disk.EcShardInfos = append(disk.EcShardInfos, &master_pb.VolumeEcShardInformationMessage{Id: vid, EcIndexBits: 0b11})
		}
		return disk
	}
	topologyInfo := &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
		Id: "dc1",
		RackInfos: []*master_pb.RackInfo{
			{Id: "r1", DataNodeInfos: []*master_pb.DataNodeInfo{
				node("node1:8080", regular("pics", 7, 8), ec(9)),
				node("node2:8080", ec(7, 9), ec(7)),
			}},
			{Id: "r2", DataNodeInfos: []*master_pb.DataNodeInfo{
				node("node3:8080", regular("pics", 7), ec(7)),
				node("node4:8080", regular("", 10)),
			}},
		},
	}}}

	shadowed := findShadowedVolumes(topologyInfo)
	if len(shadowed) != 1 || shadowed[7] == nil {
		t.Fatalf("shadowed volumes %v, want only volume 7", slices.Sorted(maps.Keys(shadowed)))
	}
	addr := func(host string) pb.ServerAddress {
		return pb.NewServerAddressWithGrpcPort(host, 18080)
	}
	v := shadowed[7]
	if v.collection != "pics" {
		t.Errorf("collection %q, want pics", v.collection)
	}
	if want := []pb.ServerAddress{addr("node1:8080"), addr("node3:8080")}; !slices.Equal(v.regular, want) {
		t.Errorf("regular copies %v, want %v", v.regular, want)
	}
	// a holder with shards on two disks is listed once
	if want := []pb.ServerAddress{addr("node2:8080"), addr("node3:8080")}; !slices.Equal(v.ecHolders, want) {
		t.Errorf("EC holders %v, want %v", v.ecHolders, want)
	}
}

// deletedNeedleVolumeServer answers like an EC holder whose .ecx tombstones
// the needles.
type deletedNeedleVolumeServer struct {
	fsVerifyTestVolumeServer
	deleted map[uint64]bool
}

func (s *deletedNeedleVolumeServer) VolumeNeedleStatus(ctx context.Context, req *volume_server_pb.VolumeNeedleStatusRequest) (*volume_server_pb.VolumeNeedleStatusResponse, error) {
	if s.deleted[req.NeedleId] {
		return nil, status.Error(codes.Unknown, "already deleted")
	}
	return s.fsVerifyTestVolumeServer.VolumeNeedleStatus(ctx, req)
}

// A chunk on a shadowed volume whose needle the EC volume lacks is copied
// from the regular copy and repointed; a chunk the EC volume holds, and one
// on a volume that is not shadowed, are left as they are.
func TestFsVerifyRehomeShadowedChunks(t *testing.T) {
	atRiskData := []byte("written after the encode")
	heldData := []byte("encoded with the volume")
	dir := t.TempDir()
	base := filepath.Join(dir, "pics_7")
	v := newTestRestoreVolume(t, base)
	v.write(1, 0x11, atRiskData, false)
	v.write(2, 0x22, heldData, false)
	v.close()

	atRisk := testChunk(7, 1, 0x11, 0, len(atRiskData), etagOf(atRiskData))
	held := testChunk(7, 2, 0x22, int64(len(atRiskData)), len(heldData), etagOf(heldData))
	other := testChunk(8, 1, 0x88, int64(len(atRiskData)+len(heldData)), 10, "")
	chunks := []*filer_pb.FileChunk{atRisk, held, other}
	path := util.NewFullPath("/buckets/b", "file")
	attr := &filer_pb.FuseAttributes{Mtime: time.Now().Add(-time.Hour).Unix(), Md5: []byte("md5")}

	newCommand := func(t *testing.T, ecHolder volume_server_pb.VolumeServerServer, ecHoldsRegularCopy bool) (*commandFsVerify, *restoreTestFiler, *bytes.Buffer, *[]restoreTestUpload) {
		filer := &restoreTestFiler{stubFilerServer: stubFilerServer{entries: map[string]*filer_pb.Entry{
			string(path): {Name: "file", Attributes: proto.Clone(attr).(*filer_pb.FuseAttributes), Chunks: chunks},
		}}}
		c, output, uploads := newRestoreTestCommand(t, filer, dir)
		*c.rehomeShadowed = true
		regular := startLiveSourceTestServer(t, newLiveSourceTestVolumeServer(t, 7, base))
		ecHolders := []pb.ServerAddress{startLiveSourceTestServer(t, ecHolder)}
		if ecHoldsRegularCopy {
			ecHolders = []pb.ServerAddress{regular}
		}
		c.shadowed = map[uint32]*shadowedVolume{7: {collection: "pics", regular: []pb.ServerAddress{regular}, ecHolders: ecHolders}}
		c.restore = newLiveNeedleSource(grpc.WithTransportCredentials(insecure.NewCredentials()), c.shadowed)
		return c, filer, output, uploads
	}

	for _, tc := range []struct {
		name     string
		ecHolder volume_server_pb.VolumeServerServer
	}{
		{"needle not in the EC volume", &fsVerifyTestVolumeServer{missingNeedles: map[uint64]bool{1: true}}},
		{"needle deleted in the EC volume", &deletedNeedleVolumeServer{deleted: map[uint64]bool{1: true}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, filer, output, uploads := newCommand(t, tc.ecHolder, false)

			var counts fsVerifyCounts
			c.rehomeEntry(path, attr, chunks, chunks, &counts)
			if counts.rehomed != 1 || len(filer.updates) != 1 || len(*uploads) != 1 {
				t.Fatalf("rehomed=%d updates=%d uploads=%d, want 1 each\n%s", counts.rehomed, len(filer.updates), len(*uploads), output)
			}
			if u := (*uploads)[0]; !bytes.Equal(u.data, atRiskData) || u.collection != "pics" {
				t.Errorf("upload = %+v", u)
			}
			rehomed := proto.Clone(atRisk).(*filer_pb.FileChunk)
			rehomed.Fid = &filer_pb.FileId{VolumeId: 9, FileKey: 101, Cookie: 0xabcd}
			got := filer.updates[0].Entry.Chunks
			for i, want := range []*filer_pb.FileChunk{rehomed, held, other} {
				want = proto.Clone(want).(*filer_pb.FileChunk)
				want.FileId, got[i].FileId = "", ""
				if !proto.Equal(got[i], want) {
					t.Errorf("chunk %d = %v, want %v", i, got[i], want)
				}
			}
			if line := "rehomed /buckets/b/file chunk " + atRisk.GetFileIdString() + " -> " + needle.NewFileId(9, 101, 0xabcd).String(); !strings.Contains(output.String(), line) {
				t.Errorf("output lacks %q:\n%s", line, output)
			}
			if strings.Contains(output.String(), held.GetFileIdString()) {
				t.Errorf("output mentions the chunk the EC volume holds:\n%s", output)
			}
		})
	}

	t.Run("every EC holder answers from a regular copy", func(t *testing.T) {
		c, filer, output, uploads := newCommand(t, nil, true)

		var counts fsVerifyCounts
		c.rehomeEntry(path, attr, chunks, chunks, &counts)
		if counts.rehomed != 0 || len(filer.updates) != 0 || len(*uploads) != 0 {
			t.Fatalf("rehomed=%d updates=%d uploads=%d, want none\n%s", counts.rehomed, len(filer.updates), len(*uploads), output)
		}
		if line := "not rehomed /buckets/b/file chunk " + atRisk.GetFileIdString() + ": every EC shard holder also holds a regular copy"; !strings.Contains(output.String(), line) {
			t.Errorf("output lacks %q:\n%s", line, output)
		}
	})
}

// rehomeTestFiler hands out the assigned file ids in order, the last one
// again once they run out.
type rehomeTestFiler struct {
	restoreTestFiler
	assigned []string
	assigns  int
}

func (s *rehomeTestFiler) AssignVolume(_ context.Context, req *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	fileId := s.assigned[min(s.assigns, len(s.assigned)-1)]
	s.assigns++
	return &filer_pb.AssignVolumeResponse{FileId: fileId, Location: &filer_pb.Location{Url: "volume:8080"}}, nil
}

func TestFsVerifyRehomeNeverAssignsAShadowedVolume(t *testing.T) {
	filer := &rehomeTestFiler{}
	commandEnv, _, cleanup := newFsVerifyTestCommandEnv(t, filer, &fsVerifyTestVolumeServer{})
	t.Cleanup(cleanup)
	c := newFsVerifyTestCommand(t, commandEnv, &bytes.Buffer{})
	c.shadowed = map[uint32]*shadowedVolume{7: {}}
	target := restoreTarget{path: "/buckets/b/file", collection: "pics"}

	filer.assigned = []string{needle.NewFileId(7, 1, 1).String(), needle.NewFileId(7, 2, 1).String(), needle.NewFileId(9, 3, 1).String()}
	assign, err := c.assignRestored(target, 10)
	if err != nil || assign.FileId != filer.assigned[2] || filer.assigns != 3 {
		t.Fatalf("assign=%v err=%v after %d assignments, want %s after 3", assign, err, filer.assigns, filer.assigned[2])
	}

	filer.assigned, filer.assigns = []string{needle.NewFileId(7, 4, 1).String()}, 0
	if _, err := c.assignRestored(target, 10); err == nil || !strings.Contains(err.Error(), "shadowed") || filer.assigns != shadowedAssignAttempts {
		t.Fatalf("err=%v after %d assignments, want a shadowed-volume error after %d", err, filer.assigns, shadowedAssignAttempts)
	}
}

func TestFsVerifyRehomeShadowedFlagCombinations(t *testing.T) {
	for _, args := range [][]string{
		{"-rehomeShadowed", "-restoreFrom", t.TempDir(), "/buckets"},
		{"-rehomeShadowed", "-pruneEntries", "/buckets"},
		{"-rehomeShadowed", "-metadataFromLog", "/buckets"},
	} {
		c := &commandFsVerify{}
		err := c.Do(args, &CommandEnv{}, &bytes.Buffer{})
		if err == nil || !strings.Contains(err.Error(), "cannot be combined") {
			t.Errorf("%v: got %v, want a combination error", args, err)
		}
	}
}
