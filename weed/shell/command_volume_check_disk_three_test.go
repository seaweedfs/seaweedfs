package shell

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// checkTestVolumeServer serves one volume and takes the needles it lacks.
type checkTestVolumeServer struct {
	repairTestVolumeServer
	unreadable  bool // but for the first needle
	reads       atomic.Int32
	store       *storage.Store
	undeletable uint64
}

func (s *checkTestVolumeServer) ReadNeedleBlob(ctx context.Context, req *volume_server_pb.ReadNeedleBlobRequest) (*volume_server_pb.ReadNeedleBlobResponse, error) {
	if s.reads.Add(1) > 1 && s.unreadable {
		return nil, errors.New("input/output error")
	}
	return s.repairTestVolumeServer.ReadNeedleBlob(ctx, req)
}

func (s *checkTestVolumeServer) ReadVolumeFileStatus(context.Context, *volume_server_pb.ReadVolumeFileStatusRequest) (*volume_server_pb.ReadVolumeFileStatusResponse, error) {
	return &volume_server_pb.ReadVolumeFileStatusResponse{CompactionRevision: uint32(s.v.CompactionRevision)}, nil
}

func (s *checkTestVolumeServer) WriteNeedleBlob(_ context.Context, req *volume_server_pb.WriteNeedleBlobRequest) (*volume_server_pb.WriteNeedleBlobResponse, error) {
	return &volume_server_pb.WriteNeedleBlobResponse{}, s.v.WriteNeedleBlob(types.NeedleId(req.NeedleId), req.NeedleBlob, types.Size(req.Size))
}

func (s *checkTestVolumeServer) BatchDelete(_ context.Context, req *volume_server_pb.BatchDeleteRequest) (*volume_server_pb.BatchDeleteResponse, error) {
	resp := &volume_server_pb.BatchDeleteResponse{}
	for _, fid := range req.FileIds {
		_, idCookie, err := operation.ParseFileId(fid)
		if err != nil {
			return nil, err
		}
		result := &volume_server_pb.DeleteResult{FileId: fid, Status: http.StatusAccepted}
		n := new(needle.Needle)
		if n.Id, n.Cookie, err = needle.ParseNeedleIdCookie(idCookie); err != nil {
			return nil, err
		}
		if uint64(n.Id) == s.undeletable {
			result.Status, result.Error = http.StatusInternalServerError, "input/output error"
		} else if size, err := s.store.DeleteVolumeNeedle(s.v.Id, n, false); err != nil {
			return nil, err
		} else {
			result.Size = uint32(size)
		}
		resp.Results = append(resp.Results, result)
	}
	return resp, nil
}

// serve starts s and returns what the master says about it.
func (s *checkTestVolumeServer) serve(t *testing.T) *master_pb.DataNodeInfo {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	grpcServer := grpc.NewServer()
	volume_server_pb.RegisterVolumeServerServer(grpcServer, s)
	go grpcServer.Serve(lis)
	t.Cleanup(grpcServer.Stop)
	pb.InvalidateGrpcConnection(lis.Addr().String())
	port := lis.Addr().(*net.TCPAddr).Port
	return &master_pb.DataNodeInfo{Id: fmt.Sprintf("127.0.0.1:%d", port), GrpcPort: uint32(port), DiskInfos: map[string]*master_pb.DiskInfo{"": {
		VolumeInfos: []*master_pb.VolumeInformationMessage{{Id: uint32(s.v.Id), Version: uint32(s.v.Version()), FileCount: s.v.FileCount(), DeleteCount: s.v.DeletedCount()}},
	}}}
}

// needleContents reads the needles that the index file of v names.
func needleContents(t *testing.T, v *storage.Volume) map[uint64]string {
	t.Helper()
	idx, err := os.ReadFile(v.FileName(".idx"))
	if err != nil {
		t.Fatal(err)
	}
	db := needle_map.NewMemDb()
	defer db.Close()
	if err := db.LoadFilterFromReaderAt(bytes.NewReader(idx), true, false); err != nil {
		t.Fatal(err)
	}
	contents := make(map[uint64]string)
	if err := db.AscendingVisit(func(value needle_map.NeedleValue) error {
		if value.Size.IsDeleted() {
			return nil
		}
		blob, err := v.ReadNeedleBlob(value.Offset.ToActualOffset(), value.Size)
		if err != nil {
			return err
		}
		n := new(needle.Needle)
		if err := n.ReadBytes(blob, value.Offset.ToActualOffset(), value.Size, v.Version()); err != nil {
			return err
		}
		contents[uint64(value.Key)] = string(n.Data)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return contents
}

// Each of the replicas lacks something, and one run brings all of them up to date:
// what only the last one had also reaches the ones checked before it.
func TestVolumeCheckDiskSyncsEveryReplica(t *testing.T) {
	const vid = 5
	all := []uint64{1, 2, 3, 4, 5, 6, 7, 8}
	for name, test := range map[string]struct {
		held [][]uint64
		flag string
		lost uint64 // the last replica fails to read it
	}{
		"two":                           {held: [][]uint64{{1, 2, 3, 4, 5, 6}, {1, 2, 3, 7, 8}}},
		"three":                         {held: [][]uint64{{1, 2, 3, 4, 5, 6}, {1, 2, 3, 4, 7}, {1, 2, 3, 8}}},
		"three, the first two alike":    {held: [][]uint64{{1, 2, 3, 4, 5, 6}, {1, 2, 3, 4, 5, 6}, {1, 2, 3, 7, 8}}},
		"three with the same count":     {held: [][]uint64{{1, 2, 3, 4}, {5, 6, 7, 1}, {8, 2, 3, 4}}, flag: "-slow"},
		"three, the last one fails":     {held: [][]uint64{{1, 2, 3, 4, 5, 6}, {1, 2, 3, 4}, {1, 2, 3, 7, 8}}, lost: 7},
		"four, only the last one has 8": {held: [][]uint64{{1, 2, 3, 4, 5, 6, 7}, {1, 2, 3, 4, 5, 6, 7}, {1, 2, 3, 4, 5}, {1, 2, 8}}},
	} {
		t.Run(name, func(t *testing.T) {
			var replicas []*storage.Volume
			var nodes []*master_pb.DataNodeInfo
			for i, ids := range test.held {
				dir := t.TempDir()
				files := newTestRestoreVolume(t, filepath.Join(dir, strconv.Itoa(vid)))
				for _, id := range ids {
					files.write(id, 7, []byte(fmt.Sprintf("the content of needle %d", id)), false)
				}
				files.close()
				v, err := storage.NewVolume(dir, dir, "", vid, storage.NeedleMapInMemory, nil, nil, 0, needle.GetCurrentVersion(), 0, 0)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(v.Close)
				replicas = append(replicas, v)

				server := &checkTestVolumeServer{repairTestVolumeServer: repairTestVolumeServer{v: v}}
				server.unreadable = test.lost != 0 && i == len(test.held)-1
				nodes = append(nodes, server.serve(t))
			}
			commandEnv, cancel := discoveryEnv(startFakeDiscoveryMaster(t, &scrubTestMaster{nodes: nodes}), 10*time.Second)
			defer cancel()
			commandEnv.noLock = true

			var output bytes.Buffer
			args := []string{"-apply", "-resurrectMissingNeedles", "-nonRepairThreshold=1"}
			if test.flag != "" {
				args = append(args, test.flag)
			}
			if err := (&commandVolumeCheckDisk{}).Do(args, commandEnv, &output); (err != nil) != (test.lost != 0) {
				t.Errorf("volume.check.disk: %v, want an error only for a needle that is not copied", err)
			}
			for i, v := range replicas {
				got := needleContents(t, v)
				for _, id := range all {
					if id == test.lost {
						continue
					}
					if want := fmt.Sprintf("the content of needle %d", id); got[id] != want {
						t.Errorf("replica %d has %q as needle %d", i, got[id], id)
					}
				}
			}
			if t.Failed() {
				t.Log(output.String())
			}
		})
	}
}

// A delete reaches every replica in one run: neither a pair that the first pass
// skips for its file counts, nor a needle that fails to be deleted, keeps the
// others from it.
func TestVolumeCheckDiskSyncsDeletionsToEveryReplica(t *testing.T) {
	const vid = 5
	for name, test := range map[string]struct {
		held        [][]uint64
		deleted     []uint64 // on the last replica
		undeletable uint64   // on the first replica
	}{
		"the first two are skipped": {held: [][]uint64{{1, 2, 3, 4, 5}, {1, 2, 3, 4, 6}, {1, 2, 3, 4, 6}}, deleted: []uint64{6}},
		"one delete fails":          {held: [][]uint64{{1, 2, 3, 4, 5, 6}, {1, 2, 3, 4, 5, 6}, {1, 2, 3, 4, 5, 6}}, deleted: []uint64{5, 6}, undeletable: 6},
	} {
		t.Run(name, func(t *testing.T) {
			var replicas []*storage.Volume
			var nodes []*master_pb.DataNodeInfo
			for i, ids := range test.held {
				dir := t.TempDir()
				files := newTestRestoreVolume(t, filepath.Join(dir, strconv.Itoa(vid)))
				for _, id := range ids {
					files.write(id, 7, []byte(fmt.Sprintf("the content of needle %d", id)), false)
				}
				files.close()
				store := storage.NewStore(nil, "127.0.0.1", 8080, 18080, "http://127.0.0.1:8080", "store-id",
					[]string{dir}, []int32{100}, []util.MinFreeSpace{{}}, "",
					storage.NeedleMapInMemory, []types.DiskType{types.HardDriveType}, nil, 3, stats.DefaultDiskIOProbeConfig())
				t.Cleanup(store.Close)
				v := store.GetVolume(vid)
				if v == nil {
					t.Fatal("the volume is not loaded")
				}
				if i == len(test.held)-1 {
					for _, id := range test.deleted {
						if _, err := store.DeleteVolumeNeedle(vid, &needle.Needle{Id: types.NeedleId(id), Cookie: 7}, false); err != nil {
							t.Fatal(err)
						}
					}
				}
				replicas = append(replicas, v)
				server := &checkTestVolumeServer{repairTestVolumeServer: repairTestVolumeServer{v: v}, store: store}
				if i == 0 {
					server.undeletable = test.undeletable
				}
				nodes = append(nodes, server.serve(t))
			}
			commandEnv, cancel := discoveryEnv(startFakeDiscoveryMaster(t, &scrubTestMaster{nodes: nodes}), 10*time.Second)
			defer cancel()
			commandEnv.noLock = true

			var output bytes.Buffer
			if err := (&commandVolumeCheckDisk{}).Do([]string{"-apply", "-syncDeleted", "-resurrectMissingNeedles"}, commandEnv, &output); (err != nil) != (test.undeletable != 0) {
				t.Errorf("volume.check.disk: %v, want an error only for a needle that is not deleted", err)
			}
			for i, v := range replicas {
				got := needleContents(t, v)
				for _, id := range test.deleted {
					if i == 0 && id == test.undeletable {
						continue
					}
					if content, found := got[id]; found {
						t.Errorf("replica %d still has %q as needle %d", i, content, id)
					}
				}
			}
			if t.Failed() {
				t.Log(output.String())
			}
		})
	}
}
