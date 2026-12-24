package volume_move

import (
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"sync"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// fakeCluster fakes the volume servers a move touches. It records every RPC as
// "<server> <method>" so tests can assert the exact sequence, and lets tests
// inject per-RPC errors and per-server state.
type fakeCluster struct {
	mu    sync.Mutex
	calls []string

	// errs fails an RPC, keyed "<server> <method>".
	errs map[string]error
	// onCall runs as an RPC arrives, keyed the same, before it is answered. It
	// may change the answers, e.g. to delete the volume in the middle of a move.
	onCall map[string]func()
	// readonly is each server's VolumeStatus.IsReadOnly answer.
	readonly map[string]bool
	// status is each server's ReadVolumeFileStatus answer.
	status map[string]*volume_server_pb.ReadVolumeFileStatusResponse
	// statusFailures fails a server's next N ReadVolumeFileStatus calls, e.g.
	// to model a target that has no volume before the copy but one after. The
	// failures use statusFailureErr, defaulting to a server-side (gRPC code
	// Unknown) volume-not-found error.
	statusFailures   map[string]int
	statusFailureErr error
	// statusSeq overrides a server's next ReadVolumeFileStatus answers in
	// order, e.g. to model a source that changes between two reads.
	statusSeq map[string][]*volume_server_pb.ReadVolumeFileStatusResponse
	// ecShards is each server's VolumeEcShardsInfo answer.
	ecShards map[string][]*volume_server_pb.EcShardInfo
	// index is each server's .idx of the volume, served by CopyFile.
	index map[string][]byte
	// indexRevision is each server's compaction revision as CopyFile checks
	// it; it can run ahead of status to model a compaction after a read.
	indexRevision map[string]uint32
	// needleMeta is each server's ReadNeedleMeta answer, by needle id.
	needleMeta map[string]map[uint64]*volume_server_pb.ReadNeedleMetaResponse

	lastAppendAtNs uint64

	copyReqs     []*volume_server_pb.VolumeCopyRequest
	readonlyReqs []*volume_server_pb.VolumeMarkReadonlyRequest
	// batchDeleteReqs are the BatchDelete requests, and batchDeleteStatus the
	// status each server answers every file with (default 202).
	batchDeleteReqs   map[string][]*volume_server_pb.BatchDeleteRequest
	batchDeleteStatus map[string]int32
	deleteReqs        []*volume_server_pb.VolumeDeleteRequest
	ecCopyReqs        []*volume_server_pb.VolumeEcShardsCopyRequest
	// wrongTypeDisk is a disk of each server that refuses typed EC copies.
	wrongTypeDisk map[string]uint32
}

func newFakeCluster() *fakeCluster {
	return &fakeCluster{
		errs:              make(map[string]error),
		onCall:            make(map[string]func()),
		readonly:          make(map[string]bool),
		status:            make(map[string]*volume_server_pb.ReadVolumeFileStatusResponse),
		statusFailures:    make(map[string]int),
		statusSeq:         make(map[string][]*volume_server_pb.ReadVolumeFileStatusResponse),
		ecShards:          make(map[string][]*volume_server_pb.EcShardInfo),
		index:             make(map[string][]byte),
		indexRevision:     make(map[string]uint32),
		batchDeleteReqs:   make(map[string][]*volume_server_pb.BatchDeleteRequest),
		batchDeleteStatus: make(map[string]int32),
		needleMeta:        make(map[string]map[uint64]*volume_server_pb.ReadNeedleMetaResponse),
	}
}

func (c *fakeCluster) mover() *Mover {
	return NewMoverWithClientFunc(func(streamingMode bool, addr pb.ServerAddress, fn func(client volume_server_pb.VolumeServerClient) error) error {
		return fn(&fakeClient{cluster: c, addr: string(addr)})
	})
}

func (c *fakeCluster) record(addr, method string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, addr+" "+method)
	if fn := c.onCall[addr+" "+method]; fn != nil {
		fn()
	}
	return c.errs[addr+" "+method]
}

// dropVolume makes server answer every RPC of a move as one that does not have
// the volume.
func (c *fakeCluster) dropVolume(server pb.ServerAddress) {
	delete(c.status, string(server))
	delete(c.index, string(server))
	for _, method := range []string{"VolumeStatus", "VolumeMarkReadonly", "VolumeMarkWritable", "VolumeTailReceiver", "VolumeDelete"} {
		c.errs[string(server)+" "+method] = status.Error(codes.Unknown, "not found volume id 7")
	}
}

func (c *fakeCluster) callList() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.calls...)
}

// fakeClient answers as the volume server at addr. Unused VolumeServerClient
// methods panic via the embedded nil interface.
type fakeClient struct {
	volume_server_pb.VolumeServerClient
	cluster *fakeCluster
	addr    string
}

func (f *fakeClient) VolumeStatus(ctx context.Context, req *volume_server_pb.VolumeStatusRequest, opts ...grpc.CallOption) (*volume_server_pb.VolumeStatusResponse, error) {
	if err := f.cluster.record(f.addr, "VolumeStatus"); err != nil {
		return nil, err
	}
	return &volume_server_pb.VolumeStatusResponse{IsReadOnly: f.cluster.readonly[f.addr]}, nil
}

func (f *fakeClient) VolumeMarkReadonly(ctx context.Context, req *volume_server_pb.VolumeMarkReadonlyRequest, opts ...grpc.CallOption) (*volume_server_pb.VolumeMarkReadonlyResponse, error) {
	if err := f.cluster.record(f.addr, "VolumeMarkReadonly"); err != nil {
		return nil, err
	}
	f.cluster.mu.Lock()
	f.cluster.readonlyReqs = append(f.cluster.readonlyReqs, req)
	f.cluster.mu.Unlock()
	return &volume_server_pb.VolumeMarkReadonlyResponse{}, nil
}

func (f *fakeClient) VolumeMarkWritable(ctx context.Context, req *volume_server_pb.VolumeMarkWritableRequest, opts ...grpc.CallOption) (*volume_server_pb.VolumeMarkWritableResponse, error) {
	if err := f.cluster.record(f.addr, "VolumeMarkWritable"); err != nil {
		return nil, err
	}
	return &volume_server_pb.VolumeMarkWritableResponse{}, nil
}

func (f *fakeClient) ReadVolumeFileStatus(ctx context.Context, req *volume_server_pb.ReadVolumeFileStatusRequest, opts ...grpc.CallOption) (*volume_server_pb.ReadVolumeFileStatusResponse, error) {
	if err := f.cluster.record(f.addr, "ReadVolumeFileStatus"); err != nil {
		return nil, err
	}
	f.cluster.mu.Lock()
	failures := f.cluster.statusFailures[f.addr]
	if failures > 0 {
		f.cluster.statusFailures[f.addr] = failures - 1
	}
	failureErr := f.cluster.statusFailureErr
	var seqResp *volume_server_pb.ReadVolumeFileStatusResponse
	if failures == 0 {
		if seq := f.cluster.statusSeq[f.addr]; len(seq) > 0 {
			seqResp = seq[0]
			f.cluster.statusSeq[f.addr] = seq[1:]
		}
	}
	resp := f.cluster.status[f.addr]
	f.cluster.mu.Unlock()
	if failures > 0 {
		if failureErr != nil {
			return nil, failureErr
		}
		return nil, status.Error(codes.Unknown, fmt.Sprintf("not found volume id %d", req.VolumeId))
	}
	if seqResp != nil {
		return seqResp, nil
	}
	if resp == nil {
		return nil, status.Error(codes.Unknown, fmt.Sprintf("not found volume id %d", req.VolumeId))
	}
	return resp, nil
}

func (f *fakeClient) VolumeCopy(ctx context.Context, req *volume_server_pb.VolumeCopyRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[volume_server_pb.VolumeCopyResponse], error) {
	if err := f.cluster.record(f.addr, "VolumeCopy"); err != nil {
		return nil, err
	}
	f.cluster.mu.Lock()
	f.cluster.copyReqs = append(f.cluster.copyReqs, req)
	lastAppendAtNs := f.cluster.lastAppendAtNs
	f.cluster.mu.Unlock()
	return &fakeCopyStream{resps: []*volume_server_pb.VolumeCopyResponse{
		{ProcessedBytes: 1024},
		{LastAppendAtNs: lastAppendAtNs},
	}}, nil
}

func (f *fakeClient) VolumeTailReceiver(ctx context.Context, req *volume_server_pb.VolumeTailReceiverRequest, opts ...grpc.CallOption) (*volume_server_pb.VolumeTailReceiverResponse, error) {
	if err := f.cluster.record(f.addr, "VolumeTailReceiver"); err != nil {
		return nil, err
	}
	return &volume_server_pb.VolumeTailReceiverResponse{}, nil
}

func (f *fakeClient) VolumeDelete(ctx context.Context, req *volume_server_pb.VolumeDeleteRequest, opts ...grpc.CallOption) (*volume_server_pb.VolumeDeleteResponse, error) {
	if err := f.cluster.record(f.addr, "VolumeDelete"); err != nil {
		return nil, err
	}
	f.cluster.mu.Lock()
	f.cluster.deleteReqs = append(f.cluster.deleteReqs, req)
	f.cluster.mu.Unlock()
	return &volume_server_pb.VolumeDeleteResponse{}, nil
}

func (f *fakeClient) VolumeConfigure(ctx context.Context, req *volume_server_pb.VolumeConfigureRequest, opts ...grpc.CallOption) (*volume_server_pb.VolumeConfigureResponse, error) {
	if err := f.cluster.record(f.addr, "VolumeConfigure"); err != nil {
		return nil, err
	}
	return &volume_server_pb.VolumeConfigureResponse{}, nil
}

func (f *fakeClient) VolumeEcShardsCopy(ctx context.Context, req *volume_server_pb.VolumeEcShardsCopyRequest, opts ...grpc.CallOption) (*volume_server_pb.VolumeEcShardsCopyResponse, error) {
	if err := f.cluster.record(f.addr, "VolumeEcShardsCopy"); err != nil {
		return nil, err
	}
	f.cluster.mu.Lock()
	f.cluster.ecCopyReqs = append(f.cluster.ecCopyReqs, req)
	wrongType, hasWrongType := f.cluster.wrongTypeDisk[f.addr]
	f.cluster.mu.Unlock()
	if hasWrongType && req.DiskType != "" && req.DiskId == wrongType {
		return nil, status.Errorf(codes.InvalidArgument, "disk %d is hdd, not the requested disk type %s", req.DiskId, req.DiskType)
	}
	return &volume_server_pb.VolumeEcShardsCopyResponse{}, nil
}

func (f *fakeClient) VolumeEcShardsMount(ctx context.Context, req *volume_server_pb.VolumeEcShardsMountRequest, opts ...grpc.CallOption) (*volume_server_pb.VolumeEcShardsMountResponse, error) {
	if err := f.cluster.record(f.addr, "VolumeEcShardsMount"); err != nil {
		return nil, err
	}
	return &volume_server_pb.VolumeEcShardsMountResponse{}, nil
}

func (f *fakeClient) VolumeEcShardsUnmount(ctx context.Context, req *volume_server_pb.VolumeEcShardsUnmountRequest, opts ...grpc.CallOption) (*volume_server_pb.VolumeEcShardsUnmountResponse, error) {
	if err := f.cluster.record(f.addr, "VolumeEcShardsUnmount"); err != nil {
		return nil, err
	}
	return &volume_server_pb.VolumeEcShardsUnmountResponse{}, nil
}

func (f *fakeClient) VolumeEcShardsDelete(ctx context.Context, req *volume_server_pb.VolumeEcShardsDeleteRequest, opts ...grpc.CallOption) (*volume_server_pb.VolumeEcShardsDeleteResponse, error) {
	if err := f.cluster.record(f.addr, "VolumeEcShardsDelete"); err != nil {
		return nil, err
	}
	return &volume_server_pb.VolumeEcShardsDeleteResponse{}, nil
}

func (f *fakeClient) VolumeEcShardsInfo(ctx context.Context, req *volume_server_pb.VolumeEcShardsInfoRequest, opts ...grpc.CallOption) (*volume_server_pb.VolumeEcShardsInfoResponse, error) {
	if err := f.cluster.record(f.addr, "VolumeEcShardsInfo"); err != nil {
		return nil, err
	}
	return &volume_server_pb.VolumeEcShardsInfoResponse{EcShardInfos: f.cluster.ecShards[f.addr]}, nil
}

func (f *fakeClient) CopyFile(ctx context.Context, req *volume_server_pb.CopyFileRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[volume_server_pb.CopyFileResponse], error) {
	if err := f.cluster.record(f.addr, "CopyFile"); err != nil {
		return nil, err
	}
	f.cluster.mu.Lock()
	data, ok := f.cluster.index[f.addr]
	revision := f.cluster.indexRevision[f.addr]
	f.cluster.mu.Unlock()
	if !ok || req.Ext != ".idx" {
		return nil, status.Error(codes.Unknown, fmt.Sprintf("not found volume %d %s", req.VolumeId, req.Ext))
	}
	if req.CompactionRevision != math.MaxUint32 && req.CompactionRevision != revision {
		return nil, status.Error(codes.Unknown, fmt.Sprintf("volume %d is compacted", req.VolumeId))
	}
	return &fakeFileStream{resps: []*volume_server_pb.CopyFileResponse{{FileContent: data}}}, nil
}

func (f *fakeClient) BatchDelete(ctx context.Context, req *volume_server_pb.BatchDeleteRequest, opts ...grpc.CallOption) (*volume_server_pb.BatchDeleteResponse, error) {
	if err := f.cluster.record(f.addr, "BatchDelete"); err != nil {
		return nil, err
	}
	f.cluster.mu.Lock()
	defer f.cluster.mu.Unlock()
	f.cluster.batchDeleteReqs[f.addr] = append(f.cluster.batchDeleteReqs[f.addr], req)
	code := f.cluster.batchDeleteStatus[f.addr]
	if code == 0 {
		code = http.StatusAccepted
	}
	resp := &volume_server_pb.BatchDeleteResponse{}
	for _, fileId := range req.FileIds {
		resp.Results = append(resp.Results, &volume_server_pb.DeleteResult{FileId: fileId, Status: code})
	}
	return resp, nil
}

func (f *fakeClient) ReadNeedleMeta(ctx context.Context, req *volume_server_pb.ReadNeedleMetaRequest, opts ...grpc.CallOption) (*volume_server_pb.ReadNeedleMetaResponse, error) {
	if err := f.cluster.record(f.addr, "ReadNeedleMeta"); err != nil {
		return nil, err
	}
	f.cluster.mu.Lock()
	defer f.cluster.mu.Unlock()
	if meta, ok := f.cluster.needleMeta[f.addr][req.NeedleId]; ok {
		return meta, nil
	}
	return nil, status.Error(codes.Unknown, fmt.Sprintf("needle %d not found", req.NeedleId))
}

// fakeFileStream feeds the canned CopyFile responses, then io.EOF.
type fakeFileStream struct {
	grpc.ClientStream
	resps []*volume_server_pb.CopyFileResponse
}

func (s *fakeFileStream) Recv() (*volume_server_pb.CopyFileResponse, error) {
	if len(s.resps) == 0 {
		return nil, io.EOF
	}
	resp := s.resps[0]
	s.resps = s.resps[1:]
	return resp, nil
}

// fakeCopyStream feeds the canned VolumeCopy responses, then io.EOF.
type fakeCopyStream struct {
	grpc.ClientStream
	resps []*volume_server_pb.VolumeCopyResponse
}

func (s *fakeCopyStream) Recv() (*volume_server_pb.VolumeCopyResponse, error) {
	if len(s.resps) == 0 {
		return nil, io.EOF
	}
	resp := s.resps[0]
	s.resps = s.resps[1:]
	return resp, nil
}
