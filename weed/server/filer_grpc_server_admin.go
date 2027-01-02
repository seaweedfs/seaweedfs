package weed_server

import (
	"context"
	"fmt"
	"slices"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/version"
)

func (fs *FilerServer) Statistics(ctx context.Context, req *filer_pb.StatisticsRequest) (resp *filer_pb.StatisticsResponse, err error) {

	var output *master_pb.StatisticsResponse

	err = fs.filer.MasterClient.WithClient(ctx, false, func(masterClient master_pb.SeaweedClient) error {
		grpcResponse, grpcErr := masterClient.Statistics(ctx, &master_pb.StatisticsRequest{
			Replication: fs.statisticsReplication(req.Replication),
			Collection:  req.Collection,
			Ttl:         req.Ttl,
			DiskType:    req.DiskType,
		})
		if grpcErr != nil {
			return grpcErr
		}

		output = grpcResponse
		return nil
	})

	if err != nil {
		return nil, err
	}

	return &filer_pb.StatisticsResponse{
		TotalSize:        output.TotalSize,
		UsedSize:         output.UsedSize,
		FileCount:        output.FileCount,
		LogicalTotalSize: output.LogicalTotalSize,
		LogicalUsedSize:  output.LogicalUsedSize,
	}, nil
}

// statisticsReplication names the replication the caller's writes will use, so
// the master sizes free space by the right number of copies. Writes through
// this filer follow its default, not the master's, so fill that in when the
// request leaves the choice open.
func (fs *FilerServer) statisticsReplication(requested string) string {
	if requested != "" {
		return requested
	}
	return fs.option.DefaultReplication
}

// isKnownPingTarget reports whether target is a peer the filer has learned
// about from its master subscription (other filers, volume servers) or from
// its own master list, compared by gRPC endpoint since that is what Ping
// dials. Restricting Ping prevents the RPC from being used as an arbitrary
// outbound dialer.
func (fs *FilerServer) isKnownPingTarget(ctx context.Context, target string, targetType string) bool {
	addr := pb.ServerAddress(target)
	switch targetType {
	case cluster.FilerType:
		if fs.filer != nil && fs.filer.MetaAggregator != nil && fs.filer.MetaAggregator.HasPeer(addr) {
			return true
		}
		return false
	case cluster.VolumeServerType:
		if fs.filer != nil && fs.filer.MasterClient != nil {
			return fs.filer.MasterClient.HasVolumeServer(addr)
		}
		return false
	case cluster.MasterType:
		var masters []pb.ServerAddress
		if fs.option != nil && fs.option.Masters != nil {
			masters = fs.option.Masters.GetInstances()
		}
		if fs.filer != nil && fs.filer.MasterClient != nil {
			masters = append(masters, fs.filer.MasterClient.ListCachedMasters()...)
		}
		grpcAddress := addr.ToGrpcAddress()
		return slices.ContainsFunc(masters, func(master pb.ServerAddress) bool {
			return master.ToGrpcAddress() == grpcAddress
		})
	}
	return false
}

func (fs *FilerServer) Ping(ctx context.Context, req *filer_pb.PingRequest) (resp *filer_pb.PingResponse, pingErr error) {
	resp = &filer_pb.PingResponse{
		StartTimeNs: time.Now().UnixNano(),
	}
	if req.WithLogTsNs {
		resp.LogTsNs = fs.filer.LogReachedTsNs()
		resp.LogCompleteTsNs = fs.listSnapshotTsNs(fs.filer.Now().UnixNano())
	}
	// Empty target is a self-liveness probe. In compatibility mode it remains
	// available without a bearer; require-token enforcement runs before this
	// handler and rejects tokenless calls.
	if req.Target != "" && !fs.isKnownPingTarget(ctx, req.Target, req.TargetType) {
		resp.StopTimeNs = time.Now().UnixNano()
		return resp, status.Errorf(codes.InvalidArgument, "unknown ping target %s of type %s", req.Target, req.TargetType)
	}
	if req.TargetType == cluster.FilerType {
		pingErr = pb.WithFilerClient(false, 0, pb.ServerAddress(req.Target), fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
			pingResp, err := client.Ping(fs.withCallerAuthContext(ctx), &filer_pb.PingRequest{})
			if pingResp != nil {
				resp.RemoteTimeNs = pingResp.StartTimeNs
			}
			return err
		})
	}
	if req.TargetType == cluster.VolumeServerType {
		pingErr = pb.WithVolumeServerClient(false, pb.ServerAddress(req.Target), fs.volumeGrpcDialOption(), func(client volume_server_pb.VolumeServerClient) error {
			pingResp, err := client.Ping(ctx, &volume_server_pb.PingRequest{})
			if pingResp != nil {
				resp.RemoteTimeNs = pingResp.StartTimeNs
			}
			return err
		})
	}
	if req.TargetType == cluster.MasterType {
		pingErr = pb.WithMasterClient(context.Background(), false, pb.ServerAddress(req.Target), fs.masterGrpcDialOption(), false, func(client master_pb.SeaweedClient) error {
			pingResp, err := client.Ping(ctx, &master_pb.PingRequest{})
			if pingResp != nil {
				resp.RemoteTimeNs = pingResp.StartTimeNs
			}
			return err
		})
	}
	if pingErr != nil {
		pingErr = fmt.Errorf("ping %s %s: %v", req.TargetType, req.Target, pingErr)
	}
	resp.StopTimeNs = time.Now().UnixNano()
	return
}

func (fs *FilerServer) GetFilerConfiguration(ctx context.Context, req *filer_pb.GetFilerConfigurationRequest) (resp *filer_pb.GetFilerConfigurationResponse, err error) {

	t := &filer_pb.GetFilerConfigurationResponse{
		Masters:            fs.option.Masters.GetInstancesAsStrings(),
		Collection:         fs.option.Collection,
		Replication:        fs.option.DefaultReplication,
		MaxMb:              uint32(fs.option.MaxMB),
		DirBuckets:         fs.filer.DirBucketsPath,
		Cipher:             fs.filer.Cipher,
		Signature:          fs.filer.Signature,
		MetricsAddress:     fs.metricsAddress,
		MetricsIntervalSec: int32(fs.metricsIntervalSec),
		Version:            version.Version(),
		FilerGroup:         fs.option.FilerGroup,
		MetaLogCollection:  fs.filer.MetaLogCollection(),
		MajorVersion:       version.MAJOR_VERSION,
		MinorVersion:       version.MINOR_VERSION,
		Digest:             util.Digest(),
		Capabilities:       []string{filer_pb.CapabilityLockRequiredMark, filer_pb.CapabilityAppendConditions, filer_pb.CapabilityAppendResend, filer_pb.CapabilityCreateChecksDirectory, filer_pb.CapabilityRenameNoReplace, filer_pb.CapabilityRenameByTarget, filer_pb.CapabilityRenameRunsAgain, filer_pb.CapabilityLinkEntry, filer_pb.CapabilityInodeIndex, filer_pb.CapabilityInodeIndexFromRoot, filer_pb.CapabilityInodeCondition},
	}
	if len(req.GetChallenge()) > 0 {
		t.Proofs = security.ProvePeer(req.Challenge, fs.option.Host.ToGrpcAddress(), fs.filerKeys()...)
	}
	if ma := fs.filer.MetaAggregator; ma != nil {
		for _, capability := range []string{filer_pb.CapabilityCreateChecksDirectory, filer_pb.CapabilityRenameNoReplace, filer_pb.CapabilityRenameRunsAgain, filer_pb.CapabilityLinkEntry, filer_pb.CapabilityInodeIndex, filer_pb.CapabilityInodeIndexFromRoot} {
			if ma.PeersHaveCapability(capability) {
				t.Capabilities = append(t.Capabilities, filer_pb.OfEveryFiler(capability))
			}
		}
	}

	glog.V(4).InfofCtx(ctx, "GetFilerConfiguration: %v", t)

	return t, nil
}
