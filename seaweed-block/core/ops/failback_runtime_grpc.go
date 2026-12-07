package ops

import (
	"context"
	"fmt"

	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
	"google.golang.org/grpc"
)

type GRPCFailbackRuntime struct {
	Addr string
	Opts []grpc.DialOption
}

func NewGRPCFailbackRuntime(addr string, opts ...grpc.DialOption) *GRPCFailbackRuntime {
	return &GRPCFailbackRuntime{Addr: addr, Opts: append([]grpc.DialOption(nil), opts...)}
}

func (r *GRPCFailbackRuntime) ExecuteFailback(ctx context.Context, req FailbackRuntimeRequest) (FailbackRuntimeResult, error) {
	if r == nil || r.Addr == "" {
		return FailbackRuntimeResult{}, fmt.Errorf("failback runtime gRPC address is required")
	}
	// Injected options replace the default link (as before); none means the
	// standard link.
	var conn *grpc.ClientConn
	var err error
	if len(r.Opts) > 0 {
		conn, err = link.DialWith(r.Addr, r.Opts...)
	} else {
		conn, err = link.DialMasterFromEnv(r.Addr)
	}
	if err != nil {
		return FailbackRuntimeResult{}, answer.Present(err, answer.Ops)
	}
	defer conn.Close()

	resp, err := control.NewFailbackServiceClient(conn).ExecuteFailback(ctx, &control.FailbackRequest{
		VolumeId:                     req.VolumeID,
		ReplicaId:                    req.ReplicaID,
		TargetDataAddr:               req.TargetDataAddr,
		TargetCtrlAddr:               req.TargetCtrlAddr,
		ExpectedCurrentReplicaId:     req.ExpectedCurrentReplicaID,
		ExpectedCurrentEpoch:         req.ExpectedCurrentEpoch,
		AckEligible:                  req.AckEligible,
		FrontendFencedBeforeFailback: req.FrontendFencedBeforeFailback,
		DurableFrontierCovered:       req.DurableFrontierCovered,
		NoCrossVolumeIdentityChange:  req.NoCrossVolumeIdentityChange,
		EvidenceRefs:                 append([]string(nil), req.EvidenceRefs...),
	})
	if err != nil {
		return FailbackRuntimeResult{}, answer.Present(err, answer.Ops)
	}
	return FailbackRuntimeResult{
		FailbackStarted:                   resp.GetFailbackStarted(),
		AuthorityEpochAdvanced:            resp.GetAuthorityEpochAdvanced(),
		SinglePrimaryAfterFailback:        resp.GetSinglePrimaryAfterFailback(),
		PublishTargetSwappedAfterFailback: resp.GetPublishTargetSwappedAfterFailback(),
		NoStorageMutation:                 resp.GetNoStorageMutation(),
		NoCrossVolumeIdentityChange:       resp.GetNoCrossVolumeIdentityChange(),
		EvidenceRefs:                      append([]string(nil), resp.GetEvidenceRefs()...),
	}, nil
}
