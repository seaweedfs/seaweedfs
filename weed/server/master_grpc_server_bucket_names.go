package weed_server

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/topology"
)

type bucketNameChanges struct {
	sync.Mutex             // one change at a time
	refusedUntil time.Time // while another master may not know of the names
}

func (ms *MasterServer) ListBucketNames(ctx context.Context, req *master_pb.ListBucketNamesRequest) (*master_pb.ListBucketNamesResponse, error) {
	if _, err := ms.leadTerm(); err != nil {
		return nil, err
	}
	return &master_pb.ListBucketNamesResponse{Names: toBucketNamesPb(ms.Topo.BucketNames.Get(req.Buckets...))}, nil
}

// UpdateBucketNames also runs on masters that forget their state on a restart:
// the filers claim the names of the buckets they have again.
func (ms *MasterServer) UpdateBucketNames(ctx context.Context, req *master_pb.UpdateBucketNamesRequest) (*master_pb.UpdateBucketNamesResponse, error) {
	if len(req.Releases) > 0 { // filers that only make buckets are not necessarily on the whitelist
		if err := ms.checkGrpcAdminAuth(ctx); err != nil {
			return nil, err
		}
	}

	ms.bucketNames.Lock()
	defer ms.bucketNames.Unlock()
	term, err := ms.leadTerm()
	if err != nil {
		return nil, err
	}
	if ms.Topo.BucketNames.Version() == 0 && !ms.othersKnowBucketNames(ctx) {
		return &master_pb.UpdateBucketNamesResponse{}, nil
	}

	change := &topology.BucketNamesChange{Id: rand.Uint64(), TableVersion: ms.Topo.BucketNames.Version()}
	for _, release := range req.Releases {
		change.Releases = append(change.Releases, fromBucketNamePb(release))
	}
	var buckets []string
	for _, claim := range req.Claims {
		if claim.Bucket == "" {
			return nil, status.Error(codes.InvalidArgument, "a bucket without a name")
		}
		change.Claims = append(change.Claims, topology.BucketName{Bucket: claim.Bucket, FilerGroup: claim.FilerGroup})
		buckets = append(buckets, claim.Bucket)
	}
	command := topology.NewMaxVolumeIdCommand(ms.Topo.GetMaxVolumeId(), "")
	command.BucketNamesChange, command.BucketShardsTerm = change, term
	if err := ms.syncRaftCommand(command); err != nil {
		return nil, status.Errorf(codes.Unavailable, "raft: %v", err)
	}

	if !ms.Topo.BucketNames.IsLast(change) {
		// of an earlier leader, or one that timed out here
		return nil, status.Error(codes.Unavailable, "another change of the bucket names came first, try again")
	}
	resp := &master_pb.UpdateBucketNamesResponse{}
	if len(buckets) > 0 {
		resp.Names = toBucketNamesPb(ms.Topo.BucketNames.Get(buckets...))
	}
	return resp, nil
}

// othersKnowBucketNames keeps buckets possible while the masters are upgraded: no
// name is stored before all of them can.
func (ms *MasterServer) othersKnowBucketNames(ctx context.Context) bool {
	if time.Now().Before(ms.bucketNames.refusedUntil) {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second) // a filer waits for this
	defer cancel()
	err := ms.checkOtherMasters(ctx, "bucket names", func(ctx context.Context, client master_pb.SeaweedClient) error {
		_, err := client.ListBucketNames(ctx, &master_pb.ListBucketNamesRequest{})
		return err
	})
	if err != nil {
		ms.bucketNames.refusedUntil = time.Now().Add(30 * time.Second)
		glog.Warningf("filer groups can make buckets of the same name until all masters are upgraded and run: %v", err)
	}
	return err == nil
}

func toBucketNamesPb(names []topology.BucketName) (list []*master_pb.BucketName) {
	for _, name := range names {
		list = append(list, &master_pb.BucketName{Bucket: name.Bucket, FilerGroup: name.FilerGroup, Version: name.Version})
	}
	return list
}

func fromBucketNamePb(name *master_pb.BucketName) topology.BucketName {
	return topology.BucketName{Bucket: name.Bucket, FilerGroup: name.FilerGroup, Version: name.Version}
}
