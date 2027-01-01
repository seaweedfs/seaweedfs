package volume_replica

import (
	"context"
	"errors"
	"fmt"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// SyncMissedDeletes deletes from each replica the needles that MissedDeletes
// proves another replica deleted. A vacuum erases that proof, so it runs before
// one. It returns how many it deleted and the replicas that are safe to vacuum:
// all of them, or when one did not take its deletes, only that one, since the
// others hold the proof.
// Replicas with the same write and delete counts are taken to agree.
func SyncMissedDeletes(ctx context.Context, grpcDialOption grpc.DialOption, vid needle.VolumeId, collection string, servers []pb.ServerAddress) (deleted int, safe []pb.ServerAddress, err error) {
	if len(servers) < 2 {
		return deleted, servers, nil
	}
	locations := make([]wdclient.Location, len(servers))
	sameCounts := true
	var first ReplicaStatus
	for i, server := range servers {
		locations[i] = wdclient.Location{Url: string(server)}
		status := GetReplicaStatus(ctx, grpcDialOption, vid, locations[i])
		if status.Error != nil {
			return deleted, nil, fmt.Errorf("volume %d: replica status %s: %w", vid, server, status.Error)
		}
		if i == 0 {
			first = status
		}
		sameCounts = sameCounts && status.FileCount == first.FileCount && status.FileDeletedCount == first.FileDeletedCount
	}
	if sameCounts {
		return deleted, servers, nil
	}

	views, err := compareReplicaIndexes(ctx, grpcDialOption, vid, collection, locations)
	if err != nil {
		return deleted, nil, err
	}
	var failed []pb.ServerAddress
	var errs []error
	for i, view := range views {
		if len(view.missed) == 0 {
			continue
		}
		fids := make([]string, len(view.missed))
		for j, id := range view.missed {
			fids[j] = id.FileId(uint32(vid))
		}
		if deleteErr := deleteOnReplica(ctx, grpcDialOption, servers[i], fids); deleteErr != nil {
			failed = append(failed, servers[i])
			errs = append(errs, fmt.Errorf("volume %d: %d deletes missed by %s: %w", vid, len(fids), servers[i], deleteErr))
			continue
		}
		deleted += len(fids)
		glog.V(0).Infof("volume %d: applied %d deletes that %s missed", vid, len(fids), servers[i])
	}
	switch len(failed) {
	case 0:
		return deleted, servers, nil
	case 1:
		return deleted, failed, errors.Join(errs...)
	default:
		return deleted, nil, errors.Join(errs...)
	}
}

func deleteOnReplica(ctx context.Context, grpcDialOption grpc.DialOption, server pb.ServerAddress, fids []string) error {
	for _, result := range operation.DeleteFileIdsAtOneVolumeServer(ctx, server, grpcDialOption, fids, false, false) {
		if result.Error != "" {
			return fmt.Errorf("delete %s: %s", result.FileId, result.Error)
		}
	}
	return nil
}
