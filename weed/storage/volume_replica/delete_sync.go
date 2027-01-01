package volume_replica

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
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
		n, deleteErr := deleteMissed(ctx, grpcDialOption, servers[i], vid, view)
		deleted += n
		if deleteErr != nil {
			failed = append(failed, servers[i])
			errs = append(errs, fmt.Errorf("volume %d: %d deletes missed by %s: %w", vid, len(view.missed), servers[i], deleteErr))
			continue
		}
		glog.V(0).Infof("volume %d: applied %d deletes that %s missed", vid, n, servers[i])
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

// deleteMissed deletes the missed needles on one server, except one written
// again since the comparison. The copy with the tombstones can be read-only, so
// the server does not ask for every copy to take the delete.
func deleteMissed(ctx context.Context, grpcDialOption grpc.DialOption, server pb.ServerAddress, vid needle.VolumeId, view replicaLiveIdx) (deleted int, err error) {
	fids := make([]string, len(view.missed))
	for i, id := range view.missed {
		fids[i] = id.FileId(uint32(vid))
	}
	send := func(fids []string, fsync bool) error {
		return operation.WithVolumeServerClient(false, server, grpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
			resp, err := client.BatchDelete(ctx, &volume_server_pb.BatchDeleteRequest{
				FileIds:          fids,
				SkipCookieCheck:  true,
				SkipReplicaCheck: true,
				Fsync:            fsync,
				AppendedByNs:     view.comparedByNs,
			})
			if err != nil {
				return err
			}
			for _, result := range resp.Results {
				if result.Error != "" {
					return fmt.Errorf("delete %s: %s", result.FileId, result.Error)
				}
				if result.Status == http.StatusAccepted {
					deleted++
				}
			}
			if len(resp.Results) != len(fids) {
				return fmt.Errorf("%d results for %d deletes", len(resp.Results), len(fids))
			}
			return nil
		})
	}
	if err = send(fids, false); err != nil {
		return deleted, err
	}
	// a repeated delete syncs the volume, and with it all of them
	return deleted, send(fids[len(fids)-1:], true)
}
