package ec

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"time"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// ReadJournaledDeletes returns the needles in the delete journals that these
// servers have beside their ec shards.
func ReadJournaledDeletes(grpcDialOption grpc.DialOption, holders []pb.ServerAddress, collection string, vid needle.VolumeId) (map[types.NeedleId]struct{}, error) {
	deleted := make(map[types.NeedleId]struct{})
	for _, holder := range holders {
		ids, err := readEcDeletionJournal(grpcDialOption, holder, collection, vid)
		if err != nil {
			return nil, fmt.Errorf("read the deletes journaled on %s: %w", holder, err)
		}
		maps.Copy(deleted, ids)
	}
	return deleted, nil
}

// RepeatDeletesInVolume deletes needles in a normal volume, except those appended
// after appendedByNs. A read-only volume takes only these deletes, and refuses
// others again afterwards. The mark for that rewrites the .vif, so the server must
// have no ec shards of the volume.
func RepeatDeletesInVolume(grpcDialOption grpc.DialOption, server pb.ServerAddress, vid needle.VolumeId, deleted map[types.NeedleId]struct{}, appendedByNs uint64) error {
	if len(deleted) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	readOnly := false
	if err := operation.WithVolumeServerClient(false, server, grpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
		status, err := client.VolumeStatus(ctx, &volume_server_pb.VolumeStatusRequest{VolumeId: uint32(vid)})
		readOnly = status.GetIsReadOnly()
		return err
	}); err != nil {
		return fmt.Errorf("read the status of volume %d on %s: %w", vid, server, err)
	}
	markReadonly := func(canDelete bool) error {
		if !readOnly {
			return nil
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := operation.WithVolumeServerClient(false, server, grpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
			_, err := client.VolumeMarkReadonly(ctx, &volume_server_pb.VolumeMarkReadonlyRequest{
				VolumeId: uint32(vid), Persist: true, CanDelete: canDelete,
			})
			return err
		}); err != nil {
			return fmt.Errorf("mark volume %d on %s read-only, taking deletes: %v: %w", vid, server, canDelete, err)
		}
		return nil
	}
	if err := markReadonly(true); err != nil {
		return err
	}
	if err := errors.Join(deleteJournaledNeedles(grpcDialOption, server, vid, deleted, appendedByNs), markReadonly(false)); err != nil {
		return err
	}
	if err := checkRecordsAppendTimes(grpcDialOption, server, vid); err != nil {
		glog.Warningf("up to %d deleted files may be back on %s: %v", len(deleted), server, err)
	}
	return nil
}
