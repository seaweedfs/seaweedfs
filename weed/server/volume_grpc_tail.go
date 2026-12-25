package weed_server

import (
	"context"
	"fmt"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (vs *VolumeServer) VolumeTailSender(req *volume_server_pb.VolumeTailSenderRequest, stream volume_server_pb.VolumeServer_VolumeTailSenderServer) error {
	v := vs.store.GetVolume(needle.VolumeId(req.VolumeId))
	if v == nil {
		return fmt.Errorf("not found volume id %d", req.VolumeId)
	}
	if err := v.UnavailableError(); err != nil {
		return err
	}

	defer glog.V(1).Infof("tailing volume %d finished", v.Id)

	drainingSeconds := req.IdleTimeoutSeconds
	var position storage.TailPosition

	for {
		if err := v.UnavailableError(); err != nil {
			return err
		}
		sentAny, err := sendNeedlesSince(stream, v, req.SinceNs, &position)
		if err != nil {
			glog.Infof("sendNeedlesSince: %v", err)
			return fmt.Errorf("streamFollow: %w", err)
		}
		time.Sleep(2 * time.Second)

		if req.IdleTimeoutSeconds == 0 {
			continue
		}
		if !sentAny {
			drainingSeconds--
			if drainingSeconds <= 0 {
				return nil
			}
			glog.V(1).Infof("tailing volume %d drains requests with %d seconds remaining", v.Id, drainingSeconds)
		} else {
			drainingSeconds = req.IdleTimeoutSeconds
			glog.V(1).Infof("tailing volume %d resets draining wait time to %d seconds", v.Id, drainingSeconds)
		}

	}

}

// sendNeedlesSince sends the records after position, or a heartbeat when there
// are none. A pass that a vacuum cuts short leaves position for the next one,
// or fails when the vacuum may have dropped a delete it had to send.
func sendNeedlesSince(stream volume_server_pb.VolumeServer_VolumeTailSenderServer, v *storage.Volume, sinceNs uint64, position *storage.TailPosition) (sentAny bool, err error) {
	reached := *position
	scan, err := v.SearchTail(sinceNs, &reached)
	if err != nil {
		return false, fmt.Errorf("fail to locate by appendAtNs %d: %s", sinceNs, err)
	}
	version := uint32(scan.Version())

	err = scan.Visit(func() error {
		if err := stream.Context().Err(); err != nil {
			return err
		}
		return v.UnavailableError()
	}, func(n *needle.Needle, needleHeader, needleBody []byte) error {
		sentAny = true
		// need to send body by chunks
		for i := 0; i < len(needleBody); i += BufferSizeLimit {
			stopOffset := min(i+BufferSizeLimit, len(needleBody))
			if sendErr := stream.Send(&volume_server_pb.VolumeTailSenderResponse{
				NeedleHeader: needleHeader,
				NeedleBody:   needleBody[i:stopOffset],
				IsLastChunk:  stopOffset == len(needleBody),
				Version:      version,
			}); sendErr != nil {
				return sendErr
			}
		}
		return nil
	})
	if err != nil {
		if v.IsReplaced(scan) && !scan.HasDeletes() {
			return true, stream.Context().Err()
		}
		return sentAny, err
	}
	*position = reached
	if sentAny {
		return true, nil
	}

	if err := v.UnavailableError(); err != nil {
		return false, err
	}
	// need to heart beat to the client to ensure the connection health
	return false, stream.Send(&volume_server_pb.VolumeTailSenderResponse{IsLastChunk: true, Version: version})
}

func (vs *VolumeServer) VolumeTailReceiver(ctx context.Context, req *volume_server_pb.VolumeTailReceiverRequest) (*volume_server_pb.VolumeTailReceiverResponse, error) {
	if err := vs.checkGrpcAdminAuth(ctx); err != nil {
		return nil, err
	}

	resp := &volume_server_pb.VolumeTailReceiverResponse{}

	if !vs.AllowUntrustedRemoteEndpoints {
		if err := validateReplicaTarget(ctx, req.SourceVolumeServer); err != nil {
			return resp, fmt.Errorf("invalid source volume server %s: %w", req.SourceVolumeServer, err)
		}
	}

	v := vs.store.GetVolume(needle.VolumeId(req.VolumeId))
	if v == nil {
		return resp, fmt.Errorf("receiver not found volume id %d", req.VolumeId)
	}

	defer glog.V(1).Infof("receive tailing volume %d finished", v.Id)

	emptyWrites := make(map[types.NeedleId]uint64)
	if err := operation.TailVolumeFromSource(pb.ServerAddress(req.SourceVolumeServer), v.Id, req.SinceNs, int(req.IdleTimeoutSeconds), func(n *needle.Needle) error {
		if vs.store.GetVolume(v.Id) != v {
			return fmt.Errorf("volume %d was unmounted or replaced during the tail", v.Id)
		}
		return writeTailedNeedle(vs.store, v.Id, n, emptyWrites)
	}, vs.grpcDialOption, vs.guardedGrpcDialOption(req.SourceVolumeServer)); err != nil {
		return resp, err
	}
	// A move deletes the source next. DataLoss has it keep the source, even one
	// that was readonly before, whose move goes on after any other tail error.
	if err := v.SyncToDisk(); err != nil {
		return resp, status.Errorf(codes.DataLoss, "sync tailed volume %d: %v", v.Id, err)
	}
	return resp, nil
}

// writeTailedNeedle applies one tailed .dat record. A delete and an empty
// write both arrive as a size-0 record; it is a delete when the key already
// has a record here, and an empty write otherwise. A sender that starts again
// after a vacuum repeats records, so emptyWrites keeps the append time at the
// source of each empty write applied.
func writeTailedNeedle(store *storage.Store, vid needle.VolumeId, n *needle.Needle, emptyWrites map[types.NeedleId]uint64) error {
	isEmpty, appendAtNs := n.Size == 0, n.AppendAtNs
	if isEmpty && appendAtNs > 0 && emptyWrites[n.Id] == appendAtNs {
		return nil
	}
	if v := store.GetVolume(vid); v != nil && isEmpty {
		size, found, err := v.LookupNeedle(n.Id)
		if err != nil {
			return err
		}
		if found {
			if !size.IsDeleted() {
				_, err = store.DeleteVolumeNeedle(vid, n, false)
			}
			return err
		}
	}
	_, err := store.WriteVolumeNeedle(vid, n, false, false)
	if err == nil && isEmpty {
		emptyWrites[n.Id] = appendAtNs
	}
	return err
}
