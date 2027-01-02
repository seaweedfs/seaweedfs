package weed_server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/topology"
)

func (vs *VolumeServer) BatchDelete(ctx context.Context, req *volume_server_pb.BatchDeleteRequest) (*volume_server_pb.BatchDeleteResponse, error) {
	resp := &volume_server_pb.BatchDeleteResponse{}

	if err := vs.checkGrpcAdminAuth(ctx); err != nil {
		return resp, err
	}

	if err := vs.CheckMaintenanceMode(); err != nil {
		return resp, err
	}

	now := uint64(time.Now().Unix())
	replicaErrs := make(map[needle.VolumeId]error)

	for _, fid := range req.FileIds {
		vid, id_cookie, err := operation.ParseFileId(fid)
		if err != nil {
			resp.Results = append(resp.Results, &volume_server_pb.DeleteResult{
				FileId: fid,
				Status: http.StatusBadRequest,
				Error:  err.Error()})
			continue
		}

		n := new(needle.Needle)
		volumeId, err := needle.NewVolumeId(vid)
		if err != nil {
			resp.Results = append(resp.Results, &volume_server_pb.DeleteResult{
				FileId: fid,
				Status: http.StatusBadRequest,
				Error:  err.Error()})
			continue
		}
		var fidCookie types.Cookie
		if req.SkipCookieCheck {
			n.Id, fidCookie, err = needle.ParseNeedleIdCookie(id_cookie)
			if err != nil {
				resp.Results = append(resp.Results, &volume_server_pb.DeleteResult{
					FileId: fid,
					Status: http.StatusBadRequest,
					Error:  err.Error()})
				continue
			}
		} else {
			if err := n.ParsePath(id_cookie); err != nil {
				resp.Results = append(resp.Results, &volume_server_pb.DeleteResult{
					FileId: fid,
					Status: http.StatusBadRequest,
					Error:  err.Error()})
				continue
			}
		}

		if !req.SkipReplicaCheck {
			if err := vs.checkDeleteReplicas(volumeId, replicaErrs); err != nil {
				resp.Results = append(resp.Results, &volume_server_pb.DeleteResult{
					FileId: fid,
					Status: http.StatusServiceUnavailable,
					Error:  err.Error(),
				})
				continue
			}
		}
		ecVolume, isEcVolume := vs.store.FindEcVolume(volumeId)
		if !req.SkipCookieCheck {
			id, cookie := n.Id, n.Cookie
			if !isEcVolume {
				_, err := vs.store.ReadVolumeNeedle(volumeId, n, deleteReadOption(), nil)
				if v := vs.store.GetVolume(volumeId); v != nil && (err != nil || n.Cookie != cookie) {
					// a refused delete must not cancel a write that can still land
					if refused := v.CheckDeletable(); refused != nil {
						resp.Results = append(resp.Results, &volume_server_pb.DeleteResult{
							FileId: fid,
							Status: http.StatusInternalServerError,
							Error:  refused.Error(),
						})
						continue
					}
					// the write this delete undoes can still be queued here
					v.CancelPendingWrites(id, cookie)
					n.Id = id // a failed read can have found another needle
					_, err = vs.store.ReadVolumeNeedle(volumeId, n, deleteReadOption(), nil)
				}
				if err == storage.ErrorNotFound && !vs.store.HasVolume(volumeId) {
					err = fmt.Errorf("volume %d not found", volumeId) // closed during the read
				}
				if err != nil {
					resp.Results = append(resp.Results, &volume_server_pb.DeleteResult{
						FileId: fid,
						Status: http.StatusNotFound,
						Error:  err.Error(),
					})
					continue
				}
			} else {
				if _, err := vs.store.ReadEcShardNeedle(volumeId, n, nil); err != nil {
					resp.Results = append(resp.Results, &volume_server_pb.DeleteResult{
						FileId: fid,
						Status: http.StatusNotFound,
						Error:  err.Error(),
					})
					continue
				}
			}
			if n.Cookie != cookie {
				resp.Results = append(resp.Results, &volume_server_pb.DeleteResult{
					FileId: fid,
					Status: http.StatusBadRequest,
					Error:  "File Random Cookie does not match.",
				})
				continue
			}
		}

		if n.IsChunkedManifest() {
			resp.Results = append(resp.Results, &volume_server_pb.DeleteResult{
				FileId: fid,
				Status: http.StatusNotAcceptable,
				Error:  "ChunkManifest: not allowed in batch delete mode.",
			})
			continue
		}

		n.LastModified = now
		if !isEcVolume {
			if req.SkipCookieCheck {
				// the delete cancels in-flight writes carrying this cookie
				n.Cookie = fidCookie
			}
			if size, err := vs.store.DeleteVolumeNeedleAppendedBy(volumeId, n, req.AppendedByNs, req.Fsync); err != nil {
				resp.Results = append(resp.Results, &volume_server_pb.DeleteResult{
					FileId: fid,
					Status: http.StatusInternalServerError,
					Error:  err.Error()},
				)
			} else if size == 0 {
				resp.Results = append(resp.Results, &volume_server_pb.DeleteResult{
					FileId: fid,
					Status: http.StatusNotModified},
				)
			} else {
				resp.Results = append(resp.Results, &volume_server_pb.DeleteResult{
					FileId: fid,
					Status: http.StatusAccepted,
					Size:   uint32(size)},
				)
			}
		} else {
			// the cookie, unless skipped, was checked above
			size, err := vs.store.DeleteEcShardNeedle(ecVolume, n, nil)
			if errors.Is(err, storage.ErrorDeleted) {
				// Already gone, which is what the caller asked for. The
				// non-EC branch above reports that as StatusNotModified.
				resp.Results = append(resp.Results, &volume_server_pb.DeleteResult{
					FileId: fid,
					Status: http.StatusNotModified},
				)
			} else if err != nil {
				resp.Results = append(resp.Results, &volume_server_pb.DeleteResult{
					FileId: fid,
					Status: http.StatusInternalServerError,
					Error:  err.Error()},
				)
			} else {
				resp.Results = append(resp.Results, &volume_server_pb.DeleteResult{
					FileId: fid,
					Status: http.StatusAccepted,
					Size:   uint32(size)},
				)
			}
		}
	}

	return resp, nil

}

// checkDeleteReplicas refuses a delete the master cannot route to every
// replica, as the HTTP delete path does, so an offline replica does not keep
// the needle once it returns.
func (vs *VolumeServer) checkDeleteReplicas(volumeId needle.VolumeId, checked map[needle.VolumeId]error) error {
	if err, found := checked[volumeId]; found {
		return err
	}
	var err error
	if v := vs.store.GetVolume(volumeId); v != nil && v.ReplicaPlacement.GetCopyCount() > 1 {
		_, err = topology.GetRemoteReplications(vs.store, vs.grpcDialOption, volumeId, vs.GetMaster)
	}
	checked[volumeId] = err
	return err
}
