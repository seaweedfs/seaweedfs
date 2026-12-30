package shell

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"google.golang.org/grpc"
)

// liveNeedleSource reads needles from the regular copies of volumes through
// their volume servers, read-only: the copy's .idx once, then each needle's
// stored bytes.
type liveNeedleSource struct {
	grpcDialOption grpc.DialOption
	volumes        map[needle.VolumeId]*liveVolume
}

type liveVolume struct {
	collection string
	copies     []*liveVolumeCopy
}

type liveVolumeCopy struct {
	server   pb.ServerAddress
	version  needle.Version
	revision uint32
	idxSize  uint64
	needles  map[types.NeedleId]restoreNeedleLocation
	indexErr error
}

func newLiveNeedleSource(grpcDialOption grpc.DialOption, shadowed map[uint32]*shadowedVolume) *liveNeedleSource {
	source := &liveNeedleSource{grpcDialOption: grpcDialOption, volumes: make(map[needle.VolumeId]*liveVolume)}
	for vid, v := range shadowed {
		volume := &liveVolume{collection: v.collection}
		for _, server := range v.regular {
			volume.copies = append(volume.copies, &liveVolumeCopy{server: server})
		}
		source.volumes[needle.VolumeId(vid)] = volume
	}
	return source
}

func (s *liveNeedleSource) collection(vid needle.VolumeId) string {
	if v, found := s.volumes[vid]; found {
		return v.collection
	}
	return ""
}

// readNeedle reads the needle from the first regular copy that holds it
// intact under the file id's cookie.
func (s *liveNeedleSource) readNeedle(vid needle.VolumeId, key types.NeedleId, cookie types.Cookie) (*needle.Needle, error) {
	v, found := s.volumes[vid]
	if !found || len(v.copies) == 0 {
		return nil, errNotInRestoreSource
	}
	var err error
	for _, c := range v.copies {
		var n *needle.Needle
		if n, err = s.readCopyNeedle(vid, c, key, cookie); err == nil {
			return n, nil
		}
	}
	return nil, err
}

// readCopyNeedle reads through the copy's cached .idx, read again once when
// the copy was compacted or written to since: the volume keeps taking writes.
func (s *liveNeedleSource) readCopyNeedle(vid needle.VolumeId, c *liveVolumeCopy, key types.NeedleId, cookie types.Cookie) (*needle.Needle, error) {
	n, err := s.readIndexedNeedle(vid, c, key, cookie)
	if err == nil || c.indexErr != nil {
		return n, err
	}
	if current, statusErr := s.readCopyStatus(vid, c.server); statusErr != nil || current.CompactionRevision == c.revision && current.IdxFileSize == c.idxSize {
		return n, err
	}
	fresh := &liveVolumeCopy{server: c.server}
	if loadErr := s.loadCopyIndex(vid, fresh); loadErr != nil {
		return nil, restoreSourceMayHoldError{fmt.Errorf("volume %d on %s changed, re-read its .idx: %w", vid, c.server, loadErr)}
	}
	*c = *fresh
	return s.readIndexedNeedle(vid, c, key, cookie)
}

func (s *liveNeedleSource) readIndexedNeedle(vid needle.VolumeId, c *liveVolumeCopy, key types.NeedleId, cookie types.Cookie) (*needle.Needle, error) {
	if c.needles == nil && c.indexErr == nil {
		c.indexErr = s.loadCopyIndex(vid, c)
	}
	if c.indexErr != nil {
		return nil, restoreSourceMayHoldError{fmt.Errorf("volume %d on %s: %w", vid, c.server, c.indexErr)}
	}
	loc, found := c.needles[key]
	if !found {
		return nil, errNotInRestoreSource
	}
	n, err := s.readCopyBlob(vid, c, key, loc)
	if err != nil {
		err = fmt.Errorf("volume %d on %s at %d: %w", vid, c.server, loc.offset.ToActualOffset(), err)
		if errors.Is(err, needle.ErrorCorrupted) || errors.Is(err, needle.ErrorSizeMismatch) {
			return nil, err
		}
		return nil, restoreSourceMayHoldError{err}
	}
	if n.Id != key {
		return nil, fmt.Errorf("volume %d on %s at %d holds needle %s, want %s", vid, c.server, loc.offset.ToActualOffset(), n.Id, key)
	}
	if n.Cookie != cookie {
		return nil, fmt.Errorf("needle %s in volume %d on %s has cookie %08x, want %08x", key, vid, c.server, uint32(n.Cookie), uint32(cookie))
	}
	return n, nil
}

// readCopyBlob parses the record like needle.ReadData, including its retry
// past the 32GB wrap of 4-byte offsets.
func (s *liveNeedleSource) readCopyBlob(vid needle.VolumeId, c *liveVolumeCopy, key types.NeedleId, loc restoreNeedleLocation) (*needle.Needle, error) {
	var n *needle.Needle
	err := operation.WithVolumeServerClient(false, c.server, s.grpcDialOption, func(client volume_server_pb.VolumeServerClient) (err error) {
		_, n, err = readNeedleRecord(context.Background(), client, uint32(vid), key, loc.offset, loc.size, c.version)
		return err
	})
	return n, err
}

// readNeedleRecord reads a needle's record as it is stored, and the needle that
// is in it once the checksum was found to match. Another needle than key of the
// same size can lie at the offset as well when that has wrapped.
func readNeedleRecord(ctx context.Context, client volume_server_pb.VolumeServerClient, volumeId uint32, key types.NeedleId, at types.Offset, size types.Size, version needle.Version) ([]byte, *needle.Needle, error) {
	offset := at.ToActualOffset()
	record, n, err := readNeedleRecordAt(ctx, client, volumeId, offset, size, version)
	if types.OffsetSize == 4 && (errors.Is(err, needle.ErrorSizeMismatch) || err == nil && n.Id != key) {
		wrapped, there, wrappedErr := readNeedleRecordAt(ctx, client, volumeId, offset+int64(types.MaxPossibleVolumeSize), size, version)
		if err != nil || wrappedErr == nil && there.Id == key {
			return wrapped, there, wrappedErr
		}
	}
	return record, n, err
}

func readNeedleRecordAt(ctx context.Context, client volume_server_pb.VolumeServerClient, volumeId uint32, offset int64, size types.Size, version needle.Version) ([]byte, *needle.Needle, error) {
	resp, err := client.ReadNeedleBlob(ctx, &volume_server_pb.ReadNeedleBlobRequest{
		VolumeId: volumeId,
		Offset:   offset,
		Size:     int32(size),
	})
	if err != nil {
		return nil, nil, err
	}
	if want := needle.GetActualSize(size, version); int64(len(resp.NeedleBlob)) != want {
		return nil, nil, fmt.Errorf("read %d bytes, record needs %d", len(resp.NeedleBlob), want)
	}
	n := &needle.Needle{}
	if err := n.ReadBytes(resp.NeedleBlob, offset, size, version); err != nil {
		return nil, nil, err
	}
	return resp.NeedleBlob, n, nil
}

func (s *liveNeedleSource) readCopyStatus(vid needle.VolumeId, server pb.ServerAddress) (status *volume_server_pb.ReadVolumeFileStatusResponse, err error) {
	err = operation.WithVolumeServerClient(false, server, s.grpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
		status, err = client.ReadVolumeFileStatus(context.Background(), &volume_server_pb.ReadVolumeFileStatusRequest{VolumeId: uint32(vid)})
		return err
	})
	return status, err
}

// loadCopyIndex reads the copy's needle version and its .idx as of the
// copy's current compaction revision.
func (s *liveNeedleSource) loadCopyIndex(vid needle.VolumeId, c *liveVolumeCopy) error {
	var status *volume_server_pb.ReadVolumeFileStatusResponse
	var idxBytes bytes.Buffer
	err := operation.WithVolumeServerClient(true, c.server, s.grpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
		var err error
		status, err = client.ReadVolumeFileStatus(context.Background(), &volume_server_pb.ReadVolumeFileStatusRequest{VolumeId: uint32(vid)})
		if err != nil {
			return fmt.Errorf("read volume file status: %w", err)
		}
		if bytesOffset := status.GetVolumeInfo().GetBytesOffset(); bytesOffset != 0 && bytesOffset != types.OffsetSize {
			return fmt.Errorf("volume records %d-byte offsets, this binary reads %d-byte offsets", bytesOffset, types.OffsetSize)
		}
		if !needle.IsSupportedVersion(needle.Version(status.Version)) {
			return fmt.Errorf("unsupported needle version %d", status.Version)
		}
		stream, err := client.CopyFile(context.Background(), &volume_server_pb.CopyFileRequest{
			VolumeId:           uint32(vid),
			Ext:                ".idx",
			CompactionRevision: status.CompactionRevision,
			StopOffset:         status.IdxFileSize,
			Collection:         status.Collection,
		})
		if err != nil {
			return fmt.Errorf("copy .idx: %w", err)
		}
		for {
			resp, err := stream.Recv()
			if err == io.EOF {
				return nil
			}
			if err != nil {
				return fmt.Errorf("copy .idx: %w", err)
			}
			idxBytes.Write(resp.FileContent)
		}
	})
	if err != nil {
		return err
	}
	needles, err := readRestoreIndex(bytes.NewReader(idxBytes.Bytes()), int64(idxBytes.Len()), fmt.Sprintf("volume %d .idx", vid))
	if err != nil {
		return err
	}
	c.version, c.revision, c.idxSize, c.needles = needle.Version(status.Version), status.CompactionRevision, status.IdxFileSize, needles
	return nil
}
