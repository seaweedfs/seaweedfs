package ec

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/idx"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	storagetypes "github.com/seaweedfs/seaweedfs/weed/storage/types"
	"google.golang.org/grpc"
)

// IndexReadTimeout bounds each .idx/.ecx read of NeedlesMissingFromEc, so a
// stalled server cannot hold up its caller.
var IndexReadTimeout = 5 * time.Minute

// NeedlesMissingFromEc counts the live needles in the replica's .idx that the
// EC volume's .ecx does not account for. The .ecx lists the needles live at
// encode time with their sizes; a later delete marks its entry in place and
// keeps the offset. A live replica needle is accounted for when the .ecx holds
// it at the same size, or deleted at the same offset (the encoded record,
// deleted since). Anything else may be data the EC volume never had.
func NeedlesMissingFromEc(ctx context.Context, client volume_server_pb.VolumeServerClient, volumeID uint32, collection string, ecx *EcxReader) (int, error) {
	idxBytes, err := readVolumeFile(ctx, client, volumeID, collection, ".idx", false)
	if err != nil {
		return 0, fmt.Errorf("read source replica .idx: %w", err)
	}
	live := make(map[storagetypes.NeedleId]needle_map.NeedleValue)
	err = idx.WalkIndexFile(bytes.NewReader(idxBytes), 0, func(key storagetypes.NeedleId, offset storagetypes.Offset, size storagetypes.Size) error {
		if offset.IsZero() || !size.IsValid() {
			delete(live, key)
		} else {
			live[key] = needle_map.NeedleValue{Key: key, Offset: offset, Size: size}
		}
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("walk source replica .idx: %w", err)
	}
	if len(live) == 0 {
		return 0, nil
	}
	ecxBytes, err := ecx.read(ctx)
	if err != nil {
		return 0, err
	}
	err = idx.WalkIndexFile(bytes.NewReader(ecxBytes), 0, func(key storagetypes.NeedleId, offset storagetypes.Offset, size storagetypes.Size) error {
		if replica, found := live[key]; found && (size == replica.Size || size.IsDeleted() && offset == replica.Offset) {
			delete(live, key)
		}
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("walk .ecx: %w", err)
	}
	return len(live), nil
}

// EcxReader fetches the EC volume's .ecx from one of its shard holders, once.
type EcxReader struct {
	Holders    []pb.ServerAddress
	VolumeId   uint32
	Collection string
	DialOption grpc.DialOption
	content    []byte
	loaded     bool
}

func (r *EcxReader) read(ctx context.Context) ([]byte, error) {
	if r.loaded {
		return r.content, nil
	}
	if len(r.Holders) == 0 {
		return nil, fmt.Errorf("no EC shard holder of volume %d to read .ecx from", r.VolumeId)
	}
	var errs []string
	for _, holder := range r.Holders {
		err := operation.WithVolumeServerClient(false, holder, r.DialOption,
			func(client volume_server_pb.VolumeServerClient) error {
				content, readErr := readVolumeFile(ctx, client, r.VolumeId, r.Collection, ".ecx", true)
				r.content = content
				return readErr
			})
		if err == nil {
			r.loaded = true
			return r.content, nil
		}
		errs = append(errs, fmt.Sprintf("%s: %v", holder, err))
	}
	return nil, fmt.Errorf("read .ecx of volume %d: %s", r.VolumeId, strings.Join(errs, "; "))
}

// readVolumeFile reads a whole volume file over the CopyFile RPC.
func readVolumeFile(ctx context.Context, client volume_server_pb.VolumeServerClient, volumeID uint32, collection, ext string, isEcVolume bool) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, IndexReadTimeout)
	defer cancel()
	stream, err := client.CopyFile(ctx, &volume_server_pb.CopyFileRequest{
		VolumeId:           volumeID,
		Collection:         collection,
		Ext:                ext,
		CompactionRevision: math.MaxUint32,
		StopOffset:         math.MaxInt64,
		IsEcVolume:         isEcVolume,
	})
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	for {
		resp, recvErr := stream.Recv()
		if recvErr == io.EOF {
			return buf.Bytes(), nil
		}
		if recvErr != nil {
			return nil, recvErr
		}
		buf.Write(resp.GetFileContent())
	}
}
