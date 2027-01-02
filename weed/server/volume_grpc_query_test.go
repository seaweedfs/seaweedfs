package weed_server

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

type queriedStripes struct {
	grpc.ServerStream
	records []string
}

func (s *queriedStripes) Send(stripe *volume_server_pb.QueriedStripe) error {
	s.records = append(s.records, string(stripe.Records))
	return nil
}

// Nothing recovers from a panic in a gRPC handler: a query that leaves out its
// filter or its input format must not end the volume server.
func TestQueryWithoutFilterOrInputFormat(t *testing.T) {
	store := storage.NewStore(nil, "localhost", 8080, 18080, "http://localhost:8080", "store-id",
		[]string{t.TempDir()}, []int32{10}, []util.MinFreeSpace{{}}, "", storage.NeedleMapInMemory,
		[]types.DiskType{types.HardDriveType}, nil, 0, stats.DefaultDiskIOProbeConfig())
	t.Cleanup(store.Close)
	require.NoError(t, store.AddVolume(1, "", storage.NeedleMapInMemory, "000", "", 0, needle.Version3, 0, types.HardDriveType, 0))
	n := &needle.Needle{Id: 1, Cookie: 0x1234, Data: []byte("{\"n\":1}\n{\"n\":2}\n")}
	n.Checksum = needle.NewCRC(n.Data)
	_, err := store.WriteVolumeNeedle(1, n, true, false)
	require.NoError(t, err)
	vs := &VolumeServer{store: store}
	query := func(req *volume_server_pb.QueryRequest) []string {
		req.Selections, req.FromFileIds = []string{"n"}, []string{needle.NewFileIdFromNeedle(1, n).String()}
		stream := &queriedStripes{}
		require.NoError(t, vs.Query(req, stream))
		return stream.records
	}
	jsonInput := &volume_server_pb.QueryRequest_InputSerialization{JsonInput: &volume_server_pb.QueryRequest_InputSerialization_JSONInput{}}

	require.Empty(t, query(&volume_server_pb.QueryRequest{}))
	all := query(&volume_server_pb.QueryRequest{InputSerialization: jsonInput})
	require.Equal(t, query(&volume_server_pb.QueryRequest{InputSerialization: jsonInput,
		Filter: &volume_server_pb.QueryRequest_Filter{Field: "n", Operand: ">", Value: "0"}}), all)
	require.NotEqual(t, query(&volume_server_pb.QueryRequest{InputSerialization: jsonInput,
		Filter: &volume_server_pb.QueryRequest_Filter{Field: "n", Operand: ">", Value: "1"}}), all)
}

// An upload of text or JSON is stored compressed.
func TestQueryReadsCompressedFiles(t *testing.T) {
	store := storage.NewStore(nil, "localhost", 8080, 18080, "http://localhost:8080", "store-id",
		[]string{t.TempDir()}, []int32{10}, []util.MinFreeSpace{{}}, "", storage.NeedleMapInMemory,
		[]types.DiskType{types.HardDriveType}, nil, 0, stats.DefaultDiskIOProbeConfig())
	t.Cleanup(store.Close)
	require.NoError(t, store.AddVolume(1, "", storage.NeedleMapInMemory, "000", "", 0, needle.Version3, 0, types.HardDriveType, 0))
	// gzip keeps a few bytes as they are
	plain := bytes.Repeat([]byte("{\"n\":1}\n{\"n\":2}\n"), 100)
	compressed, err := util.GzipData(plain)
	require.NoError(t, err)
	vs := &VolumeServer{store: store}
	query := func(id types.NeedleId, data []byte, isCompressed bool) []string {
		n := &needle.Needle{Id: id, Cookie: 0x1234, Data: data, Checksum: needle.NewCRC(data)}
		if isCompressed {
			n.SetIsCompressed()
		}
		_, err := store.WriteVolumeNeedle(1, n, true, false)
		require.NoError(t, err)
		stream := &queriedStripes{}
		require.NoError(t, vs.Query(&volume_server_pb.QueryRequest{
			Selections:         []string{"n"},
			FromFileIds:        []string{needle.NewFileIdFromNeedle(1, n).String()},
			InputSerialization: &volume_server_pb.QueryRequest_InputSerialization{JsonInput: &volume_server_pb.QueryRequest_InputSerialization_JSONInput{}},
		}, stream))
		return stream.records
	}
	require.Equal(t, query(1, plain, false), query(2, compressed, true))
	require.Equal(t, query(1, plain, false), query(3, plain, true), "flagged by the upload, but plain")
}
