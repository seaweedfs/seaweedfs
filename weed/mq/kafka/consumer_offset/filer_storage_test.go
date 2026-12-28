package consumer_offset

import (
	"context"
	"net"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/filer_client"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// offsetFiler serves offset files the way a filer with -dirListLimit=2 does
type offsetFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	files  map[string]string // path → content
	broken string            // the directory or file that cannot be read
}

func (f *offsetFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	if req.Directory == f.broken {
		return status.Error(codes.Unavailable, "store is down")
	}
	var names []string
	for path := range f.files {
		if rest, found := strings.CutPrefix(path, req.Directory+"/"); found {
			name, _, _ := strings.Cut(rest, "/")
			names = append(names, name)
		}
	}
	slices.Sort(names)
	names = slices.Compact(names)
	limit := int(req.Limit)
	if limit == 0 {
		limit = 2
	}
	for _, name := range names[:min(limit, len(names))] {
		_, isFile := f.files[req.Directory+"/"+name]
		if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: &filer_pb.Entry{Name: name, IsDirectory: !isFile}}); err != nil {
			return err
		}
	}
	return nil
}

func (f *offsetFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	path := req.Directory + "/" + req.Name
	if path == f.broken {
		return nil, status.Error(codes.Unavailable, "store is down")
	}
	content, found := f.files[path]
	if !found {
		return nil, filer_pb.ErrNotFound
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: req.Name, Content: []byte(content)}}, nil
}

func TestFilerStorageFetchAllOffsets(t *testing.T) {
	filer := &offsetFiler{files: map[string]string{}}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, filer)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	address := pb.NewServerAddress("127.0.0.1", 1, listener.Addr().(*net.TCPAddr).Port)
	storage := NewFilerStorage(filer_client.NewFilerClientAccessor([]pb.ServerAddress{address}, grpc.WithTransportCredentials(insecure.NewCredentials())))

	// more topics and partitions than the filer lists unless it is asked for more
	want := map[TopicPartition]OffsetMetadata{}
	for _, topic := range []string{"a", "b", "c"} {
		for partition := range int32(3) {
			filer.files[storage.getOffsetPath("g", topic, partition)] = `{"value":5,"metadata":"m"}`
			want[TopicPartition{Topic: topic, Partition: partition}] = OffsetMetadata{Offset: 5, Metadata: "m"}
		}
	}
	filer.files[storage.getPartitionPath("g", "c", 9)+"/unrelated"] = ""

	offsets, err := storage.FetchAllOffsets("g")
	require.NoError(t, err)
	assert.Equal(t, want, offsets)

	offsets, err = storage.FetchAllOffsets("nothing-stored")
	require.NoError(t, err)
	assert.Empty(t, offsets)

	for _, broken := range []string{storage.getGroupPath("g"), storage.getTopicPath("g", "b"), storage.getOffsetPath("g", "b", 1)} {
		filer.broken = broken
		_, err = storage.FetchAllOffsets("g")
		assert.Error(t, err, "reading %s failed", broken)
	}
}
