package command

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type oneEventFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	event *filer_pb.SubscribeMetadataResponse
}

func (f *oneEventFiler) SubscribeMetadata(_ *filer_pb.SubscribeMetadataRequest, stream grpc.ServerStreamingServer[filer_pb.SubscribeMetadataResponse]) error {
	return stream.Send(f.event)
}

type recordingStore struct {
	filer.FilerStore
	changes []string
}

func (s *recordingStore) InsertEntry(_ context.Context, entry *filer.Entry) error {
	s.changes = append(s.changes, "+"+string(entry.FullPath))
	return nil
}

func (s *recordingStore) DeleteEntry(_ context.Context, path util.FullPath) error {
	s.changes = append(s.changes, "-"+string(path))
	return nil
}

// KvPut takes the offset, which a slow run saves.
func (s *recordingStore) KvPut(context.Context, []byte, []byte) error { return nil }

// The filer sends a rename when either side is under -filerDir.
func TestStreamMetadataBackupRenameAcrossFilerDir(t *testing.T) {
	for _, tc := range []struct {
		name           string
		oldDir, newDir string
		want           []string
	}{
		{name: "inside", oldDir: "/dir", newDir: "/dir/sub", want: []string{"-/dir/f", "+/dir/sub/f"}},
		{name: "out", oldDir: "/dir", newDir: "/other", want: []string{"-/dir/f"}},
		{name: "out to a sibling with the same prefix", oldDir: "/dir", newDir: "/dir2", want: []string{"-/dir/f"}},
		{name: "in", oldDir: "/other", newDir: "/dir", want: []string{"+/dir/f"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			grpcServer := grpc.NewServer()
			filer_pb.RegisterSeaweedFilerServer(grpcServer, &oneEventFiler{event: &filer_pb.SubscribeMetadataResponse{
				Directory: tc.oldDir,
				TsNs:      time.Now().UnixNano(),
				EventNotification: &filer_pb.EventNotification{
					OldEntry:      &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{}},
					NewEntry:      &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{}},
					NewParentPath: tc.newDir,
				},
			}})
			go grpcServer.Serve(listener)
			defer grpcServer.Stop()

			// host:httpPort.grpcPort
			address := "127.0.0.1:1." + strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)
			filerDir := "/dir"
			store := &recordingStore{}
			backup := &FilerMetaBackupOptions{
				grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
				filerAddress:   &address,
				filerDirectory: &filerDir,
				pathFilter:     util.NewPathPrefixFilter("", "", nil),
				store:          store,
			}

			require.NoError(t, backup.streamMetadataBackup(time.Now()))
			require.Equal(t, tc.want, store.changes)
		})
	}
}
