package command

import (
	"context"
	"fmt"
	"net"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/abstract_sql"
	leveldb "github.com/seaweedfs/seaweedfs/weed/filer/leveldb2"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/spf13/viper"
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

// oneTablePerBucketStore refuses a listing below a folder whose name cannot be
// a bucket, as a SQL store with a table per bucket does.
type oneTablePerBucketStore struct{ *leveldb.LevelDB2Store }

func (s oneTablePerBucketStore) ListDirectoryEntries(ctx context.Context, dir util.FullPath, start string, inclusive bool, limit int64, fn filer.ListEachEntryFunc) (string, error) {
	if dir == "/buckets/Bad_Name" {
		return "", fmt.Errorf("findDB: %w", abstract_sql.ErrInvalidBucketName)
	}
	return s.LevelDB2Store.ListDirectoryEntries(ctx, dir, start, inclusive, limit, fn)
}

// A store that drops a bucket whole sends one event, for the bucket directory.
func TestStreamMetadataBackupDeletedDirectory(t *testing.T) {
	dirs := map[string]bool{"/buckets/b": true, "/buckets/b/sub": true, "/buckets/b/sub/deeper": true, "/buckets/b2": true, "/buckets/Bad_Name": true}
	paths := []string{"/buckets/b", "/buckets/b/f", "/buckets/b/sub", "/buckets/b/sub/deeper", "/buckets/b/sub/deeper/f", "/buckets/b2", "/buckets/b2/f", "/buckets/Bad_Name"}
	for _, tc := range []struct {
		name             string
		include, exclude string
		deleted          string
		want             []string
	}{
		{name: "everything", deleted: "b", want: []string{"/buckets/b2", "/buckets/b2/f", "/buckets/Bad_Name"}},
		{name: "only a folder of it", include: "/buckets/b/sub/deeper,/buckets/b2", exclude: "/buckets", deleted: "b", want: []string{"/buckets/b2", "/buckets/b2/f"}},
		{name: "not a bucket name", deleted: "Bad_Name", want: paths[:7]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &leveldb.LevelDB2Store{}
			config := viper.New()
			config.Set("dir", t.TempDir())
			require.NoError(t, db.Initialize(config, ""))
			t.Cleanup(db.Shutdown)
			store := filer.NewFilerStoreWrapper(oneTablePerBucketStore{db})

			pathFilter := util.NewPathPrefixFilter(tc.include, tc.exclude, nil)
			for _, p := range paths {
				if !pathFilter.ShouldInclude(p) {
					continue
				}
				entry := &filer.Entry{FullPath: util.FullPath(p)}
				if dirs[p] {
					entry.Mode = os.ModeDir
				}
				require.NoError(t, store.InsertEntry(context.Background(), entry))
			}

			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			grpcServer := grpc.NewServer()
			filer_pb.RegisterSeaweedFilerServer(grpcServer, &oneEventFiler{event: &filer_pb.SubscribeMetadataResponse{
				Directory: "/buckets",
				TsNs:      time.Now().UnixNano(),
				EventNotification: &filer_pb.EventNotification{
					OldEntry: &filer_pb.Entry{Name: tc.deleted, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
				},
			}})
			go grpcServer.Serve(listener)
			defer grpcServer.Stop()

			address := "127.0.0.1:1." + strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)
			filerDir := "/"
			backup := &FilerMetaBackupOptions{
				grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
				filerAddress:   &address,
				filerDirectory: &filerDir,
				pathFilter:     pathFilter,
				store:          store,
			}
			require.NoError(t, backup.streamMetadataBackup(time.Now()))

			var left []string
			for _, p := range paths {
				if _, err := store.FindEntry(context.Background(), util.FullPath(p)); err == nil {
					left = append(left, p)
				}
			}
			require.Equal(t, tc.want, left)
		})
	}
}
