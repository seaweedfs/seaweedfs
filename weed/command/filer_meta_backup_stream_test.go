package command

import (
	"cmp"
	"context"
	"fmt"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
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

func (f *oneEventFiler) SubscribeMetadata(req *filer_pb.SubscribeMetadataRequest, stream grpc.ServerStreamingServer[filer_pb.SubscribeMetadataResponse]) error {
	if !filer_pb.MetadataEventMatchesSubscription(f.event, req.PathPrefix, req.PathPrefixes, req.Directories) {
		return nil
	}
	return stream.Send(f.event)
}

type recordingStore struct {
	filer.FilerStore
	changes   []string
	insertErr error
}

func (s *recordingStore) InsertEntry(_ context.Context, entry *filer.Entry) error {
	s.changes = append(s.changes, "+"+string(entry.FullPath))
	return s.insertErr
}

func (s *recordingStore) UpdateEntry(_ context.Context, entry *filer.Entry) error {
	s.changes = append(s.changes, "~"+string(entry.FullPath))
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
		newName        string
		want           []string
	}{
		{name: "inside", oldDir: "/dir", newDir: "/dir/sub", want: []string{"-/dir/f", "+/dir/sub/f"}},
		{name: "out", oldDir: "/dir", newDir: "/other", want: []string{"-/dir/f"}},
		{name: "out to a sibling with the same prefix", oldDir: "/dir", newDir: "/dir2", want: []string{"-/dir/f"}},
		{name: "in", oldDir: "/other", newDir: "/dir", want: []string{"+/dir/f"}},
		{name: "update with an omitted parent", oldDir: "/dir", want: []string{"~/dir/f"}},
		{name: "rename with an omitted parent", oldDir: "/dir", newName: "g", want: []string{"-/dir/f", "+/dir/g"}},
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
					NewEntry:      &filer_pb.Entry{Name: cmp.Or(tc.newName, "f"), Attributes: &filer_pb.FuseAttributes{}},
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

func TestMetaBackupGoesOnPastARefusedRowKey(t *testing.T) {
	store := &recordingStore{insertErr: fmt.Errorf("insert /dir/f: %w", abstract_sql.ErrRowOfAnotherDirectory)}
	backup := &FilerMetaBackupOptions{store: store}
	entry := &filer.Entry{FullPath: "/dir/f"}
	require.NoError(t, backup.insertEntry(context.Background(), entry))
	store.insertErr = os.ErrDeadlineExceeded
	require.ErrorIs(t, backup.insertEntry(context.Background(), entry), os.ErrDeadlineExceeded)
	require.Equal(t, []string{"+/dir/f", "+/dir/f"}, store.changes)
}

// oneTablePerBucketStore has no table for a folder whose name cannot be a
// bucket, like a SQL store with a table per bucket.
type oneTablePerBucketStore struct{ *leveldb.LevelDB2Store }

func (s oneTablePerBucketStore) ListDirectoryEntries(ctx context.Context, dir util.FullPath, start string, inclusive bool, limit int64, fn filer.ListEachEntryFunc) (string, error) {
	if strings.HasPrefix(string(dir)+"/", "/buckets/Bad_Name/") {
		return "", fmt.Errorf("findDB: %w", abstract_sql.ErrInvalidBucketName)
	}
	return s.LevelDB2Store.ListDirectoryEntries(ctx, dir, start, inclusive, limit, fn)
}

func (s oneTablePerBucketStore) FindEntry(ctx context.Context, path util.FullPath) (*filer.Entry, error) {
	if strings.HasPrefix(string(path), "/buckets/Bad_Name/") {
		return nil, fmt.Errorf("findDB: %w", abstract_sql.ErrInvalidBucketName)
	}
	return s.LevelDB2Store.FindEntry(ctx, path)
}

// A store that drops a bucket whole sends one event, for the bucket directory.
func TestStreamMetadataBackupDeletedDirectory(t *testing.T) {
	dirs := map[string]bool{"/buckets/b": true, "/buckets/b/sub": true, "/buckets/b/sub/deeper": true, "/buckets/b2": true, "/buckets/Bad_Name": true}
	paths := []string{"/buckets/Bad_Name", "/buckets/b2", "/buckets/b2/f", "/buckets/b", "/buckets/b/f", "/buckets/b/sub", "/buckets/b/sub/deeper", "/buckets/b/sub/deeper/f"}
	for _, tc := range []struct {
		name             string
		filerDir         string
		include, exclude string
		deleted          string
		want             []string
	}{
		{name: "a bucket", filerDir: "/", deleted: "/buckets/b", want: paths[:3]},
		{name: "a bucket, backup of an included folder", filerDir: "/", include: "/buckets/b/sub/deeper,/buckets/b2", exclude: "/buckets", deleted: "/buckets/b", want: paths[1:3]},
		{name: "a bucket, backup of it alone", filerDir: "/buckets/b", deleted: "/buckets/b"},
		{name: "a bucket, backup of a folder in it", filerDir: "/buckets/b/sub", deleted: "/buckets/b"},
		{name: "a bucket, backup of another", filerDir: "/buckets/b2/", deleted: "/buckets/b", want: paths[2:3]},
		{name: "not a bucket name", filerDir: "/", deleted: "/buckets/Bad_Name", want: paths[1:]},
		{name: "not a bucket name, folder in it included", filerDir: "/", include: "/buckets/Bad_Name/sub,/buckets/b2", exclude: "/buckets", deleted: "/buckets/Bad_Name", want: paths[1:3]},
		// its children have events of their own, or it was put back for them
		{name: "a folder", filerDir: "/", deleted: "/buckets/b/sub/deeper", want: append(slices.Clone(paths[:6]), paths[7])},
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
				if !strings.HasPrefix(p, strings.TrimSuffix(tc.filerDir, "/")+"/") || !pathFilter.ShouldInclude(p) {
					continue
				}
				entry := &filer.Entry{FullPath: util.FullPath(p)}
				if dirs[p] {
					entry.Mode = os.ModeDir
				}
				require.NoError(t, store.InsertEntry(context.Background(), entry))
			}

			parent, name := util.FullPath(tc.deleted).DirAndName()
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			grpcServer := grpc.NewServer()
			filer_pb.RegisterSeaweedFilerServer(grpcServer, &oneEventFiler{event: &filer_pb.SubscribeMetadataResponse{
				Directory: parent,
				TsNs:      time.Now().UnixNano(),
				EventNotification: &filer_pb.EventNotification{
					OldEntry: &filer_pb.Entry{Name: name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
				},
			}})
			go grpcServer.Serve(listener)
			defer grpcServer.Stop()

			address := "127.0.0.1:1." + strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)
			backup := &FilerMetaBackupOptions{
				grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
				filerAddress:   &address,
				filerDirectory: &tc.filerDir,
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
