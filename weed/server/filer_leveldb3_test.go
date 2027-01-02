package weed_server

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	leveldb1 "github.com/seaweedfs/seaweedfs/weed/filer/leveldb"
	leveldb2 "github.com/seaweedfs/seaweedfs/weed/filer/leveldb2"
	leveldb "github.com/seaweedfs/seaweedfs/weed/filer/leveldb3"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func newLevelDB3Store(t *testing.T) filer.FilerStore {
	t.Helper()
	store := &leveldb.LevelDB3Store{}
	require.NoError(t, store.Initialize(testConfig{"dir": t.TempDir()}, ""))
	t.Cleanup(store.Shutdown)
	return store
}

func TestTwoFilersOnLevelDBLoseNoData(t *testing.T) {
	for name, open := range map[string]func() filer.FilerStore{
		"leveldb":  func() filer.FilerStore { return &leveldb1.LevelDBStore{} },
		"leveldb2": func() filer.FilerStore { return &leveldb2.LevelDB2Store{} },
		"leveldb3": func() filer.FilerStore { return &leveldb.LevelDB3Store{} },
	} {
		t.Run(name, func(t *testing.T) {
			runTwoFilerRaces(t, func(t *testing.T) filer.FilerStore {
				store := open()
				require.NoError(t, store.Initialize(testConfig{"dir": t.TempDir()}, ""))
				t.Cleanup(store.Shutdown)
				return store
			}, true)
		})
	}
}

// A file's names share a record in its bucket, so no name of it can be in
// another bucket.
func TestHardLinksStayInTheirBucket(t *testing.T) {
	swapNotificationQueue(t, &captureQueue{})
	f := newRenameTestFiler(t, newLevelDB3Store(t))
	f.DirBucketsPath = "/buckets"
	filer.CountLinksForTesting(f)
	fs := &FilerServer{filer: f, option: &FilerOption{}, entryLockTable: util.NewLockTable[util.FullPath]()}
	h := &racingFilers{t: t, a: fs, b: fs, deleted: map[string]bool{}}
	ctx := context.Background()
	const chunk = "3,01637037d6"
	here := &raceRound{h: h, dir: "/buckets/here"}
	there := &raceRound{h: h, dir: "/buckets/there"}
	require.NoError(t, here.create(ctx, h.a, &filer_pb.CreateEntryRequest{
		Entry: &filer_pb.Entry{Name: "x", Attributes: raceFileAttributes(), Chunks: raceChunk(chunk)},
	}))
	require.NoError(t, here.link(ctx, h.a, "x", "y"))
	x, err := here.lookup(h.a, "x")
	require.NoError(t, err)

	err = there.addName(ctx, h.a, x, "z")
	require.Equal(t, codes.PermissionDenied, status.Code(err), "%v", err)
	x.Name = "z"
	err = there.create(ctx, h.a, &filer_pb.CreateEntryRequest{Entry: x, OExcl: true, RequireNoTtl: true})
	require.Equal(t, codes.PermissionDenied, status.Code(err), "%v", err)

	require.NoError(t, there.create(ctx, h.a, &filer_pb.CreateEntryRequest{
		Entry: &filer_pb.Entry{Name: "z", Attributes: raceFileAttributes()},
	}))
	_, err = h.a.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{Directory: there.dir, Entry: x, IsFromOtherCluster: true})
	require.Equal(t, codes.PermissionDenied, status.Code(err), "%v", err)

	y, err := here.lookup(h.a, "y")
	require.NoError(t, err)
	require.Equal(t, x.HardLinkId, y.HardLinkId)
	require.Equal(t, int32(2), y.HardLinkCounter)

	_, err = h.a.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{
		OldDirectory: here.dir, OldName: "x", NewDirectory: here.dir + "/sub", NewName: "x",
	})
	require.NoError(t, err)
	require.NoError(t, here.unlink(ctx, h.a, "y"))
	h.drainDeletions()
	require.Empty(t, h.deleted)
	here.dir += "/sub"
	require.NoError(t, here.unlink(ctx, h.a, "x"))
	h.drainDeletions()
	require.Equal(t, map[string]bool{chunk: true}, h.deleted)
	_, err = f.Store.KvGet(filer.WithKvPath(ctx, here.path("x")), x.HardLinkId)
	require.ErrorIs(t, err, filer.ErrKvNotFound)
}

// An empty bucket that a folder is renamed to keeps its database, which the
// rename writes to.
func TestRenameFolderOverEmptyBucket(t *testing.T) {
	swapNotificationQueue(t, &captureQueue{})
	f := newRenameTestFiler(t, newLevelDB3Store(t))
	f.DirBucketsPath = "/buckets"
	// there is no master to delete a collection of the bucket alone
	require.NoError(t, f.FilerConf.AddLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/other", Collection: "test_gold"}))
	fs := &FilerServer{filer: f, option: &FilerOption{}, entryLockTable: util.NewLockTable[util.FullPath]()}
	ctx := context.Background()
	create := func(dir, name string, mode os.FileMode) {
		attributes := raceFileAttributes()
		attributes.FileMode = uint32(mode)
		_, err := fs.CreateEntry(ctx, &filer_pb.CreateEntryRequest{Directory: dir, Entry: &filer_pb.Entry{
			Name: name, IsDirectory: mode.IsDir(), Attributes: attributes,
		}})
		require.NoError(t, err)
	}
	create("/buckets", "gold", os.ModeDir|0755)
	create("/buckets/gold", "old", 0644)
	_, err := fs.DeleteEntry(ctx, &filer_pb.DeleteEntryRequest{Directory: "/buckets/gold", Name: "old"})
	require.NoError(t, err)
	create("/plain/sub", "file", 0644)

	_, err = fs.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{
		OldDirectory: "/", OldName: "plain", NewDirectory: "/buckets", NewName: "gold",
	})
	require.NoError(t, err)
	_, err = f.FindEntry(ctx, "/buckets/gold/sub/file")
	require.NoError(t, err)
	_, err = f.FindEntry(ctx, "/plain")
	require.ErrorIs(t, err, filer_pb.ErrNotFound)
}
