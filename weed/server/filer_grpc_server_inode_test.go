package weed_server

import (
	"context"
	"errors"
	"fmt"
	"path"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/leveldb2"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

type indexingFiler struct {
	t      *testing.T
	fs     *FilerServer
	events *captureQueue
}

func newIndexingFiler(t *testing.T, store filer.FilerStore) *indexingFiler {
	events := &captureQueue{}
	swapNotificationQueue(t, events)
	h := newIndexingPeer(t, store)
	h.events = events
	return h
}

func newIndexingPeer(t *testing.T, store filer.FilerStore) *indexingFiler {
	f := newRenameTestFiler(t, store)
	f.DirBucketsPath = "/buckets"
	filer.CountLinksForTesting(f)
	return &indexingFiler{t: t, fs: &FilerServer{filer: f, option: &FilerOption{}, entryLockTable: util.NewLockTable[util.FullPath]()}}
}

func (h *indexingFiler) create(p string, inode uint64, indexed bool) {
	h.t.Helper()
	dir, name := path.Split(p)
	attributes := raceFileAttributes()
	attributes.Inode, attributes.Indexed = inode, indexed
	resp, err := h.fs.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{Directory: path.Clean(dir), Entry: &filer_pb.Entry{Name: name, Attributes: attributes}})
	require.NoError(h.t, err)
	require.Empty(h.t, resp.Error)
}

func (h *indexingFiler) mkdir(p string, inode uint64) {
	h.t.Helper()
	dir, name := path.Split(p)
	_, err := h.fs.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{Directory: path.Clean(dir), Entry: &filer_pb.Entry{
		Name: name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(0o755) | 1<<31, Inode: inode, Indexed: true},
	}})
	require.NoError(h.t, err)
}

func (h *indexingFiler) index(p string, inode uint64) {
	h.t.Helper()
	dir, name := path.Split(p)
	_, err := h.fs.IndexInodes(context.Background(), &filer_pb.IndexInodesRequest{Items: []*filer_pb.IndexInodesRequest_Item{{Directory: path.Clean(dir), Name: name, Inode: inode}}})
	require.NoError(h.t, err)
}

// indexFromRoot indexes the file the way a mount of all buckets does.
func (h *indexingFiler) indexFromRoot(p string, inode uint64) {
	h.t.Helper()
	dir, name := path.Split(p)
	_, err := h.fs.IndexInodes(context.Background(), &filer_pb.IndexInodesRequest{FromRoot: true, Items: []*filer_pb.IndexInodesRequest_Item{{Directory: path.Clean(dir), Name: name, Inode: inode}}})
	require.NoError(h.t, err)
}

func (h *indexingFiler) rename(from, to string) {
	h.t.Helper()
	oldDir, oldName := path.Split(from)
	newDir, newName := path.Split(to)
	_, err := h.fs.AtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{
		OldDirectory: path.Clean(oldDir), OldName: oldName, NewDirectory: path.Clean(newDir), NewName: newName,
	})
	require.NoError(h.t, err)
}

func (h *indexingFiler) remove(p string) {
	h.t.Helper()
	dir, name := path.Split(p)
	resp, err := h.fs.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: path.Clean(dir), Name: name, IsRecursive: true, IsDeleteData: true})
	require.NoError(h.t, err)
	require.Empty(h.t, resp.Error)
}

func (h *indexingFiler) entry(p string) *filer_pb.Entry {
	h.t.Helper()
	entry, err := h.fs.filer.FindEntry(context.Background(), util.FullPath(p))
	require.NoError(h.t, err)
	return proto.Clone(entry.ToProtoEntry()).(*filer_pb.Entry)
}

// find returns the path of inode below dir, or "" if the filer does not know it.
func (h *indexingFiler) find(inode uint64, dir string) string {
	h.t.Helper()
	resp, err := h.fs.LookupInode(context.Background(), &filer_pb.LookupInodeRequest{Inode: inode, Under: dir})
	if status.Code(err) == codes.NotFound {
		return ""
	}
	require.NoError(h.t, err)
	require.Equal(h.t, inode, resp.Entry.Attributes.Inode)
	return path.Join(resp.Directory, resp.Entry.Name)
}

// hasRow reports whether a row of inode is kept next to the entries of dir.
func (h *indexingFiler) hasRow(inode uint64, dir string) bool {
	h.t.Helper()
	_, err := h.fs.filer.Store.KvGet(filer.WithKvPath(context.Background(), util.FullPath(dir+"/")), filer.InodeRowKey(inode))
	if err != nil {
		require.ErrorIs(h.t, err, filer.ErrKvNotFound)
	}
	return err == nil
}

func newLevelDB2Store(t *testing.T) filer.FilerStore {
	t.Helper()
	store := &leveldb.LevelDB2Store{}
	require.NoError(t, store.Initialize(testConfig{"dir": t.TempDir()}, ""))
	t.Cleanup(store.Shutdown)
	return store
}

func TestInodeIndex(t *testing.T) {
	for name, newStore := range map[string]func(t *testing.T) filer.FilerStore{
		"map":      func(t *testing.T) filer.FilerStore { return newMapStore(t) },
		"leveldb2": newLevelDB2Store,
		"leveldb3": newLevelDB3Store,
	} {
		t.Run(name, func(t *testing.T) { testInodeIndex(t, newStore(t)) })
	}
}

func testInodeIndex(t *testing.T, store filer.FilerStore) {
	const b = "/buckets/photos"
	for _, tc := range []struct {
		name string
		run  func(t *testing.T, h *indexingFiler)
	}{
		{"created", func(t *testing.T, h *indexingFiler) {
			h.create(b+"/d/x", 101, true)
			h.create(b+"/d/plain", 102, false)
			h.create("/outside/x", 103, true)
			require.Equal(t, b+"/d/x", h.find(101, b))
			require.Equal(t, b+"/d/x", h.find(101, b+"/d"))
			require.Equal(t, "/outside/x", h.find(103, "/outside"))
			require.Equal(t, "/outside/x", h.find(103, "/"))
			require.Empty(t, h.find(101, b+"/other"))
			require.Empty(t, h.find(101, "/buckets/photos2"))
			require.Empty(t, h.find(102, b))
			require.Empty(t, h.find(103, b))
			h.remove(b + "/d/x")
			require.Empty(t, h.find(101, b))
			require.False(t, h.hasRow(101, b))
		}},
		{"renamed", func(t *testing.T, h *indexingFiler) {
			h.mkdir(b+"/r", 201)
			h.mkdir(b+"/r/sub", 202)
			h.create(b+"/r/sub/x", 203, true)
			h.rename(b+"/r/sub/x", b+"/r/sub/y")
			require.Equal(t, b+"/r/sub/y", h.find(203, b))
			h.rename(b+"/r", b+"/moved")
			require.Equal(t, b+"/moved", h.find(201, b))
			require.Equal(t, b+"/moved/sub", h.find(202, b))
			require.Equal(t, b+"/moved/sub/y", h.find(203, b))
			h.remove(b + "/moved")
			for _, inode := range []uint64{201, 202, 203} {
				require.False(t, h.hasRow(inode, b), "row of %d", inode)
			}
		}},
		{"replaced", func(t *testing.T, h *indexingFiler) {
			h.create(b+"/file", 301, true)
			h.create(b+"/.file.tmp", 302, true)
			h.rename(b+"/.file.tmp", b+"/file")
			require.Equal(t, b+"/file", h.find(302, b))
			require.Empty(t, h.find(301, b))
			require.False(t, h.hasRow(301, b))

			h.remove(b + "/file")
			h.create(b+"/file", 303, false)
			require.Empty(t, h.find(302, b))
		}},
		{"existing", func(t *testing.T, h *indexingFiler) {
			h.create(b+"/old", 401, false)
			before := h.entry(b + "/old")
			h.index(b+"/old", 400) // another file's number
			require.Empty(t, h.find(401, b))
			h.index(b+"/gone", 401)
			h.index(b+"/old", 401)
			require.Equal(t, b+"/old", h.find(401, b))
			after := h.entry(b + "/old")
			require.True(t, after.Attributes.Indexed)
			require.Equal(t, before.Attributes.Mtime, after.Attributes.Mtime)
			require.Equal(t, before.Attributes.Ctime, after.Attributes.Ctime)
			require.Equal(t, before.Attributes.CtimeNs, after.Attributes.CtimeNs)

			// a mount that read the file before still gets its change in, and the flag stays
			changed := proto.Clone(before).(*filer_pb.Entry)
			changed.Attributes.Mtime = time.Now().Unix()
			require.NotEqual(t, before.CommitTsNs, after.CommitTsNs)
			_, err := h.fs.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{Directory: b, Entry: changed, Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: before}}}})
			require.NoError(t, err)
			require.True(t, h.entry(b+"/old").Attributes.Indexed)
			require.Equal(t, b+"/old", h.find(401, b))
		}},
		{"linked", func(t *testing.T, h *indexingFiler) {
			h.create(b+"/x", 501, true)
			for _, name := range []string{"y", "z"} {
				resp, err := h.fs.LinkEntry(context.Background(), &filer_pb.LinkEntryRequest{OldDirectory: b, OldName: "x", Inode: 501, NewDirectory: b, NewName: name})
				require.NoError(t, err)
				require.Empty(t, resp.Created.Error)
			}
			require.NotEmpty(t, h.find(501, b))
			h.remove(b + "/x")
			require.NotEmpty(t, h.find(501, b))
			h.rename(b+"/y", b+"/d2/y")
			h.remove(b + "/z")
			require.Equal(t, b+"/d2/y", h.find(501, b))
			h.remove(b + "/d2")
			require.Empty(t, h.find(501, b))
			require.False(t, h.hasRow(501, b))
		}},
		{"scanned", func(t *testing.T, h *indexingFiler) {
			h.create(b+"/s/x", 601, true)
			var found []string
			err := h.fs.filer.Store.(*filer.FilerStoreWrapper).ScanEntries(context.Background(), util.FullPath(b+"/s"), func(_ context.Context, entry *filer.Entry) error {
				found = append(found, string(entry.FullPath))
				return nil
			})
			if errors.Is(err, filer.ErrUnsupportedEntryScan) {
				t.Skip(err)
			}
			require.NoError(t, err)
			require.ElementsMatch(t, []string{b + "/s", b + "/s/x"}, found)
		}},
		{"from root", func(t *testing.T, h *indexingFiler) {
			everywhere := func(inode uint64, p string) {
				t.Helper()
				for _, dir := range []string{"/", "/buckets", path.Dir(p)} {
					require.Equal(t, p, h.find(inode, dir), "%d below %s", inode, dir)
				}
			}
			h.mkdir(b, 800)
			h.create(b+"/f/x", 802, true)
			h.indexFromRoot(b+"/f/x", 802)
			require.True(t, h.entry(b+"/f/x").Attributes.IndexedFromRoot)
			everywhere(802, b+"/f/x")
			require.Empty(t, h.find(802, "/buckets/videos"))
			h.index(b+"/f/x", 802) // a mount of the bucket does not undo it
			h.rename(b+"/f/x", b+"/f/y")
			everywhere(802, b+"/f/y")

			resp, err := h.fs.LinkEntry(context.Background(), &filer_pb.LinkEntryRequest{OldDirectory: b + "/f", OldName: "y", Inode: 802, NewDirectory: b, NewName: "z"})
			require.NoError(t, err)
			require.Empty(t, resp.Created.Error)
			h.remove(b + "/f/y")
			everywhere(802, b+"/z")
			h.remove(b + "/z")
			require.Empty(t, h.find(802, "/"))
			require.False(t, h.hasRow(802, "/"))

			h.create(b+"/f/replaced", 803, false)
			h.indexFromRoot(b+"/f/replaced", 803)
			h.create(b+"/f/new", 804, false)
			h.rename(b+"/f/new", b+"/f/replaced")
			require.False(t, h.hasRow(803, "/"))
			h.create(b+"/f/below", 805, false)
			h.indexFromRoot(b+"/f/below", 805)
			h.remove(b + "/f")
			require.False(t, h.hasRow(805, "/"))
		}},
		{"bucket deleted", func(t *testing.T, h *indexingFiler) {
			h.mkdir("/buckets/scratch", 700)
			h.create("/buckets/scratch/x", 701, true)
			h.create("/buckets/kept/x", 703, true)
			h.create("/outside/scratch", 704, true)
			for p, inode := range map[string]uint64{"/buckets/scratch/x": 701, "/buckets/kept/x": 703} {
				h.indexFromRoot(p, inode)
				require.Equal(t, p, h.find(inode, "/buckets"))
			}
			require.Equal(t, "/buckets/scratch/x", h.find(701, "/buckets/scratch"))
			if store := h.fs.filer.Store; store.CanDropWholeBucket() {
				require.NoError(t, store.DeleteFolderChildren(context.Background(), "/buckets/scratch"))
				store.OnBucketDeletion("scratch")
			} else {
				h.fs.filer.DirBucketsPath = "" // no master here to drop the collection
				h.remove("/buckets/scratch")
			}
			h.create("/buckets/scratch/y", 702, true)
			require.Empty(t, h.find(701, "/buckets/scratch"))
			require.False(t, h.hasRow(701, "/buckets/scratch"))
			require.False(t, h.hasRow(701, "/"))
			require.Equal(t, "/buckets/kept/x", h.find(703, "/"))
			require.Equal(t, "/outside/scratch", h.find(704, "/"))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) { tc.run(t, newIndexingFiler(t, store)) })
	}
}

// A file that is gone, or is another one by now, does not keep the rest of its
// batch from being indexed.
func TestIndexInodesOfABatch(t *testing.T) {
	h := newIndexingFiler(t, newLevelDB2Store(t))
	h.mkdir("/d", 1000)
	req := &filer_pb.IndexInodesRequest{Signatures: append(make([]int32, 0, 8), 7)}
	for i := uint64(1); i <= 256; i++ {
		name := fmt.Sprintf("f%d", i)
		if i%10 != 0 {
			h.create("/d/"+name, i+i%7/6*5000, false)
		}
		req.Items = append(req.Items, &filer_pb.IndexInodesRequest_Item{Directory: "/d", Name: name, Inode: i})
	}
	_, err := h.fs.IndexInodes(context.Background(), req)
	require.NoError(t, err)
	for i := uint64(1); i <= 256; i++ {
		want := fmt.Sprintf("/d/f%d", i)
		if i%10 == 0 || i%7 == 6 {
			want = ""
		}
		require.Equal(t, want, h.find(i, "/d"))
	}
}

// A filer with a store of its own learns of a file, and that it is indexed, from
// the events of the filer that wrote it.
func TestInodeIndexOfAPeer(t *testing.T) {
	peer := newIndexingPeer(t, newLevelDB3Store(t))
	h := newIndexingFiler(t, newLevelDB3Store(t))
	replayed := 0
	replay := func() {
		t.Helper()
		events := h.events.snapshot()
		for _, event := range events[replayed:] {
			require.NoError(t, peer.fs.filer.Replay(&filer_pb.SubscribeMetadataResponse{
				Directory: path.Dir(event.key), EventNotification: event.notification, TsNs: time.Now().UnixNano(),
			}))
		}
		replayed = len(events)
	}
	const b = "/buckets/photos"
	h.create(b+"/d/new", 801, true)
	h.create(b+"/d/old", 802, false)
	h.index(b+"/d/old", 802)
	h.indexFromRoot(b+"/d/new", 801)
	replay()
	require.Equal(t, b+"/d/new", peer.find(801, b))
	require.Equal(t, b+"/d/new", peer.find(801, "/"))
	require.Equal(t, b+"/d/old", peer.find(802, b))
	h.rename(b+"/d", b+"/e")
	replay()
	require.Equal(t, b+"/e/new", peer.find(801, b))
	require.Equal(t, b+"/e/new", peer.find(801, "/"))
	require.Equal(t, b+"/e/old", peer.find(802, b))
	peer.fs.filer.Store.OnBucketDeletion("photos") // comes before the replay
	require.False(t, peer.hasRow(801, "/"))
	h.remove(b + "/e")
	replay()
	require.False(t, peer.hasRow(801, b))
	require.False(t, peer.hasRow(801, "/"))
	require.False(t, peer.hasRow(802, b))
}
