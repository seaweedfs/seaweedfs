package filer

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// Another filer on the same store holds other path locks, so it can write an
// entry into a folder between the listing that lets the folder's delete go on
// and the removal of the folder. These tests act for it right after the
// removal, when the delete is about to list the folder again.

// listedStore is hookedStore counting how often each folder is listed. A
// listing past the first can be made to fail, and a lookup of racedFolder past
// the first that finds it after such a listing.
type listedStore struct {
	*hookedStore
	listings  map[util.FullPath]int
	relistErr error
	refound   int
	refindErr error
}

func (s *listedStore) ListDirectoryPrefixedEntries(ctx context.Context, dirPath util.FullPath, startFileName string, includeStartFile bool, limit int64, prefix string, eachEntryFunc ListEachEntryFunc) (string, error) {
	s.listings[dirPath]++
	if s.listings[dirPath] > 1 && s.relistErr != nil {
		return "", s.relistErr
	}
	return s.hookedStore.ListDirectoryPrefixedEntries(ctx, dirPath, startFileName, includeStartFile, limit, prefix, eachEntryFunc)
}

func (s *listedStore) FindEntry(ctx context.Context, p util.FullPath) (*Entry, error) {
	entry, err := s.hookedStore.FindEntry(ctx, p)
	if err == nil && p == racedFolder && s.listings[p] > 1 {
		if s.refound++; s.refound > 1 && s.refindErr != nil {
			return nil, s.refindErr
		}
	}
	return entry, err
}

// listedBucketStore drops a deleted bucket whole, as wholeBucketStore does.
type listedBucketStore struct{ *listedStore }

func (s *listedBucketStore) OnBucketCreation(string)  {}
func (s *listedBucketStore) OnBucketDeletion(string)  {}
func (s *listedBucketStore) CanDropWholeBucket() bool { return true }

const racedFolder = util.FullPath("/data/ckpt/run")

// newFilerOnListedStore builds a filer on a store holding racedFolder, private
// to one user.
func newFilerOnListedStore(t *testing.T) (*Filer, *listedStore) {
	t.Helper()
	f, stub := newTestFilerWithStubStore(t)
	store := &listedStore{hookedStore: &hookedStore{stubFilerStore: stub}, listings: map[util.FullPath]int{}}
	f.Store = NewFilerStoreWrapper(store)
	for _, dir := range []util.FullPath{"/data", "/data/ckpt", racedFolder} {
		require.NoError(t, stub.InsertEntry(context.Background(), &Entry{
			FullPath: dir,
			Attr:     Attr{Mode: os.ModeDir | 0700, Uid: 1001, Inode: 110},
		}))
	}
	return f, store
}

func (s *listedStore) put(t *testing.T, entry *Entry) {
	t.Helper()
	require.NoError(t, s.stubFilerStore.InsertEntry(context.Background(), entry))
}

func deleteRacedFolder(ctx context.Context, f *Filer, isRecursive bool) error {
	return f.DeleteEntryMetaAndData(ctx, racedFolder, isRecursive, false, true, false, nil, time.Time{})
}

func TestFolderDeletePutsTheFolderBackAfterItsCallerHungUp(t *testing.T) {
	f, store := newFilerOnListedStore(t)
	ctx, hangUp := context.WithCancel(context.Background())
	defer hangUp()
	store.onDeleteEntry = func(util.FullPath) {
		hangUp()
		store.put(t, &Entry{FullPath: racedFolder.Child("x"), Attr: Attr{Mode: 0644}})
	}

	err := deleteRacedFolder(ctx, f, false)

	require.ErrorIs(t, err, ErrNonEmptyFolder)
	require.Equal(t, MsgFailDelNonEmptyFolder+": "+string(racedFolder), err.Error())
	folder := store.getEntry(string(racedFolder))
	require.NotNil(t, folder, "the folder of x is gone")
	require.Equal(t, os.ModeDir|0700, folder.Mode)
	require.Equal(t, uint32(1001), folder.Uid)
	require.Equal(t, uint64(110), folder.Inode)
}

// The other filer created its entry after the removal: it found no folder and
// made one. That folder stays, and the delete is refused all the same.
func TestFolderDeleteKeepsTheFolderItsWriterMadeAgain(t *testing.T) {
	f, store := newFilerOnListedStore(t)
	store.onDeleteEntry = func(util.FullPath) {
		entry := &Entry{FullPath: racedFolder.Child("x"), Attr: Attr{Mode: 0640, Uid: 2002}}
		require.NoError(t, f.CreateEntry(context.Background(), entry, nil, false, false, nil, false, f.MaxFilenameLength))
	}

	require.ErrorIs(t, deleteRacedFolder(context.Background(), f, false), ErrNonEmptyFolder)

	folder := store.getEntry(string(racedFolder))
	require.NotNil(t, folder, "the folder of x is gone")
	require.Equal(t, uint32(2002), folder.Uid)
	require.NotEqual(t, uint64(110), folder.Inode)
}

func TestFolderDeleteStandsWhenTheFolderCannotBeListedAgain(t *testing.T) {
	f, store := newFilerOnListedStore(t)
	store.relistErr = errors.New("store unavailable")

	require.NoError(t, deleteRacedFolder(context.Background(), f, false))

	require.Equal(t, 2, store.listings[racedFolder])
	require.Nil(t, store.getEntry(string(racedFolder)))
}

func TestFolderDeleteFailsWhenTheFolderCannotBePutBack(t *testing.T) {
	f, store := newFilerOnListedStore(t)
	store.onDeleteEntry = func(util.FullPath) {
		store.put(t, &Entry{FullPath: racedFolder.Child("x"), Attr: Attr{Mode: 0644}})
		store.insertErr = errors.New("store unavailable")
	}

	err := deleteRacedFolder(context.Background(), f, false)

	require.ErrorContains(t, err, "put back folder "+string(racedFolder))
	require.ErrorContains(t, err, "store unavailable")
	require.NotErrorIs(t, err, ErrNonEmptyFolder)
}

// A listing leaves expired entries out, so a folder of nothing else is empty.
// A full page of them can have an entry behind it.
func TestFolderDeleteLooksBehindExpiredEntries(t *testing.T) {
	for _, tc := range []struct {
		name     string
		expired  int
		live     bool
		listings int
	}{
		{"an expired entry", 1, false, 2},
		{"a page of expired entries", PaginationSize, false, 3},
		{"an entry behind a page of expired ones", PaginationSize, true, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, store := newFilerOnListedStore(t)
			store.onDeleteEntry = func(util.FullPath) {
				// not UTF-8, so Name() is not the name to list on from
				for i := range tc.expired {
					store.put(t, &Entry{FullPath: racedFolder.Child(fmt.Sprintf("\xff%04d", i)), Attr: Attr{Mode: 0644, TtlSec: 60, Crtime: time.Now().Add(-time.Hour)}})
				}
				if tc.live {
					store.put(t, &Entry{FullPath: racedFolder.Child("\xffx"), Attr: Attr{Mode: 0644}})
				}
			}

			done := make(chan error, 1)
			go func() { done <- deleteRacedFolder(context.Background(), f, false) }()
			var err error
			select {
			case err = <-done:
			case <-time.After(10 * time.Second):
				t.Fatal("the delete lists the same page again")
			}

			require.Equal(t, tc.listings, store.listings[racedFolder])
			if tc.live {
				require.ErrorIs(t, err, ErrNonEmptyFolder)
				require.NotNil(t, store.getEntry(string(racedFolder)), "the folder of the live entry is gone")
			} else {
				require.NoError(t, err)
				require.Nil(t, store.getEntry(string(racedFolder)))
			}
		})
	}
}

// A folder can have chunks of its own. A refused delete frees them if the
// folder has been made again without them, and not while a folder that was put
// back reads them.
func TestRefusedFolderDeleteFreesTheChunksOfAFolderMadeAgain(t *testing.T) {
	const marker = "3,01637037d6"
	for _, tc := range []struct {
		name         string
		madeAgain    bool // by the writer of the entry
		putBack      bool // by another delete of the folder
		deleteChunks bool
		fsync        bool
		freed        map[string]bool
	}{
		{"made again by the writer", true, false, true, false, map[string]bool{marker: true}},
		{"made again by the writer, under an fsync rule", true, false, true, true, map[string]bool{marker: true}},
		{"made again by the writer, data to be kept", true, false, false, false, map[string]bool{}},
		{"put back by another delete", false, true, true, false, map[string]bool{}},
		{"put back by this delete", false, false, true, false, map[string]bool{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, store := newFilerOnListedStore(t)
			if tc.fsync {
				require.NoError(t, f.FilerConf.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: string(racedFolder), Fsync: proto.Bool(true)}))
			}
			folder := store.getEntry(string(racedFolder)).ShallowClone()
			folder.Chunks = []*filer_pb.FileChunk{{FileId: marker, Size: 4}}
			store.put(t, folder)
			store.onDeleteEntry = func(util.FullPath) {
				store.put(t, &Entry{FullPath: racedFolder.Child("x"), Attr: Attr{Mode: 0644}})
				if tc.madeAgain {
					store.put(t, &Entry{FullPath: racedFolder, Attr: folder.Attr})
				}
				if tc.putBack {
					store.put(t, folder)
				}
			}

			err := f.DeleteEntryMetaAndData(context.Background(), racedFolder, false, false, tc.deleteChunks, false, nil, time.Time{})

			require.ErrorIs(t, err, ErrNonEmptyFolder)
			require.Equal(t, tc.freed, pendingDeletionIds(f))
			require.Equal(t, tc.fsync, len(f.fsyncDeletionIds([]string{marker})) == 1)
			require.Equal(t, tc.madeAgain, len(store.getEntry(string(racedFolder)).GetChunks()) == 0)
		})
	}
}

// The chunks stay too where a rule keeps them, and where nothing tells whether
// the folder that was made again still holds them.
func TestRefusedFolderDeleteLeavesChunksItMayNotFree(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setUp func(t *testing.T, f *Filer, store *listedStore)
	}{
		{"a rule keeps chunks", func(t *testing.T, f *Filer, _ *listedStore) {
			require.NoError(t, f.FilerConf.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/data", DisableChunkDeletion: true}))
		}},
		{"the folder cannot be read", func(_ *testing.T, _ *Filer, store *listedStore) {
			store.refindErr = errors.New("store unavailable")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, store := newFilerOnListedStore(t)
			tc.setUp(t, f, store)
			folder := store.getEntry(string(racedFolder)).ShallowClone()
			folder.Chunks = []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 4}}
			store.put(t, folder)
			store.onDeleteEntry = func(util.FullPath) {
				store.put(t, &Entry{FullPath: racedFolder.Child("x"), Attr: Attr{Mode: 0644}})
				store.put(t, &Entry{FullPath: racedFolder, Attr: folder.Attr})
			}

			require.ErrorIs(t, deleteRacedFolder(context.Background(), f, false), ErrNonEmptyFolder)

			require.Empty(t, pendingDeletionIds(f))
		})
	}
}

// An append can have made the folder again with the deleted one's chunks behind
// a manifest. Those stay, and one the stored folder does not reach is freed.
func TestRefusedFolderDeleteKeepsTheChunksBehindAManifest(t *testing.T) {
	const listed, dropped = "3,01637037d6", "4,02637037d6"
	manifest, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: []*filer_pb.FileChunk{{FileId: listed, Size: 4}}})
	require.NoError(t, err)
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(manifest)
	}))
	t.Cleanup(volume.Close)
	f, store := newFilerWithMaster(t, &lookupOnlyMaster{volumeUrl: strings.TrimPrefix(volume.URL, "http://")})
	put := func(entry *Entry) { require.NoError(t, store.InsertEntry(context.Background(), entry)) }
	folderOf := func(chunks ...*filer_pb.FileChunk) *Entry {
		return &Entry{FullPath: racedFolder, Attr: Attr{Mode: os.ModeDir | 0700, Inode: 110}, Chunks: chunks}
	}
	put(folderOf(&filer_pb.FileChunk{FileId: listed, Size: 4}, &filer_pb.FileChunk{FileId: dropped, Offset: 4, Size: 4}))
	store.onDeleteEntry = func(util.FullPath) {
		put(&Entry{FullPath: racedFolder.Child("x"), Attr: Attr{Mode: 0644}})
		put(folderOf(&filer_pb.FileChunk{FileId: "5,03637037d6", Size: 4, IsChunkManifest: true}))
	}

	require.ErrorIs(t, deleteRacedFolder(context.Background(), f, false), ErrNonEmptyFolder)

	require.Equal(t, map[string]bool{dropped: true}, pendingDeletionIds(f))
}

// Only a delete that depends on the folder being empty looks again, and not
// inside a caller's transaction, which shows it nothing new.
func TestFolderIsListedAgainOnlyAfterADeleteOfAnEmptyFolder(t *testing.T) {
	for _, tc := range []struct {
		name        string
		isRecursive bool
		begin       bool
		listings    int
	}{
		{"delete of an empty folder", false, false, 2},
		{"recursive delete", true, false, 1},
		{"delete in a transaction", false, true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, store := newFilerOnListedStore(t)
			ctx := context.Background()
			if tc.begin {
				var err error
				ctx, err = f.BeginTransaction(ctx)
				require.NoError(t, err)
			}

			require.NoError(t, deleteRacedFolder(ctx, f, tc.isRecursive))

			require.Equal(t, tc.listings, store.listings[racedFolder])
			require.Nil(t, store.getEntry(string(racedFolder)))
		})
	}
}

// The cleanup of folders a listing found nothing but expired entries in stops
// at a folder written to meanwhile.
func TestDeleteEmptyParentDirectoriesPutsBackAFolderWrittenTo(t *testing.T) {
	f, store := newFilerOnListedStore(t)
	store.onDeleteEntry = func(deleted util.FullPath) {
		require.Equal(t, racedFolder, deleted)
		store.put(t, &Entry{FullPath: racedFolder.Child("x"), Attr: Attr{Mode: 0644}})
	}

	f.DeleteEmptyParentDirectories(context.Background(), racedFolder, "/")

	require.NotNil(t, store.getEntry(string(racedFolder)), "the folder of x is gone")
	require.NotNil(t, store.getEntry("/data/ckpt"))
}

// The delete of an empty bucket ends with the bucket's collection, and with it
// goes the data of an object written meanwhile, also when its writer has made
// the bucket again.
func TestDeleteKeepsABucketWrittenToAndItsCollection(t *testing.T) {
	for _, madeAgain := range []bool{false, true} {
		t.Run(fmt.Sprintf("bucket made again %v", madeAgain), func(t *testing.T) {
			f, store, master := newFilerWithFakeMaster(t)
			seedBucket(t, store, "/buckets/photos")
			store.onDeleteEntry = func(util.FullPath) {
				entry := &Entry{FullPath: "/buckets/photos/cat.jpg", Attr: Attr{Mode: 0644}}
				require.NoError(t, f.CreateEntry(context.Background(), entry, nil, false, false, nil, !madeAgain, f.MaxFilenameLength))
			}

			err := f.DeleteEntryMetaAndData(context.Background(), "/buckets/photos", false, false, true, false, nil, time.Time{})

			require.ErrorIs(t, err, ErrNonEmptyFolder)
			require.NotNil(t, store.getEntry("/buckets/photos"), "the bucket is gone")
			select {
			case call := <-master.calls:
				t.Errorf("the refused delete deleted collection %q", call.name)
			default:
			}
		})
	}
}

// A store that keeps each bucket apart has dropped what the bucket held, and
// some make the bucket's table again when it is listed.
func TestDeleteDoesNotListABucketTheStoreDroppedWhole(t *testing.T) {
	f, hooked, master := newFilerWithFakeMaster(t)
	store := &listedStore{hookedStore: hooked, listings: map[util.FullPath]int{}}
	f.Store = NewFilerStoreWrapper(&listedBucketStore{store})
	seedBucket(t, hooked, "/buckets/empty")

	require.NoError(t, f.DeleteEntryMetaAndData(context.Background(), "/buckets/empty", false, false, true, false, nil, time.Time{}))

	require.Equal(t, 1, store.listings["/buckets/empty"])
	require.Nil(t, store.getEntry("/buckets/empty"))
	select {
	case call := <-master.calls:
		require.Equal(t, "empty", call.name)
	case <-time.After(20 * time.Second):
		t.Fatal("CollectionDelete never reached the master")
	}
}
