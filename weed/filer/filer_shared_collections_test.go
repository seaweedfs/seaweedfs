package filer

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func makeBucket(t *testing.T, f *Filer, name string, crtime time.Time) {
	t.Helper()
	require.NoError(t, f.CreateEntry(context.Background(), &Entry{
		FullPath: util.NewFullPath(f.DirBucketsPath, name),
		Attr:     Attr{Mode: os.ModeDir | 0755, Crtime: crtime, Mtime: crtime},
	}, nil, true, false, nil, false, 255))
}

// droppedWithBucket deletes the bucket and returns the collection that the
// master was asked to delete; the delete waits for the master's answer.
func droppedWithBucket(t *testing.T, f *Filer, master *collectionDeleteMaster, name string) string {
	t.Helper()
	require.NoError(t, f.DeleteEntryMetaAndData(context.Background(), util.NewFullPath(f.DirBucketsPath, name), true, false, true, false, nil, time.Time{}))
	select {
	case call := <-master.calls:
		return call.name
	default:
		return ""
	}
}

func TestDeleteBucketAndACollectionThatWasThereFirst(t *testing.T) {
	restored := time.Now().Add(-24 * time.Hour)
	for _, tc := range []struct {
		name        string
		filerGroup  string
		crtime      time.Time
		collections []string
		listErr     error
		want        string
	}{
		{name: "new collection", collections: []string{"", "other"}, want: "team"},
		{name: "collection of others", collections: []string{"team"}},
		{name: "master does not answer", listErr: errors.New("no")},
		{name: "restored bucket", crtime: restored, collections: []string{"team"}, want: "team"},
		{name: "filer group", filerGroup: "g", collections: []string{"g_team"}},
		{name: "filer group, other collection", filerGroup: "g", collections: []string{"team"}, want: "g_team"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, store, master := newFilerWithFakeMaster(t)
			f.MasterClient.FilerGroup = tc.filerGroup
			master.collections, master.listErr = tc.collections, tc.listErr
			if tc.crtime.IsZero() {
				tc.crtime = time.Now()
			}
			makeBucket(t, f, "team", tc.crtime)
			require.NotNil(t, store.getEntry("/buckets/team"))
			require.Equal(t, tc.want, droppedWithBucket(t, f, master, "team"))
			if tc.want != "" {
				return
			}
			// it is still marked for the next bucket of that name
			master.collections, master.listErr = nil, nil
			makeBucket(t, f, "team", time.Now())
			require.Empty(t, droppedWithBucket(t, f, master, "team"))
		})
	}
}

// Buckets that share a collection by a rule do not take it for that of others.
func TestBucketsOfOneCollectionDoNotMarkIt(t *testing.T) {
	f, store, master := newFilerWithFakeMaster(t)
	for _, bucket := range []string{"photos-a", "photos-b"} {
		f.FilerConf.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/" + bucket + "/", Collection: "custom"})
	}
	makeBucket(t, f, "photos-a", time.Now())
	master.collections = []string{"custom"}
	makeBucket(t, f, "photos-b", time.Now())
	require.Nil(t, store.getEntry(string(sharedCollectionMark("custom"))))
}

func TestDeleteBucketKeepsACollectionThatClientsName(t *testing.T) {
	for _, tc := range []struct {
		name, path, collection, want string
	}{
		{"outside of buckets", "/share/plan.txt", "team", ""},
		{"another bucket", "/buckets/other/plan.txt", "team", ""},
		{"its own bucket", "/buckets/team/plan.txt", "team", "team"},
		{"no name", "/share/plan.txt", "", "team"},
		{"another collection", "/share/plan.txt", "a/b", "team"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, _, master := newFilerWithFakeMaster(t)
			makeBucket(t, f, "team", time.Now())
			require.NoError(t, f.NoteNamedCollection(context.Background(), util.FullPath(tc.path), tc.collection))
			require.Equal(t, tc.want, droppedWithBucket(t, f, master, "team"))
		})
	}
}

func TestNoteNamedCollectionInTheCollectionOfARule(t *testing.T) {
	f, _, master := newFilerWithFakeMaster(t)
	f.FilerConf.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/team/", Collection: "custom"})
	makeBucket(t, f, "team", time.Now())
	require.NoError(t, f.NoteNamedCollection(context.Background(), "/buckets/team/a", "custom"))
	require.Equal(t, "custom", droppedWithBucket(t, f, master, "team"))
}

// The name of a bucket says nothing if a rule sends its data elsewhere.
func TestWriteToTheCollectionOfAnotherBucket(t *testing.T) {
	f, _, master := newFilerWithFakeMaster(t)
	f.FilerConf.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/team/", Collection: "custom"})
	f.FilerConf.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/other/", Collection: "team"})
	makeBucket(t, f, "team", time.Now())
	makeBucket(t, f, "other", time.Now())
	require.NoError(t, f.NoteNamedCollection(context.Background(), "/buckets/team/a", "team"))
	require.Empty(t, droppedWithBucket(t, f, master, "other"))
}

func TestCollectionNamedWhileItsBucketIsDeleted(t *testing.T) {
	f, store, master := newFilerWithFakeMaster(t)
	makeBucket(t, f, "team", time.Now())
	store.onDeleteEntry = func(p util.FullPath) {
		if p == "/buckets/team" {
			// straight into the store, as another filer does
			require.NoError(t, store.InsertEntry(context.Background(), &Entry{FullPath: sharedCollectionMark("team")}))
		}
	}
	require.Empty(t, droppedWithBucket(t, f, master, "team"))
}

func TestMarkWaitsForTheDropOfItsCollection(t *testing.T) {
	f, _, master := newFilerWithFakeMaster(t)
	f.directoryCreateLock = util.NewLockTable[util.FullPath]()
	makeBucket(t, f, "team", time.Now())
	mark, free := sharedCollectionMark("team"), true
	master.onDelete = func() {
		_, free = f.directoryCreateLock.TryAcquireLock("test", mark, util.ExclusiveLock)
	}
	require.Equal(t, "team", droppedWithBucket(t, f, master, "team"))
	require.False(t, free, "a mark can be made while the master deletes the collection")
	require.NoError(t, f.NoteNamedCollection(context.Background(), "/share/a", "team"))
}

// Without the mark, the bucket would take the collection along later.
func TestBucketIsNotMadeIfTheUsersOfItsCollectionAreUnknown(t *testing.T) {
	f, store, master := newFilerWithFakeMaster(t)
	master.collections = []string{"team"}
	bucket := &Entry{FullPath: "/buckets/team", Attr: Attr{Mode: os.ModeDir | 0755}}
	store.listErr = errors.New("no")
	require.ErrorIs(t, f.CreateEntry(context.Background(), bucket, nil, true, false, nil, false, 255), store.listErr)
	require.Nil(t, store.getEntry("/buckets/team"))
	store.listErr = nil
	makeBucket(t, f, "team", time.Now())
	require.Empty(t, droppedWithBucket(t, f, master, "team"))
}

// A mark that an operator removed comes back with the next write.
func TestSharedCollectionMarkIsMadeAgain(t *testing.T) {
	f, store, _ := newFilerWithFakeMaster(t)
	note := func() { require.NoError(t, f.NoteNamedCollection(context.Background(), "/share/a", "team")) }
	mark := sharedCollectionMark("team")
	note()
	require.NotNil(t, store.getEntry(string(mark)))
	require.NoError(t, f.DeleteEntryMetaAndData(context.Background(), mark, false, false, true, false, nil, time.Time{}))
	require.Nil(t, store.getEntry(string(mark)))
	note()
	require.NotNil(t, store.getEntry(string(mark)))
}

func TestSharedCollectionMarkRemovedWhileItIsMade(t *testing.T) {
	f, store, _ := newFilerWithFakeMaster(t)
	note := func() { require.NoError(t, f.NoteNamedCollection(context.Background(), "/share/a", "team")) }
	mark := sharedCollectionMark("team")
	store.onInsertEntry = func(p util.FullPath) {
		if p == mark {
			require.NoError(t, f.DeleteEntryMetaAndData(context.Background(), mark, false, false, true, false, nil, time.Time{}))
		}
	}
	note()
	require.Nil(t, store.getEntry(string(mark)))
	store.onInsertEntry = nil
	note()
	require.NotNil(t, store.getEntry(string(mark)))
}
