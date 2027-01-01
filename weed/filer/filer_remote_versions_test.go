package filer

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const (
	versionedKey    = util.FullPath("/buckets/mybucket/dir/k")
	testVersionId   = "6761c63812bd9b64704acf08a3ba5800"
	testVersionFile = versionedKey + ".versions/v_" + testVersionId
)

func versionEntry(path util.FullPath, versionId string) *Entry {
	entry := &Entry{FullPath: path, Attr: Attr{Mtime: time.Unix(1700000000, 0), Crtime: time.Unix(1700000000, 0), Mode: 0644, FileSize: 11}}
	if versionId != "" {
		entry.Extended = map[string][]byte{s3_constants.ExtVersionIdKey: []byte(versionId)}
	}
	return entry
}

func putVersion(store *stubFilerStore, path util.FullPath, versionId string) {
	dir, _ := path.DirAndName()
	putDirEntry(store, "/buckets/mybucket/dir")
	putDirEntry(store, dir)
	store.mu.Lock()
	defer store.mu.Unlock()
	store.entries[string(path)] = versionEntry(path, versionId)
}

// statHookClient runs onStat during a stat, as the write-back can upload then.
type statHookClient struct {
	countingRemoteClient
	onStat func()
}

func (c *statHookClient) StatFile(loc *remote_pb.RemoteStorageLocation) (*filer_pb.RemoteEntry, error) {
	if c.onStat != nil {
		c.onStat()
	}
	return c.countingRemoteClient.StatFile(loc)
}

// failingFindStore fails the lookup of one path.
type failingFindStore struct {
	*stubFilerStore
	path util.FullPath
}

func (s *failingFindStore) FindEntry(ctx context.Context, p util.FullPath) (*Entry, error) {
	if p == s.path {
		return nil, errors.New("store is down")
	}
	return s.stubFilerStore.FindEntry(ctx, p)
}

// Every version of a key is uploaded to the key, so the remote object there is
// not a null version that nobody has seen yet.
func TestLazyFetchLeavesAnObjectThatIsAVersion(t *testing.T) {
	newFiler := func(t *testing.T) (*Filer, *stubFilerStore, *statHookClient) {
		client := &statHookClient{countingRemoteClient: countingRemoteClient{stubRemoteClient: stubRemoteClient{
			statResult: &filer_pb.RemoteEntry{RemoteMtime: 1700000000, RemoteSize: 11},
		}}}
		f, store := newMountedTestFiler(t, "stub_versions_fetch", client, 0)
		return f, store, client
	}

	for name, tc := range map[string]struct {
		path      util.FullPath
		versionId string
		imported  bool
	}{
		"a version":                           {testVersionFile, testVersionId, false},
		"a null delete marker":                {versionedKey + ".versions/v_null", "null", false},
		"an object below the folder":          {versionedKey + ".versions/x", "", true},
		"an object named as a version":        {testVersionFile, "", true},
		"a version of another key":            {"/buckets/mybucket/dir/k2.versions/v_" + testVersionId, testVersionId, true},
		"a null version named as a generated": {testVersionFile, "null", true},
	} {
		t.Run(name, func(t *testing.T) {
			f, store, client := newFiler(t)
			putVersion(store, tc.path, tc.versionId)
			if name == "a null delete marker" {
				store.entries[string(tc.path)].Extended[s3_constants.ExtDeleteMarkerKey] = []byte("true")
			}
			for _, ctx := range []context.Context{WithoutLookupWrites(context.Background()), context.Background()} {
				entry, err := f.FindEntry(ctx, versionedKey)
				if tc.imported {
					if ctx == context.Background() {
						require.NoError(t, err)
						require.EqualValues(t, 11, entry.FileSize)
					}
					continue
				}
				require.ErrorIs(t, err, filer_pb.ErrNotFound)
				require.Nil(t, store.getEntry(string(versionedKey)))
				require.Zero(t, client.statCalls)
			}
		})
	}

	t.Run("uploaded during the lookup", func(t *testing.T) {
		f, store, client := newFiler(t)
		client.onStat = func() { putVersion(store, testVersionFile, testVersionId) }
		_, err := f.FindEntry(context.Background(), versionedKey)
		require.ErrorIs(t, err, filer_pb.ErrNotFound)
		require.Nil(t, store.getEntry(string(versionedKey)))
	})

	t.Run("the lookup of the versions fails", func(t *testing.T) {
		f, store, _ := newFiler(t)
		f.Store = NewFilerStoreWrapper(&failingFindStore{stubFilerStore: store, path: versionedKey + ".versions"})
		_, err := f.FindEntry(context.Background(), versionedKey)
		require.ErrorContains(t, err, "store is down")
		require.Nil(t, store.getEntry(string(versionedKey)))
	})
}

func TestLazyListingLeavesAnObjectThatIsAVersion(t *testing.T) {
	stub := &stubRemoteClient{listDirFn: func(_ *remote_pb.RemoteStorageLocation, visitFn remote_storage.VisitFunc) error {
		for _, name := range []string{"k", "mounted", "other"} {
			if err := visitFn("/dir", name, false, &filer_pb.RemoteEntry{RemoteMtime: 1800000000, RemoteSize: 22, RemoteETag: "new"}); err != nil {
				return err
			}
		}
		return nil
	}}
	f, store := newMountedTestFiler(t, "stub_versions_list", stub, 300)
	mounted := util.FullPath("/buckets/mybucket/dir/mounted")
	putVersion(store, testVersionFile, testVersionId)
	putVersion(store, mounted+".versions/v_"+testVersionId, testVersionId)
	null := versionEntry(mounted, "")
	null.Remote = &filer_pb.RemoteEntry{RemoteMtime: 1700000000, RemoteSize: 11, RemoteETag: "old"}
	store.entries[string(mounted)] = null

	_, _, err := f.ListDirectoryEntries(context.Background(), "/buckets/mybucket/dir", "", false, 100, "", "", "")
	require.NoError(t, err)
	require.Nil(t, store.getEntry(string(versionedKey)))
	require.Equal(t, "old", store.getEntry(string(mounted)).Remote.RemoteETag, "the null version does not follow another one")
	require.NotNil(t, store.getEntry("/buckets/mybucket/dir/other"))
}

// A child that a failed read of the store left out is in the next listing, not
// only in the one after the cache time.
func TestLazyListingWithAFailedReadIsNotFresh(t *testing.T) {
	const dir = util.FullPath("/buckets/mybucket/dir")
	for name, failing := range map[string]util.FullPath{"of the versions": versionedKey + ".versions", "of the entry": versionedKey} {
		t.Run(name, func(t *testing.T) {
			stub := &stubRemoteClient{listDirFn: func(_ *remote_pb.RemoteStorageLocation, visitFn remote_storage.VisitFunc) error {
				for _, child := range []string{"k", "other"} {
					if err := visitFn("/dir", child, false, &filer_pb.RemoteEntry{RemoteMtime: 1800000000, RemoteSize: 22}); err != nil {
						return err
					}
				}
				return nil
			}}
			f, store := newMountedTestFiler(t, "stub_versions_list_fails", stub, 300)
			putDirEntry(store, string(dir))
			healthy := f.Store
			f.Store = NewFilerStoreWrapper(&failingFindStore{stubFilerStore: store, path: failing})
			f.maybeLazyListFromRemote(context.Background(), dir)
			require.Nil(t, store.getEntry(string(versionedKey)))
			require.NotNil(t, store.getEntry(string(dir.Child("other"))), "the other children are still listed")
			require.NotContains(t, store.getEntry(string(dir)).Extended, xattrRemoteListingSyncedAt)

			f.Store = healthy
			f.maybeLazyListFromRemote(context.Background(), dir)
			require.NotNil(t, store.getEntry(string(versionedKey)))
			require.Contains(t, store.getEntry(string(dir)).Extended, xattrRemoteListingSyncedAt)
		})
	}
}
