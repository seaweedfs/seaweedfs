package s3tables

import (
	"context"
	"encoding/json"
	"net/http"
	"path"
	"strconv"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func retainedUntil(mode string, until time.Time) map[string][]byte {
	return map[string][]byte{
		s3_constants.ExtObjectLockModeKey:     []byte(mode),
		s3_constants.ExtRetentionUntilDateKey: []byte(strconv.FormatInt(until.Unix(), 10)),
	}
}

// putLockedFile writes a file newer than every catalog record, so a delete does
// not keep it as data that was there before.
func putLockedFile(t *testing.T, fs *s3tablestest.MemFiler, dir, name string, lock map[string][]byte) {
	t.Helper()
	crtime := time.Now().Add(time.Hour).Unix()
	require.NoError(t, filer_pb.CreateEntry(context.Background(), fs.Client, &filer_pb.CreateEntryRequest{
		Directory: dir,
		Entry:     &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{Mtime: crtime, Crtime: crtime}, Extended: lock},
	}))
}

// The data is at the table's name or elsewhere, and the delete comes with or
// without a version token: each combination purges in its own place.
func TestDeleteTableKeepsLockedObjects(t *testing.T) {
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	for lockName, lock := range map[string]map[string][]byte{
		"compliance": retainedUntil(s3_constants.RetentionModeCompliance, time.Now().Add(time.Hour)),
		"governance": retainedUntil(s3_constants.RetentionModeGovernance, time.Now().Add(time.Hour)),
		"legal hold": {s3_constants.ExtLegalHoldKey: []byte(s3_constants.LegalHoldOn)},
	} {
		for _, dataDir := range []string{"t2", "t2-data"} {
			for _, token := range []string{"", "tok"} {
				t.Run(lockName+"/"+dataDir+"/token="+token, func(t *testing.T) {
					fs, m := startRenameManager(t)
					meta, err := json.Marshal(tableMetadataInternal{Name: "t2", Namespace: "ns", Format: FormatIceberg,
						CreatedAt: time.Now(), OwnerAccountID: DefaultAccountID, VersionToken: "tok",
						MetadataLocation: renameLocation("ns/" + dataDir + "/metadata/v1.metadata.json")})
					require.NoError(t, err)
					fs.Put(nsPath, dataDir, nil)
					fs.Put(nsPath, "t2", map[string][]byte{ExtendedKeyMetadata: meta})
					fs.Put(path.Join(nsPath, dataDir), "data", nil)
					fs.Put(path.Join(nsPath, dataDir, "data"), "f.parquet.versions", nil)
					versions := path.Join(nsPath, dataDir, "data", "f.parquet.versions")
					putLockedFile(t, fs, versions, "v_1", lock)
					req := &DeleteTableRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "t2", VersionToken: token}

					status, resp := runHandler(t, m, fs.Client, "DeleteTable", req)
					require.Equal(t, http.StatusConflict, status)
					assert.Equal(t, ErrCodeConflict, resp.Type)
					assert.Equal(t, ErrObjectLocked.Error(), resp.Message)
					assert.NotNil(t, fs.Get(versions, "v_1"))
					assert.Equal(t, meta, fs.Get(nsPath, "t2").Extended[ExtendedKeyMetadata])
					assert.NotContains(t, fs.Get(nsPath, "t2").Extended, ExtendedKeyDeleting)

					putLockedFile(t, fs, versions, "v_1", retainedUntil(s3_constants.RetentionModeCompliance, time.Now().Add(-time.Hour)))
					requireOK(t, m, fs, "DeleteTable", req)
					assert.Nil(t, fs.Get(versions, "v_1"))
				})
			}
		}
	}
}

func TestCatalogDeletesKeepLockedObjects(t *testing.T) {
	lock := retainedUntil(s3_constants.RetentionModeCompliance, time.Now().Add(time.Hour))
	nsPath := GetNamespacePath(renameTestBucket, "ns")

	t.Run("table located on an object", func(t *testing.T) {
		fs, m := startRenameManager(t)
		meta, err := json.Marshal(tableMetadataInternal{Name: "t2", Namespace: "ns", Format: FormatLance,
			CreatedAt: time.Now(), OwnerAccountID: DefaultAccountID, MetadataLocation: renameLocation("ns/object")})
		require.NoError(t, err)
		fs.Put(nsPath, "t2", map[string][]byte{ExtendedKeyMetadata: meta})
		putLockedFile(t, fs, nsPath, "object", lock)

		status, resp := runHandler(t, m, fs.Client, "DeleteTable", deleteTableRequest(t, "t2"))
		require.Equal(t, http.StatusConflict, status)
		assert.Equal(t, ErrObjectLocked.Error(), resp.Message)
		assert.NotNil(t, fs.Get(nsPath, "object"))
	})

	t.Run("view", func(t *testing.T) {
		fs, m := startRenameManager(t)
		requireOK(t, m, fs, "CreateView", createViewRequest(t, "v"))
		fs.Put(path.Join(nsPath, "v"), "metadata", nil)
		putLockedFile(t, fs, path.Join(nsPath, "v", "metadata"), "v2.metadata.json", lock)

		status, resp := runHandler(t, m, fs.Client, "DeleteView", deleteViewRequest(t, "v", ""))
		require.Equal(t, http.StatusConflict, status)
		assert.Equal(t, ErrCodeConflict, resp.Type)
		assert.Equal(t, ErrObjectLocked.Error(), resp.Message)
		assert.NotNil(t, fs.Get(path.Join(nsPath, "v", "metadata"), "v2.metadata.json"))
		assert.NotContains(t, fs.Get(nsPath, "v").Extended, ExtendedKeyDeleting)
	})

	t.Run("namespace with a hidden file", func(t *testing.T) {
		fs, m := startEmptyBucket(t)
		nsMeta, err := json.Marshal(namespaceMetadata{Namespace: []string{"ns"}, OwnerAccountID: DefaultAccountID})
		require.NoError(t, err)
		fs.Put(GetTableBucketPath(renameTestBucket), "ns", map[string][]byte{ExtendedKeyMetadata: nsMeta})
		putLockedFile(t, fs, nsPath, ".hidden", lock)

		status, resp := runHandler(t, m, fs.Client, "DeleteNamespace", deleteNamespaceRequest(t))
		require.Equal(t, http.StatusConflict, status)
		assert.Equal(t, ErrCodeNamespaceNotEmpty, resp.Type)
		assert.Equal(t, ErrObjectLocked.Error(), resp.Message)
		assert.NotNil(t, fs.Get(nsPath, ".hidden"))
		ns := fs.Get(GetTableBucketPath(renameTestBucket), "ns")
		require.NotNil(t, ns)
		assert.NotContains(t, ns.Extended, ExtendedKeyDeleting)

		putLockedFile(t, fs, nsPath, ".hidden", nil)
		requireOK(t, m, fs, "DeleteNamespace", deleteNamespaceRequest(t))
		assert.Nil(t, fs.Get(GetTableBucketPath(renameTestBucket), "ns"))
	})

	t.Run("bucket with hidden files", func(t *testing.T) {
		fs, m := startEmptyBucket(t)
		bucketPath := GetTableBucketPath(renameTestBucket)
		objectsDir, objectsName := splitPath(GetTableObjectBucketPath(renameTestBucket))
		fs.PutFile(objectsDir, objectsName, time.Now())
		fs.PutFile(bucketPath, ".a", time.Now())
		putLockedFile(t, fs, bucketPath, ".z", lock)

		status, resp := runHandler(t, m, fs.Client, "DeleteTableBucket", deleteTableBucketRequest(t))
		require.Equal(t, http.StatusConflict, status)
		assert.Equal(t, ErrCodeBucketNotEmpty, resp.Type)
		assert.Equal(t, ErrObjectLocked.Error(), resp.Message)
		assert.NotNil(t, fs.Get(objectsDir, objectsName))
		assert.NotNil(t, fs.Get(bucketPath, ".a"))
		assert.NotNil(t, fs.Get(bucketPath, ".z"))
	})
}

// A renamed view's metadata stays at its old path. A lock there keeps the
// view, unless the files there are not the view's alone and stay anyway.
func TestDeleteRenamedViewWithLockedMetadata(t *testing.T) {
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	oldPath := path.Join(nsPath, "v")
	lock := retainedUntil(s3_constants.RetentionModeCompliance, time.Now().Add(time.Hour))

	for _, tc := range []struct {
		name    string
		prepare func(t *testing.T, fs *s3tablestest.MemFiler)
		want    int
	}{
		{"own files", nil, http.StatusConflict},
		{"older file", func(t *testing.T, fs *s3tablestest.MemFiler) {
			fs.PutFile(oldPath, "older", time.Now().Add(-time.Hour))
		}, http.StatusOK},
		{"old name taken again", func(t *testing.T, fs *s3tablestest.MemFiler) {
			meta, err := json.Marshal(tableMetadataInternal{Name: "v", Namespace: "ns", Format: FormatIceberg, CreatedAt: time.Now(),
				OwnerAccountID: DefaultAccountID, MetadataLocation: renameLocation("ns/v-data/metadata/v1.metadata.json")})
			require.NoError(t, err)
			fs.Put(nsPath, "v", map[string][]byte{ExtendedKeyMetadata: meta})
		}, http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, m := startRenameManager(t)
			requireOK(t, m, fs, "CreateView", createViewRequest(t, "v"))
			fs.Put(oldPath, "metadata", nil)
			putLockedFile(t, fs, path.Join(oldPath, "metadata"), "v1.metadata.json", lock)
			require.NoError(t, runRenameView(t, m, fs, "v", "v2"))
			if tc.prepare != nil {
				tc.prepare(t, fs)
			}

			status, resp := runHandler(t, m, fs.Client, "DeleteView", deleteViewRequest(t, "v2", ""))
			require.Equal(t, tc.want, status, "%+v", resp)
			assert.NotNil(t, fs.Get(path.Join(oldPath, "metadata"), "v1.metadata.json"))
			if tc.want != http.StatusOK {
				assert.Equal(t, ErrObjectLocked.Error(), resp.Message)
				requireOK(t, m, fs, "GetView", getViewRequest(t, "v2"))
				putLockedFile(t, fs, path.Join(oldPath, "metadata"), "v1.metadata.json", nil)
				requireOK(t, m, fs, "DeleteView", deleteViewRequest(t, "v2", ""))
			}
			assert.Nil(t, fs.Get(nsPath, "v2"))
		})
	}
}

// An object that is locked after the check and before the delete is kept by the
// filer, and the answer is the same.
func TestCatalogDeletesKeepObjectLockedMeanwhile(t *testing.T) {
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	hold := map[string][]byte{s3_constants.ExtLegalHoldKey: []byte(s3_constants.LegalHoldOn)}
	lockMeanwhile := func(t *testing.T, fs *s3tablestest.MemFiler, dir string) {
		fs.BeforeDelete = func() { putLockedFile(t, fs, dir, "late", hold) }
	}

	for _, dataDir := range []string{"t2", "t2-data"} {
		for _, token := range []string{"", "tok"} {
			t.Run("table/"+dataDir+"/token="+token, func(t *testing.T) {
				fs, m := startRenameManager(t)
				meta, err := json.Marshal(tableMetadataInternal{Name: "t2", Namespace: "ns", Format: FormatIceberg,
					CreatedAt: time.Now(), OwnerAccountID: DefaultAccountID, VersionToken: "tok",
					MetadataLocation: renameLocation("ns/" + dataDir + "/metadata/v1.metadata.json")})
				require.NoError(t, err)
				fs.Put(nsPath, dataDir, nil)
				fs.Put(nsPath, "t2", map[string][]byte{ExtendedKeyMetadata: meta})
				lockMeanwhile(t, fs, path.Join(nsPath, dataDir))
				req := deleteTableRequest(t, "t2")
				req.VersionToken = token

				status, resp := runHandler(t, m, fs.Client, "DeleteTable", req)
				require.Equal(t, http.StatusConflict, status)
				assert.Equal(t, ErrObjectLocked.Error(), resp.Message)
				assert.NotNil(t, fs.Get(path.Join(nsPath, dataDir), "late"))
				assert.Equal(t, meta, fs.Get(nsPath, "t2").Extended[ExtendedKeyMetadata])
				assert.NotContains(t, fs.Get(nsPath, "t2").Extended, ExtendedKeyDeleting)
			})
		}
	}

	t.Run("view", func(t *testing.T) {
		fs, m := startRenameManager(t)
		requireOK(t, m, fs, "CreateView", createViewRequest(t, "v"))
		lockMeanwhile(t, fs, path.Join(nsPath, "v"))

		status, resp := runHandler(t, m, fs.Client, "DeleteView", deleteViewRequest(t, "v", ""))
		require.Equal(t, http.StatusConflict, status)
		assert.Equal(t, ErrObjectLocked.Error(), resp.Message)
		assert.NotNil(t, fs.Get(path.Join(nsPath, "v"), "late"))
		requireOK(t, m, fs, "GetView", getViewRequest(t, "v"))
	})
}
